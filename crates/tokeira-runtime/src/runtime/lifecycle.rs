//! Workflow lifecycle methods of [`TokeiraRuntime`].
//!
//! This `impl` continuation owns the client-facing execution-lifecycle surface:
//! starting runs (plain, policy-resolved, and signal-with-start), and the
//! external mutations that steer a live run — signal, terminate, cancel,
//! pause/unpause, and reset. Each public method resolves the target run and
//! applies kernel commands through the run's lane. Replacements commit both
//! runs together, so history remains authority and dispatch is a derived effect.
//!
//! The non-obvious weight here is WorkflowId conflict/reuse resolution: before
//! a start is admitted, [`resolve_conflict`](TokeiraRuntime::resolve_conflict)
//! decides whether to start fresh, reuse an existing run, replace it atomically,
//! or reject — matching Temporal's `WorkflowIdConflictPolicy` (against an
//! *open* run) and `WorkflowIdReusePolicy` (against the *latest closed* run).
use std::{
    ops::ControlFlow,
    sync::atomic::{AtomicBool, Ordering},
};

use tokeira_kernel::deadline_after;
use tokeira_observability::ChannelTraceContext;
use tokeira_proto::public::temporal::api::workflow::v1::versioning_override::PinnedOverrideBehavior;
use tokeira_storage::{ConflictsExhausted, answer::answer_within};

use super::{query::update_attachment, *};
use crate::{
    VersionReactivation,
    admission::{StartCall, StartRefusedForLoad},
    lane::{OutboundSubmission, SystemProof, WorkflowCheck},
    outbound::delivery::{committed_by_attempt, system_request_record},
    signal_limits::{SignalRefusal, run_applied_signal, run_holds_signal_record, signal_record_id},
};

/// Public resets and failed sticky queries share the same eventless
/// transition. The latter also carry a lane check for the observed cache.
pub(super) fn reset_sticky_task_queue(now: OffsetDateTime) -> Command {
    Command::ResetSticky(tokeira_kernel::ResetStickyRequest { now })
}

/// Temporal v1.32.0's eager-workflow-start compatibility value is enabled by
/// default. Keeping it pinned avoids an operator setting changing API behaviour
/// (`common/dynamicconfig/constants.go @ v1.32.0`).
const ENABLE_EAGER_WORKFLOW_START: bool = true;

/// How long one attempt at a signal-with-start may keep losing races. v1.32.0's
/// frontend gives each call to the history service at most this long, and less
/// when the caller's deadline is sooner
/// (`client/history/client.go:33-34, 287-289 @ v1.32.0`).
const SIGNAL_WITH_START_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// The rounds of a signal-with-start, its first included, that begin without a
/// pause.
const IMMEDIATE_ROUNDS: u32 = 5;

/// The rounds in which a start or an update-with-start may lose the workflow's
/// current run to another call, before it answers `UNAVAILABLE`.
///
/// v1.32.0 answers a start's first loss so (`service/history/handler.go:2281-2302 @
/// v1.32.0`) and makes the call again, twice at each of three levels
/// (`service/history/fx.go:264-268`; `common/resource/fx.go:328-334`;
/// `service/frontend/fx.go:386-391`; `common/util.go:45-56 @ v1.32.0`). Each round
/// here reads the current run anew, as such a repeated call does.
///
/// An update-with-start gets the same rounds by choice. v1.32.0 fails it at once,
/// with `UNKNOWN`, when the store refuses its create: the store's error stays inside
/// the call's own, where nothing converts it or knows it for one to repeat
/// (`service/history/api/multioperation/api.go:344-353, 399-418`;
/// `common/util.go:356-374 @ v1.32.0`). A refused create has written nothing, so
/// another round is as safe as a start's.
const START_ROUNDS: usize = 8;

fn workflow_deletion_termination(request: &DeleteWorkflowRequest) -> TerminateRequest {
    let mut terminate_context = request.request.clone();
    // This internal termination has its own stable dedupe identity: reusing an
    // arbitrary client request id could collide with an earlier signal/update
    // and leave the run open forever. The reason and identity come from
    // service/history/api/deleteworkflow/api.go:65-74 and
    // service/history/consts/const.go:13 @ v1.32.0.
    terminate_context.request_id = tokeira_types::RequestId(format!(
        "delete-workflow-execution:{}",
        terminate_context.request_id.0
    ));
    terminate_context.caller_identity = Some("history-service".to_owned());
    TerminateRequest {
        first_execution_run_id: None,
        reason: "Delete workflow execution".to_owned(),
        details: None,
        identity: "history-service".to_owned(),
        links: Vec::new(),
        request: terminate_context,
        now: request.now,
    }
}

/// The lane can commit after shutdown ends the task's wait for its reply.
/// Each holds a share until it knows its own outcome, so only the last drop
/// can tell whether a committed termination still needs removal.
pub(crate) struct DeletionProgress {
    /// Only W3C data crosses the task boundary. Retaining the caller's span
    /// would extend its lifetime through removal and possibly the purge.
    pub(crate) origin: Option<ChannelTraceContext>,
    namespace_id: NamespaceId,
    workflow_id: tokeira_types::WorkflowId,
    run_id: RunId,
    waiting: BufferedQueryRegistry,
    needs_removal: AtomicBool,
}

impl DeletionProgress {
    /// Only the lane that committed this deletion's termination may call this.
    /// A competing close still releases its queries to a worker.
    pub(crate) fn terminated(&self, key: RunKey) {
        self.needs_removal.store(true, Ordering::Relaxed);
        self.waiting.clear_run(key, self.run_id);
    }

    fn removed(&self) {
        // Removal follows the lane reply. Only the last Arc drop reads the
        // flag, so it needs no ordering beyond the reply and Arc ownership.
        self.needs_removal.store(false, Ordering::Relaxed);
    }
}

impl Drop for DeletionProgress {
    fn drop(&mut self) {
        if *self.needs_removal.get_mut() {
            // A store error can contain workflow data. A lost write reply
            // also leaves removal uncertain, so name the exact run to check.
            tracing::warn!(
                namespace_id = %self.namespace_id.0,
                workflow_id = ?self.workflow_id.0,
                run_id = %self.run_id.0,
                "Workflow terminated for deletion but removal was not confirmed. If the run still exists, retry deletion with this run ID."
            );
        }
    }
}

// A detached target can hold the last forwarded batch place. Give each
// read the same liveness window as shard recovery, excluding the pool wait.
// Dropping a removal write could strand its purge, so only reads use this.
async fn deletion_read<T>(read: impl Future<Output = Result<T>>) -> Result<T> {
    answer_within(crate::recovery::ANSWER_LIMIT, read)
        .await
        .ok_or_else(|| {
            crate::RetryableWorkflowTaskStart("workflow deletion read timed out".into())
        })?
}

/// Only the handles needed by a deletion can outlive its caller. Keeping
/// the runtime itself alive would prevent its drop from signalling shutdown.
struct RunDeletion<R> {
    run_key: RunKey,
    progress: Arc<DeletionProgress>,
    bundle: ShardId,
    request: DeleteWorkflowRequest,
    repo: Arc<R>,
    shard_owner: Arc<RwLock<ShardOwner>>,
    runtime_drain: Arc<RuntimeDrain>,
    lane: LaneHandle,
    lane_id: usize,
    max_conflicts: u32,
    stopping: CancellationToken,
    purger: crate::purge::RunPurger,
    workflow_timeout_tracking: WorkflowTimeoutTrackingState,
    wft_timeout_tracking: WftTimeoutTrackingState,
    activity_tracking: ActivityTrackingState,
    nexus_timeout_tracking: NexusTimeoutTrackingState,
    completion_callback_tracking: CompletionCallbackTrackingState,
    update_registry: UpdateRegistry,
    close_attempt_tracking: CloseAttempts,
    broker: InMemoryBroker,
    activity_broker: InMemoryActivityBroker,
    nexus_task_broker: NexusTaskBroker,
}

enum DeletionStep {
    Terminate(SubmitReservation, Box<Command>),
    Remove {
        deletion: DeleteRunRequest,
        fence: tokeira_storage::WriteFence,
        write: Option<crate::serving_gate::WritePermit>,
    },
}

impl<R: RunRepository + 'static> RunDeletion<R> {
    async fn confirm_current(&self) -> Result<()> {
        let current = self
            .repo
            .lookup_run(self.progress.namespace_id, &self.progress.workflow_id, None)
            .await?
            .ok_or(WorkflowDeletionNotFound {
                run_key: self.run_key,
            })?;
        if current.current() != self.run_key {
            return Err(crate::CurrentRunChanged.into());
        }
        Ok(())
    }

    async fn admit(&self, state: &WorkflowState) -> Result<DeletionStep> {
        let run_key = self.run_key;
        if state.status.is_open() {
            let command = Command::Terminate(workflow_deletion_termination(&self.request));
            super::commit::check_admission(
                &self.shard_owner,
                &self.runtime_drain,
                self.bundle,
                &command,
            )?;
            return Ok(DeletionStep::Terminate(
                self.lane.reserve(run_key)?,
                Box::new(command),
            ));
        }
        let fence = {
            let owner = self.shard_owner.read().expect("shard_owner lock poisoned");
            let epoch = owner
                .epoch_of(self.bundle)
                .ok_or_else(|| NotShardOwner::local(self.bundle, ShardEpoch::ZERO))?;
            if self.runtime_drain.is_draining() || !owner.is_active(self.bundle) {
                return Err(NotShardOwner::local(self.bundle, epoch).into());
            }
            owner.fence_at(self.bundle, epoch)
        };
        // Recovery reconciles the workflow dispatch row that removal deletes.
        // Each attempt therefore needs a fresh permit as well as its lease fence.
        let write = crate::serving_gate::admit(&self.shard_owner, self.bundle).await?;
        Ok(DeletionStep::Remove {
            deletion: DeleteRunRequest {
                expected_seq: state.transition_seq,
                deleted_at: self.request.now,
            },
            fence,
            write,
        })
    }

    async fn finish(
        &self,
        mut step: DeletionStep,
        mut require_current: bool,
    ) -> Result<WorkflowDeletion> {
        let run_key = self.run_key;
        let mut conflicts = 0;
        loop {
            match step {
                DeletionStep::Terminate(reservation, command) => {
                    // The lane owns the write independently of this wait. History
                    // carries the intent on its close task (service/history/tasks/close_task.go:14-20,
                    // service/history/transfer_queue_active_task_executor.go:499-506 @ v1.32.0).
                    // Here a caller's departure cannot interrupt the attempt.
                    let check = WorkflowCheck::Delete(self.progress.clone());
                    let started = std::time::Instant::now();
                    let termination =
                        reservation.submit_checked(*command, false, Some(check), None);
                    match self.until_stop(termination).await {
                        Ok(result) => {
                            runtime_metrics::record_lane_submit_duration(
                                self.lane_id,
                                started.elapsed(),
                            );
                            if matches!(result, CommitResult::Applied { .. }) {
                                self.wft_timeout_tracking.remove(run_key);
                            }
                            // A new run may already have taken this workflow ID.
                            require_current = false;
                        }
                        // If a different close won, selection still needs confirmation.
                        Err(error) if refused_by_closed_run(&error) => {}
                        Err(error) => return Err(error),
                    }
                }
                DeletionStep::Remove {
                    deletion,
                    fence,
                    write,
                } => {
                    // Only a started removal and its purge handoff must finish
                    // on shutdown. Dropping the write could strand a tombstone
                    // without a purge until the next acquisition.
                    let outcome = self
                        .repo
                        .delete_run_for_bundle(run_key, self.bundle, deletion, fence)
                        .await
                        .map_err(|error| crate::errors::lease_loss(error, &self.shard_owner));
                    drop(write);
                    match outcome? {
                        DeleteRunResult::Deleted { tombstone } => {
                            self.progress.removed();
                            self.purge().await;
                            self.cleanup().await;
                            return Ok(WorkflowDeletion { tombstone });
                        }
                        DeleteRunResult::NotFound => {
                            self.progress.removed();
                            return Err(WorkflowDeletionNotFound { run_key }.into());
                        }
                        DeleteRunResult::Conflict { reason } => {
                            if conflicts >= self.max_conflicts {
                                return Err(anyhow::Error::new(ConflictsExhausted {
                                    write: "workflow deletion",
                                })
                                .context(format!("delete {run_key:?}: {reason}")));
                            }
                            conflicts += 1;
                            // A conflict cannot change the run already selected.
                            require_current = false;
                        }
                    }
                }
            }
            step = self
                .until_stop(async {
                    let LoadedRun::Existing(state) =
                        deletion_read(self.repo.load_run(run_key)).await?
                    else {
                        // A concurrent deletion may have finished first.
                        self.progress.removed();
                        return Err(WorkflowDeletionNotFound { run_key }.into());
                    };
                    if require_current && !state.status.is_open() {
                        deletion_read(self.confirm_current()).await?;
                    }
                    self.admit(&state).await
                })
                .await?;
        }
    }

    // A lane reply, reload or permit may never arrive during shutdown. None
    // owns a removal transaction, so shutdown need not wait for them.
    async fn until_stop<T>(&self, work: impl Future<Output = Result<T>>) -> Result<T> {
        tokio::select! {
            biased;
            () = self.stopping.cancelled() => {
                Err(crate::RetryableWorkflowTaskStart("runtime is shutting down".into()).into())
            }
            answer = work => answer,
        }
    }

    async fn purge(&self) {
        let run_key = self.run_key;
        if !self.request.purge_inline || self.stopping.is_cancelled() {
            self.purger.enqueue(run_key);
        } else if let Err(error) = self.repo.purge_run(run_key).await {
            tracing::warn!(
                ?error,
                ?run_key,
                "a deleted run's purge failed; the purger will finish it"
            );
            self.purger.enqueue(run_key);
        }
    }

    async fn cleanup(&self) {
        let run_key = self.run_key;
        self.workflow_timeout_tracking.remove(run_key);
        self.wft_timeout_tracking.remove(run_key);
        self.wft_timeout_tracking.disarm_speculative(run_key);
        self.activity_tracking.remove_all_for_run(run_key);
        self.nexus_timeout_tracking.remove_all_for_run(run_key);
        self.completion_callback_tracking
            .remove_all_for_run(run_key);
        self.update_registry.drain_for_run(run_key, false);
        self.progress
            .waiting
            .clear_run(run_key, self.progress.run_id);
        self.close_attempt_tracking.remove(run_key);
        // Waiters above need their answer even at shutdown. The queues are
        // disposable, so a busy broker must not hold up shutdown.
        self.stopping
            .run_until_cancelled(async {
                self.broker.remove_run(run_key).await;
                self.activity_broker.remove_run(run_key).await;
                self.nexus_task_broker.remove_run(run_key).await;
            })
            .await;
    }
}

/// Only a size refusal may commit the close without its replacement.
#[derive(Debug, thiserror::Error)]
#[error("replacement requires a separate start after the committed close")]
pub(super) struct ReplacementSizeFallback;

#[derive(Debug)]
struct StartCommitOutcome {
    commit_result: CommitResult,
    eager_workflow_task: Option<StartedWorkflowTask>,
}

// Only the combined operations first acquire a workflow lease with an
// empty run ID (service/history/api/signalwithstartworkflow/api.go:35-52,
// service/history/api/multioperation/api.go:286-300 @ v1.32.0).
#[derive(Clone, Copy)]
enum StartLookup {
    Plain,
    WithUpdate,
    WithSignal(RunKey),
}

fn update_only_closing_abort(error: &anyhow::Error) -> bool {
    matches!(error.downcast_ref::<MultiOperationError>(),
        Some(MultiOperationError::UpdateFailed { started: false, source })
        if source.is::<crate::UpdateAbortedByClosingWorkflow>())
}

/// Run an update-with-start, and run it once more if its update met a run that was
/// closing and the operation started none.
pub async fn retry_closing_update<T, F, Fut>(mut operation: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    // Re-execute the complete operation only when it did not create a run;
    // recreating an already-started run would duplicate the caller's mutation
    // (service/history/api/multioperation/api.go:126-180 @ v1.32.0).
    match operation().await {
        Err(error) if update_only_closing_abort(&error) => {}
        result => return result,
    }
    match operation().await {
        Err(error) if update_only_closing_abort(&error) => Err(MultiOperationError::UpdateFailed {
            started: false,
            source: crate::UpdateWithStartRetryExhausted.into(),
        }
        .into()),
        result => result,
    }
}

impl<R> TokeiraRuntime<R>
where
    R: RunRepository + 'static,
{
    /// Start a new workflow execution.
    ///
    /// This low-level entry point cannot return an eager task, so it disables
    /// public eager admission. Its lane may still reserve a parked broker poller
    /// for the independent synchronous-match optimisation, and returns that
    /// reservation on every non-`Applied` outcome, so a failed start never
    /// leaks a poller; a start refused before its lane reserves none.
    /// Execution/run timeout tracking begins only after the start is durably
    /// `Applied`.
    pub async fn start_workflow(&self, request: StartRequest) -> Result<CommitResult> {
        Ok(self
            .start_workflow_inner(request, None, false)
            .await?
            .commit_result)
    }

    /// Start with an optional Update-with-Start fold: `Some(update_id)` swaps
    /// the submitted command for `Command::StartAndUpdate` so the run creation
    /// and the update admission commit in ONE transition (the fresh-start leg
    /// of ExecuteMultiOperation; multioperation/api.go @ v1.32.0 admits the
    /// update into the new run's registry before the persistence write). All
    /// other start effects (reserved-poller sync match, timeout tracking) are
    /// identical.
    async fn start_workflow_inner(
        &self,
        mut request: StartRequest,
        update_fold: Option<String>,
        allow_eager_response: bool,
    ) -> Result<StartCommitOutcome> {
        prepare_start_request(&mut request, allow_eager_response)?;
        self.start_workflow_prepared(request, update_fold, None, None)
            .await
    }

    /// `replacement` names the open run that the start ends in the same commit.
    /// Any other start passes what the caller saw as `seen`
    /// ([`submit_start`](Self::submit_start)).
    async fn start_workflow_prepared(
        &self,
        mut request: StartRequest,
        update_fold: Option<String>,
        seen: Option<CurrentRunSeen>,
        replacement: Option<RunKey>,
    ) -> Result<StartCommitOutcome> {
        let eager_worker_identity = request.eager_execution_accepted.then(|| {
            // Temporal passes the request identity straight into the eager
            // WorkflowTaskStarted event; the proto string may be empty
            // (create_workflow_util.go @ v1.32.0).
            WorkerIdentity(request.request.caller_identity.clone().unwrap_or_default())
        });
        // Runtime admission owns this direct-delivery identity; never trust a
        // pre-populated value from an internal caller.
        request.reserved_poller_identity = eager_worker_identity.clone().map(Into::into);
        // A start may ask its lane for a parked poll: the lane reserves one
        // when it takes the start, commits the first WFT as started for it,
        // and hands it the task after the commit, whether or not this call
        // still waits. A start waiting behind a busy lane holds no poll.
        let reserve_poller = asks_lane_for_poller(&request);

        let command = match update_fold {
            Some(update_id) => Command::StartAndUpdate(tokeira_kernel::StartAndUpdateRequest {
                start: request.clone(),
                update_id,
            }),
            None => Command::Start(request.clone()),
        };
        let result = match replacement {
            Some(incumbent) => {
                Box::pin(self.replace_running_run(incumbent, command, reserve_poller, None)).await?
            }
            None => {
                self.submit_start(request.run_key, command, seen, reserve_poller, None)
                    .await?
            }
        };
        let eager_workflow_task = match (&result, eager_worker_identity) {
            (CommitResult::Applied { new_state }, Some(worker_identity)) => Some(
                self.started_workflow_task_from_state(new_state, false, worker_identity)
                    .await?,
            ),
            _ => None,
        };
        Ok(StartCommitOutcome {
            commit_result: result,
            eager_workflow_task,
        })
    }

    /// Start a workflow, first resolving any WorkflowId conflict/reuse policy.
    ///
    /// This is the policy-aware entry point behind StartWorkflowExecution. It
    /// consults `resolve_conflict` and then either
    /// starts a new run, returns the existing run (UseExisting), terminates the
    /// running execution atomically with its replacement (TerminateExisting), or rejects. A
    /// `Duplicate` commit here is treated as a hard error rather than success:
    /// conflict resolution already established that a fresh start was warranted,
    /// so a dedupe hit indicates an unexpected racing start for the same run key.
    ///
    /// A start that loses the workflow's current run to another call in each of eight
    /// rounds fails with a [`tonic::Status`] of `UNAVAILABLE`. It has started nothing.
    pub async fn start_workflow_with_policy(
        &self,
        request: StartRequest,
    ) -> Result<StartWorkflowResult> {
        self.start_workflow_with_policy_at_callback_limit(request, None)
            .await
    }

    /// Start with an edge-resolved limit for callbacks attached to an existing run.
    pub async fn start_workflow_with_policy_and_callback_limit(
        &self,
        request: StartRequest,
        completion_callback_limit: usize,
    ) -> Result<StartWorkflowResult> {
        self.start_workflow_with_policy_at_callback_limit(request, Some(completion_callback_limit))
            .await
    }

    /// [`Self::start_workflow_with_policy_and_callback_limit`] for a start
    /// that carries a refusal of Tokeira's own, of a field v1.32.0 does not
    /// check. The refusal is answered as [`NewRunRefused`] only where the
    /// call is about to start a run, after the ID policies and before
    /// anything is written, so TERMINATE_EXISTING leaves the running workflow
    /// alone. A deduplicated request, USE_EXISTING on a running workflow and
    /// a policy's rejection are answered as v1.32.0 answers them
    /// (`service/history/api/startworkflow/api.go:340-359, 443-494 @ v1.32.0`).
    ///
    /// This is a client's StartWorkflowExecution, so at the same point it
    /// asks the start limit for a place and, without one, answers
    /// [`StartRefusedForLoad`].
    pub async fn start_workflow_with_policy_refusing_new_run(
        &self,
        request: StartRequest,
        completion_callback_limit: usize,
        own_refusal: Option<String>,
    ) -> Result<StartWorkflowResult> {
        self.start_workflow_with_policy_at_callback_limit_refusing(
            request,
            Some(completion_callback_limit),
            own_refusal,
            Some(StartCall::StartWorkflowExecution),
        )
        .await
    }

    async fn start_workflow_with_policy_at_callback_limit(
        &self,
        request: StartRequest,
        completion_callback_limit: Option<usize>,
    ) -> Result<StartWorkflowResult> {
        self.start_workflow_with_policy_at_callback_limit_refusing(
            request,
            completion_callback_limit,
            None,
            None,
        )
        .await
    }

    /// `start_call` is set only for a client's start, which alone asks the
    /// start limit (`load-driven-admission`); engine-own starts pass `None`.
    async fn start_workflow_with_policy_at_callback_limit_refusing(
        &self,
        mut request: StartRequest,
        completion_callback_limit: Option<usize>,
        own_refusal: Option<String>,
        start_call: Option<StartCall>,
    ) -> Result<StartWorkflowResult> {
        let refuse_new_run = || match &own_refusal {
            Some(message) => Err(NewRunRefused {
                message: message.clone(),
            }),
            None => Ok(()),
        };
        let mut admitted = false;
        // v1.32.0 applies the effective first-WFT backoff before eager gating
        // and conflict handling, including the request-id retry path
        // (service/history/api/startworkflow/api.go:144-158 @ v1.32.0).
        prepare_start_request(&mut request, true)?;
        // Bounded re-resolution loop. `resolve_conflict` is a pre-check that can
        // race a concurrent start: N starts for the same workflow id can all see
        // "absent" and proceed, then collide at commit. The loser's commit returns
        // `CurrentExecutionConflict` (the lane does not OCC-retry it); we loop and
        // re-resolve, now seeing the committed incumbent, and apply the request's
        // WorkflowIdConflictPolicy deterministically — exactly one start wins, the
        // rest Fail→Rejected / UseExisting→attach / TerminateExisting→terminate+start
        // (`ResolveWorkflowIDConflictPolicy @ v1.32.0`). Only a workflow whose
        // current run keeps changing takes more than two rounds.
        for _ in 0..START_ROUNDS {
            let resolution = self
                .resolve_conflict(
                    request.namespace_id,
                    &request.workflow_id,
                    &request.request.request_id.0,
                    request.conflict_policy,
                    request.reuse_policy,
                    StartLookup::Plain,
                )
                .await?;
            match resolution {
                ConflictResolution::StartNew { seen } => {
                    refuse_new_run()?;
                    self.admit_new_run(start_call, &mut admitted)?;
                    let StartCommitOutcome {
                        commit_result,
                        eager_workflow_task,
                    } = self
                        .start_workflow_prepared(request.clone(), None, Some(seen), None)
                        .await?;
                    match commit_result {
                        CommitResult::Applied { new_state } => {
                            return Ok(StartWorkflowResult::Started {
                                run_key: request.run_key,
                                run_id: request.run_id,
                                first_execution_run_id: new_state.first_run(),
                                mutation_metadata: mutation_metadata(&new_state),
                                eager_workflow_task,
                            });
                        }
                        CommitResult::Duplicate => {
                            return Err(anyhow!("unexpected duplicate start commit"));
                        }
                        CommitResult::Conflict { reason } => {
                            tracing::warn!(%reason, "workflow start conflicted");
                            continue;
                        }
                        // Lost the start race; the winner is now committed, open
                        // or closed, so re-resolve and apply the request's ID and
                        // policies to it.
                        CommitResult::CurrentExecutionConflict { .. } => continue,
                    }
                }
                ConflictResolution::UseExisting {
                    run_key,
                    run_id,
                    first_execution_run_id,
                } => {
                    if !self
                        .apply_start_on_conflict_options(
                            run_key,
                            &request,
                            completion_callback_limit,
                        )
                        .await?
                    {
                        continue;
                    }
                    return Ok(StartWorkflowResult::UsedExisting {
                        run_key,
                        run_id,
                        first_execution_run_id,
                    });
                }
                ConflictResolution::TerminateAndStart { run_key } => {
                    refuse_new_run()?;
                    self.admit_new_run(start_call, &mut admitted)?;
                    let StartCommitOutcome {
                        commit_result,
                        eager_workflow_task,
                    } = self
                        .start_workflow_prepared(request.clone(), None, None, Some(run_key))
                        .await?;
                    match commit_result {
                        CommitResult::Applied { new_state } => {
                            return Ok(StartWorkflowResult::Started {
                                run_key: request.run_key,
                                run_id: request.run_id,
                                first_execution_run_id: new_state.first_run(),
                                mutation_metadata: mutation_metadata(&new_state),
                                eager_workflow_task,
                            });
                        }
                        CommitResult::Duplicate => {
                            return Err(anyhow!("unexpected duplicate start commit"));
                        }
                        CommitResult::Conflict { .. } => continue,
                        // The current pointer moved; re-resolve the conflict policy.
                        CommitResult::CurrentExecutionConflict { .. } => continue,
                    }
                }
                ConflictResolution::Rejected {
                    run_key,
                    run_id,
                    first_execution_run_id,
                    start_request_id,
                    reason,
                } => {
                    return Ok(StartWorkflowResult::Rejected {
                        run_key,
                        run_id,
                        first_execution_run_id,
                        start_request_id,
                        reason,
                    });
                }
                ConflictResolution::DedupRetried {
                    run_key,
                    run_id,
                    first_execution_run_id,
                    execution_status,
                    started_by_request,
                } => {
                    // Only a retry of the start itself is answered with the
                    // start's first task; an ID the run records against
                    // another event gets the run and its status alone
                    // (startworkflow/api.go:343-357 @ v1.32.0).
                    let eager_workflow_task = if started_by_request {
                        self.reconstruct_retried_eager_workflow_task(run_key, &request)
                            .await?
                    } else {
                        None
                    };
                    return Ok(StartWorkflowResult::Deduped {
                        run_key,
                        run_id,
                        first_execution_run_id,
                        execution_status,
                        started_by_request,
                        eager_workflow_task,
                    });
                }
            }
        }
        Err(tonic::Status::unavailable(crate::errors::START_LOST).into())
    }

    /// Ask the start limit for a client start's place, where the ID policies
    /// have decided the call creates a run and nothing has been written. A
    /// call takes at most one place: its resolution loop can reach a new-run
    /// branch again after losing a start race, and `admitted` remembers the
    /// place it already holds. Engine-own starts (`start_call` is `None`) and
    /// a runtime without a limit never ask.
    fn admit_new_run(
        &self,
        start_call: Option<StartCall>,
        admitted: &mut bool,
    ) -> std::result::Result<(), StartRefusedForLoad> {
        let (Some(call), Some(limit)) = (start_call, self.start_limit.as_ref()) else {
            return Ok(());
        };
        if *admitted {
            return Ok(());
        }
        limit.admit(call)?;
        *admitted = true;
        Ok(())
    }

    /// Rebuild the first eager WFT for an idempotent start retry without
    /// authoring another transition.
    ///
    /// Temporal returns it only while event 3 remains the started first
    /// attempt (`respondToRetriedRequest`, startworkflow/api.go:571-612 @
    /// v1.32.0). Tokeira additionally checks the absolute deadline because its
    /// non-speculative timeout sweep is coarse: elapsed work is no longer live
    /// even if the timeout transition lands on the next scan.
    async fn reconstruct_retried_eager_workflow_task(
        &self,
        run_key: RunKey,
        request: &StartRequest,
    ) -> Result<Option<StartedWorkflowTask>> {
        if !request.eager_execution_accepted {
            return Ok(None);
        }
        let start_event = self.repo.read_history(run_key, 0, 1).await?;
        if !start_event
            .first()
            .is_some_and(|event| event.kind.eager_execution_accepted())
        {
            // A duplicate request may change its eager flag. Event 1 records
            // the original admission decision, so request shape alone must not
            // turn a non-eager sync match into an eager response.
            return Ok(None);
        }
        let LoadedRun::Existing(state) = self.repo.load_run(run_key).await? else {
            return Ok(None);
        };
        let Some(pending) = state.pending_workflow_task.as_ref() else {
            return Ok(None);
        };
        let Some(started_at) = pending.started_at else {
            return Ok(None);
        };
        if pending.started_event_id != Some(3)
            || pending.attempt != 1
            || request.now >= deadline_after(started_at, state.workflow_task_timeout)
        {
            return Ok(None);
        }

        let worker_identity =
            WorkerIdentity(request.request.caller_identity.clone().unwrap_or_default());
        self.started_workflow_task_from_state(&state, false, worker_identity)
            .await
            .map(Some)
    }

    /// Attach what a `USE_EXISTING` start asks for to the running workflow. False
    /// means that the workflow closed or changed first, and nothing is attached: the
    /// start's policies must decide again
    /// (`service/history/api/startworkflow/api.go:728-730, 761-782 @ v1.32.0`).
    async fn apply_start_on_conflict_options(
        &self,
        run_key: RunKey,
        request: &StartRequest,
        completion_callback_limit: Option<usize>,
    ) -> Result<bool> {
        let Some(options) = &request.on_conflict_options else {
            return Ok(true);
        };
        let attached_request_id = options
            .attach_request_id
            .then(|| request.request.request_id.0.clone());
        let attached_completion_callbacks = if options.attach_completion_callbacks {
            request.completion_callbacks.clone()
        } else {
            Vec::new()
        };
        let attached_links = if options.attach_links {
            request.links.clone()
        } else {
            Vec::new()
        };
        if attached_request_id.is_none()
            && attached_completion_callbacks.is_empty()
            && attached_links.is_empty()
        {
            return Ok(true);
        }

        // Temporal applies `OnConflictOptions` to the already-running
        // execution instead of rewriting the original start. Keeping that as a
        // kernel command preserves Tokeira's "history is authority" rule.
        let update = UpdateExecutionOptionsRequest {
            versioning_override: VersioningOverrideChange::Unchanged,
            completion_callbacks: FieldChange::Unchanged,
            priority: FieldChange::Unchanged,
            attached_completion_callbacks,
            attached_links,
            attached_request_id,
            request: request.request.clone(),
            now: request.now,
            completion_callback_limit,
        };
        match self
            .submit(run_key, Command::UpdateExecutionOptions(update))
            .await
        {
            Ok(CommitResult::Applied { .. } | CommitResult::Duplicate) => Ok(true),
            Ok(CommitResult::Conflict { reason }) => {
                tracing::warn!(%reason, "start conflict options changed");
                Ok(false)
            }
            Ok(CommitResult::CurrentExecutionConflict { .. }) => Ok(false),
            Err(error) if refused_by_closed_run(&error) => Ok(false),
            Err(error) => Err(error),
        }
    }

    /// Execute the composed Update-with-Start: exactly `[Start, Update]`.
    ///
    /// The decision ladder is v1.32.0's, read against the workflow's current
    /// or latest run before any start is decided
    /// (`service/history/api/multioperation/api.go:183-233 @ v1.32.0`):
    /// (1) an update the run has completed is answered with its stored outcome
    /// and nothing changes, whether the run is running or closed; (2) on a
    /// running workflow, a known update, a start whose request ID the run
    /// records as its start, and USE_EXISTING apply the update to that run,
    /// after the refusals a running workflow makes, even under
    /// TERMINATE_EXISTING; (3) every other call, a closed run's included, goes
    /// to the start, whose ID policies decide it, and a run it starts takes the
    /// update in ONE `Command::StartAndUpdate` transition so a crash can never
    /// separate them.
    ///
    /// `update` is the update's request as the caller sent it. The worker
    /// receives it whole, and the update's accepted event records it.
    ///
    /// `callbacks_without_request_id` says the update carries completion
    /// callbacks and no request id. Every leg but the return of a completed
    /// update refuses it, failing the update leg: an attach to the running
    /// workflow after that workflow's other refusals, any other leg after
    /// history's checks of the start and the update's payload limit, before
    /// the start meets an existing run.
    #[allow(clippy::too_many_arguments)]
    pub async fn execute_multi_operation(
        &self,
        request: StartRequest,
        update: AdmittedUpdateRequest,
        update_request: RequestContext,
        update_timeout: Duration,
        wait_policy: UpdateWaitPolicy,
        update_request_bytes: u64,
        callbacks_without_request_id: bool,
    ) -> Result<MultiOperationResult> {
        self.execute_multi_operation_body(
            request,
            update,
            update_request,
            update_timeout,
            wait_policy,
            update_request_bytes,
            callbacks_without_request_id,
            NewRunRefusals::default(),
            None,
        )
        .await
    }

    /// [`Self::execute_multi_operation`] for a start that carries refusals
    /// which do not apply on every path. v1.32.0's history service checks a
    /// start (its input, memo and versioning override) only when the call goes
    /// to the start, so the return of a completed update and, on a running
    /// workflow, an attach to a known update, a start whose request ID the
    /// workflow records as its start and USE_EXISTING all proceed without those
    /// checks. Every other path, a closed run's included, answers
    /// `refusals.history`, then an absent pinned version, as the start's error,
    /// and then refuses the update on its in-flight payload limit and on
    /// callbacks without a request id, all before the ID policies are applied
    /// (`service/history/api/multioperation/api.go:183-233, 235-283`;
    /// `service/history/api/startworkflow/api.go:119-160, 182-221, 254-271
    /// @ v1.32.0`).
    ///
    /// Tokeira's own refusal, `refusals.own`, follows the ID policies: a
    /// policy's rejection, or a closed run's deduplication of the start, is
    /// answered as v1.32.0 answers it, and the refusal is given only where a
    /// run is about to be started, before anything is written, so
    /// TERMINATE_EXISTING leaves the running workflow alone.
    ///
    /// This is a client's ExecuteMultiOperation, so after `refusals.own` it
    /// asks the start limit for a place and, without one, answers
    /// [`MultiOperationError::StartRefusedForLoad`].
    #[allow(clippy::too_many_arguments)]
    pub async fn execute_multi_operation_refusing_new_run(
        &self,
        request: StartRequest,
        update: AdmittedUpdateRequest,
        update_request: RequestContext,
        update_timeout: Duration,
        wait_policy: UpdateWaitPolicy,
        update_request_bytes: u64,
        callbacks_without_request_id: bool,
        refusals: NewRunRefusals,
    ) -> Result<MultiOperationResult> {
        self.execute_multi_operation_body(
            request,
            update,
            update_request,
            update_timeout,
            wait_policy,
            update_request_bytes,
            callbacks_without_request_id,
            refusals,
            Some(StartCall::ExecuteMultiOperation),
        )
        .await
    }

    /// `start_call` is set only for a client's call, which alone asks the
    /// start limit (`load-driven-admission`); engine-own calls pass `None`.
    ///
    /// The call keeps the place it took across the retry after a closing
    /// workflow aborts its update, as across an attempt's resolution loop, so
    /// it takes at most one. v1.32.0's frontend rate limits also see the call
    /// once, but its retry runs in history with a fresh starter, whose cache
    /// entry can be refused again (`service/frontend/fx.go:307-308`;
    /// `service/history/api/multioperation/api.go:136-144`;
    /// `service/history/api/startworkflow/api.go:198-201, 235-250 @ v1.32.0`).
    /// So the limit refuses such a call less often than v1.32.0 does, within
    /// the admission design's recorded departure on where a start is refused
    /// (`load-driven-admission`).
    #[allow(clippy::too_many_arguments)]
    async fn execute_multi_operation_body(
        &self,
        request: StartRequest,
        update: AdmittedUpdateRequest,
        update_request: RequestContext,
        update_timeout: Duration,
        wait_policy: UpdateWaitPolicy,
        update_request_bytes: u64,
        callbacks_without_request_id: bool,
        refusals: NewRunRefusals,
        start_call: Option<StartCall>,
    ) -> Result<MultiOperationResult> {
        let admitted = AtomicBool::new(false);
        retry_closing_update(|| {
            self.execute_multi_operation_once(
                request.clone(),
                update.clone(),
                update_request.clone(),
                update_timeout,
                wait_policy.clone(),
                update_request_bytes,
                callbacks_without_request_id,
                refusals.clone(),
                start_call,
                &admitted,
            )
        })
        .await
    }

    // Keep one attempt's inputs identical to the public operation so its bounded
    // retry repeats both legs with the same idempotency identifiers.
    #[allow(clippy::too_many_arguments)]
    async fn execute_multi_operation_once(
        &self,
        request: StartRequest,
        update: AdmittedUpdateRequest,
        update_request: RequestContext,
        mut update_timeout: Duration,
        wait_policy: UpdateWaitPolicy,
        update_request_bytes: u64,
        callbacks_without_request_id: bool,
        refusals: NewRunRefusals,
        start_call: Option<StartCall>,
        admitted: &AtomicBool,
    ) -> Result<MultiOperationResult> {
        let update_id = update.update_id.clone();
        let refuse_callbacks = || MultiOperationError::UpdateFailed {
            started: false,
            source: crate::errors::UpdateCallbacksWithoutRequestId.into(),
        };
        // A place an earlier attempt of the call took still counts
        // (`execute_multi_operation_body`). The attempts run one after
        // another; the flag is atomic only so this future stays `Send`.
        let admit = || {
            let mut held = admitted.load(Ordering::Relaxed);
            let place = self.admit_new_run(start_call, &mut held);
            admitted.store(held, Ordering::Relaxed);
            place.map_err(MultiOperationError::from)
        };
        let refuse = |refusal: &Option<String>| match refusal {
            Some(message) => Err(MultiOperationError::StartRefused {
                message: message.clone(),
            }),
            None => Ok(()),
        };
        // A run the start would make holds no update yet, so of the update
        // limits only the in-flight payload limit can refuse the update applied
        // to it: the request alone at or over that limit
        // (`Registry.FindOrCreate` and `Update.Admit`,
        // `service/history/workflow/update/registry.go:226-236, 391-436`;
        // `service/history/workflow/update/update.go:327-331 @ v1.32.0`).
        let refuse_payload = || {
            tokeira_kernel::limits::check_update_admission(
                &crate::update::update_limits(),
                0,
                0,
                0,
                update_request_bytes,
            )
            .map_err(|refusal| MultiOperationError::UpdateFailed {
                started: false,
                source: anyhow::Error::new(crate::KernelRejected(
                    tokeira_kernel::Reject::UpdateLimitExceeded(refusal),
                )),
            })
        };
        let current = ExecutionRef {
            namespace_id: request.namespace_id,
            workflow_id: request.workflow_id.clone(),
            run_id: None,
        };
        let latest_run = match self.repo.resolve_execution(&current).await? {
            Some(run_key) => Some(run_key),
            None => {
                self.repo
                    .find_latest_run(request.namespace_id, &request.workflow_id)
                    .await?
            }
        };
        if let Some(run_key) = latest_run
            && let Some(snapshot) = self
                .update_lifecycle_snapshot(run_key, current.clone(), &update_id)
                .await?
        {
            let LoadedRun::Existing(state) = self.repo.load_run(run_key).await? else {
                return Err(anyhow!("latest run vanished during update-with-start"));
            };
            let run_id = state.run_id;
            let execution_status = state.status;
            if !execution_status.is_open() {
                self.confirm_start_target(request.namespace_id, &request.workflow_id, run_key)
                    .await?;
            }
            // Only an update whose completion the run records is returned as it
            // stands, on a running or a closed run. An update the run accepted
            // and never completed before it closed reads as completed, with
            // the server's failure, but it has no completion, so v1.32.0 finds
            // no outcome for it (`GetUpdateOutcome`,
            // `service/history/workflow/mutable_state_impl.go:1535-1560`;
            // `service/history/api/multioperation/api.go:193-205 @ v1.32.0`).
            let update_already_completed = snapshot.stage == UpdateLifecycleStage::Completed
                && !matches!(snapshot.outcome, Some(UpdateOutcome::AcceptedRunClosed));
            // Any other known update is used only on a running workflow: the
            // update is attached to after the refusals a running workflow
            // makes, then the callback refusal that attaching makes
            // (`multioperation/api.go:207-223, 303-342`;
            // `updateworkflow/api.go:118-171`; `update/update.go:384-395
            // @ v1.32.0`). On a closed run the call goes to the start below, as
            // it would if the run did not know the update
            // (`multioperation/api.go:225-232 @ v1.32.0`).
            if update_already_completed || execution_status.is_open() {
                if !update_already_completed {
                    self.refuse_update(run_key, &state).map_err(|source| {
                        MultiOperationError::UpdateFailed {
                            started: false,
                            source,
                        }
                    })?;
                    if callbacks_without_request_id {
                        return Err(refuse_callbacks().into());
                    }
                }
                let repeated = self
                    .wait_for_repeat_update(
                        run_key,
                        current.clone(),
                        update_id,
                        wait_policy.clone(),
                        update_timeout,
                        update_attachment(&update).filter(|_| !update_already_completed),
                        &update_request,
                    )
                    .await
                    .map_err(|source| MultiOperationError::UpdateFailed {
                        started: false,
                        source,
                    })?;
                match repeated {
                    ControlFlow::Break(update) => {
                        return Ok(MultiOperationResult {
                            run_key,
                            run_id,
                            first_execution_run_id: state.first_run(),
                            started: false,
                            update_already_completed,
                            execution_status,
                            update,
                        });
                    }
                    // The run let the update go after the lookup, so the call goes to
                    // the start below, as for an update that the run never knew.
                    ControlFlow::Continue(time_left) => update_timeout = time_left,
                }
            }
        }

        // Same bounded re-resolution loop as `start_workflow_with_policy`:
        // a lost start race re-resolves against the committed incumbent.
        for _ in 0..START_ROUNDS {
            let resolution = self
                .resolve_conflict(
                    request.namespace_id,
                    &request.workflow_id,
                    &request.request.request_id.0,
                    request.conflict_policy,
                    request.reuse_policy,
                    StartLookup::WithUpdate,
                )
                .await?;
            // Only applying the update to the running workflow, by the start's
            // request ID or USE_EXISTING, leaves the update's checks to that
            // workflow (`multioperation/api.go:207-223, 303-342 @ v1.32.0`).
            // Every other call goes to the start, a closed run's included. The
            // starter checks the start, then builds the new run and applies the
            // update to it, all before the start meets an existing run: history's
            // checks of the start come first, then the update's payload limit and
            // its callback refusal, and only then the ID policies and a closed
            // run's deduplication of the start (`Starter.prepare`,
            // `Starter.Invoke` and `prepareNewWorkflow`,
            // `startworkflow/api.go:119-160, 182-221, 254-271, 338-359`;
            // `multioperation/api.go:235-283`; `update/update.go:320-334
            // @ v1.32.0`). A refusal fails its own leg and aborts the other.
            // The running workflow takes the update when the start's request
            // ID started it, or under USE_EXISTING. A request ID the run
            // records against another event does not make the start a retry
            // here: only the ID that created the run does (`canDedup`,
            // `multioperation/api.go:207-223 @ v1.32.0`).
            let use_existing = request.conflict_policy == WorkflowIdConflictPolicy::UseExisting;
            let attaches = match &resolution {
                ConflictResolution::UseExisting { .. } => true,
                ConflictResolution::DedupRetried {
                    execution_status,
                    started_by_request,
                    ..
                } => execution_status.is_open() && (*started_by_request || use_existing),
                _ => false,
            };
            let reactivation = if !attaches {
                refuse(&refusals.history)?;
                let reactivation = self.check_start_version(&request, &refusals).await?;
                refuse_payload()?;
                if callbacks_without_request_id {
                    return Err(refuse_callbacks().into());
                }
                reactivation
            } else {
                VersionReactivation::Skip
            };
            match resolution {
                ConflictResolution::StartNew { seen } => {
                    refuse(&refusals.own)?;
                    admit()?;
                    match self
                        .start_and_update_fresh(
                            &request,
                            reactivation,
                            &update,
                            update_timeout,
                            wait_policy.clone(),
                            update_request_bytes,
                            Some(seen),
                            None,
                        )
                        .await?
                    {
                        Some(result) => return Ok(result),
                        None => continue,
                    }
                }
                ConflictResolution::TerminateAndStart { run_key } => {
                    refuse(&refusals.own)?;
                    admit()?;
                    match self
                        .start_and_update_fresh(
                            &request,
                            reactivation,
                            &update,
                            update_timeout,
                            wait_policy.clone(),
                            update_request_bytes,
                            None,
                            Some(run_key),
                        )
                        .await?
                    {
                        Some(result) => return Ok(result),
                        None => continue,
                    }
                }
                // The closed run records the start's request ID as its start:
                // the start is deduplicated against it and starts nothing, so
                // the update has no run. Tokeira's own refusal does not apply,
                // since no run is started (`multioperation/api.go:354-367`;
                // `startworkflow/api.go:338-359 @ v1.32.0`). The same holds
                // for a request ID that a run, open or closed, records against
                // another event, unless the running workflow takes the update
                // under USE_EXISTING.
                ConflictResolution::DedupRetried { .. } if !attaches => {
                    return Err(MultiOperationError::StartDeduped.into());
                }
                ConflictResolution::UseExisting {
                    run_key,
                    run_id,
                    first_execution_run_id,
                }
                | ConflictResolution::DedupRetried {
                    run_key,
                    run_id,
                    first_execution_run_id,
                    ..
                } => {
                    let execution = ExecutionRef {
                        namespace_id: request.namespace_id,
                        workflow_id: request.workflow_id.clone(),
                        run_id: Some(run_id),
                    };
                    let update = self
                        .update_workflow(
                            execution,
                            update.clone(),
                            update_request.clone(),
                            update_timeout,
                            wait_policy.clone(),
                            update_request_bytes,
                            callbacks_without_request_id,
                        )
                        .await;
                    let update = match update {
                        Ok(update) => update,
                        Err(source) => {
                            if self
                                .retry_closed_start(
                                    request.namespace_id,
                                    &request.workflow_id,
                                    run_key,
                                    &source,
                                )
                                .await?
                            {
                                continue;
                            }
                            return Err(MultiOperationError::UpdateFailed {
                                started: false,
                                source,
                            }
                            .into());
                        }
                    };
                    return Ok(MultiOperationResult {
                        run_key,
                        run_id,
                        first_execution_run_id,
                        started: false,
                        update_already_completed: false,
                        execution_status: ExecutionStatus::Running,
                        update,
                    });
                }
                ConflictResolution::Rejected {
                    run_key,
                    run_id,
                    first_execution_run_id,
                    start_request_id,
                    reason,
                } => {
                    // History's checks of the start, made above, come before
                    // its ID policies; Tokeira's own refusal does not apply,
                    // since no run is started.
                    return Err(MultiOperationError::StartRejected {
                        run_key,
                        run_id,
                        first_execution_run_id,
                        start_request_id,
                        reason,
                    }
                    .into());
                }
            }
        }
        Err(MultiOperationError::StartLost.into())
    }

    /// Keep the start's admission decision through the commit.
    /// Skipping membership always permits an attempt, including for a
    /// deprecated deployment pin (common/worker_versioning/worker_versioning.go:814-839 @ v1.32.0).
    async fn check_start_version(
        &self,
        request: &StartRequest,
        refusals: &NewRunRefusals,
    ) -> Result<VersionReactivation> {
        if !refusals.pinned_version_membership {
            return Ok(VersionReactivation::Unchecked);
        }
        let Some(version) = request
            .versioning_override
            .as_ref()
            .and_then(tokeira_kernel::VersioningOverride::membership_version)
        else {
            return Ok(VersionReactivation::Skip);
        };
        let Some(registry) = self.deployment_registry() else {
            return Ok(VersionReactivation::Skip);
        };
        registry
            .validate_pinned_workflow_version(
                request.namespace_id,
                &request.task_queue.0,
                &version.deployment_name,
                &version.build_id,
            )
            .await
            .map_err(|error| MultiOperationError::StartVersionRefused(error).into())
    }

    /// Fresh-start leg: register the update's request BEFORE the commit (the
    /// registry carries the request the first workflow task delivers and the
    /// accepted event records; the kernel folds only the id), submit the atomic
    /// `StartAndUpdate`, then drive the update wait. Returns `None` on a lost
    /// start race so the caller re-resolves. The caller has already refused an
    /// update the new run's limits would refuse.
    #[allow(clippy::too_many_arguments)]
    async fn start_and_update_fresh(
        &self,
        request: &StartRequest,
        reactivation: VersionReactivation,
        update: &AdmittedUpdateRequest,
        update_timeout: Duration,
        wait_policy: UpdateWaitPolicy,
        update_request_bytes: u64,
        seen: Option<CurrentRunSeen>,
        replacement: Option<RunKey>,
    ) -> Result<Option<MultiOperationResult>> {
        let mut request = request.clone();
        prepare_start_request(&mut request, false)?;
        let update_id = update.update_id.as_str();
        let (wait_tx, wait) = self.update_registry.open_wait(request.run_key, update_id);
        self.update_registry.register(
            self.home_for_identity(request.namespace_id, &request.workflow_id),
            request.run_key,
            update.clone(),
            update_request_bytes,
            wait_policy.clone(),
            wait_tx,
        );
        match self
            .start_workflow_prepared(
                request.clone(),
                Some(update_id.to_string()),
                seen,
                replacement,
            )
            .await
        {
            Ok(StartCommitOutcome {
                commit_result: CommitResult::Applied { .. },
                ..
            }) => {
                // The update may time out or fail after the start commits.
                // Use this attempt's membership decision before waiting
                // (service/history/api/startworkflow/api.go:206-224 @ v1.32.0).
                if let Some(registry) = self.deployment_registry() {
                    registry.reactivate_override(
                        request.namespace_id,
                        request.versioning_override.as_ref(),
                        reactivation,
                    );
                }
            }
            Ok(StartCommitOutcome {
                commit_result: CommitResult::Duplicate,
                ..
            }) => {}
            Ok(StartCommitOutcome {
                commit_result: CommitResult::CurrentExecutionConflict { .. },
                ..
            }) => {
                self.update_registry.abandon(request.run_key, update_id);
                return Ok(None);
            }
            Ok(StartCommitOutcome {
                commit_result: CommitResult::Conflict { reason },
                ..
            }) => {
                self.update_registry.abandon(request.run_key, update_id);
                tracing::warn!(%reason, "update-with-start start conflicted");
                return Ok(None);
            }
            Err(error) => {
                self.update_registry.abandon(request.run_key, update_id);
                return Err(error);
            }
        }
        let execution = ExecutionRef {
            namespace_id: request.namespace_id,
            workflow_id: request.workflow_id.clone(),
            run_id: Some(request.run_id),
        };
        let update = self
            .wait_for_update_stage_with_receiver(
                request.run_key,
                execution,
                update_id.to_string(),
                wait_policy,
                update_timeout,
                wait,
            )
            .await
            .map_err(|source| MultiOperationError::UpdateFailed {
                started: true,
                source,
            })?;
        Ok(Some(MultiOperationResult {
            run_key: request.run_key,
            run_id: request.run_id,
            first_execution_run_id: request.first_execution_run_id.unwrap_or(request.run_id),
            started: true,
            update_already_completed: false,
            execution_status: ExecutionStatus::Running,
            update,
        }))
    }

    /// Start with its signal in one transition, replacing an incumbent atomically.
    /// A moved current pointer re-enters policy resolution within the start bound.
    pub async fn signal_with_start_workflow(
        &self,
        request: SignalWithStartRequest,
    ) -> Result<SignalWithStartResult> {
        self.signal_with_start_body(request, None, None).await
    }

    /// Apply the client start limit only if this call needs a new run.
    /// Signalling an existing run consumes no start capacity.
    pub async fn signal_with_start_workflow_for_client(
        &self,
        request: SignalWithStartRequest,
    ) -> Result<SignalWithStartResult> {
        self.signal_with_start_body(
            request,
            Some(StartCall::SignalWithStartWorkflowExecution),
            None,
        )
        .await
    }

    /// Use the same conflict, admission and replacement rules as the workflow
    /// service, but keep both acquisitions through every lane submission.
    pub async fn signal_with_start_for_system(
        &self,
        mut request: SignalWithStartRequest,
        delivery: crate::SystemNexusDelivery,
    ) -> Result<SignalWithStartResult> {
        let run = delivery.run_id;
        anyhow::ensure!(
            delivery.proposed == RunKey::derive(request.namespace_id, &request.workflow_id, run)
                && request.request.request_id == delivery.request_id,
            "system Nexus target changed during translation"
        );
        request.run_id = run;
        request.run_key = delivery.proposed;
        request.first_execution_run_id = Some(run);
        request.original_execution_run_id = Some(run);
        self.signal_with_start_body(
            request,
            Some(StartCall::SignalWithStartWorkflowExecution),
            Some(delivery.submission),
        )
        .await
    }

    async fn signal_with_start_body(
        &self,
        mut request: SignalWithStartRequest,
        start_call: Option<StartCall>,
        outbound: Option<OutboundSubmission>,
    ) -> Result<SignalWithStartResult> {
        let mut admitted = false;
        let mut duplicate_signal = None;
        apply_client_cron_signal_backoff(&mut request)?;
        let give_up_at = tokio::time::Instant::now() + SIGNAL_WITH_START_TIMEOUT;
        let mut round = 0u32;
        loop {
            pause_before_round(round, give_up_at).await?;
            round = round.saturating_add(1);
            let resolution = self
                .resolve_conflict(
                    request.namespace_id,
                    &request.workflow_id,
                    &request.request.request_id.0,
                    request.conflict_policy,
                    request.reuse_policy,
                    StartLookup::WithSignal(request.run_key),
                )
                .await?;
            // A retransmission can find this call's own start. Every other
            // call must resolve policy again, even on the same attempt. A
            // duplicate signal must have passed validation on this running
            // target (service/history/api/signalwithstartworkflow/signal_with_start_workflow.go:41-66,319-339
            // and service/history/api/workflow_id_dedup.go:48-76,98-105 @ v1.32.0).
            if let Some(submission) = &outbound
                && let Some(record) = system_request_record(
                    self.repo.as_ref(),
                    request.namespace_id,
                    &request.workflow_id,
                    &request.request.request_id,
                )
                .await?
                && ((record.run_key == request.run_key
                    && committed_by_attempt(&record, submission.authority))
                    || matches!(resolution, ConflictResolution::UseExisting { run_key, .. }
                        if run_key == record.run_key && duplicate_signal == Some(run_key)))
            {
                let Some(answer) = self
                    .pick_lane(record.run_key)
                    .observe_system_request(
                        SystemProof::Recorded {
                            record: Box::new(record),
                            proposed: request.run_key,
                        },
                        submission.clone(),
                    )
                    .await?
                else {
                    continue;
                };
                return Ok(answer);
            }
            let (incumbent, seen) = match resolution {
                ConflictResolution::StartNew { seen } => (None, Some(seen)),
                ConflictResolution::TerminateAndStart { run_key } => (Some(run_key), None),
                ConflictResolution::UseExisting {
                    run_key,
                    run_id,
                    first_execution_run_id,
                } => {
                    // Refusals precede request-id deduplication for this signal
                    // (service/history/api/signalwithstartworkflow/signal_with_start_workflow.go:319-339 @ v1.32.0).
                    let result = self
                        .signal_run(
                            ExecutionRef {
                                namespace_id: request.namespace_id,
                                workflow_id: request.workflow_id.clone(),
                                run_id: Some(run_id),
                            },
                            SignalRequest {
                                signal_name: request.signal_name.clone(),
                                input: request.signal_input.clone(),
                                header: request.header.clone(),
                                links: request.links.clone(),
                                request: request.request.clone(),
                                now: request.now,
                            },
                            DuplicateOrder::AfterRefusals,
                            None,
                            outbound.clone(),
                        )
                        .await;
                    if let Err(error) = &result
                        && self
                            .retry_closed_start(
                                request.namespace_id,
                                &request.workflow_id,
                                run_key,
                                error,
                            )
                            .await?
                    {
                        continue;
                    }
                    let result = result?;
                    match result {
                        CommitResult::Duplicate if outbound.is_some() => {
                            duplicate_signal = Some(run_key);
                            continue;
                        }
                        CommitResult::Applied { .. } | CommitResult::Duplicate => {
                            return Ok(SignalWithStartResult::Signaled {
                                run_key,
                                run_id,
                                first_execution_run_id,
                            });
                        }
                        CommitResult::CurrentExecutionConflict { .. } => continue,
                        CommitResult::Conflict { reason } => {
                            tracing::warn!(%reason, "signal-with-start signal conflicted");
                            continue;
                        }
                    }
                }
                ConflictResolution::Rejected {
                    run_key,
                    run_id,
                    first_execution_run_id,
                    start_request_id,
                    reason,
                } => {
                    return Ok(SignalWithStartResult::Rejected {
                        run_key,
                        run_id,
                        first_execution_run_id,
                        start_request_id,
                        reason,
                    });
                }
                ConflictResolution::DedupRetried {
                    run_key,
                    run_id,
                    first_execution_run_id,
                    ..
                } => {
                    // The run is this call's own proposal, already committed
                    // by an earlier submission of the same call. Public
                    // TERMINATE_EXISTING proposes a fresh run, so it cannot
                    // match its own proposal here. A system reply always
                    // requires the guarded observation above. A public
                    // resubmission reports the run without claiming a start
                    // (service/history/api/signalwithstartworkflow/signal_with_start_workflow.go:41-66,333-339 @ v1.32.0).
                    // A create that loses to another call's run is answered
                    // where the store refuses it, below.
                    if outbound.is_some() {
                        continue;
                    }
                    return Ok(SignalWithStartResult::Signaled {
                        run_key,
                        run_id,
                        first_execution_run_id,
                    });
                }
            };
            self.admit_new_run(start_call, &mut admitted)?;
            let command = Command::SignalWithStart(request.clone());
            let result = match incumbent {
                Some(run_key) => {
                    Box::pin(self.replace_running_run(run_key, command, false, outbound.clone()))
                        .await?
                }
                None => {
                    match self
                        .submit_start(request.run_key, command, seen, false, outbound.clone())
                        .await
                    {
                        // Both deliveries can select absence before the first
                        // reaches the lane. Re-enter guarded verification when
                        // the second finds the proposed run already there.
                        Err(error)
                            if outbound.is_some()
                                && matches!(
                                    error.downcast_ref::<crate::KernelRejected>(),
                                    Some(crate::KernelRejected(
                                        tokeira_kernel::Reject::RunAlreadyExists
                                    ))
                                ) =>
                        {
                            continue;
                        }
                        result => result?,
                    }
                }
            };
            match result {
                CommitResult::Duplicate if outbound.is_some() => continue,
                CommitResult::Applied { .. } | CommitResult::Duplicate => {
                    return Ok(SignalWithStartResult::Started {
                        run_key: request.run_key,
                        run_id: request.run_id,
                        first_execution_run_id: request
                            .first_execution_run_id
                            .unwrap_or(request.run_id),
                    });
                }
                CommitResult::CurrentExecutionConflict {
                    existing_run_key, ..
                } => {
                    // Only a create compares the current run with the one it
                    // saw. v1.32.0 replaces a running workflow by updating
                    // that workflow, so a lost replacement has no winner to
                    // answer from and applies the policies again
                    // (service/history/api/signalwithstartworkflow/signal_with_start_workflow.go:117-151,175-205 @ v1.32.0).
                    //
                    // The refusal itself decides the answer, so it is given
                    // here. By the next round the winner can have closed, with
                    // a successor that is current or only reserved.
                    if incumbent.is_none()
                        && let Some(answer) = self
                            .answer_from_create_winner(
                                existing_run_key,
                                &request.request.request_id,
                                outbound.as_ref(),
                            )
                            .await?
                    {
                        return Ok(answer);
                    }
                    continue;
                }
                CommitResult::Conflict { reason } => {
                    if incumbent.is_none() {
                        tracing::warn!(%reason, "signal-with-start start conflicted");
                    }
                    continue;
                }
            }
        }
    }

    /// The answer to a signal-with-start whose create the store refused in
    /// favour of `winner`, when that run records the call's request ID.
    ///
    /// v1.32.0's refusal carries the winner's whole request-ID map. An ID found
    /// there is answered with the winner's run ID and first run ID as not
    /// started, and no signal is delivered. No policy is consulted, and the
    /// winner may have closed since
    /// (`service/history/api/signalwithstartworkflow/signal_with_start_workflow.go:291-305`;
    /// `common/persistence/sql/errors.go:10-41 @ v1.32.0`). `None` leaves the
    /// call to the policies, as v1.32.0's retry of the whole call does
    /// (`service/history/handler.go:1014-1042 @ v1.32.0`).
    ///
    /// The map is read from the run, never from the refusal: the DSQL store
    /// always leaves `CommitResult::CurrentExecutionConflict::request_ids`
    /// empty, so code that relied on it would pass over the in-memory store and
    /// do nothing in production.
    ///
    /// A delivery to the system endpoint must also prove that its node still
    /// owns the target workflow, so the winner's lane reads the map there, on
    /// the image that a commit under both of the delivery's leases confirms.
    async fn answer_from_create_winner(
        &self,
        winner: RunKey,
        request_id: &tokeira_types::RequestId,
        outbound: Option<&OutboundSubmission>,
    ) -> Result<Option<SignalWithStartResult>> {
        if let Some(submission) = outbound {
            let proof = SystemProof::LostCreate {
                winner,
                request_id: request_id.clone(),
            };
            return self
                .pick_lane(winner)
                .observe_system_request(proof, submission.clone())
                .await;
        }
        // A winner that has been deleted by now leaves the workflow ID free.
        let LoadedRun::Existing(state) = self.repo.load_run(winner).await? else {
            return Ok(None);
        };
        Ok(run_records_request(self.repo.as_ref(), &state, request_id)
            .await?
            .then(|| signaled(&state)))
    }

    /// Deliver a client's signal (SignalWorkflowExecution, or a batch
    /// operation's) to a run. A repeat of a request the run already applied
    /// succeeds as a duplicate, even when the run has since closed, is closing,
    /// or has reached the signal limit (`signal-update-limits` criterion 2.2).
    pub async fn signal_workflow(
        &self,
        execution: ExecutionRef,
        request: SignalRequest,
    ) -> Result<CommitResult> {
        self.signal_run(
            execution,
            request,
            DuplicateOrder::BeforeRefusals,
            None,
            None,
        )
        .await
    }

    /// Deliver a client's signal as [`signal_workflow`](Self::signal_workflow)
    /// does, spending `reservation`, which the caller took for the run key it
    /// resolved before reading any run state.
    pub async fn signal_workflow_reserved(
        &self,
        execution: ExecutionRef,
        request: SignalRequest,
        reservation: SubmitReservation,
    ) -> Result<CommitResult> {
        self.signal_run(
            execution,
            request,
            DuplicateOrder::BeforeRefusals,
            Some(reservation),
            None,
        )
        .await
    }

    /// Deliver a signal to a run, answering its refusals in `order` with its
    /// request id.
    ///
    /// The signal's lane claim is taken as soon as the run key is known and
    /// before any run-state read, so a lane or run at its bound refuses the
    /// signal for the cost of the run-key resolution alone. Every early return
    /// below drops the claim, which gives it back.
    ///
    /// The store calls the signal a duplicate if any request to the run has used
    /// its id. When that was another kind of request, the signal is submitted once
    /// more, to be recorded under an id of its own. The check comes between the two
    /// submissions, so it holds neither the lane nor the run's queue. Nothing is
    /// written before the second one, so a caller that gives up in between leaves
    /// the run as it was, and the second meets every refusal again: the run can
    /// have closed by then.
    async fn signal_run(
        &self,
        execution: ExecutionRef,
        request: SignalRequest,
        order: DuplicateOrder,
        reservation: Option<SubmitReservation>,
        outbound: Option<OutboundSubmission>,
    ) -> Result<CommitResult> {
        // The caller found the run, so it has just been deleted if it is gone.
        let run_key = self
            .repo
            .resolve_execution(&execution)
            .await?
            .ok_or(crate::KernelRejected(tokeira_kernel::Reject::MissingRun))?;
        // A claim the caller took for a run key that no longer resolves here
        // would admit this signal against another run's queue: give it back and
        // claim for the run this resolution names.
        let mut reservation = match reservation {
            Some(reservation) if reservation.run_key() == run_key => reservation,
            stale => {
                drop(stale);
                self.reserve_submit(run_key)?
            }
        };
        let workflow = ExecutionRef {
            run_id: None,
            ..execution
        };
        let request_id = request.request.request_id.clone();
        // Set once the run's record of the request id proves to be another
        // request's. Only a second copy of this signal can then make it a repeat,
        // and that copy has the record this id names.
        let mut own_record: Option<RequestId> = None;
        let applied = |own_record: bool, closed: bool| {
            let (repo, workflow, request_id) = (self.repo.as_ref(), &workflow, &request_id);
            Box::pin(async move {
                if own_record {
                    run_holds_signal_record(repo, run_key, workflow, request_id).await
                } else {
                    run_applied_signal(repo, run_key, workflow, request_id, closed).await
                }
            })
        };
        loop {
            // A workflow that already ATTEMPTED to close (a close command bounced
            // off buffered events with UnhandledCommand) rejects new signals while
            // the retrying WFT is started — otherwise a steady signal stream could
            // keep the close bouncing forever
            // (`IsWorkflowCloseAttempted() && HasStartedWorkflowTask()` →
            // ErrWorkflowClosing, signal_workflow_util.go:63-70 @ v1.32.0).
            if self.close_attempt_tracking.contains(run_key) {
                match self.repo.load_run(run_key).await? {
                    LoadedRun::Existing(state) if state.status.is_open() => {
                        // v1.32.0 checks the count before closing
                        // (`signal_workflow_util.go:53-70 @ v1.32.0`): a run at the
                        // limit goes on to the kernel, whose refusal answers
                        // (`signal-update-limits` criterion 2.3). The lane claim isn't
                        // spent here, so the signal keeps its place in the run's
                        // queue while the check for a repeat reads the store.
                        if state
                            .pending_workflow_task
                            .as_ref()
                            .is_some_and(|pending| pending.started_event_id.is_some())
                            && state.signal_count
                                < tokeira_kernel::limits::MAXIMUM_SIGNALS_PER_EXECUTION
                        {
                            if order == DuplicateOrder::BeforeRefusals
                                && applied(own_record.is_some(), false).await?
                            {
                                return Ok(CommitResult::Duplicate);
                            }
                            return Err(crate::errors::WorkflowClosing.into());
                        }
                    }
                    // The run closed (or vanished) without another successful WFT
                    // completion — drop the stale mark so that their number
                    // stays bounded.
                    _ => self.close_attempt_tracking.remove(run_key),
                }
            }
            let result = self
                .submit_reserved(
                    run_key,
                    Command::Signal(request.clone()),
                    reservation,
                    own_record.clone().map(WorkflowCheck::SignalRecord),
                    outbound.clone(),
                )
                .await;
            match result {
                Ok(CommitResult::Duplicate) if own_record.is_none() => {
                    if applied(false, false).await? {
                        return Ok(CommitResult::Duplicate);
                    }
                    own_record = Some(signal_record_id(run_key, &request_id));
                    reservation = self.reserve_submit(run_key)?;
                }
                Err(error)
                    if order == DuplicateOrder::BeforeRefusals
                        && let Some(refusal) = SignalRefusal::of(&error) =>
                {
                    let closed = refusal == SignalRefusal::RunClosed;
                    return if applied(own_record.is_some(), closed).await? {
                        Ok(CommitResult::Duplicate)
                    } else {
                        Err(error)
                    };
                }
                result => return result,
            }
        }
    }

    /// Clear a run's sticky affinity (`ResetStickyTaskQueue` @ v1.32.0;
    /// sticky raise S5). Any pending sticky-dispatched WFT keeps its
    /// schedule-to-start deadline — the reset only drops the affinity, so a
    /// parked sticky task still times out onto the normal queue.
    pub async fn reset_sticky_task_queue(&self, execution: ExecutionRef) -> Result<CommitResult> {
        let run_key = self
            .repo
            .resolve_execution(&execution)
            .await?
            .ok_or(crate::KernelRejected(tokeira_kernel::Reject::MissingRun))?;
        self.submit(run_key, reset_sticky_task_queue(self.clock.now()))
            .await
    }

    /// Forcibly terminate a workflow execution.
    pub async fn terminate_workflow(
        &self,
        execution: ExecutionRef,
        request: TerminateRequest,
    ) -> Result<CommitResult> {
        let run_key = self
            .repo
            .resolve_execution(&execution)
            .await?
            .ok_or(crate::KernelRejected(tokeira_kernel::Reject::MissingRun))?;
        self.submit(run_key, Command::Terminate(request)).await
    }

    /// Terminate an open workflow if necessary, then authoritatively delete the
    /// exact run selected by the edge.
    ///
    /// Temporal terminates an open target for deletion before removing the
    /// execution (service/history/api/deleteworkflow/api.go:49-81,
    /// service/history/deletemanager/delete_manager.go:184-203 @ v1.32.0).
    /// The termination commits through the lane so it can clear buffered
    /// queries even if the caller leaves before the repository purge.
    pub async fn delete_workflow(
        &self,
        run_key: RunKey,
        request: DeleteWorkflowRequest,
    ) -> Result<WorkflowDeletion> {
        self.delete_workflow_target(run_key, request, false).await
    }

    /// Delete the selected run. When the caller resolved an empty run ID,
    /// confirm a closed target is still current before making it unreachable
    /// (service/history/api/deleteworkflow/api.go:25-52 @ v1.32.0).
    ///
    /// Cancellation can stop admission. Once the lane can commit a termination
    /// for deletion, caller departure no longer cancels the attempt. A stop,
    /// shard move or store failure before removal can leave the run terminated.
    /// Retry with the same run ID to avoid deleting a successor.
    pub async fn delete_workflow_target(
        &self,
        run_key: RunKey,
        request: DeleteWorkflowRequest,
        require_current: bool,
    ) -> Result<WorkflowDeletion> {
        let LoadedRun::Existing(state) = self.repo.load_run(run_key).await? else {
            return Err(WorkflowDeletionNotFound { run_key }.into());
        };
        let bundle = if state.status.is_open() {
            self.ready().await?;
            self.shard_id_for(run_key).await?
        } else {
            self.execution_home(&state)
        };
        let deletion = RunDeletion {
            run_key,
            progress: Arc::new(DeletionProgress {
                origin: ChannelTraceContext::capture_current(),
                namespace_id: state.namespace_id,
                workflow_id: state.workflow_id.clone(),
                run_id: state.run_id,
                waiting: self.buffered_queries.clone(),
                needs_removal: AtomicBool::new(false),
            }),
            bundle,
            request,
            repo: self.repo.clone(),
            shard_owner: self.shard_owner.clone(),
            runtime_drain: self.runtime_drain.clone(),
            lane: self.pick_lane(run_key).clone(),
            lane_id: lane_index_for_run_key(run_key, self.lanes.len()),
            max_conflicts: self.config.max_occ_retries,
            stopping: self.runtime_shutdown.cancellation_token(),
            purger: self.purger.clone(),
            workflow_timeout_tracking: self.workflow_timeout_tracking.clone(),
            wft_timeout_tracking: self.wft_timeout_tracking.clone(),
            activity_tracking: self.activity_tracking.clone(),
            nexus_timeout_tracking: self.nexus_timeout_tracking.clone(),
            completion_callback_tracking: self.completion_callback_tracking.clone(),
            update_registry: self.update_registry.clone(),
            close_attempt_tracking: self.close_attempt_tracking.clone(),
            broker: self.broker.clone(),
            activity_broker: self.activity_broker.clone(),
            nexus_task_broker: self.nexus_task_broker.clone(),
        };
        // Before admission neither a queued termination nor a removal can
        // commit. Dropping this future still cancels a wait for the home.
        if require_current && !state.status.is_open() {
            deletion.confirm_current().await?;
        }
        let first = deletion.admit(&state).await?;
        drop(state);
        let place = crate::batch::BATCH_TARGET_PERMIT.try_with(Arc::clone).ok();
        self.runtime_shutdown
            .spawn(async move {
                let _place = place;
                deletion.finish(first, require_current).await
            })
            .await
            .map_err(|error| anyhow!("workflow deletion task failed: {error}"))?
    }

    /// Apply the selected options under the run fence, so that a priority patch
    /// keeps what another client has just changed in the fields it leaves out.
    /// The optional implied pin is validated even when the mask leaves the
    /// override unchanged.
    /// `reactivation` comes from the requested override. An implied pin
    /// supplies its own observation each time the run is reloaded.
    pub async fn update_workflow_execution_options(
        &self,
        execution: ExecutionRef,
        versioning_override: VersioningOverrideChange,
        priority: FieldChange<tokeira_kernel::PriorityPatch>,
        request: RequestContext,
        implied_pin: Option<ImpliedPin>,
        reactivation: VersionReactivation,
    ) -> Result<CommitResult> {
        let run_key = self
            .repo
            .resolve_execution(&execution)
            .await?
            .ok_or(crate::KernelRejected(tokeira_kernel::Reject::MissingRun))?;
        let update = UpdateExecutionOptionsRequest {
            versioning_override,
            completion_callbacks: FieldChange::Unchanged,
            priority,
            attached_completion_callbacks: Vec::new(),
            attached_links: Vec::new(),
            attached_request_id: None,
            request,
            now: self.clock.now(),
            completion_callback_limit: None,
        };
        // A slow registry lookup must not hold up other runs on the lane.
        // Reprepare from the original request if the lane observes a newer
        // run. This is another OCC conflict, so the lane's retry limit also
        // bounds the number of times we can lose this race.
        let mut retries = 0;
        loop {
            let (resolved, inferred_at, reactivation) = if let Some(pin) = &implied_pin {
                let (resolved, seq, reactivation) = self
                    .prepare_implied_pin(run_key, update.clone(), pin)
                    .await?;
                (resolved, Some(seq), reactivation)
            } else {
                (update.clone(), None, reactivation)
            };
            // An unselected override can supply eligibility for a different
            // merged pin. Its generation says nothing about that target
            // (service/history/api/updateworkflowoptions/api.go:85-107,123-125 @ v1.32.0).
            let reactivation = match (&resolved.versioning_override, reactivation) {
                (VersioningOverrideChange::Unchanged, VersionReactivation::Observed(_)) => {
                    VersionReactivation::Unchecked
                }
                _ => reactivation,
            };
            let check = crate::lane::WorkflowCheck::Options {
                inferred_at,
                reactivation: if reactivation == VersionReactivation::Skip {
                    None
                } else {
                    self.deployment_registry()
                        .map(|registry| Box::new((registry, reactivation)))
                },
            };
            let result = self
                .submit_admitted(
                    run_key,
                    Command::UpdateExecutionOptions(resolved),
                    false,
                    None,
                    Some(check),
                    None,
                    None,
                )
                .await;
            if retries >= self.config.max_occ_retries
                || !matches!(&result, Err(error) if error.is::<crate::lane::StaleImpliedPin>())
            {
                return result;
            }
            retries += 1;
        }
    }

    async fn prepare_implied_pin(
        &self,
        run_key: RunKey,
        mut update: UpdateExecutionOptionsRequest,
        pin: &ImpliedPin,
    ) -> Result<(
        UpdateExecutionOptionsRequest,
        TransitionSeq,
        VersionReactivation,
    )> {
        // Even when the mask excludes the pin, inference and membership
        // precede merge errors (service/history/api/updateworkflowoptions/api.go:55-94 @ v1.32.0).
        let LoadedRun::Existing(state) = self.repo.load_run(run_key).await? else {
            return Err(crate::KernelRejected(tokeira_kernel::Reject::MissingRun).into());
        };
        if !state.is_open() {
            return Err(
                crate::KernelRejected(tokeira_kernel::Reject::RunClosed(state.status)).into(),
            );
        }
        let version = tokeira_kernel::implied_pinned_version(&state)
            .map_err(crate::KernelRejected)?
            .ok_or_else(|| {
                crate::InvalidWorkflowOptions(
                    tokeira_kernel::Reject::MissingPinnedVersion.to_string(),
                )
            })?;
        let mut reactivation = VersionReactivation::Skip;
        if let Some(registry) = self.deployment_registry() {
            reactivation = registry
                .validate_pinned_workflow_version(
                    state.namespace_id,
                    &state.task_queue.0,
                    &version.deployment_name,
                    &version.build_id,
                )
                .await?;
        }
        if let Some(fault) = &pin.merge_fault {
            return Err(crate::InvalidWorkflowOptions(fault.clone()).into());
        }
        let set: Option<fn(_) -> _> = match update.versioning_override {
            VersioningOverrideChange::SetImpliedPinned => Some(VersioningOverrideChange::Set),
            VersioningOverrideChange::SetImpliedPinnedAndRecord => {
                Some(VersioningOverrideChange::SetAndRecord)
            }
            _ => None,
        };
        if let Some(set) = set {
            let version = version.clone();
            // Only PINNED supplies a target, even though both forms
            // require membership (common/worker_versioning/worker_versioning.go:654-689,821-829 @ v1.32.0).
            let value = if pin.behavior == PinnedOverrideBehavior::Pinned as i32 {
                tokeira_kernel::VersioningOverride::Pinned { version }
            } else {
                tokeira_kernel::VersioningOverride::PinnedUnrecognised {
                    version,
                    behavior: pin.behavior,
                }
            };
            update.versioning_override = set(value);
        }
        Ok((update, state.transition_seq, reactivation))
    }

    /// Request cooperative cancellation of a workflow.
    pub async fn cancel_workflow(
        &self,
        execution: ExecutionRef,
        request: tokeira_kernel::CancelRequest,
    ) -> Result<CommitResult> {
        let run_key = self
            .repo
            .resolve_execution(&execution)
            .await?
            .ok_or(crate::KernelRejected(tokeira_kernel::Reject::MissingRun))?;
        self.submit(run_key, Command::Cancel(request)).await
    }

    /// Pause a workflow execution so no new workflow tasks are dispatched.
    pub async fn pause_workflow(
        &self,
        execution: ExecutionRef,
        request: PauseWorkflowRequest,
    ) -> Result<CommitResult> {
        let run_key = self
            .repo
            .resolve_execution(&execution)
            .await?
            .ok_or(crate::KernelRejected(tokeira_kernel::Reject::MissingRun))?;
        self.submit(run_key, Command::PauseWorkflow(request)).await
    }

    /// Resume a paused workflow execution. The committed transition carries the
    /// wakeup workflow-task dispatch op, which flows through the standard
    /// post-commit broker path like any other mutation.
    pub async fn unpause_workflow(
        &self,
        execution: ExecutionRef,
        request: UnpauseWorkflowRequest,
    ) -> Result<CommitResult> {
        let run_key = self
            .repo
            .resolve_execution(&execution)
            .await?
            .ok_or(crate::KernelRejected(tokeira_kernel::Reject::MissingRun))?;
        self.submit(run_key, Command::UnpauseWorkflow(request))
            .await
    }

    /// Pause every pending activity selected by one workflow-scoped request.
    /// Selector evaluation and mutation occur inside the kernel transition, so
    /// type targeting cannot expose partial success.
    pub async fn pause_activities(
        &self,
        run_key: RunKey,
        request: tokeira_kernel::PauseActivityRequest,
    ) -> Result<CommitResult> {
        self.submit(run_key, Command::PauseActivity(request)).await
    }

    /// Update options for every matching pending activity in one transition.
    ///
    /// A restore also returns the last selected schedule's options. Reading
    /// them before submission keeps a history read failure from turning a
    /// committed restore into an error response
    /// (service/history/api/updateactivityoptions/api.go:64-89,340-382 @ v1.32.0).
    pub async fn update_activity_options(
        &self,
        run_key: RunKey,
        request: UpdateActivitiesOptionsRequest,
    ) -> Result<(
        CommitResult,
        Option<tokeira_kernel::ActivityOriginalOptions>,
    )> {
        let LoadedRun::Existing(state) = self.repo.load_run(run_key).await? else {
            return Err(crate::KernelRejected(tokeira_kernel::Reject::MissingRun).into());
        };
        let original_options = if request.restore_original_options {
            self.original_activity_options(run_key, &state, &request.target)
                .await?
        } else {
            std::collections::BTreeMap::new()
        };
        let mut reschedule_at = std::collections::BTreeMap::new();
        for activity in state
            .activities
            .values()
            .filter(|activity| request.target.matches(activity))
            .filter(|activity| activity.started_at.is_none())
        {
            // Attempt 1 keeps its schedule, including after an attempt reset:
            // applying initial_interval would introduce a spurious delay
            // (service/history/workflow/activity.go:229-230 @ v1.32.0).
            let backoff_for = |policy: Option<&tokeira_types::RetryPolicy>| -> Duration {
                if activity.attempt <= 1 {
                    Duration::ZERO
                } else {
                    // Options updates recompute for the current attempt, one
                    // exponential step beyond the delay that scheduled it
                    // (service/history/workflow/activity.go:232,
                    // common/backoff/retry.go:178-183 @ v1.32.0).
                    policy
                        .map(|policy| crate::retry::compute_retry_backoff(policy, activity.attempt))
                        .unwrap_or(Duration::ZERO)
                }
            };
            let new_policy = if request.restore_original_options {
                original_options
                    .get(&activity.activity_id)
                    .and_then(|options| options.retry_policy.clone())
            } else {
                patched_retry_policy(activity.retry_policy.clone(), &request.retry_policy)?
            };
            let new_backoff = backoff_for(new_policy.as_ref());
            // A timeout does not advance the completion timestamp, so undoing
            // the previous backoff would recover the wrong anchor. Nil reads as
            // the Unix epoch; attempt 1 and nonpositive intervals keep ScheduledTime
            // (service/history/workflow/activity.go:229-242 @ v1.32.0).
            let scheduled_at = if activity.attempt > 1 && new_backoff.is_positive() {
                deadline_after(
                    activity
                        .last_attempt_complete_time
                        .unwrap_or(OffsetDateTime::UNIX_EPOCH),
                    new_backoff,
                )
            } else {
                activity.current_attempt_scheduled_at.unwrap_or(request.now)
            };
            reschedule_at.insert(activity.activity_id.clone(), scheduled_at);
        }

        let result = self
            .submit(
                run_key,
                Command::UpdateActivityOptions(tokeira_kernel::UpdateActivityOptionsRequest {
                    target: request.target,
                    task_queue: request.task_queue,
                    schedule_to_close_timeout: request.schedule_to_close_timeout,
                    schedule_to_start_timeout: request.schedule_to_start_timeout,
                    start_to_close_timeout: request.start_to_close_timeout,
                    heartbeat_timeout: request.heartbeat_timeout,
                    retry_policy: request.retry_policy,
                    priority: request.priority,
                    original_options: original_options.clone(),
                    restore_original_options: request.restore_original_options,
                    reschedule_at: reschedule_at.clone(),
                    request: request.request,
                    now: request.now,
                }),
            )
            .await?;

        // A selected activity can finish before the lane applies the
        // command. Return the last one actually restored in ID order. Only an
        // applied command has an image to tell.
        let restored = original_options
            .into_iter()
            .rev()
            .find_map(|(id, options)| match &result {
                CommitResult::Applied { new_state } if !new_state.activities.contains_key(&id) => {
                    None
                }
                _ => Some(options),
            });
        Ok((result, restored))
    }

    /// Unpause matching activities and apply the optional reset controls.
    pub async fn unpause_activities(
        &self,
        run_key: RunKey,
        request: UnpauseActivitiesRequest,
    ) -> Result<CommitResult> {
        let dispatch_at =
            jittered_dispatch_at(request.now, request.jitter, self.identities.as_ref());
        self.submit(
            run_key,
            Command::UnpauseActivity(tokeira_kernel::UnpauseActivityRequest {
                target: request.target,
                reset_attempts: request.reset_attempts,
                reset_heartbeat: request.reset_heartbeat,
                dispatch_at,
                request: request.request,
                now: request.now,
            }),
        )
        .await
    }

    /// Reset matching activities, resolving original options from schedule
    /// history before the deterministic kernel transition when requested.
    pub async fn reset_activities(
        &self,
        run_key: RunKey,
        request: ResetActivitiesRequest,
    ) -> Result<CommitResult> {
        let original_options = if request.restore_original_options {
            let LoadedRun::Existing(state) = self.repo.load_run(run_key).await? else {
                return Err(crate::KernelRejected(tokeira_kernel::Reject::MissingRun).into());
            };
            self.original_activity_options(run_key, &state, &request.target)
                .await?
        } else {
            std::collections::BTreeMap::new()
        };
        let dispatch_at =
            jittered_dispatch_at(request.now, request.jitter, self.identities.as_ref());
        self.submit(
            run_key,
            Command::ResetActivity(tokeira_kernel::ResetActivityRequest {
                target: request.target,
                reset_heartbeat: request.reset_heartbeat,
                keep_paused: request.keep_paused,
                dispatch_at,
                original_options,
                restore_original_options: request.restore_original_options,
                request: request.request,
                now: request.now,
            }),
        )
        .await
    }

    async fn original_activity_options(
        &self,
        run_key: RunKey,
        state: &tokeira_kernel::WorkflowState,
        target: &ActivityControlTarget,
    ) -> Result<std::collections::BTreeMap<String, tokeira_kernel::ActivityOriginalOptions>> {
        let mut options = std::collections::BTreeMap::new();
        for activity in state
            .activities
            .values()
            .filter(|activity| target.matches(activity))
        {
            // Read the schedule event by its id, with the one lookup that
            // returns only the batch holding it (`history-pagination` criterion
            // 2.8; `activity-inputs-from-history` criterion 2.3).
            let event_id = activity.schedule_event_id;
            let Some(scheduled) = self.repo.read_history_event(run_key, event_id).await? else {
                // The run may have been deleted since `state` was read.
                return Err(crate::signal_limits::missing_event(
                    self.repo.as_ref(),
                    run_key,
                    event_id,
                )
                .await);
            };
            let HistoryEventKind::ActivityTaskScheduled {
                task_queue,
                retry_policy,
                schedule_to_close_timeout,
                schedule_to_start_timeout,
                start_to_close_timeout,
                heartbeat_timeout,
                priority,
                ..
            } = &scheduled.kind
            else {
                return Err(anyhow!("activity schedule event has invalid type"));
            };
            options.insert(
                activity.activity_id.clone(),
                tokeira_kernel::ActivityOriginalOptions {
                    task_queue: task_queue.clone(),
                    schedule_to_close_timeout: *schedule_to_close_timeout,
                    schedule_to_start_timeout: *schedule_to_start_timeout,
                    start_to_close_timeout: *start_to_close_timeout,
                    heartbeat_timeout: *heartbeat_timeout,
                    retry_policy: retry_policy.clone(),
                    priority: priority.clone(),
                },
            );
        }
        Ok(options)
    }

    // A closed run may still satisfy deduplication or reject reuse. Both
    // answers belong to its successor once the lease has moved, even before
    // the successor can be read (service/history/api/consistency_checker.go:257-272 @ v1.32.0).
    async fn confirm_start_target(
        &self,
        namespace_id: NamespaceId,
        workflow_id: &tokeira_types::WorkflowId,
        selected: RunKey,
    ) -> Result<()> {
        if self
            .repo
            .lookup_run(namespace_id, workflow_id, None)
            .await?
            .map(|run| run.current())
            != Some(selected)
        {
            return Err(crate::CurrentRunChanged.into());
        }
        Ok(())
    }

    async fn retry_closed_start(
        &self,
        namespace_id: NamespaceId,
        workflow_id: &tokeira_types::WorkflowId,
        selected: RunKey,
        error: &anyhow::Error,
    ) -> Result<bool> {
        // Temporal holds the lease through the decision to attach. A close
        // before our fenced submission means the reuse policy must decide
        // again, even if the pointer stayed put. Only a refused command can
        // safely re-enter resolution (service/history/api/signalwithstartworkflow/api.go:35-52,78-85
        // and service/history/api/multioperation/api.go:189-232 @ v1.32.0).
        // A run deleted before the submission took no command either, and the
        // policies then see what is left of the workflow.
        let deleted = matches!(
            error.downcast_ref::<crate::KernelRejected>(),
            Some(crate::KernelRejected(tokeira_kernel::Reject::MissingRun))
        );
        if !deleted && !refused_by_closed_run(error) {
            return Ok(false);
        }
        self.confirm_start_target(namespace_id, workflow_id, selected)
            .await?;
        Ok(true)
    }

    /// Decide how a start/signal-with-start should proceed given the target
    /// WorkflowId's current and historical runs.
    ///
    /// Two tiers, in order:
    /// 1. If there is a *currently-open* run for this WorkflowId, the
    ///    `WorkflowIdConflictPolicy` decides: Fail → Rejected, UseExisting →
    ///    reuse it, TerminateExisting → atomic replacement. Reuse policy never
    ///    enters into it, because reuse only concerns *closed* runs.
    /// 2. Otherwise the `WorkflowIdReusePolicy` is evaluated against the latest
    ///    run: AllowDuplicate always permits, AllowDuplicateFailedOnly permits
    ///    only when the prior run ended in a non-success terminal state
    ///    (Failed/Cancelled/Terminated/TimedOut), and RejectDuplicate refuses.
    ///
    /// The open-run lookup uses the current-execution pointer while the reuse
    /// check uses `find_latest_run`; both reload the run because the pointer can
    /// race a just-closed run, and the status read must come from authoritative
    /// state, not the index. Signal-with-start restricts deduplication to the
    /// same proposed run: a new call that finds a run here signals or replaces it
    /// even with the same request id
    /// (service/history/api/signalwithstartworkflow/signal_with_start_workflow.go:41-75,117-140 @ v1.32.0).
    /// Only a create that the store refuses is answered from the winning run's
    /// request ids, by `answer_from_create_winner`.
    async fn resolve_conflict(
        &self,
        namespace_id: NamespaceId,
        workflow_id: &tokeira_types::WorkflowId,
        request_id: &str,
        conflict_policy: WorkflowIdConflictPolicy,
        reuse_policy: WorkflowIdReusePolicy,
        lookup: StartLookup,
    ) -> Result<ConflictResolution> {
        let dedupe_run = match lookup {
            StartLookup::WithSignal(key) => Some(key),
            _ => None,
        };
        let current_execution = ExecutionRef {
            namespace_id,
            workflow_id: workflow_id.clone(),
            run_id: None,
        };
        if let Some(run_key) = self.repo.resolve_execution(&current_execution).await? {
            let LoadedRun::Existing(state) = self.repo.load_run(run_key).await? else {
                // The pointer outlived its run. It is still what the commit
                // compares, or a start could never pass it.
                return Ok(ConflictResolution::StartNew {
                    seen: CurrentRunSeen::Run(run_key),
                });
            };
            let start_request_id = read_start_request_id(self.repo.as_ref(), &state).await?;
            if state.status.is_open() {
                // A start whose request ID this run records is deduplicated
                // against it before any conflict policy applies
                // (`handleConflict`, startworkflow/api.go:338-359 @ v1.32.0).
                if let Some(started_by_request) =
                    recorded_request(&state, &start_request_id, request_id, dedupe_run)
                {
                    return Ok(ConflictResolution::DedupRetried {
                        run_key,
                        run_id: state.run_id,
                        first_execution_run_id: state.first_run(),
                        execution_status: state.status,
                        started_by_request,
                    });
                }
                return Ok(match conflict_policy {
                    WorkflowIdConflictPolicy::Fail => ConflictResolution::Rejected {
                        run_key,
                        run_id: state.run_id,
                        first_execution_run_id: state.first_run(),
                        start_request_id: start_request_id.clone(),
                        reason: StartRejectReason::ConflictPolicyFail,
                    },
                    WorkflowIdConflictPolicy::UseExisting => ConflictResolution::UseExisting {
                        run_key,
                        run_id: state.run_id,
                        first_execution_run_id: state.first_run(),
                    },
                    WorkflowIdConflictPolicy::TerminateExisting => {
                        ConflictResolution::TerminateAndStart { run_key }
                    }
                });
            }
        }

        let Some(run_key) = self.repo.find_latest_run(namespace_id, workflow_id).await? else {
            return Ok(ConflictResolution::StartNew {
                seen: CurrentRunSeen::Absent,
            });
        };
        // The policies below are applied to this run alone, so the start's
        // commit is refused if another run has become current by then.
        let start_new = ConflictResolution::StartNew {
            seen: CurrentRunSeen::Run(run_key),
        };
        let LoadedRun::Existing(state) = self.repo.load_run(run_key).await? else {
            return Ok(start_new);
        };
        let start_request_id = read_start_request_id(self.repo.as_ref(), &state).await?;
        if state.status.is_open() {
            if let Some(started_by_request) =
                recorded_request(&state, &start_request_id, request_id, dedupe_run)
            {
                return Ok(ConflictResolution::DedupRetried {
                    run_key,
                    run_id: state.run_id,
                    first_execution_run_id: state.first_run(),
                    execution_status: state.status,
                    started_by_request,
                });
            }
            return Ok(match conflict_policy {
                WorkflowIdConflictPolicy::Fail => ConflictResolution::Rejected {
                    run_key,
                    run_id: state.run_id,
                    first_execution_run_id: state.first_run(),
                    start_request_id: start_request_id.clone(),
                    reason: StartRejectReason::ConflictPolicyFail,
                },
                WorkflowIdConflictPolicy::UseExisting => ConflictResolution::UseExisting {
                    run_key,
                    run_id: state.run_id,
                    first_execution_run_id: state.first_run(),
                },
                WorkflowIdConflictPolicy::TerminateExisting => {
                    ConflictResolution::TerminateAndStart { run_key }
                }
            });
        }

        if !matches!(lookup, StartLookup::Plain) {
            self.confirm_start_target(namespace_id, workflow_id, run_key)
                .await?;
        }

        // A start whose request ID THIS (now closed) run records is
        // deduplicated against it before any reuse policy: `handleConflict`
        // consults the current run's request IDs whether it is open or closed
        // (startworkflow/api.go:338-359 @ v1.32.0). Without this, a
        // network-retried start after a fast-closing first run would silently
        // create a second run.
        if let Some(started_by_request) =
            recorded_request(&state, &start_request_id, request_id, dedupe_run)
        {
            return Ok(ConflictResolution::DedupRetried {
                run_key,
                run_id: state.run_id,
                first_execution_run_id: state.first_run(),
                execution_status: state.status,
                started_by_request,
            });
        }

        Ok(match reuse_policy {
            // TerminateIfRunning governs a RUNNING conflict (migrated to a
            // TERMINATE_EXISTING conflict policy before the kernel start); a
            // CLOSED-run conflict simply allows reuse, like AllowDuplicate.
            WorkflowIdReusePolicy::AllowDuplicate | WorkflowIdReusePolicy::TerminateIfRunning => {
                start_new
            }
            WorkflowIdReusePolicy::AllowDuplicateFailedOnly => {
                if matches!(
                    state.status,
                    tokeira_types::ExecutionStatus::Failed
                        | tokeira_types::ExecutionStatus::Cancelled
                        | tokeira_types::ExecutionStatus::Terminated
                        | tokeira_types::ExecutionStatus::TimedOut
                ) {
                    start_new
                } else {
                    ConflictResolution::Rejected {
                        run_key,
                        run_id: state.run_id,
                        first_execution_run_id: state.first_run(),
                        start_request_id: start_request_id.clone(),
                        reason: StartRejectReason::ReuseAllowFailedOnly,
                    }
                }
            }
            WorkflowIdReusePolicy::RejectDuplicate => ConflictResolution::Rejected {
                run_key,
                run_id: state.run_id,
                first_execution_run_id: state.first_run(),
                start_request_id: start_request_id.clone(),
                reason: StartRejectReason::ReuseRejectDuplicate,
            },
        })
    }
}

/// Whether the run had closed when it was given the command, which then changed
/// nothing.
fn refused_by_closed_run(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<crate::KernelRejected>(),
        Some(crate::KernelRejected(tokeira_kernel::Reject::RunClosed(_)))
    )
}

/// Wait before another round of a signal-with-start that lost a race, or fail
/// the call once `give_up_at` has passed.
///
/// v1.32.0 repeats the whole call at once for as long as its context lives
/// (`service/history/handler.go:1014-1042 @ v1.32.0`). A caller's own deadline
/// drops this future. The first rounds follow each other at once here too; a
/// call that loses more of them pauses, so that it can't spin on the store.
async fn pause_before_round(round: u32, give_up_at: tokio::time::Instant) -> Result<()> {
    let now = tokio::time::Instant::now();
    if now >= give_up_at {
        return Err(tonic::Status::deadline_exceeded("context deadline exceeded").into());
    }
    if let Some(paused) = round.checked_sub(IMMEDIATE_ROUNDS) {
        let pause = std::time::Duration::from_millis(1 << paused.min(6));
        tokio::time::sleep_until(give_up_at.min(now + pause)).await;
    }
    Ok(())
}

/// The answer that reports `state`'s run to a signal-with-start as found, not
/// started.
pub(crate) fn signaled(state: &tokeira_kernel::WorkflowState) -> SignalWithStartResult {
    SignalWithStartResult::Signaled {
        run_key: state.run_key,
        run_id: state.run_id,
        first_execution_run_id: state.first_run(),
    }
}

/// The request id that authored a run's start event, for start
/// deduplication and already-started details.
async fn read_start_request_id<R: RunRepository>(
    repo: &R,
    state: &tokeira_kernel::WorkflowState,
) -> Result<String> {
    if let Some((id, _)) = state
        .request_id_infos
        .iter()
        .find(|(_, info)| info.event_type == tokeira_kernel::EVENT_TYPE_WORKFLOW_EXECUTION_STARTED)
    {
        return Ok(id.clone());
    }
    // Signal-with-start uses one request id for two events. Describe's
    // signal projection can replace that map entry, so event 1 remains the
    // authority for start deduplication and already-started details
    // (service/history/api/workflow_id_dedup.go:238-256; service/history/api/describeworkflow/api.go:295-306 @ v1.32.0).
    Ok(repo
        .read_history(state.run_key, 0, 1)
        .await?
        .first()
        .and_then(|event| match &event.kind {
            HistoryEventKind::WorkflowExecutionStarted { request_id, .. }
            | HistoryEventKind::WorkflowExecutionStartedV2 { request_id, .. }
            | HistoryEventKind::WorkflowExecutionStartedV3 { request_id, .. } => {
                Some(request_id.clone())
            }
            _ => None,
        })
        .unwrap_or_default())
}

/// Whether the run itself holds `request_id` as its start's, an attached
/// start's or an update's: what v1.32.0's refusal of a create carries
/// (`common/persistence/sql/errors.go:10-41 @ v1.32.0`). No later run can take
/// an ID away from it, unlike the request record, which names one run only.
pub(crate) async fn run_records_request<R: RunRepository>(
    repo: &R,
    state: &tokeira_kernel::WorkflowState,
    request_id: &tokeira_types::RequestId,
) -> Result<bool> {
    let start = read_start_request_id(repo, state).await?;
    Ok(recorded_request(state, &start, &request_id.0, None).is_some())
}

/// Whether `state`'s run records `request_id` for start deduplication, and if
/// so whether the ID authored the run's start event (`Some(true)`) or another
/// event (`Some(false)`).
///
/// v1.32.0 looks the start's request ID up among every ID attached to the
/// current run: the one that started it, each one a later start attached under
/// `USE_EXISTING`, and each update's
/// (`service/history/api/startworkflow/api.go:338-359`;
/// `service/history/workflow/mutable_state_impl.go:2584-2601, 5640-5643,
/// 5717-5721, 5897-5917 @ v1.32.0`). A signal's request ID is not among them:
/// Tokeira keeps signal IDs in the same map for Describe, so entries of the
/// signaled event type are passed over, and a signal that reused an attached or
/// update ID has left that entry alone. An update that reused the start's own ID
/// has replaced the start's entry, so that ID then answers `Some(false)`, as
/// v1.32.0's does.
///
/// `dedupe_run` is signal-with-start's, and names the run that call is itself
/// creating. v1.32.0's signal-with-start signals a running workflow and
/// otherwise creates a run, without looking among the run's start, attached
/// and update request IDs; it skips a signal whose request ID the run already
/// holds as a signal's, which a run created by signal-with-start does
/// (`signalwithstartworkflow/signal_with_start_workflow.go:42-66, 333-339`;
/// `service/history/api/create_workflow_util.go:76-77 @ v1.32.0`). So while it
/// resolves policy, signal-with-start recognises only its own run, already
/// committed under its own start request ID, and leaves any other run to the
/// policies.
///
/// A signal-with-start whose create loses a race passes `None`, as a start
/// does: v1.32.0 then reads the winning run's whole request-ID map and answers
/// `started = false` for an ID found there (`:291-305`).
pub fn recorded_request(
    state: &tokeira_kernel::WorkflowState,
    start_request_id: &str,
    request_id: &str,
    dedupe_run: Option<RunKey>,
) -> Option<bool> {
    if request_id.is_empty() || dedupe_run.is_some_and(|expected| expected != state.run_key) {
        return None;
    }
    if dedupe_run.is_some() {
        return (start_request_id == request_id).then_some(true);
    }
    // The entry's event type decides, as in v1.32.0, so an update that reused
    // the start's ID, and so replaced its entry, answers `started = false`
    // (`AttachRequestID`, mutable_state_impl.go:2584-2601;
    // startworkflow/api.go:340-358 @ v1.32.0). A signal's entry is passed over,
    // and the run's start event then stands in for an entry the signal replaced.
    match state
        .request_id_infos
        .get(request_id)
        .filter(|info| info.event_type != tokeira_kernel::EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED)
    {
        Some(info) => {
            Some(info.event_type == tokeira_kernel::EVENT_TYPE_WORKFLOW_EXECUTION_STARTED)
        }
        None => (start_request_id == request_id).then_some(true),
    }
}

impl<R> TokeiraRuntime<R>
where
    R: RunRepository + 'static,
{
    /// The successor identity is fixed before either history is built. Only a
    /// size refusal may expose a closed incumbent before the new run is current.
    async fn replace_running_run(
        &self,
        incumbent: RunKey,
        command: Command,
        reserve_poller: bool,
        outbound: Option<OutboundSubmission>,
    ) -> Result<CommitResult> {
        let (new_key, new_id, request) = match &command {
            Command::Start(start) => (start.run_key, start.run_id, &start.request),
            Command::StartAndUpdate(start) => (
                start.start.run_key,
                start.start.run_id,
                &start.start.request,
            ),
            Command::SignalWithStart(start) => (start.run_key, start.run_id, &start.request),
            _ => unreachable!("replacement carries a start command"),
        };
        let LoadedRun::Existing(state) = self.repo.load_run(incumbent).await? else {
            return Ok(CommitResult::Conflict {
                reason: "replacement incumbent changed".into(),
            });
        };
        let mut context = request.clone();
        // Keep the start request id free for the new run, and retain the old
        // termination's stable identity across retries.
        context.request_id = tokeira_types::RequestId(format!(
            "conflict-terminate:{}:{}",
            request.request_id.0, state.run_id.0
        ));
        let terminate = replacement_termination(new_id, context, self.clock.now());
        match self
            .submit_replacement(
                incumbent,
                Command::Terminate(terminate),
                command.clone(),
                reserve_poller,
                outbound.clone(),
            )
            .await
        {
            // The incumbent closed in a commit of its own, so another call can
            // start and even close a run before this start commits.
            Err(error) if error.is::<ReplacementSizeFallback>() => {
                let seen = Some(CurrentRunSeen::Run(incumbent));
                self.submit_start(new_key, command, seen, reserve_poller, outbound)
                    .await
            }
            Err(error)
                if matches!(
                    command,
                    Command::SignalWithStart(_) | Command::StartAndUpdate(_)
                ) =>
            {
                if self
                    .retry_closed_start(state.namespace_id, &state.workflow_id, incumbent, &error)
                    .await?
                {
                    // Both replacement callers discard the provisional start
                    // on a conflict before re-evaluating the ID policies.
                    return Ok(CommitResult::Conflict {
                        reason: "replacement incumbent closed".into(),
                    });
                }
                Err(error)
            }
            result => result,
        }
    }
}

/// Match the history service's replacement event independently of the caller.
/// The request identity remains caller-selected for durable deduplication.
/// See service/history/api/workflow_id_dedup.go:207-236 and
/// common/payloads/payloads.go:15-19 @ v1.32.0.
pub(crate) fn replacement_termination(
    new_run_id: RunId,
    request: RequestContext,
    now: OffsetDateTime,
) -> TerminateRequest {
    let mut payload = tokeira_types::Payload::new(
        serde_json::to_vec(&format!("terminated by new runID: {}", new_run_id.0))
            .expect("a string always encodes as JSON"),
    );
    payload
        .metadata
        .insert("encoding".into(), "json/plain".into());
    TerminateRequest {
        first_execution_run_id: None,
        reason: "TerminateIfRunning WorkflowIdReusePolicy".into(),
        details: Some(Payloads(vec![payload])),
        identity: "history-service".into(),
        links: Vec::new(),
        request,
        now,
    }
}

/// Whether a start asks its lane for a parked poll (`reserved-poll-handoff`).
/// An eager start carries its own worker's identity, and its first workflow
/// task goes inline to that worker. A delayed start (client start-delay or
/// cron initial backoff) arms its start-delay timer instead of scheduling a
/// first task, so there is nothing to hand a poll. Every other start asks.
fn asks_lane_for_poller(request: &StartRequest) -> bool {
    request.reserved_poller_identity.is_none()
        && !request
            .workflow_start_delay
            .is_some_and(|delay| delay > Duration::ZERO)
}

/// Settle what a client's start decides at admission, before any workflow is looked
/// up: its links without those that a callback carries, the delay that its cron
/// schedule gives the first workflow task, and whether that task may go back in the
/// answer. `allow_eager_response` is false for a call whose answer can't carry one.
pub fn prepare_start_request(request: &mut StartRequest, allow_eager_response: bool) -> Result<()> {
    // Callback links already carry their correlation onto the started event's
    // callback attributes. Temporal removes equal outer links at admission,
    // before retries/continue-as-new inherit the accepted original inputs
    // (service/frontend/workflow_handler.go:dedupLinksFromCallbacks @ v1.32.0).
    request.links.retain(|link| {
        !request.completion_callbacks.iter().any(|callback| {
            matches!(callback.spec, tokeira_kernel::CallbackSpec::Nexus { .. })
                && callback.links.contains(link)
        })
    });
    apply_client_cron_start_backoff(request)?;
    request.eager_execution_accepted = eager_workflow_start_is_accepted(
        request.eager_execution_accepted,
        allow_eager_response && ENABLE_EAGER_WORKFLOW_START,
        request.workflow_start_delay,
    );
    Ok(())
}

fn eager_workflow_start_is_accepted(
    requested: bool,
    enabled: bool,
    first_workflow_task_backoff: Option<Duration>,
) -> bool {
    requested
        && enabled
        && first_workflow_task_backoff.is_none_or(|backoff| backoff <= Duration::ZERO)
}

fn apply_client_cron_start_backoff(request: &mut StartRequest) -> Result<()> {
    let Some(cron_schedule) = request.client_cron_schedule.as_deref() else {
        return Ok(());
    };
    if request.workflow_start_delay.is_some() {
        return Err(anyhow!(
            "CronSchedule and WorkflowStartDelay may not be used together."
        ));
    }
    // Admission already checked the expression. The last reachable match
    // can pass before history starts the run. In that case history uses
    // zero backoff (common/util.go:576, common/backoff/cron.go:56-72 @ v1.32.0).
    request.workflow_start_delay = cron_initial_backoff(cron_schedule, request.now).ok();
    Ok(())
}

fn apply_client_cron_signal_backoff(request: &mut SignalWithStartRequest) -> Result<()> {
    let Some(cron_schedule) = request.client_cron_schedule.as_deref() else {
        return Ok(());
    };
    if request.workflow_start_delay.is_some() {
        return Err(anyhow!(
            "CronSchedule and WorkflowStartDelay may not be used together."
        ));
    }
    // Public requests have passed frontend validation. A system operation
    // enters history directly, where an unparseable schedule adds no delay
    // (common/util.go:576 and common/backoff/cron.go:33-41,67-72 @ v1.32.0).
    request.workflow_start_delay = cron_initial_backoff(cron_schedule, request.now).ok();
    Ok(())
}

/// Choose a re-dispatch time within the half-open interval `[now, now + jitter)`
/// when a positive jitter window is supplied, matching v1.32.0's
/// `scheduleTime = now + rand.Int63n(jitter)` for unpause/reset
/// (`service/history/workflow/activity.go:367-369 @ v1.32.0`). The publisher then
/// holds the offer until this instant. Drawing from the stack source keeps reset
/// and unpause scheduling reproducible alongside its identities; production
/// retains UUID v4 entropy. Zero or absent jitter consumes no entropy.
fn jittered_dispatch_at(
    now: OffsetDateTime,
    jitter: Option<Duration>,
    identities: &dyn tokeira_types::IdentitySource,
) -> OffsetDateTime {
    let Some(jitter) = jitter.filter(|jitter| jitter.is_positive()) else {
        return now;
    };
    let jitter_nanos = jitter.whole_nanoseconds().clamp(1, i128::from(i64::MAX)) as u128;
    let bytes = identities.next_uuid().into_bytes();
    let entropy = u64::from_le_bytes(bytes[0..8].try_into().expect("16-byte uuid")) as u128;
    let offset_nanos = (entropy % jitter_nanos) as i64;
    deadline_after(now, Duration::nanoseconds(offset_nanos))
}

/// Precompute the retry policy an `UpdateActivityOptions` field-mask patch would
/// produce, reusing the kernel's single `apply_to` implementation so the backoff
/// the runtime schedules against always matches the policy the kernel persists.
fn patched_retry_policy(
    mut policy: Option<tokeira_types::RetryPolicy>,
    patch: &ActivityRetryPolicyPatch,
) -> Result<Option<tokeira_types::RetryPolicy>> {
    patch
        .apply_to(&mut policy)
        .map_err(|reason| anyhow!(reason))?;
    Ok(policy)
}

#[cfg(test)]
mod tests {
    use opentelemetry::trace::TracerProvider as _;
    use std::{sync::Arc, time::Duration as StdDuration};
    use tokeira_kernel::Kernel;
    use tokeira_storage::WriteFence;
    use tracing::Instrument;
    use tracing_subscriber::{fmt::format::FmtSpan, layer::SubscriberExt};

    use super::*;
    use crate::runtime::repair_tests::{Point, Repo};
    use proptest::prelude::*;
    use tokeira_storage::{InMemoryStore, RunRepository};
    use tokeira_types::{
        ExecutionRef, Memo, NamespaceId, Payloads, RequestContext, RequestId, RunId, RunKey,
        SearchAttributes, TaskQueueName, WorkflowId, WorkflowType,
    };

    #[test]
    fn callback_links_are_not_repeated_on_the_started_event() {
        let mut request = deletion_start_request();
        let linked = tokeira_kernel::Link::BatchJob {
            job_id: "callback".into(),
        };
        let independent = tokeira_kernel::Link::BatchJob {
            job_id: "independent".into(),
        };
        request.links = vec![
            linked.clone(),
            independent.clone(),
            linked.clone(),
            independent.clone(),
        ];
        request.completion_callbacks = vec![tokeira_kernel::CompletionCallback {
            spec: tokeira_kernel::CallbackSpec::Nexus {
                url: "https://callback.example".into(),
                header: Default::default(),
            },
            links: vec![linked],
            trigger: tokeira_kernel::CallbackTrigger::WorkflowClosed,
            registration_time: Some(request.now),
            state: tokeira_kernel::CallbackState::Standby,
            attempt: 0,
            last_attempt_failure: None,
            last_attempt_complete_time: None,
            next_attempt_at: None,
        }];
        let callbacks = request.completion_callbacks.clone();
        for _ in 0..2 {
            prepare_start_request(&mut request, false).unwrap();
            let transition = BasicKernel
                .apply(LoadedRun::Absent, Command::Start(request.clone()))
                .unwrap();
            assert_eq!(
                transition.next_state.links,
                vec![independent.clone(), independent.clone()]
            );
            assert_eq!(transition.next_state.completion_callbacks, callbacks);
        }
    }

    // Feature: reserved-poll-handoff, Property 3. Only a start with a first
    // workflow task to hand over, and no worker of its own, asks for a poll.
    #[test]
    fn only_a_plain_start_asks_its_lane_for_a_poller() {
        assert!(asks_lane_for_poller(&deletion_start_request()));

        let mut eager = deletion_start_request();
        eager.reserved_poller_identity = Some(WorkerIdentity("eager-worker".to_string()).into());
        assert!(!asks_lane_for_poller(&eager));

        let mut delayed = deletion_start_request();
        delayed.workflow_start_delay = Some(Duration::seconds(5));
        assert!(!asks_lane_for_poller(&delayed));

        let mut undelayed = deletion_start_request();
        undelayed.workflow_start_delay = Some(Duration::ZERO);
        assert!(asks_lane_for_poller(&undelayed));
    }

    pub(super) fn deletion_start_request() -> StartRequest {
        let now = OffsetDateTime::UNIX_EPOCH;
        let run_id = RunId::new();
        StartRequest {
            advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
            initiator: None,
            run_key: RunKey::new(),
            namespace_id: NamespaceId::new(),
            workflow_id: WorkflowId("delete-workflow".to_string()),
            run_id,
            workflow_type: WorkflowType("DeleteWorkflow".to_string()),
            task_queue: TaskQueueName("workflow-q".to_string()),
            deployment: None,
            build_id: None,
            versioning_override: None,
            workflow_start_delay: None,
            client_cron_schedule: None,
            completion_callbacks: Vec::new(),
            user_metadata: None,
            links: Vec::new(),
            on_conflict_options: None,
            priority: None,
            input: Payloads::default(),
            header: None,
            memo: Memo::default(),
            search_attributes: SearchAttributes::default(),
            workflow_execution_timeout: None,
            workflow_run_timeout: None,
            workflow_task_timeout: Duration::seconds(10),
            retry_policy: None,
            conflict_policy: tokeira_kernel::WorkflowIdConflictPolicy::Fail,
            reuse_policy: tokeira_kernel::WorkflowIdReusePolicy::AllowDuplicate,
            attempt: 1,
            continued_execution_run_id: None,
            first_execution_run_id: None,
            parent_run_key: None,
            parent_workflow_id: None,
            parent_run_id: None,
            parent_namespace_id: None,
            parent_namespace_name: None,
            parent_initiated_event_id: 0,
            root_workflow_id: None,
            root_run_id: None,
            original_execution_run_id: Some(run_id),
            continued_failure: None,
            last_completion_result: None,
            first_run_started_at: None,
            request: RequestContext {
                request_id: RequestId("start-delete".to_string()),
                caller_identity: Some("client".to_string()),
                principal: None,
                received_at: now,
            },
            now,
            cron_schedule: None,
            eager_execution_accepted: false,
            reserved_poller_identity: None,
            inherited_versioning_info: None,
        }
    }

    pub(super) fn deletion_runtime(repo: Arc<InMemoryStore>) -> TokeiraRuntime<InMemoryStore> {
        TokeiraRuntime::new(
            repo,
            1,
            LaneConfig::default(),
            TimerScannerConfig::default(),
            WorkflowTimeoutScannerConfig::default(),
        )
    }

    fn deletion_request(request_id: &str) -> DeleteWorkflowRequest {
        DeleteWorkflowRequest {
            request: RequestContext {
                request_id: RequestId(request_id.to_string()),
                caller_identity: Some("operator".to_string()),
                principal: None,
                received_at: OffsetDateTime::UNIX_EPOCH,
            },
            now: OffsetDateTime::UNIX_EPOCH + Duration::seconds(5),
            // These tests read the run's rows right after the call.
            purge_inline: true,
        }
    }

    #[test]
    fn workflow_deletion_uses_temporal_termination_reason_and_identity() {
        let request = deletion_request("delete-1");
        let termination = workflow_deletion_termination(&request);

        assert_eq!(termination.reason, "Delete workflow execution");
        assert_eq!(termination.identity, "history-service");
        assert!(termination.details.is_none());
        assert_eq!(
            termination.request.request_id.0,
            "delete-workflow-execution:delete-1"
        );
        assert_eq!(
            termination.request.caller_identity.as_deref(),
            Some("history-service")
        );
        assert_eq!(termination.now, request.now);
    }

    #[tokio::test]
    async fn running_workflow_deletion_terminates_then_purges() {
        let repo = Arc::new(InMemoryStore::default());
        let runtime = deletion_runtime(repo.clone());
        let start = deletion_start_request();
        let run_key = start.run_key;
        let execution = ExecutionRef {
            namespace_id: start.namespace_id,
            workflow_id: start.workflow_id.clone(),
            run_id: Some(start.run_id),
        };
        runtime.start_workflow(start).await.unwrap();

        let deletion = runtime
            .delete_workflow(run_key, deletion_request("delete-running"))
            .await
            .unwrap();

        // Start=1, internal termination=2, tombstone=3.
        assert_eq!(deletion.tombstone.transition_seq, TransitionSeq(3));
        assert_eq!(
            deletion.tombstone.context.lifecycle_state,
            tokeira_types::VisibilityLifecycleState::Deleted
        );
        assert_eq!(
            deletion.tombstone.context.execution_status,
            ExecutionStatus::Terminated
        );
        assert!(matches!(
            repo.load_run(run_key).await.unwrap(),
            LoadedRun::Absent
        ));
        assert!(
            repo.read_history_to_end(run_key, 0)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(repo.resolve_execution(&execution).await.unwrap(), None);
    }

    #[tokio::test]
    async fn closed_workflow_deletion_does_not_add_termination_transition() {
        let repo = Arc::new(InMemoryStore::default());
        let runtime = deletion_runtime(repo.clone());
        let start = deletion_start_request();
        let run_key = start.run_key;
        let execution = ExecutionRef {
            namespace_id: start.namespace_id,
            workflow_id: start.workflow_id.clone(),
            run_id: Some(start.run_id),
        };
        runtime.start_workflow(start).await.unwrap();
        runtime
            .terminate_workflow(
                execution,
                TerminateRequest {
                    first_execution_run_id: None,
                    reason: "operator termination".to_string(),
                    details: None,
                    identity: "operator".to_string(),
                    links: Vec::new(),
                    request: RequestContext {
                        request_id: RequestId("terminate-before-delete".to_string()),
                        caller_identity: Some("operator".to_string()),
                        principal: None,
                        received_at: OffsetDateTime::UNIX_EPOCH,
                    },
                    now: OffsetDateTime::UNIX_EPOCH + Duration::seconds(1),
                },
            )
            .await
            .unwrap();
        let LoadedRun::Existing(before) = repo.load_run(run_key).await.unwrap() else {
            panic!("terminated run should remain until deletion");
        };

        let deletion = runtime
            .delete_workflow(run_key, deletion_request("delete-closed"))
            .await
            .unwrap();

        assert_eq!(
            deletion.tombstone.transition_seq,
            before.transition_seq.next(),
            "closed deletion adds only its tombstone version"
        );
    }

    #[tokio::test]
    async fn a_deletion_that_loses_every_try_says_that_conflicts_stopped_it() {
        let repo = Arc::new(InMemoryStore::default());
        let runtime = deletion_runtime(repo.clone());
        let start = deletion_start_request();
        let run_key = start.run_key;
        let execution = ExecutionRef {
            namespace_id: start.namespace_id,
            workflow_id: start.workflow_id.clone(),
            run_id: Some(start.run_id),
        };
        runtime.start_workflow(start).await.unwrap();
        runtime
            .terminate_workflow(
                execution,
                TerminateRequest {
                    first_execution_run_id: None,
                    reason: "operator termination".to_string(),
                    details: None,
                    identity: "operator".to_string(),
                    links: Vec::new(),
                    request: RequestContext {
                        request_id: RequestId("terminate-before-delete".to_string()),
                        caller_identity: Some("operator".to_string()),
                        principal: None,
                        received_at: OffsetDateTime::UNIX_EPOCH,
                    },
                    now: OffsetDateTime::UNIX_EPOCH + Duration::seconds(1),
                },
            )
            .await
            .unwrap();
        repo.inject_conflict(run_key, usize::MAX).await;

        let error = runtime
            .delete_workflow(run_key, deletion_request("delete-contended"))
            .await
            .expect_err("each try meets a conflict");

        assert!(ConflictsExhausted::in_chain(&error), "{error:?}");
        assert!(matches!(
            repo.load_run(run_key).await.unwrap(),
            LoadedRun::Existing(_)
        ));
    }

    // A deletion returns once its first transaction makes the run unreachable,
    // and the purger removes the rest (`bounded-bulk-writes` criterion 2.6).
    #[tokio::test]
    async fn deletion_returns_once_the_run_is_unreachable_and_the_purger_finishes_it() {
        let repo = Arc::new(InMemoryStore::default());
        let runtime = deletion_runtime(repo.clone());
        let start = deletion_start_request();
        let run_key = start.run_key;
        runtime.start_workflow(start).await.unwrap();

        let mut request = deletion_request("delete-in-background");
        request.purge_inline = false;
        runtime.delete_workflow(run_key, request).await.unwrap();
        assert!(matches!(
            repo.load_run(run_key).await.unwrap(),
            LoadedRun::Absent
        ));

        runtime.purger.idle().await;
        assert!(
            repo.read_history_to_end(run_key, 0)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            repo.list_run_bulk_writes(ShardId(0), None, 10)
                .await
                .unwrap()
                .is_empty()
        );
    }

    async fn leave_deletion_at(
        point: Point,
    ) -> (Arc<Repo>, TokeiraRuntime<Repo>, RunKey, oneshot::Sender<()>) {
        let repo = Arc::new(Repo::default());
        let runtime = TokeiraRuntime::new(
            repo.clone(),
            1,
            LaneConfig::default(),
            TimerScannerConfig::default(),
            WorkflowTimeoutScannerConfig::default(),
        );
        let start = deletion_start_request();
        let key = start.run_key;
        runtime.start_workflow(start).await.unwrap();
        let (entered, resume) = repo.pause(point);
        let request = deletion_request("leaving");
        tokio::select! {
            answer = runtime.delete_workflow(key, request) => panic!("{point:?}: {answer:?}"),
            result = entered => result.unwrap(),
        }
        (repo, runtime, key, resume)
    }

    async fn deletion_survives_departure(point: Point) {
        let (repo, runtime, key, resume) = leave_deletion_at(point).await;
        let (removing, finish) = repo.pause(Point::Delete);
        resume.send(()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), removing)
            .await
            .expect("removal follows the termination")
            .unwrap();
        let (retried, finish_retry) = repo.pause(Point::Delete);
        repo.inner.inject_conflict(key, 1).await;
        finish.send(()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), retried)
            .await
            .expect("removal retries even without its caller")
            .unwrap();
        finish_retry.send(()).unwrap();
        let tasks = &runtime.runtime_shutdown;
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while !matches!(repo.load_run(key).await.unwrap(), LoadedRun::Absent) {
            assert!(std::time::Instant::now() < deadline, "still present");
            tokio::task::yield_now().await;
        }
        tasks.begin_shutdown();
        tasks.wait(deadline).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn workflow_deletion_survives_a_caller_leaving_during_termination() {
        deletion_survives_departure(Point::Commit).await;
    }

    #[tokio::test(start_paused = true)]
    async fn workflow_deletion_survives_a_caller_leaving_after_termination() {
        deletion_survives_departure(Point::Committed).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_during_workflow_deletion_does_not_wait_for_the_lane_reply() {
        for point in [Point::Commit, Point::Committed] {
            let (_repo, runtime, _, resume) = leave_deletion_at(point).await;
            runtime.runtime_shutdown.begin_shutdown();
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
            runtime.runtime_shutdown.wait(deadline).await.unwrap();
            resume.send(()).unwrap();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_during_workflow_deletion_does_not_wait_for_a_reload() {
        let (repo, runtime, _, resume) = leave_deletion_at(Point::Committed).await;
        let (loading, blocked) = repo.pause(Point::Load);
        resume.send(()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), loading)
            .await
            .expect("the deletion rechecks the closed run")
            .unwrap();
        runtime.runtime_shutdown.begin_shutdown();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        runtime.runtime_shutdown.wait(deadline).await.unwrap();
        assert!(blocked.is_closed());
    }

    #[tokio::test(start_paused = true)]
    async fn a_forwarded_batch_deletion_keeps_its_place_until_removal_finishes() {
        let places = Arc::new(tokio::sync::Semaphore::new(1));
        let permit = places.clone().acquire_owned().await.unwrap();
        let (repo, runtime, key, finish) =
            crate::scope_batch_target(permit, leave_deletion_at(Point::Delete)).await;
        tokio::time::advance(StdDuration::from_secs(60)).await;
        assert_eq!(places.available_permits(), 0);
        finish.send(()).unwrap();
        let _next = tokio::time::timeout(std::time::Duration::from_secs(2), places.acquire())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            repo.load_run(key).await.unwrap(),
            LoadedRun::Absent
        ));
        assert!(repo.read_history_to_end(key, 0).await.unwrap().is_empty());
        drop(runtime);
    }

    #[tokio::test(start_paused = true)]
    async fn a_silent_deletion_reload_releases_the_batch_place() {
        let places = Arc::new(tokio::sync::Semaphore::new(1));
        let permit = places.clone().acquire_owned().await.unwrap();
        let (repo, runtime, key, resume) =
            crate::scope_batch_target(permit, leave_deletion_at(Point::Committed)).await;
        let (entered, blocked) = repo.pause(Point::Load);
        resume.send(()).unwrap();
        entered.await.unwrap();
        tokio::time::advance(StdDuration::from_secs(29)).await;
        assert_eq!(places.available_permits(), 0);
        let _place = tokio::time::timeout(StdDuration::from_secs(2), places.acquire())
            .await
            .expect("silent reload must give up its place")
            .unwrap();
        assert!(blocked.is_closed());
        assert!(matches!(
            repo.load_run(key).await.unwrap(),
            LoadedRun::Existing(state) if state.status == ExecutionStatus::Terminated
        ));
        runtime
            .delete_workflow(key, deletion_request("retry"))
            .await
            .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_silent_current_run_lookup_after_a_competing_close_ends_deletion() {
        let repo = Arc::new(Repo::default());
        let runtime = TokeiraRuntime::new(
            repo.clone(),
            1,
            LaneConfig::default(),
            TimerScannerConfig::default(),
            WorkflowTimeoutScannerConfig::default(),
        );
        let start = deletion_start_request();
        let key = start.run_key;
        runtime.start_workflow(start).await.unwrap();
        let (loaded, resume) = repo.pause(Point::Loaded);
        let deletion =
            runtime.delete_workflow_target(key, deletion_request("delete-current"), true);
        tokio::pin!(deletion);
        tokio::select! {
            answer = &mut deletion => panic!("early deletion: {answer:?}"),
            result = loaded => result.unwrap(),
        }
        runtime
            .submit(
                key,
                Command::Terminate(workflow_deletion_termination(&deletion_request(
                    "other-close",
                ))),
            )
            .await
            .unwrap();
        let (lookup, blocked) = repo.pause(Point::Lookup);
        resume.send(()).unwrap();
        tokio::select! {
            answer = &mut deletion => panic!("skipped current run check: {answer:?}"),
            result = lookup => result.unwrap(),
        }
        let start = tokio::time::Instant::now();
        let error = tokio::time::timeout(StdDuration::from_secs(31), deletion)
            .await
            .expect("current run lookup must end")
            .unwrap_err();
        assert!(start.elapsed() >= StdDuration::from_secs(30));
        assert!(error.is::<crate::RetryableWorkflowTaskStart>(), "{error:?}");
        assert!(blocked.is_closed());
    }

    #[derive(Clone, Default)]
    struct DeletionLog(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for DeletionLog {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl DeletionLog {
        fn capture(&self) -> tracing::subscriber::DefaultGuard {
            let writer = self.clone();
            let tracer = opentelemetry_sdk::trace::SdkTracerProvider::builder()
                .build()
                .tracer("deletion");
            tracing::subscriber::set_default(
                tracing_subscriber::registry()
                    .with(
                        tracing_subscriber::fmt::layer()
                            .with_span_events(FmtSpan::NEW | FmtSpan::CLOSE)
                            .with_target(false)
                            .with_ansi(false)
                            .without_time()
                            .with_writer(move || writer.clone()),
                    )
                    .with(tracing_opentelemetry::layer().with_tracer(tracer)),
            )
        }

        fn text(&self) -> String {
            String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn deletion_links_termination_without_keeping_the_call_span_open() {
        let log = DeletionLog::default();
        let _capture = log.capture();
        let call = tracing::info_span!("delete.call");
        let origin = call.in_scope(ChannelTraceContext::capture_current).unwrap();
        let (_repo, _runtime, _, resume) = leave_deletion_at(Point::Commit).instrument(call).await;
        let text = log.text();
        assert!(text.contains("delete.call: close"), "{text}");
        let lane = text
            .lines()
            .find(|line| line.contains("lane.process") && line.contains("Terminate"))
            .unwrap();
        assert!(lane.contains(&origin.trace_id_hex()), "{lane}");
        assert!(lane.contains(&origin.span_id_hex()), "{lane}");
        resume.send(()).unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn an_interrupted_deletion_warns_once_with_only_the_run_identity() {
        for failure in [Some(Point::Load), Some(Point::Delete), None] {
            let log = DeletionLog::default();
            let _capture = log.capture();
            let place = Arc::new(tokio::sync::Semaphore::new(1));
            let permit = place.clone().acquire_owned().await.unwrap();
            let (repo, runtime, key, resume) =
                crate::scope_batch_target(permit, leave_deletion_at(Point::Committed)).await;
            let LoadedRun::Existing(state) = repo.inner.load_run(key).await.unwrap() else {
                panic!("termination committed");
            };
            if let Some(point) = failure {
                *repo.fail.lock().unwrap() = Some(point);
            } else {
                runtime.shard_owner.write().unwrap().remove(ShardId(0));
            }
            resume.send(()).unwrap();
            let _done = tokio::time::timeout(StdDuration::from_secs(2), place.acquire())
                .await
                .unwrap()
                .unwrap();
            let text = log.text();
            let warnings: Vec<_> = text.lines().filter(|line| line.contains("WARN")).collect();
            assert_eq!(warnings.len(), 1, "{text}");
            let warning = warnings[0];
            assert!(
                warning.contains(&state.namespace_id.0.to_string()),
                "{warning}"
            );
            assert!(warning.contains(&state.workflow_id.0), "{warning}");
            assert!(warning.contains(&state.run_id.0.to_string()), "{warning}");
            assert!(
                !warning.contains("injected") && !warning.contains("leaving"),
                "{warning}"
            );
            assert!(matches!(repo.inner.load_run(key).await.unwrap(),
                LoadedRun::Existing(run) if run.status == ExecutionStatus::Terminated));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn deletion_warns_neither_before_commit_nor_after_removal() {
        let log = DeletionLog::default();
        let _capture = log.capture();
        let (repo, runtime, key, resume) = leave_deletion_at(Point::Commit).await;
        drop(resume);
        runtime
            .delete_workflow(key, deletion_request("retry"))
            .await
            .unwrap();
        assert!(matches!(
            repo.load_run(key).await.unwrap(),
            LoadedRun::Absent
        ));
        assert!(!log.text().contains("WARN"));
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_before_the_deletion_reply_warns_only_after_the_lane_commits() {
        let log = DeletionLog::default();
        let _capture = log.capture();
        let (_repo, runtime, key, resume) = leave_deletion_at(Point::Committed).await;
        runtime.runtime_shutdown.begin_shutdown();
        runtime
            .runtime_shutdown
            .wait(std::time::Instant::now() + StdDuration::from_secs(2))
            .await
            .unwrap();
        assert!(!log.text().contains("WARN"));
        resume.send(()).unwrap();
        let _ = runtime
            .pick_lane(key)
            .submit(key, reset_sticky_task_queue(OffsetDateTime::UNIX_EPOCH))
            .await;
        assert_eq!(log.text().matches("WARN").count(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn workflow_deletion_is_cancellable_before_admission() {
        let (repo, runtime, key, resume) = leave_deletion_at(Point::Loaded).await;
        assert!(resume.is_closed());
        runtime.runtime_shutdown.begin_shutdown();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        runtime.runtime_shutdown.wait(deadline).await.unwrap();
        assert!(
            matches!(repo.load_run(key).await.unwrap(), LoadedRun::Existing(state) if state.status.is_open())
        );
    }

    /// The end of the runtime waits for the transaction of a deletion whose
    /// caller has gone, and leaves the purge to the shard's next owner.
    #[tokio::test]
    async fn a_stop_finishes_a_deletions_transaction_and_begins_no_purge() {
        let repo = Arc::new(Repo::default());
        let runtime = Arc::new(TokeiraRuntime::new(
            repo.clone(),
            1,
            LaneConfig::default(),
            TimerScannerConfig::default(),
            WorkflowTimeoutScannerConfig::default(),
        ));
        let start = deletion_start_request();
        let run_key = start.run_key;
        runtime.start_workflow(start).await.unwrap();

        let (deleting, go_on) = repo.pause(Point::Delete);
        let caller = tokio::spawn({
            let (runtime, request) = (runtime.clone(), deletion_request("delete-at-stop"));
            async move { runtime.delete_workflow(run_key, request).await }
        });
        deleting.await.unwrap();
        caller.abort();
        let tasks = &runtime.runtime_shutdown;
        tasks.begin_shutdown();
        while tasks.remaining_tasks() > 1 {
            tokio::task::yield_now().await;
        }
        assert_eq!(tasks.remaining_tasks(), 1, "the transaction is under way");

        go_on.send(()).unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        tasks.wait(deadline).await.unwrap();
        assert!(matches!(
            repo.load_run(run_key).await.unwrap(),
            LoadedRun::Absent
        ));
        let recorded = repo.list_run_bulk_writes(ShardId(0), None, 10).await;
        assert_eq!(
            recorded.unwrap().len(),
            1,
            "its rows are still to be purged"
        );
    }

    /// A closed run whose first deletion transaction committed and whose purge
    /// hasn't run, as a node that stopped after the first transaction leaves it.
    async fn recorded_for_purging(
        runtime: &TokeiraRuntime<InMemoryStore>,
        repo: &InMemoryStore,
    ) -> RunKey {
        let start = deletion_start_request();
        let run_key = start.run_key;
        let execution = ExecutionRef {
            namespace_id: start.namespace_id,
            workflow_id: start.workflow_id.clone(),
            run_id: Some(start.run_id),
        };
        runtime.start_workflow(start).await.unwrap();
        runtime
            .terminate_workflow(
                execution,
                TerminateRequest {
                    first_execution_run_id: None,
                    reason: "closed for deletion".to_string(),
                    details: None,
                    identity: "operator".to_string(),
                    links: Vec::new(),
                    request: RequestContext {
                        request_id: RequestId(format!("terminate-{}", run_key.0)),
                        caller_identity: None,
                        principal: None,
                        received_at: OffsetDateTime::UNIX_EPOCH,
                    },
                    now: OffsetDateTime::UNIX_EPOCH + Duration::seconds(1),
                },
            )
            .await
            .unwrap();
        let LoadedRun::Existing(state) = repo.load_run(run_key).await.unwrap() else {
            panic!("terminated run should remain until deletion");
        };
        let deleted = repo
            .delete_run_for_bundle(
                run_key,
                ShardId(0),
                tokeira_storage::DeleteRunRequest {
                    expected_seq: state.transition_seq,
                    deleted_at: OffsetDateTime::UNIX_EPOCH + Duration::seconds(2),
                },
                WriteFence::Unfenced,
            )
            .await
            .unwrap();
        assert!(matches!(deleted, DeleteRunResult::Deleted { .. }));
        run_key
    }

    // A shard's recovery abandons the materializations recorded on it and
    // hands every record to the purger, which removes the runs' rows
    // (`bounded-bulk-writes` criterion 2.9).
    #[tokio::test]
    async fn recovery_abandons_materializations_and_hands_records_to_the_purger() {
        let repo = Arc::new(InMemoryStore::default());
        let runtime = deletion_runtime(repo.clone());
        let deleted = recorded_for_purging(&runtime, &repo).await;

        let start = deletion_start_request();
        let base = start.run_key;
        let (namespace_id, workflow_id) = (start.namespace_id, start.workflow_id.clone());
        runtime.start_workflow(start).await.unwrap();
        let successor_run_id = RunId::new();
        let successor = RunKey::derive(namespace_id, &workflow_id, successor_run_id);
        // The record commits; the copy's first transaction fails, as a node
        // stopping there leaves it.
        repo.fail_bulk_write_after(1).await;
        repo.materialize_reset_successor(
            base,
            2,
            successor_run_id,
            Some(base),
            WriteFence::Unfenced,
        )
        .await
        .unwrap_err();
        let records = repo
            .list_run_bulk_writes(ShardId(0), None, 10)
            .await
            .unwrap();
        assert_eq!(records.len(), 2);
        assert!(records.iter().any(|record| record.run_key == successor
            && record.phase == tokeira_storage::BulkWritePhase::Materializing));

        // A purger whose queue nothing drains shows what recovery does itself:
        // it switches the materialization before the shard could admit a
        // command, whether or not a purge has run.
        let (recovered, _queue) = crate::purge::RunPurger::new();
        let found = crate::purge::recover_bulk_writes(
            ShardId(0),
            repo.as_ref(),
            &recovered,
            None,
            &WriteFence::Unfenced,
        )
        .await
        .unwrap();
        assert_eq!(found, 2);
        assert!(
            repo.list_run_bulk_writes(ShardId(0), None, 10)
                .await
                .unwrap()
                .iter()
                .all(|record| record.phase == tokeira_storage::BulkWritePhase::Purging)
        );
        let mut both = vec![deleted, successor];
        both.sort();
        assert_eq!(recovered.queued(), both);

        for run_key in recovered.queued() {
            runtime.purger.enqueue(run_key);
        }
        runtime.purger.idle().await;
        assert!(
            repo.list_run_bulk_writes(ShardId(0), None, 10)
                .await
                .unwrap()
                .is_empty()
        );
        for run_key in [deleted, successor] {
            assert!(
                repo.read_history_to_end(run_key, 0)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }
        assert!(matches!(
            repo.load_run(successor).await.unwrap(),
            LoadedRun::Absent
        ));
    }

    // The purger retries a purge that failed, until it succeeds.
    #[tokio::test]
    async fn the_purger_retries_a_failed_purge() {
        let repo = Arc::new(InMemoryStore::default());
        let runtime = deletion_runtime(repo.clone());
        let run_key = recorded_for_purging(&runtime, &repo).await;
        repo.fail_bulk_write_after(0).await;
        runtime.purger.enqueue(run_key);
        runtime.purger.idle().await;
        assert!(
            repo.list_run_bulk_writes(ShardId(0), None, 10)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            repo.read_history_to_end(run_key, 0)
                .await
                .unwrap()
                .is_empty()
        );
    }

    // An inline purge that fails still returns the deletion, and the purger
    // finishes the purge.
    #[tokio::test]
    async fn a_failed_inline_purge_is_finished_by_the_purger() {
        let repo = Arc::new(InMemoryStore::default());
        let runtime = deletion_runtime(repo.clone());
        let start = deletion_start_request();
        let run_key = start.run_key;
        runtime.start_workflow(start).await.unwrap();
        // The termination commits outside the covered writes; the first
        // transaction then commits, and the purge's first transaction fails.
        repo.fail_bulk_write_after(1).await;

        let deletion = runtime
            .delete_workflow(run_key, deletion_request("delete-inline"))
            .await
            .unwrap();
        assert_eq!(
            deletion.tombstone.context.lifecycle_state,
            tokeira_types::VisibilityLifecycleState::Deleted
        );

        runtime.purger.idle().await;
        assert!(
            repo.read_history_to_end(run_key, 0)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            repo.list_run_bulk_writes(ShardId(0), None, 10)
                .await
                .unwrap()
                .is_empty()
        );
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]

        #[test]
        // Feature: edge-eager-dispatch, Property 2: Runtime eager admission.
        fn eager_workflow_start_admission_matches_truth_table(
            requested in any::<bool>(),
            enabled in any::<bool>(),
            backoff_case in 0u8..4,
        ) {
            let backoff = match backoff_case {
                0 => None,
                1 => Some(Duration::seconds(-1)),
                2 => Some(Duration::ZERO),
                _ => Some(Duration::seconds(1)),
            };

            prop_assert_eq!(
                eager_workflow_start_is_accepted(requested, enabled, backoff),
                requested
                    && enabled
                    && backoff.is_none_or(|duration| duration <= Duration::ZERO)
            );
        }
    }
}

/// Where a signal's request id comes against its refusals: the run is closed,
/// closing, or at the signal limit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DuplicateOrder {
    /// A repeat of a request the run already applied succeeds whatever the
    /// refusal, as for SignalWorkflowExecution (`signalworkflow/api.go:45-71 @
    /// v1.32.0`).
    BeforeRefusals,
    /// The refusals stand, as for SignalWithStart's signal to a running run
    /// (`signal_with_start_workflow.go:319-339 @ v1.32.0`).
    AfterRefusals,
}

#[cfg(all(test, feature = "test-support"))]
mod seeded_jitter_tests {
    use super::*;
    use tokeira_types::SeededIdentities;

    #[test]
    fn reset_and_unpause_jitter_share_a_reproducible_half_open_window() {
        let first = SeededIdentities::new(42);
        let second = SeededIdentities::new(42);
        let now = OffsetDateTime::UNIX_EPOCH;
        assert_eq!(jittered_dispatch_at(now, None, &first), now);
        for _ in 0..100 {
            let value = jittered_dispatch_at(now, Some(Duration::seconds(2)), &first);
            assert_eq!(
                value,
                jittered_dispatch_at(now, Some(Duration::seconds(2)), &second)
            );
            assert!(value >= now && value < now + Duration::seconds(2));
        }
    }
}
#[cfg(test)]
#[path = "lifecycle_fidelity_tests.rs"]
mod fidelity_tests;
