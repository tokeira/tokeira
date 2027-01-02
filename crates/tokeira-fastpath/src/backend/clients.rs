//! What clients ask of workflows: starts, signals, cancellations and terminations.

use anyhow::Result;
use tokeira_kernel::{
    CancelRequest, Command, FieldChange, SignalRequest, StartRequest, TerminateRequest,
    UpdateExecutionOptionsRequest, VersioningOverrideChange, WorkflowIdConflictPolicy,
    WorkflowIdReusePolicy, WorkflowState, limits::MAXIMUM_SIGNALS_PER_EXECUTION,
};
use tokeira_runtime::{
    MutationMetadata, NewRunRefused, StartRejectReason, StartWorkflowResult, StartedWorkflowTask,
    WorkflowClosing,
    decisions::{prepare_start_request, recorded_request},
};
use tokeira_types::{ExecutionStatus, QueueKey, RunKey, TaskKind, WorkerIdentity};

use super::{
    Arc, ExecutionKey, FastPath, IdGuard, Loaded, NotOnFastPath, Step, WorkflowRun, decided,
    execution_key, place, polls::started_workflow_task, state_of,
};

/// What a client or a parent asks for that would end a workflow to use its ID.
pub(super) const TERMINATING_START: &str = "terminating a running workflow to start a new one";

impl FastPath {
    /// Start a workflow.
    ///
    /// The policies for its ID decide by the last run that has the ID, under the ID's lock, so no
    /// other start comes between that decision and the start. `callback_limit` is how many
    /// completion callbacks the running workflow may have once a start that uses it has brought
    /// its own (`system.maxCallbacksPerWorkflow`).
    ///
    /// `refuse_new` refuses the start only if it would begin a run. It is asked after the policies
    /// and before anything is written ([`NewRunRefused`]), as in the normal engine.
    ///
    /// If v1.32.0 takes the start for an eager one, its first workflow task starts with it and is
    /// in the answer. The start sent again gets that task again, but only as long as it is still
    /// the first attempt and runs (`retried_eager_task`).
    pub async fn start(
        self: &Arc<Self>,
        mut req: StartRequest,
        callback_limit: Option<usize>,
        refuse_new: Option<String>,
    ) -> Result<StartWorkflowResult> {
        let key = prepare_start(&mut req, true)?;
        let guard = self.lock(&key).await?;
        let last = self.last_run(req.namespace_id, &req.workflow_id, &guard);
        let last = last.await?;
        self.start_after(last, guard, key, req, callback_limit, refuse_new)
            .await
    }

    /// [`Self::start`] once it is prepared, for a caller that has the lock of its ID. `key` is that
    /// of the new run, and `last` the run that had the ID before.
    pub(super) async fn start_after(
        self: &Arc<Self>,
        last: Option<(ExecutionKey, Loaded)>,
        guard: IdGuard,
        key: ExecutionKey,
        req: StartRequest,
        callback_limit: Option<usize>,
        refuse_new: Option<String>,
    ) -> Result<StartWorkflowResult> {
        if let Some((last, loaded)) = &last {
            let state = state_of(&loaded.run)?;
            match resolve_conflict(state, loaded.run.start_request_id()?, &req)? {
                None => {}
                Some(result @ StartWorkflowResult::UsedExisting { .. }) => {
                    self.attach_on_conflict(guard, last, &req, callback_limit)
                        .await?;
                    return Ok(result);
                }
                Some(mut result) => {
                    // Only the start itself, sent again, is answered with its first task
                    // (`startworkflow/api.go:343-357 @ v1.32.0`).
                    if let StartWorkflowResult::Deduped {
                        started_by_request: true,
                        eager_workflow_task,
                        ..
                    } = &mut result
                    {
                        *eager_workflow_task = retried_eager_task(state, &req)?;
                    }
                    return Ok(result);
                }
            }
        }
        if let Some(message) = refuse_new {
            return Err(NewRunRefused { message }.into());
        }
        let eager = req.reserved_poller_identity.clone();
        let data = self.initial(&req, last.as_ref().map(|(_, last)| &last.run))?;
        let (state, ()) = self
            .begin(guard, key, data, Command::Start(req), |_, _| ())
            .await?;
        let eager_workflow_task = match eager {
            Some(reserved) => eager_workflow_task(&state, reserved.identity)?,
            None => None,
        };
        Ok(StartWorkflowResult::Started {
            run_key: state.run_key,
            run_id: state.run_id,
            first_execution_run_id: state.first_run(),
            mutation_metadata: MutationMetadata {
                transition_seq: state.transition_seq,
                last_event_id: state.last_event_id,
                execution_status: state.status,
            },
            eager_workflow_task,
        })
    }

    /// Give the running workflow `key` what a start brings that uses it: its request ID, its
    /// completion callbacks and its links, as far as it asks for that. The run records it with
    /// `WorkflowExecutionOptionsUpdated` (`handleUseExistingWorkflowOnConflictOptions`,
    /// `startworkflow/api.go:715-789 @ v1.32.0`).
    async fn attach_on_conflict(
        self: &Arc<Self>,
        guard: IdGuard,
        key: &ExecutionKey,
        req: &StartRequest,
        callback_limit: Option<usize>,
    ) -> Result<()> {
        let Some(options) = &req.on_conflict_options else {
            return Ok(());
        };
        let attached_request_id = options
            .attach_request_id
            .then(|| req.request.request_id.0.clone());
        let attached_completion_callbacks = match options.attach_completion_callbacks {
            true => req.completion_callbacks.clone(),
            false => Vec::new(),
        };
        let attached_links = match options.attach_links {
            true => req.links.clone(),
            false => Vec::new(),
        };
        if attached_request_id.is_none()
            && attached_completion_callbacks.is_empty()
            && attached_links.is_empty()
        {
            return Ok(());
        }
        let command = Command::UpdateExecutionOptions(UpdateExecutionOptionsRequest {
            versioning_override: VersioningOverrideChange::Unchanged,
            completion_callbacks: FieldChange::Unchanged,
            priority: FieldChange::Unchanged,
            attached_completion_callbacks,
            attached_links,
            attached_request_id,
            request: req.request.clone(),
            now: req.now,
            completion_callback_limit: callback_limit,
        });
        self.change_locked(
            guard,
            key,
            |run, ctx| Ok(Step::Commit(decided(run, command, ctx)?)),
            |fast, transition| async move { fast.tell(&transition).await },
        )
        .await
    }

    /// Signal a run.
    pub async fn signal(
        self: &Arc<Self>,
        run_key: RunKey,
        req: SignalRequest,
    ) -> Result<WorkflowState> {
        let key = self.key_of(run_key).await?;
        let request_id = req.request.request_id.0.clone();
        self.apply_unless(&key, Command::Signal(req), |run| {
            signal_answered(run, &request_id)
        })
        .await
    }

    /// Terminate a run (`TerminateWorkflow`, `workflow/util.go:98 @ v1.32.0`).
    ///
    /// The kernel makes v1.32.0's two checks in its order: a closed run is answered as completed,
    /// and an open one of another chain than the caller names as not found
    /// (`terminateworkflow/api.go:46-57 @ v1.32.0`).
    pub async fn terminate(
        self: &Arc<Self>,
        run_key: RunKey,
        req: TerminateRequest,
    ) -> Result<WorkflowState> {
        let key = self.key_of(run_key).await?;
        self.apply(&key, Command::Terminate(req)).await
    }

    /// Ask a run to cancel itself.
    pub async fn request_cancel(
        self: &Arc<Self>,
        run_key: RunKey,
        req: CancelRequest,
    ) -> Result<WorkflowState> {
        let key = self.key_of(run_key).await?;
        let chain = req.first_execution_run_id.clone().unwrap_or_default();
        self.apply_unless(&key, Command::Cancel(req), |run| {
            cancel_answered(run, &chain)
        })
        .await
    }
}

/// What a signal is answered that changes nothing. `None` if the kernel has to decide.
///
/// A signal that the run has taken already succeeds, before anything else is looked at and also if
/// the run has closed (`signalworkflow/api.go:45-57 @ v1.32.0`). A run that is about to close
/// refuses a new one, unless it has as many signals as it can have, because then the kernel's
/// answer counts (`signal_workflow_util.go:53-70 @ v1.32.0`).
pub(super) fn signal_answered(
    run: &WorkflowRun,
    request_id: &str,
) -> Result<Option<WorkflowState>> {
    if run.has_signal(request_id)? {
        return Ok(Some(state_of(run)?.clone()));
    }
    refuse_a_late_signal(run)?;
    Ok(None)
}

/// Refuse a new signal if `run` is about to close, but not if it has as many as it can have.
pub(super) fn refuse_a_late_signal(run: &WorkflowRun) -> Result<()> {
    if state_of(run)?.signal_count < MAXIMUM_SIGNALS_PER_EXECUTION && run.closing()? {
        return Err(WorkflowClosing.into());
    }
    Ok(())
}

/// What a cancel request is answered that changes nothing. `None` if the kernel has to decide.
///
/// If the run has closed or has been asked before, the request succeeds. Between those two, a run
/// of another chain than the caller names is refused, which the kernel does
/// (`requestcancelworkflow/api.go:46-80 @ v1.32.0`). `chain` is empty if the caller names none.
pub(super) fn cancel_answered(run: &WorkflowRun, chain: &str) -> Result<Option<WorkflowState>> {
    let state = state_of(run)?;
    let named = chain.is_empty() || chain == state.first_run().0.to_string();
    let repeats = !state.is_open() || (state.cancel_requested && named);
    Ok(repeats.then(|| state.clone()))
}

/// Refuse a start that the fast path can't carry out as v1.32.0 does, before anything is written.
///
/// A start that names a version would need its tasks to go only to workers of that version, and
/// the fast path has one queue for a name.
fn refuse_start(req: &StartRequest) -> Result<(), NotOnFastPath> {
    let names_a_version = req.versioning_override.is_some()
        || req.deployment.is_some()
        || req.build_id.is_some()
        || req.inherited_versioning_info.is_some();
    match names_a_version {
        true => Err(NotOnFastPath {
            feature: "worker versioning",
        }),
        false => Ok(()),
    }
}

/// Settle what a start decides before any workflow is looked up, and name the caller of an eager
/// one as the worker that its first task starts for. v1.32.0 writes the identity of the request
/// into that task's event, also an empty one (`create_workflow_util.go @ v1.32.0`). The kernel
/// starts the task together with the workflow if somebody is named. Gives the key of the run that
/// is to begin.
///
/// `answers_eagerly` is false for a call whose answer has no place for the task.
///
/// # Errors
///
/// If the fast path can't carry it out ([`NotOnFastPath`]), or the request is wrong.
pub(super) fn prepare_start(req: &mut StartRequest, answers_eagerly: bool) -> Result<ExecutionKey> {
    refuse_start(req)?;
    prepare_start_request(req, answers_eagerly)?;
    req.reserved_poller_identity = req
        .eager_execution_accepted
        .then(|| WorkerIdentity(req.request.caller_identity.clone().unwrap_or_default()).into());
    let key = execution_key(req.namespace_id, &req.workflow_id, req.run_id);
    (_, req.run_key) = place(&key)?;
    Ok(key)
}

/// What becomes of the start `req` if `state` is the last run of its workflow ID, and
/// `start_request_id` the request that began that one. `None` means that it begins a new run.
///
/// A request ID that the run knows is a repetition, whether or not the run is open and whatever
/// the policies say (`startworkflow/api.go:338-359 @ v1.32.0`). Not so for the start of a child,
/// which its parent knows by its run ID. A client can have used the request ID for something else.
pub(super) fn resolve_conflict(
    state: &WorkflowState,
    start_request_id: &str,
    req: &StartRequest,
) -> Result<Option<StartWorkflowResult>> {
    let request_id = &req.request.request_id.0;
    if req.parent_run_key.is_none()
        && let Some(started_by_request) =
            recorded_request(state, start_request_id, request_id, None)
    {
        return Ok(Some(StartWorkflowResult::Deduped {
            run_key: state.run_key,
            run_id: state.run_id,
            first_execution_run_id: state.first_run(),
            execution_status: state.status,
            started_by_request,
            eager_workflow_task: None,
        }));
    }
    let rejected = |reason| {
        Ok(Some(StartWorkflowResult::Rejected {
            run_key: state.run_key,
            run_id: state.run_id,
            first_execution_run_id: state.first_run(),
            start_request_id: start_request_id.to_owned(),
            reason,
        }))
    };
    if state.is_open() {
        return match req.conflict_policy {
            WorkflowIdConflictPolicy::Fail => rejected(StartRejectReason::ConflictPolicyFail),
            WorkflowIdConflictPolicy::UseExisting => Ok(Some(StartWorkflowResult::UsedExisting {
                run_key: state.run_key,
                run_id: state.run_id,
                first_execution_run_id: state.first_run(),
            })),
            WorkflowIdConflictPolicy::TerminateExisting => Err(NotOnFastPath {
                feature: TERMINATING_START,
            }
            .into()),
        };
    }
    let failed = matches!(
        state.status,
        ExecutionStatus::Failed
            | ExecutionStatus::Cancelled
            | ExecutionStatus::Terminated
            | ExecutionStatus::TimedOut
    );
    match req.reuse_policy {
        WorkflowIdReusePolicy::AllowDuplicateFailedOnly if !failed => {
            rejected(StartRejectReason::ReuseAllowFailedOnly)
        }
        WorkflowIdReusePolicy::RejectDuplicate => rejected(StartRejectReason::ReuseRejectDuplicate),
        WorkflowIdReusePolicy::AllowDuplicate
        | WorkflowIdReusePolicy::AllowDuplicateFailedOnly
        | WorkflowIdReusePolicy::TerminateIfRunning => Ok(None),
    }
}

/// The first workflow task of `state`, if it started together with the workflow. It has the whole
/// history, because nothing came before it (`generateResponse`, `startworkflow/api.go @ v1.32.0`).
fn eager_workflow_task(
    state: &WorkflowState,
    identity: WorkerIdentity,
) -> Result<Option<StartedWorkflowTask>> {
    let task = state.pending_workflow_task.as_ref();
    if !task.is_some_and(|task| task.started_event_id.is_some()) {
        return Ok(None);
    }
    let queue = QueueKey {
        namespace_id: state.namespace_id,
        task_queue: state.task_queue.clone(),
        task_kind: TaskKind::Workflow,
        deployment: state.deployment.clone(),
        build_id: state.build_id.clone(),
    };
    started_workflow_task(state, identity, &queue).map(Some)
}

/// The first workflow task again, for an eager start that is sent again, as long as that task is
/// in its first attempt and runs (`respondToRetriedRequest`,
/// `startworkflow/api.go:571-612 @ v1.32.0`). Afterwards the caller gets the run alone, and its
/// worker polls for what follows.
///
/// v1.32.0 doesn't ask whether the first start was an eager one too, so a first task that a
/// worker has polled is answered in the same way. It doesn't look at the clock either. A task
/// whose time is over is there until its timeout is carried out.
fn retried_eager_task(
    state: &WorkflowState,
    req: &StartRequest,
) -> Result<Option<StartedWorkflowTask>> {
    let (Some(reserved), Some(task)) =
        (&req.reserved_poller_identity, &state.pending_workflow_task)
    else {
        return Ok(None);
    };
    if task.started_event_id != Some(3) || task.attempt != 1 {
        return Ok(None);
    }
    eager_workflow_task(state, reserved.identity.clone())
}
