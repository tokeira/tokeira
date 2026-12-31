//! Updates: a client asks for something, and waits until a worker has accepted it or has done it.
//!
//! A call looks its update up and joins it, or admits it, under one lock of the workflow
//! (`updateworkflow/api.go @ v1.32.0`). An admitted update isn't in history. The run names it, and
//! its request lies in memory ([`UpdateRegistry`]) until a worker accepts it. Whoever waits gets
//! the answer from there, once the change that brings it is durable, so nobody looks at a run
//! again and again.
//!
//! [`UpdateRegistry`]: crate::updates::UpdateRegistry

use std::time::Duration;

use anyhow::Result;
use tokeira_kernel::{
    AdmittedUpdateRequest, Command, Reject, StartAndUpdateRequest, StartRequest, Transition,
    UpdateRequest, WorkflowIdConflictPolicy, WorkflowState, limits::check_update_admission,
};
use tokeira_runtime::{
    KernelRejected, MultiOperationError, MultiOperationResult, NewRunRefusals, StartWorkflowResult,
    UPDATE_WORKFLOW_TASK_FAILED, UpdateAbortedByClosingWorkflow, UpdateAbortedByServer,
    UpdateCallbacksWithoutRequestId, UpdateLifecycleError, UpdateLifecycleSnapshot,
    UpdateLifecycleStage, UpdateOutcome, UpdateWaitPolicy, WorkflowClosing, WorkflowNotReady,
    chasm::TransitionContext,
    decisions::{
        recorded_request, recorded_update, refuse_update, requested_stage, retry_closing_update,
        update_attachment, update_refusal,
    },
    update_limits,
};
use tokeira_types::{ExecutionRef, RequestContext, RunKey, WorkflowTaskToken};
use tokio::{
    sync::oneshot,
    time::{Instant, sleep_until, timeout_at},
};

use super::{
    Arc, ExecutionKey, FastPath, IdGuard, Loaded, Step, WorkflowRun,
    clients::{prepare_start, refuse_start, resolve_conflict},
    decided, execution_key, place, state_of,
};
use crate::updates::UpdateResolution;

/// What a client asks of a workflow with an update.
#[derive(Clone, Debug)]
pub struct UpdateCall {
    /// The update.
    pub update: AdmittedUpdateRequest,
    /// Who asks, and with which request ID.
    pub request: RequestContext,
    /// The encoded size of the update, which counts towards the limit of those in flight.
    pub request_bytes: u64,
    /// The request has completion callbacks and no request ID. A running workflow refuses it, but
    /// only after everything else that it would refuse. A closed one answers it as if it had no
    /// callbacks.
    pub callbacks_without_request_id: bool,
    /// How far the update has to be before the call is answered.
    pub policy: UpdateWaitPolicy,
    /// How long the call waits for that. Then it is answered with how far the update is. If the
    /// store hasn't confirmed by then that it was admitted, the call is `UNAVAILABLE`.
    pub timeout: Duration,
}

/// A call that has found or admitted its update.
struct Joined {
    run_key: RunKey,
    reached: UpdateLifecycleSnapshot,
    /// Who tells the rest. `None` if the update is as far as the call wants it.
    rest: Option<oneshot::Receiver<UpdateResolution>>,
}

/// What a call changes about a run.
struct Admission {
    transition: Box<Transition>,
    found: UpdateLifecycleSnapshot,
    /// The request, if the run didn't know the update.
    admitted: Option<AdmittedUpdateRequest>,
}

impl FastPath {
    /// Update a running workflow, and wait until the update is as far as the caller wants it.
    ///
    /// An update that the run knows already isn't made a second time. The call waits for it like
    /// the first one, and a closed run answers what became of it.
    pub async fn update(
        self: &Arc<Self>,
        run_key: RunKey,
        call: UpdateCall,
    ) -> Result<UpdateLifecycleSnapshot> {
        let deadline = Instant::now() + call.timeout;
        let joined = in_time(deadline, async {
            let key = self.key_of(run_key).await?;
            let guard = self.lock(&key).await?;
            self.join_or_admit(guard, &key, call).await
        });
        self.reached(joined.await?, deadline).await
    }

    /// Wait for an update that the run knows (`PollWorkflowExecutionUpdate`).
    ///
    /// What the run says already is answered without the workflow's lock, so that is possible
    /// while the store is away, too.
    pub async fn wait_for_update(
        self: &Arc<Self>,
        run_key: RunKey,
        update_id: &str,
        policy: UpdateWaitPolicy,
        timeout: Duration,
    ) -> Result<UpdateLifecycleSnapshot> {
        let deadline = Instant::now() + timeout;
        let key = in_time(deadline, self.key_of(run_key)).await?;
        let find = || {
            let run = self.loaded(&key)?.run;
            let found = self.look_up_update(&run, state_of(&run)?, update_id)?;
            found.ok_or_else(|| {
                anyhow::Error::from(UpdateLifecycleError::UpdateNotFound {
                    run_key,
                    update_id: update_id.to_owned(),
                })
            })
        };
        let found = find()?;
        if found.stage >= requested_stage(&policy) {
            return Ok(found);
        }
        // Only who has the lock can be sure that nobody tells the others while it joins them.
        let Ok(guard) = timeout_at(deadline, self.lock(&key)).await else {
            return Ok(found);
        };
        let joined = {
            let _until_joined = guard?;
            self.join(run_key, find()?, policy)
        };
        self.reached(joined, deadline).await
    }

    /// The updates for the answer to the worker that has started the task `token`: those that the
    /// task has brought and that wait for the worker. To ask changes nothing.
    ///
    /// If the task has ended and another one has started by now, there are none, because the
    /// worker of that one gets them.
    pub async fn updates_of_task(
        &self,
        token: &WorkflowTaskToken,
    ) -> Result<Vec<AdmittedUpdateRequest>> {
        let Some((state, _)) = self.load_run(token.run_key).await? else {
            return Ok(Vec::new());
        };
        let runs = state.pending_workflow_task.is_some_and(|task| {
            task.logical_seq == token.logical_seq
                && task.attempt == token.attempt
                && task.started_event_id == Some(token.started_event_id)
        });
        if !runs {
            return Ok(Vec::new());
        }
        Ok(self.updates.brought_by(token.run_key, token.logical_seq.0))
    }

    /// The request of an update that no worker has accepted yet. The edge completes a worker's
    /// acceptance with it.
    #[must_use]
    pub fn update_info(&self, run_key: RunKey, update_id: &str) -> Option<AdmittedUpdateRequest> {
        self.updates.info(run_key, update_id)
    }

    /// Update a workflow, and start it before that if need be (`ExecuteMultiOperation`,
    /// `multioperation/api.go @ v1.32.0`).
    ///
    /// Both are one change, so no run ever begins without its update. An update that finds its
    /// workflow about to close is tried once more, with a start if necessary.
    ///
    /// # Errors
    ///
    /// [`MultiOperationError`] says which of the two has failed.
    pub async fn start_and_update(
        self: &Arc<Self>,
        mut start: StartRequest,
        call: UpdateCall,
        refusals: NewRunRefusals,
    ) -> Result<MultiOperationResult> {
        refuse_start(&start)?;
        // The answer has no place for a first workflow task.
        prepare_start(&mut start, false)?;
        let key = execution_key(start.namespace_id, &start.workflow_id, start.run_id);
        (_, start.run_key) = place(&key)?;
        let deadline = Instant::now() + call.timeout;
        retry_closing_update(|| {
            self.start_and_update_once(&key, start.clone(), call.clone(), &refusals, deadline)
        })
        .await
    }

    async fn start_and_update_once(
        self: &Arc<Self>,
        key: &ExecutionKey,
        start: StartRequest,
        call: UpdateCall,
        refusals: &NewRunRefusals,
        deadline: Instant,
    ) -> Result<MultiOperationResult> {
        in_time(deadline, self.ready()).await?;
        let guard = in_time(deadline, self.lock(key)).await?;
        let last = self.last_run(start.namespace_id, &start.workflow_id)?;
        if let Some((last, Loaded { run, .. })) = &last {
            let state = state_of(run)?;
            let result = |update, update_already_completed| MultiOperationResult {
                run_key: state.run_key,
                run_id: state.run_id,
                first_execution_run_id: state.first_run(),
                started: false,
                update_already_completed,
                execution_status: state.status,
                update,
            };
            let known = self.look_up_update(run, state, &call.update.update_id)?;
            let uses_it = known.is_some();
            // An update that was accepted and never done has no outcome in v1.32.0, although
            // its client is told one when it asks (`GetUpdateOutcome`,
            // `mutable_state_impl.go:1535-1560`; `multioperation/api.go:193-205 @ v1.32.0`).
            if let Some(known) = known
                && known.outcome.is_some()
                && known.outcome != Some(UpdateOutcome::AcceptedRunClosed)
            {
                return Ok(result(known, true));
            }
            // Only the request that began the run repeats the start here, and not another one that
            // the run has recorded (`canDedup`, `multioperation/api.go:207-223 @ v1.32.0`).
            let request_id = &start.request.request_id.0;
            let began = recorded_request(state, run.start_request_id()?, request_id, None);
            if state.is_open()
                && (uses_it
                    || began == Some(true)
                    || start.conflict_policy == WorkflowIdConflictPolicy::UseExisting)
            {
                let reached = async {
                    let joined = in_time(deadline, self.join_or_admit(guard, last, call)).await?;
                    self.reached(joined, deadline).await
                };
                return match reached.await {
                    Ok(update) => Ok(result(update, false)),
                    Err(source) => Err(update_failed(false, source)),
                };
            }
        }
        // From here on it is a start, and v1.32.0 judges it with the update before it looks at the
        // policies for the ID (`Starter.prepare`, `Starter.Invoke`,
        // `startworkflow/api.go:119-160, 182-221 @ v1.32.0`).
        if let Some(message) = &refusals.history {
            let message = message.clone();
            return Err(MultiOperationError::StartRefused { message }.into());
        }
        // The new run has no other update, so only the size of this one can be too much.
        check_update_admission(&update_limits(), 0, 0, 0, call.request_bytes).map_err(|limit| {
            update_failed(
                false,
                KernelRejected(Reject::UpdateLimitExceeded(limit)).into(),
            )
        })?;
        if call.callbacks_without_request_id {
            return Err(update_failed(false, UpdateCallbacksWithoutRequestId.into()));
        }
        if let Some((_, Loaded { run, .. })) = &last {
            match resolve_conflict(state_of(run)?, run.start_request_id()?, &start)? {
                None => {}
                Some(StartWorkflowResult::Rejected {
                    run_key,
                    run_id,
                    first_execution_run_id,
                    start_request_id,
                    reason,
                }) => {
                    return Err(MultiOperationError::StartRejected {
                        run_key,
                        run_id,
                        first_execution_run_id,
                        start_request_id,
                        reason,
                    }
                    .into());
                }
                // The start has happened already, and there is no running workflow for the update
                // (`multioperation/api.go:354-367 @ v1.32.0`).
                Some(_) => return Err(MultiOperationError::StartDeduped.into()),
            }
        }
        if let Some(message) = &refusals.own {
            let message = message.clone();
            return Err(MultiOperationError::StartRefused { message }.into());
        }
        let data = self.initial(&start, last.as_ref().map(|(_, last)| &last.run))?;
        let command = Command::StartAndUpdate(StartAndUpdateRequest {
            start,
            update_id: call.update.update_id.clone(),
        });
        let begun = self.begin(guard, key.clone(), data, command, move |fast, state| {
            let found = admitted(state, &call.update);
            fast.updates
                .hold(state.run_key, call.update, call.request_bytes);
            fast.join(state.run_key, found, call.policy)
        });
        let (state, joined) = in_time(deadline, begun).await?;
        let update = self.reached(joined, deadline).await;
        Ok(MultiOperationResult {
            run_key: state.run_key,
            run_id: state.run_id,
            first_execution_run_id: state.first_run(),
            started: true,
            update_already_completed: false,
            execution_status: state.status,
            update: update.map_err(|source| update_failed(true, source))?,
        })
    }

    /// Find the update of `call` in the run `key`, or admit it there. `guard` has the workflow.
    async fn join_or_admit(
        self: &Arc<Self>,
        guard: IdGuard,
        key: &ExecutionKey,
        call: UpdateCall,
    ) -> Result<Joined> {
        let (policy, request_bytes) = (call.policy.clone(), call.request_bytes);
        let wanted = policy.clone();
        self.change_locked(
            guard,
            key,
            |run, ctx| self.find_or_admit(run, ctx, call, wanted),
            move |fast, admission: Admission| async move {
                let run_key = admission.transition.next_state.run_key;
                // No worker can start a task of the run before this, because that would be the
                // workflow's next change. So its first task after the admission has the request.
                if let Some(request) = admission.admitted {
                    fast.updates.hold(run_key, request, request_bytes);
                }
                let joined = fast.join(run_key, admission.found, policy);
                fast.tell(&admission.transition).await;
                joined
            },
        )
        .await
    }

    fn find_or_admit(
        &self,
        run: &mut WorkflowRun,
        ctx: &mut TransitionContext,
        call: UpdateCall,
        policy: UpdateWaitPolicy,
    ) -> Result<Step<Admission, Joined>> {
        let state = state_of(run)?;
        refuse_update(state, run.closing()?)?;
        let (update, run_key) = (call.update, state.run_key);
        let (is_open, before) = (state.is_open(), state.transition_seq);
        let Some(found) = self.look_up_update(run, state, &update.update_id)? else {
            let found = admitted(state, &update);
            let command = Command::Update(UpdateRequest {
                update_id: update.update_id.clone(),
                update_name: update.update_name.clone(),
                input: update.input.clone().unwrap_or_default(),
                request: call.request,
                now: self.now(),
                limits: update_limits(),
                request_bytes: call.request_bytes,
                in_flight_request_bytes: self.updates.held_request_bytes(run_key),
                // A run never names an admitted update here whose request is gone.
                readmit: false,
                callbacks_without_request_id: call.callbacks_without_request_id,
            });
            return Ok(Step::Commit(Admission {
                transition: decided(run, command, ctx).map_err(update_refusal)?,
                found,
                admitted: Some(update),
            }));
        };
        if call.callbacks_without_request_id && is_open {
            return Err(UpdateCallbacksWithoutRequestId.into());
        }
        // The callbacks of a repeated request count as well, unless the update is over
        // (`update/update.go:384-447 @ v1.32.0`).
        if found.outcome.is_none()
            && let Some(options) = update_attachment(&update)
        {
            let command = Command::AttachUpdateCallbacks {
                options,
                sent: self.updates.is_sent(run_key, &update.update_id),
                now: self.now(),
                principal: call.request.principal,
            };
            let transition = decided(run, command, ctx).map_err(update_refusal)?;
            // The kernel takes the same callbacks once.
            if transition.next_state.transition_seq != before {
                return Ok(Step::Commit(Admission {
                    transition,
                    found,
                    admitted: None,
                }));
            }
        }
        Ok(Step::Keep(self.join(run_key, found, policy)))
    }

    /// Wait for the rest of an update that is as far as `found` says. This needs the workflow's
    /// lock, because the update can go on as soon as that is free.
    fn join(
        &self,
        run_key: RunKey,
        found: UpdateLifecycleSnapshot,
        policy: UpdateWaitPolicy,
    ) -> Joined {
        let rest = (found.stage < requested_stage(&policy))
            .then(|| self.updates.join(run_key, &found.update_id, policy));
        Joined {
            run_key,
            reached: found,
            rest,
        }
    }

    /// Wait until `deadline` for what `joined` waits for. When the time is over, how far the
    /// update is by then is the answer, and no error (`WaitLifecycleStage`,
    /// `update/update.go:184-255 @ v1.32.0`).
    async fn reached(&self, joined: Joined, deadline: Instant) -> Result<UpdateLifecycleSnapshot> {
        let Joined {
            run_key,
            mut reached,
            rest,
        } = joined;
        let Some(mut rest) = rest else {
            return Ok(reached);
        };
        let mut stopped = false;
        let told = tokio::select! {
            biased;
            told = &mut rest => told.ok(),
            _ = self.logs.until_stopped() => {
                stopped = true;
                None
            }
            () = sleep_until(deadline) => None,
        };
        let told = told.or_else(|| {
            // The answer can have come in the same moment.
            rest.close();
            rest.try_recv().ok()
        });
        match told {
            Some(UpdateResolution::Accepted) => reached.stage = UpdateLifecycleStage::Accepted,
            Some(UpdateResolution::Completed(outcome)) => {
                reached.stage = UpdateLifecycleStage::Completed;
                reached.outcome = Some(outcome);
            }
            Some(UpdateResolution::AbortedByClosingWorkflow) => {
                return Err(UpdateAbortedByClosingWorkflow.into());
            }
            Some(UpdateResolution::WorkflowContinuing) => return Err(WorkflowClosing.into()),
            Some(UpdateResolution::AbortedByWorkflowTaskFailure) => {
                return Err(WorkflowNotReady {
                    message: UPDATE_WORKFLOW_TASK_FAILED,
                }
                .into());
            }
            Some(UpdateResolution::AbortedByServer) => return Err(UpdateAbortedByServer.into()),
            None if self.updates.leave(run_key, &reached.update_id) => {
                reached.stage = UpdateLifecycleStage::Accepted;
            }
            // An update that no worker has accepted is lost with the server, so its client has to
            // send it again.
            None if stopped => return Err(UpdateAbortedByServer.into()),
            None => {}
        }
        Ok(reached)
    }

    /// How far the update `update_id` of `run` is, whose state is `state`. `None` if the run
    /// doesn't know it.
    fn look_up_update(
        &self,
        run: &WorkflowRun,
        state: &WorkflowState,
        update_id: &str,
    ) -> Result<Option<UpdateLifecycleSnapshot>> {
        // To read the history takes the longer the more there is of it, so nobody does that for an
        // update that can't be in it.
        if !state.is_open()
            || state.pending_updates.contains_key(update_id)
            || state.completed_updates.contains(update_id)
        {
            let history = run.history()?;
            let events = history.iter().map(|(event, _)| event);
            if let Some(recorded) = recorded_update(state, events, update_id) {
                return Ok(Some(recorded));
            }
        }
        let held = self.updates.info(state.run_key, update_id);
        Ok(held.map(|request| admitted(state, &request)))
    }
}

/// What `work` comes to by `deadline`. If it isn't done by then, nobody knows whether its change is
/// in the store, so the call can't say how far its update is. The client can send it again, and
/// meets its own update if that was admitted after all.
async fn in_time<T>(deadline: Instant, work: impl Future<Output = Result<T>>) -> Result<T> {
    timeout_at(deadline, work).await.unwrap_or_else(|_| {
        let message = "the store hasn't confirmed the update in time. Send it again with the same \
                       update ID";
        Err(tonic::Status::unavailable(message).into())
    })
}

fn update_failed(started: bool, source: anyhow::Error) -> anyhow::Error {
    MultiOperationError::UpdateFailed { started, source }.into()
}

/// How far an update is that `state`'s run has admitted and no worker has accepted.
fn admitted(state: &WorkflowState, update: &AdmittedUpdateRequest) -> UpdateLifecycleSnapshot {
    UpdateLifecycleSnapshot {
        workflow_execution: ExecutionRef {
            namespace_id: state.namespace_id,
            workflow_id: state.workflow_id.clone(),
            run_id: Some(state.run_id),
        },
        update_id: update.update_id.clone(),
        update_name: update.update_name.clone(),
        stage: UpdateLifecycleStage::Admitted,
        outcome: None,
    }
}
