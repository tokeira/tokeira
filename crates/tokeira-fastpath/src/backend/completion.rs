//! What a worker answers to its workflow task.
//!
//! A completion is judged, applied and, if v1.32.0 refuses it so, turned into a failure of its
//! task, all under one lock of the workflow and in one change
//! (`respondworkflowtaskcompleted/api.go @ v1.32.0`). Whoever waits for something in it is told
//! after the change is durable and before anybody can change the workflow again.

use anyhow::Result;
use tokeira_kernel::{
    Command, LoadedRun, Reject, ResetStickyRequest, TerminateOnWorkflowTaskFailedRequest,
    Transition, UpdateProtocolBody, VersioningBehavior, WorkflowCommand, WorkflowIdReusePolicy,
    WorkflowState, WorkflowTaskCompletedRequest, WorkflowTaskFailedCause,
    WorkflowTaskFailedRequest, WorkflowTaskType, limits::SYSTEM_NEXUS_ENDPOINT,
};
use tokeira_runtime::{
    CompletionDeployment, ContinueAsNewError, KernelRejected, QueryAnswers, StartedActivityTask,
    StartedWorkflowTask, WorkflowTaskHeartbeatTimedOut, WorkflowTaskPageError,
    chasm::TransitionContext,
    continue_as_new_advice_policy,
    decisions::{
        CompletionFailure, refuses_the_commands, validate_completion_task,
        validate_completion_version, workflow_task_completion_limits,
    },
};
use tokeira_types::{
    BuildId, DeploymentId, LogicalTaskSeq, NamespaceId, Payload, QueueKey, RequestContext,
    TaskKind, Uuid, WorkerIdentity, WorkflowTaskToken,
};

use super::{
    Arc, FastPath, NotOnFastPath, Step, WorkflowRun, bytes_of_history,
    chains::{completion_command, refuse_successor},
    clients::TERMINATING_START,
    decided,
    polls::{Schedule, started_activity_task, started_workflow_task, sticky_of},
    rejection, state_of,
};
use crate::updates::answered_after_close;

/// What the completion of a workflow task has left, and what it has started for its worker.
#[derive(Debug)]
pub struct CompletedWorkflowTask {
    /// The run after it.
    pub state: WorkflowState,
    /// The run's next workflow task, if the worker asked for it and it started with the
    /// completion.
    pub workflow_task: Option<StartedWorkflowTask>,
    /// The activities that the completion asked to start for this worker and that did start with
    /// it, in the order of its commands.
    pub activity_tasks: Vec<StartedActivityTask>,
}

/// A change that a completion has made, and what its worker hears once that is durable.
struct Settling {
    transition: Box<Transition>,
    token: WorkflowTaskToken,
    end: End,
}

enum End {
    Completed(Completed),
    /// The server has failed the task.
    Failed(CompletionFailure),
    /// The completion has done nothing, but the run had to change for that.
    Refused(anyhow::Error),
}

/// What has to be known of a completion after its request is gone.
struct Completed {
    identity: WorkerIdentity,
    heartbeat: bool,
    /// The updates that the worker has rejected, with its failures.
    rejected: Vec<(String, Payload)>,
    answered_after_close: Vec<String>,
    asks_for_next_task: bool,
    eager: Vec<EagerActivity>,
}

impl FastPath {
    /// Complete a workflow task.
    ///
    /// `deployment` is how the worker has named its version. `fault` is what the edge has found
    /// wrong with a continue-as-new that closes the run, and the task fails for it. `answers` are
    /// the worker's to the queries that came with the task.
    ///
    /// The kernel decides whether the next task starts with the completion, as v1.32.0 does
    /// (`bypassTaskGeneration`, `respondworkflowtaskcompleted/api.go:567-621 @ v1.32.0`). Then
    /// only the answer has it, and it never gets into a queue. An activity that asks to start
    /// eagerly goes the same way.
    ///
    /// # Errors
    ///
    /// Among others, if the completion has an invalid command or message. The task has failed
    /// then, and history says why ([`tokeira_runtime::InvalidWorkflowCommand`],
    /// [`tokeira_runtime::UpdateMessageNotFound`]).
    pub async fn complete_workflow_task(
        self: &Arc<Self>,
        req: WorkflowTaskCompletedRequest,
        deployment: CompletionDeployment,
        fault: Option<ContinueAsNewError>,
        answers: QueryAnswers,
    ) -> Result<CompletedWorkflowTask> {
        let key = self.key_of(req.token.run_key).await?;
        self.change(
            &key,
            |run, ctx| {
                let token = req.token.clone();
                self.complete(run, ctx, req, deployment, fault)
                    .or_else(|error| self.refuse(run, ctx, token, error))
                    .map(Step::Commit)
            },
            |fast, settling| async move { fast.settle(settling, answers).await },
        )
        .await?
    }

    /// Refuse a completion for what it says of itself, before the edge looks up what its commands
    /// name. It is judged again when it comes.
    pub async fn preflight_workflow_task_completion(
        self: &Arc<Self>,
        req: &WorkflowTaskCompletedRequest,
        deployment: CompletionDeployment,
    ) -> Result<()> {
        let key = self.key_of(req.token.run_key).await?;
        let judged = self.read(&key, |run| judge(run, req, deployment)).await;
        match judged {
            Ok(_) => Ok(()),
            Err(error) => Err(self.refuse_unread(req.token.clone(), error).await),
        }
    }

    /// Refuse one page of a completion that comes in several. v1.32.0 takes those only in a
    /// namespace that has turned them on (`history.enableWorkflowTaskCompletionPagination`, off by
    /// default), and the normal engine takes none. If the task is gone, that is the answer.
    pub async fn reject_paginated_workflow_task(
        self: &Arc<Self>,
        req: WorkflowTaskCompletedRequest,
        namespace: &str,
        deployment: CompletionDeployment,
    ) -> anyhow::Error {
        let token = req.token.clone();
        let refused = async {
            let key = self.key_of(token.run_key).await?;
            let loaded = self.read(&key, |run| judge(run, &req, deployment)).await?;
            validate_completion_task(loaded, req)
        };
        let error = match refused.await {
            Ok(()) => WorkflowTaskPageError::Disabled(namespace.to_owned()).into(),
            Err(error) => error,
        };
        self.refuse_unread(token, error).await
    }

    /// Apply a completion to `run`, or fail its task for it.
    fn complete(
        &self,
        run: &mut WorkflowRun,
        ctx: &mut TransitionContext,
        mut req: WorkflowTaskCompletedRequest,
        deployment: CompletionDeployment,
        fault: Option<ContinueAsNewError>,
    ) -> Result<Settling> {
        judge(run, &req, deployment)?;
        let token = req.token.clone();
        req.heartbeat.timeout = tokeira_kernel::WORKFLOW_TASK_HEARTBEAT_TIMEOUT;
        req.limits = workflow_task_completion_limits();
        // What the run had before the completion, as when a worker starts a task that it has
        // polled.
        if let Some(inline) = &mut req.inline_workflow_task {
            inline.advice_policy = continue_as_new_advice_policy();
            inline.history_size_bytes = bytes_of_history(run)?;
        }
        // The kernel forgets those of them that the worker neither accepts nor rejects, so the
        // next task doesn't have them again.
        let delivered = self
            .updates
            .delivered_on(token.run_key, token.logical_seq.0);
        req.delivered_update_ids.clone_from(&delivered);
        let completed = Completed {
            identity: req.identity.clone(),
            heartbeat: req.force_new_workflow_task,
            rejected: rejected_updates(&req.commands),
            answered_after_close: answered_after_close(&req.commands),
            asks_for_next_task: req.inline_workflow_task.is_some(),
            eager: request_eager_activities(&mut req, self.eager_activities),
        };
        let (identity, request) = (req.identity.clone(), req.request.clone());
        let settling = |transition, end| Settling {
            transition,
            token: token.clone(),
            end,
        };
        let (command, refused) = completion_command(run, req, fault)?;
        let applied = run.apply_unless(command, ctx, |closing| {
            refuse_successor(closing, refused.as_ref())
        });
        let error = match applied {
            Ok(transition) => {
                return Ok(settling(Box::new(transition), End::Completed(completed)));
            }
            Err(error) => rejection(error),
        };
        let gone = || KernelRejected(Reject::NoPendingWorkflowTask).into();
        // v1.32.0 looks for the run and its task together and has one answer for both
        // (`respondworkflowtaskcompleted/api.go:201-212 @ v1.32.0`).
        if matches!(
            error.downcast_ref(),
            Some(KernelRejected(Reject::RunClosed(_)))
        ) {
            return Err(gone());
        }
        // A restart forgets the updates that were sent on a speculative task, and v1.32.0 the task
        // with them, so such a completion finds none there. A speculative task always has an
        // update. If this process has sent none on it, another one has.
        if delivered.is_empty() && refuses_the_commands(&error) {
            let forget = Command::ForgetLostWorkflowTask {
                token: token.clone(),
                now: self.now(),
            };
            match decided(run, forget, ctx) {
                Ok(transition) => return Ok(settling(transition, End::Refused(gone()))),
                Err(kept) if kept.is::<KernelRejected>() => {}
                Err(failed) => return Err(failed),
            }
        }
        let Some(failure) = CompletionFailure::of(&error) else {
            return Err(error);
        };
        // The task is repeated, and the updates that it had aren't. An update whose answer the
        // server can't take would otherwise fail one task after the other (`failWorkflowTask`
        // drops the registry, `respondworkflowtaskcompleted/api.go:1114-1127 @ v1.32.0`). Those
        // who wait for one are told when this is durable.
        run.forget_updates(|update_id| delivered.iter().any(|it| it == update_id))?;
        match decided(
            run,
            failure.command(&token, identity, request, self.now()),
            ctx,
        ) {
            Ok(transition) => Ok(settling(transition, End::Failed(failure))),
            Err(error) => {
                tracing::warn!(%error, run_key = ?token.run_key, "could not fail a workflow task");
                Err(failure.answer(false))
            }
        }
    }

    /// Refuse the completion of the task `token` with `error`. Usually that changes nothing.
    ///
    /// But if the run is sticky and the task a speculative one, it stops being sticky. The worker
    /// that hears the error drops the run from its cache. A sticky task would bring it only the
    /// newest events, and the history that it then reads doesn't have those of a speculative task.
    /// The next task goes to the normal queue with all of them
    /// (`respondworkflowtaskcompleted/api.go:169-193 @ v1.32.0`).
    fn refuse(
        &self,
        run: &mut WorkflowRun,
        ctx: &mut TransitionContext,
        token: WorkflowTaskToken,
        error: anyhow::Error,
    ) -> Result<Settling> {
        let state = state_of(run)?;
        let speculative = state.pending_workflow_task.as_ref().is_some_and(|task| {
            task.logical_seq == token.logical_seq && task.task_type == WorkflowTaskType::Speculative
        });
        if !speculative || !state.is_open() || sticky_of(state).is_none() {
            return Err(error);
        }
        let reset = Command::ResetSticky(ResetStickyRequest { now: self.now() });
        match decided(run, reset, ctx) {
            Ok(transition) => Ok(Settling {
                transition,
                token,
                end: End::Refused(error),
            }),
            Err(failed) => {
                tracing::warn!(error = %failed, run_key = ?token.run_key, "could not end a stickiness");
                Err(error)
            }
        }
    }

    /// [`Self::refuse`] for a call that has only looked at the run. Gives the error for the
    /// worker.
    async fn refuse_unread(
        self: &Arc<Self>,
        token: WorkflowTaskToken,
        error: anyhow::Error,
    ) -> anyhow::Error {
        let refused = async {
            let key = self.key_of(token.run_key).await?;
            self.change(
                &key,
                |run, ctx| self.refuse(run, ctx, token, error).map(Step::Commit),
                |fast, settling| async move { fast.settle(settling, QueryAnswers::new()).await },
            )
            .await?
        };
        match refused.await {
            Ok(_) => unreachable!("a refusal never completes a task"),
            Err(error) => error,
        }
    }

    /// Tell everybody what a completion has brought, and its worker as well.
    async fn settle(
        self: &Arc<Self>,
        settling: Settling,
        answers: QueryAnswers,
    ) -> Result<CompletedWorkflowTask> {
        let Settling {
            transition,
            token,
            end,
        } = settling;
        let (run, task) = (token.run_key, token.logical_seq.0);
        let state = &transition.next_state;
        let mut answers = Some(answers);
        match &end {
            End::Completed(completed) => {
                for (update_id, failure) in &completed.rejected {
                    self.updates.rejected(run, update_id, failure);
                }
                if !state.is_open() {
                    self.updates
                        .abort_answered_after_close(run, &completed.answered_after_close);
                }
            }
            End::Failed(_) => self.updates.abort_sent(run, task),
            // The worker sends its answers again.
            End::Refused(_) => answers = None,
        }
        // The answers count even if the task has failed. Only if it is still the worker's, the
        // worker sends them again.
        let still_runs = state.pending_workflow_task.as_ref().is_some_and(|pending| {
            pending.logical_seq == token.logical_seq && pending.started_event_id.is_some()
        });
        if still_runs {
            answers = None;
        }
        self.tell_events(state, &transition.history_events, answers.as_ref())
            .await;
        // A heartbeat leaves the updates that its task had with the worker. After every other
        // completion of an open run, those that the worker has ignored are rejected and never sent
        // again (`rejectUnprocessedUpdates`,
        // `workflow_task_completed_handler.go:226-275 @ v1.32.0`).
        if let End::Completed(completed) = &end {
            if completed.heartbeat {
                self.updates.keep_across_heartbeat(run, task);
            } else if state.is_open() {
                self.updates.reject_unprocessed(run, task);
            }
        }
        self.count(&transition.dispatch_ops);
        let completed = match end {
            End::Completed(completed) => completed,
            End::Failed(failure) => return Err(failure.answer(!still_runs)),
            End::Refused(error) => return Err(error),
        };
        // The kernel has timed the task out, because its worker had sent nothing but heartbeats
        // for too long. The next one is on its way, and the worker hears that this one is gone
        // (`respondworkflowtaskcompleted/api.go:768-774 @ v1.32.0`).
        if transition.workflow_task_heartbeat_timed_out {
            return Err(WorkflowTaskHeartbeatTimedOut.into());
        }
        let state = transition.next_state;
        let workflow_task = match completed.asks_for_next_task {
            true => inline_workflow_task(&state, token.logical_seq, completed.identity)?,
            false => None,
        };
        let activity_tasks = started_eager_activities(&state, completed.eager)?;
        Ok(CompletedWorkflowTask {
            state,
            workflow_task,
            activity_tasks,
        })
    }

    /// Fail a workflow task because its worker says so. The updates that were sent with it stay,
    /// and the next task has them again. A failure because of a message that is too large
    /// terminates the run (`respondworkflowtaskfailed/api.go:58-121 @ v1.32.0`).
    pub async fn fail_workflow_task(
        self: &Arc<Self>,
        token: WorkflowTaskToken,
        failure_cause: WorkflowTaskFailedCause,
        failure_details: Option<Payload>,
        worker_identity: WorkerIdentity,
        request: RequestContext,
    ) -> Result<()> {
        let key = self.key_of(token.run_key).await?;
        let now = self.now();
        let command = if matches!(failure_cause, WorkflowTaskFailedCause::GrpcMessageTooLarge) {
            Command::TerminateOnWorkflowTaskFailed(TerminateOnWorkflowTaskFailedRequest {
                logical_seq: token.logical_seq,
                started_event_id: token.started_event_id,
                reason: "GrpcMessageTooLarge".to_owned(),
                identity: "history-service".to_owned(),
                request,
                now,
            })
        } else {
            Command::WorkflowTaskFailed(WorkflowTaskFailedRequest {
                worker_version: tokeira_runtime::worker_stamp(),
                logical_seq: token.logical_seq,
                started_event_id: token.started_event_id,
                failure_cause,
                failure_details,
                worker_identity,
                request,
                now,
                reset_reapply: Vec::new(),
                history_size_bytes: 0,
                advice_policy: continue_as_new_advice_policy(),
                terminate_reason: None,
            })
        };
        // The kernel compares the task and its start, and nothing else has the attempt
        // (`respondworkflowtaskfailed/api.go:61-69 @ v1.32.0`).
        self.apply_unless(&key, command, |run| {
            let pending = state_of(run)?.pending_workflow_task.as_ref();
            if pending.is_some_and(|task| task.attempt != token.attempt) {
                return Err(KernelRejected(Reject::WorkflowTaskTokenMismatch).into());
            }
            Ok(None)
        })
        .await
        .map(drop)
    }
}

/// Refuse a completion that `run` wouldn't take from this worker, or that the fast path can't
/// carry out. If its task is gone, that is the answer to the latter, because v1.32.0 looks for
/// the task before it reads the request (`respondworkflowtaskcompleted/api.go:201-272 @ v1.32.0`).
fn judge(
    run: &WorkflowRun,
    req: &WorkflowTaskCompletedRequest,
    deployment: CompletionDeployment,
) -> Result<LoadedRun> {
    let state = state_of(run)?;
    let namespace_id = state.namespace_id;
    let loaded = LoadedRun::Existing(state.clone());
    validate_completion_version(&loaded, req, deployment)?;
    if let Err(refused) = refuse_commands(req, namespace_id) {
        validate_completion_task(loaded, req.clone())?;
        return Err(refused.into());
    }
    Ok(loaded)
}

/// Refuse a completion with something that the fast path can't do as v1.32.0 does. Nothing of it
/// happens, and its task stays with the worker. `own` is the namespace of the workflow.
///
/// v1.32.0 refuses commands for another namespace as well, unless it is configured otherwise
/// (`system.enableCrossNamespaceCommands`, `common/dynamicconfig/constants.go:144 @ v1.32.0`).
fn refuse_commands(
    req: &WorkflowTaskCompletedRequest,
    own: NamespaceId,
) -> Result<(), NotOnFastPath> {
    let versioned = req.deployment_version.is_some()
        || req.versioning_behavior != VersioningBehavior::Unspecified
        || req
            .worker_version
            .as_ref()
            .and_then(|worker| worker.stamp.as_ref())
            .is_some_and(|stamp| stamp.use_versioning);
    if versioned {
        return Err(NotOnFastPath {
            feature: "worker versioning",
        });
    }
    for command in &req.commands {
        let feature = match command.semantic_command() {
            WorkflowCommand::StartChildWorkflow {
                versioning_override: Some(Ok(_)),
                ..
            } => "worker versioning",
            WorkflowCommand::StartChildWorkflow {
                reuse_policy: WorkflowIdReusePolicy::TerminateIfRunning,
                ..
            } => TERMINATING_START,
            WorkflowCommand::StartChildWorkflow {
                namespace_id: target,
                ..
            }
            | WorkflowCommand::SignalExternalWorkflowExecution {
                target_namespace_id: target,
                ..
            }
            | WorkflowCommand::RequestCancelExternalWorkflowExecution {
                target_namespace_id: target,
                ..
            } if *target != own => "a command for another namespace",
            WorkflowCommand::ScheduleNexusOperation { endpoint, .. }
                if endpoint == SYSTEM_NEXUS_ENDPOINT =>
            {
                "the system's own Nexus endpoint"
            }
            _ => continue,
        };
        return Err(NotOnFastPath { feature });
    }
    Ok(())
}

fn rejected_updates(commands: &[WorkflowCommand]) -> Vec<(String, Payload)> {
    let rejected = commands.iter().filter_map(|command| match command {
        WorkflowCommand::ProtocolMessage {
            body:
                UpdateProtocolBody::Rejected {
                    update_id, failure, ..
                },
            ..
        }
        | WorkflowCommand::UpdateRejected { update_id, failure } => {
            Some((update_id.clone(), failure.clone()))
        }
        _ => None,
    });
    rejected.collect()
}

/// An activity that is to start for the worker whose completion schedules it, and the ID that its
/// start would have.
struct EagerActivity {
    activity_id: String,
    schedule: Schedule,
    request_id: Uuid,
}

/// Have the kernel start the activities that ask for it together with the completion, if
/// `enabled`. It decides for each: a run that closes or is paused starts none, and neither does an
/// activity that the same completion cancels
/// (`workflow_task_completed_handler.go:542-589 @ v1.32.0`).
fn request_eager_activities(
    req: &mut WorkflowTaskCompletedRequest,
    enabled: bool,
) -> Vec<EagerActivity> {
    let asked = req.commands.iter().filter_map(|command| {
        let WorkflowCommand::ScheduleActivity {
            activity_id,
            input,
            header,
            request_eager_execution: true,
            ..
        } = command.semantic_command()
        else {
            return None;
        };
        Some(EagerActivity {
            activity_id: activity_id.clone(),
            schedule: Schedule {
                input: input.clone(),
                header: header.clone(),
            },
            request_id: Uuid::new_v4(),
        })
    });
    let asked: Vec<_> = asked.collect();
    req.eager_activities.enabled = enabled;
    req.eager_activities.request_ids = asked
        .iter()
        .map(|asked| (asked.activity_id.clone(), asked.request_id))
        .collect();
    asked
}

/// Those of the activities in `asked` that have started. Such a task has the activity's own
/// priority, and one that a worker polls also inherits the workflow's
/// (`workflow_task_completed_handler.go:658`,
/// `recordactivitytaskstarted/api.go:147 @ v1.32.0`).
fn started_eager_activities(
    state: &WorkflowState,
    asked: Vec<EagerActivity>,
) -> Result<Vec<StartedActivityTask>> {
    let mut tasks = Vec::new();
    for asked in asked {
        let id = &asked.activity_id;
        let (Some(receipt), Some(activity)) = (
            state.activity_start_receipts.get(id),
            state.activities.get(id),
        ) else {
            continue;
        };
        if receipt.request_id == asked.request_id {
            let queue = &receipt.selected_queue;
            let task = started_activity_task(state, id, asked.schedule, queue)?;
            tasks.push(StartedActivityTask {
                priority: activity.priority.clone(),
                ..task
            });
        }
    }
    Ok(tasks)
}

/// The workflow task that has started together with the completion of `completed`, if one has.
///
/// It counts as a sticky match whatever the run says, so the worker gets the events since its last
/// task. It has just completed that one, so it has all others
/// (`respondworkflowtaskcompleted/api.go:784-803 @ v1.32.0`).
fn inline_workflow_task(
    state: &WorkflowState,
    completed: LogicalTaskSeq,
    identity: WorkerIdentity,
) -> Result<Option<StartedWorkflowTask>> {
    let started = state.pending_workflow_task.as_ref().is_some_and(|pending| {
        pending.logical_seq != completed && pending.started_event_id.is_some()
    });
    if !started {
        return Ok(None);
    }
    let version = state.effective_deployment();
    let queue = QueueKey {
        namespace_id: state.namespace_id,
        task_queue: state.task_queue.clone(),
        task_kind: TaskKind::Workflow,
        deployment: version
            .map(|version| DeploymentId(version.deployment_name.clone()))
            .or_else(|| state.deployment.clone()),
        build_id: version
            .map(|version| BuildId(version.build_id.clone()))
            .or_else(|| state.build_id.clone()),
    };
    Ok(Some(StartedWorkflowTask {
        is_sticky_match: true,
        ..started_workflow_task(state, identity, &queue)?
    }))
}
