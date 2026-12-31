//! What workers are given, and what they do with it.

use std::{collections::HashSet, sync::Arc, time::Duration};

use tokeira_kernel::{
    HistoryEventKind, WorkflowCommand, WorkflowState, WorkflowTaskCompletedRequest,
    WorkflowTaskFailedCause,
};
use tokeira_runtime::{
    ActivityFailure, CompletionDeployment, InvalidWorkflowCommand, QueryAnswers,
    StartedActivityTask, WorkflowActivation,
};
use tokeira_types::{
    ActivityTaskToken, QueueKey, RunId, RunKey, TaskKind, TaskQueueName, Uuid, WorkflowId,
    WorkflowTaskToken,
};
use tokio::time::{Instant, sleep};

use super::{
    Doing, End, IDS, NAMESPACES, Plan, Reply, Want,
    history::{has_done, has_failed, runs},
    world::{Known, World, namespace_id},
};
use crate::{
    backend::Attempt,
    testing::{
        truth::causes::CALL,
        workflows::{
            QUEUE, accept, attempts, boom, cancel, complete_workflow, completion, continue_as_new,
            fail_workflow, payloads, reject, request, respond, schedule_activity, signal,
            start_child, worker,
        },
    },
    workflow::FailOutcome,
};

/// How long a worker of the script waits for work.
const POLL: Duration = Duration::from_secs(5);

fn queue(namespace: usize, task_kind: TaskKind) -> QueueKey {
    QueueKey {
        namespace_id: namespace_id(namespace),
        task_queue: TaskQueueName(QUEUE.into()),
        task_kind,
        build_id: None,
        deployment: None,
    }
}

/// Whether the attempt of `token` at an activity runs in `state`.
fn is_done(state: &WorkflowState, token: &ActivityTaskToken) -> bool {
    let activity = state.activities.get(&token.activity_id);
    activity.is_some_and(|it| {
        it.schedule_event_id == token.schedule_event_id
            && it.attempt == token.attempt
            && it.started_at.is_some()
    })
}

/// What the server says of the first of `commands` that can't be done after those before it.
fn first_mistake(commands: &[WorkflowCommand]) -> Option<&'static str> {
    let (mut started, mut cancelled) = (HashSet::new(), HashSet::new());
    commands.iter().find_map(|command| match command {
        WorkflowCommand::StartChildWorkflow {
            child_workflow_id, ..
        } => {
            started.insert(child_workflow_id);
            None
        }
        // `command_attr_validator.go:291-296` @ v1.32.0.
        WorkflowCommand::RequestCancelExternalWorkflowExecution {
            target_workflow_id, ..
        } if started.contains(target_workflow_id) => {
            Some("BadRequestCancelExternalWorkflowExecutionAttributes: Start and RequestCancel")
        }
        // `mutable_state_impl.go:5489-5508` @ v1.32.0.
        WorkflowCommand::CancelTimer { timer_id } => {
            let is_there = cancelled.insert(timer_id);
            (!is_there).then_some("BadCancelTimerAttributes: ")
        }
        _ => None,
    })
}

/// Whether nothing will happen to the run by itself.
fn waits_for_nothing(state: &WorkflowState) -> bool {
    state.timers.is_empty()
        && state.activities.is_empty()
        && state.children.is_empty()
        && state.pending_external_signals.is_empty()
        && state.pending_external_cancels.is_empty()
}

impl World {
    pub(super) async fn works(self: Arc<Self>, namespace: usize, plan: Plan) {
        self.works_for(namespace, &plan, POLL).await;
    }

    /// Wait for a workflow task and do it as `plan` says. False if there was none.
    async fn works_for(&self, namespace: usize, plan: &Plan, patience: Duration) -> bool {
        let queue = queue(namespace, TaskKind::Workflow);
        let answer = self
            .ask(|fast| {
                let queue = queue.clone();
                async move {
                    let leave = std::future::pending();
                    fast.poll_workflow_task(&queue, false, worker(), patience, leave)
                        .await
                }
            })
            .await;
        let what = answer.what.expect("a worker can always ask for work");
        let Some(task) = what else {
            return false;
        };
        let WorkflowActivation::WorkflowTask(task) = task else {
            panic!("nobody has asked for {task:?}");
        };
        let token = &task.token;
        let run = task.run_key;
        self.is_handed_out(format!("{token:?}"));
        self.finds(&answer.known, run, &task, |_, version| {
            runs(&version.state, token)
        });
        let state = {
            let truth = self.truth();
            let versions = &truth.workflow(run).expect("it has this task").versions;
            let started = versions.iter().find(|version| runs(&version.state, token));
            started.expect("it was just there").state.clone()
        };

        let answer = self
            .ask(|fast| {
                let token = token.clone();
                async move { fast.updates_of_task(&token).await }
            })
            .await;
        // Whoever has lost the task in the meantime gets none.
        let updates = answer.what.unwrap_or_default();
        for update in &updates {
            self.finds(&answer.known, run, &updates, |_, version| {
                version.state.admitted_updates.contains(&update.update_id)
            });
            self.gives(&update.update_id, plan.updates);
        }

        sleep(plan.thinks).await;
        let mut commands = Vec::new();
        for update in updates {
            let id = update.update_id.clone();
            match plan.updates {
                Reply::Does | Reply::Accepts => {
                    commands.push(accept(update, state.last_event_id));
                    if plan.updates == Reply::Does {
                        commands.push(respond(&id, &id));
                    }
                }
                Reply::Rejects => commands.push(reject(&id)),
                Reply::Ignores => {}
            }
        }
        if plan.updates == Reply::Does {
            commands.extend(state.pending_updates.keys().map(|id| respond(id, id)));
        }
        commands.extend(plan.wants.iter().flat_map(|want| self.asks(want, &state)));
        let (now, mut ends) = (self.now(), plan.ends);
        if ends == End::CompletesOnceIdle {
            ends = match waits_for_nothing(&state) {
                true => End::Completes,
                false => End::Waits,
            };
        }
        match ends {
            End::Completes => commands.push(complete_workflow()),
            End::Fails => commands.push(fail_workflow()),
            End::GoesOn => {
                let mut goes_on = continue_as_new(None);
                if let WorkflowCommand::ContinueAsNew { new_run_id, .. } = &mut goes_on {
                    *new_run_id = RunId(Uuid::from_u128(self.makes().into()));
                }
                commands.push(goes_on);
            }
            End::FailsTheTask => {
                self.gives_up(token).await;
                return true;
            }
            End::NeverAnswers => return true,
            End::Waits | End::CompletesOnceIdle => {}
        }
        let done = completion(&state, commands, now);
        self.answers(token, done).await;
        true
    }

    /// The commands for `want` in a run that is in `state`.
    fn asks(&self, want: &Want, state: &WorkflowState) -> Vec<WorkflowCommand> {
        let made = self.makes();
        let one = match want {
            Want::Activity(times) => {
                let mut activity = schedule_activity();
                if let WorkflowCommand::ScheduleActivity {
                    activity_id,
                    retry_policy,
                    ..
                } = &mut activity
                {
                    *activity_id = format!("activity-{made}");
                    *retry_policy = Some(attempts(*times));
                }
                activity
            }
            Want::Timer(time) => WorkflowCommand::StartTimer {
                timer_id: format!("timer-{made}"),
                fire_at: self.now() + *time,
            },
            Want::CancelTimers => {
                // The kernel keeps the delay of a run's first task as a timer, too, but history
                // has none, so no worker can name it. In v1.32.0 it isn't a timer of the
                // workflow, and a command that names it fails the task (`task_generator.go:
                // 375-406`, `mutable_state_impl.go:5489-5501` @ v1.32.0).
                let timers = state.timers.values().filter(|it| it.started_event_id != 0);
                let timers = timers.map(|timer| timer.timer_id.clone());
                return timers
                    .map(|timer_id| WorkflowCommand::CancelTimer { timer_id })
                    .collect();
            }
            Want::Child(id, policy) => start_child(*policy, |child| {
                if let WorkflowCommand::StartChildWorkflow {
                    child_workflow_id,
                    namespace_id,
                    ..
                } = child
                {
                    *child_workflow_id = WorkflowId(IDS[*id].into());
                    *namespace_id = state.namespace_id;
                }
            }),
            Want::Signal(id) => {
                let mut signal = signal(IDS[*id], None, false);
                if let WorkflowCommand::SignalExternalWorkflowExecution {
                    target_namespace_id,
                    signal_name,
                    ..
                } = &mut signal
                {
                    *target_namespace_id = state.namespace_id;
                    *signal_name = format!("{CALL}{made}");
                }
                signal
            }
            Want::Cancel(id) => {
                let mut cancel = cancel(IDS[*id], None, false);
                if let WorkflowCommand::RequestCancelExternalWorkflowExecution {
                    target_namespace_id,
                    ..
                } = &mut cancel
                {
                    *target_namespace_id = state.namespace_id;
                }
                cancel
            }
        };
        vec![one]
    }

    /// The worker answers the task `token` with `done`.
    async fn answers(&self, token: &WorkflowTaskToken, done: WorkflowTaskCompletedRequest) {
        let answer = self
            .ask(|fast| {
                let done = done.clone();
                async move {
                    let (deployment, nobody) = (CompletionDeployment::None, QueryAnswers::new());
                    let answered = fast.complete_workflow_task(done, deployment, None, nobody);
                    answered.await
                }
            })
            .await;
        let (known, what) = (&answer.known, &answer.what);
        let run = token.run_key;
        match what {
            Ok(completed) => self.finds(known, run, what, |it, version| {
                completed.state == version.state
                    && !runs(&version.state, token)
                    && has_done(it, version, token, &done.commands)
            }),
            Err(error) => match error.downcast_ref::<InvalidWorkflowCommand>() {
                Some(failed) => self.may_fail(token, &done.commands, failed),
                None => self.is_over(known, token, error),
            },
        }
    }

    /// The server has refused `commands`, with which a worker has answered the task `token`. A
    /// worker of a workload can have made a [`first_mistake`]. The server fails a first attempt
    /// for that, and leaves a repeated one to its timeout. Or it has ended the workflow without
    /// having seen every event that has come. That fails any attempt
    /// (`respondworkflowtaskcompleted/api.go:382,510`,
    /// `workflow_task_completed_handler.go:801,856,1047` @ v1.32.0).
    fn may_fail(
        &self,
        token: &WorkflowTaskToken,
        commands: &[WorkflowCommand],
        failed: &InvalidWorkflowCommand,
    ) {
        let ends = commands.last().is_some_and(|last| {
            matches!(
                last,
                WorkflowCommand::CompleteWorkflow { .. }
                    | WorkflowCommand::FailWorkflow { .. }
                    | WorkflowCommand::ContinueAsNew { .. }
            )
        });
        let truth = self.truth();
        let it = truth.workflow(token.run_key).expect("it had a task");
        let mut versions = it.versions.iter();
        let overlooks = versions.any(|version| {
            runs(&version.state, token) && !version.state.buffered_events.is_empty()
        });
        let is_right = match first_mistake(commands) {
            Some(mistake) => {
                failed.message.starts_with(mistake) && failed.task_failed == (token.attempt == 1)
            }
            None => failed.message == "UnhandledCommand" && failed.task_failed && ends && overlooks,
        };
        assert!(
            is_right && (!failed.task_failed || has_failed(it, it.now(), token)),
            "{failed:?} for {commands:?} of {token:?}"
        );
    }

    /// Somebody else has ended the task `token`, or this worker with an earlier call. Or it was a
    /// speculative one, and the server has begun since then and never knew it
    /// (`respondworkflowtaskcompleted/api.go:204-211` @ v1.32.0).
    fn is_over(&self, known: &Known, token: &WorkflowTaskToken, what: &dyn std::fmt::Debug) {
        self.finds_read(known, token.run_key, what, |_, version, found| {
            !runs(&version.state, token) || found && !runs(&version.recalled, token)
        });
    }

    async fn gives_up(&self, token: &WorkflowTaskToken) {
        let id = format!("fail-{}", self.makes());
        let answer = self
            .ask(|fast| {
                let (token, now) = (token.clone(), self.now());
                let cause = WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure;
                let request = request(&id, now);
                async move {
                    fast.fail_workflow_task(token, cause, Some(boom()), worker(), request)
                        .await
                }
            })
            .await;
        let (known, what) = (&answer.known, &answer.what);
        match what {
            Ok(_) => self.finds(known, token.run_key, what, |it, version| {
                has_failed(it, version, token)
            }),
            Err(_) => self.is_over(known, token, what),
        }
    }

    pub(super) async fn does_an_activity(self: Arc<Self>, namespace: usize, doing: Doing) {
        self.does_one(namespace, doing, POLL).await;
    }

    /// Wait for an activity and do it. False if there was none.
    async fn does_one(&self, namespace: usize, doing: Doing, patience: Duration) -> bool {
        let queue = queue(namespace, TaskKind::Activity);
        let answer = self
            .ask(|fast| {
                let queue = queue.clone();
                async move {
                    let leave = std::future::pending();
                    fast.poll_activity_task(&queue, worker(), patience, leave)
                        .await
                }
            })
            .await;
        let what = answer.what.expect("a worker can always ask for work");
        let Some(task) = what else {
            return false;
        };
        let token = &task.token;
        self.is_handed_out(format!("{token:?}"));
        self.finds(&answer.known, task.run_key, &task, |_, version| {
            is_done(&version.state, token)
        });
        match doing {
            Doing::NeverAnswers => {}
            Doing::Completes => self.completes_the_activity(&task).await,
            Doing::Reports => {
                self.reports(token).await;
                sleep(Duration::from_secs(1)).await;
                self.completes_the_activity(&task).await;
            }
            Doing::Fails => self.fails_the_activity(token).await,
        }
        true
    }

    async fn completes_the_activity(&self, task: &StartedActivityTask) {
        let token = &task.token;
        let id = format!("result-{}", self.makes());
        let answer = self
            .ask(|fast| {
                let (attempt, now) = (Attempt::Token(token.clone()), self.now());
                let (result, request) = (payloads(&id), request(&id, now));
                async move {
                    fast.complete_activity(attempt, result, Some(worker()), request)
                        .await
                }
            })
            .await;
        let (known, what) = (&answer.known, &answer.what);
        match what {
            Ok(state) => self.finds(known, token.run_key, what, |it, version| {
                *state == version.state
                    && it.has(version, |kind| {
                        matches!(kind, HistoryEventKind::ActivityTaskCompleted { result, .. }
                            if *result == payloads(&id))
                    })
            }),
            Err(_) => self.has_moved_on(known, token, what),
        }
    }

    async fn reports(&self, token: &ActivityTaskToken) {
        let half = payloads(&format!("half-{}", self.makes()));
        let answer = self
            .ask(|fast| {
                let attempt = Attempt::Token(token.clone());
                let details = Some(half.clone());
                async move {
                    fast.record_heartbeat(attempt, details, Some(worker()))
                        .await
                }
            })
            .await;
        match &answer.what {
            Ok(_) => self.finds(&answer.known, token.run_key, &answer.what, |_, version| {
                let activity = version.state.activities.get(&token.activity_id);
                let details = activity.and_then(|it| it.heartbeat_details.as_ref());
                is_done(&version.state, token) && details == Some(&half)
            }),
            Err(_) => self.has_moved_on(&answer.known, token, &answer.what),
        }
    }

    async fn fails_the_activity(&self, token: &ActivityTaskToken) {
        let id = format!("failure-{}", self.makes());
        let answer = self
            .ask(|fast| {
                let (attempt, now) = (Attempt::Token(token.clone()), self.now());
                let (kind, request) = (ActivityFailure::Other, request(&id, now));
                async move {
                    fast.fail_activity(attempt, boom(), kind, None, Some(worker()), request)
                        .await
                }
            })
            .await;
        let (known, what) = (&answer.known, &answer.what);
        let run = token.run_key;
        match what {
            Ok(FailOutcome::Retrying { attempt, .. }) => {
                self.finds(known, run, what, |_, version| {
                    let activity = version.state.activities.get(&token.activity_id);
                    activity.is_some_and(|it| it.attempt == *attempt)
                });
            }
            Ok(FailOutcome::Failed(_)) => self.finds(known, run, what, |it, version| {
                it.has(version, |kind| {
                    matches!(kind, HistoryEventKind::ActivityTaskFailed { activity_id, .. }
                        if *activity_id == token.activity_id)
                })
            }),
            Err(_) => self.has_moved_on(known, token, what),
        }
    }

    /// The attempt `token` at an activity is over, or its run.
    fn has_moved_on(&self, known: &Known, token: &ActivityTaskToken, what: &dyn std::fmt::Debug) {
        self.finds(known, token.run_key, what, |_, version| {
            !version.state.is_open() || !is_done(&version.state, token)
        });
    }

    /// Workers do all that is left, and the workflows end one after the other.
    pub(super) async fn finishes(&self) {
        let plan = Plan {
            thinks: Duration::ZERO,
            wants: Vec::new(),
            updates: Reply::Does,
            ends: End::CompletesOnceIdle,
        };
        let soon = Duration::from_millis(100);
        let began = Instant::now();
        loop {
            let open = self.open();
            if open.is_empty() {
                return;
            }
            // With workers at hand no workflow here has that long to go. So one of these waits for
            // something that never comes.
            let left = began.elapsed() < Duration::from_secs(600);
            assert!(left, "they never end: {open:#?}");
            for (run, _) in open {
                if self.needs_a_nudge(run) {
                    self.nudges(run).await;
                }
            }
            for namespace in 0..NAMESPACES {
                while self.works_for(namespace, &plan, soon).await {}
                while self.does_one(namespace, Doing::Completes, soon).await {}
            }
            sleep(Duration::from_secs(1)).await;
        }
    }

    fn needs_a_nudge(&self, run: RunKey) -> bool {
        let truth = self.truth();
        let it = truth.workflow(run).expect("nothing is deleted");
        let state = it.state();
        state.is_open() && state.pending_workflow_task.is_none() && waits_for_nothing(state)
    }
}
