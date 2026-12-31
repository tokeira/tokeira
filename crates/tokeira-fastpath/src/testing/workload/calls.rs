//! What clients ask, and what they may be answered.

use std::{sync::Arc, time::Duration};

use anyhow::Error;
use tokeira_kernel::{
    CancelRequest, HistoryEventKind, Reject, StartRequest, TerminateRequest,
    WorkflowIdConflictPolicy, WorkflowState,
};
use tokeira_runtime::{
    KernelRejected, MultiOperationError, NewRunRefusals, StartWorkflowResult,
    UpdateLifecycleSnapshot, UpdateLifecycleStage, UpdateOutcome, UpdateWaitPolicy,
    WorkflowClosing, WorkflowNotReady,
};
use tokeira_types::{EventPrincipal, RunId, RunKey, Uuid, WorkflowId};

use super::{
    Reply, Start,
    history::{is_accepted, outcome_of},
    world::{Known, World, name},
};
use crate::{
    backend::UpdateCall,
    callback::CallbackData,
    testing::{
        truth::{Name, Version, Workflow},
        workflows::{attempts, callback, request, set, signal_request, start_request},
    },
    workflow::nanos,
};

/// How long a client waits for an update before it asks again.
const PATIENCE: Duration = Duration::from_secs(5);

/// Whether `state` is what a reader may be shown for `version`. `found` says that the server has
/// found the run so at its start. `deliveries` say how far the callbacks were, which is kept
/// elsewhere once the run has closed.
fn shows(
    state: &WorkflowState,
    version: &Version,
    found: bool,
    deliveries: &[CallbackData],
) -> bool {
    let mut state = state.clone();
    let callbacks = std::mem::take(&mut state.completion_callbacks);
    let same = |version: &WorkflowState, state: &mut WorkflowState| {
        state
            .completion_callbacks
            .clone_from(&version.completion_callbacks);
        state == version
    };
    let is_so_far = |of: &CallbackData| {
        let mut all = of.callbacks.iter().zip(&callbacks);
        of.callbacks.len() == callbacks.len()
            && all.all(|(is, shown)| {
                is.attempts == shown.attempt
                    && is.next_attempt_at == shown.next_attempt_at.map(nanos)
                    && is.attempted_at == shown.last_attempt_complete_time.map(nanos)
            })
    };
    (same(&version.state, &mut state) || found && same(&version.recalled, &mut state))
        && (callbacks == version.state.completion_callbacks
            || !state.is_open() && deliveries.iter().any(is_so_far))
}

/// Who sends the start number `made`.
fn client(made: u64) -> EventPrincipal {
    EventPrincipal {
        principal_type: "test".into(),
        name: format!("client-{made}"),
    }
}

/// Whether `error` says that a run has closed.
fn is_closed(error: &Error) -> bool {
    matches!(
        error.downcast_ref(),
        Some(KernelRejected(Reject::RunClosed(_)))
    )
}

impl World {
    /// The request number `made`, which says what `start` does. The edge makes a new run ID each
    /// time that it is sent.
    fn start_of(&self, start: &Start, made: u64) -> StartRequest {
        let (namespace_id, workflow_id) = name(start.name);
        let now = self.now();
        let run = self.makes().into();
        let run_id = RunId(Uuid::from_u128(run));
        let mut req = start_request(&workflow_id, run, now);
        req.namespace_id = namespace_id;
        req.run_key = RunKey::derive(namespace_id, &req.workflow_id, run_id);
        req.request = request(&format!("start-{made}"), now);
        req.request.principal = Some(client(made));
        if start.uses_existing {
            req.conflict_policy = WorkflowIdConflictPolicy::UseExisting;
        }
        req.retry_policy = start.attempts.map(attempts);
        req.workflow_run_timeout = start.runs_at_most.map(|it| it.try_into().unwrap());
        if start.has_callback {
            let url = format!("http://callback/{made}");
            req.completion_callbacks = vec![callback(&url)];
            self.wants_to_hear(&format!("start-{made}"), url);
        }
        req
    }

    pub(super) async fn starts(self: Arc<Self>, start: Start) {
        let made = self.makes();
        let answer = self
            .ask(|fast| {
                let sent = self.start_of(&start, made);
                async move { fast.start(sent, None, None).await }
            })
            .await;
        let (known, what) = (&answer.known, &answer.what);
        let own = |it: &Workflow| {
            it.start_request_id == format!("start-{made}") && it.principals[0] == Some(client(made))
        };
        match what {
            Ok(StartWorkflowResult::Started { run_key, .. }) => {
                self.finds(known, *run_key, what, |it, _| own(it));
            }
            Ok(StartWorkflowResult::Deduped {
                run_key,
                execution_status,
                ..
            }) => self.finds(known, *run_key, what, |it, version| {
                own(it) && version.state.status == *execution_status
            }),
            Ok(StartWorkflowResult::UsedExisting { run_key, .. }) if start.uses_existing => {
                self.finds(known, *run_key, what, |it, version| {
                    !own(it) && version.state.is_open()
                });
            }
            Ok(StartWorkflowResult::Rejected { run_key, .. }) if !start.uses_existing => {
                self.finds(known, *run_key, what, |it, version| {
                    !own(it) && version.state.is_open()
                });
            }
            _ => panic!("{start:?}: {what:?}"),
        }
    }

    /// The last run of the workflow `name`, as the server says it. If there is none, nobody may
    /// have heard of one before.
    async fn finds_the_last(&self, name: &Name) -> Option<RunKey> {
        let workflow_id = WorkflowId(name.1.clone());
        let answer = self
            .ask(|fast| {
                let (namespace_id, workflow_id) = (name.0, workflow_id.clone());
                async move { fast.resolve(namespace_id, &workflow_id, None).await }
            })
            .await;
        let what = &answer.what;
        let found = what.as_ref().expect("a workflow can always be looked for");
        match found {
            Some(run) => {
                self.is_late_enough(&answer.known, name, *run);
                self.finds(&answer.known, *run, what, |_, _| true);
            }
            None => assert_eq!(answer.known.runs(name), 0, "{name:?} is gone"),
        }
        *found
    }

    /// `run` isn't older than the last run of `name` that anybody has been told of.
    fn is_late_enough(&self, known: &Known, name: &Name, run: RunKey) {
        let truth = self.truth();
        let nth = truth.runs_of(name).iter().position(|it| *it == run);
        let nth = nth.unwrap_or_else(|| panic!("{run:?} is no run of {name:?}"));
        assert!(nth + 1 >= known.runs(name), "{run:?} isn't the last one");
    }

    pub(super) async fn signals(self: Arc<Self>, number: usize) {
        if let Some(run) = self.finds_the_last(&name(number)).await {
            self.nudges(run).await;
        }
    }

    /// Signal `run`.
    pub(super) async fn nudges(&self, run: RunKey) {
        let id = format!("signal-{}", self.makes());
        let answer = self
            .ask(|fast| {
                let signal = signal_request(&id, self.now());
                async move { fast.signal(run, signal).await }
            })
            .await;
        let (known, what) = (&answer.known, &answer.what);
        let is_it = |kind: &HistoryEventKind| {
            matches!(kind, HistoryEventKind::WorkflowExecutionSignaled { request_id, .. }
                if *request_id == id)
        };
        match what {
            Ok(state) => self.finds_read(known, run, what, |it, version, found| {
                shows(state, version, found, &[]) && it.has(version, is_it)
            }),
            Err(error) if is_closed(error) => {
                self.finds(known, run, what, |_, version| !version.state.is_open());
            }
            Err(error) if error.is::<WorkflowClosing>() => {
                self.finds(known, run, what, |_, version| version.closing);
            }
            Err(_) => panic!("{id}: {what:?}"),
        }
    }

    pub(super) async fn cancels(self: Arc<Self>, number: usize) {
        let Some(run) = self.finds_the_last(&name(number)).await else {
            return;
        };
        let id = format!("cancel-{}", self.makes());
        let answer = self
            .ask(|fast| {
                let now = self.now();
                let cancel = CancelRequest {
                    first_execution_run_id: None,
                    reason: id.clone(),
                    external_initiator: None,
                    external_initiated_event_id: 0,
                    links: Vec::new(),
                    request: request(&id, now),
                    now,
                };
                async move { fast.request_cancel(run, cancel).await }
            })
            .await;
        let (known, what) = (&answer.known, &answer.what);
        let state = what.as_ref().unwrap_or_else(|_| panic!("{id}: {what:?}"));
        self.finds_read(known, run, what, |_, version, found| {
            let done = version.state.cancel_requested || !version.state.is_open();
            shows(state, version, found, &[]) && done
        });
    }

    pub(super) async fn terminates(self: Arc<Self>, number: usize) {
        let Some(run) = self.finds_the_last(&name(number)).await else {
            return;
        };
        let id = format!("terminate-{}", self.makes());
        let answer = self
            .ask(|fast| {
                let now = self.now();
                let terminate = TerminateRequest {
                    first_execution_run_id: None,
                    reason: id.clone(),
                    details: None,
                    identity: "tester".into(),
                    links: Vec::new(),
                    request: request(&id, now),
                    now,
                };
                async move { fast.terminate(run, terminate).await }
            })
            .await;
        let (known, what) = (&answer.known, &answer.what);
        let is_it = |kind: &HistoryEventKind| {
            matches!(kind, HistoryEventKind::WorkflowExecutionTerminated { reason, .. }
                if *reason == id)
        };
        match what {
            Ok(state) => self.finds_read(known, run, what, |it, version, found| {
                shows(state, version, found, &[]) && it.has(version, is_it)
            }),
            Err(error) if is_closed(error) => {
                self.finds(known, run, what, |_, version| !version.state.is_open());
            }
            Err(_) => panic!("{id}: {what:?}"),
        }
    }

    fn update_of(&self, id: &str, policy: UpdateWaitPolicy) -> UpdateCall {
        UpdateCall {
            update: set(id),
            request: request(id, self.now()),
            request_bytes: 100,
            callbacks_without_request_id: false,
            policy,
            timeout: PATIENCE,
        }
    }

    pub(super) async fn updates(self: Arc<Self>, number: usize, policy: UpdateWaitPolicy) {
        let name = name(number);
        let id = format!("update-{}", self.makes());
        // Whoever has heard of too little so far asks again, but not for ever: the worker may
        // never do it.
        for _ in 0..3 {
            let Some(run) = self.finds_the_last(&name).await else {
                return;
            };
            let answer = self
                .ask(|fast| {
                    let call = self.update_of(&id, policy.clone());
                    async move { fast.update(run, call).await }
                })
                .await;
            let (known, what) = (&answer.known, &answer.what);
            let Ok(reached) = what else {
                let refused = what.as_ref().unwrap_err();
                return self.may_refuse_the_update(known, run, refused);
            };
            self.may_have_come_so_far(known, run, &id, reached);
            if reached.stage >= UpdateLifecycleStage::Completed {
                return;
            }
        }
    }

    /// The update `id` of `run` is as far as `reached` says.
    fn may_have_come_so_far(
        &self,
        known: &Known,
        run: RunKey,
        id: &str,
        reached: &UpdateLifecycleSnapshot,
    ) {
        assert_eq!(reached.update_id, id);
        self.finds(known, run, reached, |it, version| {
            if reached.workflow_execution.run_id != Some(version.state.run_id) {
                return false;
            }
            let accepted = is_accepted(it, version, id);
            match (reached.stage, &reached.outcome) {
                (UpdateLifecycleStage::Admitted, None) => {
                    accepted || version.state.admitted_updates.contains(id)
                }
                (UpdateLifecycleStage::Accepted, None) => accepted,
                (UpdateLifecycleStage::Completed, Some(outcome)) => match outcome {
                    UpdateOutcome::Completed { .. } => {
                        outcome_of(it, version, id).as_ref() == Some(outcome)
                    }
                    UpdateOutcome::AcceptedRunClosed => accepted && !version.state.is_open(),
                    UpdateOutcome::Rejected { .. } => {
                        !accepted
                            && self.was_given(id, Reply::Rejects)
                            && has_come_back(it, version, id)
                    }
                    UpdateOutcome::RejectedUnprocessed => {
                        !accepted
                            && self.was_given(id, Reply::Ignores)
                            && has_come_back(it, version, id)
                    }
                    UpdateOutcome::CompletedEmpty { .. } => false,
                },
                _ => false,
            }
        });
    }

    fn may_refuse_the_update(&self, known: &Known, run: RunKey, refused: &Error) {
        self.finds(known, run, refused, |it, version| {
            may_be_refused(it, version, known.state(run), refused)
        });
    }

    pub(super) async fn starts_and_updates(self: Arc<Self>, number: usize) {
        let made = self.makes();
        let start = Start {
            name: number,
            uses_existing: true,
            attempts: None,
            runs_at_most: None,
            has_callback: false,
        };
        let id = format!("update-{made}");
        let answer = self
            .ask(|fast| {
                let sent = self.start_of(&start, made);
                let call = self.update_of(&id, UpdateWaitPolicy::Accepted);
                let refusals = NewRunRefusals::default();
                async move {
                    let both = fast.start_and_update(sent, call, refusals).await;
                    both.map_err(|error| match error.downcast() {
                        Ok(MultiOperationError::UpdateFailed { source, .. }) => source,
                        Ok(refused) => refused.into(),
                        Err(error) => error,
                    })
                }
            })
            .await;
        let (known, what) = (&answer.known, &answer.what);
        let own = |it: &Workflow| it.start_request_id == format!("start-{made}");
        match what {
            Ok(both) => {
                let status = both.execution_status;
                // The status is that of the moment when the update came to the run. A repeated
                // request finds its own run and says that it hasn't started one
                // (`service/history/api/multioperation/api.go:192-212,333-339 @ v1.32.0`).
                self.finds(known, both.run_key, what, |it, version| {
                    (own(it) || !both.started) && version.state.status == status
                });
                self.may_have_come_so_far(known, both.run_key, &id, &both.update);
            }
            // It doesn't say of which run it speaks. That is the last one of that time, or one
            // that has come since then, also by this very request.
            Err(refused) => {
                let run = {
                    let truth = self.truth();
                    let runs = truth.runs_of(&name(number)).iter().copied();
                    let mut runs = runs.skip(known.runs(&name(number)).saturating_sub(1));
                    runs.find(|run| {
                        let it = truth.workflow(*run).expect("it has this run");
                        let known = known.state(*run);
                        let mut versions = it.versions[known..].iter();
                        versions.any(|version| may_be_refused(it, version, known, refused))
                    })
                };
                let run = run.unwrap_or_else(|| panic!("{id}: {refused:?} for no reason"));
                self.may_refuse_the_update(known, run, refused);
            }
        }
    }

    /// Read everything of the last run. It is that of one durable state.
    pub(super) async fn looks(self: Arc<Self>, number: usize) {
        let name = name(number);
        let Some(run) = self.finds_the_last(&name).await else {
            return;
        };
        let answer = self
            .ask(|fast| async move { fast.load_run(run).await })
            .await;
        let what = answer.what.expect("a run can always be read");
        let (state, _) = what.expect("a run that anybody has heard of is there");
        let deliveries = self.deliveries_of(run);
        self.finds_read(&answer.known, run, &state, |_, version, found| {
            shows(&state, version, found, &deliveries)
        });

        let answer = self
            .ask(|fast| async move { fast.history(run, 0, usize::MAX).await })
            .await;
        let events = answer.what.expect("a history can always be read");
        let (events, principals): (Vec<_>, Vec<_>) = events.into_iter().unzip();
        self.finds(&answer.known, run, &events, |it, version| {
            let until = ..version.events;
            it.history[until] == events && it.principals[until] == principals
        });
    }
}

/// Whether `refused` is a right answer to an update of `it` at `version`. It was sent when everybody
/// knew of the state `known`.
fn may_be_refused(it: &Workflow, version: &Version, known: usize, refused: &Error) -> bool {
    if refused.is::<WorkflowNotReady>() {
        // One comes to a run whose tasks fail again and again (`updateworkflow/api.go:132` @
        // v1.32.0). Another is forgotten when a task fails that has come to nothing since then
        // (`respondworkflowtaskcompleted/api.go:492`, `update/abort_reason.go:86-103` @ v1.32.0).
        let number = it.number(version);
        return version.state.workflow_task_attempt >= 3
            || number > known && it.gives_a_task_up(number);
    }
    !version.state.is_open() || refused.is::<WorkflowClosing>() && version.closing
}

/// Whether a worker has had the update `id` before `version`, and has given its task back by then.
/// If it has refused the update, history can be without a trace of the task as well
/// (`skipWorkflowTaskCompletedEvent`, `workflow_task_state_machine.go:687-749` @ v1.32.0).
fn has_come_back(it: &Workflow, version: &Version, id: &str) -> bool {
    let earlier = it.versions.iter();
    let mut earlier = earlier.take_while(|earlier| !std::ptr::eq(*earlier, version));
    let was_out = earlier.any(|earlier| {
        let task = earlier.state.pending_workflow_task.as_ref();
        let is_out = task.is_some_and(|task| task.started_event_id.is_some());
        is_out && earlier.state.admitted_updates.contains(id)
    });
    was_out && !version.state.admitted_updates.contains(id)
}
