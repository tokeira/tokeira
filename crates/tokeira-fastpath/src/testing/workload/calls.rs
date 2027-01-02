//! What clients ask, and what they may be answered.

use std::{sync::Arc, time::Duration};

use anyhow::Error;
use tokeira_kernel::{
    CancelRequest, CompletionCallback, HistoryEventKind, Reject, StartRequest, TerminateRequest,
    UpdateProtocolBody, WorkflowIdConflictPolicy, WorkflowState,
};
use tokeira_proto::conversions::common::payload_to_failure;
use tokeira_runtime::{
    KernelRejected, MultiOperationError, NewRunRefusals, StartWorkflowResult,
    UPDATE_WORKFLOW_TASK_FAILED, UPDATE_WORKFLOW_TASK_FAILING, UpdateAbortedByClosingWorkflow,
    UpdateLifecycleSnapshot, UpdateLifecycleStage, UpdateOutcome, UpdateWaitPolicy,
    UpdateWithStartRetryExhausted, WorkflowClosing, WorkflowNotReady,
};
use tokeira_types::{EventPrincipal, RunId, RunKey, Uuid, WorkflowId};

use super::{
    Start,
    answers::Asked,
    duties::callback_state,
    history::{is_accepted, outcome_of},
    world::{Answer, Known, World, name},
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

/// Whether `state` is what a caller may be shown for `version`. `found` says that the server has
/// found the run so at its start.
fn shows(state: &WorkflowState, version: &Version, found: bool) -> bool {
    *state == version.state || found && *state == version.recalled
}

/// Whether `callbacks` are those of the closed run `as_closed` after the attempts that `record`
/// holds.
fn are_so_far(
    callbacks: &[CompletionCallback],
    as_closed: &[CompletionCallback],
    record: &CallbackData,
) -> bool {
    let mut all = callbacks.iter().zip(as_closed).zip(&record.callbacks);
    callbacks.len() == as_closed.len()
        && callbacks.len() == record.callbacks.len()
        && all.all(|((shown, closed), is)| {
            let failure = shown.last_attempt_failure.as_ref();
            shown.spec == closed.spec
                && shown.state == callback_state(is.state)
                && shown.attempt == is.attempts
                && shown.next_attempt_at.map(nanos) == is.next_attempt_at
                && shown.last_attempt_complete_time.map(nanos) == is.attempted_at
                && failure.map(|failure| payload_to_failure(failure).message) == is.failure
        })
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
            // Only a request that was sent before can find its own run.
            Ok(StartWorkflowResult::Deduped {
                run_key,
                execution_status,
                ..
            }) if answer.again => self.finds(known, *run_key, what, |it, version| {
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
    pub(super) async fn finds_the_last(&self, name: &Name) -> Option<RunKey> {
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
                shows(state, version, found) && it.has(version, is_it)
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

    pub(super) fn cancel_of(&self, id: &str) -> CancelRequest {
        let now = self.now();
        CancelRequest {
            first_execution_run_id: None,
            reason: id.into(),
            external_initiator: None,
            external_initiated_event_id: 0,
            links: Vec::new(),
            request: request(id, now),
            now,
        }
    }

    pub(super) fn terminate_of(&self, id: &str) -> TerminateRequest {
        let now = self.now();
        TerminateRequest {
            first_execution_run_id: None,
            reason: id.into(),
            details: None,
            identity: "tester".into(),
            links: Vec::new(),
            request: request(id, now),
            now,
        }
    }

    pub(super) async fn cancels(self: Arc<Self>, number: usize) {
        let Some(run) = self.finds_the_last(&name(number)).await else {
            return;
        };
        let id = format!("cancel-{}", self.makes());
        let answer = self
            .ask(|fast| {
                let cancel = self.cancel_of(&id);
                async move { fast.request_cancel(run, cancel).await }
            })
            .await;
        let (known, what) = (&answer.known, &answer.what);
        let state = what.as_ref().unwrap_or_else(|_| panic!("{id}: {what:?}"));
        self.finds_read(known, run, what, |_, version, found| {
            let done = version.state.cancel_requested || !version.state.is_open();
            shows(state, version, found) && done
        });
    }

    pub(super) async fn terminates(self: Arc<Self>, number: usize) {
        let Some(run) = self.finds_the_last(&name(number)).await else {
            return;
        };
        let id = format!("terminate-{}", self.makes());
        let answer = self
            .ask(|fast| {
                let terminate = self.terminate_of(&id);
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
                shows(state, version, found) && it.has(version, is_it)
            }),
            Err(error) if is_closed(error) => {
                self.finds(known, run, what, |_, version| !version.state.is_open());
            }
            Err(_) => panic!("{id}: {what:?}"),
        }
    }

    pub(super) fn update_of(&self, id: &str, policy: UpdateWaitPolicy) -> UpdateCall {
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
                .asks_for_an_update(Some((&name, &id)), |fast| {
                    let call = self.update_of(&id, policy.clone());
                    async move { fast.update(run, call).await }
                })
                .await;
            let reached = match &answer.what {
                Ok(reached) => reached,
                Err(refused) => {
                    return self.finds(&answer.known, run, refused, |it, version| {
                        self.may_be_refused(it, version, answer.asked, &id, refused)
                    });
                }
            };
            self.may_have_come_so_far(&answer, run, &id, reached);
            if reached.stage >= UpdateLifecycleStage::Completed {
                return;
            }
        }
    }

    /// The update `id` of `run` is as far as `reached` says, which is in `answer`.
    fn may_have_come_so_far<T>(
        &self,
        answer: &Answer<T>,
        run: RunKey,
        id: &str,
        reached: &UpdateLifecycleSnapshot,
    ) {
        assert_eq!(reached.update_id, id);
        self.finds(&answer.known, run, reached, |it, version| {
            if reached.workflow_execution.run_id != Some(version.state.run_id) {
                return false;
            }
            let sent = self.sent();
            let answers = &sent.answers;
            let accepted = is_accepted(it, version, id);
            match (reached.stage, &reached.outcome) {
                (UpdateLifecycleStage::Admitted, None) => {
                    accepted || version.state.admitted_updates.contains(id)
                }
                (UpdateLifecycleStage::Accepted, None) => accepted,
                (UpdateLifecycleStage::Completed, Some(outcome)) => match outcome {
                    UpdateOutcome::Completed { result, .. } => {
                        let is_so = |body: &UpdateProtocolBody| {
                            matches!(body, UpdateProtocolBody::Completed { result: is, .. }
                                if is == result)
                        };
                        outcome_of(it, version, id).as_ref() == Some(outcome)
                            && answers.has_ended(run, id, is_so)
                    }
                    UpdateOutcome::AcceptedRunClosed => {
                        let is_done = outcome_of(it, version, id).is_some();
                        accepted && !is_done && !version.state.is_open()
                    }
                    UpdateOutcome::Rejected { failure, .. } => {
                        let is_so = |body: &UpdateProtocolBody| {
                            matches!(body, UpdateProtocolBody::Rejected { failure: is, .. }
                                if is == failure)
                        };
                        !accepted && answers.has_refused((it, version), answer.asked, id, is_so)
                    }
                    UpdateOutcome::RejectedUnprocessed => {
                        !accepted && answers.has_ignored((it, version), answer.asked, id)
                    }
                    UpdateOutcome::CompletedEmpty { .. } => false,
                },
                _ => false,
            }
        });
    }

    /// Whether `refused` is what the server may have said at `version` of `it` to a client that has
    /// `asked` for the update `id`.
    fn may_be_refused(
        &self,
        it: &Workflow,
        version: &Version,
        asked: Asked,
        id: &str,
        refused: &Error,
    ) -> bool {
        let state = &version.state;
        if let Some(refused) = refused.downcast_ref::<WorkflowNotReady>() {
            return match refused.message {
                // `updateworkflow/api.go:33-34,132-142` @ v1.32.0.
                UPDATE_WORKFLOW_TASK_FAILING => state.workflow_task_attempt >= 3,
                UPDATE_WORKFLOW_TASK_FAILED => self.sent().answers.has_let_go(it, asked, id, true),
                _ => false,
            };
        }
        // Who waits for an update that no worker has taken on hears of the end of the run, and is
        // to try again if another one goes on for it (`update/abort_reason.go:52-83` @ v1.32.0).
        if refused.is::<WorkflowClosing>() {
            return version.closing || !state.is_open() && !it.ends_for_good();
        }
        let is_aborted = refused.is::<UpdateAbortedByClosingWorkflow>()
            || refused.is::<UpdateWithStartRetryExhausted>();
        !state.is_open()
            && (is_closed(refused)
                || is_aborted && it.ends_for_good() && !is_accepted(it, version, id))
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
        let (id, name) = (format!("update-{made}"), name(number));
        let answer = self
            .asks_for_an_update(Some((&name, &id)), |fast| {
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
                // The status is that of the moment when the update came to the run. Only a repeated
                // request can find its own run and say that it hasn't started one
                // (`service/history/api/multioperation/api.go:192-212,333-339 @ v1.32.0`).
                self.finds(known, both.run_key, what, |it, version| {
                    let is_right = match both.started {
                        true => own(it),
                        false => !own(it) || answer.again,
                    };
                    is_right && version.state.status == status
                });
                self.may_have_come_so_far(&answer, both.run_key, &id, &both.update);
            }
            // It doesn't say of which run it speaks. That is the last one of that time, or one
            // that has come since then, also by this very request.
            Err(refused) => {
                let is_deduped = matches!(
                    refused.downcast_ref(),
                    Some(MultiOperationError::StartDeduped)
                );
                let fits = |it: &Workflow, version: &Version| match is_deduped {
                    true => own(it) && answer.again && !version.state.is_open(),
                    false => self.may_be_refused(it, version, answer.asked, &id, refused),
                };
                let run = {
                    let truth = self.truth();
                    let had_it = |it: &&Workflow| {
                        let mut versions = it.versions.iter();
                        versions.any(|version| version.state.admitted_updates.contains(&id))
                    };
                    // The server itself tries once more if the first run closes
                    // (`service/history/api/multioperation/api.go:126-160 @ v1.32.0`).
                    let twice = truth.all_of(&name).filter(had_it).count() > 1;
                    assert!(
                        twice || !refused.is::<UpdateWithStartRetryExhausted>(),
                        "{id}: {refused:?} after one run"
                    );
                    let runs = truth.runs_of(&name).iter().copied();
                    let mut runs = runs.skip(known.runs(&name).saturating_sub(1));
                    runs.find(|run| {
                        let it = truth.workflow(*run).expect("it has this run");
                        let mut versions = it.versions[known.state(*run)..].iter();
                        versions.any(|version| fits(it, version))
                    })
                };
                let run = run.unwrap_or_else(|| panic!("{id}: {refused:?} for no reason"));
                self.finds(known, run, refused, fits);
            }
        }
    }

    /// Read everything of the last run. It is that of one durable state.
    pub(super) async fn looks(self: Arc<Self>, number: usize) {
        let name = name(number);
        if let Some(run) = self.finds_the_last(&name).await {
            self.reads(run).await;
        }
    }

    /// The closed run `run` is shown with `callbacks`. That is how far they were after one of the
    /// recorded attempts, and not one that comes before those which somebody has been told of.
    fn finds_attempts(&self, known: &Known, run: RunKey, callbacks: &[CompletionCallback]) {
        let records = self.deliveries_of(run);
        let as_closed = {
            let truth = self.truth();
            let it = truth.workflow(run).expect("it was just there");
            it.state().completion_callbacks.clone()
        };
        let told = known.attempts(run);
        if told == 0 && callbacks == as_closed {
            return;
        }
        let nth = records
            .iter()
            .rposition(|it| are_so_far(callbacks, &as_closed, it));
        let number = nth.map_or(0, |nth| nth + 1);
        assert!(
            number >= told.max(1),
            "{run:?} is shown with {callbacks:?}, and {told} of {records:?} are known"
        );
        self.shows_attempts(run, number);
    }

    /// Read everything of `run`.
    pub(super) async fn reads(&self, run: RunKey) {
        let answer = self
            .ask(|fast| async move { fast.load_run(run).await })
            .await;
        let what = answer.what.expect("a run can always be read");
        let (state, _) = what.expect("a run that anybody has heard of is there");
        self.finds_read(&answer.known, run, &state, |_, version, found| {
            // Once a run has closed, it says no more how far its callbacks are.
            let mut state = state.clone();
            if !state.is_open() {
                let as_closed = &version.state.completion_callbacks;
                state.completion_callbacks.clone_from(as_closed);
            }
            shows(&state, version, found)
        });
        if !state.is_open() {
            self.finds_attempts(&answer.known, run, &state.completion_callbacks);
        }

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
