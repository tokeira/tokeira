//! The requests of a run's updates that no worker has answered, and the callers who wait for
//! them.
//!
//! The kernel keeps only an update's ID (`WorkflowState::admitted_updates`, then
//! `pending_updates`). The request itself lies here until a worker accepts it, as in v1.32.0's
//! registry in memory (`service/history/workflow/update/registry.go` @ v1.32.0). The normal
//! engine has a registry of its own (`tokeira-runtime`, `update.rs`). There an entry is bound to
//! a command of a lane and to a shard, and the fast path has neither, so that one can't serve
//! both.
//!
//! **Memory only, never authority.** A restart loses the requests of updates that no worker has
//! accepted, which is what v1.32.0 loses when it reloads a run. The run forgets such an ID then
//! ([`WorkflowRun::forget_volatile`]), and a client that repeats its request makes a new
//! update of it. Updates that were accepted or completed are answered from history.
//!
//! **It changes only under the lock of the run's workflow ID**, and after the change of the run
//! is durable. So what it holds and what the run says fit together for everybody who has the
//! lock. Only [`UpdateRegistry::leave`] and [`UpdateRegistry::take_to_send`] come without it.
//!
//! **Which task has a request is said by the task's sequence.** An entry has the workflow task on
//! which it was last sent. A task that fails or times out is followed by one with another
//! sequence. That one doesn't have the request yet, so nobody has to change the entry when a task
//! ends. Each such task is a repeated attempt, and v1.32.0 sends its updates again on one
//! (`includeAlreadySent`, `recordworkflowtaskstarted/api.go:452-457` @ v1.32.0).
//!
//! **A heartbeat keeps an update sent.** It leaves the updates that the worker has neither
//! accepted nor rejected with that worker, and in v1.32.0 an update that was sent never goes
//! back to admitted. So the task that the heartbeat's own response starts doesn't carry it again
//! (`update.go:551-591`, `recordworkflowtaskstarted/api.go:452-457` @ v1.32.0), and the worker
//! answers it on a later task. [`UpdateRegistry::keep_across_heartbeat`] makes such an entry
//! count as sent on every task from its own on, until a worker polls a task of the run
//! ([`UpdateRegistry::send_again`]) or a repeated attempt sends it again.
//!
//! [`WorkflowRun::forget_volatile`]: crate::workflow::WorkflowRun::forget_volatile

use std::{
    collections::HashMap,
    mem,
    sync::{Mutex, MutexGuard},
};

use tokeira_kernel::{
    AdmittedUpdateRequest, HistoryEvent, UpdateProtocolBody, WorkflowCommand, WorkflowState,
};
use tokeira_runtime::{UpdateOutcome, UpdateWaitPolicy, decisions::recorded_update};
use tokeira_types::{Payload, RunKey};
use tokio::sync::oneshot;

use crate::successor::continues;

#[cfg(test)]
mod tests;

/// What a caller who waits for an update is told. The aborts follow v1.32.0's
/// (`service/history/workflow/update/abort_reason.go` @ v1.32.0).
#[derive(Clone, Debug)]
pub(crate) enum UpdateResolution {
    /// A worker accepted it.
    Accepted,
    /// It is over, and this is what came of it. A rejection writes no event, so nobody could
    /// read it from history.
    Completed(UpdateOutcome),
    /// The run closed with no next run before a worker accepted it, or a worker answered it only
    /// after the command that closed the run.
    AbortedByClosingWorkflow,
    /// The run went on in a new one before a worker accepted it.
    WorkflowContinuing,
    /// The server failed the workflow task that carried it, because the completion had an
    /// invalid command or message. v1.32.0 answers `workflowTaskFailErr`, which isn't repeated
    /// (`AbortReasonWorkflowTaskFailed`, `abort_reason.go:86-103`, `errors_failures.go:14` @
    /// v1.32.0).
    AbortedByWorkflowTaskFailure,
}

/// A caller who waits for an update.
#[derive(Debug)]
struct Waiter {
    policy: UpdateWaitPolicy,
    tx: oneshot::Sender<UpdateResolution>,
}

impl Waiter {
    /// Tell the caller, who may be gone.
    fn resolve(self, resolution: UpdateResolution) {
        let _ = self.tx.send(resolution);
    }
}

/// A request that no worker has accepted.
#[derive(Debug)]
struct Unanswered {
    /// The first caller's request, with everything in it. The worker gets it and the accepted
    /// event records it. A later caller with the same ID only waits (`update.go:320-352,
    /// 563-591, 625-647` @ v1.32.0).
    request: AdmittedUpdateRequest,
    request_bytes: u64,
    /// The order of admission. The messages of a workflow task follow it (`registry.go:344-349`
    /// @ v1.32.0).
    admitted: u64,
    /// The workflow task, by its logical sequence, on which it was last sent.
    sent_on: Option<u64>,
    /// Whether a heartbeat left it with the worker.
    kept: bool,
}

impl Unanswered {
    /// Whether the worker that has workflow task `logical_seq` has this request.
    fn sent_for(&self, logical_seq: u64) -> bool {
        self.sent_on
            .is_some_and(|sent| sent == logical_seq || (self.kept && sent < logical_seq))
    }
}

#[derive(Debug)]
struct Entry {
    /// `None` once a worker has accepted the update. v1.32.0 lets the request go then as well
    /// (`onAcceptanceMsg`, `update.go:659-667` @ v1.32.0). The entry is there only for those who
    /// wait from then on.
    unanswered: Option<Unanswered>,
    waiters: Vec<Waiter>,
}

impl Entry {
    fn sent_for(&self, logical_seq: u64) -> bool {
        let unanswered = self.unanswered.as_ref();
        unanswered.is_some_and(|request| request.sent_for(logical_seq))
    }
}

/// See the module's documentation.
#[derive(Debug, Default)]
pub(crate) struct UpdateRegistry {
    held: Mutex<Held>,
}

/// The entries of each run by update ID. A run without any has no place here, so whoever asks
/// for a run's updates looks at no other run's.
#[derive(Debug, Default)]
struct Held {
    runs: HashMap<RunKey, HashMap<String, Entry>>,
    admitted: u64,
}

impl Held {
    fn unanswered(&mut self, run: RunKey, update_id: &str) -> Option<&mut Unanswered> {
        let entry = self.runs.get_mut(&run)?.get_mut(update_id)?;
        entry.unanswered.as_mut()
    }

    fn all_unanswered(&mut self, run: RunKey) -> impl Iterator<Item = &mut Unanswered> {
        let entries = self.runs.get_mut(&run).into_iter().flatten();
        entries.filter_map(|(_, entry)| entry.unanswered.as_mut())
    }

    fn retain(&mut self, run: RunKey, stays: impl FnMut(&String, &mut Entry) -> bool) {
        if let Some(entries) = self.runs.get_mut(&run) {
            entries.retain(stays);
            if entries.is_empty() {
                self.runs.remove(&run);
            }
        }
    }
}

impl UpdateRegistry {
    fn held(&self) -> MutexGuard<'_, Held> {
        self.held.lock().expect("no use of the registry panics")
    }

    /// Hold the request of an update that `run` has just admitted.
    pub(crate) fn hold(&self, run: RunKey, request: AdmittedUpdateRequest, request_bytes: u64) {
        let mut held = self.held();
        held.admitted += 1;
        let update_id = request.update_id.clone();
        let entry = Entry {
            unanswered: Some(Unanswered {
                request,
                request_bytes,
                admitted: held.admitted,
                sent_on: None,
                kept: false,
            }),
            waiters: Vec::new(),
        };
        held.runs.entry(run).or_default().insert(update_id, entry);
    }

    /// Wait for an update that `run` has admitted or accepted, and that isn't over.
    ///
    /// Nothing is held of an update that was accepted before the server started, or for which
    /// nobody has waited since. It gets a new entry, and what the run says of it later is told
    /// there.
    pub(crate) fn join(
        &self,
        run: RunKey,
        update_id: &str,
        policy: UpdateWaitPolicy,
    ) -> oneshot::Receiver<UpdateResolution> {
        let (tx, rx) = oneshot::channel();
        let mut held = self.held();
        let updates = held.runs.entry(run).or_default();
        let entry = updates.entry(update_id.to_owned()).or_insert(Entry {
            unanswered: None,
            waiters: Vec::new(),
        });
        // A client that breaks its call off leaves its waiter behind, and may come again and again.
        entry.waiters.retain(|waiter| !waiter.tx.is_closed());
        entry.waiters.push(Waiter { policy, tx });
        rx
    }

    /// A caller has closed its receiver and goes. Whether a worker has accepted the update by now
    /// is what the caller gets then.
    ///
    /// The request stays: a caller that gives up doesn't take back an update that was admitted.
    pub(crate) fn leave(&self, run: RunKey, update_id: &str) -> bool {
        let mut accepted = false;
        self.held().retain(run, |id, entry| {
            if id == update_id {
                accepted = entry.unanswered.is_none();
                entry.waiters.retain(|waiter| !waiter.tx.is_closed());
            }
            entry.unanswered.is_some() || !entry.waiters.is_empty()
        });
        accepted
    }

    /// The request of an update that `run` has admitted and no worker has accepted.
    pub(crate) fn info(&self, run: RunKey, update_id: &str) -> Option<AdmittedUpdateRequest> {
        self.held()
            .unanswered(run, update_id)
            .map(|update| update.request.clone())
    }

    /// Whether a worker has had this request and hasn't answered it. That holds as well if its
    /// workflow task has failed or timed out since, because in v1.32.0 an update that was sent
    /// never goes back (`update.go:551-554` @ v1.32.0). Callbacks that a repeated request brings
    /// wait for the acceptance then (`Command::AttachUpdateCallbacks`).
    pub(crate) fn is_sent(&self, run: RunKey, update_id: &str) -> bool {
        self.held()
            .unanswered(run, update_id)
            .is_some_and(|update| update.sent_on.is_some())
    }

    /// How many bytes the requests of `run` have that no worker has accepted. The kernel's limit
    /// is about them.
    pub(crate) fn held_request_bytes(&self, run: RunKey) -> u64 {
        self.held()
            .all_unanswered(run)
            .map(|update| update.request_bytes)
            .fold(0, u64::saturating_add)
    }

    /// The requests that workflow task `logical_seq` is to carry, in the order of admission, and
    /// marked as sent on it: those that are neither accepted nor sent for this task already.
    /// With `include_sent` also the latter, because a repeated attempt sends them again
    /// (`update.go:551-591` @ v1.32.0).
    pub(crate) fn take_to_send(
        &self,
        run: RunKey,
        logical_seq: u64,
        include_sent: bool,
    ) -> Vec<AdmittedUpdateRequest> {
        let mut held = self.held();
        let mut chosen: Vec<_> = held
            .all_unanswered(run)
            .filter(|update| include_sent || !update.sent_for(logical_seq))
            .map(|update| {
                update.sent_on = Some(logical_seq);
                update.kept = false;
                (update.admitted, update.request.clone())
            })
            .collect();
        chosen.sort_by_key(|(admitted, _)| *admitted);
        chosen.into_iter().map(|(_, request)| request).collect()
    }

    /// Leave the updates that were sent on workflow task `logical_seq` with the worker, whose
    /// completion of that task is a heartbeat. The tasks after it count them as sent.
    ///
    /// This comes before anybody can start the next task or get its updates.
    pub(crate) fn keep_across_heartbeat(&self, run: RunKey, logical_seq: u64) {
        for update in self.held().all_unanswered(run) {
            update.kept |= update.sent_for(logical_seq);
        }
    }

    /// Count what a heartbeat left with the worker as unsent again, because a worker has polled
    /// the run's next workflow task and didn't get it in the heartbeat's own response. Only there
    /// does v1.32.0 leave them out (`includeAlreadySent`, `recordworkflowtaskstarted/api.go:
    /// 452-457` @ v1.32.0). This comes when the task has started, before its updates are chosen.
    pub(crate) fn send_again(&self, run: RunKey) {
        for update in self.held().all_unanswered(run) {
            update.kept = false;
        }
    }

    /// The updates that the worker with workflow task `logical_seq` has and hasn't answered. If
    /// that task completes, the kernel takes them out of those that the run has admitted
    /// (`WorkflowTaskCompletedRequest::delivered_update_ids`).
    pub(crate) fn delivered_on(&self, run: RunKey, logical_seq: u64) -> Vec<String> {
        self.held()
            .all_unanswered(run)
            .filter(|update| update.sent_for(logical_seq))
            .map(|update| update.request.update_id.clone())
            .collect()
    }

    /// The worker has rejected an update. A rejection writes no event, so the completion that has
    /// it says so itself. That comes before [`Self::observe`], because a close in the same
    /// completion would abort those who wait.
    pub(crate) fn rejected(&self, run: RunKey, update_id: &str, failure: &Payload) {
        let rejected = UpdateOutcome::Rejected {
            accepted_event_id: 0,
            failure: failure.clone(),
        };
        self.end(
            run,
            |id, _| id == update_id,
            &UpdateResolution::Completed(rejected),
        );
    }

    /// The server has failed workflow task `logical_seq`. Whoever waits for an update that was
    /// sent on it is told, and the update is forgotten. v1.32.0 repeats the task and not the
    /// updates (`abort_reason.go:86-91`, `failWorkflowTask`,
    /// `respondworkflowtaskcompleted/api.go:1114-1127` @ v1.32.0).
    pub(crate) fn abort_sent(&self, run: RunKey, logical_seq: u64) {
        let resolution = UpdateResolution::AbortedByWorkflowTaskFailure;
        self.end(run, |_, entry| entry.sent_for(logical_seq), &resolution);
    }

    /// Reject the updates on workflow task `logical_seq` that the worker has ignored
    /// (`rejectUnprocessedUpdates`, `workflow_task_completed_handler.go:226-275` @ v1.32.0).
    pub(crate) fn reject_unprocessed(&self, run: RunKey, logical_seq: u64) {
        let resolution = UpdateResolution::Completed(UpdateOutcome::RejectedUnprocessed);
        self.end(run, |_, entry| entry.sent_for(logical_seq), &resolution);
    }

    /// Answer the callers of `update_ids`, which a completion has accepted or completed only after
    /// the command that closes the run ([`answered_after_close`]).
    ///
    /// The worker has seen such an update, so the next run doesn't get it. v1.32.0 aborts it for
    /// the closed run before it aborts the others for the next one (`update.go:527-534`,
    /// `abort_reason.go:52-61` @ v1.32.0). So this comes before [`Self::observe`], which empties
    /// the closed run. An update that was accepted earlier gets the same answer there.
    pub(crate) fn abort_answered_after_close(&self, run: RunKey, update_ids: &[String]) {
        self.end(
            run,
            |id, entry| entry.unanswered.is_some() && update_ids.contains(id),
            &UpdateResolution::AbortedByClosingWorkflow,
        );
    }

    /// Tell everybody who waits for one of the updates that `which` names, and forget those.
    fn end(
        &self,
        run: RunKey,
        which: impl Fn(&String, &Entry) -> bool,
        resolution: &UpdateResolution,
    ) {
        let mut told = Vec::new();
        self.held().retain(run, |id, entry| {
            let ends = which(id, entry);
            if ends {
                told.append(&mut entry.waiters);
            }
            !ends
        });
        for waiter in told {
            waiter.resolve(resolution.clone());
        }
    }

    /// Tell those who wait what `events` say, with which a durable change has brought a run into
    /// `state`. If it has closed, all its updates are over.
    ///
    /// Whoever waits only for the acceptance is told the outcome if the same change has that too
    /// (`WaitLifecycleStage`, `update.go:204-219` @ v1.32.0).
    pub(crate) fn observe(&self, state: &WorkflowState, events: &[HistoryEvent]) {
        let goes_on = events
            .iter()
            .any(|event| continues(&event.kind) == Some(true));
        let mut told = Vec::new();
        self.held().retain(state.run_key, |id, entry| {
            let resolution = match recorded_update(state, events, id) {
                Some(recorded) => match recorded.outcome {
                    Some(outcome) => UpdateResolution::Completed(outcome),
                    None => {
                        entry.unanswered = None;
                        let ready = entry
                            .waiters
                            .extract_if(.., |waiter| waiter.policy == UpdateWaitPolicy::Accepted);
                        told.extend(ready.map(|waiter| (waiter, UpdateResolution::Accepted)));
                        return !entry.waiters.is_empty();
                    }
                },
                None if state.is_open() => return true,
                None if entry.unanswered.is_none() => {
                    UpdateResolution::Completed(UpdateOutcome::AcceptedRunClosed)
                }
                None if goes_on => UpdateResolution::WorkflowContinuing,
                None => UpdateResolution::AbortedByClosingWorkflow,
            };
            let waiters = mem::take(&mut entry.waiters);
            told.extend(
                waiters
                    .into_iter()
                    .map(|waiter| (waiter, resolution.clone())),
            );
            false
        });
        for (waiter, resolution) in told {
            waiter.resolve(resolution);
        }
    }
}

/// The updates that a completion with `commands` accepts or completes after the command that
/// closes the run.
pub(crate) fn answered_after_close(commands: &[WorkflowCommand]) -> Vec<String> {
    commands
        .iter()
        .map(WorkflowCommand::semantic_command)
        .skip_while(|command| !closes_run(command))
        .filter_map(answered_update)
        .map(str::to_owned)
        .collect()
}

fn closes_run(command: &WorkflowCommand) -> bool {
    matches!(
        command,
        WorkflowCommand::CompleteWorkflow { .. }
            | WorkflowCommand::FailWorkflow { .. }
            | WorkflowCommand::CancelWorkflow { .. }
            | WorkflowCommand::ContinueAsNew { .. }
    )
}

/// The update that a worker's message accepts or completes.
fn answered_update(command: &WorkflowCommand) -> Option<&str> {
    match command {
        WorkflowCommand::ProtocolMessage {
            body:
                UpdateProtocolBody::Accepted { update_id, .. }
                | UpdateProtocolBody::AcceptedWithoutMessageId { update_id, .. }
                | UpdateProtocolBody::Completed { update_id, .. }
                | UpdateProtocolBody::CompletedWithEmptyOutcome { update_id, .. }
                | UpdateProtocolBody::ResponseWithoutOutcome { update_id, .. }
                | UpdateProtocolBody::Unsupported { update_id, .. },
            ..
        } => Some(update_id),
        _ => None,
    }
}
