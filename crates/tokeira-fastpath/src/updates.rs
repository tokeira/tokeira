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
//! **Sent is per workflow task.** An entry has the workflow task on which it was last sent, and
//! not a mark. A task that fails or times out is followed by one with another sequence. On that
//! the entry counts as unsent, so nobody has to take a mark away when a task ends. Each such
//! task is a repeated attempt, and v1.32.0 sends its updates again on one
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
    sync::{Mutex, MutexGuard},
};

use tokeira_kernel::{
    AdmittedUpdateRequest, HistoryEvent, HistoryEventKind, UpdateEventOutcome, UpdateProtocolBody,
    WorkflowCommand,
};
use tokeira_runtime::UpdateWaitPolicy;
use tokeira_types::{Payload, RunKey};
use tokio::sync::oneshot;

use crate::successor::continues;

#[cfg(test)]
mod tests;

/// How an update ended for those who wait. The kinds are the normal engine's, and those follow
/// v1.32.0's reasons for an abort (`service/history/workflow/update/abort_reason.go` @
/// v1.32.0).
#[derive(Debug, Clone)]
pub(crate) enum UpdateResolution {
    /// A worker accepted it.
    Accepted {
        /// The event that says so.
        accepted_event_id: i64,
    },
    /// It completed with a result, or with an outcome that has neither a result nor a failure.
    /// The caller reads which one from history.
    Completed,
    /// The worker rejected it, or completed it with a failure. A rejection writes no event, so
    /// this has the outcome itself.
    Rejected {
        /// The worker's failure.
        failure: Payload,
    },
    /// The run closed with no next run before a worker accepted it, or a worker answered it only
    /// after the command that closed the run.
    AbortedByClosingWorkflow,
    /// The run went on in a new one before a worker accepted it.
    WorkflowContinuing,
    /// The run closed after it was accepted and before it was completed.
    AcceptedRunClosed,
    /// The worker completed a workflow task that carried it, and neither accepted nor rejected
    /// it (`rejectUnprocessedUpdates`, `workflow_task_completed_handler.go:226-275` @ v1.32.0).
    RejectedUnprocessed,
    /// The server failed the workflow task that carried it, because the completion had an
    /// invalid command or message. v1.32.0 answers `workflowTaskFailErr`, which isn't repeated
    /// (`AbortReasonWorkflowTaskFailed`, `abort_reason.go:86-103`, `errors_failures.go:14` @
    /// v1.32.0). The update stays admitted, and the next workflow task carries it again.
    AbortedByWorkflowTaskFailure,
}

/// A caller who waits for an update.
#[derive(Debug)]
pub(crate) struct Waiter {
    policy: UpdateWaitPolicy,
    tx: oneshot::Sender<UpdateResolution>,
}

impl Waiter {
    /// Tell the caller, who may be gone.
    pub(crate) fn resolve(self, resolution: UpdateResolution) {
        let _ = self.tx.send(resolution);
    }
}

#[derive(Debug)]
struct Entry {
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
    accepted: bool,
    waiters: Vec<Waiter>,
}

impl Entry {
    /// Whether the worker that has workflow task `logical_seq` has this request and hasn't
    /// answered it.
    fn sent_for(&self, logical_seq: u64) -> bool {
        !self.accepted
            && self
                .sent_on
                .is_some_and(|sent| sent == logical_seq || (self.kept && sent < logical_seq))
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
    fn entry(&mut self, run: RunKey, update_id: &str) -> Option<&mut Entry> {
        self.runs.get_mut(&run)?.get_mut(update_id)
    }

    fn entries(&mut self, run: RunKey) -> impl Iterator<Item = (&String, &mut Entry)> {
        self.runs.get_mut(&run).into_iter().flatten()
    }

    /// Take out those entries of `run` that `which` names.
    fn take(&mut self, run: RunKey, which: impl Fn(&str, &Entry) -> bool) -> Vec<Entry> {
        let Some(entries) = self.runs.get_mut(&run) else {
            return Vec::new();
        };
        let taken = entries
            .extract_if(|id, entry| which(id, entry))
            .map(|(_, entry)| entry)
            .collect();
        if entries.is_empty() {
            self.runs.remove(&run);
        }
        taken
    }
}

impl UpdateRegistry {
    fn held(&self) -> MutexGuard<'_, Held> {
        self.held.lock().expect("no use of the registry panics")
    }

    /// Hold `request` with one waiter. `false` if the update's ID is held already. The waiter
    /// joins that entry then, and whoever made it admits the update.
    pub(crate) fn register(
        &self,
        run: RunKey,
        request: AdmittedUpdateRequest,
        request_bytes: u64,
        policy: UpdateWaitPolicy,
        tx: oneshot::Sender<UpdateResolution>,
    ) -> bool {
        let mut held = self.held();
        let waiter = Waiter { policy, tx };
        if let Some(entry) = held.entry(run, &request.update_id) {
            entry.waiters.push(waiter);
            return false;
        }
        held.admitted += 1;
        let entry = Entry {
            admitted: held.admitted,
            request_bytes,
            sent_on: None,
            kept: false,
            accepted: false,
            waiters: vec![waiter],
            request,
        };
        held.runs
            .entry(run)
            .or_default()
            .insert(entry.request.update_id.clone(), entry);
        true
    }

    /// Add a waiter to an update that is held. `false` if it isn't.
    pub(crate) fn attach(
        &self,
        run: RunKey,
        update_id: &str,
        policy: UpdateWaitPolicy,
        tx: oneshot::Sender<UpdateResolution>,
    ) -> bool {
        let mut held = self.held();
        let Some(entry) = held.entry(run, update_id) else {
            return false;
        };
        entry.waiters.push(Waiter { policy, tx });
        true
    }

    /// Drop the waiters whose caller is gone. The request stays: a caller that has given up
    /// doesn't take back an update that was admitted.
    pub(crate) fn clear_closed_waiters(&self, run: RunKey, update_id: &str) {
        if let Some(entry) = self.held().entry(run, update_id) {
            entry.waiters.retain(|waiter| !waiter.tx.is_closed());
        }
    }

    /// Forget an update and tell its waiters nothing. It wasn't admitted, and the caller that
    /// wanted that says so itself.
    pub(crate) fn remove(&self, run: RunKey, update_id: &str) {
        self.held().take(run, |id, _| id == update_id);
    }

    /// Whether the request of `update_id` is held.
    pub(crate) fn holds(&self, run: RunKey, update_id: &str) -> bool {
        self.held().entry(run, update_id).is_some()
    }

    /// The request of an update that is held.
    pub(crate) fn info(&self, run: RunKey, update_id: &str) -> Option<AdmittedUpdateRequest> {
        self.held()
            .entry(run, update_id)
            .map(|entry| entry.request.clone())
    }

    /// Whether the worker that has workflow task `logical_seq` has this update and hasn't
    /// answered it. Callbacks that a repeated request brings wait for its acceptance then
    /// (`Command::AttachUpdateCallbacks`).
    pub(crate) fn is_sent(&self, run: RunKey, update_id: &str, logical_seq: u64) -> bool {
        self.held()
            .entry(run, update_id)
            .is_some_and(|entry| entry.sent_for(logical_seq))
    }

    /// How many bytes the requests of `ids` have that are held, without that of `except`. The
    /// kernel's limit is about them.
    pub(crate) fn held_request_bytes<'a>(
        &self,
        run: RunKey,
        ids: impl Iterator<Item = &'a String>,
        except: &str,
    ) -> u64 {
        let mut held = self.held();
        ids.filter(|id| id.as_str() != except)
            .filter_map(|id| held.entry(run, id).map(|entry| entry.request_bytes))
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
            .entries(run)
            .filter(|(_, entry)| !entry.accepted && (include_sent || !entry.sent_for(logical_seq)))
            .map(|(_, entry)| {
                entry.sent_on = Some(logical_seq);
                entry.kept = false;
                (entry.admitted, entry.request.clone())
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
        for (_, entry) in self.held().entries(run) {
            entry.kept |= entry.sent_for(logical_seq);
        }
    }

    /// Count what a heartbeat left with the worker as unsent again, because a worker has polled
    /// the run's next workflow task and didn't get it in the heartbeat's own response. Only there
    /// does v1.32.0 leave them out (`includeAlreadySent`, `recordworkflowtaskstarted/api.go:
    /// 452-457` @ v1.32.0). This comes when the task has started, before its updates are chosen.
    pub(crate) fn send_again(&self, run: RunKey) {
        for (_, entry) in self.held().entries(run) {
            entry.kept = false;
        }
    }

    /// The updates that were sent on workflow task `logical_seq` and not accepted. If that task
    /// completes, the kernel takes them out of those that the run has admitted
    /// (`WorkflowTaskCompletedRequest::delivered_update_ids`).
    pub(crate) fn delivered_on(&self, run: RunKey, logical_seq: u64) -> Vec<String> {
        let mut held = self.held();
        held.entries(run)
            .filter(|(_, entry)| entry.sent_for(logical_seq))
            .map(|(id, _)| id.clone())
            .collect()
    }

    /// Answer the callers of an update that the worker has rejected, and forget the update. A
    /// rejection writes no event, so the completion that has it says so itself. That comes before
    /// [`Self::observe`], because a close in the same completion would abort them.
    pub(crate) fn rejected(&self, run: RunKey, update_id: &str, failure: &Payload) {
        let failure = failure.clone();
        resolve(
            self.take_waiters(run, update_id),
            &UpdateResolution::Rejected { failure },
        );
    }

    /// Take the waiters of an update that is over, and forget it.
    fn take_waiters(&self, run: RunKey, update_id: &str) -> Vec<Waiter> {
        let rejected = self.held().take(run, |id, _| id == update_id);
        rejected
            .into_iter()
            .flat_map(|entry| entry.waiters)
            .collect()
    }

    /// The server failed workflow task `logical_seq`. Abort the callers of every update that was
    /// sent on it and not accepted, and let the next task carry the updates again.
    pub(crate) fn abort_sent(&self, run: RunKey, logical_seq: u64) {
        let mut aborted = Vec::new();
        for (_, entry) in self.held().entries(run) {
            if entry.sent_for(logical_seq) {
                entry.sent_on = None;
                entry.kept = false;
                aborted.append(&mut entry.waiters);
            }
        }
        resolve(aborted, &UpdateResolution::AbortedByWorkflowTaskFailure);
    }

    /// Answer the updates on workflow task `logical_seq` that the worker has ignored, and forget
    /// them.
    pub(crate) fn reject_unprocessed(&self, run: RunKey, logical_seq: u64) {
        let ignored = self
            .held()
            .take(run, |_, entry| entry.sent_for(logical_seq));
        for entry in ignored {
            resolve(entry.waiters, &UpdateResolution::RejectedUnprocessed);
        }
    }

    /// Answer the callers of `update_ids`, which a completion has accepted or completed only after
    /// the command that closes the run ([`answered_after_close`]).
    ///
    /// The worker has seen such an update, so the next run doesn't get it. v1.32.0 aborts it for
    /// the closed run before it aborts the others for the next one (`update.go:527-534`,
    /// `abort_reason.go:52-61` @ v1.32.0). So this comes before [`Self::observe`], which empties
    /// the closed run. An update that was accepted earlier gets the same answer there.
    pub(crate) fn abort_answered_after_close(&self, run: RunKey, update_ids: &[String]) {
        let answered = self.held().take(run, |id, entry| {
            !entry.accepted && update_ids.iter().any(|it| it == id)
        });
        for entry in answered {
            resolve(entry.waiters, &UpdateResolution::AbortedByClosingWorkflow);
        }
    }

    /// Tell the waiters what the events of a durable change say, and then, if the run has closed,
    /// those of every update that it still has.
    pub(crate) fn observe(&self, run: RunKey, events: &[HistoryEvent], closed: bool) {
        for event in events {
            match &event.kind {
                HistoryEventKind::WorkflowExecutionUpdateAccepted { update_id, .. }
                | HistoryEventKind::WorkflowExecutionUpdateAcceptedV2 { update_id, .. } => {
                    self.accepted(run, update_id, event.event_id);
                }
                HistoryEventKind::WorkflowExecutionUpdateCompleted { update_id, .. }
                | HistoryEventKind::WorkflowExecutionUpdateCompletedV2 {
                    update_id,
                    outcome: UpdateEventOutcome::Success(_) | UpdateEventOutcome::Empty,
                    ..
                }
                | HistoryEventKind::WorkflowExecutionUpdateCompletedV3 {
                    update_id,
                    outcome: UpdateEventOutcome::Success(_) | UpdateEventOutcome::Empty,
                    ..
                } => resolve(
                    self.take_waiters(run, update_id),
                    &UpdateResolution::Completed,
                ),
                HistoryEventKind::WorkflowExecutionUpdateCompletedV2 {
                    update_id,
                    outcome: UpdateEventOutcome::Failure(failure),
                    ..
                }
                | HistoryEventKind::WorkflowExecutionUpdateCompletedV3 {
                    update_id,
                    outcome: UpdateEventOutcome::Failure(failure),
                    ..
                }
                | HistoryEventKind::WorkflowExecutionUpdateRejected {
                    update_id, failure, ..
                } => resolve(
                    self.take_waiters(run, update_id),
                    &UpdateResolution::Rejected {
                        failure: failure.clone(),
                    },
                ),
                _ => {}
            }
        }
        if closed {
            let goes_on = events
                .iter()
                .any(|event| continues(&event.kind) == Some(true));
            self.empty(run, goes_on);
        }
    }

    /// Those who wait for the acceptance are told, and the others go on waiting. The entry
    /// stays: a repeated request joins it, and a close can still tell those who wait.
    fn accepted(&self, run: RunKey, update_id: &str, accepted_event_id: i64) {
        let ready = {
            let mut held = self.held();
            let Some(entry) = held.entry(run, update_id) else {
                return;
            };
            entry.accepted = true;
            entry
                .waiters
                .extract_if(.., |waiter| waiter.policy == UpdateWaitPolicy::Accepted)
                .collect()
        };
        resolve(ready, &UpdateResolution::Accepted { accepted_event_id });
    }

    fn empty(&self, run: RunKey, goes_on: bool) {
        let left = self.held().take(run, |_, _| true);
        for entry in left {
            let resolution = if entry.accepted {
                UpdateResolution::AcceptedRunClosed
            } else if goes_on {
                UpdateResolution::WorkflowContinuing
            } else {
                UpdateResolution::AbortedByClosingWorkflow
            };
            resolve(entry.waiters, &resolution);
        }
    }
}

fn resolve(waiters: Vec<Waiter>, resolution: &UpdateResolution) {
    for waiter in waiters {
        waiter.resolve(resolution.clone());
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
