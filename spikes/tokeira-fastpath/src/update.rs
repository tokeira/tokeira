//! The fast path's update registry: the requests of a run's updates and the
//! callers waiting on them.
//!
//! The kernel keeps only an update's id (`WorkflowState::admitted_updates`,
//! then `pending_updates`); its name, input and caller identity live here until
//! a worker accepts it, as in v1.31.0's in-memory registry
//! (`service/history/workflow/update/registry.go` @ v1.31.0). This is the
//! existing runtime's registry (`tokeira-runtime`, `update.rs`) cut down to what
//! the fast path needs; most of that one is crate-private, so it is reproduced
//! here rather than shared.
//!
//! **Memory only, never authority.** Losing the registry (a restart) loses the
//! requests of updates no worker has accepted yet, which is what v1.31.0 loses
//! on a reload. The kernel forgets such an id with the next command
//! ([`tokeira_kernel::forget_lost_updates`], called by the backend), and a
//! client's retry is admitted as a new update. Accepted and completed updates
//! are answered from history.
//!
//! **Sent is per workflow task.** An entry records the workflow task it was last
//! sent on, not a flag. A task that fails or times out is followed by a task with
//! another sequence, on which the entry counts as unsent again, so nothing has to
//! clear a flag when a task ends (the existing runtime clears its flags from the
//! lane's post-commit hook, which pure CHASM tasks such as a workflow-task
//! timeout do not pass through here). Every such follow-up is a retried attempt,
//! which v1.31.0 sends its updates again on anyway (`includeAlreadySent`).
//!
//! **A heartbeat keeps an update sent.** A heartbeat completion leaves the
//! updates the worker neither accepted nor rejected with that worker, and in
//! v1.31.0 a sent update never goes back to admitted, so the heartbeat's next
//! task does not carry it again (`update.go:411-430` @ v1.31.0); the worker
//! answers it on a later task. [`UpdateRegistry::keep_across_heartbeat`] marks
//! such an entry as sent on every task from its own on, until a retried attempt
//! sends it again.
//!
//! Per task, not one flag per run, because a completion settles its updates
//! after its commit, and by then the next task may already be started with new
//! updates on it: a run-wide flag would let one task's settlement take the
//! next task's updates with it.

use std::{
    collections::HashMap,
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

use tokeira_kernel::{
    HistoryEvent, HistoryEventKind, UpdateEventOutcome,
    limits::{
        MAX_IN_FLIGHT_UPDATE_PAYLOADS, MAX_IN_FLIGHT_UPDATES, MAX_TOTAL_UPDATES, UpdateLimits,
    },
};
use tokeira_runtime::{PendingUpdateTransport, UpdateWaitPolicy};
use tokeira_types::{Payload, Payloads, RunKey};
use tokio::sync::oneshot;

/// The limits each update command carries: v1.31.0's defaults, which the
/// existing runtime also uses unless a conformance override lowers them.
pub fn update_limits() -> UpdateLimits {
    UpdateLimits {
        in_flight: MAX_IN_FLIGHT_UPDATES,
        in_flight_payloads: MAX_IN_FLIGHT_UPDATE_PAYLOADS,
        total: MAX_TOTAL_UPDATES,
    }
}

/// How an update ended for its waiting callers. The variants are the existing
/// runtime's (`UpdateResolution`), which v1.31.0's abort reasons shape
/// (`service/history/workflow/update/abort_reason.go` @ v1.31.0).
#[derive(Debug, Clone)]
pub enum UpdateResolution {
    /// A worker accepted the update.
    Accepted {
        /// The acceptance event.
        accepted_event_id: i64,
    },
    /// The update completed with a result.
    Completed,
    /// The worker rejected the update, or completed it with a failure. A
    /// rejection writes no event, so this carries the outcome itself.
    Rejected {
        /// The worker's failure.
        failure: Payload,
    },
    /// The run closed with no successor before a worker accepted the update.
    AbortedByClosingWorkflow,
    /// The run continued as new before a worker accepted the update.
    WorkflowContinuing,
    /// The run closed after accepting the update but before completing it.
    AcceptedRunClosed,
    /// The worker completed a workflow task the update was sent on without
    /// accepting or rejecting it (`rejectUnprocessedUpdates`,
    /// `workflow_task_completed_handler.go` @ v1.31.0).
    RejectedUnprocessed,
    /// The server failed the workflow task the update was sent on, because the
    /// completion carried an invalid command or update message. v1.31.0 aborts
    /// such an update's callers with `workflowTaskFailErr`, a non-retryable
    /// `WorkflowNotReady` (`AbortReasonWorkflowTaskFailed`,
    /// `abort_reason.go:86-103`, `errors_failures.go:14` @ v1.31.0); the update
    /// stays admitted and goes out again on the next workflow task.
    AbortedByWorkflowTaskFailure,
}

#[derive(Debug)]
struct Waiter {
    policy: UpdateWaitPolicy,
    tx: oneshot::Sender<UpdateResolution>,
}

#[derive(Debug)]
struct Entry {
    name: String,
    input: Payloads,
    identity: String,
    request_bytes: u64,
    /// Admission order, which a workflow task's update messages follow
    /// (`registry.go:341-348` @ v1.31.0).
    admitted_seq: u64,
    /// The workflow task (its logical sequence) the request was last sent on.
    sent_on: Option<u64>,
    /// Whether a heartbeat left the request with the worker, so it counts as
    /// sent on every task from `sent_on` on (module documentation).
    kept: bool,
    accepted: bool,
    waiters: Vec<Waiter>,
}

impl Entry {
    /// Whether the worker holding workflow task `logical_seq` holds this
    /// request, unanswered.
    fn sent_for(&self, logical_seq: u64) -> bool {
        !self.accepted
            && self
                .sent_on
                .is_some_and(|sent| sent == logical_seq || (self.kept && sent < logical_seq))
    }
}

/// See the module documentation.
#[derive(Debug, Default)]
pub struct UpdateRegistry {
    entries: Mutex<HashMap<(RunKey, String), Entry>>,
    next_seq: AtomicU64,
}

impl UpdateRegistry {
    fn entries(&self) -> std::sync::MutexGuard<'_, HashMap<(RunKey, String), Entry>> {
        self.entries.lock().expect("update registry poisoned")
    }

    /// Hold `update_id`'s request with one waiter. `false` when the id is held
    /// already: the waiter joins that entry, and the caller that created it
    /// admits the update.
    #[allow(clippy::too_many_arguments)]
    pub fn register(
        &self,
        run_key: RunKey,
        update_id: &str,
        name: String,
        input: Payloads,
        identity: String,
        request_bytes: u64,
        policy: UpdateWaitPolicy,
        tx: oneshot::Sender<UpdateResolution>,
    ) -> bool {
        let mut entries = self.entries();
        if let Some(entry) = entries.get_mut(&(run_key, update_id.to_owned())) {
            entry.waiters.push(Waiter { policy, tx });
            return false;
        }
        entries.insert(
            (run_key, update_id.to_owned()),
            Entry {
                name,
                input,
                identity,
                request_bytes,
                admitted_seq: self.next_seq.fetch_add(1, Ordering::Relaxed),
                sent_on: None,
                kept: false,
                accepted: false,
                waiters: vec![Waiter { policy, tx }],
            },
        );
        true
    }

    /// Add a waiter to a held update; `false` when the id is not held.
    pub fn attach(
        &self,
        run_key: RunKey,
        update_id: &str,
        policy: UpdateWaitPolicy,
        tx: oneshot::Sender<UpdateResolution>,
    ) -> bool {
        match self.entries().get_mut(&(run_key, update_id.to_owned())) {
            Some(entry) => {
                entry.waiters.push(Waiter { policy, tx });
                true
            }
            None => false,
        }
    }

    /// Drop waiters whose caller has gone. The request stays: a timed-out
    /// caller does not withdraw an admitted update.
    pub fn clear_closed_waiters(&self, run_key: RunKey, update_id: &str) {
        if let Some(entry) = self.entries().get_mut(&(run_key, update_id.to_owned())) {
            entry.waiters.retain(|waiter| !waiter.tx.is_closed());
        }
    }

    /// Forget `update_id` without telling its waiters (its admission failed;
    /// the caller reports the failure itself).
    pub fn remove(&self, run_key: RunKey, update_id: &str) {
        self.entries().remove(&(run_key, update_id.to_owned()));
    }

    /// Whether `update_id`'s request is held.
    pub fn holds(&self, run_key: RunKey, update_id: &str) -> bool {
        self.entries()
            .contains_key(&(run_key, update_id.to_owned()))
    }

    /// The name and input of a held update.
    pub fn info(&self, run_key: RunKey, update_id: &str) -> Option<(String, Payloads)> {
        self.entries()
            .get(&(run_key, update_id.to_owned()))
            .map(|entry| (entry.name.clone(), entry.input.clone()))
    }

    /// The summed request sizes of the held updates among `ids`, except
    /// `except`: the in-flight payload the kernel's limit checks.
    pub fn held_request_bytes<'a>(
        &self,
        run_key: RunKey,
        ids: impl Iterator<Item = &'a String>,
        except: &str,
    ) -> u64 {
        let entries = self.entries();
        ids.filter(|id| id.as_str() != except)
            .filter_map(|id| entries.get(&(run_key, id.clone())))
            .fold(0, |bytes, entry| bytes.saturating_add(entry.request_bytes))
    }

    /// The requests to send on workflow task `logical_seq`, in admission order,
    /// marked as sent on it: those not accepted and not yet sent for this task
    /// (on it, or kept across a heartbeat before it), or with `include_sent`
    /// those too (a retried attempt resends, `update.go:404-540` @ v1.31.0).
    pub fn take_to_send(
        &self,
        run_key: RunKey,
        logical_seq: u64,
        include_sent: bool,
    ) -> Vec<PendingUpdateTransport> {
        let mut entries = self.entries();
        let mut chosen: Vec<_> = entries
            .iter_mut()
            .filter(|((run, _), entry)| {
                *run == run_key && !entry.accepted && (include_sent || !entry.sent_for(logical_seq))
            })
            .map(|((_, id), entry)| {
                entry.sent_on = Some(logical_seq);
                entry.kept = false;
                (
                    entry.admitted_seq,
                    PendingUpdateTransport {
                        update_id: id.clone(),
                        update_name: entry.name.clone(),
                        input: entry.input.clone(),
                        identity: entry.identity.clone(),
                    },
                )
            })
            .collect();
        chosen.sort_by_key(|(seq, _)| *seq);
        chosen.into_iter().map(|(_, transport)| transport).collect()
    }

    /// Keep the updates sent on workflow task `logical_seq` and not answered
    /// with the worker across that task's heartbeat completion, so the tasks
    /// that follow count them as sent (module documentation).
    ///
    /// Called before the heartbeat commits: once it commits, its next task can
    /// be polled and decorated at once, and a mark made after that would come
    /// too late. Marking early is safe either way. If the server fails the
    /// completion, [`Self::abort_sent`] clears the mark with the rest; if the
    /// completion is refused for a task that ended, the task that replaces it
    /// is a retried attempt, which sends everything again.
    pub fn keep_across_heartbeat(&self, run_key: RunKey, logical_seq: u64) {
        for ((run, _), entry) in self.entries().iter_mut() {
            if *run == run_key && entry.sent_for(logical_seq) {
                entry.kept = true;
            }
        }
    }

    /// The updates sent on workflow task `logical_seq` and not accepted: what a
    /// completion of that task delivered, which the kernel prunes from the run's
    /// admitted set (`WorkflowTaskCompletedRequest::delivered_update_ids`).
    pub fn delivered_on(&self, run_key: RunKey, logical_seq: u64) -> Vec<String> {
        self.entries()
            .iter()
            .filter(|((run, _), entry)| *run == run_key && entry.sent_for(logical_seq))
            .map(|((_, id), _)| id.clone())
            .collect()
    }

    /// Take the waiters of `update_id` and keep its request. Used for a
    /// rejection: its waiters are claimed before the completion commits, so that
    /// a close in the same completion cannot abort them first. The request stays
    /// until the completion commits, because a completion the server fails
    /// leaves the update admitted.
    pub fn claim_waiters(&self, run_key: RunKey, update_id: &str) -> Vec<WaiterHandle> {
        self.entries()
            .get_mut(&(run_key, update_id.to_owned()))
            .map(|entry| entry.waiters.drain(..).map(WaiterHandle).collect())
            .unwrap_or_default()
    }

    /// Take the waiters of `update_id`, forgetting it: a committed rejection
    /// removed it from the run.
    pub fn take_waiters(&self, run_key: RunKey, update_id: &str) -> Vec<WaiterHandle> {
        self.entries()
            .remove(&(run_key, update_id.to_owned()))
            .map(|entry| entry.waiters.into_iter().map(WaiterHandle).collect())
            .unwrap_or_default()
    }

    /// Abort the callers of every update sent on workflow task `logical_seq` and
    /// not accepted, because the server failed that task, and mark the updates
    /// unsent so the next task carries them again (the existing runtime's
    /// `abort_sent_for_wft_failure`).
    pub fn abort_sent(&self, run_key: RunKey, logical_seq: u64) {
        let aborted: Vec<Waiter> = {
            let mut entries = self.entries();
            entries
                .iter_mut()
                .filter(|((run, _), entry)| *run == run_key && entry.sent_for(logical_seq))
                .flat_map(|(_, entry)| {
                    entry.sent_on = None;
                    entry.kept = false;
                    entry.waiters.drain(..)
                })
                .collect()
        };
        resolve(aborted, &UpdateResolution::AbortedByWorkflowTaskFailure);
    }

    /// Resolve the updates the worker ignored on workflow task `logical_seq`
    /// as unprocessed, and forget them.
    pub fn reject_unprocessed(&self, run_key: RunKey, logical_seq: u64) {
        let ignored: Vec<Entry> = {
            let mut entries = self.entries();
            let ids: Vec<_> = entries
                .iter()
                .filter(|((run, _), entry)| *run == run_key && entry.sent_for(logical_seq))
                .map(|(key, _)| key.clone())
                .collect();
            ids.into_iter()
                .filter_map(|key| entries.remove(&key))
                .collect()
        };
        for entry in ignored {
            resolve(entry.waiters, &UpdateResolution::RejectedUnprocessed);
        }
    }

    /// Resolve waiters from a committed transition's events, then, if the run
    /// closed, every update it still holds (the existing runtime's lane does
    /// this after each commit).
    pub fn observe(&self, run_key: RunKey, events: &[HistoryEvent], closed: bool) {
        for event in events {
            match &event.kind {
                HistoryEventKind::WorkflowExecutionUpdateAccepted { update_id, .. } => {
                    self.accepted(run_key, update_id, event.event_id);
                }
                HistoryEventKind::WorkflowExecutionUpdateCompleted { update_id, .. }
                | HistoryEventKind::WorkflowExecutionUpdateCompletedV2 {
                    update_id,
                    outcome: UpdateEventOutcome::Success(_),
                    ..
                } => self.finish(run_key, update_id, &UpdateResolution::Completed),
                HistoryEventKind::WorkflowExecutionUpdateCompletedV2 {
                    update_id,
                    outcome: UpdateEventOutcome::Failure(failure),
                    ..
                }
                | HistoryEventKind::WorkflowExecutionUpdateRejected {
                    update_id, failure, ..
                } => self.finish(
                    run_key,
                    update_id,
                    &UpdateResolution::Rejected {
                        failure: failure.clone(),
                    },
                ),
                _ => {}
            }
        }
        if closed {
            self.drain(run_key, continues_into_successor(events));
        }
    }

    /// Accepted-stage waiters resolve; completed-stage waiters keep waiting. The
    /// entry stays, accepted, so a repeated request attaches to it and a close
    /// can still tell its waiters.
    fn accepted(&self, run_key: RunKey, update_id: &str, accepted_event_id: i64) {
        let ready = {
            let mut entries = self.entries();
            let Some(entry) = entries.get_mut(&(run_key, update_id.to_owned())) else {
                return;
            };
            entry.accepted = true;
            let (ready, kept): (Vec<_>, Vec<_>) = entry
                .waiters
                .drain(..)
                .partition(|waiter| waiter.policy == UpdateWaitPolicy::Accepted);
            entry.waiters = kept;
            ready
        };
        resolve(ready, &UpdateResolution::Accepted { accepted_event_id });
    }

    fn finish(&self, run_key: RunKey, update_id: &str, resolution: &UpdateResolution) {
        let entry = self.entries().remove(&(run_key, update_id.to_owned()));
        if let Some(entry) = entry {
            resolve(entry.waiters, resolution);
        }
    }

    fn drain(&self, run_key: RunKey, continuing: bool) {
        let drained: Vec<Entry> = {
            let mut entries = self.entries();
            let keys: Vec<_> = entries
                .keys()
                .filter(|(run, _)| *run == run_key)
                .cloned()
                .collect();
            keys.into_iter()
                .filter_map(|key| entries.remove(&key))
                .collect()
        };
        for entry in drained {
            let resolution = if entry.accepted {
                UpdateResolution::AcceptedRunClosed
            } else if continuing {
                UpdateResolution::WorkflowContinuing
            } else {
                UpdateResolution::AbortedByClosingWorkflow
            };
            resolve(entry.waiters, &resolution);
        }
    }
}

/// A claimed waiter, resolved once its outcome is durable.
#[derive(Debug)]
pub struct WaiterHandle(Waiter);

impl WaiterHandle {
    /// Tell the waiting caller.
    pub fn resolve(self, resolution: UpdateResolution) {
        let _ = self.0.tx.send(resolution);
    }
}

fn resolve(waiters: Vec<Waiter>, resolution: &UpdateResolution) {
    for waiter in waiters {
        let _ = waiter.tx.send(resolution.clone());
    }
}

/// Whether a close continues into a successor run: continue-as-new, or a retry
/// or cron run's close that names the next run (the existing runtime's
/// `close_continues_into_successor`, `lane.rs`).
fn continues_into_successor(events: &[HistoryEvent]) -> bool {
    events.iter().any(|event| match &event.kind {
        HistoryEventKind::WorkflowExecutionContinuedAsNew { .. } => true,
        HistoryEventKind::WorkflowExecutionCompleted {
            new_execution_run_id,
            ..
        }
        | HistoryEventKind::WorkflowExecutionFailed {
            new_execution_run_id,
            ..
        }
        | HistoryEventKind::WorkflowExecutionTimedOut {
            new_execution_run_id,
            ..
        } => new_execution_run_id.is_some(),
        _ => false,
    })
}

#[cfg(test)]
mod tests {
    use tokeira_types::{NamespaceId, RunId, Uuid, WorkflowId};

    use super::*;

    fn run() -> RunKey {
        RunKey::derive(
            NamespaceId(Uuid::from_u128(1)),
            &WorkflowId("w".into()),
            RunId(Uuid::from_u128(2)),
        )
    }

    fn registry_with_one_update() -> UpdateRegistry {
        let registry = UpdateRegistry::default();
        let (tx, _rx) = oneshot::channel();
        registry.register(
            run(),
            "u1",
            "set".into(),
            Payloads::default(),
            "client".into(),
            0,
            UpdateWaitPolicy::Completed,
            tx,
        );
        registry
    }

    fn ids(sent: Vec<PendingUpdateTransport>) -> Vec<String> {
        sent.into_iter().map(|update| update.update_id).collect()
    }

    // An update a heartbeat left with the worker is sent on none of the tasks
    // that follow, yet counts as delivered on them, until a retried attempt
    // sends it again (`update.go:411-430` @ v1.31.0).
    #[test]
    fn a_heartbeat_keeps_an_update_sent_until_a_retry() {
        let registry = registry_with_one_update();
        assert_eq!(ids(registry.take_to_send(run(), 1, false)), ["u1"]);
        registry.keep_across_heartbeat(run(), 1);
        assert!(registry.take_to_send(run(), 2, false).is_empty());
        assert_eq!(registry.delivered_on(run(), 2), ["u1"]);
        assert!(registry.take_to_send(run(), 3, false).is_empty());
        assert_eq!(ids(registry.take_to_send(run(), 3, true)), ["u1"]);
        assert_eq!(registry.delivered_on(run(), 3), ["u1"]);
        assert!(registry.delivered_on(run(), 4).is_empty());
    }

    // Without a heartbeat an update counts on the task it was sent on only.
    #[test]
    fn without_a_heartbeat_an_update_counts_on_its_own_task_only() {
        let registry = registry_with_one_update();
        assert_eq!(ids(registry.take_to_send(run(), 1, false)), ["u1"]);
        assert!(registry.delivered_on(run(), 2).is_empty());
        assert_eq!(ids(registry.take_to_send(run(), 2, false)), ["u1"]);
    }
}
