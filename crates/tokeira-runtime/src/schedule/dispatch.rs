//! A schedule's turn orders admissions. Its executor owns the queue until
//! empty so a slow start cannot delay the next turn or race the next start.

use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};

use time::OffsetDateTime;
use tokeira_storage::RunRepository;
use tokeira_types::NamespaceId;
use tokio::{
    sync::{OwnedMutexGuard, oneshot, watch},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;

use super::{
    ActionOrigin, BufferedAction, OverlapPolicy, ScheduleEntry, ScheduleError, ScheduleId,
    ScheduleStore, Wake, encode_token, refresh_schedule, token_number,
};
use crate::TokeiraRuntime;

/// Keep the turn until the change or conflict is visible. Dropping the
/// handle also releases its batch on cancellation. Test doubles without
/// a schedule can return the empty default.
#[derive(Debug, Default)]
#[must_use = "keep the turn until the schedule change is applied"]
pub struct ScheduleDispatch {
    turn: Option<OwnedMutexGuard<()>>,
    release: Option<oneshot::Sender<()>>,
    pending: Option<(watch::Receiver<()>, CancellationToken)>,
    task: Option<JoinHandle<()>>,
}

impl ScheduleDispatch {
    /// A subsequent manual action needs the outcomes through this turn,
    /// including any earlier batch still running.
    pub fn has_pending(&self) -> bool {
        self.pending.is_some()
    }

    /// Release the turn before waiting for its last entry. Dropping the
    /// wait leaves the queue with the executor.
    pub async fn finish(self) {
        drop(self.turn);
        drop(self.release);
        if let Some((mut pending, stop)) = self.pending
            && pending.changed().await.is_err()
        {
            if let Some(task) = self.task
                && let Err(err) = task.await
            {
                if err.is_panic() {
                    std::panic::resume_unwind(err.into_panic());
                }
                if stop.is_cancelled() {
                    tracing::debug!(%err, "schedule executor was cancelled");
                } else {
                    tracing::error!(%err, "schedule executor was cancelled");
                }
                return;
            }
            // Shutdown drops the sender even for callers that joined
            // an existing batch and have no task handle of their own.
            if stop.is_cancelled() {
                tracing::debug!("schedule executor stopped before completing the batch");
            } else {
                tracing::error!("schedule executor stopped before completing the batch");
            }
        }
    }
}

// The queue is transient, like the schedule store. Only the owner removes
// batches. A nonempty tail also covers the batch the owner has taken out
// of the queue but has yet to finish.
#[derive(Debug, Default)]
pub(super) struct Executor(Mutex<Queue>);

#[derive(Debug, Default)]
struct Queue {
    batches: VecDeque<Batch>,
    tail: Option<watch::Receiver<()>>,
}

#[derive(Debug)]
struct Batch {
    definition: ScheduleEntry,
    buffered: Option<BufferedAction>,
    due: Vec<OffsetDateTime>,
    now: OffsetDateTime,
    charged: usize,
    applied: oneshot::Receiver<()>,
    done: watch::Sender<()>,
}

impl Executor {
    fn tail(&self) -> Option<watch::Receiver<()>> {
        self.0.lock().expect("schedule queue").tail.clone()
    }

    pub(super) fn busy(&self) -> bool {
        self.tail().is_some()
    }

    #[cfg(test)]
    pub(super) fn waiting_batches(&self) -> usize {
        self.0.lock().expect("schedule queue").batches.len()
    }

    #[cfg(test)]
    pub(super) async fn settle(&self) {
        if let Some(mut tail) = self.tail() {
            let _ = tail.changed().await;
        }
    }

    async fn drain<R: RunRepository + 'static>(
        &self,
        store: &ScheduleStore,
        runtime: &TokeiraRuntime<R>,
    ) {
        loop {
            let mut batch = {
                let mut queue = self.0.lock().expect("schedule queue");
                // Empty and idle must be published under the same lock as
                // admission. Otherwise an enqueue can miss its only owner.
                let Some(batch) = queue.batches.pop_front() else {
                    queue.tail = None;
                    return;
                };
                batch
            };
            let _ = batch.applied.await;
            let definition = &batch.definition;
            let released = batch.buffered.map(|action| {
                (
                    action.nominal_time,
                    action.overlap_policy_override,
                    action.origin(),
                )
            });
            let due = batch
                .due
                .into_iter()
                .map(|time| (time, None, ActionOrigin::Spec));
            for (time, policy, origin) in released.into_iter().chain(due) {
                // A long Skip backlog can finish entirely in memory.
                // Share the worker even when no start yields on I/O.
                tokio::task::consume_budget().await;
                let charged = origin != ActionOrigin::Manual && batch.charged > 0;
                if charged {
                    batch.charged -= 1;
                }
                let action = {
                    let key = (definition.namespace_id, definition.schedule_id.clone());
                    let Some(mut current) = store.schedules.get_mut(&key) else {
                        break;
                    };
                    if !current.same_schedule(definition) {
                        break;
                    }
                    current.claim_action(definition, time, policy, origin, batch.now, charged)
                };
                if let Some(action) = action {
                    action.execute(store, runtime, definition).await;
                }
            }
            let _ = batch.done.send(());
        }
    }
}

impl ScheduleEntry {
    // Moving the token by the whole debit is equivalent to advancing
    // it once per selected start. A large AllowAll window should not
    // allocate one token per second under the map lock.
    pub(super) fn charge_actions(&mut self, count: usize) {
        self.state.remaining_actions -= count as i64;
        self.conflict_token =
            encode_token(token_number(&self.conflict_token).saturating_add(count as u64));
    }

    // Called with the map entry and the turn. If a preceding outcome can
    // still cause Skip or buffering, leave the charge for the executor
    // (service/worker/scheduler/workflow.go:765-769,995-999,1396-1419 @ v1.32.0).
    pub(super) fn enqueue<R: RunRepository + 'static>(
        &mut self,
        store: &Arc<ScheduleStore>,
        runtime: &Arc<TokeiraRuntime<R>>,
        buffered: Option<BufferedAction>,
        mut due: Vec<OffsetDateTime>,
        now: OffsetDateTime,
    ) -> ScheduleDispatch {
        let executor = Arc::clone(&self.info.search.executor);
        // A signal may have admitted the first times under an earlier
        // cutoff. Trim that ordered prefix before assigning charges, even
        // if the last available action goes to the first surviving time.
        // Buffer releases already passed the cutoff. Only manual releases
        // bypass a pause or exhaustion (service/worker/scheduler/workflow.go:
        // 698-705,727-740,751-774,1413-1419 @ v1.32.0).
        let active = !self.skips_actions();
        let buffered = buffered.filter(|action| active || action.manual);
        if active {
            let missed = due.partition_point(|time| now - *time > self.policies.catchup_window);
            self.info.missed_catchup_window += missed as i64;
            due.drain(..missed);
        } else {
            due.clear();
        }
        if buffered.is_none() && due.is_empty() {
            return ScheduleDispatch {
                pending: executor
                    .tail()
                    .map(|done| (done, store.executor_stop.clone())),
                ..ScheduleDispatch::default()
            };
        }
        // Register before checking shutdown so the engine either joins
        // this owner or prevents its admission, even for a racing RPC.
        let registration = store.executor_tasks.token();
        if store.executor_stop.is_cancelled() {
            return ScheduleDispatch::default();
        }
        let mut charged = 0;
        if self.state.limited_actions && active {
            // TerminateOther always attempts a replacement. CancelOther
            // only does so if there was no running target.
            let selected = if matches!(
                self.policies.overlap_policy,
                OverlapPolicy::AllowAll | OverlapPolicy::TerminateOther
            ) {
                due.len() + usize::from(buffered.as_ref().is_some_and(|a| !a.manual))
            } else if !executor.busy() && self.info.running_workflows.is_empty() {
                usize::from(buffered.as_ref().is_none_or(|a| !a.manual))
            } else {
                0
            };
            charged = selected.min(self.state.remaining_actions as usize);
            if charged > 0 {
                self.charge_actions(charged);
            }
        }

        // Keep one definition for the whole elapsed window. Detach the
        // snapshot's queue to avoid a reference cycle. Running and buffered
        // workflows are read live when each entry reaches the front.
        let mut definition = self.clone();
        definition.info.search.executor = Arc::default();
        definition.info.running_workflows = Vec::new();
        definition.info.buffered_actions = VecDeque::new();
        let (release, applied) = oneshot::channel();
        let (done, pending) = watch::channel(());
        let start = {
            let mut queue = executor.0.lock().expect("schedule queue");
            queue.batches.push_back(Batch {
                definition,
                buffered,
                due,
                now,
                charged,
                applied,
                done,
            });
            queue.tail.replace(pending.clone()).is_none()
        };
        let task = start.then(|| {
            let store = Arc::clone(store);
            let runtime = Arc::clone(runtime);
            tokio::spawn(async move {
                let _registration = registration;
                tokio::select! {
                    biased;
                    () = store.executor_stop.cancelled() => {
                        // Drop senders outside the lock so every waiter,
                        // including one on a later batch, observes shutdown.
                        let abandoned = std::mem::take(&mut *executor.0.lock().expect("schedule queue"));
                        drop(abandoned);
                    }
                    () = executor.drain(&store, &runtime) => {}
                }
            })
        });
        ScheduleDispatch {
            turn: None,
            release: Some(release),
            pending: Some((pending, store.executor_stop.clone())),
            task,
        }
    }
}

impl ScheduleStore {
    /// Shutdown wakes patch waiters even when the executor abandoned the
    /// preceding start. Check before continuing with a manual action.
    pub fn is_stopped(&self) -> bool {
        self.executor_stop.is_cancelled()
    }

    /// A positive-jitter replacement may have to queue behind unrelated
    /// calendar searches. Release admission while waiting, then take a
    /// short turn for the in-memory replacement and its token check.
    /// The recorded starts belong to the executor even on cancellation.
    pub async fn replacement_permit(
        &self,
        dispatch: &mut ScheduleDispatch,
        namespace: NamespaceId,
        id: &ScheduleId,
    ) -> Result<tokio::sync::OwnedSemaphorePermit, ScheduleError> {
        if let Ok(permit) = Arc::clone(&self.search_permits).try_acquire_owned() {
            return Ok(permit);
        }
        let previous = dispatch
            .turn
            .take()
            .map(|guard| Arc::clone(OwnedMutexGuard::mutex(&guard)));
        drop(dispatch.release.take());
        let permit = self.search_permit().await;
        if let Some(previous) = previous {
            let turn = previous.lock_owned().await;
            if !self
                .schedules
                .get(&(namespace, id.clone()))
                .is_some_and(|current| {
                    Arc::ptr_eq(&current.info.search.dispatch, OwnedMutexGuard::mutex(&turn))
                })
            {
                return Err(ScheduleError::NotFound);
            }
            dispatch.turn = Some(turn);
        }
        Ok(permit)
    }

    /// Record automatic times through receipt before a patch or replacement.
    ///
    /// The caller waits only for its turn. Each turn does in-memory work
    /// plus one refresh per tracked chain (at most two loads and one lookup).
    /// It records at most one released action, queued times and one candidate
    /// per elapsed second plus a pending jittered time. The tick retries a
    /// busy turn or executor once at the original time, then leaves the
    /// window for the next pass. Including the executing batch, this bounds
    /// the queue to one tick batch plus one batch per change RPC with work
    /// in flight. A change still records at receipt, even if a start waits.
    ///
    /// Keep the handle through application. A jittered replacement uses
    /// [`Self::replacement_permit`] to yield the turn while queued for a
    /// search. Neither admission nor a later change waits for the
    /// executor's namespace permits, workflow writes or overlap requests
    /// (service/frontend/workflow_handler.go:4760-4775,4863-4878 @ v1.32.0).
    pub async fn dispatch_elapsed<R: RunRepository + 'static>(
        self: &Arc<Self>,
        runtime: &Arc<TokeiraRuntime<R>>,
        namespace_id: NamespaceId,
        schedule_id: &ScheduleId,
        now: OffsetDateTime,
    ) -> Result<ScheduleDispatch, ScheduleError> {
        let key = (namespace_id, schedule_id.clone());
        let (turn, snapshot) = self.lock_dispatch(&key).await?;
        // No await separates a buffered pop, draining the admitted times
        // and handing them to the owner. Cancellation drops the release
        // sender even if the change never gets to check its token.
        let buffered = refresh_schedule(self, runtime, &snapshot).await;
        let mut dispatch = self.apply_signal(key, &[], now, Wake::Receipt, |entry| {
            let through = &mut entry.info.search.last_tick;
            *through = Some(through.unwrap_or(now).max(now));
            let due = entry.info.take_due(now);
            entry.enqueue(self, runtime, buffered, due, now)
        })?;
        dispatch.turn = Some(turn);
        Ok(dispatch)
    }
}

#[cfg(test)]
mod tests {
    use tracing::{Level, instrument::WithSubscriber as _};
    use tracing_subscriber::layer::SubscriberExt as _;

    use super::*;

    struct LogLevels(std::sync::mpsc::Sender<Level>);

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for LogLevels {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _: tracing_subscriber::layer::Context<'_, S>,
        ) {
            self.0.send(*event.metadata().level()).unwrap();
        }
    }

    impl ScheduleDispatch {
        pub(in crate::schedule) async fn assert_finish_logs(self, level: Level) {
            let (tx, rx) = std::sync::mpsc::channel();
            let subscriber = tracing_subscriber::registry().with(LogLevels(tx));
            self.finish().with_subscriber(subscriber).await;
            assert_eq!(rx.try_iter().collect::<Vec<_>>(), [level]);
        }
    }

    #[tokio::test]
    async fn a_cancelled_schedule_executor_does_not_panic_in_finish() {
        for (stopping, level) in [(false, Level::ERROR), (true, Level::DEBUG)] {
            let stop = CancellationToken::new();
            if stopping {
                stop.cancel();
            }
            let (done, pending) = watch::channel(());
            let task = tokio::spawn(async move {
                let _done = done;
                std::future::pending::<()>().await;
            });
            task.abort();
            for task in [Some(task), None] {
                ScheduleDispatch {
                    pending: Some((pending.clone(), stop.clone())),
                    task,
                    ..ScheduleDispatch::default()
                }
                .assert_finish_logs(level)
                .await;
            }
        }
    }
}
