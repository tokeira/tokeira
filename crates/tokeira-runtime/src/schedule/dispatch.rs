//! One executor per schedule. A wake publishes its whole decision before
//! the first start. While it runs, the entry owns every new signal.

use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};

use time::{Duration, OffsetDateTime};
use tokeira_storage::RunRepository;
use tokeira_types::NamespaceId;
use tokio::{sync::watch, task::JoinHandle};
use tokio_util::sync::CancellationToken;

use super::{
    BackfillRequest, BufferedAction, Limits, OverlapPolicy, ScheduleEntry, ScheduleError,
    ScheduleId, ScheduleInfo, ScheduleKey, SchedulePatch, ScheduleStore, Wake, Wakeup,
    cancel_workflows, encode_token, increment_token, refresh_schedule, schedule_request_context,
    search, start_claimed, terminate_workflows, token_number,
};
use crate::TokeiraRuntime;

// The default workflow caps both queues independently. A backfill may
// begin below half capacity and spends at most ten starts per wake
// (service/worker/scheduler/workflow.go:212-213,489-495,847-870,1354-1367 @ v1.32.0).
pub(super) const BUFFER_LIMIT: usize = 1_000;
const BACKFILL_LIMIT: usize = 10;

/// An admitted RPC has no dependency on the caller staying connected.
#[derive(Debug)]
pub enum ScheduleChange {
    /// Manual requests and state changes retain their order across patches.
    Patch(SchedulePatch),
    /// A full replacement keeps existing search attributes when omitted.
    Update {
        /// The submitted definition and the caller's conflict token.
        replacement: Box<ScheduleEntry>,
        /// An explicitly empty attribute map clears the published map.
        replace_attributes: bool,
    },
}

#[derive(Clone, Debug, Default, PartialEq)]
pub(super) struct Pending {
    triggers: Vec<BufferedAction>,
    backfills: Vec<BackfillRequest>,
    dropped: i64,
    pause: Option<(bool, String)>,
    revisions: u64,
    update: Option<(Arc<ScheduleEntry>, bool)>,
}

impl Pending {
    fn accept(&mut self, change: ScheduleChange, now: OffsetDateTime) {
        match change {
            ScheduleChange::Patch(patch) => {
                // Every patch contributes its effects, even though Temporal
                // drains into one patch slot. Only the final note is visible
                // between wakes, but each state change advances the token
                // (service/worker/scheduler/workflow.go:465-518,784-787,841-844 @ v1.32.0).
                if let Some(trigger) = patch.trigger_immediately {
                    if self.triggers.len() < BUFFER_LIMIT {
                        self.triggers.push(BufferedAction {
                            nominal_time: trigger.scheduled_time.unwrap_or(now),
                            overlap_policy_override: trigger.overlap_policy,
                            manual: true,
                        });
                    } else {
                        self.dropped += 1;
                    }
                }
                let room = BUFFER_LIMIT - self.backfills.len();
                self.dropped += patch.backfill_request.len().saturating_sub(room) as i64;
                self.backfills
                    .extend(patch.backfill_request.into_iter().take(room));
                for (paused, note) in [(true, patch.pause), (false, patch.unpause)] {
                    if let Some(note) = note {
                        self.pause = Some((paused, note));
                        self.revisions = self.revisions.saturating_add(1);
                    }
                }
            }
            ScheduleChange::Update {
                mut replacement,
                replace_attributes,
            } => {
                // Ready updates share one slot. A replacement supplied from
                // describe must never retain the old entry's pending work
                // (service/worker/scheduler/workflow.go:779-782,841-844,1003-1012 @ v1.32.0).
                replacement.info = ScheduleInfo::new(now);
                self.update = Some((Arc::from(replacement), replace_attributes));
            }
        }
    }
}

/// A completion observer. Dropping it never cancels accepted work.
#[derive(Debug, Default)]
pub struct ScheduleDispatch {
    pending: Option<(watch::Receiver<()>, CancellationToken)>,
    task: Option<JoinHandle<()>>,
}

impl ScheduleDispatch {
    /// Wait through the owner's last wake, including any signals received
    /// while it was executing. RPCs drop this handle without waiting.
    pub async fn finish(self) {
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

// The entry is always locked before changing ownership. A watch receiver
// contains no work. Closing its sender also wakes observers on shutdown.
#[derive(Debug, Default)]
pub(super) struct Executor(Mutex<Option<watch::Receiver<()>>>);

impl Executor {
    fn tail(&self) -> Option<watch::Receiver<()>> {
        self.0.lock().expect("schedule executor").clone()
    }

    pub(super) fn busy(&self) -> bool {
        self.tail().is_some()
    }

    pub(super) fn begin(&self) -> watch::Sender<()> {
        let (done, pending) = watch::channel(());
        let previous = self.0.lock().expect("schedule executor").replace(pending);
        debug_assert!(previous.is_none());
        done
    }

    pub(super) fn idle(&self) {
        self.0.lock().expect("schedule executor").take();
    }

    pub(super) async fn settle(&self) {
        if let Some(mut pending) = self.tail() {
            let _ = pending.changed().await;
        }
    }
}

#[derive(Debug, Default)]
pub(super) struct Decision {
    starts: Vec<BufferedAction>,
    tracked: Option<BufferedAction>,
    cancel: bool,
    terminate: bool,
    retry: bool,
}

impl ScheduleEntry {
    pub(super) fn buffer(&mut self, action: BufferedAction) {
        if self.info.buffered_actions.len() < BUFFER_LIMIT {
            self.info.buffered_actions.push_back(action);
        } else {
            self.info.buffer_dropped += 1;
        }
    }

    pub(super) fn admit(&mut self, due: Vec<OffsetDateTime>) {
        // The cursor already covers the whole range. Even a long outage
        // costs only the remaining buffer capacity under the entry guard.
        let due = due.into_iter();
        let room = BUFFER_LIMIT.saturating_sub(self.info.buffered_actions.len());
        self.info.buffer_dropped += due.len().saturating_sub(room) as i64;
        for nominal_time in due.take(room) {
            self.buffer(BufferedAction {
                nominal_time,
                overlap_policy_override: None,
                manual: false,
            });
        }
    }

    pub(super) fn install(
        &mut self,
        replacement: &Self,
        attributes: bool,
        now: OffsetDateTime,
        pending: Option<(OffsetDateTime, OffsetDateTime)>,
    ) {
        self.info.search.recompile();
        if let Some((nominal, time)) = pending
            && nominal > self.info.last_processed.max(self.info.create_time)
        {
            self.info.search.update_nominal = Some(nominal);
            self.info.search.wakeup = Wakeup::At(time);
        }
        self.spec.clone_from(&replacement.spec);
        self.action.clone_from(&replacement.action);
        self.policies.clone_from(&replacement.policies);
        self.state.clone_from(&replacement.state);
        if attributes {
            self.search_attributes
                .clone_from(&replacement.search_attributes);
        }
        self.info.update_time = Some(now);
        self.conflict_token = increment_token(&self.conflict_token);
    }

    fn apply_changes(&mut self, now: OffsetDateTime) {
        let Some(changes) = self.info.applying.take() else {
            return;
        };
        for trigger in &changes.triggers {
            self.buffer(trigger.clone());
        }
        let room = BUFFER_LIMIT - self.info.backfills.len();
        self.info.buffer_dropped +=
            changes.dropped + changes.backfills.len().saturating_sub(room) as i64;
        self.info
            .backfills
            .extend(changes.backfills.iter().take(room).cloned());
        if let Some((paused, note)) = &changes.pause {
            self.state.paused = *paused;
            self.state.notes.clone_from(note);
            self.conflict_token =
                encode_token(token_number(&self.conflict_token).saturating_add(changes.revisions));
        }
        if let Some((replacement, attributes)) = &changes.update {
            // A pause in this wake cannot invalidate an update we already
            // accepted. Re-evaluation keeps equality at the new boundary
            // but ignores earlier times from the replacement calendar
            // (service/worker/scheduler/workflow.go:325-335,715-720,995-1029,1088-1099 @ v1.32.0).
            self.install(
                replacement,
                *attributes,
                now,
                search::pending_at_update(replacement, now),
            );
            let (wakeup, matches) =
                self.window(now.saturating_sub(Duration::NANOSECOND), now, Wake::Signal);
            self.info.search.wakeup = wakeup;
            self.info.search.last_tick = Some(now);
            matches.record(self);
            self.admit(matches.times);
        }
    }

    pub(super) fn allow_all_backfill(&self) -> bool {
        self.info.backfills.front().is_some_and(|request| {
            request
                .overlap_policy
                .unwrap_or(self.policies.overlap_policy)
                == OverlapPolicy::AllowAll
        })
    }

    fn process_backfills(&mut self) {
        // Only the head advances. Keep the first unsearched instant so
        // the next wake can continue with a different calendar
        // (service/worker/scheduler/workflow.go:481-495,847-870 @ v1.32.0).
        let mut left = BACKFILL_LIMIT;
        while left > 0 && self.info.buffered_actions.len() < BUFFER_LIMIT / 2 {
            let Some(mut request) = self.info.backfills.pop_front() else {
                break;
            };
            let matches = search::search(
                &self.spec,
                request.start_time,
                request.end_time,
                &self.jitter_seed(),
                left,
                Limits::current(),
            );
            matches.record(self);
            left -= matches.times.len();
            for time in matches.times {
                request.start_time = time.saturating_add(Duration::NANOSECOND);
                self.buffer(BufferedAction {
                    nominal_time: time,
                    overlap_policy_override: request.overlap_policy,
                    manual: true,
                });
            }
            if left == 0 {
                self.info.backfills.push_front(request);
            }
        }
    }

    // A selected non-overlapping start occupies the slot even before its
    // result is known. Cancel and terminate can replace that selection,
    // but must wait for an actual incumbent to close. Resolve every
    // unspecified policy against this wake's definition before any I/O
    // (service/worker/scheduler/buffer.go:47-112 @ v1.32.0).
    pub(super) fn decide(&mut self) -> Decision {
        let running = !self.info.running_workflows.is_empty();
        let mut decision = Decision::default();

        let mut waiting = VecDeque::new();
        for action in self.info.buffered_actions.drain(..) {
            let policy = action
                .overlap_policy_override
                .unwrap_or(self.policies.overlap_policy);
            match policy {
                OverlapPolicy::AllowAll => decision.starts.push(action),
                _ if !running && decision.tracked.is_none() => decision.tracked = Some(action),
                OverlapPolicy::Skip => self.info.overlap_skipped += 1,
                OverlapPolicy::BufferOne if !waiting.is_empty() => self.info.overlap_skipped += 1,
                OverlapPolicy::BufferOne | OverlapPolicy::BufferAll => waiting.push_back(action),
                OverlapPolicy::CancelOther | OverlapPolicy::TerminateOther if running => {
                    decision.terminate |= policy == OverlapPolicy::TerminateOther;
                    decision.cancel |= policy == OverlapPolicy::CancelOther;
                    waiting.push_back(action);
                }
                _ => decision.tracked = Some(action),
            }
        }
        self.info.buffer_size = waiting.len() as i64;
        self.info.buffered_actions = waiting;
        if decision.cancel || decision.terminate {
            decision.starts.clear();
        }
        // Overlapping starts precede the one tracked start. Charge in that
        // order, after selection, including failed attempts. A manual start
        // bypasses both gates even when an automatic start just exhausted
        // the limit (service/worker/scheduler/workflow.go:751-774,1408-1434 @ v1.32.0).
        let mut eligible = |action: &BufferedAction| {
            if action.manual {
                return true;
            }
            if self.skips_actions() {
                decision.retry = true;
                return false;
            }
            if self.state.limited_actions {
                self.state.remaining_actions -= 1;
                self.conflict_token = increment_token(&self.conflict_token);
            }
            true
        };
        decision.starts.retain(&mut eligible);
        decision.tracked = decision.tracked.filter(eligible);
        decision
    }
}

impl Decision {
    pub(super) async fn execute<R: RunRepository + 'static>(
        mut self,
        store: &ScheduleStore,
        runtime: &TokeiraRuntime<R>,
        definition: &ScheduleEntry,
        now: OffsetDateTime,
    ) {
        let key = (definition.namespace_id, definition.schedule_id.clone());
        loop {
            if self.terminate || self.cancel {
                let request = schedule_request_context(now, runtime.identities().as_ref());
                let targets = &definition.info.running_workflows;
                if self.terminate {
                    terminate_workflows(runtime, targets, request).await;
                } else {
                    cancel_workflows(runtime, targets, request).await;
                }
                return;
            }
            let overlapping = self.starts.into_iter().map(|action| (action, false));
            for (action, tracked) in overlapping.chain(self.tracked.map(|action| (action, true))) {
                tokio::task::consume_budget().await;
                if !store
                    .schedules
                    .get(&key)
                    .is_some_and(|current| current.same_schedule(definition))
                {
                    return;
                }
                if !start_claimed(store, runtime, definition, &action, now, tracked).await {
                    self.retry = true;
                }
            }
            // A refusal can free the slot for a buffered start, never
            // for a time already skipped. Retry before taking new signals
            // (service/worker/scheduler/workflow.go:363-368,1413-1430,1459 @ v1.32.0).
            if !self.retry {
                return;
            }
            let Some(mut current) = store.schedules.get_mut(&key) else {
                return;
            };
            if !current.same_schedule(definition) || current.info.buffered_actions.is_empty() {
                return;
            }
            self = current.decide();
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum Work {
    Tick(OffsetDateTime),
    Signal,
    Refresh,
    Admitted,
}

impl ScheduleStore {
    /// Accept a signal without waiting for a search, a workflow start or
    /// the previous wake. A nonzero token names the last published state.
    /// Unlike the workflow's later check, this lets the caller refresh
    /// immediately on conflict and guarantees no second check at application
    /// (service/frontend/workflow_handler.go:4732-4739,4760-4775 and
    /// service/worker/scheduler/workflow.go:995-999,1311-1316 @ v1.32.0).
    pub fn submit_change<R: RunRepository + 'static>(
        self: &Arc<Self>,
        runtime: &Arc<TokeiraRuntime<R>>,
        namespace: NamespaceId,
        id: &ScheduleId,
        change: ScheduleChange,
        now: OffsetDateTime,
    ) -> Result<ScheduleDispatch, ScheduleError> {
        let key = (namespace, id.clone());
        let mut entry = self
            .schedules
            .get_mut(&key)
            .ok_or(ScheduleError::NotFound)?;
        if let ScheduleChange::Update { replacement, .. } = &change {
            if replacement.namespace_id != namespace || replacement.schedule_id != *id {
                return Err(ScheduleError::InvalidArgument(
                    "replacement belongs to another schedule".into(),
                ));
            }
            entry.check_token(&replacement.conflict_token)?;
        }
        entry
            .info
            .pending
            .get_or_insert_default()
            .accept(change, now);
        let executor = Arc::clone(&entry.info.search.executor);
        if let Some(pending) = executor.tail() {
            return Ok(ScheduleDispatch {
                pending: Some((pending, self.executor_stop.clone())),
                task: None,
            });
        }
        let done = executor.begin();
        drop(entry);
        Ok(self.launch(runtime, key, executor, done, Work::Signal, now))
    }

    pub(super) fn launch<R: RunRepository + 'static>(
        self: &Arc<Self>,
        runtime: &Arc<TokeiraRuntime<R>>,
        key: ScheduleKey,
        executor: Arc<Executor>,
        done: watch::Sender<()>,
        work: Work,
        now: OffsetDateTime,
    ) -> ScheduleDispatch {
        let registration = self.executor_tasks.token();
        if self.executor_stop.is_cancelled() {
            executor.idle();
            return ScheduleDispatch::default();
        }
        let pending = done.subscribe();
        let store = Arc::clone(self);
        let runtime = Arc::clone(runtime);
        let task = tokio::spawn(async move {
            let _registration = registration;
            let completed = store
                .executor_stop
                .run_until_cancelled(store.drain(&runtime, &key, &executor, work, now))
                .await;
            drop(runtime);
            if completed.is_some() {
                let _ = done.send(());
            } else {
                executor.idle();
            }
        });
        ScheduleDispatch {
            pending: Some((pending, self.executor_stop.clone())),
            task: Some(task),
        }
    }

    async fn drain<R: RunRepository + 'static>(
        &self,
        runtime: &TokeiraRuntime<R>,
        key: &ScheduleKey,
        executor: &Arc<Executor>,
        mut work: Work,
        mut now: OffsetDateTime,
    ) {
        loop {
            let snapshot = {
                let Some(mut current) = self.schedules.get_mut(key) else {
                    break;
                };
                if !Arc::ptr_eq(&current.info.search.executor, executor) {
                    break;
                }
                if matches!(work, Work::Signal) {
                    // Sample once when the executor is free. Signals ready
                    // together share this cutoff even if a search must wait
                    // (service/worker/scheduler/workflow.go:305-325,841-844 @ v1.32.0).
                    now = now.max(runtime.clock().now());
                    current.info.applying = current.info.pending.take().map(Arc::from);
                }
                current.clone()
            };
            refresh_schedule(self, runtime, &snapshot).await;
            let mut entry = {
                let Some(mut current) = self.schedules.get_mut(key) else {
                    break;
                };
                if !current.same_schedule(&snapshot) {
                    break;
                }
                let entry = current.clone();
                if !matches!(work, Work::Tick(_)) {
                    current.info.refresh_requested = false;
                }
                entry
            };
            // A frozen set of signals stays on the entry across permit
            // waits. Preparation uses a private copy, so readers still see
            // the published token and new signals go to the next wake.
            let refresh = entry.info.refresh_requested;
            let due = match work {
                Work::Tick(last) => self.due_times(&entry, last, now),
                Work::Signal => {
                    let (wakeup, mut matches) =
                        entry.window(entry.info.create_time, now, Wake::Signal);
                    entry.info.search.wakeup = wakeup;
                    entry.advance_processed(now, &mut matches.times, Wake::Signal);
                    entry.info.search.last_tick = Some(now);
                    matches.record(&entry);
                    let mut due = entry.info.take_due(now);
                    due.extend(matches.times);
                    due
                }
                Work::Refresh | Work::Admitted => {
                    if entry.info.refresh_requested {
                        entry.advance_processed(now, &mut Vec::new(), Wake::Timer);
                    }
                    Vec::new()
                }
            };
            if matches!(work, Work::Tick(_)) {
                let Ok(current) = self.describe(key.0, &key.1) else {
                    break;
                };
                if !current.same_schedule(&entry) {
                    break;
                }
                entry = current;
            }
            entry.info.pending = None;
            let backfill = matches!(work, Work::Signal | Work::Admitted)
                || refresh
                || !due.is_empty()
                || matches!(work, Work::Tick(_)) && entry.allow_all_backfill()
                || !entry.info.buffered_actions.is_empty()
                    && entry.info.running_workflows.is_empty();
            entry.admit(due);
            let search = (backfill && !entry.info.backfills.is_empty())
                || entry.info.applying.as_ref().is_some_and(|changes| {
                    !changes.backfills.is_empty()
                        || changes.update.as_ref().is_some_and(|(update, _)| {
                            update
                                .spec
                                .jitter
                                .is_some_and(|amount| amount.is_positive())
                        })
                });
            if search {
                #[cfg(feature = "test-support")]
                self.search_started.notify_one();
                let permit = self.search_permit().await;
                entry = tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    entry.apply_changes(now);
                    entry.process_backfills();
                    entry
                })
                .await
                .expect("schedule search completed");
            } else {
                entry.apply_changes(now);
            }
            let decision = entry.decide();
            let mut published = entry.clone();
            {
                let Some(mut current) = self.schedules.get_mut(key) else {
                    break;
                };
                if !current.same_schedule(&entry) {
                    break;
                }
                // Consume exactly the inputs that were frozen for this
                // wake and publish its choices atomically. Neither a new
                // patch nor a concurrent describe refresh may be erased.
                published.info.pending = current.info.pending.take();
                published.info.refresh_requested |= current.info.refresh_requested;
                *current = published;
            }
            decision.execute(self, runtime, &entry, now).await;
            // Finish and admission share the map guard. A receipt either
            // finds this owner or starts the next one, never falls between.
            let Some(current) = self.schedules.get(key) else {
                break;
            };
            if !current.same_schedule(&entry) {
                break;
            }
            if current.info.pending.is_none() {
                executor.idle();
                return;
            }
            work = Work::Signal;
        }
        executor.idle();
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
                }
                .assert_finish_logs(level)
                .await;
            }
        }
    }
}
