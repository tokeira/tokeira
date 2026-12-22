//! One executor per schedule. A wake publishes its whole decision before
//! the first start, and `in_flight` then carries it out. While it runs, the
//! entry owns every new signal.

use std::{
    collections::{BTreeSet, VecDeque},
    sync::{Arc, Mutex},
};

use dashmap::Entry;
use time::{Duration, OffsetDateTime};
use tokeira_storage::RunRepository;
use tokeira_types::{IdentitySource, NamespaceId};
use tokio::{
    sync::{Notify, watch},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;

use super::{
    BackfillRequest, BufferedAction, Limits, Matches, Occurrence, OverlapPolicy, ScheduleEntry,
    ScheduleError, ScheduleId, ScheduleInfo, ScheduleKey, SchedulePatch, ScheduleStore,
    TriggerImmediately, Wake, Wakeup, encode_token,
    in_flight::{DecidedStop, claim_starts, new_request_id},
    increment_token, refresh_schedule, search, token_number,
};
use crate::TokeiraRuntime;

// The default workflow caps both queues independently. A backfill may
// begin below half capacity and spends at most ten starts per wake
// (service/worker/scheduler/workflow.go:212-213,489-495,847-870,1354-1367 @ v1.32.0).
pub(super) const BUFFER_LIMIT: usize = 1_000;
const BACKFILL_LIMIT: usize = 10;

/// How many patch and update IDs a schedule remembers. v1.32.0 remembers
/// every one until the scheduler workflow continues as new. A client repeats
/// a request within seconds of the first, so a short list recognizes it, and
/// the schedule stays small however often it changes.
const REQUEST_LIMIT: usize = 64;

/// A schedule whose first range resolves to AllowAll needs a wake one
/// second after the pass finishes, even with a longer tick interval
/// (service/worker/scheduler/workflow.go:798-800,822-829,874-877 @ v1.32.0).
/// The driver serves deadlines between ticks, so a deadline can wait for
/// the current evaluation pass. That pass never waits for a workflow
/// start or a search permit.
///
/// Writers hold the schedule guard first. To avoid reversing that lock
/// order, the reader releases the timer lock before looking up a schedule
/// or waiting.
#[derive(Debug, Default)]
pub(super) struct BackfillTimers {
    deadlines: Mutex<BTreeSet<(OffsetDateTime, ScheduleKey)>>,
    changed: Notify,
}

impl BackfillTimers {
    pub(super) fn cancel(&self, key: &ScheduleKey, entry: &ScheduleEntry) {
        if let Some(at) = entry.info.backfill_wakeup {
            self.deadlines
                .lock()
                .expect("backfill timers")
                .remove(&(at, key.clone()));
        }
    }

    fn arm(&self, key: &ScheduleKey, entry: &mut ScheduleEntry, now: OffsetDateTime) {
        self.cancel(key, entry);
        entry.info.backfill_wakeup = entry
            .allow_all_backfill()
            .then(|| now.saturating_add(Duration::SECOND));
        if let Some(at) = entry.info.backfill_wakeup {
            self.deadlines
                .lock()
                .expect("backfill timers")
                .insert((at, key.clone()));
            self.changed.notify_one();
        }
    }

    pub(super) async fn next(
        &self,
        clock: &dyn tokeira_clock::Clock,
    ) -> (OffsetDateTime, ScheduleKey) {
        loop {
            let wait = {
                let mut deadlines = self.deadlines.lock().expect("backfill timers");
                let wait = deadlines.first().map(|(at, _)| *at - clock.now());
                if wait.is_some_and(|delay| !delay.is_positive()) {
                    return deadlines.pop_first().expect("the earliest timer is due");
                }
                wait
            };
            if let Some(delay) = wait {
                tokio::select! {
                    _ = tokio::time::sleep(delay.unsigned_abs()) => {}
                    _ = self.changed.notified() => {}
                }
            } else {
                self.changed.notified().await;
            }
        }
    }
}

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
    triggers: Vec<TriggerImmediately>,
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
                        self.triggers.push(trigger);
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
pub(super) struct Executor {
    pending: Mutex<Option<watch::Receiver<()>>>,
    /// Cancelled when the schedule is removed, which ends every wait made
    /// on its behalf. A schedule recreated under the ID has a new executor.
    pub(super) gone: CancellationToken,
    pub(super) watcher: super::watcher::Watch,
}

impl Executor {
    fn tail(&self) -> Option<watch::Receiver<()>> {
        self.pending.lock().expect("schedule executor").clone()
    }

    pub(super) fn busy(&self) -> bool {
        self.tail().is_some()
    }

    pub(super) fn begin(&self) -> watch::Sender<()> {
        let (done, pending) = watch::channel(());
        let previous = self
            .pending
            .lock()
            .expect("schedule executor")
            .replace(pending);
        debug_assert!(previous.is_none());
        done
    }

    pub(super) fn discard(&self) {
        self.gone.cancel();
        self.watcher.clear();
    }

    pub(super) fn idle(&self) {
        self.pending.lock().expect("schedule executor").take();
    }

    pub(super) async fn settle(&self) {
        if let Some(mut pending) = self.tail() {
            let _ = pending.changed().await;
        }
    }
}

impl ScheduleEntry {
    pub(super) fn buffer(&mut self, action: BufferedAction) {
        if self.info.buffered_actions.len() < BUFFER_LIMIT {
            self.info.buffered_actions.push_back(action);
        } else {
            self.info.buffer_dropped += 1;
        }
    }

    /// What an executor that stopped part way left to do. An accepted
    /// change needs a whole wake. Starts, a cancel or a terminate already
    /// decided only need finishing, and count no wake of their own.
    pub(super) fn outstanding(&self) -> Option<Work> {
        if self.info.pending.is_some() || self.info.applying.is_some() {
            return Some(Work::Signal);
        }
        self.has_decided().then_some(Work::Admitted {
            newly_buffered: false,
        })
    }

    fn has_decided(&self) -> bool {
        !self.info.starting.is_empty() || self.info.stopping.is_some()
    }

    pub(super) fn admit(&mut self, due: Vec<Occurrence>) {
        // The cursor already covers the whole range. Even a long outage
        // costs only the remaining buffer capacity under the entry guard.
        let due = due.into_iter();
        let room = BUFFER_LIMIT.saturating_sub(self.info.buffered_actions.len());
        self.info.buffer_dropped += due.len().saturating_sub(room) as i64;
        for time in due.take(room) {
            self.buffer(BufferedAction {
                nominal_time: time.nominal,
                schedule_time: time.scheduled,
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
        pending: Option<Occurrence>,
    ) {
        self.info.search.recompile();
        if let Some(time) = pending
            && time.nominal > self.info.last_processed.max(self.info.create_time)
        {
            self.info.search.update_nominal = Some(time.nominal);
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
            // A missing initial timestamp and an explicit Go zero time
            // both use the wake clock. A trigger never applies jitter
            // (service/worker/scheduler/workflow.go:285-286,468-477 @ v1.32.0).
            let time = trigger
                .scheduled_time
                .filter(|time| *time != time::macros::datetime!(0001-01-01 0:00 UTC))
                .unwrap_or(now);
            self.buffer(BufferedAction {
                nominal_time: time,
                schedule_time: time,
                overlap_policy_override: trigger.overlap_policy,
                manual: true,
            });
        }
        let room = BUFFER_LIMIT - self.info.backfills.len();
        self.info.buffer_dropped +=
            changes.dropped + changes.backfills.len().saturating_sub(room) as i64;
        for mut request in changes.backfills.iter().take(room).cloned() {
            // The workflow asks strictly after start minus a millisecond.
            // Our search includes its lower bound. Convert only at receipt,
            // never on resumption or the tenth match would run twice
            // (service/worker/scheduler/workflow.go:479-495,578-589,857-870 @ v1.32.0).
            request.start_time = request
                .start_time
                .saturating_sub(Duration::MILLISECOND - Duration::NANOSECOND);
            self.info.backfills.push_back(request);
        }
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
            let (wakeup, matches) = self.window(now, Wake::Signal);
            self.info.search.wakeup = wakeup;
            self.info.search.last_tick = Some(now);
            matches.record(self);
            self.info.buffer_dropped += matches.dropped;
            self.admit(matches.times);
        }
    }

    // Only timer and signal wakes own an elapsed interval. A delayed
    // timer can drain previously admitted starts even if another wake
    // already searched through its cutoff
    // (service/worker/scheduler/workflow.go:305-335,836-844 @ v1.32.0).
    pub(super) fn elapsed(&mut self, work: Work, now: OffsetDateTime) -> Vec<Occurrence> {
        let wake = match work {
            Work::Tick if self.allow_all_backfill() && !self.info.refresh_requested => {
                // Before the deadline a maintenance tick can only check
                // for a watched close. It owns no elapsed range.
                return Vec::new();
            }
            Work::Tick => Wake::Timer,
            Work::Signal => Wake::Signal,
            Work::Refresh | Work::Admitted { .. } => {
                if self.info.refresh_requested {
                    self.advance_processed(now, &mut Matches::default(), Wake::Timer);
                }
                return Vec::new();
            }
        };
        let mut due = self.info.take_due(now);
        if wake == Wake::Timer && self.info.search.last_tick.is_some_and(|last| last >= now) {
            if self.info.refresh_requested {
                self.advance_processed(now, &mut Matches::default(), wake);
            }
            return due;
        }
        let (wakeup, mut matches) = self.window(now, wake);
        self.info.search.wakeup = wakeup;
        self.advance_processed(now, &mut matches, wake);
        self.info.search.last_tick = Some(now);
        matches.record(self);
        due.extend(matches.times);
        due
    }

    fn timer_may_be_due(&self, cutoff: OffsetDateTime, finished: OffsetDateTime) -> bool {
        let through = self.info.search.last_tick.unwrap_or(cutoff).max(cutoff);
        if self.skips_actions() || finished <= through {
            return false;
        }
        match self.info.search.wakeup {
            Wakeup::At(time) => time.scheduled <= finished,
            // The elapsed walk visits whole nominal seconds. Only a
            // cached jittered start can fall between two of them.
            Wakeup::Unsearched | Wakeup::Ahead { .. } => {
                finished.unix_timestamp() > through.unix_timestamp()
            }
            Wakeup::Exhausted | Wakeup::LimitExceeded => false,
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
                request.start_time = time.scheduled.saturating_add(Duration::NANOSECOND);
                self.buffer(BufferedAction {
                    nominal_time: time.nominal,
                    schedule_time: time.scheduled,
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
    //
    // The choices go into `starting` and `stopping` with their IDs, in the
    // order they will be sent. Publish the entry before sending any of
    // them. The result says whether an automatic start was left out, which
    // frees the slot it was chosen for.
    pub(super) fn decide(&mut self, identities: &dyn IdentitySource) -> bool {
        debug_assert!(!self.has_decided(), "the last decision is unfinished");
        let running = !self.info.running_workflows.is_empty();
        let mut overlapping = Vec::new();
        let mut tracked = None;
        let (mut cancel, mut terminate) = (false, false);

        let mut waiting = VecDeque::new();
        for action in self.info.buffered_actions.drain(..) {
            let policy = action
                .overlap_policy_override
                .unwrap_or(self.policies.overlap_policy);
            match policy {
                OverlapPolicy::AllowAll => overlapping.push(action),
                _ if !running && tracked.is_none() => tracked = Some(action),
                OverlapPolicy::Skip => self.info.overlap_skipped += 1,
                OverlapPolicy::BufferOne if !waiting.is_empty() => self.info.overlap_skipped += 1,
                OverlapPolicy::BufferOne | OverlapPolicy::BufferAll => waiting.push_back(action),
                OverlapPolicy::CancelOther | OverlapPolicy::TerminateOther if running => {
                    terminate |= policy == OverlapPolicy::TerminateOther;
                    cancel |= policy == OverlapPolicy::CancelOther;
                    waiting.push_back(action);
                }
                _ => tracked = Some(action),
            }
        }
        self.info.buffer_size = waiting.len() as i64;
        self.info.buffered_actions = waiting;
        if cancel || terminate {
            overlapping.clear();
        }
        // Overlapping starts precede the one tracked start. Charge in that
        // order, after selection, including failed attempts. A manual start
        // bypasses both gates even when an automatic start just exhausted
        // the limit (service/worker/scheduler/workflow.go:751-774,1408-1434 @ v1.32.0).
        let mut again = false;
        let mut eligible = |action: &BufferedAction| {
            if action.manual {
                return true;
            }
            if self.skips_actions() {
                again = true;
                return false;
            }
            if self.state.limited_actions {
                self.state.remaining_actions -= 1;
                self.conflict_token = increment_token(&self.conflict_token);
            }
            true
        };
        overlapping.retain(&mut eligible);
        let tracked = tracked.filter(eligible);
        self.info.starting = claim_starts(overlapping, tracked, identities);
        self.info.stopping = (cancel || terminate).then(|| DecidedStop {
            terminate,
            request_id: new_request_id(identities),
        });
        again
    }
}

#[derive(Clone, Copy)]
pub(super) enum Work {
    Tick,
    Signal,
    Refresh,
    Admitted { newly_buffered: bool },
}

impl Work {
    /// The kind of wake whose elapsed time this work must walk.
    fn wake(self) -> Option<Wake> {
        match self {
            Self::Tick => Some(Wake::Timer),
            Self::Signal => Some(Wake::Signal),
            Self::Refresh | Self::Admitted { .. } => None,
        }
    }
}

impl ScheduleStore {
    /// Deliver a due wake only if its deadline still belongs to this
    /// schedule. A signal or tick can consume it between removing the
    /// timer and acquiring the entry guard. A busy executor takes the
    /// wake with its pending signals so only one pass owns the interval.
    pub(super) fn wake_backfill<R: RunRepository + 'static>(
        self: &Arc<Self>,
        runtime: &Arc<TokeiraRuntime<R>>,
        key: ScheduleKey,
        deadline: OffsetDateTime,
    ) {
        let Some(mut current) = self.schedules.get_mut(&key) else {
            return;
        };
        if current.info.backfill_wakeup != Some(deadline) {
            return;
        }
        let executor = Arc::clone(&current.info.search.executor);
        if executor.busy() {
            current.info.pending.get_or_insert_default();
            return;
        }
        let done = executor.begin();
        drop(current);
        drop(self.launch(
            runtime,
            key,
            executor,
            done,
            Work::Signal,
            runtime.clock().now(),
        ));
    }

    /// Create a schedule with its initial patch already accepted, so that
    /// nobody can read it without the pause or the start the patch asks for.
    /// v1.32.0 passes the patch to the scheduler as part of its input
    /// (service/worker/scheduler/workflow.go:283-286 @ v1.32.0).
    ///
    /// A repeat of the request that created the schedule returns the token
    /// of a new schedule again, whatever has happened to it since, a delete
    /// included, and changes nothing (service/frontend/workflow_handler.go:3730 and
    /// service/history/api/startworkflow/api.go:338-359 @ v1.32.0). An empty
    /// ID repeats nothing.
    pub fn submit_create<R: RunRepository + 'static>(
        self: &Arc<Self>,
        runtime: &Arc<TokeiraRuntime<R>>,
        mut entry: ScheduleEntry,
        patch: Option<SchedulePatch>,
        request_id: &str,
        now: OffsetDateTime,
    ) -> Result<(Vec<u8>, ScheduleDispatch), ScheduleError> {
        let key = (entry.namespace_id, entry.schedule_id.clone());
        request_id.clone_into(&mut entry.info.create_request_id);
        let mut dispatch = ScheduleDispatch::default();
        if let Some(mut created) = self.insert(entry)?
            && let Some(patch) = patch
        {
            created
                .info
                .pending
                .get_or_insert_default()
                .accept(ScheduleChange::Patch(patch), now);
            let executor = Arc::clone(&created.info.search.executor);
            let done = executor.begin();
            drop(created);
            dispatch = self.launch(runtime, key, executor, done, Work::Signal, now);
        }
        Ok((encode_token(1), dispatch))
    }

    /// Accept a signal without waiting for a search, a workflow start or
    /// the previous wake. A nonzero token names the last published state. An
    /// update with any other is acknowledged and dropped, as v1.32.0's
    /// frontend answers before the workflow compares the token. Comparing it
    /// here, and not again when the update is applied, keeps every update that
    /// was current when it arrived
    /// (service/frontend/workflow_handler.go:4732-4739,4760-4775 and
    /// service/worker/scheduler/workflow.go:995-999,1311-1316 @ v1.32.0).
    ///
    /// A request ID accepted before is acknowledged and changes nothing, even
    /// if the schedule has been deleted since. It is compared before the
    /// token, because the first copy of an update has moved the token that
    /// both copies carry. An empty ID is never compared
    /// (service/history/api/signalworkflow/api.go:45-56,88 @ v1.32.0).
    pub fn submit_change<R: RunRepository + 'static>(
        self: &Arc<Self>,
        runtime: &Arc<TokeiraRuntime<R>>,
        namespace: NamespaceId,
        id: &ScheduleId,
        change: ScheduleChange,
        request_id: &str,
        now: OffsetDateTime,
    ) -> Result<ScheduleDispatch, ScheduleError> {
        let key = (namespace, id.clone());
        // Keep the slot's guard, so that a delete can't fall between the two
        // places to look.
        let mut entry = match self.schedules.entry(key.clone()) {
            Entry::Occupied(entry) => entry.into_ref(),
            Entry::Vacant(_) => {
                let deleted = self.deleted.lock().expect("deleted schedules");
                return if deleted.changed(&key, request_id) {
                    Ok(ScheduleDispatch::default())
                } else {
                    Err(ScheduleError::NotFound)
                };
            }
        };
        if let ScheduleChange::Update { replacement, .. } = &change
            && (replacement.namespace_id != namespace || replacement.schedule_id != *id)
        {
            return Err(ScheduleError::InvalidArgument(
                "replacement belongs to another schedule".into(),
            ));
        }
        let executor = Arc::clone(&entry.info.search.executor);
        let joined = executor.tail().map(|pending| ScheduleDispatch {
            pending: Some((pending, self.stop_token())),
            task: None,
        });
        if entry.info.recent_requests.iter().any(|id| id == request_id) {
            return Ok(joined.unwrap_or_default());
        }
        let conflicts = match &change {
            ScheduleChange::Update { replacement, .. } => {
                entry.check_token(&replacement.conflict_token).is_err()
            }
            ScheduleChange::Patch(_) => false,
        };
        if !request_id.is_empty() {
            let recent = &mut entry.info.recent_requests;
            if recent.len() == REQUEST_LIMIT {
                recent.pop_front();
            }
            recent.push_back(request_id.to_owned());
        }
        if conflicts {
            // The caller is not told, so leave the operator a trace of it
            // (service/worker/scheduler/workflow.go:996-999 @ v1.32.0).
            tracing::warn!(
                namespace_id = ?namespace,
                schedule_id = %id.0,
                "dropped a schedule update made from an older version of the schedule"
            );
            return Ok(joined.unwrap_or_default());
        }
        entry
            .info
            .pending
            .get_or_insert_default()
            .accept(change, now);
        if let Some(joined) = joined {
            return Ok(joined);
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
        let stop = self.stop_token();
        if stop.is_cancelled() {
            // The change stays in the schedule for the next driver.
            executor.idle();
            return ScheduleDispatch::default();
        }
        let pending = done.subscribe();
        let store = Arc::clone(self);
        let runtime = Arc::clone(runtime);
        let stopped = stop.clone();
        let task = tokio::spawn(async move {
            let _registration = registration;
            // Stopping can interrupt a pass anywhere. Until the pass
            // publishes, the schedule keeps its input in `applying`. From
            // then on it lists every start and stop without an outcome.
            let completed = stopped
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
            pending: Some((pending, stop)),
            task: Some(task),
        }
    }

    async fn drain<R: RunRepository + 'static>(
        self: &Arc<Self>,
        runtime: &Arc<TokeiraRuntime<R>>,
        key: &ScheduleKey,
        executor: &Arc<Executor>,
        mut work: Work,
        mut now: OffsetDateTime,
    ) {
        // An earlier executor may have stopped between a decision and its
        // last outcome. Finish that decision before this wake changes the
        // definition it was made with or makes another.
        let Some(unfinished) = self
            .schedules
            .get(key)
            .filter(|current| Arc::ptr_eq(&current.info.search.executor, executor))
            .map(|current| current.has_decided().then(|| current.clone()))
        else {
            executor.idle();
            return;
        };
        if let Some(entry) = unfinished
            && !self.finish_decided(runtime, &entry, false, true).await
        {
            executor.idle();
            return;
        }
        loop {
            let mut entry = {
                let Some(mut current) = self.schedules.get_mut(key) else {
                    break;
                };
                if !Arc::ptr_eq(&current.info.search.executor, executor) {
                    break;
                }
                // An interrupted pass consumed these changes and published
                // nothing. Apply them on their own, before any that
                // arrived later.
                if current.info.applying.is_some() {
                    work = Work::Signal;
                }
                if matches!(work, Work::Signal) {
                    // Sample once when the executor is free. Signals ready
                    // together share this cutoff even if a search must wait
                    // (service/worker/scheduler/workflow.go:305-325,841-844 @ v1.32.0).
                    now = now.max(runtime.clock().now());
                    self.backfill_timers.cancel(key, &current);
                    current.info.backfill_wakeup = None;
                    if current.info.applying.is_none() {
                        current.info.applying = current.info.pending.take().map(Arc::from);
                    }
                }
                let entry = current.clone();
                current.info.refresh_requested = false;
                entry
            };
            let copied_wakeup = entry.info.search.wakeup;
            let before = entry.info.buffered_actions.len();
            let refresh = entry.info.refresh_requested;
            // A waiting action arms the completion watcher. Its result
            // wakes the scheduler even when no timer fired. An explicit
            // reconciliation also checks incumbents without a waiter
            // (service/worker/scheduler/workflow.go:836-844,879-884,1447-1458 @ v1.32.0).
            let reconcile = matches!(work, Work::Refresh);
            if before > 0 || reconcile {
                let finished = refresh_schedule(runtime, &mut entry, !reconcile).await;
                entry.info.refresh_requested |= before > 0 && finished;
            }
            let woke = entry.info.refresh_requested;
            let due;
            if work.wake().is_some_and(|wake| entry.long_gap(now, wake)) {
                // After an outage every schedule has a long walk to make.
                // The permits stop them from filling the blocking pool.
                let search = self.blocking_search(executor, move || {
                    let due = entry.elapsed(work, now);
                    (entry, due)
                });
                let Some(found) = search.await else {
                    break;
                };
                (entry, due) = found;
            } else {
                due = entry.elapsed(work, now);
            }
            entry.info.pending = None;
            let backfill = matches!(work, Work::Signal | Work::Admitted { .. })
                || woke
                || !due.is_empty()
                || before > 0 && entry.info.running_workflows.is_empty();
            entry.admit(due);
            let changes = entry.info.applying.as_deref();
            // Starts already buffered or about to enter from triggers
            // cannot leave until after backfills. At half capacity even
            // an empty range must wait, so no search permit is needed
            // (service/worker/scheduler/workflow.go:325-335,363-368,850-854 @ v1.32.0).
            let room = entry.info.buffered_actions.len() + changes.map_or(0, |c| c.triggers.len())
                < BUFFER_LIMIT / 2;
            let search = changes
                .and_then(|c| c.update.as_ref())
                .is_some_and(|(update, _)| {
                    update
                        .spec
                        .jitter
                        .is_some_and(|amount| amount.is_positive())
                })
                || (room
                    && backfill
                    && (!entry.info.backfills.is_empty()
                        || changes.is_some_and(|c| !c.backfills.is_empty())));
            if search {
                let search = self.blocking_search(executor, move || {
                    entry.apply_changes(now);
                    entry.process_backfills();
                    entry
                });
                let Some(found) = search.await else {
                    break;
                };
                entry = found;
            } else {
                entry.apply_changes(now);
            }
            // Only a successful buffer insertion or a refresh signal sets
            // NeedRefresh. In particular an empty patch alone needs no
            // repository read. Check after any permit wait and before Skip
            // can discard a start behind an already finished workflow
            // (service/worker/scheduler/workflow.go:1031-1037,1354-1387 @ v1.32.0).
            let admitted = matches!(
                work,
                Work::Admitted {
                    newly_buffered: true
                }
            ) || entry.info.buffered_actions.len() > before;
            if admitted || (refresh && !reconcile) {
                refresh_schedule(runtime, &mut entry, false).await;
            }
            let again = entry.decide(runtime.identities().as_ref());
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
                published.info.recent_requests = std::mem::take(&mut current.info.recent_requests);
                published.info.refresh_requested |= current.info.refresh_requested;
                // A look-ahead may have completed while we waited. Its
                // answer still belongs to this walk only if neither a
                // replacement nor another match began a new search.
                if let (Wakeup::Ahead { from, .. }, Wakeup::Ahead { from: run, .. }) =
                    (copied_wakeup, published.info.search.wakeup)
                    && from == run
                    && current.info.search.same_compilation(&published.info.search)
                    && current.info.search.wakeup != copied_wakeup
                {
                    published.info.search.wakeup = current.info.search.wakeup;
                }
                entry.info.search.wakeup = published.info.search.wakeup;
                *current = published;
            }
            if matches!(work, Work::Tick)
                && let Wakeup::Ahead {
                    from,
                    through,
                    excluded,
                } = entry.info.search.wakeup
            {
                self.spawn_look_ahead(&entry, from, through, excluded);
            }
            if !self.finish_decided(runtime, &entry, again, false).await {
                break;
            }
            // Finish and admission share the map guard. A receipt either
            // finds this owner or starts the next one, never falls between.
            let Some(mut current) = self.schedules.get_mut(key) else {
                break;
            };
            if !current.same_schedule(&entry) {
                break;
            }
            let finished = runtime.clock().now();
            if backfill {
                self.backfill_timers.arm(key, &mut current, finished);
            }
            if current.info.pending.is_some() || current.info.refresh_requested {
                work = Work::Signal;
            } else if admitted
                && !current.allow_all_backfill()
                && current.timer_may_be_due(now, finished)
            {
                // The next pass owns only the newly elapsed interval. A
                // miss, an empty interval or an unchanged waiting buffer
                // cannot create a chain of empty passes
                // (service/worker/scheduler/workflow.go:214,383-388,811-844 @ v1.32.0).
                work = Work::Tick;
                now = finished;
            } else if executor.watcher.arm(self, runtime, key, &current) {
                // Subscribe before checking the first incumbent again.
                // A close before registration is visible in this read,
                // one after it also signals the owner. A still-open run
                // must not cause a second overlap decision or count a wake.
                let first = current.info.running_workflows[0].clone();
                drop(current);
                let open = super::load_chain_latest_run(runtime, &first)
                    .await
                    .map_or(true, |state| {
                        state.is_some_and(|state| state.status.is_open())
                    });
                let Some(current) = self.schedules.get(key) else {
                    break;
                };
                if !current.same_schedule(&entry) {
                    break;
                }
                if open
                    && current.info.pending.is_none()
                    && !current.info.refresh_requested
                    && !executor.watcher.arm(self, runtime, key, &current)
                {
                    executor.idle();
                    return;
                }
                work = Work::Signal;
            } else {
                executor.idle();
                return;
            }
        }
        executor.idle();
    }

    /// Run a search under a permit. `None` means that the schedule was
    /// deleted: a search still waiting for its permit gives up its place in
    /// line and never runs. One already running can't be interrupted. It
    /// keeps its permit to the end, and nothing waits for its result.
    async fn blocking_search<T: Send + 'static>(
        &self,
        executor: &Executor,
        search: impl FnOnce() -> T + Send + 'static,
    ) -> Option<T> {
        #[cfg(any(test, feature = "test-support"))]
        self.search_started.notify_one();
        executor
            .gone
            .run_until_cancelled(async {
                let permit = self.search_permit().await;
                tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    search()
                })
                .await
                .expect("schedule search completed")
            })
            .await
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
