//! One pass over a schedule: what is due, what that decides, and how the schedule rests
//! afterwards.
//!
//! A pass works on a private copy of the stored schedule, up to the time at which the store
//! was read. Its order is that of one wake of v1.32.0's scheduler
//! (`service/worker/scheduler/workflow.go:305-388 @ v1.32.0`), with the steps at which a
//! crash must lose nothing:
//!
//! 1. Finish what an earlier pass decided and may have sent.
//! 2. Take the time that has passed, then the inbox, and decide.
//! 3. Commit the decision. The starts are now in the record with their IDs, and the inbox
//!    no longer has what was applied.
//! 4. Send ([`super::in_flight`]), and commit the outcomes as they gather.
//! 5. Find the next time, and commit it with the lease given up, or keep the lease and wait.
//!
//! A crash before step 3 leaves everything to the next pass. After it, the next pass sends
//! the same requests again.

use std::{collections::VecDeque, future::Future, pin::pin, time::Duration as StdDuration};

use time::{Duration, OffsetDateTime};
use tokeira_kernel::deadline_after;
use tokeira_storage::{
    RecordWrite, RunRepository,
    schedule::{AppliedChanges, ScheduleHandover, ScheduleInbox, ScheduleReplacement},
};
use tokeira_types::IdentitySource;
use tokio::time::{Instant, sleep, sleep_until};

use super::{
    BackfillRequest, BufferedAction, Limits, Matches, Occurrence, OverlapPolicy,
    SCHEDULE_LIST_ACTION_COUNT, SCHEDULE_RETENTION, ScheduleEntry, SchedulePatch, ScheduleStore,
    Wake, Wakeup, WorkflowExecution,
    driver::{Draft, Held, Interrupted, LONGEST_WAIT},
    in_flight::{DecidedStop, StartOutcome, claim_starts, new_request_id},
    increment_token, log_removed, refresh_schedule, schedule_last_event, search,
    stored::{adds_jitter, brings_unknown_zone, definition_of},
    turns::Clocks,
};
use crate::{TokeiraRuntime, record_lease::answer};

// The default workflow caps both queues independently. A backfill may
// begin below half capacity and spends at most ten starts per wake
// (service/worker/scheduler/workflow.go:212-213,489-495,847-870,1354-1367 @ v1.32.0).
pub(super) const BUFFER_LIMIT: usize = 1_000;
const BACKFILL_LIMIT: usize = 10;

/// A schedule whose first range resolves to AllowAll goes on with it this long after the
/// last pass (`service/worker/scheduler/workflow.go:798-800, 874-877 @ v1.32.0`).
const BACKFILL_PAUSE: Duration = Duration::SECOND;

/// A schedule with something to do sooner than this stays with its node. To give the lease
/// up and to take it again are a write each.
const KEEP_FOR: Duration = Duration::seconds(5);

/// How long the outcome of a start may stay unsaved while others are being sent. A crash
/// sends every start again whose outcome isn't stored. Each finds its own run, but that
/// takes a read for each.
const UNSAVED_FOR: StdDuration = StdDuration::from_secs(1);

/// How often a schedule whose next time is still being searched for looks whether that
/// time has come. The search can wait long for its turn, and a time may not.
const DUE_POLL: StdDuration = StdDuration::from_secs(1);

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

/// How a pass leaves its schedule.
#[derive(Debug)]
pub(super) enum Rest {
    /// Begin another pass at once.
    Again,
    /// Keep the lease, and begin another pass at `until` or when `run` has closed.
    Wait {
        until: Instant,
        run: Option<WorkflowExecution>,
    },
    /// The lease is given up, or the schedule is gone.
    Done,
}

/// When a schedule has something to do next, if no request comes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum NextWake {
    At(OffsetDateTime),
    /// It has nothing to do any more, and is removed then.
    Expires(OffsetDateTime),
    Never,
    /// Only a search can tell.
    Unknown,
}

impl NextWake {
    pub(super) fn time(self) -> Option<OffsetDateTime> {
        match self {
            Self::At(time) | Self::Expires(time) => Some(time),
            Self::Never | Self::Unknown => None,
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

    /// Whether something was decided that has no outcome yet.
    pub(super) fn has_decided(&self) -> bool {
        !self.info.starting.is_empty() || self.info.stopping.is_some()
    }

    /// Apply everything in `inbox`, and note that.
    pub(super) fn apply_changes(&mut self, inbox: &ScheduleInbox, now: OffsetDateTime) {
        for trigger in inbox.triggers() {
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
                overlap_policy_override: trigger.overlap_policy.map(Into::into),
                manual: true,
            });
        }
        let AppliedChanges { dropped, .. } = self.info.applied;
        let room = BUFFER_LIMIT.saturating_sub(self.info.backfills.len());
        let over = inbox.backfills().count().saturating_sub(room) as u64;
        self.info.buffer_dropped += (inbox.dropped().saturating_sub(dropped) + over) as i64;
        for request in inbox.backfills().take(room) {
            let mut request = BackfillRequest::from(request);
            // The workflow asks strictly after start minus a millisecond.
            // Our search includes its lower bound. Convert only at receipt,
            // never on resumption or the tenth match would run twice
            // (service/worker/scheduler/workflow.go:479-495,578-589,857-870 @ v1.32.0).
            request.start_time = request
                .start_time
                .saturating_sub(Duration::MILLISECOND - Duration::NANOSECOND);
            self.info.backfills.push_back(request);
        }
        self.apply_definition(inbox, now);
        self.info.applied = inbox.applied();
    }

    /// Apply the update and the pause in `inbox`. The token has counted them since they
    /// were accepted.
    ///
    /// The order is the one in which they were accepted. An update replaces the whole state,
    /// so a pause before it leaves nothing, and the inbox shows only one that came after it.
    ///
    /// This differs from v1.32.0 on purpose. If one wake finds both, it applies the pause
    /// first. Then it drops an update that has a token, because the pause moved it, and one
    /// without a token undoes the pause
    /// (`service/worker/scheduler/workflow.go:995-999,1088-1099,1311-1316 @ v1.32.0`).
    /// Tokeira has told both clients that their request was accepted.
    pub(super) fn apply_definition(&mut self, inbox: &ScheduleInbox, now: OffsetDateTime) {
        if self.zone_is_unknown() && (inbox.replacement().is_some() || inbox.pause().is_some()) {
            self.pass_over_time(now);
        }
        if let Some(update) = inbox.replacement() {
            self.replace_definition(update, now);
        }
        if let Some(pause) = inbox.pause() {
            self.state.paused = pause.paused;
            self.state.notes.clone_from(&pause.note);
        }
    }

    /// Give this entry another definition. A search from now keeps equality at the new
    /// boundary but ignores earlier times from the replacement calendar
    /// (`service/worker/scheduler/workflow.go:325-335,715-720,995-1029 @ v1.32.0`).
    fn replace_definition(&mut self, update: &ScheduleReplacement, now: OffsetDateTime) {
        let (spec, action, policies, state) = definition_of(&update.definition);
        let same = spec == self.spec;
        (self.spec, self.action, self.policies, self.state) = (spec, action, policies, state);
        if let Some(attributes) = &update.search_attributes {
            self.search_attributes.clone_from(attributes);
        }
        if !same {
            // The local times of another spec are others.
            self.info.search.clocks = Clocks::default();
        }
        self.begin_definition(now);
        if !same {
            // None of them has had an action.
            self.was_idle_since(i64::MIN);
        }
        let (wakeup, matches) = self.window(now, Wake::Signal);
        self.info.search.wakeup = wakeup;
        self.info.search.last_tick = Some(now);
        matches.record(self);
        self.info.buffer_dropped += matches.dropped;
        self.admit(matches.times);
    }

    /// Start afresh with the definition this entry has just been given at `now`. Nothing
    /// that was found for the one before still holds.
    pub(super) fn begin_definition(&mut self, now: OffsetDateTime) {
        self.info.search.recompile();
        if let Some(time) = search::pending_at_update(self, now)
            && time.nominal > self.info.last_processed.max(self.info.create_time)
        {
            self.info.search.update_nominal = Some(time.nominal);
            self.info.search.wakeup = Wakeup::At(time);
        }
        self.info.updates += 1;
        self.info.update_time = Some(now);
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

    // Only timer and signal wakes own an elapsed interval. A delayed
    // timer can drain previously admitted starts even if another wake
    // already searched through its cutoff
    // (service/worker/scheduler/workflow.go:305-335,836-844 @ v1.32.0).
    pub(super) fn elapsed(&mut self, wake: Wake, now: OffsetDateTime) -> Vec<Occurrence> {
        if wake == Wake::Timer && self.allow_all_backfill() && !self.info.refresh_requested {
            // The range's pause is the only timer, and it hasn't ended. This pass can only
            // look whether a watched run has closed. It owns no elapsed range.
            return Vec::new();
        }
        let mut due = self.info.take_due(now);
        if wake == Wake::Timer && self.info.search.last_tick.is_some_and(|last| last >= now) {
            if self.info.refresh_requested {
                self.advance_processed(now, &mut Matches::default(), wake);
            }
            return due;
        }
        if self.zone_is_unknown() {
            // Leave the walk where it stands, for a node that can go on with it.
            return due;
        }
        let first = self.first_unwalked();
        let (wakeup, mut matches) = self.window(now, wake);
        self.info.search.wakeup = wakeup;
        self.advance_processed(now, &mut matches, wake);
        self.info.search.last_tick = Some(now);
        self.info.search.clocks.earlier = None;
        if self.skips_actions() {
            self.was_idle_since(first);
        }
        matches.record(self);
        due.extend(matches.times);
        due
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
    // order they will be sent. Commit the entry before sending any of
    // them. The result says whether an automatic start was left out, which
    // frees the slot it was chosen for.
    pub(super) fn decide(&mut self, identities: &dyn IdentitySource) -> bool {
        debug_assert!(!self.has_decided(), "the last decision is unfinished");
        if self.action.start_workflow.is_none() {
            // Without an action nothing can start. What was admitted is dropped, not kept for
            // an action that a later update brings, and counts neither as started nor as
            // skipped (service/worker/scheduler/workflow.go:1390-1394 @ v1.32.0).
            self.info.buffered_actions.clear();
            self.info.buffer_size = 0;
            return false;
        }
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

    /// When this schedule has something to do next.
    ///
    /// While a range that resolves to AllowAll is being worked, its pause replaces every
    /// other time. A paused schedule, and one that has used up its actions, sets no timer
    /// (`service/worker/scheduler/workflow.go:798-804 @ v1.32.0`). One that isn't paused
    /// and has no next time is removed [`SCHEDULE_RETENTION`] after its last event
    /// (`getRetentionExpiration`, `:1679-1691`). Buffered actions and running workflows hold
    /// nothing open, and a running workflow keeps running.
    ///
    /// v1.32.0 also removes a schedule that has no next time because its zone is unknown. Here
    /// a node of another release can know the zone, so it stays.
    pub(super) fn next_wake(&self) -> NextWake {
        if let Some(at) = self.info.backfill_wakeup {
            return NextWake::At(at);
        }
        let unknown = self.zone_is_unknown();
        let timer = if unknown || self.skips_actions() {
            None
        } else {
            match self.info.search.wakeup {
                Wakeup::At(time) => Some(time.scheduled),
                Wakeup::Exhausted | Wakeup::LimitExceeded => None,
                Wakeup::Unsearched | Wakeup::Ahead { .. } => return NextWake::Unknown,
            }
        };
        // Admitted by a change before their time.
        let admitted = self.info.due_before_change.front();
        let next = timer
            .into_iter()
            .chain(admitted.map(|time| time.scheduled))
            .min();
        match next {
            Some(at) => NextWake::At(at),
            None if unknown || self.state.paused => NextWake::Never,
            None => {
                let last = schedule_last_event(&self.info);
                NextWake::Expires(deadline_after(last, SCHEDULE_RETENTION))
            }
        }
    }

    /// Whether a time has come that a pass at `now` would start. This only walks the short
    /// stretch since the last pass, so it needs no turn on the blocking pool.
    fn comes_due(&self, now: OffsetDateTime) -> bool {
        !self.skips_actions()
            && !self.long_gap(now, Wake::Timer)
            && !self.window(now, Wake::Timer).1.times.is_empty()
    }

    /// Search for the next time from where the walk of the past ended. This may go to the
    /// last calendar year, so it runs on the blocking pool.
    pub(super) fn find_next(&mut self) {
        let (after, excluded) = match self.info.search.wakeup {
            Wakeup::Unsearched => (self.walked_to(), 0),
            Wakeup::Ahead {
                through, excluded, ..
            } => (through, excluded),
            Wakeup::At(_) | Wakeup::Exhausted | Wakeup::LimitExceeded => return,
        };
        let seed = self.jitter_seed();
        let turns = self.turns();
        let limits = Limits::current();
        let matches = search::look_ahead(&self.spec, after, &seed, limits, excluded, turns);
        self.info.search.wakeup = match matches.next {
            _ if matches.exceeded => Wakeup::LimitExceeded,
            Some(next) => Wakeup::At(next),
            None => Wakeup::Exhausted,
        };
        matches.record(self);
    }
}

impl ScheduleStore {
    /// Do what is due for a schedule that this node holds. `closed` says that the run it
    /// waited for has closed.
    pub(super) async fn pass<R: RunRepository + 'static>(
        &self,
        runtime: &TokeiraRuntime<R>,
        held: &Held,
        mut draft: Draft,
        closed: bool,
    ) -> Result<Rest, Interrupted> {
        // Finish an earlier decision before this wake changes the definition it was made
        // with, or makes another.
        if draft.entry.has_decided() {
            self.send_decided(runtime, held, &mut draft, false, true)
                .await?;
            self.commit(held, &mut draft, ScheduleHandover::Keep)
                .await?;
        }
        let now = draft.cutoff();
        if draft.zone_is_unknown() {
            // During an upgrade a node of the newer release can do everything that is due. It
            // claims the schedule at its next look, and until then nothing here changes.
            if !self.nobody_took(held.key, draft.due_since) {
                self.offer(held.key, draft.instant_of(now), now);
                let release = ScheduleHandover::Release { wake_at: Some(now) };
                let released = self.commit(held, &mut draft, release).await?;
                return Ok(if released { Rest::Done } else { Rest::Again });
            }
            draft.entry.warn_of_unknown_zone();
        } else {
            self.end_offer(held.key);
        }
        let asked = draft.has_requests();
        let paused_until = draft.entry.info.backfill_wakeup;
        let signal = asked || closed || paused_until.is_some_and(|at| at <= now);
        let waiting = draft.entry.info.buffered_actions.len();
        let next = draft.entry.next_wake();
        let early = next.time().map_or(next == NextWake::Never, |at| at > now);
        if early && !signal && waiting == 0 {
            // Nothing to do. Its last owner died while it was waiting, or this was a look at
            // the time zone data.
            return self.rest(held, draft, false, None).await;
        }

        let mut work = self.work(&mut draft).await;
        let entry = &mut draft.entry;
        let kind = if signal {
            entry.info.backfill_wakeup = None;
            Wake::Signal
        } else {
            Wake::Timer
        };
        let refresh = draft.stored.inbox.refresh_requested();
        entry.info.refresh_requested = refresh;
        // A waiting action arms the completion watcher. Its result
        // wakes the scheduler even when no timer fired
        // (service/worker/scheduler/workflow.go:836-844,879-884,1447-1458 @ v1.32.0).
        if waiting > 0 {
            entry.info.refresh_requested |= refresh_schedule(runtime, entry, true).await;
        }
        let woke = entry.info.refresh_requested;
        let due;
        if entry.long_gap(now, kind) {
            // After an outage every schedule has a long walk to make.
            // The permits stop them from filling the blocking pool.
            drop(work);
            (draft, due) = self
                .blocking_search(move || {
                    let due = draft.entry.elapsed(kind, now);
                    (draft, due)
                })
                .await;
            work = self.work(&mut draft).await;
        } else {
            due = entry.elapsed(kind, now);
        }
        let entry = &mut draft.entry;
        let backfill = signal
            || woke
            || !due.is_empty()
            || waiting > 0 && entry.info.running_workflows.is_empty();
        entry.admit(due);
        let inbox = &draft.stored.inbox;
        // Starts already buffered or about to enter from triggers
        // cannot leave until after backfills. At half capacity even
        // an empty range must wait, so no search permit is needed
        // (service/worker/scheduler/workflow.go:325-335,363-368,850-854 @ v1.32.0).
        let room = entry.info.buffered_actions.len() + inbox.triggers().count() < BUFFER_LIMIT / 2;
        let ranges = !entry.info.backfills.is_empty() || inbox.backfills().next().is_some();
        let process = backfill && room && ranges;
        if process || adds_jitter(inbox) {
            drop(work);
            draft = self
                .blocking_search(move || {
                    draft.apply_requests(now);
                    if process {
                        draft.entry.process_backfills();
                    }
                    draft
                })
                .await;
            work = self.work(&mut draft).await;
        } else {
            draft.apply_requests(now);
        }
        // Only a successful buffer insertion or a refresh signal sets
        // NeedRefresh. In particular an empty patch alone needs no
        // repository read. Check after any permit wait and before Skip
        // can discard a start behind an already finished workflow
        // (service/worker/scheduler/workflow.go:1031-1037,1354-1387 @ v1.32.0).
        let entry = &mut draft.entry;
        if entry.info.buffered_actions.len() > waiting || refresh {
            refresh_schedule(runtime, entry, false).await;
        }
        let again = entry.decide(runtime.identities().as_ref());
        if backfill {
            // Also set before anything is sent, or a node that dies while it sends would
            // leave a range that nobody goes on with.
            draft.pause_backfill();
        }
        if asked || draft.entry.has_decided() {
            draft.permit = Some(work);
            self.commit(held, &mut draft, ScheduleHandover::Keep)
                .await?;
        } else {
            drop(work);
        }
        let unsaved = self
            .send_decided(runtime, held, &mut draft, again, false)
            .await?;
        if backfill {
            draft.pause_backfill();
        }
        self.rest(held, draft, true, unsaved).await
    }

    /// Find out when the schedule has something to do next, store that, and give it up if
    /// it is far away. `worked` says that the times a list shows may have changed, and
    /// `unsaved` since when an outcome waits to be stored.
    async fn rest(
        &self,
        held: &Held,
        mut draft: Draft,
        worked: bool,
        mut unsaved: Option<Instant>,
    ) -> Result<Rest, Interrupted> {
        if draft.has_requests() {
            // They came during the pass.
            self.commit(held, &mut draft, ScheduleHandover::Keep)
                .await?;
            return Ok(Rest::Again);
        }
        let entry = &draft.entry;
        let known = entry.held_list_future_action_times(SCHEDULE_LIST_ACTION_COUNT);
        let unknown = entry.next_wake() == NextWake::Unknown;
        // A node without the zone leaves an empty list, and this look may be the last one for
        // a long time.
        let unlisted = worked || draft.listed_times.is_empty();
        if unknown || unlisted && known.is_none() {
            // The search has a copy, so that the schedule can go on while it waits its turn.
            let mut entry = entry.clone();
            draft.permit = None;
            let mut search = pin!(self.blocking_search(move || {
                if unknown {
                    entry.find_next();
                }
                let times = entry.list_future_action_times(SCHEDULE_LIST_ACTION_COUNT);
                (entry.info.search.wakeup, times)
            }));
            let found = loop {
                let save = unsaved.map_or_else(Instant::now, |since| since + UNSAVED_FOR);
                tokio::select! {
                    biased;
                    found = &mut search => break Some(found),
                    () = held.asked() => break None,
                    () = sleep_until(save), if unsaved.is_some() => {
                        self.commit(held, &mut draft, ScheduleHandover::Keep).await?;
                        unsaved = None;
                    }
                    () = sleep(DUE_POLL) => {
                        if draft.entry.comes_due(draft.store_now()) {
                            break None;
                        }
                    }
                }
            };
            let Some((wakeup, times)) = found else {
                // The next pass begins where this one ended, and searches again.
                self.commit(held, &mut draft, ScheduleHandover::Keep)
                    .await?;
                return Ok(Rest::Again);
            };
            draft.entry.info.search.wakeup = wakeup;
            draft.listed_times = times;
        } else if let Some(times) = known {
            draft.listed_times = times;
        }
        let now = draft.store_now();
        let next = draft.entry.next_wake();
        if let NextWake::Expires(at) = next
            && at <= now
        {
            return self.remove(held, &draft).await;
        }
        // Only the first run is watched, and only while a start waits
        // (service/worker/scheduler/workflow.go:836-844,1447-1458 @ v1.32.0). To watch it
        // takes the lease, which a node that knows the zone needs.
        let waits = !draft.entry.info.buffered_actions.is_empty() && !draft.entry.zone_is_unknown();
        let run = draft.entry.info.running_workflows.first();
        let run = run.filter(|_| waits).cloned();
        let soon = next.time().is_some_and(|at| at - now < KEEP_FOR);
        if run.is_none() && !soon {
            // A look that finds nothing changed ends here again, like any claim without a
            // reason, and moves nothing that a client can see.
            let look = draft.entry.next_look(next, now);
            let wake_at = look.into_iter().chain(next.time()).min();
            let release = ScheduleHandover::Release { wake_at };
            let released = self.commit(held, &mut draft, release).await?;
            return Ok(if released { Rest::Done } else { Rest::Again });
        }
        self.commit(held, &mut draft, ScheduleHandover::Keep)
            .await?;
        if draft.has_requests() || next.time().is_some_and(|at| at <= draft.store_now()) {
            return Ok(Rest::Again);
        }
        // Without a next time only the run or a request ends the wait.
        let until = next
            .time()
            .map_or_else(|| Instant::now() + LONGEST_WAIT, |at| draft.instant_of(at));
        Ok(Rest::Wait { until, run })
    }

    /// Remove a schedule that has had nothing to do for [`SCHEDULE_RETENTION`]. A request
    /// accepted meanwhile has changed its version, and then it stays.
    async fn remove(&self, held: &Held, draft: &Draft) -> Result<Rest, Interrupted> {
        let version = draft.stored.version();
        let removed = self.repository.delete_schedule(&held.name, Some(&version));
        match answer(removed).await.map_err(Interrupted::Store)? {
            RecordWrite::Applied(()) => {
                log_removed(&draft.entry);
                Ok(Rest::Done)
            }
            RecordWrite::NotFound => Ok(Rest::Done),
            RecordWrite::Conflict => Ok(Rest::Again),
        }
    }

    /// Send everything the schedule has decided, and decide again while a start that wasn't
    /// made leaves the slot free for a buffered one. Returns since when an outcome waits to
    /// be stored, if one does.
    ///
    /// `again` says that the last decision itself left out such a start, and `sent` that an
    /// earlier owner may have sent some of the list.
    ///
    /// Every attempt uses the definition, the last result and the last failure that the
    /// start was decided with. Requests accepted meanwhile wait in the inbox.
    async fn send_decided<R: RunRepository + 'static>(
        &self,
        runtime: &TokeiraRuntime<R>,
        held: &Held,
        draft: &mut Draft,
        mut again: bool,
        mut sent: bool,
    ) -> Result<Option<Instant>, Interrupted> {
        draft.permit = None;
        let mut unsaved = None;
        if !draft.entry.has_decided() && !again {
            return Ok(unsaved);
        }
        let definition = draft.entry.clone();
        loop {
            if let Some(stop) = draft.entry.info.stopping.clone() {
                let targets = draft.entry.info.running_workflows.clone();
                let send = self.send_stop(runtime, &held.lease, &definition, &stop, &targets);
                let sent = self.while_saving(held, draft, &mut unsaved, send).await?;
                sent.ok_or(Interrupted::Lost)?;
                // Neither outcome closes the run by itself. The start that
                // asked for this waits in the buffer until the watcher sees
                // the close, and a failed request is made again with the
                // next action (service/worker/scheduler/workflow.go:1656-1658,1674-1676 @ v1.32.0).
                draft.entry.info.stopping = None;
            } else if let Some(start) = draft.entry.info.starting.front().cloned() {
                tokio::task::consume_budget().await;
                let send = self.send_start(runtime, &held.lease, &definition, &start, sent);
                let outcome = self.while_saving(held, draft, &mut unsaved, send).await?;
                let outcome = outcome.ok_or(Interrupted::Lost)?;
                again |= matches!(outcome, StartOutcome::Refused);
                draft.entry.finish_start(&start, outcome);
            } else if again && !draft.entry.info.buffered_actions.is_empty() {
                // A refusal can free the slot for a buffered start, never
                // for a time already skipped. Retry before taking new signals
                // (service/worker/scheduler/workflow.go:363-368,1413-1430,1459 @ v1.32.0).
                again = draft.entry.decide(runtime.identities().as_ref());
                sent = false;
                self.commit(held, draft, ScheduleHandover::Keep).await?;
                unsaved = None;
                continue;
            } else {
                return Ok(unsaved);
            }
            let since = *unsaved.get_or_insert_with(Instant::now);
            if since.elapsed() >= UNSAVED_FOR {
                self.commit(held, draft, ScheduleHandover::Keep).await?;
                unsaved = None;
            }
        }
    }

    /// Wait for `work`, which can take an hour, and meanwhile store the outcomes that wait
    /// for it once they are [`UNSAVED_FOR`] old.
    async fn while_saving<T>(
        &self,
        held: &Held,
        draft: &mut Draft,
        unsaved: &mut Option<Instant>,
        work: impl Future<Output = T>,
    ) -> Result<T, Interrupted> {
        let mut work = pin!(work);
        let Some(since) = *unsaved else {
            return Ok(work.await);
        };
        tokio::select! {
            biased;
            done = &mut work => return Ok(done),
            () = sleep_until(since + UNSAVED_FOR) => {}
        }
        // A commit that is dropped half way leaves open whether it was made, so it goes on
        // to its end even if the work is faster.
        let commit = self.commit(held, draft, ScheduleHandover::Keep);
        let (committed, done) = tokio::join!(commit, work);
        committed?;
        *unsaved = None;
        Ok(done)
    }
}

impl Draft {
    /// Whether this node can't tell the times of the schedule, as it is or after the update
    /// that waits.
    fn zone_is_unknown(&self) -> bool {
        self.entry.zone_is_unknown() || brings_unknown_zone(&self.stored.inbox)
    }

    /// Apply what requests asked for, and take it out of the inbox.
    fn apply_requests(&mut self, now: OffsetDateTime) {
        self.entry.apply_changes(&self.stored.inbox, now);
        let applied = self.entry.info.applied;
        self.stored.inbox.remove_applied(&applied);
    }

    /// If the first range resolves to AllowAll, go on with it after [`BACKFILL_PAUSE`].
    fn pause_backfill(&mut self) {
        let at = self.store_now().saturating_add(BACKFILL_PAUSE);
        let goes_on = self.entry.allow_all_backfill();
        self.entry.info.backfill_wakeup = goes_on.then_some(at);
    }
}
