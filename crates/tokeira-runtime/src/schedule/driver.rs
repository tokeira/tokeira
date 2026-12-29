//! Which schedules this node drives, and when.
//!
//! - **Look.** Once a second a node asks the store for schedules that are due, and claims
//!   them. A schedule that a node holds isn't due. The same look finds the requests that
//!   other nodes have accepted for the schedules this one holds. Both go through an index,
//!   so a look costs the same however many schedules there are.
//! - **Hold.** Each claimed schedule has a task of its own for as long as this node drives
//!   it, and a second one that renews the lease. Nothing the first one waits for, be it a
//!   search, a permit or a start, can delay a renewal.
//! - **Pass.** The task reads the schedule, does what is due, stores the outcome, and
//!   decides how to rest ([`super::pass`]). A schedule with nothing to do for five seconds
//!   is given up, and the store says when it is due again. This node then keeps nothing.
//! - **Stop.** A lease that ends stops its task wherever it is. What the task had decided
//!   is in the store, and what it hadn't stored never happened, except for a send whose
//!   outcome wasn't recorded. The next owner sends that again with the same request ID.
//!
//! The times of a schedule are compared with the store's clock alone, which every node
//! sees alike. This node only measures how long to wait, on its monotonic clock.

use std::{
    sync::{Arc, Mutex},
    time::Duration as StdDuration,
};

use anyhow::Result;
use time::OffsetDateTime;
use tokeira_storage::{
    LeaseClaim, RecordWrite, RunRepository,
    schedule::{
        SCHEDULE_DUE_PER_BUCKET, ScheduleHandover, ScheduleListing, ScheduleLoad, ScheduleName,
        ScheduleRecord, StoredSchedule, UnreadableSchedule,
    },
};
use tokio::{
    sync::{Notify, OwnedSemaphorePermit},
    task::JoinHandle,
    time::{Instant, sleep, sleep_until, timeout},
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{
    ScheduleEntry, ScheduleStore, WorkflowExecution, encode_token, load_chain_latest_run,
    pass::Rest,
    store::paused_after,
    stored::{entry_of, listing_of, record_of, token_of},
};
use crate::{
    TokeiraRuntime,
    record_lease::{HeldLease, answer},
};

/// How many schedules a node reads, decides or writes at once. What waits for a start or
/// for time doesn't count.
pub(super) const WORK_AT_ONCE: usize = 32;

/// How often a schedule that waits for a run looks whether it is closed. A close on this
/// node is heard of sooner.
const RUN_POLL: StdDuration = StdDuration::from_secs(1);

/// The pause after the store failed a pass.
const STORE_RETRY: StdDuration = StdDuration::from_secs(1);

/// How long a stopping node tries to give up one lease. Without that, another node goes on
/// when the lease lapses.
const RELEASE_LIMIT: StdDuration = StdDuration::from_secs(5);

/// How often a commit starts again after a request changed the row under it. A pass that
/// loses this often begins again from the store.
const COMMIT_TRIES: usize = 10;

/// The longest wait without a look at the schedule. A wait is measured in time that stops
/// while a machine sleeps.
pub(super) const LONGEST_WAIT: StdDuration = StdDuration::from_secs(600);

/// A schedule that this node drives.
#[derive(Debug)]
pub(super) struct Held {
    pub(super) name: ScheduleName,
    pub(super) key: Uuid,
    pub(super) lease: HeldLease,
    state: Mutex<HeldState>,
    wake: Notify,
}

#[derive(Debug, Default)]
struct HeldState {
    /// Whether the schedule has a request that no read or commit since then has seen.
    told: bool,
    /// Whether the schedule only waits, and so isn't counted as being worked.
    resting: bool,
}

impl Held {
    fn state(&self) -> std::sync::MutexGuard<'_, HeldState> {
        self.state.lock().expect("held schedule")
    }

    /// Say that the schedule has accepted a request.
    pub(super) fn tell(&self, store: &ScheduleStore) {
        self.state().told = true;
        self.resume(store);
        self.wake.notify_one();
    }

    /// Wait until the schedule has a request that no read or commit since then has seen.
    pub(super) async fn asked(&self) {
        while !self.state().told {
            self.wake.notified().await;
        }
    }

    /// Have the schedule looked at again, if it only waits.
    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn nudge(&self, store: &ScheduleStore) {
        self.resume(store);
        self.wake.notify_one();
    }

    /// Count the schedule as being worked, from whichever comes first: the request that
    /// ends its rest, or the end of the rest itself.
    fn resume(&self, store: &ScheduleStore) {
        if std::mem::take(&mut self.state().resting) {
            store.at_work.send_modify(|count| *count += 1);
        }
    }

    /// Begin to wait, unless a request has come.
    fn rest<'a>(&'a self, store: &'a ScheduleStore) -> Option<Resting<'a>> {
        let mut state = self.state();
        if state.told {
            return None;
        }
        state.resting = true;
        store.at_work.send_modify(|count| *count -= 1);
        Some(Resting { held: self, store })
    }

    /// Called before each read and each commit, so that a request which comes after it is
    /// found by the next look, and one before it is part of what is read.
    fn listen(&self) {
        self.state().told = false;
    }
}

/// Ends a rest when it is dropped.
struct Resting<'a> {
    held: &'a Held,
    store: &'a ScheduleStore,
}

impl Drop for Resting<'_> {
    fn drop(&mut self) {
        self.held.resume(self.store);
    }
}

/// Why a pass can't go on.
#[derive(Debug)]
pub(super) enum Interrupted {
    /// The lease or the schedule is gone.
    Lost,
    /// The store failed. Whether the last write was made is open, so only a new read tells
    /// where the schedule stands.
    Store(anyhow::Error),
}

/// A schedule as the driving node works on it: what the store had last, and beside it the
/// private copy that a pass changes.
#[derive(Debug)]
pub(super) struct Draft {
    pub(super) entry: ScheduleEntry,
    /// The five times that a list shows.
    pub(super) listed_times: Vec<OffsetDateTime>,
    pub(super) stored: StoredSchedule,
    /// Since when the schedule had been due, if a look of this node found it so and this is
    /// what its claim read.
    pub(super) due_since: Option<OffsetDateTime>,
    /// When `stored.head.store_time` was asked for.
    read_at: Instant,
    /// One of the [`WORK_AT_ONCE`] permits, from the read until the pass first waits for
    /// something else. Never wait for another one while this is held.
    pub(super) permit: Option<OwnedSemaphorePermit>,
}

impl Draft {
    fn new(
        stored: StoredSchedule,
        read_at: Instant,
        store: &ScheduleStore,
        permit: OwnedSemaphorePermit,
    ) -> Self {
        let entry = entry_of(&stored, store.known(&stored));
        Self {
            listed_times: stored.listing.future_action_times.clone(),
            entry,
            stored,
            due_since: None,
            read_at,
            permit: Some(permit),
        }
    }

    /// The time up to which a pass works. The clock of the store can be set back, and no
    /// time may run twice (`run`, `service/worker/scheduler/workflow.go:300-306 @ v1.32.0`).
    pub(super) fn cutoff(&self) -> OffsetDateTime {
        let store_time = self.stored.head.store_time;
        store_time.max(self.entry.info.last_processed)
    }

    /// The store's time now, as far as this node can tell.
    pub(super) fn store_now(&self) -> OffsetDateTime {
        self.stored
            .head
            .store_time
            .saturating_add(self.read_at.elapsed().try_into().unwrap_or_default())
    }

    /// When this node's clock will have reached the store's time `at`.
    pub(super) fn instant_of(&self, at: OffsetDateTime) -> Instant {
        let wait = (at - self.stored.head.store_time).try_into();
        self.read_at + wait.unwrap_or(StdDuration::ZERO).min(LONGEST_WAIT)
    }

    /// Whether requests wait that this draft hasn't applied.
    pub(super) fn has_requests(&self) -> bool {
        !self.stored.inbox.is_empty(&self.entry.info.applied)
    }

    /// What the store should have now.
    fn documents(&self) -> (ScheduleRecord, ScheduleListing) {
        let before = &self.stored;
        let record = record_of(&self.entry, Some(&before.record));
        let same = before.record.updates == record.updates
            && before.record.definition.state.notes == record.definition.state.notes;
        let mut listing = listing_of(
            &self.entry,
            &record,
            same.then_some(&before.listing),
            self.listed_times.clone(),
        );
        listing.paused = paused_after(&before.inbox).unwrap_or(listing.paused);
        (record, listing)
    }

    /// Take in what requests did to the row since it was read. They write only the
    /// inbox, the pause a list shows and the token, so everything else is still this
    /// node's.
    fn rebase(&mut self, now: StoredSchedule, read_at: Instant) {
        // The token in the row counts the changes that requests made. Those that this pass
        // made since its last commit come on top.
        let made = token_of(&self.entry.conflict_token) - self.stored.head.conflict_token;
        self.stored.head = now.head;
        self.stored.inbox = now.inbox;
        self.stored.inbox.remove_applied(&self.entry.info.applied);
        self.read_at = read_at;
        self.set_token(self.stored.head.conflict_token + made);
    }

    fn set_token(&mut self, token: i64) {
        self.entry.conflict_token = encode_token(u64::try_from(token).unwrap_or(0));
    }
}

/// Ends the count of a schedule as being worked when it is dropped.
pub(super) struct AtWork<'a>(pub(super) &'a ScheduleStore);

impl Drop for AtWork<'_> {
    fn drop(&mut self) {
        self.0.at_work.send_modify(|count| *count -= 1);
    }
}

/// Lets go of a schedule however its task ends, a panic included. Otherwise the renewals
/// would go on, and no node would drive it.
struct LetGo<'a> {
    store: &'a ScheduleStore,
    held: &'a Arc<Held>,
}

impl Drop for LetGo<'_> {
    fn drop(&mut self) {
        self.held.lease.end();
        let mut all = self.store.held.lock().expect("held schedules");
        if all
            .get(&self.held.key)
            .is_some_and(|held| Arc::ptr_eq(held, self.held))
        {
            all.remove(&self.held.key);
        }
    }
}

/// Drive the schedules that are due until `cancel`.
///
/// Then no more are claimed, whatever is being sent is abandoned, and every lease is given
/// up with its schedule due at once, so that another node goes on within a second. What was
/// accepted, decided or sent is in the store. The caller bounds how long it waits for that.
///
/// A store has one driver at a time. After cancelling one, await its handle before starting
/// the next.
pub fn run_schedule_engine<R>(
    store: Arc<ScheduleStore>,
    runtime: Arc<TokeiraRuntime<R>>,
    config: ScheduleEngineConfig,
    cancel: CancellationToken,
) -> JoinHandle<()>
where
    R: RunRepository + 'static,
{
    store.resume();
    let owner = store.owner.clone();
    owner.spawn(async move {
        let mut ticker = tokio::time::interval(config.tick_interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let looks = async {
            let mut failed = false;
            loop {
                ticker.tick().await;
                let looked = store.look(&runtime).await;
                if let Err(error) = &looked
                    && !failed
                {
                    let error = format!("{error:#}");
                    tracing::warn!(error, "the look for due schedules failed and is repeated");
                }
                failed = looked.is_err();
            }
        };
        let _ = cancel.run_until_cancelled(looks).await;
        store.stop().await;
    })
}

/// How the driver of schedules runs.
#[derive(Clone, Debug)]
pub struct ScheduleEngineConfig {
    /// The time between two looks for due schedules.
    pub tick_interval: StdDuration,
}

impl Default for ScheduleEngineConfig {
    fn default() -> Self {
        Self {
            tick_interval: StdDuration::from_secs(1),
        }
    }
}

impl ScheduleStore {
    /// Claim the schedules that are due. Returns once each has been claimed or left.
    ///
    /// What is left of a deleted schedule comes due as well, in the same order, and its claim
    /// removes it. Many of them must not hold up the schedules behind them, so the look goes
    /// on past them at once.
    pub(super) async fn look<R: RunRepository + 'static>(
        self: &Arc<Self>,
        runtime: &Arc<TokeiraRuntime<R>>,
    ) -> Result<()> {
        loop {
            let mut claims = Vec::new();
            let look = answer(self.repository.due_schedules(&self.node)).await?;
            let mut due = look.found;
            self.leave_offered(&mut due);
            for found in due {
                if let Some(held) = self.held(found.key) {
                    held.tell(self);
                    continue;
                }
                let permit = self.work_permit().await;
                let (store, runtime) = (Arc::clone(self), Arc::clone(runtime));
                // Not part of this look, so that a stop can't leave a claim that nobody
                // knows of.
                let (name, due_since) = (found.name, found.due_since);
                claims.push(self.spawn(async move {
                    let claim = store.claim(&runtime, name, due_since, permit);
                    claim.await
                }));
            }
            // A full bucket may have more. The next read finds it, now that these are out of
            // its way.
            let full = claims.len() >= SCHEDULE_DUE_PER_BUCKET;
            let mut moved = false;
            for claim in claims {
                moved |= claim.await.unwrap_or(false);
            }
            if !(full && moved) {
                return Ok(());
            }
        }
    }

    /// Claim a schedule, which a look may have found due since `due_since`. Tells whether this
    /// has taken it out of the way of the ones behind it.
    async fn claim<R: RunRepository + 'static>(
        self: &Arc<Self>,
        runtime: &Arc<TokeiraRuntime<R>>,
        name: ScheduleName,
        due_since: Option<OffsetDateTime>,
        permit: OwnedSemaphorePermit,
    ) -> bool {
        let claim = async || {
            let sent = Instant::now();
            let claim = self.repository.claim_schedule(&name, &self.node);
            (sent, answer(claim).await)
        };
        let (mut sent, mut claimed) = claim().await;
        // The claim may have been made and only its answer lost. The row then names this node
        // for the length of a lease, and no look finds it. A node may claim its own lease
        // again, so ask once more. If that fails too, the lease lapses.
        if (claimed.as_ref()).is_err_and(|error| !error.is::<UnreadableSchedule>()) {
            (sent, claimed) = claim().await;
        }
        match claimed {
            Ok(RecordWrite::Applied(schedule)) => {
                let claim = LeaseClaim {
                    owner: self.node.clone(),
                    epoch: schedule.head.lease.epoch,
                };
                let key = schedule.head.key;
                let mut draft = Draft::new(schedule, sent, self, permit);
                draft.due_since = due_since;
                self.drive(runtime, name, key, claim, sent, Some(draft));
                true
            }
            // It was deleted, and now nothing is left of it.
            Ok(RecordWrite::NotFound) => true,
            // Another node was faster, and goes on to what is behind it.
            Ok(RecordWrite::Conflict) => false,
            // One that can't be read, as after a downgrade, is in nobody's way: the claim has
            // put it off for a minute.
            Err(error) => {
                let unreadable = error.is::<UnreadableSchedule>();
                let error = format!("{error:#}");
                let schedule_id = name.schedule_id;
                tracing::warn!(error, schedule_id, "a due schedule could not be claimed");
                // The next look finds what was behind it.
                unreadable
            }
        }
    }

    /// Drive a schedule that a request of this node has claimed with a write sent at `sent`.
    ///
    /// Without a `claim` the write failed. It may have been made all the same, and then this
    /// node holds a schedule that it doesn't drive. The client's next try changes nothing and
    /// so claims nothing, so ask here.
    pub(super) fn hold<R: RunRepository + 'static>(
        self: &Arc<Self>,
        runtime: &Arc<TokeiraRuntime<R>>,
        name: ScheduleName,
        key: Uuid,
        claim: Option<LeaseClaim>,
        sent: Instant,
    ) {
        if let Some(claim) = claim {
            self.drive(runtime, name, key, claim, sent, None);
            return;
        }
        // Another claim would end what this node is doing for the schedule. A create that
        // failed can have met one with another key.
        let held = (self.held.lock().expect("held schedules").values())
            .find(|held| held.name == name)
            .cloned();
        if let Some(held) = held {
            held.tell(self);
            return;
        }
        // While the store fails every request, they must not queue up here. A schedule that
        // is left out waits until its lease lapses.
        let Ok(permit) = Arc::clone(&self.work_permits).try_acquire_owned() else {
            return;
        };
        self.at_work.send_modify(|count| *count += 1);
        let (store, runtime) = (Arc::clone(self), Arc::clone(runtime));
        let _claim = self.spawn(async move {
            let _at_work = AtWork(&store);
            store.claim(&runtime, name, None, permit).await;
        });
    }

    fn drive<R: RunRepository + 'static>(
        self: &Arc<Self>,
        runtime: &Arc<TokeiraRuntime<R>>,
        name: ScheduleName,
        key: Uuid,
        claim: LeaseClaim,
        sent: Instant,
        draft: Option<Draft>,
    ) {
        let held = Arc::new(Held {
            name,
            key,
            lease: HeldLease::new(claim, sent),
            state: Mutex::default(),
            wake: Notify::new(),
        });
        // A claim raises the epoch, so this node's earlier hold can store nothing more.
        let before = (self.held.lock().expect("held schedules")).insert(key, Arc::clone(&held));
        if let Some(before) = before {
            before.lease.end();
        }
        let (store, renewed) = (Arc::clone(self), Arc::clone(&held));
        let _renewals = self.spawn(async move {
            let renew = || async {
                let claim = renewed.lease.claim();
                let renewal = store.repository.renew_schedule(&renewed.name, key, claim);
                let renewal = renewal.await?;
                // With more requests than a look returns, this one can be behind the others.
                if let RecordWrite::Applied(head) = &renewal
                    && head.asked_at.is_some()
                {
                    renewed.tell(&store);
                }
                Ok(renewal)
            };
            renewed.lease.keep(renew).await;
        });
        let (store, runtime) = (Arc::clone(self), Arc::clone(runtime));
        // Counted before the task runs, so that nobody takes the store to be at rest.
        self.at_work.send_modify(|count| *count += 1);
        let _passes = self.spawn(async move {
            let _at_work = AtWork(&store);
            let _let_go = LetGo {
                store: &store,
                held: &held,
            };
            let stop = store.stop_token();
            let release = tokio::select! {
                biased;
                () = stop.cancelled() => true,
                () = held.lease.ended() => false,
                release = store.passes(&runtime, &held, draft) => release,
            };
            if release {
                store.release(&held).await;
            }
        });
    }

    /// Work a schedule until this node gives it up. Returns whether it still has the lease.
    async fn passes<R: RunRepository + 'static>(
        self: &Arc<Self>,
        runtime: &Arc<TokeiraRuntime<R>>,
        held: &Arc<Held>,
        mut draft: Option<Draft>,
    ) -> bool {
        let mut failed = false;
        let mut closed = false;
        loop {
            // On the heap, so that the many schedules that only wait have no room for a pass in
            // their tasks.
            let pass = Box::pin(async {
                let draft = match draft.take() {
                    Some(draft) => draft,
                    None => self.read(held).await?,
                };
                self.pass(runtime, held, draft, closed).await
            });
            match pass.await {
                Ok(Rest::Again) => closed = false,
                Ok(Rest::Wait { until, run }) => {
                    closed = self.wait(runtime, held, until, run).await;
                }
                Ok(Rest::Done) | Err(Interrupted::Lost) => return false,
                Err(Interrupted::Store(error)) if error.is::<UnreadableSchedule>() => {
                    // Whatever wrote it can read it. This node would only fail again.
                    let error = format!("{error:#}");
                    let schedule_id = &held.name.schedule_id;
                    tracing::warn!(error, schedule_id, "a held schedule can't be read any more");
                    return true;
                }
                Err(Interrupted::Store(error)) => {
                    if !failed {
                        let error = format!("{error:#}");
                        let schedule_id = &held.name.schedule_id;
                        tracing::warn!(error, schedule_id, "the store failed a schedule's pass");
                    }
                    failed = true;
                    sleep(STORE_RETRY).await;
                    continue;
                }
            }
            failed = false;
        }
    }

    /// Wait until the schedule needs another pass. Returns whether that is because `run` has
    /// closed.
    async fn wait<R: RunRepository + 'static>(
        &self,
        runtime: &TokeiraRuntime<R>,
        held: &Held,
        until: Instant,
        run: Option<WorkflowExecution>,
    ) -> bool {
        loop {
            // Listen before reading. A close before this shows in the read, and one after it
            // is heard of.
            let watch = run
                .as_ref()
                .map(|run| (run, runtime.schedule_watchers.watch(run)));
            if let Some((run, _)) = &watch {
                // Neither a failed read nor a reserved successor says that it has closed.
                let state = load_chain_latest_run(runtime, run).await;
                if state.is_ok_and(|state| state.is_none_or(|state| !state.status.is_open())) {
                    return true;
                }
            }
            let Some(_resting) = held.rest(self) else {
                return false;
            };
            tokio::select! {
                biased;
                () = held.wake.notified() => return false,
                () = sleep_until(until) => return false,
                () = closed_or_polled(watch.as_ref().map(|(_, watch)| watch)) => {}
            }
        }
    }

    /// The permit that `draft` still has from its read, or a new one.
    pub(super) async fn work(&self, draft: &mut Draft) -> OwnedSemaphorePermit {
        match draft.permit.take() {
            Some(permit) => permit,
            None => self.work_permit().await,
        }
    }

    async fn work_permit(&self) -> OwnedSemaphorePermit {
        Arc::clone(&self.work_permits)
            .acquire_owned()
            .await
            .expect("the store never closes its work permits")
    }

    /// Read a schedule that this node holds.
    async fn read(&self, held: &Held) -> Result<Draft, Interrupted> {
        let permit = self.work_permit().await;
        held.listen();
        let (schedule, read_at) = self.read_row(held).await?;
        Ok(Draft::new(schedule, read_at, self, permit))
    }

    async fn read_row(&self, held: &Held) -> Result<(StoredSchedule, Instant), Interrupted> {
        let read_at = Instant::now();
        let load = answer(self.repository.load_schedule(&held.name)).await;
        let ScheduleLoad::Found(schedule) = load.map_err(Interrupted::Store)? else {
            return Err(Interrupted::Lost);
        };
        let head = &schedule.head;
        // A schedule created again under the ID has another key, and its times and its
        // token can be the same.
        let ours =
            head.key == held.key && head.lease.is_held_by(held.lease.claim(), head.store_time);
        ours.then_some((*schedule, read_at))
            .ok_or(Interrupted::Lost)
    }

    /// Store what a pass has done so far. `Keep` writes nothing if nothing has changed.
    ///
    /// Requests may have changed the row meanwhile. What they asked for is then added to the
    /// draft's inbox, and the lease is kept even if it was to be given up, because there is
    /// more to do. Returns whether the lease was given up.
    pub(super) async fn commit(
        &self,
        held: &Held,
        draft: &mut Draft,
        mut handover: ScheduleHandover,
    ) -> Result<bool, Interrupted> {
        let _work = self.work(draft).await;
        for _ in 0..COMMIT_TRIES {
            let (record, listing) = draft.documents();
            let same = record == draft.stored.record && listing == draft.stored.listing;
            if same && handover == ScheduleHandover::Keep {
                return Ok(false);
            }
            let mut next = StoredSchedule {
                name: held.name.clone(),
                head: draft.stored.head.clone(),
                record,
                inbox: draft.stored.inbox.clone(),
                listing,
            };
            next.head.conflict_token = token_of(&draft.entry.conflict_token);
            held.listen();
            let sent = Instant::now();
            let commit = self
                .repository
                .commit_schedule(&next, held.lease.claim(), handover);
            match answer(commit).await.map_err(Interrupted::Store)? {
                RecordWrite::Applied(head) => {
                    next.head = head;
                    draft.stored = next;
                    draft.read_at = sent;
                    self.keep_known(held.key, &draft.entry);
                    let released = handover != ScheduleHandover::Keep;
                    if !released {
                        held.lease.confirm(sent);
                    }
                    return Ok(released);
                }
                RecordWrite::NotFound => return Err(Interrupted::Lost),
                RecordWrite::Conflict => {
                    let (now, read_at) = self.read_row(held).await?;
                    draft.rebase(now, read_at);
                    if draft.has_requests() {
                        handover = ScheduleHandover::Keep;
                    }
                }
            }
        }
        Err(Interrupted::Store(anyhow::anyhow!(
            "the schedule kept changing while a pass was being stored"
        )))
    }

    /// Give the lease up with the schedule due at once.
    async fn release(&self, held: &Held) {
        let release = async {
            let _work = self.work_permit().await;
            let claim = held.lease.claim();
            let release = self
                .repository
                .release_schedule(&held.name, held.key, claim);
            release.await
        };
        let error = match timeout(RELEASE_LIMIT, release).await {
            Ok(Ok(_)) => return,
            Ok(Err(error)) => error,
            Err(elapsed) => elapsed.into(),
        };
        tracing::warn!(
            error = format!("{error:#}"),
            schedule_id = %held.name.schedule_id,
            "a schedule's lease could not be given up, and lapses by itself"
        );
    }

    /// Have every schedule that waits here looked at again, claim what is due, and wait until
    /// none is being worked. This stands in for a driver's look in a fixture that moves the
    /// clock itself. A node that drives nothing by itself then gives all of them up.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn run_due<R: RunRepository + 'static>(
        self: &Arc<Self>,
        runtime: &Arc<TokeiraRuntime<R>>,
    ) -> Result<()> {
        self.resume();
        self.settle().await;
        for held in self.held.lock().expect("held schedules").values() {
            held.nudge(self);
        }
        // A clock moved by more than a lease has ended the leases too. Each schedule finds
        // that out by itself, and only then can the look claim it again.
        self.settle().await;
        self.look(runtime).await?;
        self.settle().await;
        if !self.drives {
            self.stop().await;
        }
        Ok(())
    }

    /// Wait until every schedule this node holds only waits.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn settle(&self) {
        let mut at_work = self.at_work.subscribe();
        let _ = at_work.wait_for(|count| *count == 0).await;
    }
}

async fn closed_or_polled(watch: Option<&super::watcher::Watch>) {
    let Some(watch) = watch else {
        return std::future::pending().await;
    };
    // Whether the chain has closed, the next read tells.
    let _ = timeout(RUN_POLL, watch.closed()).await;
}
