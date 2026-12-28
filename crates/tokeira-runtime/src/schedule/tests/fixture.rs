//! The schedules as most tests use them: over a repository in memory whose clock the test
//! sets, read and written without awaiting.
//!
//! A test about one computation begins with a schedule in a state that no request could
//! bring it to, so it writes the whole record. A test about the driver runs the real one, a
//! look at a time.

use std::{
    future::Future,
    ops::Deref,
    pin::pin,
    sync::Mutex,
    task::{Context, Poll, Waker},
};

use tokeira_clock::Clock;
use tokeira_projection::filter::{ScheduleFilter, compile_schedule_filter};
use tokeira_storage::{
    LeaseClaim, RecordWrite,
    schedule::{
        NewSchedule, ScheduleCreate, ScheduleHandover, ScheduleInbox, ScheduleLoad,
        ScheduleRepository, StoredSchedule,
    },
};
use tokio::{sync::OnceCell, task::JoinHandle};

use super::*;
use crate::{
    RuntimeShutdownHandle,
    schedule::{
        in_flight::{DecidedStart, new_request_id},
        store::{ScheduleStore as Schedules, name_of},
        stored::{entry_of, listing_of, record_of, replacement_of, token_of},
    },
};

pub(super) type ScheduleKey = (NamespaceId, ScheduleId);

/// The driver runs under this name.
const NODE: &str = "node";

/// Writes a schedule that no node drives.
const FIXTURE: &str = "fixture";

/// A clock that stands still between two calls of the test.
#[derive(Debug)]
struct SetClock(Mutex<OffsetDateTime>);

impl Clock for SetClock {
    fn now(&self) -> OffsetDateTime {
        *self.0.lock().expect("test clock")
    }
}

/// One node's schedules, with the repository and the clock behind them.
#[derive(Debug)]
pub(super) struct ScheduleStore {
    schedules: Arc<Schedules>,
    pub(super) repository: Arc<InMemoryStore>,
    clock: Arc<dyn Clock>,
    /// The same clock, if the test sets it.
    set: Option<Arc<SetClock>>,
    created: Mutex<Vec<ScheduleKey>>,
    /// For a test that has no runtime of its own.
    runtime: OnceCell<Arc<TokeiraRuntime<InMemoryStore>>>,
}

impl Deref for ScheduleStore {
    type Target = Arc<Schedules>;

    fn deref(&self) -> &Self::Target {
        &self.schedules
    }
}

/// The result of a call to the repository in memory, which never waits.
pub(super) fn now<T>(call: impl Future<Output = T>) -> T {
    // Tokio's budget would make a long loop of these calls wait for the scheduler.
    let call = pin!(tokio::task::unconstrained(call));
    match call.poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(result) => result,
        Poll::Pending => panic!("the call has to wait, so the test has to await it"),
    }
}

impl ScheduleStore {
    /// A store whose clock stands at the Unix epoch until a test moves it.
    pub(super) fn new() -> Self {
        Self::with_search_gate(Arc::default())
    }

    pub(super) fn with_search_gate(gate: Arc<SearchGate>) -> Self {
        let clock = Arc::new(SetClock(Mutex::new(OffsetDateTime::UNIX_EPOCH)));
        Self::build(clock.clone(), Some(clock), |schedules| {
            schedules.search_gate = gate;
        })
    }

    pub(super) fn with_search_gate_and_bound(gate: Arc<SearchGate>, bound: usize) -> Self {
        let clock = Arc::new(SetClock(Mutex::new(OffsetDateTime::UNIX_EPOCH)));
        Self::build(clock.clone(), Some(clock), |schedules| {
            schedules.search_gate = gate;
            schedules.search_permits = Arc::new(tokio::sync::Semaphore::new(bound));
        })
    }

    /// A store whose clock runs by itself, as the runtime's does.
    pub(super) fn with_clock(clock: Arc<dyn Clock>) -> Self {
        Self::with_clock_and_search_gate(clock, Arc::default())
    }

    pub(super) fn with_clock_and_search_gate(clock: Arc<dyn Clock>, gate: Arc<SearchGate>) -> Self {
        Self::build(clock, None, |schedules| schedules.search_gate = gate)
    }

    fn build(
        clock: Arc<dyn Clock>,
        set: Option<Arc<SetClock>>,
        edit: impl FnOnce(&mut Schedules),
    ) -> Self {
        let repository = Arc::new(InMemoryStore::default().with_clock(Arc::clone(&clock)));
        let tasks = RuntimeShutdownHandle::new();
        let mut schedules = Schedules::new(repository.clone(), NODE, true, tasks);
        edit(&mut schedules);
        Self {
            schedules: Arc::new(schedules),
            repository,
            clock,
            set,
            created: Mutex::default(),
            runtime: OnceCell::new(),
        }
    }

    pub(super) fn time(&self) -> OffsetDateTime {
        self.clock.now()
    }

    /// Set the clock, or check that it already shows `now`.
    pub(super) fn set_time(&self, now: OffsetDateTime) {
        match &self.set {
            Some(clock) => *clock.0.lock().expect("test clock") = now,
            None => assert_eq!(self.time(), now),
        }
    }

    /// Whether any schedule is being worked.
    pub(super) fn busy(&self) -> bool {
        *self.at_work.borrow() > 0
    }

    pub(super) fn load(&self, key: &ScheduleKey) -> Result<StoredSchedule, ScheduleError> {
        let name = name_of(key.0, &key.1);
        match now(self.repository.load_schedule(&name)).expect("load") {
            ScheduleLoad::Found(schedule) => Ok(*schedule),
            ScheduleLoad::Deleted(_) | ScheduleLoad::NotFound => Err(ScheduleError::NotFound),
        }
    }

    /// Whether the schedule has accepted something that no pass has taken yet.
    pub(super) fn has_requests(&self, key: &ScheduleKey) -> bool {
        let schedule = self.load(key).expect("schedule");
        !schedule.inbox.is_empty(&schedule.record.applied)
    }

    /// Store `entry` as it is, with everything a request couldn't set.
    pub(super) fn create(&self, mut entry: ScheduleEntry) -> Result<Vec<u8>, ScheduleError> {
        entry.conflict_token = encode_token(1);
        let key = keys(&entry);
        let record = record_of(&entry, None);
        let new = NewSchedule {
            name: name_of(key.0, &key.1),
            key: Uuid::new_v4(),
            conflict_token: 1,
            listing: listing_of(&entry, &record, None, Vec::new()),
            record,
            inbox: ScheduleInbox::new(""),
        };
        match now(self.repository.create_schedule(&new, None)).expect("create") {
            ScheduleCreate::Created { .. } => {}
            ScheduleCreate::Exists { .. } => return Err(ScheduleError::AlreadyExists),
        }
        // The store gives a new schedule its own times.
        self.edit(&key, |stored| {
            *stored = entry;
            Ok(())
        })?;
        let mut created = self.created.lock().expect("created schedules");
        if !created.contains(&key) {
            created.push(key);
        }
        Ok(encode_token(1))
    }

    /// Change the stored record, and have the schedule looked at.
    fn edit(
        &self,
        key: &ScheduleKey,
        edit: impl FnOnce(&mut ScheduleEntry) -> Result<(), ScheduleError>,
    ) -> Result<(), ScheduleError> {
        let at = Some(self.time());
        self.edit_and_wake(key, |_| at, edit)
    }

    /// Change the stored record under the lease of whoever drives the schedule, or else
    /// under one of its own that ends with a wake at `wake_at`.
    fn edit_and_wake(
        &self,
        key: &ScheduleKey,
        wake_at: impl FnOnce(Option<OffsetDateTime>) -> Option<OffsetDateTime>,
        edit: impl FnOnce(&mut ScheduleEntry) -> Result<(), ScheduleError>,
    ) -> Result<(), ScheduleError> {
        let mut stored = self.load(key)?;
        let mut entry = entry_of(&stored, self.known(&stored));
        edit(&mut entry)?;
        entry.info.buffer_size = entry.info.buffered_actions.len() as i64;
        let head = stored.head.clone();
        let held = self.held(head.key);
        let held = held.filter(|held| head.lease.is_held_by(held.lease.claim(), head.store_time));
        let (claim, handover) = if let Some(held) = held {
            (held.lease.claim().clone(), ScheduleHandover::Keep)
        } else {
            let claimed = now(self.repository.claim_schedule(&stored.name, FIXTURE));
            let RecordWrite::Applied(claimed) = claimed.expect("claim") else {
                panic!("another node drives {:?}", stored.name);
            };
            let claim = LeaseClaim {
                owner: FIXTURE.into(),
                epoch: claimed.head.lease.epoch,
            };
            let wake_at = wake_at(head.wake_at);
            (claim, ScheduleHandover::Release { wake_at })
        };
        stored.record = record_of(&entry, None);
        // No search, because a test may count them.
        let times = entry.held_list_future_action_times(SCHEDULE_LIST_ACTION_COUNT);
        stored.listing = listing_of(&entry, &stored.record, None, times.unwrap_or_default());
        stored.head.conflict_token = token_of(&entry.conflict_token);
        let commit = now(self.repository.commit_schedule(&stored, &claim, handover));
        assert!(matches!(commit.expect("commit"), RecordWrite::Applied(_)));
        Ok(())
    }

    pub(super) fn describe(
        &self,
        namespace_id: NamespaceId,
        schedule_id: &ScheduleId,
    ) -> Result<ScheduleEntry, ScheduleError> {
        now(self.schedules.describe(namespace_id, schedule_id))
    }

    /// Change a schedule as an update does, without the wake that belongs to one.
    pub(super) fn update(
        &self,
        namespace_id: NamespaceId,
        schedule_id: &ScheduleId,
        conflict_token: &[u8],
        updater: impl FnOnce(&mut ScheduleEntry),
    ) -> Result<ScheduleEntry, ScheduleError> {
        let key = (namespace_id, schedule_id.clone());
        self.edit(&key, |entry| {
            check_token(conflict_token, token_of(&entry.conflict_token))?;
            let (spec, update_time) = (entry.spec.clone(), entry.info.update_time);
            updater(entry);
            if entry.info.update_time != update_time || entry.spec != spec {
                entry.info.search.recompile();
                entry.info.updates += 1;
            }
            entry.conflict_token = increment_token(&entry.conflict_token);
            Ok(())
        })?;
        self.describe(namespace_id, schedule_id)
    }

    /// Change what a pass may change. The token moves with a pause and with the remaining
    /// actions alone.
    pub(super) fn record(
        &self,
        namespace_id: NamespaceId,
        schedule_id: &ScheduleId,
        recorder: impl FnOnce(&mut ScheduleEntry),
    ) -> Result<ScheduleEntry, ScheduleError> {
        self.edit(&(namespace_id, schedule_id.clone()), |entry| {
            let before = (entry.state.paused, entry.state.remaining_actions);
            recorder(entry);
            if (entry.state.paused, entry.state.remaining_actions) != before {
                entry.conflict_token = increment_token(&entry.conflict_token);
            }
            Ok(())
        })?;
        self.describe(namespace_id, schedule_id)
    }

    /// Wake a schedule for a request, up to the point where the pass would decide. What
    /// came due is kept for the next [`Self::due_times`] or the next pass.
    fn signal(
        &self,
        key: &ScheduleKey,
        token: &[u8],
        now: OffsetDateTime,
        apply: impl FnOnce(&mut ScheduleEntry),
    ) -> Result<ScheduleEntry, ScheduleError> {
        self.set_time(now);
        self.edit(key, |entry| {
            check_token(token, token_of(&entry.conflict_token))?;
            let due = entry.elapsed(Wake::Signal, now);
            let waiting = entry.info.buffered_actions.len();
            apply(entry);
            let admitted = entry.info.buffered_actions.split_off(waiting);
            let admitted = admitted.into_iter().map(|action| Occurrence {
                nominal: action.nominal_time,
                scheduled: action.schedule_time,
            });
            let kept = &mut entry.info.due_before_change;
            kept.extend(due.into_iter().chain(admitted));
            kept.make_contiguous().sort_by_key(|time| time.scheduled);
            Ok(())
        })?;
        self.describe(key.0, &key.1)
    }

    pub(super) fn replace(
        &self,
        replacement: ScheduleEntry,
        replace_attributes: bool,
        now: OffsetDateTime,
    ) -> Result<ScheduleEntry, ScheduleError> {
        let mut inbox = ScheduleInbox::new("");
        inbox.accept_replacement(replacement_of(&replacement, replace_attributes));
        let key = keys(&replacement);
        self.signal(&key, &replacement.conflict_token, now, |entry| {
            entry.apply_definition(&inbox, now);
            entry.conflict_token = increment_token(&entry.conflict_token);
        })
    }

    pub(super) fn pause_and_unpause(
        &self,
        namespace_id: NamespaceId,
        schedule_id: &ScheduleId,
        pause: Option<String>,
        unpause: Option<String>,
        now: OffsetDateTime,
    ) -> Result<ScheduleEntry, ScheduleError> {
        let key = (namespace_id, schedule_id.clone());
        self.signal(&key, &[], now, |entry| {
            for (paused, note) in [(true, pause), (false, unpause)] {
                if let Some(note) = note {
                    entry.state.paused = paused;
                    entry.state.notes = note;
                    entry.conflict_token = increment_token(&entry.conflict_token);
                }
            }
        })
    }

    pub(super) fn delete(
        &self,
        namespace_id: NamespaceId,
        schedule_id: &ScheduleId,
    ) -> Result<(), ScheduleError> {
        now(self.schedules.delete(namespace_id, schedule_id))
    }

    /// Every schedule there is, in the order in which they were created.
    pub(super) fn all_schedules(&self) -> Vec<ScheduleEntry> {
        let created = self.created.lock().expect("created schedules").clone();
        let read = |(namespace, id)| self.describe(namespace, &id).ok();
        created.into_iter().filter_map(read).collect()
    }

    pub(super) fn list(
        &self,
        namespace_id: NamespaceId,
        page_size: usize,
        page_token: &[u8],
        query: Option<&str>,
    ) -> anyhow::Result<(Vec<ListedSchedule>, Option<Vec<u8>>)> {
        let filter = compiled(query)?;
        let page = self.list_page(namespace_id, page_size, page_token, filter.as_ref());
        Ok(now(page)?)
    }

    pub(super) fn count_schedules(
        &self,
        namespace_id: &NamespaceId,
        query: Option<&str>,
    ) -> anyhow::Result<u64> {
        let filter = compiled(query)?;
        Ok(now(self.count(*namespace_id, filter.as_ref()))?)
    }

    /// The times that a pass at `now` finds due, for a driver that has seen everything up
    /// to `last_tick`.
    pub(super) fn due_times(
        &self,
        entry: &ScheduleEntry,
        last_tick: OffsetDateTime,
        now: OffsetDateTime,
    ) -> Vec<OffsetDateTime> {
        let mut due = Vec::new();
        self.edit(&keys(entry), |entry| {
            let last = &mut entry.info.search.last_tick;
            *last = (*last).max(Some(last_tick));
            due = entry.elapsed(Wake::Timer, now);
            Ok(())
        })
        .expect("schedule");
        due.into_iter().map(|time| time.scheduled).collect()
    }

    /// Find the next time of every schedule, as a pass does before it rests. A pass leaves
    /// out those that can't start anything.
    pub(super) async fn background_searches_settled(&self) {
        self.settle().await;
        for mut entry in self.all_schedules() {
            let wakeup = entry.info.search.wakeup;
            if !matches!(wakeup, Wakeup::Unsearched | Wakeup::Ahead { .. }) {
                continue;
            }
            let key = keys(&entry);
            let search = self.blocking_search(move || {
                entry.find_next();
                entry.info.search.wakeup
            });
            let wakeup = search.await;
            self.edit(&key, |entry| {
                entry.info.search.wakeup = wakeup;
                Ok(())
            })
            .expect("schedule");
        }
    }

    /// The next-time searches made on the blocking pool.
    pub(super) fn background_next_time_searches(&self) -> u64 {
        self.search_gate
            .searches
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Give schedules that have never been worked or changed a history that ends at
    /// `last_tick`.
    fn start_ticking_at(&self, last_tick: OffsetDateTime) {
        for entry in self.all_schedules() {
            if entry.info.update_time.is_none() && entry.info.search.last_tick.is_none() {
                self.edit(&keys(&entry), |entry| {
                    entry.info.search.last_tick = Some(last_tick);
                    Ok(())
                })
                .expect("schedule");
            }
        }
    }

    /// Run the driver at `now`, with nothing left to do from before, and return the
    /// schedules it removed.
    pub(super) async fn remove_expired(&self, now: OffsetDateTime) -> Vec<ScheduleKey> {
        self.set_time(now);
        let before = self.all_schedules();
        for entry in &before {
            // A wake that this moved would find the schedule at any time.
            let kept = |wake_at| wake_at;
            self.edit_and_wake(&keys(entry), kept, |entry| {
                let search = &mut entry.info.search;
                search.last_tick = search.last_tick.max(Some(now));
                // A pass never leaves a next time that it has walked past.
                if matches!(search.wakeup, Wakeup::At(time) if time.scheduled <= now) {
                    search.wakeup = Wakeup::Unsearched;
                }
                Ok(())
            })
            .expect("schedule");
        }
        let runtime = async || make_runtime(Arc::new(InMemoryStore::default()));
        let runtime = self.runtime.get_or_init(runtime).await;
        evaluate_all_schedules(self, runtime, now).await;
        self.settle().await;
        let gone = |key: &ScheduleKey| self.load(key).is_err();
        before.iter().map(keys).filter(gone).collect()
    }

    /// Hand a request over without waiting for the pass that takes it.
    pub(super) fn submit_change<R: RunRepository + 'static>(
        &self,
        runtime: &Arc<TokeiraRuntime<R>>,
        namespace_id: NamespaceId,
        schedule_id: &ScheduleId,
        change: ScheduleChange,
        request_id: &str,
        time: OffsetDateTime,
    ) -> Result<Accepted, ScheduleError> {
        self.set_time(time);
        let accepted =
            self.schedules
                .submit_change(runtime, namespace_id, schedule_id, change, request_id);
        now(accepted).map(|()| Accepted(Arc::clone(&self.schedules)))
    }

    /// Let go of the schedules whose lease ended while the test moved the clock further
    /// than any renewal could follow. A driver notices that by itself, within a second.
    fn let_go_of_lapsed(&self) {
        let mut held = self.held.lock().expect("held schedules");
        held.retain(|_, held| {
            let key = (
                held.name.namespace_id,
                ScheduleId(held.name.schedule_id.clone()),
            );
            let ours = self.load(&key).is_ok_and(|stored| {
                let head = &stored.head;
                head.lease.is_held_by(held.lease.claim(), head.store_time)
            });
            if !ours {
                held.lease.end();
            }
            ours
        });
    }
}

fn compiled(query: Option<&str>) -> anyhow::Result<Option<ScheduleFilter>> {
    query.map(compile_schedule_filter).transpose()
}

/// A request that a schedule has accepted.
#[derive(Debug)]
pub(super) struct Accepted(Arc<Schedules>);

impl Accepted {
    /// Wait until a pass has taken it.
    pub(super) async fn finish(self) {
        self.0.settle().await;
    }
}

/// Run one look of the driver at `now`. The passes it starts go on by themselves.
pub(super) async fn evaluate_all_schedules<R: RunRepository + 'static>(
    store: &ScheduleStore,
    runtime: &Arc<TokeiraRuntime<R>>,
    now: OffsetDateTime,
) {
    store.set_time(now);
    store.let_go_of_lapsed();
    for held in store.held.lock().expect("held schedules").values() {
        held.nudge(store);
    }
    store.look(runtime).await.expect("a look at the schedules");
}

pub(super) async fn tick_and_settle<R: RunRepository + 'static>(
    store: &ScheduleStore,
    runtime: &Arc<TokeiraRuntime<R>>,
    last: OffsetDateTime,
    now: OffsetDateTime,
) {
    store.start_ticking_at(last);
    evaluate_all_schedules(store, runtime, now).await;
    store.settle().await;
}

pub(super) fn run_schedule_engine<R: RunRepository + 'static>(
    store: &ScheduleStore,
    runtime: &Arc<TokeiraRuntime<R>>,
    config: ScheduleEngineConfig,
    cancel: CancellationToken,
) -> JoinHandle<()> {
    let (store, runtime) = (Arc::clone(store), Arc::clone(runtime));
    crate::schedule::run_schedule_engine(store, runtime, config, cancel)
}

/// Have the runs of every schedule looked at, as a describe does that finds one closed.
pub(super) async fn reconcile_running_workflows<R: RunRepository + 'static>(
    store: &ScheduleStore,
    runtime: &Arc<TokeiraRuntime<R>>,
) {
    for entry in store.all_schedules() {
        let mut schedule = store.load(&keys(&entry)).expect("schedule");
        schedule.inbox.request_refresh();
        let accepted = now(store.repository.accept_schedule_change(&schedule, None));
        assert!(matches!(accepted.expect("accept"), RecordWrite::Applied(_)));
    }
    evaluate_all_schedules(store, runtime, store.time()).await;
    store.settle().await;
}

fn decided_start(action: BufferedAction, identities: &dyn IdentitySource) -> DecidedStart {
    DecidedStart {
        action,
        request_id: new_request_id(identities),
        run_id: RunId(identities.next_uuid()),
        tracked: true,
    }
}

/// Have the driver make one start that a pass before it decided.
pub(super) async fn trigger_schedule_action<R: RunRepository + 'static>(
    store: &ScheduleStore,
    runtime: &Arc<TokeiraRuntime<R>>,
    namespace_id: NamespaceId,
    schedule_id: &ScheduleId,
    nominal_time: OffsetDateTime,
    manual: bool,
) -> Result<(), ScheduleError> {
    store.record(namespace_id, schedule_id, |entry| {
        if !manual && entry.skips_actions() {
            return;
        }
        if !manual && entry.state.limited_actions {
            entry.state.remaining_actions -= 1;
        }
        let action = BufferedAction {
            nominal_time,
            schedule_time: nominal_time,
            manual,
            overlap_policy_override: None,
        };
        let start = decided_start(action, runtime.identities().as_ref());
        entry.info.starting.push_back(start);
    })?;
    evaluate_all_schedules(store, runtime, store.time()).await;
    store.settle().await;
    Ok(())
}

/// Where an action comes from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ActionOrigin {
    /// A time of the spec, which the catchup window can still refuse.
    Spec,
    /// A trigger or a backfill, which no pause or limit holds back.
    Manual,
    /// The buffer, which an earlier pass let it into.
    Buffer,
}

/// Decide on one action as a pass at `now` would, and have the driver do the rest.
#[expect(
    clippy::too_many_arguments,
    reason = "a struct would add a type that every caller fills in once"
)]
pub(super) async fn handle_due_action<R: RunRepository + 'static>(
    store: &ScheduleStore,
    runtime: &Arc<TokeiraRuntime<R>>,
    namespace_id: NamespaceId,
    schedule_id: &ScheduleId,
    nominal_time: OffsetDateTime,
    overlap_override: Option<OverlapPolicy>,
    origin: ActionOrigin,
    now: OffsetDateTime,
) {
    let mut decided = false;
    let edited = store.edit(&(namespace_id, schedule_id.clone()), |entry| {
        if origin != ActionOrigin::Manual && entry.skips_actions() {
            return Ok(());
        }
        if origin == ActionOrigin::Spec && now - nominal_time > entry.policies.catchup_window {
            entry.info.missed_catchup_window += 1;
            return Ok(());
        }
        entry.buffer(BufferedAction {
            nominal_time,
            schedule_time: nominal_time,
            overlap_policy_override: overlap_override,
            manual: origin == ActionOrigin::Manual,
        });
        entry.decide(runtime.identities().as_ref());
        decided = entry.has_decided();
        Ok(())
    });
    edited.expect("schedule");
    if decided {
        evaluate_all_schedules(store, runtime, store.time()).await;
        store.settle().await;
    }
}

/// Let go of every schedule, and then stop the runtime that nothing uses any more.
pub(super) async fn finish<R: RunRepository + 'static>(
    store: &ScheduleStore,
    mut runtime: Arc<TokeiraRuntime<R>>,
) {
    for held in store.held.lock().expect("held schedules").values() {
        held.lease.end();
    }
    store.tasks.close();
    store.tasks.wait().await;
    shutdown(Arc::get_mut(&mut runtime).expect("nothing uses the runtime")).await;
}
