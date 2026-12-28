//! The schedules as requests see them, on any node.
//!
//! A schedule is a row in the store, and [`tokeira_storage::ScheduleRepository`] says who
//! may write what. A request never waits for the node that drives the schedule. It reads
//! the row, puts what it asks for into the inbox, and is answered. The driving node takes
//! the inbox in its next pass ([`super::driver`]). If nobody drives the schedule, the same
//! write takes the lease and this node starts a pass at once, unless it has just left the
//! schedule to the others because it doesn't know the zone.
//!
//! What a client has been told must hold for the next request, wherever that goes. So an
//! accepted pause or update shows at once: it is applied to a private copy for a describe
//! by the functions that apply it for good, and the token in the row is the one that will
//! hold afterwards. A trigger or a backfill shows once a pass has taken it.

use std::{
    collections::HashMap,
    future::Future,
    sync::{Arc, Mutex, OnceLock},
    time::Duration as StdDuration,
};

use time::OffsetDateTime;
use tokeira_projection::filter::{ScheduleFilter, ScheduleFilterTarget};
use tokeira_storage::{
    LeaseClaim, RecordWrite, RunRepository,
    schedule::{
        AcceptedChange, FoundSchedule, NewSchedule, SCHEDULE_DUE_PER_BUCKET, SCHEDULE_LIST_LIMIT,
        ScheduleCreate, ScheduleInbox, ScheduleLoad, ScheduleName, ScheduleRepository,
        StoredSchedule,
    },
};
use tokeira_types::NamespaceId;
use tokio::{sync::watch, task::JoinHandle, time::Instant};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use uuid::Uuid;

use super::{
    ListedSchedule, SCHEDULE_LIST_ACTION_COUNT, ScheduleActionForwarder, ScheduleChange,
    ScheduleEntry, ScheduleError, ScheduleId, SchedulePatch,
    driver::{AtWork, Held, WORK_AT_ONCE},
    encode_token, schedule_namespace_start_workflow_rps,
    search::Known,
    stored::{accept_patch, adds_jitter, entry_of, listing_of, record_of, replacement_of},
};
use crate::{RuntimeShutdownHandle, TokeiraRuntime};

/// How often a request starts again after the row changed under it. Every change means
/// that another writer got through, so this is reached only by a schedule under a storm of
/// requests, and the caller then tries again itself.
const REQUEST_TRIES: usize = 10;

/// The most bytes of listings on a page with more than one schedule. A gRPC client refuses
/// a message over 4 MiB, and a page takes a little more room there than in the store.
const PAGE_BYTES: u64 = 7 << 19;

/// How many rows a filtered list reads before it returns the matches it has.
const FILTERED_ROWS: usize = 1000;

/// How many schedules of a namespace one step of its deletion removes.
const DELETED_AT_ONCE: usize = 50;

/// For how many schedules this node remembers what it found out about their definition.
const KNOWN_SCHEDULES: usize = 4096;

/// How long a schedule must lie due before a node that doesn't know the zone takes it for
/// one that nobody knows. Each node looks for due schedules once a second.
///
/// A look reads the first [`SCHEDULE_DUE_PER_BUCKET`] of each bucket. That many or more which
/// lie there for other nodes hide what comes due behind them for up to this long, and each of
/// them does so about once a minute.
const OFFER_TIME: StdDuration = StdDuration::from_secs(5);

/// A schedule that this node left to the others: when, by both clocks.
#[derive(Clone, Copy, Debug)]
struct Offer {
    at: Instant,
    store_time: OffsetDateTime,
}

impl Offer {
    /// Whether a schedule that is due since `due_since` has lain there for [`OFFER_TIME`], so
    /// that no other node can work it. A node that took it has moved the time, and so has one
    /// that offered it again. The others then have just as long from that time on.
    fn nobody_took(&self, due_since: OffsetDateTime) -> bool {
        let later = StdDuration::try_from(due_since - self.store_time).unwrap_or_default();
        self.at.elapsed() >= OFFER_TIME + later
    }
}

/// The schedules, as one node serves and drives them.
///
/// It holds no schedule but those that this node drives at the moment, and nothing here is
/// lost in a restart that matters: the limits, the answers held and the warnings given are
/// made again.
#[derive(Debug)]
pub struct ScheduleStore {
    pub(super) repository: Arc<dyn ScheduleRepository>,
    /// This process, as the owner of leases. A restarted node has another name.
    pub(super) node: String,
    /// Whether this node drives schedules by itself. One that doesn't still serves requests.
    pub(super) drives: bool,
    /// Stops the driver now in charge. Each driver has its own, so that one can take over
    /// from another.
    stop: Mutex<CancellationToken>,
    /// Every task that may hold a lease, so that a stop waits until it is given up.
    pub(super) tasks: TaskTracker,
    /// Owns these tasks and the driver together with the rest of this process.
    pub(super) owner: RuntimeShutdownHandle,
    /// The schedules this node drives, by their key.
    pub(super) held: Mutex<HashMap<Uuid, Arc<Held>>>,
    /// What this node found out about the definition of a schedule, with the number of the
    /// update that made it.
    known: Mutex<HashMap<Uuid, (u64, Known)>>,
    /// The schedules whose zone this node doesn't know, and that it left to the others. One
    /// that has been taken stays here until a look can tell.
    offers: Mutex<HashMap<Uuid, Offer>>,
    /// How many of the held schedules are being worked and don't merely wait.
    pub(super) at_work: watch::Sender<usize>,
    /// Bounds the schedules that are read, decided or written at once.
    pub(super) work_permits: Arc<tokio::sync::Semaphore>,
    /// The permits that every schedule search on the blocking pool holds while it runs. See
    /// [`Self::search_permit`].
    pub(super) search_permits: Arc<tokio::sync::Semaphore>,
    next_start: tokio::sync::Mutex<HashMap<NamespaceId, Instant>>,
    /// Reaches the workflows whose home is on another node.
    pub(super) forwarder: OnceLock<Arc<dyn ScheduleActionForwarder>>,
    #[cfg(any(test, feature = "test-support"))]
    pub(super) start_gate: Mutex<Option<StartGate>>,
    /// How many searches wait for a permit.
    #[cfg(any(test, feature = "test-support"))]
    waiting_searches: watch::Sender<usize>,
    #[cfg(test)]
    pub(super) search_gate: Arc<super::tests::SearchGate>,
}

#[cfg(any(test, feature = "test-support"))]
type StartGate = (Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>);

/// How many schedule searches may run on the blocking pool at once: one per core.
///
/// A search is CPU-bound, so more of them than cores only share the cores. The bound also
/// keeps schedule searches from taking the blocking pool's threads from the work that shares
/// it, such as the DNS lookups that open new database connections. The pool's own limit is
/// 512 threads.
pub(super) fn default_search_bound() -> usize {
    std::thread::available_parallelism().map_or(4, std::num::NonZeroUsize::get)
}

impl Default for ScheduleStore {
    /// Schedules in this process's memory, for a service with no store of its own.
    fn default() -> Self {
        Self::new(
            Arc::new(tokeira_storage::InMemoryStore::default()),
            "local",
            true,
            RuntimeShutdownHandle::new(),
        )
    }
}

impl ScheduleStore {
    /// Serve the schedules in `repository` as `node`, and drive them if `drives`. `owner`
    /// ends with the process, after the driver has been cancelled.
    pub fn new(
        repository: Arc<dyn ScheduleRepository>,
        node: impl Into<String>,
        drives: bool,
        owner: RuntimeShutdownHandle,
    ) -> Self {
        Self {
            repository,
            node: node.into(),
            drives,
            stop: Mutex::default(),
            tasks: TaskTracker::new(),
            owner,
            held: Mutex::default(),
            known: Mutex::default(),
            offers: Mutex::default(),
            at_work: watch::Sender::new(0),
            work_permits: Arc::new(tokio::sync::Semaphore::new(WORK_AT_ONCE)),
            search_permits: Arc::new(tokio::sync::Semaphore::new(default_search_bound())),
            next_start: tokio::sync::Mutex::default(),
            forwarder: OnceLock::new(),
            #[cfg(any(test, feature = "test-support"))]
            start_gate: Mutex::default(),
            #[cfg(any(test, feature = "test-support"))]
            waiting_searches: watch::Sender::new(0),
            #[cfg(test)]
            search_gate: Arc::default(),
        }
    }

    /// Wait for a turn to run a schedule search on the blocking pool, and hold the permit
    /// for as long as the search runs.
    ///
    /// Calls queue in FIFO order. Dropping a waiting call cancels its place in line. Never
    /// hold one while waiting for anything else: every other schedule would wait too.
    pub async fn search_permit(&self) -> tokio::sync::OwnedSemaphorePermit {
        Arc::clone(&self.search_permits)
            .acquire_owned()
            .await
            .expect("the store never closes its search permits")
    }

    /// Run a search on the blocking pool under a permit. A search that waits for its permit
    /// ends with this call. One that runs can't be interrupted: it keeps its permit to the
    /// end, and nothing waits for its result.
    pub(super) async fn blocking_search<T: Send + 'static>(
        &self,
        search: impl FnOnce() -> T + Send + 'static,
    ) -> T {
        #[cfg(any(test, feature = "test-support"))]
        let waiting = WaitingSearch::begin(&self.waiting_searches);
        let permit = self.search_permit().await;
        #[cfg(any(test, feature = "test-support"))]
        drop(waiting);
        #[cfg(test)]
        let gate = Arc::clone(&self.search_gate);
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            #[cfg(test)]
            let search = || gate.observe(search);
            search()
        })
        .await
        .expect("a schedule search doesn't panic")
    }

    /// With all search permits held, wait until a pass waits for one.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn wait_for_search(&self) {
        let mut waiting = self.waiting_searches.subscribe();
        let _ = waiting.wait_for(|count| *count > 0).await;
    }

    /// Hold the next selected start after the buffer decision.
    /// Wait on the first notification and release it with the second
    /// to let the start request its namespace permit.
    #[cfg(any(test, feature = "test-support"))]
    pub fn hold_next_start(&self) -> StartGate {
        let gate = StartGate::default();
        *self.start_gate.lock().expect("start gate") = Some(gate.clone());
        gate
    }

    /// The token that stops the driver now in charge.
    pub(super) fn stop_token(&self) -> CancellationToken {
        self.stop.lock().expect("schedule driver").clone()
    }

    /// Let this node take leases again after an earlier driver stopped.
    pub(super) fn resume(&self) {
        let mut stop = self.stop.lock().expect("schedule driver");
        if stop.is_cancelled() {
            *stop = CancellationToken::new();
            self.tasks.reopen();
        }
    }

    /// Take no more leases, and give up those there are.
    pub(super) async fn stop(&self) {
        self.stop_token().cancel();
        self.tasks.close();
        self.tasks.wait().await;
    }

    /// Run `task` as long as this process, and have a stop wait for it.
    pub(super) fn spawn<F>(&self, task: F) -> JoinHandle<F::Output>
    where
        F: Future<Output: Send> + Send + 'static,
    {
        self.owner.spawn(self.tasks.track_future(task))
    }

    /// The name to take a free lease in, if this node may drive a schedule now.
    fn claimant(&self) -> Option<&str> {
        (self.drives && !self.stop_token().is_cancelled()).then_some(self.node.as_str())
    }

    /// What this node knows about the definition that the record of `schedule` has.
    pub(super) fn known(&self, schedule: &StoredSchedule) -> Known {
        self.remember(schedule.head.key, schedule.record.updates, Known::default)
    }

    /// Whether the other nodes have had their chance to take a schedule that this one can't
    /// work alone, because it doesn't know the zone. `due_since` is what the look said that
    /// found it, if one did. If they haven't, [`Self::offer`] it and give it up.
    ///
    /// It is so every time the schedule is due. A node of a newer release can have come since
    /// the last time.
    pub(super) fn nobody_took(&self, key: Uuid, due_since: Option<OffsetDateTime>) -> bool {
        let mut offers = self.offers.lock().expect("offered schedules");
        let offer = offers.get(&key).zip(due_since);
        let nobody = offer.is_some_and(|(offer, since)| offer.nobody_took(since));
        if nobody {
            offers.remove(&key);
        }
        nobody
    }

    /// Leave a schedule to the others. The caller gives it up with a wake time of
    /// `store_time`, which the store's clock showed at `at`. That also puts it behind all that
    /// is due already, so that this node gets to those.
    pub(super) fn offer(&self, key: Uuid, at: Instant, store_time: OffsetDateTime) {
        let mut offers = self.offers.lock().expect("offered schedules");
        offers.insert(key, Offer { at, store_time });
    }

    /// This node can tell the schedule's times now. From here on it takes the schedule at once
    /// again, when it is due and when a client asks for something.
    pub(super) fn end_offer(&self, key: Uuid) {
        self.offers.lock().expect("offered schedules").remove(&key);
    }

    /// Leave out of `due`, which a look has found, what still lies there for the others. To
    /// claim it would take it from them, and begin their time again.
    pub(super) fn leave_offered(&self, due: &mut Vec<FoundSchedule>) {
        let mut offers = self.offers.lock().expect("offered schedules");
        // With fewer than this, no bucket is full, so one that is missing isn't due: a node has
        // taken it. In the first moments that can be a node which only offers it too. It can
        // also be this node, whose pass has yet to ask whether nobody else did.
        if due.len() < SCHEDULE_DUE_PER_BUCKET {
            offers.retain(|key, offer| {
                offer.at.elapsed() < OFFER_TIME
                    || due.iter().any(|found| found.key == *key)
                    || self.held(*key).is_some()
            });
        }
        due.retain(|found| {
            let offer = offers.get(&found.key).zip(found.due_since);
            offer.is_none_or(|(offer, since)| offer.nobody_took(since))
        });
    }

    /// Whether this node has left the schedule to the others.
    fn has_offered(&self, key: Uuid) -> bool {
        let offers = self.offers.lock().expect("offered schedules");
        offers.contains_key(&key)
    }

    /// Keep `known` for later copies of the same definition.
    pub(super) fn keep_known(&self, key: Uuid, entry: &ScheduleEntry) {
        self.remember(key, entry.info.updates, || entry.info.search.known.clone());
    }

    fn remember(&self, key: Uuid, updates: u64, new: impl FnOnce() -> Known) -> Known {
        let mut all = self.known.lock().expect("known schedules");
        if let Some((of, known)) = all.get(&key)
            && *of == updates
        {
            return known.clone();
        }
        // Losing an answer costs one more search, so there is no need to choose.
        if all.len() >= KNOWN_SCHEDULES {
            all.clear();
        }
        let known = new();
        all.insert(key, (updates, known.clone()));
        known
    }

    /// Create a schedule with its initial patch already accepted, so that nobody can read
    /// it without the pause or the start the patch asks for. v1.32.0 passes the patch to
    /// the scheduler as part of its input
    /// (`service/worker/scheduler/workflow.go:283-286 @ v1.32.0`).
    ///
    /// Returns the token of a new schedule. A repeat of the request that created the
    /// schedule returns it again, whatever has happened to the schedule since, a delete
    /// included, and changes nothing (`service/frontend/workflow_handler.go:3730`,
    /// `service/history/api/startworkflow/api.go:338-359 @ v1.32.0`). An empty ID repeats
    /// nothing.
    pub async fn submit_create<R: RunRepository + 'static>(
        self: &Arc<Self>,
        runtime: &Arc<TokeiraRuntime<R>>,
        entry: ScheduleEntry,
        patch: Option<SchedulePatch>,
        request_id: &str,
    ) -> Result<Vec<u8>, ScheduleError> {
        let hold = |name, key, claim, sent| self.hold(runtime, name, key, claim, sent);
        self.insert(entry, patch, request_id, self.claimant(), hold)
            .await
    }

    /// Store a schedule and leave it to the next look, for a service without a workflow
    /// runtime.
    pub async fn create(&self, entry: ScheduleEntry) -> Result<Vec<u8>, ScheduleError> {
        self.insert(entry, None, "", None, |_, _, _, _| {}).await
    }

    async fn insert(
        &self,
        mut entry: ScheduleEntry,
        patch: Option<SchedulePatch>,
        request_id: &str,
        claimant: Option<&str>,
        hold: impl FnOnce(ScheduleName, Uuid, Option<LeaseClaim>, Instant),
    ) -> Result<Vec<u8>, ScheduleError> {
        const FIRST_TOKEN: i64 = 1;
        let first = encode_token(FIRST_TOKEN as u64);
        entry.conflict_token.clone_from(&first);
        entry.info.search = super::search::SearchState::default();
        let mut inbox = ScheduleInbox::new(request_id);
        let moves = patch.map_or(0, |patch| accept_patch(&mut inbox, patch));
        // Searched before the insert, so that the row is complete at once. The next pass
        // finds the times again for the time the store gives the schedule.
        let search = self.blocking_search(move || {
            let times = entry.future_action_times(SCHEDULE_LIST_ACTION_COUNT);
            (entry, times)
        });
        let (entry, times) = search.await;
        let record = record_of(&entry, None);
        let mut listing = listing_of(&entry, &record, None, times);
        listing.paused = paused_after(&inbox).unwrap_or(listing.paused);
        let new = NewSchedule {
            name: name_of(entry.namespace_id, &entry.schedule_id),
            key: Uuid::new_v4(),
            conflict_token: FIRST_TOKEN + moves,
            record,
            inbox,
            listing,
        };
        let sent = Instant::now();
        match self.repository.create_schedule(&new, claimant).await {
            Ok(ScheduleCreate::Created { head, claim }) => {
                if claim.is_some() {
                    hold(new.name, head.key, claim, sent);
                }
                Ok(first)
            }
            Ok(ScheduleCreate::Exists { requests, .. }) if requests.created(request_id) => {
                Ok(first)
            }
            Ok(ScheduleCreate::Exists { .. }) => Err(ScheduleError::AlreadyExists),
            Err(error) => {
                if claimant.is_some() {
                    hold(new.name, new.key, None, sent);
                }
                Err(unavailable(error))
            }
        }
    }

    /// Accept a patch or an update without waiting for a search, a start or the node that
    /// drives the schedule.
    ///
    /// An update whose token no longer holds is refused at once. v1.32.0 answers success
    /// and drops the update later, and the caller never learns of it
    /// (`service/frontend/workflow_handler.go:4732-4739, 4760-4775`,
    /// `service/worker/scheduler/workflow.go:995-999, 1311-1316 @ v1.32.0`).
    ///
    /// A request ID accepted before is acknowledged and changes nothing, even if the
    /// schedule has been deleted since. It is compared before the token, because the first
    /// copy of an update has moved the token that both copies carry. An empty ID is never
    /// compared (`service/history/api/signalworkflow/api.go:45-56, 88 @ v1.32.0`).
    pub async fn submit_change<R: RunRepository + 'static>(
        self: &Arc<Self>,
        runtime: &Arc<TokeiraRuntime<R>>,
        namespace_id: NamespaceId,
        schedule_id: &ScheduleId,
        change: ScheduleChange,
        request_id: &str,
    ) -> Result<(), ScheduleError> {
        let name = name_of(namespace_id, schedule_id);
        // Made once, because it encodes and hashes the input.
        let (patch, replacement) = match change {
            ScheduleChange::Patch(patch) => (Some(patch), None),
            ScheduleChange::Update {
                replacement,
                replace_attributes,
            } => {
                if replacement.namespace_id != namespace_id
                    || replacement.schedule_id != *schedule_id
                {
                    return Err(ScheduleError::InvalidArgument(
                        "replacement belongs to another schedule".into(),
                    ));
                }
                let stored = replacement_of(&replacement, replace_attributes);
                (None, Some((stored, replacement.conflict_token)))
            }
        };
        let mut hold = |name, key, claim, sent| self.hold(runtime, name, key, claim, sent);
        let accepted = self.accept(&name, &mut hold, |schedule| {
            let requests = &mut schedule.inbox.requests;
            if requests.changed(request_id) {
                return Ok(false);
            }
            if let Some((_, token)) = &replacement {
                super::check_token(token, schedule.head.conflict_token)?;
            }
            requests.remember(request_id);
            if let Some(patch) = &patch {
                schedule.head.conflict_token += accept_patch(&mut schedule.inbox, patch.clone());
            }
            if let Some((replacement, _)) = &replacement {
                schedule.inbox.accept_replacement(replacement.clone());
                schedule.head.conflict_token += 1;
            }
            Ok(true)
        });
        match accepted.await {
            Ok(()) => Ok(()),
            Err(Refused::Gone(requests)) if requests.changed(request_id) => Ok(()),
            Err(Refused::Gone(_)) => Err(ScheduleError::NotFound),
            Err(Refused::Error(error)) => Err(error),
        }
    }

    /// Have the runs that a describe left out looked at again, unless that has been asked
    /// for already. A schedule created under the ID since then never receives it.
    ///
    /// The describe has been answered, so nobody waits for this or hears of its failure:
    /// the next describe asks again
    /// (`service/frontend/workflow_handler.go:4535-4550 @ v1.32.0`).
    pub fn request_refresh<R: RunRepository + 'static>(
        self: &Arc<Self>,
        runtime: &Arc<TokeiraRuntime<R>>,
        snapshot: &ScheduleEntry,
    ) {
        let (store, runtime) = (Arc::clone(self), Arc::clone(runtime));
        let name = name_of(snapshot.namespace_id, &snapshot.schedule_id);
        let key = snapshot.info.key;
        self.at_work.send_modify(|count| *count += 1);
        let _refresh = self.spawn(async move {
            let _at_work = AtWork(&store);
            let mut hold = |name, key, claim, sent| store.hold(&runtime, name, key, claim, sent);
            let asked = store.accept(&name, &mut hold, |schedule| {
                let ask = schedule.head.key == key && !schedule.inbox.refresh_requested();
                if ask {
                    schedule.inbox.request_refresh();
                }
                Ok(ask)
            });
            if let Err(Refused::Error(error)) = asked.await {
                tracing::debug!(%error, schedule_id = %name.schedule_id, "a refresh was not asked for");
            }
        });
    }

    /// Change the inbox of a schedule with `change`, which is called again if the row
    /// changed under it, and which says whether there is anything to write.
    async fn accept(
        &self,
        name: &ScheduleName,
        hold: &mut (dyn FnMut(ScheduleName, Uuid, Option<LeaseClaim>, Instant) + Send),
        change: impl Fn(&mut StoredSchedule) -> Result<bool, ScheduleError> + Send,
    ) -> Result<(), Refused> {
        for _ in 0..REQUEST_TRIES {
            let load = self.repository.load_schedule(name).await;
            let mut schedule = match load.map_err(unavailable)? {
                ScheduleLoad::Found(schedule) => *schedule,
                ScheduleLoad::Deleted(requests) => return Err(Refused::Gone(requests)),
                ScheduleLoad::NotFound => return Err(Refused::Gone(Default::default())),
            };
            if !change(&mut schedule)? {
                return Ok(());
            }
            let paused = paused_after(&schedule.inbox);
            schedule.listing.paused = paused.unwrap_or(schedule.listing.paused);
            let key = schedule.head.key;
            // One that lies there for the others isn't taken from them, or many requests could
            // keep it there forever. The look that ends the offer finds the request.
            let claimant = self.claimant().filter(|_| !self.has_offered(key));
            let sent = Instant::now();
            let accepted = self.repository.accept_schedule_change(&schedule, claimant);
            match accepted.await {
                Ok(RecordWrite::Applied(AcceptedChange { claim, .. })) => {
                    if claim.is_some() {
                        hold(name.clone(), key, claim, sent);
                    } else if let Some(held) = self.held(key) {
                        held.tell(self);
                    }
                    return Ok(());
                }
                // If it has been deleted, the next read tells which requests it accepted.
                Ok(RecordWrite::NotFound | RecordWrite::Conflict) => {}
                Err(error) => {
                    if claimant.is_some() {
                        hold(name.clone(), key, None, sent);
                    }
                    return Err(unavailable(error).into());
                }
            }
        }
        Err(Refused::Error(ScheduleError::Unavailable(
            "the schedule kept changing while the request was being accepted".into(),
        )))
    }

    /// A schedule as a client sees it, with every pause and update it has accepted.
    ///
    /// v1.32.0's describe is a query that waits for the signals sent before it
    /// (`service/history/api/queryworkflow/api.go:156-162 @ v1.32.0`). This one doesn't
    /// wait, and answers what the wait would show.
    pub async fn describe(
        &self,
        namespace_id: NamespaceId,
        schedule_id: &ScheduleId,
    ) -> Result<ScheduleEntry, ScheduleError> {
        let name = name_of(namespace_id, schedule_id);
        let load = self.repository.load_schedule(&name).await;
        let ScheduleLoad::Found(schedule) = load.map_err(unavailable)? else {
            return Err(ScheduleError::NotFound);
        };
        let mut entry = entry_of(&schedule, self.known(&schedule));
        let inbox = schedule.inbox;
        if paused_after(&inbox).is_none() {
            return Ok(entry);
        }
        let now = schedule.head.store_time.max(entry.info.last_processed);
        let searches = entry.long_gap(now, super::Wake::Signal) || adds_jitter(&inbox);
        let apply = move || {
            // The pass that applies these for good reports what it finds. The changes that
            // come due before them belong to it too, so they show nowhere yet.
            entry.info.search.quiet = true;
            entry.elapsed(super::Wake::Signal, now);
            entry.apply_definition(&inbox, now);
            entry.info.search.quiet = false;
            entry
        };
        Ok(if searches {
            self.blocking_search(apply).await
        } else {
            apply()
        })
    }

    /// Remove a schedule, whichever node drives it. Requests it accepted are still answered
    /// as before for ten minutes, unless a new schedule takes the ID.
    pub async fn delete(
        &self,
        namespace_id: NamespaceId,
        schedule_id: &ScheduleId,
    ) -> Result<(), ScheduleError> {
        let name = name_of(namespace_id, schedule_id);
        let deleted = self.repository.delete_schedule(&name, None).await;
        match deleted.map_err(unavailable)? {
            RecordWrite::Applied(()) => {
                // Another node learns of it at its next renewal or commit.
                self.let_go(|held| held.name == name);
                Ok(())
            }
            RecordWrite::NotFound | RecordWrite::Conflict => Err(ScheduleError::NotFound),
        }
    }

    /// Remove every schedule of a namespace that is going away. Returns how many there were.
    ///
    /// Once `stopping` is cancelled, it begins no further step and says how many it has
    /// removed. The step under way is still finished: a delete that was cut off could take
    /// effect after this process has given up its claim on the store.
    pub async fn delete_namespace(
        &self,
        namespace_id: NamespaceId,
        stopping: &CancellationToken,
    ) -> anyhow::Result<usize> {
        let mut deleted = 0;
        loop {
            if stopping.is_cancelled() {
                return Ok(deleted);
            }
            let page = self
                .repository
                .delete_namespace_schedules(namespace_id, DELETED_AT_ONCE)
                .await?;
            deleted += page;
            if page < DELETED_AT_ONCE {
                self.let_go(|held| held.name.namespace_id == namespace_id);
                return Ok(deleted);
            }
        }
    }

    fn let_go(&self, of: impl Fn(&Held) -> bool) {
        let held = self.held.lock().expect("held schedules");
        for held in held.values().filter(|held| of(held)) {
            held.lease.end();
        }
    }

    pub(super) fn held(&self, key: Uuid) -> Option<Arc<Held>> {
        self.held.lock().expect("held schedules").get(&key).cloned()
    }

    /// One page of a namespace's schedules that satisfy `filter`, in the order of their
    /// IDs, and the token of the next.
    ///
    /// It never searches a calendar: a list shows the times that were found when each
    /// schedule was last worked (`updateMemoAndSearchAttributes`,
    /// `service/worker/scheduler/workflow.go:1270 @ v1.32.0`). A page can end early because
    /// of its size. A filtered one goes on until it has a match or there is nothing left,
    /// because an SDK stops at an empty page even if it has a token (`HasNext`,
    /// `internal/internal_schedule_client.go` in go.temporal.io/sdk v1.44.0).
    pub async fn list_page(
        &self,
        namespace_id: NamespaceId,
        page_size: usize,
        token: &[u8],
        filter: Option<&ScheduleFilter>,
    ) -> Result<(Vec<ListedSchedule>, Option<Vec<u8>>), ScheduleError> {
        let mut after = page_start(token)?;
        let page_size = page_size.max(1);
        loop {
            let (page, more) = self
                .collect_page(namespace_id, page_size, &mut after, filter)
                .await?;
            // Those that were deleted between the two reads are left out.
            if !page.is_empty() || !more {
                let next = after.filter(|_| more).map(String::into_bytes);
                return Ok((page, next));
            }
        }
    }

    async fn collect_page(
        &self,
        namespace_id: NamespaceId,
        page_size: usize,
        after: &mut Option<String>,
        filter: Option<&ScheduleFilter>,
    ) -> Result<(Vec<ListedSchedule>, bool), ScheduleError> {
        let mut page = Vec::new();
        let (mut bytes, mut read) = (0, 0);
        let more = 'read: loop {
            // One more than there is room for tells whether another page follows. Behind a
            // filter it can be any number of rows away.
            let limit = if filter.is_some() {
                SCHEDULE_LIST_LIMIT
            } else {
                (page_size - page.len() + 1).min(SCHEDULE_LIST_LIMIT)
            };
            let rows = self
                .repository
                .list_schedules(namespace_id, after.as_deref(), limit)
                .await
                .map_err(unavailable)?;
            let last = rows.len() < limit;
            for row in rows {
                let taken = matches(filter, &row);
                let full = page.len() == page_size || bytes + row.bytes > PAGE_BYTES;
                let ends = taken && full || filter.is_some() && read >= FILTERED_ROWS;
                if ends && !page.is_empty() {
                    break 'read true;
                }
                read += 1;
                *after = Some(row.schedule_id.clone());
                if taken {
                    bytes += row.bytes;
                    page.push(row);
                }
            }
            if last {
                break false;
            }
        };
        let outside: Vec<_> = page
            .iter()
            .filter(|row| row.listing.outside_bytes() > 0)
            .map(|row| row.schedule_id.clone())
            .collect();
        if !outside.is_empty() {
            let filled = self
                .repository
                .load_listed_schedules(namespace_id, &outside)
                .await
                .map_err(unavailable)?;
            let mut filled: HashMap<_, _> = filled
                .into_iter()
                .map(|row| (row.schedule_id.clone(), row))
                .collect();
            page = page
                .into_iter()
                .filter_map(|row| {
                    if row.listing.outside_bytes() > 0 {
                        filled.remove(&row.schedule_id)
                    } else {
                        Some(row)
                    }
                })
                .collect();
        }
        let page = page.into_iter().map(ListedSchedule::from_stored).collect();
        Ok((page, more))
    }

    /// Count a namespace's schedules that satisfy `filter`, by the same rule as
    /// [`Self::list_page`], so that the two always agree.
    pub async fn count(
        &self,
        namespace_id: NamespaceId,
        filter: Option<&ScheduleFilter>,
    ) -> Result<u64, ScheduleError> {
        let mut after: Option<String> = None;
        let mut count = 0;
        loop {
            let rows = self
                .repository
                .list_schedules(namespace_id, after.as_deref(), SCHEDULE_LIST_LIMIT)
                .await
                .map_err(unavailable)?;
            count += rows.iter().filter(|row| matches(filter, row)).count() as u64;
            if rows.len() < SCHEDULE_LIST_LIMIT {
                return Ok(count);
            }
            after = rows.last().map(|row| row.schedule_id.clone());
        }
    }

    /// Wait until this process may start another scheduled workflow in the namespace.
    ///
    /// Temporal applies `worker.schedulerNamespaceStartWorkflowRPS` to the scheduler's
    /// start activity and divides it among the workers of the namespace
    /// (`service/worker/scheduler/activities.go:68-99`, `fx.go:116-133 @ v1.31.0`). Here
    /// each node has all of it. It bounds load only, never whether an action is correct,
    /// and it is not stored.
    pub async fn acquire_start_permit(&self, namespace_id: NamespaceId) {
        let interval = StdDuration::from_secs_f64(1.0 / schedule_namespace_start_workflow_rps());
        let now = Instant::now();
        let wait = {
            let mut next_start = self.next_start.lock().await;
            let next = next_start.entry(namespace_id).or_insert(now);
            let start_at = (*next).max(now);
            *next = start_at + interval;
            start_at.saturating_duration_since(now)
        };
        if !wait.is_zero() {
            tokio::time::sleep(wait).await;
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
struct WaitingSearch<'a>(&'a watch::Sender<usize>);

#[cfg(any(test, feature = "test-support"))]
impl<'a> WaitingSearch<'a> {
    fn begin(count: &'a watch::Sender<usize>) -> Self {
        count.send_modify(|count| *count += 1);
        Self(count)
    }
}

#[cfg(any(test, feature = "test-support"))]
impl Drop for WaitingSearch<'_> {
    fn drop(&mut self) {
        self.0.send_modify(|count| *count -= 1);
    }
}

/// Why a request was not accepted.
enum Refused {
    /// There is no such schedule. If one was deleted, these are the requests it accepted.
    Gone(tokeira_storage::schedule::AcceptedRequests),
    Error(ScheduleError),
}

impl From<ScheduleError> for Refused {
    fn from(error: ScheduleError) -> Self {
        Self::Error(error)
    }
}

pub(super) fn name_of(namespace_id: NamespaceId, schedule_id: &ScheduleId) -> ScheduleName {
    ScheduleName {
        namespace_id,
        schedule_id: schedule_id.0.clone(),
    }
}

/// Whether the schedule is paused once the inbox is applied, or `None` if nothing in the
/// inbox changes that. The last request decides, as in [`ScheduleEntry::apply_definition`].
pub(super) fn paused_after(inbox: &ScheduleInbox) -> Option<bool> {
    let paused = inbox.pause().map(|pause| pause.paused);
    paused.or_else(|| {
        let updated = inbox.replacement();
        updated.map(|replacement| replacement.definition.state.paused)
    })
}

/// The filters read the ID, the pause and the attributes alone. The default scheduler
/// leaves CHASM columns empty. A registered custom attribute of the same name reads its
/// stored value ([`ScheduleFilterTarget`]).
fn matches(
    filter: Option<&ScheduleFilter>,
    schedule: &tokeira_storage::schedule::ListedSchedule,
) -> bool {
    filter.is_none_or(|filter| {
        filter.matches(&ScheduleFilterTarget {
            schedule_id: &schedule.schedule_id,
            paused: schedule.listing.paused,
            search_attributes: &schedule.listing.search_attributes,
        })
    })
}

/// A page token is the last schedule ID of the page before.
fn page_start(token: &[u8]) -> Result<Option<String>, ScheduleError> {
    if token.is_empty() {
        return Ok(None);
    }
    std::str::from_utf8(token)
        .ok()
        // The store has no text with this character, and refuses to look for it.
        .filter(|id| !id.contains('\0'))
        .map(|id| Some(id.to_owned()))
        .ok_or_else(|| ScheduleError::InvalidArgument("invalid next page token".into()))
}

/// The caller may try again. What went wrong is for the operator.
fn unavailable(error: anyhow::Error) -> ScheduleError {
    tracing::warn!(
        error = format!("{error:#}"),
        "the schedule store failed a request"
    );
    ScheduleError::Unavailable("the schedule store is not available".into())
}
