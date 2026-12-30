//! DSQL connection acquisition and operation-class admission.
//!
//! A node's connections are one pool, open to every operation. DSQL bills for
//! what a connection does, not for being open, so nothing is gained by keeping
//! one idle for a class that may want it later, and an operation that waits
//! beside an idle connection waits for nothing.
//!
//! Every operation is first admitted by its class ([`ClassAdmission`]), then
//! takes a connection from the reservoir. Admission is immediate while the
//! node holds a connection no admitted operation uses. Once every connection
//! is in use, the classes that wait take turns at the connections that free,
//! so a flood of any one class slows the others and never shuts them out: a
//! shard's lease renewal, a commit and a client's read each move within a
//! handful of freed connections, however much else waits.

use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    future::Future,
    sync::{
        Arc, Mutex, PoisonError, RwLock as StdRwLock,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration as StdDuration, Instant},
};

use anyhow::{Result, bail};
use async_trait::async_trait;
use sqlx::{Connection, PgConnection, Postgres, Transaction};
use tokeira_observability::{DbClassLabel, WorkTimer};
use tokio::{
    sync::{Mutex as AsyncMutex, Notify, oneshot},
    task::JoinHandle,
    time::Instant as TokioInstant,
};

use crate::{
    ConnectionDirector, DbClass, PersistenceCapacityExhausted, StorageClosed, StorageSignals,
    StoreWakes, answer::stand_in_line, metrics,
};

use super::{
    MIN_TARGET, Reservoir, ReservoirEntry, ReservoirError,
    control_lease::{OwnershipAdmissionGate, OwnershipAdmissionPermit, OwnershipAdmissionState},
    operation::{HeldAdmission, hold_admission, note_checkout},
    reservoir::{CHECKOUT_WAIT, Demand, EntryState, LiveCount, ReturnPath},
};

const LEAK_SUSPECT_AFTER: StdDuration = StdDuration::from_secs(30);
const LEAK_SCAN_INTERVAL: StdDuration = StdDuration::from_secs(5);
const EMBEDDED_SHUTDOWN_TIMEOUT: StdDuration = StdDuration::from_secs(30);
/// How long a fleet node that stops waits for the ledger's table to take its
/// entry out, every try included. An entry that stays behind lapses by itself,
/// so a table that doesn't answer must not hold up the exit.
const LEAVE_TIMEOUT: StdDuration = StdDuration::from_secs(5);
const CLASS_BUDGET_PRESSURE_AFTER: StdDuration = StdDuration::from_secs(5);
const CLASS_BUDGET_WARNING_COOLDOWN: StdDuration = StdDuration::from_secs(60);
/// The span a node's recent peak use covers: longer than a burst of work,
/// shorter than a shift in load. The node reports that peak to the fleet's
/// ledger, so a burst that just ended costs it no connections.
pub(crate) const PEAK_WINDOW: StdDuration = StdDuration::from_secs(60);

#[cfg(test)]
mod admission_tests;
#[cfg(any(test, feature = "test-support"))]
mod test_support;
#[cfg(test)]
mod transaction_tests;
#[cfg(test)]
mod wait_tests;

#[cfg(any(test, feature = "test-support"))]
pub use test_support::TestConnections;

#[derive(Debug, Default)]
struct ClassPressure {
    // Equal clock readings still represent distinct acquisitions; dropping one
    // registration must not hide another waiter with the same start time.
    waiting: BTreeMap<Instant, usize>,
    // Observations also run on checkout: avoid scanning a saturated queue.
    waiter_count: usize,
    last_warning: Option<Instant>,
}

#[derive(Debug)]
struct ClassPressureSample {
    waiters: usize,
    longest_wait: StdDuration,
    warn: bool,
}

impl ClassPressure {
    fn register(&mut self, started: Instant) {
        *self.waiting.entry(started).or_default() += 1;
        self.waiter_count += 1;
    }

    fn complete(&mut self, started: Instant) {
        let count = self
            .waiting
            .get_mut(&started)
            .expect("a class waiter must complete its own registration");
        *count -= 1;
        if *count == 0 {
            self.waiting.remove(&started);
        }
        self.waiter_count -= 1;
    }

    fn observe(&mut self, now: Instant) -> ClassPressureSample {
        let longest_wait = self
            .waiting
            .first_key_value()
            .map_or(StdDuration::ZERO, |(started, _)| {
                now.saturating_duration_since(*started)
            });
        let warn = longest_wait >= CLASS_BUDGET_PRESSURE_AFTER
            && self.last_warning.is_none_or(|last| {
                now.saturating_duration_since(last) >= CLASS_BUDGET_WARNING_COOLDOWN
            });
        if warn {
            // Observation and reservation happen under one class mutex. Keep
            // this history when the queue drains, or flapping bypasses the cap.
            self.last_warning = Some(now);
        }
        ClassPressureSample {
            waiters: self.waiter_count,
            longest_wait,
            warn,
        }
    }
}

#[derive(Debug)]
struct ClassWaiter {
    pressure: Arc<Mutex<ClassPressure>>,
    started: Instant,
    label: DbClassLabel,
    /// When the wait began on Tokio's clock, for the class's histogram.
    arrived: TokioInstant,
    /// Times this wait for the engine's start admission, if its class counts.
    _timer: Option<WorkTimer>,
}

impl ClassWaiter {
    fn new(
        pressure: Arc<Mutex<ClassPressure>>,
        label: DbClassLabel,
        arrived: TokioInstant,
        timer: Option<WorkTimer>,
    ) -> Self {
        let started = Instant::now();
        pressure
            .lock()
            .expect("class pressure lock poisoned")
            .register(started);
        metrics::increment_dsql_pool_waiting(label);
        Self {
            pressure,
            started,
            label,
            arrived,
            _timer: timer,
        }
    }
}

impl Drop for ClassWaiter {
    fn drop(&mut self) {
        // Here, and not where a connection is granted: a wait that is given up
        // is a wait too, and under overload the longest ones end that way.
        metrics::record_dsql_class_permit_wait_duration(self.label, self.arrived.elapsed());
        // Acquisition futures can be cancelled without returning through
        // `acquire`; stale registrations would manufacture permanent pressure.
        self.pressure
            .lock()
            .expect("class pressure lock poisoned")
            .complete(self.started);
        metrics::decrement_dsql_pool_waiting(self.label);
    }
}

/// The most of a value over the last [`PEAK_WINDOW`].
///
/// Keeps only the samples that can still be the most: each new sample drops
/// every older one it equals or beats, so the front is the window's most and
/// the samples stay few however often the value changes.
#[derive(Debug, Default)]
pub(crate) struct WindowMax {
    samples: VecDeque<(TokioInstant, usize)>,
}

impl WindowMax {
    pub(crate) fn record(&mut self, now: TokioInstant, value: usize) {
        while self
            .samples
            .back()
            .is_some_and(|(_, sampled)| *sampled <= value)
        {
            self.samples.pop_back();
        }
        self.samples.push_back((now, value));
        self.expire(now);
    }

    /// The most recorded within the window before `now`, or 0.
    pub(crate) fn most(&mut self, now: TokioInstant) -> usize {
        self.expire(now);
        self.samples.front().map_or(0, |(_, value)| *value)
    }

    fn expire(&mut self, now: TokioInstant) {
        while self
            .samples
            .front()
            .is_some_and(|(at, _)| now.saturating_duration_since(*at) >= PEAK_WINDOW)
        {
            self.samples.pop_front();
        }
    }
}

/// The operation classes, in the order in which waiting classes take turns.
///
/// `control` leads: a renewal that comes too late loses a shard, and with it
/// every answer that shard owes. The classes a client waits for follow, then
/// the work that only catches up.
const CLASSES: [DbClass; 5] = [
    DbClass::Control,
    DbClass::Commit,
    DbClass::Read,
    DbClass::Projection,
    DbClass::Maintenance,
];

/// The refusal of a checkout for good. Its `reason` says for the logs which part
/// of this node closed; [`StorageClosed`] tells the caller's code what it means.
fn closed(reason: &'static str) -> anyhow::Error {
    anyhow::anyhow!(reason).context(StorageClosed)
}

/// The refusal once shutdown has closed admission or the reservoir. It is
/// [`closed`] for callers, with the reservoir's own error underneath for those
/// that tell a pool that is closed from one that is empty.
fn pool_closed() -> anyhow::Error {
    anyhow::Error::new(ReservoirError::Closed).context(StorageClosed)
}

/// A class's place in [`CLASSES`].
const fn class_index(class: DbClass) -> usize {
    match class {
        DbClass::Control => 0,
        DbClass::Commit => 1,
        DbClass::Read => 2,
        DbClass::Projection => 3,
        DbClass::Maintenance => 4,
    }
}

/// Whether a client's start would wait in the line of `class`. A start reads
/// its workflow id and then commits, so its two lines are the ones the start
/// limit looks at.
const fn a_start_waits_in_line_of(class: DbClass) -> bool {
    matches!(class, DbClass::Commit | DbClass::Read)
}

/// Whose turn it is among the classes that wait.
///
/// Each turn goes to the first class with a waiter after the class served
/// last, in the order of [`CLASSES`]. So the earliest waiter of a class is
/// served before any other class is served twice, whatever number of
/// operations the others have waiting. Strict priority would not give that:
/// the renewals of a node with many shards could take every connection that
/// frees.
///
/// `projection` takes a turn only every second round while others wait. No
/// client waits for a projector, and the work it copies into visibility is
/// durable already, so it gives half its share to those who do have someone
/// waiting.
#[derive(Debug, Default)]
struct Turns {
    /// Where the search for the next class starts: after the one served last.
    next: usize,
    /// `projection` took its turn and has not been passed over since.
    projection_served: bool,
}

impl Turns {
    /// The class whose turn it is among those that `waits` picks, or `None`
    /// when none waits.
    fn take(&mut self, waits: impl Fn(DbClass) -> bool) -> Option<DbClass> {
        let others_wait = CLASSES
            .into_iter()
            .any(|class| class != DbClass::Projection && waits(class));
        for step in 0..CLASSES.len() {
            let index = (self.next + step) % CLASSES.len();
            let class = CLASSES[index];
            if class == DbClass::Projection && others_wait && self.projection_served {
                // Passed over once for the turn it took, whether or not it
                // has a waiter now. With no other class waiting it takes every
                // turn: passing it over would leave a connection free.
                self.projection_served = false;
                continue;
            }
            if waits(class) {
                self.next = (index + 1) % CLASSES.len();
                if class == DbClass::Projection {
                    self.projection_served = true;
                }
                return Some(class);
            }
        }
        None
    }
}

/// An operation in its class's line. The grant carries the admission itself,
/// so a waiter that gives up at any moment, even as its grant is on the way,
/// gives the admission back by dropping it.
#[derive(Debug)]
struct Waiter {
    ticket: u64,
    grant: oneshot::Sender<ClassPermit>,
}

/// What one lock guards: the connections each class has in use, the lines, and
/// whose turn it is. The connections held are read under the same lock.
#[derive(Debug, Default)]
struct AdmissionState {
    in_use: [usize; CLASSES.len()],
    /// One line for each class, first in, first out.
    lines: [VecDeque<Waiter>; CLASSES.len()],
    turns: Turns,
    next_ticket: u64,
    closed: bool,
}

impl AdmissionState {
    /// Whether the node holds a connection that no admitted operation uses.
    ///
    /// The admitted can outnumber the connections held for a moment, when a
    /// ready connection dies after an operation was admitted on it. Nothing is
    /// admitted until enough of them have finished.
    fn has_free(&self, held: usize) -> bool {
        self.in_use.iter().sum::<usize>() < held
    }

    /// Admit a waiter for each free connection, one at a time in the order of
    /// their turns, and hand back who was admitted, to be told once the lock
    /// is released.
    ///
    /// On return either no connection is free or no one waits, so a free
    /// connection and a waiter never outlast the lock that saw both.
    fn grant(&mut self, held: usize) -> Vec<(DbClass, Waiter)> {
        let mut granted = Vec::new();
        while self.has_free(held) {
            let lines = &self.lines;
            let Some(class) = self
                .turns
                .take(|class| !lines[class_index(class)].is_empty())
            else {
                break;
            };
            let index = class_index(class);
            let waiter = self.lines[index]
                .pop_front()
                .expect("a class takes a turn only while an operation of it waits");
            self.in_use[index] += 1;
            granted.push((class, waiter));
        }
        granted
    }

    /// Put an operation at the end of its class's line.
    fn queue(&mut self, class: DbClass, grant: oneshot::Sender<ClassPermit>) -> u64 {
        if self.lines.iter().all(VecDeque::is_empty) {
            // No one waited until now, so no class is owed a turn, and the
            // turns start afresh at `control`.
            self.turns = Turns::default();
        }
        let ticket = self.next_ticket;
        self.next_ticket += 1;
        self.lines[class_index(class)].push_back(Waiter { ticket, grant });
        ticket
    }
}

/// Operation-class admission over the connections a node holds.
///
/// An operation is admitted at once while the node holds a connection that no
/// admitted operation uses, whatever its class and whatever any class used
/// before. While every connection is in use it waits in its class's line, and
/// the classes that wait take turns at the connections that free (`Turns`).
/// The earliest waiter of `control`, `commit`, `read` or `maintenance` is
/// admitted by the time five connections have freed, and the earliest of
/// `projection` by the time nine have.
///
/// An operation holds at most one admission at a time: one that took a second
/// while holding the first could wait forever on itself, so an operation that
/// runs several statements runs them on the connection it holds.
#[derive(Debug)]
pub struct ClassAdmission {
    state: Mutex<AdmissionState>,
    supply: Arc<LiveCount>,
    /// The reservoir's count of callers waiting, which the refiller and the
    /// ledger read: a caller waiting for admission waits for a connection.
    demand: Arc<Demand>,
    pressure: HashMap<DbClass, Arc<Mutex<ClassPressure>>>,
    /// Where commits' and reads' waits are kept for the engine's start
    /// admission.
    signals: Arc<StorageSignals>,
}

/// One admitted operation's place, released when it drops.
#[derive(Debug)]
pub struct ClassPermit {
    admission: Arc<ClassAdmission>,
    class: DbClass,
}

impl Drop for ClassPermit {
    fn drop(&mut self) {
        self.admission.release(self.class);
    }
}

impl ClassAdmission {
    /// Admission over the connections `supply` counts as held, counting its
    /// waiters in `demand`.
    pub(crate) fn new(supply: Arc<LiveCount>, demand: Arc<Demand>) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(AdmissionState::default()),
            supply,
            demand,
            pressure: CLASSES
                .into_iter()
                .map(|class| (class, Arc::new(Mutex::new(ClassPressure::default()))))
                .collect(),
            signals: Arc::new(StorageSignals::default()),
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, AdmissionState> {
        // Every critical section leaves the counts consistent.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The measurements this admission records into.
    pub fn signals(&self) -> &Arc<StorageSignals> {
        &self.signals
    }

    /// Admit one operation of `class`: at once while the node holds a free
    /// connection, and otherwise when its turn at a freed one comes.
    ///
    /// With a `deadline` it waits until then, however few connections the
    /// node holds: its caller loses more by giving up early than by waiting.
    /// Without one, a wait that lasts [`CHECKOUT_WAIT`] while the node holds
    /// fewer than its starting connections gives up: the node cannot connect,
    /// and no admitted operation will bring a connection back. Otherwise the
    /// wait lasts until its turn comes, as a wait for a busy pool does. Either
    /// way, giving up reports persistence capacity spent.
    ///
    /// Once admission is closed, every wait ends at once with
    /// [`ReservoirError::Closed`]. Cancellation leaves the counts as they
    /// were.
    pub async fn acquire(
        self: &Arc<Self>,
        class: DbClass,
        deadline: Option<TokioInstant>,
    ) -> Result<ClassPermit> {
        // Tokio's clock, which paused-time tests can move.
        let arrived = TokioInstant::now();
        let (earlier, queued) = {
            let mut state = self.lock();
            if state.closed {
                return Err(pool_closed());
            }
            let held = self.supply.held();
            // Those who wait come first. The connections held may have risen
            // since the last grant, with the watcher still to run.
            let earlier = state.grant(held);
            let queued = if state.has_free(held) {
                state.in_use[class_index(class)] += 1;
                None
            } else {
                let (grant, granted) = oneshot::channel();
                Some((state.queue(class, grant), granted))
            };
            (earlier, queued)
        };
        self.send(earlier);
        let Some((ticket, granted)) = queued else {
            // The near-zero wait counts too. A baseline learned only from the
            // operations that queued would be high, and the start limit's
            // target would excuse real queueing.
            let waited = arrived.elapsed();
            metrics::record_dsql_class_permit_wait_duration(db_class_label(class), waited);
            if a_start_waits_in_line_of(class) {
                self.signals.permit_wait.record(waited);
            }
            return Ok(self.permit(class));
        };
        // These end with the wait, however it ends: with a connection,
        // with an error, or because the caller dropped this future.
        let _waiter = ClassWaiter::new(
            Arc::clone(&self.pressure[&class]),
            db_class_label(class),
            arrived,
            a_start_waits_in_line_of(class).then(|| self.signals.permit_wait.begin()),
        );
        let _waiting = self.demand.wait();
        let _standing = stand_in_line();
        InLine {
            admission: self,
            class,
            ticket,
            granted,
        }
        .admitted(deadline)
        .await
    }

    /// The permit for an operation counted in `in_use`; dropping it takes the
    /// operation out of the count again.
    fn permit(self: &Arc<Self>, class: DbClass) -> ClassPermit {
        ClassPermit {
            admission: Arc::clone(self),
            class,
        }
    }

    fn release(self: &Arc<Self>, class: DbClass) {
        let granted = {
            let mut state = self.lock();
            let index = class_index(class);
            state.in_use[index] = state.in_use[index].saturating_sub(1);
            state.grant(self.supply.held())
        };
        self.send(granted);
    }

    /// Admit every waiter that a connection is free for, after the
    /// connections held changed.
    pub(crate) fn grant_waiting(self: &Arc<Self>) {
        let granted = self.lock().grant(self.supply.held());
        self.send(granted);
    }

    /// Hand each waiter the admission it was granted under the lock.
    ///
    /// Outside the lock, because a waiter that gave up meanwhile refuses its
    /// permit, and dropping a permit takes the lock to pass the connection on.
    fn send(self: &Arc<Self>, granted: Vec<(DbClass, Waiter)>) {
        for (class, waiter) in granted {
            drop(waiter.grant.send(self.permit(class)));
        }
    }

    /// Take a waiter out of its line; false if it is no longer there.
    fn withdraw(&self, class: DbClass, ticket: u64) -> bool {
        let mut state = self.lock();
        let line = &mut state.lines[class_index(class)];
        // Tickets rise along a line. Every waiter looks for its own as it
        // leaves, so a walk of the line would cost a long one its square.
        match line.binary_search_by_key(&ticket, |waiter| waiter.ticket) {
            Ok(position) => {
                line.remove(position);
                true
            }
            Err(_) => false,
        }
    }

    /// Refuse every later admission and every waiter.
    fn close(&self) {
        let waiters: Vec<Waiter> = {
            let mut state = self.lock();
            state.closed = true;
            state
                .lines
                .iter_mut()
                .flat_map(|line| line.drain(..))
                .collect()
        };
        // Dropping each sender wakes its waiter with an error.
        drop(waiters);
    }

    /// Report each class's connections in use and waiters, with the
    /// connections it may use, and warn about a class waiting under sustained
    /// pressure. A class may use every connection the node holds, so that
    /// number is the same for each.
    fn record_metrics(&self) {
        let (in_use, held) = {
            let state = self.lock();
            (state.in_use, self.supply.held())
        };
        let now = Instant::now();
        for class in CLASSES {
            let in_use = in_use[class_index(class)];
            let pressure = self.pressure[&class]
                .lock()
                .expect("class pressure lock poisoned")
                .observe(now);
            metrics::record_dsql_pool_class_admission(
                db_class_label(class),
                held,
                in_use,
                pressure.waiters,
            );
            // Only a still-pending wait of at least five seconds signals
            // pressure; the per-class reservation caps warnings at one per
            // minute even across recovery.
            if pressure.warn {
                tracing::warn!(
                    class = db_class_label(class).as_str(),
                    in_use,
                    held_connections = held,
                    waiters = pressure.waiters,
                    longest_wait_seconds = pressure.longest_wait.as_secs_f64(),
                    pressure_after_seconds = CLASS_BUDGET_PRESSURE_AFTER.as_secs(),
                    warning_cooldown_seconds = CLASS_BUDGET_WARNING_COOLDOWN.as_secs(),
                    "DSQL class admission is under sustained pressure: every connection this \
                     node holds is in use"
                );
            }
        }
    }

    #[cfg(test)]
    fn in_use(&self, class: DbClass) -> usize {
        self.lock().in_use[class_index(class)]
    }

    /// The operations of `class` that wait for a connection, for tests.
    #[cfg(any(test, feature = "test-support"))]
    pub fn waiting(&self, class: DbClass) -> usize {
        self.lock().lines[class_index(class)].len()
    }

    /// Whether an operation waits though a connection is free, for tests. A
    /// connection that has just opened may show so until the supply watcher
    /// grants it, a moment later.
    #[cfg(any(test, feature = "test-support"))]
    fn waits_beside_a_free_connection(&self) -> bool {
        let state = self.lock();
        state.lines.iter().any(|line| !line.is_empty()) && state.has_free(self.supply.held())
    }
}

/// An operation waiting in its class's line, which it leaves when dropped.
struct InLine<'a> {
    admission: &'a Arc<ClassAdmission>,
    class: DbClass,
    ticket: u64,
    granted: oneshot::Receiver<ClassPermit>,
}

impl InLine<'_> {
    /// Wait until the operation's turn comes, or until its wait has lasted as
    /// long as [`ClassAdmission::acquire`] says.
    async fn admitted(mut self, deadline: Option<TokioInstant>) -> Result<ClassPermit> {
        loop {
            let until = deadline.unwrap_or_else(|| TokioInstant::now() + CHECKOUT_WAIT);
            match tokio::time::timeout_at(until, &mut self.granted).await {
                Ok(granted) => return granted.map_err(|_closed| pool_closed()),
                // A node holding its starting connections or more can
                // connect: a connection comes back, or one opens.
                Err(_elapsed)
                    if deadline.is_none() && self.admission.supply.held() >= MIN_TARGET => {}
                Err(_elapsed) => {
                    if self.admission.withdraw(self.class, self.ticket) {
                        metrics::record_dsql_pool_empty_reservoir();
                        return Err(capacity_exhausted());
                    }
                    // Out of the line already: its grant is sent or on its
                    // way, or admission closed. Either tells it at once.
                    return (&mut self.granted).await.map_err(|_closed| pool_closed());
                }
            }
        }
    }
}

impl Drop for InLine<'_> {
    fn drop(&mut self) {
        // One that was granted is no longer in the line. If its caller gave
        // up before it saw the grant, the permit is dropped with the channel,
        // or refused by it, and the connection goes to the next in turn.
        self.admission.withdraw(self.class, self.ticket);
    }
}

/// No connection came in time. The typed context lets the edge answer as
/// v1.32.0 does when persistence capacity is spent, and the reservoir's error
/// stays underneath for callers that retry on it.
fn capacity_exhausted() -> anyhow::Error {
    anyhow::Error::new(ReservoirError::Empty).context(PersistenceCapacityExhausted)
}

/// How a director runs its reservoir: as one node of a `tokeirad` fleet, or
/// as the embedded engine, which owns its cluster and drains its checkouts
/// within its host's deadline when it stops.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Distributed,
    Embedded,
}

#[derive(Debug)]
pub struct DsqlConnectionDirector {
    reservoir: Arc<Reservoir>,
    mode: Mode,
    /// Operation-class admission over the reservoir's connections.
    admission: Arc<ClassAdmission>,
    /// See [`Self::wakes`].
    wakes: Arc<StoreWakes>,
    /// See [`Self::commit_concurrency_ceiling`].
    commit_ceiling: usize,
    /// Number of permits currently holding a physical connection.
    in_flight: Arc<AtomicUsize>,
    /// Notified as permits drop, for the embedded drain on shutdown.
    in_flight_changed: Arc<Notify>,
    /// Embedded-only admission state; a distributed node stops by aborting
    /// its reservoir's tasks and leaving the ledger.
    accepting: AtomicBool,
    admission_lock: AsyncMutex<()>,
    /// Owner admission: the managed embedded engine's claim, or a distributed
    /// node's single-node claim when it has no controller. A director with no
    /// gate keeps its established acquisition path.
    ownership_gate: StdRwLock<Option<OwnershipAdmissionGate>>,
    /// Tracks long-lived checkouts without using stack traces or raw call-site
    /// strings as labels. The call-site dimension is derived from `DbClass`.
    leak_tracker: Arc<CheckoutLeakTracker>,
    /// Periodic reporter for class and reservoir snapshots, the leak
    /// detector, and the task that admits waiters as connections arrive.
    tasks: Vec<JoinHandle<()>>,
}

impl DsqlConnectionDirector {
    /// Start a fleet node's director over `reservoir`.
    pub fn start(reservoir: Reservoir) -> Result<Self> {
        Ok(Self::over(reservoir, Mode::Distributed))
    }

    /// Start the embedded engine's director over `reservoir`: the same
    /// admission and checkout, with a drain on shutdown.
    pub(crate) fn start_embedded(reservoir: Reservoir) -> Result<Self> {
        Ok(Self::over(reservoir, Mode::Embedded))
    }

    fn over(reservoir: Reservoir, mode: Mode) -> Self {
        let commit_ceiling = reservoir.concurrency_ceiling();
        let reservoir = Arc::new(reservoir);
        let admission =
            ClassAdmission::new(Arc::clone(reservoir.live()), Arc::clone(reservoir.demand()));
        let in_flight = Arc::new(AtomicUsize::new(0));
        let leak_tracker = Arc::new(CheckoutLeakTracker::default());
        let tasks = vec![
            spawn_periodic_reporter(
                Arc::clone(&admission),
                Arc::clone(&reservoir),
                Arc::clone(&in_flight),
            ),
            spawn_leak_detector(Arc::clone(&leak_tracker)),
            spawn_supply_watcher(Arc::clone(&admission), Arc::clone(reservoir.live())),
        ];
        Self {
            reservoir,
            mode,
            admission,
            wakes: Arc::default(),
            commit_ceiling,
            in_flight,
            in_flight_changed: Arc::new(Notify::new()),
            accepting: AtomicBool::new(true),
            admission_lock: AsyncMutex::new(()),
            ownership_gate: StdRwLock::new(None),
            leak_tracker,
            tasks,
        }
    }

    /// The DSQL measurements this director's admissions and its repository's
    /// commits record into, for the engine's start admission to drain.
    pub fn signals(&self) -> Arc<StorageSignals> {
        Arc::clone(self.admission.signals())
    }

    /// What tells this process's background loops of the rows that this process writes.
    ///
    /// Every repository over this director shares it, because a process has one director,
    /// also when it builds its repositories a second time.
    pub fn wakes(&self) -> Arc<StoreWakes> {
        Arc::clone(&self.wakes)
    }

    /// Warm connections available for immediate checkout, reported to the
    /// placement controller as this node's connection headroom.
    pub fn ready_connections(&self) -> usize {
        self.reservoir.ready_count()
    }

    /// The connections this node holds now, whether they are in use or not.
    /// Background work takes its share of these, not of the target: a node
    /// that has just started, or can't connect, has fewer.
    pub fn held_connections(&self) -> usize {
        self.reservoir.held()
    }

    /// The operations of every class that wait for a connection now. While
    /// there are any, work that can wait should leave the pool to them.
    pub fn waiting_operations(&self) -> usize {
        self.reservoir.demand().waiting()
    }

    /// The most connections this node should hold now: the lower of its
    /// allocation from the fleet's ledger and what its process allows.
    pub fn reservoir_target(&self) -> usize {
        self.reservoir.target()
    }

    /// The most commits this director can ever admit at once.
    ///
    /// It is the process's connection allowance at startup, capped by the
    /// fleet ceiling, and fixed for the director's life, which lets callers
    /// size structures once; class admission still gates every commit
    /// against the connections the node holds.
    pub fn commit_concurrency_ceiling(&self) -> usize {
        self.commit_ceiling
    }

    /// Install the gate of the owner claim that this process holds.
    ///
    /// The shared gate makes loss of the DSQL owner claim close subsequent
    /// physical connection checkouts, and for the embedded engine its
    /// in-process RPC boundary too. Both modes honour it the same way.
    ///
    /// The gate of an earlier hold is replaced once that one is closed for good
    /// and nothing that it admitted goes on. Before that this fails: a commit
    /// that belongs to the earlier hold could count as one of the new hold,
    /// although another process may have owned the store in between. A task
    /// that is left from the earlier hold would pass the new gate, so the
    /// caller ends all of them first.
    pub fn install_ownership_gate(&self, gate: OwnershipAdmissionGate) -> Result<()> {
        let mut installed = self
            .ownership_gate
            .write()
            .expect("DSQL ownership gate lock poisoned");
        install_gate(&mut installed, gate)
    }

    /// Acquire a control connection, waiting for it until `deadline` however
    /// few connections the node holds.
    ///
    /// For work that a node must not give up while there is time: the renewal
    /// of a shard's lease, the acquisition of the owner claim, and the schema
    /// step of a start. Other control work states no deadline and gives up after
    /// a second on a node that cannot connect.
    pub async fn acquire_control(&self, deadline: TokioInstant) -> Result<DsqlPermit> {
        self.acquire_with(DbClass::Control, true, Some(deadline))
            .await
    }

    /// Acquire a control connection past the owner gate: for the owner claim's
    /// own renewals, for its conditional release once ordinary admission has
    /// closed, and for a process that has given up one claim and waits for the
    /// next, while the gate of the first is still installed. It waits as
    /// [`Self::acquire_control`] does.
    ///
    /// This narrow seam bypasses only the owner gate. Director shutdown
    /// admission, class admission and the reservoir still apply.
    pub async fn acquire_shutdown_control(&self, deadline: TokioInstant) -> Result<DsqlPermit> {
        self.acquire_with(DbClass::Control, false, Some(deadline))
            .await
    }

    pub async fn shutdown(&self) -> Result<()> {
        match self.mode {
            Mode::Distributed => self.stop_at_once().await,
            Mode::Embedded => {
                self.shutdown_with_deadline(Instant::now() + EMBEDDED_SHUTDOWN_TIMEOUT)
                    .await
            }
        }
    }

    /// Stop a fleet node's director: end every wait for a connection, close
    /// the idle ones, and leave the ledger, for which its table has
    /// [`LEAVE_TIMEOUT`]. Connections in use close as their permits drop.
    async fn stop_at_once(&self) -> Result<()> {
        // First, so that no one waits on for a connection that can no longer
        // open. A wait with a deadline would last until then, and one without
        // on a node that holds its starting connections would never end.
        self.admission.close();
        self.stop_tasks();
        let reason = match tokio::time::timeout(LEAVE_TIMEOUT, self.reservoir.shutdown()).await {
            Ok(Ok(())) => return Ok(()),
            Ok(Err(error)) => error.to_string(),
            Err(_) => format!("no answer within {LEAVE_TIMEOUT:?}"),
        };
        // Not an error of the stop: the node is out of the way either way, and
        // its entry lapses.
        tracing::warn!(
            reason,
            "this node stopped without leaving the DSQL connection ledger, so the other nodes can \
             use its allocation only once its entry lapses"
        );
        Ok(())
    }

    /// Close admission, drain the connections checked out, and leave the
    /// ledger, all within `deadline`. A fleet node stops at once.
    pub async fn shutdown_with_deadline(&self, deadline: Instant) -> Result<()> {
        if self.mode == Mode::Distributed {
            return self.stop_at_once().await;
        }
        {
            let _guard = self.admission_lock.lock().await;
            self.accepting.store(false, Ordering::Release);
        }
        self.admission.close();
        self.stop_tasks();
        self.reservoir.begin_shutdown();

        while self.in_flight.load(Ordering::Acquire) != 0 {
            let notified = self.in_flight_changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.in_flight.load(Ordering::Acquire) == 0 {
                break;
            }
            let now = Instant::now();
            if now >= deadline
                || tokio::time::timeout(deadline.saturating_duration_since(now), notified)
                    .await
                    .is_err()
            {
                bail!(
                    "timed out draining {} checked-out embedded DSQL connections",
                    self.in_flight.load(Ordering::Acquire)
                );
            }
        }

        let now = Instant::now();
        if now >= deadline {
            bail!("timed out shutting down embedded DSQL connection resources");
        }
        // An embedded engine's ledger is in its own memory, so an entry that
        // stays there keeps nothing from anyone.
        tokio::time::timeout(
            deadline.saturating_duration_since(now),
            self.reservoir.leave(),
        )
        .await
        .map(drop)
        .map_err(|_| anyhow::anyhow!("timed out shutting down embedded DSQL resources"))
    }

    #[cfg(test)]
    pub(crate) fn reservoir_for_tests(&self) -> &Reservoir {
        &self.reservoir
    }

    /// [`Reservoir::filled_for_tests`] for this director's reservoir: the
    /// connections held once it reached its fill level, or those held when
    /// `within` ran out.
    #[cfg(feature = "dsql-integration")]
    pub async fn filled_for_tests(&self, within: std::time::Duration) -> Result<usize, usize> {
        self.reservoir.filled_for_tests(within).await
    }

    /// [`Reservoir::prepared_statements_for_tests`] for this director's
    /// reservoir.
    #[cfg(feature = "dsql-integration")]
    pub async fn prepared_statements_for_tests(
        &self,
        within: std::time::Duration,
    ) -> Result<(usize, usize)> {
        self.reservoir.prepared_statements_for_tests(within).await
    }

    fn stop_tasks(&self) {
        for task in &self.tasks {
            task.abort();
        }
    }

    async fn acquire_with(
        &self,
        class: DbClass,
        enforce_ownership: bool,
        deadline: Option<TokioInstant>,
    ) -> Result<DsqlPermit> {
        let operation = hold_admission();
        if self.mode == Mode::Embedded && !self.accepting.load(Ordering::Acquire) {
            return Err(closed("embedded DSQL connection director is closed"));
        }
        // Class admission, then a checkout, each bounded by the deadline or,
        // without one, by `CHECKOUT_WAIT`. An installed owner gate admits the
        // checkout first and holds its admission until the permit drops.
        let ownership_gate = enforce_ownership
            .then(|| {
                self.ownership_gate
                    .read()
                    .expect("DSQL ownership gate lock poisoned")
                    .clone()
            })
            .flatten();
        let ownership_guard = ownership_gate
            .as_ref()
            .map(OwnershipAdmissionGate::admit)
            .transpose()
            .map_err(|refused| anyhow::Error::new(refused).context(StorageClosed))?;
        let started = Instant::now();
        let mut class_permit = Some(self.admission.acquire(class, deadline).await?);
        // Admission may have waited while the gate closed: a closed gate
        // starts no checkout, though the admission it counted drains normally.
        if ownership_gate
            .as_ref()
            .is_some_and(|gate| gate.state() != OwnershipAdmissionState::Open)
        {
            return Err(closed("DSQL connection admission is closed"));
        }
        // A reservoir still empty when the wait ends is backpressure: the
        // admission drops with this frame, unless the checkout sent it to the
        // settler with a connection whose ping was cut short.
        let checkout_deadline = deadline.unwrap_or_else(|| TokioInstant::now() + CHECKOUT_WAIT);
        let entry = self
            .reservoir
            .checkout_until(checkout_deadline, &mut class_permit)
            .await
            .map_err(|error| match error {
                ReservoirError::Empty => capacity_exhausted(),
                ReservoirError::Closed => pool_closed(),
            })?;
        let return_path = self.reservoir.return_path();
        let in_flight = if self.mode == Mode::Embedded {
            // Checked under the lock shutdown takes, so a checkout never
            // lands after the drain counted the connections out.
            let _admission = self.admission_lock.lock().await;
            if !self.accepting.load(Ordering::Acquire)
                || ownership_gate
                    .as_ref()
                    .is_some_and(|gate| gate.state() != OwnershipAdmissionState::Open)
            {
                return_path.give_back(entry, class_permit);
                return Err(closed("embedded DSQL connection admission is closed"));
            }
            self.in_flight.fetch_add(1, Ordering::AcqRel) + 1
        } else {
            self.in_flight.fetch_add(1, Ordering::AcqRel) + 1
        };
        metrics::record_dsql_pool_checkout_duration(db_class_label(class), started.elapsed());
        metrics::set_dsql_reservoir_in_flight(in_flight);
        metrics::set_dsql_reservoir_utilization_ratio(in_flight, self.reservoir.ready_count());
        let leak_checkout = self.leak_tracker.track(class, Instant::now());
        note_checkout(&entry.flags);
        Ok(DsqlPermit {
            class,
            entry: Some(entry),
            class_permit,
            return_path,
            director_in_flight: Arc::clone(&self.in_flight),
            in_flight_changed: Arc::clone(&self.in_flight_changed),
            leak_tracker: Arc::clone(&self.leak_tracker),
            leak_checkout,
            marked_bad: false,
            unsettled: false,
            _ownership_guard: ownership_guard,
            _operation: operation,
        })
    }
}

#[async_trait]
impl ConnectionDirector for DsqlConnectionDirector {
    type Permit = DsqlPermit;

    async fn acquire(&self, class: DbClass) -> Result<DsqlPermit> {
        self.acquire_with(class, true, None).await
    }
}

impl Drop for DsqlConnectionDirector {
    fn drop(&mut self) {
        self.stop_tasks();
    }
}

/// See [`DsqlConnectionDirector::install_ownership_gate`].
fn install_gate(
    installed: &mut Option<OwnershipAdmissionGate>,
    gate: OwnershipAdmissionGate,
) -> Result<()> {
    if installed.as_ref().is_some_and(|earlier| !earlier.retire()) {
        bail!("DSQL ownership admission is already installed");
    }
    *installed = Some(gate);
    Ok(())
}

#[async_trait]
pub(crate) trait DsqlConnectionAcquirer: std::fmt::Debug + Send + Sync {
    async fn acquire(&self, class: DbClass) -> Result<DsqlPermit>;

    /// See [`DsqlConnectionDirector::acquire_control`]. Test acquirers never
    /// wait, so the deadline says nothing to them.
    async fn acquire_control(&self, _deadline: TokioInstant) -> Result<DsqlPermit> {
        self.acquire(DbClass::Control).await
    }

    /// See [`DsqlConnectionDirector::commit_concurrency_ceiling`]. Test
    /// acquirers have no class admission and report none.
    fn commit_concurrency_ceiling(&self) -> Option<usize> {
        None
    }
}

#[async_trait]
impl DsqlConnectionAcquirer for DsqlConnectionDirector {
    async fn acquire(&self, class: DbClass) -> Result<DsqlPermit> {
        ConnectionDirector::acquire(self, class).await
    }

    async fn acquire_control(&self, deadline: TokioInstant) -> Result<DsqlPermit> {
        DsqlConnectionDirector::acquire_control(self, deadline).await
    }

    fn commit_concurrency_ceiling(&self) -> Option<usize> {
        Some(DsqlConnectionDirector::commit_concurrency_ceiling(self))
    }
}

#[derive(Clone, Copy, Debug)]
struct CheckoutLeak {
    id: u64,
    class: DbClass,
    call_site: &'static str,
}

#[derive(Debug)]
struct CheckoutLeakEntry {
    checkout: CheckoutLeak,
    started_at: Instant,
    suspected: bool,
}

#[derive(Debug, Default)]
struct CheckoutLeakTracker {
    next_id: AtomicU64,
    entries: Mutex<HashMap<u64, CheckoutLeakEntry>>,
}

impl CheckoutLeakTracker {
    fn track(&self, class: DbClass, started_at: Instant) -> CheckoutLeak {
        let checkout = CheckoutLeak {
            id: self.next_id.fetch_add(1, Ordering::AcqRel),
            class,
            call_site: checkout_call_site(class),
        };
        let mut entries = self.entries.lock().expect("checkout leak tracker poisoned");
        entries.insert(
            checkout.id,
            CheckoutLeakEntry {
                checkout,
                started_at,
                suspected: false,
            },
        );
        checkout
    }

    fn scan(&self, now: Instant, suspect_after: StdDuration) -> Vec<CheckoutLeak> {
        let mut entries = self.entries.lock().expect("checkout leak tracker poisoned");
        let mut newly_suspected = Vec::new();
        for entry in entries.values_mut() {
            if !entry.suspected && now.duration_since(entry.started_at) >= suspect_after {
                entry.suspected = true;
                newly_suspected.push(entry.checkout);
            }
        }
        newly_suspected
    }

    fn complete(&self, checkout: CheckoutLeak) {
        let removed = {
            let mut entries = self.entries.lock().expect("checkout leak tracker poisoned");
            entries.remove(&checkout.id)
        };
        let Some(entry) = removed else {
            return;
        };
        if entry.suspected {
            metrics::resolve_dsql_connection_leak_suspect(
                db_class_label(entry.checkout.class),
                entry.checkout.call_site,
                entry.started_at.elapsed(),
            );
        }
    }

    #[cfg(test)]
    fn active_count(&self) -> usize {
        self.entries
            .lock()
            .expect("checkout leak tracker poisoned")
            .len()
    }
}

/// An admitted reservoir connection, given back when the permit drops.
/// Start transactions through this permit so an interrupted start cannot
/// leave an untracked server transaction for the next borrower.
#[derive(Debug)]
pub struct DsqlPermit {
    /// Operation class that consumed this permit.
    pub class: DbClass,
    /// The checked-out connection and what the reservoir knows about it.
    ///
    /// The `Option` is required because `Drop` only receives `&mut self`;
    /// taking the entry lets the permit give it back without unsafe code or
    /// an explicit close API.
    entry: Option<ReservoirEntry>,
    /// The class admission, which travels back with the connection and is
    /// released once the connection is checkable-out again (`reservoir`).
    class_permit: Option<ClassPermit>,
    return_path: ReturnPath,
    /// Shared in-flight counter owned by the director.
    director_in_flight: Arc<AtomicUsize>,
    in_flight_changed: Arc<Notify>,
    leak_tracker: Arc<CheckoutLeakTracker>,
    leak_checkout: CheckoutLeak,
    /// Caller-set flag that retires the connection when it comes back.
    marked_bad: bool,
    /// Set while a transaction start is in flight, and left set if it was
    /// interrupted, so the settler settles the connection.
    unsettled: bool,
    /// Owner admission held for the checkout lifetime, when a gate is installed.
    _ownership_guard: Option<OwnershipAdmissionPermit>,
    /// Notes in the operation's scope that it holds an admission, in builds
    /// that check for a second.
    _operation: Option<HeldAdmission>,
}

impl DsqlPermit {
    fn entry(&mut self) -> Result<&mut ReservoirEntry> {
        self.entry
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("DSQL permit connection already returned"))
    }

    /// Borrow the connection for statements outside a new transaction.
    /// Use [`Self::begin`] or [`Self::begin_read_only`] for transaction startup;
    /// starting through the raw connection bypasses the cancellation guard.
    pub fn connection(&mut self) -> Result<&mut PgConnection> {
        Ok(&mut self.entry()?.connection)
    }

    /// Start a write transaction, settling this connection if startup fails or
    /// is cancelled. A returned transaction retains SQLx's rollback-on-drop.
    pub async fn begin(&mut self) -> Result<Transaction<'_, Postgres>> {
        Ok(self.begin_write().await?)
    }

    // Recording needs the original SQLSTATE to decide whether to retry.
    #[allow(clippy::disallowed_methods)] // The permit guards this raw start against cancellation.
    pub(super) async fn begin_write(&mut self) -> Result<Transaction<'_, Postgres>, sqlx::Error> {
        let entry = self.entry.as_mut().ok_or_else(|| {
            sqlx::Error::Protocol("DSQL permit connection already returned".into())
        })?;
        guard_transaction_start(&mut self.unsettled, entry.connection.begin()).await
    }

    /// Start a repeatable-read, read-only snapshot with the same cancellation
    /// guarantee as [`Self::begin`].
    #[allow(clippy::disallowed_methods)] // The permit guards this raw start against cancellation.
    pub async fn begin_read_only(&mut self) -> Result<Transaction<'_, Postgres>> {
        let entry = self
            .entry
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("DSQL permit connection already returned"))?;
        Ok(guard_transaction_start(
            &mut self.unsettled,
            entry
                .connection
                .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY"),
        )
        .await?)
    }

    /// Retire this connection when the permit drops, even if a later
    /// statement succeeds.
    pub fn mark_bad(&mut self) {
        // Consumers call this when SQL usage indicates the connection should
        // not be reused. The actual discard happens on return, so callers
        // keep a simple RAII API.
        self.marked_bad = true;
    }
}

impl Drop for DsqlPermit {
    fn drop(&mut self) {
        let previous = self.director_in_flight.fetch_sub(1, Ordering::AcqRel);
        metrics::set_dsql_reservoir_in_flight(previous.saturating_sub(1));
        self.in_flight_changed.notify_waiters();
        self.leak_tracker.complete(self.leak_checkout);
        // Dropping the permit is the storage layer's "return connection" API.
        // The return path runs no I/O: it routes the connection to the ready
        // stack, the settler, or retirement.
        if let Some(mut entry) = self.entry.take() {
            entry.state = if self.marked_bad {
                EntryState::Retiring
            } else if self.unsettled {
                EntryState::Unsettled
            } else {
                EntryState::Ready
            };
            self.return_path.give_back(entry, self.class_permit.take());
        }
    }
}

/// Run a transaction start with the connection marked unsettled until it
/// succeeds.
///
/// SQLx 0.9.0 (`postgres/transaction.rs`) records a transaction's depth only
/// after `BEGIN` completes, and its rollback on cancellation does nothing at
/// depth zero, so an interrupted `BEGIN` can leave a server transaction SQLx
/// does not know of. The flag is set before polling and restored only on
/// success; a start that fails or is dropped leaves it set, and the permit
/// returns the connection to be settled. Dropping the permit still runs no
/// I/O.
async fn guard_transaction_start<T, E>(
    unsettled: &mut bool,
    start: impl Future<Output = std::result::Result<T, E>>,
) -> std::result::Result<T, E> {
    let previously = *unsettled;
    *unsettled = true;
    let transaction = start.await?;
    *unsettled = previously;
    Ok(transaction)
}

fn spawn_periodic_reporter(
    admission: Arc<ClassAdmission>,
    reservoir: Arc<Reservoir>,
    in_flight: Arc<AtomicUsize>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(5));
        loop {
            interval.tick().await;
            admission.record_metrics();
            let ready = reservoir.ready_count();
            let in_flight = in_flight.load(Ordering::Acquire);
            metrics::record_dsql_pool_connections_total(ready);
            metrics::set_dsql_reservoir_ready_connections(ready);
            metrics::set_dsql_reservoir_target_connections(reservoir.target());
            metrics::set_dsql_reservoir_in_flight(in_flight);
            metrics::set_dsql_reservoir_utilization_ratio(in_flight, ready);
        }
    })
}

/// Admit waiters as the connections held rise: a connection that opens frees
/// one for a waiter that no release would admit.
///
/// No waiter is missed. An operation joins its line under the admission lock
/// only when every connection held at that moment is in use. A connection
/// counted later notifies this task, registered before the grant it follows,
/// and the grant reads the count again under the same lock.
fn spawn_supply_watcher(admission: Arc<ClassAdmission>, live: Arc<LiveCount>) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let changed = live.held_changed();
            tokio::pin!(changed);
            // Registered before the grant, so a change during it is not missed.
            changed.as_mut().enable();
            admission.grant_waiting();
            changed.await;
        }
    })
}

fn spawn_leak_detector(leak_tracker: Arc<CheckoutLeakTracker>) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(LEAK_SCAN_INTERVAL);
        loop {
            interval.tick().await;
            for checkout in leak_tracker.scan(Instant::now(), LEAK_SUSPECT_AFTER) {
                metrics::record_dsql_connection_leak_detected(
                    db_class_label(checkout.class),
                    checkout.call_site,
                );
                tracing::warn!(
                    class = db_class_label(checkout.class).as_str(),
                    call_site = checkout.call_site,
                    suspect_after_seconds = LEAK_SUSPECT_AFTER.as_secs(),
                    "DSQL connection checkout exceeded leak suspicion deadline"
                );
            }
        }
    })
}

fn checkout_call_site(class: DbClass) -> &'static str {
    match class {
        DbClass::Control => "db_class_control",
        DbClass::Commit => "db_class_commit",
        DbClass::Read => "db_class_read",
        DbClass::Projection => "db_class_projection",
        DbClass::Maintenance => "db_class_maintenance",
    }
}

fn db_class_label(class: DbClass) -> DbClassLabel {
    match class {
        DbClass::Control => DbClassLabel::Control,
        DbClass::Commit => DbClassLabel::Commit,
        DbClass::Read => DbClassLabel::Read,
        DbClass::Projection => DbClassLabel::Projection,
        DbClass::Maintenance => DbClassLabel::Maintenance,
    }
}

#[cfg(test)]
mod tests {
    use std::{
        pin::Pin,
        task::{Context, Poll, Waker},
    };

    use metrics_util::debugging::{DebugValue, DebuggingRecorder};
    use proptest::prelude::*;

    use super::*;
    use crate::{
        answer::{Unanswered, answer_unless},
        dsql::{ReservoirConfig, reservoir::LiveCharge},
    };

    /// One more connection held in `live`, until its charge drops.
    pub(super) fn hold(live: &Arc<LiveCount>) -> LiveCharge {
        let mut charge = live.try_charge().expect("an unbounded count has room");
        charge.opened();
        charge
    }

    /// A supply of `held` connections, as charges the test holds.
    pub(super) fn holding(held: usize) -> (Arc<LiveCount>, Vec<LiveCharge>) {
        let live = LiveCount::new(usize::MAX);
        let charges = (0..held).map(|_| hold(&live)).collect();
        (live, charges)
    }

    pub(super) type Acquire = Pin<Box<dyn Future<Output = Result<ClassPermit>> + Send>>;

    pub(super) fn acquiring(admission: &Arc<ClassAdmission>, class: DbClass) -> Acquire {
        let admission = Arc::clone(admission);
        Box::pin(async move { admission.acquire(class, None).await })
    }

    /// A permit for `class`, where a connection is free.
    fn acquired(admission: &Arc<ClassAdmission>, class: DbClass) -> ClassPermit {
        poll(&mut acquiring(admission, class)).expect("a connection is free")
    }

    fn poll(acquire: &mut Acquire) -> Option<ClassPermit> {
        match acquire
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        {
            Poll::Ready(permit) => Some(permit.expect("admission stays open in this test")),
            Poll::Pending => None,
        }
    }

    #[test]
    fn a_gate_is_replaced_only_when_it_is_closed_and_empty() {
        let gate = || OwnershipAdmissionGate::new(OwnershipAdmissionState::Open);
        let replace = |earlier: &OwnershipAdmissionGate| {
            let mut installed = Some(earlier.clone());
            let replaced = install_gate(&mut installed, gate()).is_ok();
            // The one that is installed admits only if it is the new one.
            earlier.fence();
            assert_eq!(installed.expect("a gate").admit().is_ok(), replaced);
            replaced
        };
        let mut none = None;
        install_gate(&mut none, gate()).expect("there is none yet");
        assert!(none.is_some());

        assert!(!replace(&gate()), "open");
        for close in [
            OwnershipAdmissionGate::begin_closing,
            OwnershipAdmissionGate::fence,
        ] {
            let busy = gate();
            let commit = busy.admit().expect("it is open");
            close(&busy);
            assert!(!replace(&busy), "{:?} with a commit in it", busy.state());
            drop(commit);
            assert!(replace(&busy), "{:?} and empty", busy.state());
            let empty = gate();
            close(&empty);
            assert!(replace(&empty), "{:?} and empty", empty.state());
        }
    }

    #[tokio::test]
    async fn connections_one_class_has_used_are_open_to_every_other() {
        let (live, _charges) = holding(10);
        let admission = ClassAdmission::new(live, Arc::default());
        // Renewals that ran together took nine of ten connections a moment
        // ago, and none is running now.
        let renewals: Vec<_> = (0..9)
            .map(|_| poll(&mut acquiring(&admission, DbClass::Control)).expect("ten are free"))
            .collect();
        drop(renewals);
        let reads: Vec<_> = (0..10)
            .map(|_| {
                poll(&mut acquiring(&admission, DbClass::Read))
                    .expect("a read waited beside a free connection")
            })
            .collect();
        assert_eq!(admission.in_use(DbClass::Read), 10);
        drop(reads);
    }

    #[tokio::test]
    async fn a_full_flood_shares_the_freed_connections_by_turns() {
        let (live, _charges) = holding(1);
        let admission = ClassAdmission::new(live, Arc::default());
        let mut running = poll(&mut acquiring(&admission, DbClass::Read)).unwrap();
        let mut lines: [Vec<Acquire>; CLASSES.len()] = CLASSES.map(|class| {
            (0..40)
                .map(|_| {
                    let mut waiting = acquiring(&admission, class);
                    assert!(poll(&mut waiting).is_none());
                    waiting
                })
                .collect()
        });
        let mut served = [0; CLASSES.len()];
        for _ in 0..90 {
            drop(running);
            let (class, permit) = lines
                .iter_mut()
                .enumerate()
                .find_map(|(class, line)| poll(line.first_mut()?).map(|permit| (class, permit)))
                .expect("the freed connection goes to the first of a line");
            // Granted already, so taking it out of the test's line gives
            // nothing back.
            drop(lines[class].remove(0));
            served[class] += 1;
            running = permit;
        }
        // Of every nine connections that free, `projection` takes one and
        // each other class two.
        assert_eq!(served, [20, 20, 20, 10, 20]);
    }

    #[tokio::test]
    async fn only_the_waits_of_commits_and_reads_count_for_the_start_limit() {
        let recorded = |admission: &ClassAdmission| {
            let mut drained = [0; tokeira_observability::LatencyHistogram::BUCKETS];
            admission.signals().permit_wait.drain_into(&mut drained);
            drained.iter().sum::<u64>()
        };
        for class in CLASSES {
            let counts = u64::from(matches!(class, DbClass::Commit | DbClass::Read));
            let (live, _charges) = holding(1);
            let demand: Arc<Demand> = Arc::default();
            let admission = ClassAdmission::new(live, Arc::clone(&demand));
            let busy = acquired(&admission, DbClass::Control);
            assert_eq!(recorded(&admission), 0);

            // One waits, and is seen to wait whatever its class.
            let mut waiting = acquiring(&admission, class);
            assert!(poll(&mut waiting).is_none());
            assert_eq!(demand.waiting(), 1);
            drop(busy);
            drop(poll(&mut waiting).expect("the freed connection is its own"));
            assert_eq!((demand.waiting(), recorded(&admission)), (0, counts));

            // One doesn't wait at all: its wait, close to zero, counts too.
            drop(acquired(&admission, class));
            assert_eq!(recorded(&admission), counts, "{class:?}");
        }
    }

    #[tokio::test]
    async fn a_waiter_that_gives_up_leaves_no_place_behind() {
        let (live, _charges) = holding(2);
        let admission = ClassAdmission::new(live, Arc::default());
        let commit = acquired(&admission, DbClass::Commit);
        let control = acquired(&admission, DbClass::Control);
        let mut waiting = acquiring(&admission, DbClass::Commit);
        assert!(poll(&mut waiting).is_none());
        drop(waiting);
        drop(commit);
        assert_eq!(admission.in_use(DbClass::Commit), 0);
        // The connection it gave up its wait for serves the next at once.
        let _read = acquired(&admission, DbClass::Read);
        // Granted, then dropped before it was polled again.
        let mut granted = acquiring(&admission, DbClass::Control);
        assert!(poll(&mut granted).is_none());
        drop(control);
        assert_eq!(admission.in_use(DbClass::Control), 1);
        drop(granted);
        assert_eq!(admission.in_use(DbClass::Control), 0);
    }

    #[tokio::test]
    async fn a_waiter_that_gives_up_between_its_grant_and_the_news_of_it_passes_the_connection_on()
    {
        let (live, _charges) = holding(1);
        let admission = ClassAdmission::new(Arc::clone(&live), Arc::default());
        let running = acquired(&admission, DbClass::Read);
        let mut gives_up = acquiring(&admission, DbClass::Commit);
        let mut next = acquiring(&admission, DbClass::Read);
        assert!(poll(&mut gives_up).is_none());
        assert!(poll(&mut next).is_none());
        // What a release does, stopped between its two halves: the grant is
        // decided under the lock and told once the lock is free.
        std::mem::forget(running);
        let granted = {
            let mut state = admission.lock();
            state.in_use[class_index(DbClass::Read)] -= 1;
            state.grant(live.held())
        };
        assert_eq!(granted.len(), 1);
        drop(gives_up);
        admission.send(granted);
        assert_eq!(admission.in_use(DbClass::Commit), 0);
        assert!(poll(&mut next).is_some());
    }

    /// Its place is given back, and so is a connection that it was granted at the
    /// same moment.
    #[tokio::test]
    async fn an_unwanted_waiter_lets_those_behind_it_move_up() {
        let (live, _charges) = holding(1);
        let admission = ClassAdmission::new(live, Arc::default());
        for granted in [false, true] {
            let mut running = Some(acquired(&admission, DbClass::Read));
            let (tell, told) = oneshot::channel::<()>();
            let mut unwanted = Box::pin(answer_unless(
                StdDuration::from_secs(30),
                acquiring(&admission, DbClass::Commit),
                async { told.await.expect("the test tells it") },
            ));
            let mut look = || {
                unwanted
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
            };
            assert!(look().is_pending());
            let mut next = acquiring(&admission, DbClass::Commit);
            assert!(poll(&mut next).is_none());
            if granted {
                running = None;
            }
            assert_eq!(admission.in_use(DbClass::Commit), usize::from(granted));
            tell.send(()).expect("the waiter listens");
            assert!(matches!(look(), Poll::Ready(Err(Unanswered::LeftLine))));
            assert_eq!(admission.waiting(DbClass::Commit), usize::from(!granted));
            drop(running);
            let _next = poll(&mut next).expect("it is first now");
            assert_eq!(admission.in_use(DbClass::Commit), 1);
        }
    }

    #[test]
    fn waiters_giving_up_on_other_threads_never_lose_a_connection() {
        const HELD: usize = 2;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let (live, _charges) = holding(HELD);
        let admission = ClassAdmission::new(live, Arc::default());
        std::thread::scope(|scope| {
            for class in CLASSES {
                let (admission, runtime) = (&admission, &runtime);
                scope.spawn(move || {
                    let _entered = runtime.enter();
                    for _ in 0..4_000 {
                        // Looked at twice at most, then given up, while the
                        // other threads' releases grant it.
                        let mut acquire = acquiring(admission, class);
                        if poll(&mut acquire).is_none() {
                            drop(poll(&mut acquire));
                        }
                    }
                });
            }
        });
        for class in CLASSES {
            assert_eq!(admission.in_use(class), 0, "{class:?}");
            assert_eq!(admission.waiting(class), 0, "{class:?}");
        }
    }

    /// Every `metric` in `recorder` that has a class, by its class: a gauge's
    /// value, or how many values a histogram took.
    fn by_class(recorder: &DebuggingRecorder, metric: &str) -> HashMap<String, f64> {
        recorder
            .snapshotter()
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(key, ..)| key.key().name() == metric)
            .map(|(key, _, _, value)| {
                let class = key
                    .key()
                    .labels()
                    .find(|label| label.key() == "class")
                    .expect("the metric names its class");
                let value = match value {
                    DebugValue::Gauge(value) => value.into_inner(),
                    DebugValue::Histogram(values) => values.len() as f64,
                    DebugValue::Counter(_) => panic!("{metric} is not a counter"),
                };
                (class.value().to_owned(), value)
            })
            .collect()
    }

    #[tokio::test]
    async fn each_class_reports_its_connections_its_waiters_and_its_waits() {
        let (live, _charges) = holding(3);
        let admission = ClassAdmission::new(live, Arc::default());
        let reported = |metric: &str, act: &mut dyn FnMut()| {
            let recorder = DebuggingRecorder::new();
            ::metrics::with_local_recorder(&recorder, || {
                act();
                admission.record_metrics();
            });
            by_class(&recorder, metric)
        };
        let classes = |[control, commit, read, projection, maintenance]: [f64; 5]| {
            HashMap::from([
                ("control".to_owned(), control),
                ("commit".to_owned(), commit),
                ("read".to_owned(), read),
                ("projection".to_owned(), projection),
                ("maintenance".to_owned(), maintenance),
            ])
        };

        let mut running: Vec<_> = [DbClass::Commit, DbClass::Commit, DbClass::Read]
            .map(|class| acquired(&admission, class))
            .into();
        let mut waiting = [DbClass::Commit, DbClass::Projection, DbClass::Projection]
            .map(|class| acquiring(&admission, class));
        for operation in &mut waiting {
            assert!(poll(operation).is_none());
        }
        let nothing = &mut || {};
        assert_eq!(
            reported(metrics::DSQL_POOL_CLASS_IN_USE, nothing),
            classes([0.0, 2.0, 1.0, 0.0, 0.0])
        );
        assert_eq!(
            reported(metrics::DSQL_POOL_CLASS_WAITERS, nothing),
            classes([0.0, 1.0, 0.0, 2.0, 0.0])
        );
        // Every class may use every connection the node holds.
        assert_eq!(
            reported(metrics::DSQL_POOL_CLASS_BUDGET_TOTAL, nothing),
            classes([3.0; 5])
        );
        // An admission reports its wait when its turn comes.
        let mut permit = None;
        let waits = reported(
            metrics::DSQL_CLASS_PERMIT_WAIT_DURATION_SECONDS,
            &mut || {
                drop(running.pop());
                permit = poll(&mut waiting[0]);
            },
        );
        assert!(permit.is_some(), "the freed connection goes to the commit");
        assert_eq!(waits, HashMap::from([("commit".to_owned(), 1.0)]));
    }

    #[tokio::test]
    async fn a_look_finds_an_operation_left_waiting_beside_a_free_connection() {
        let (live, mut charges) = holding(1);
        let admission = ClassAdmission::new(Arc::clone(&live), Arc::default());
        let _running = acquired(&admission, DbClass::Commit);
        let mut waiting = acquiring(&admission, DbClass::Read);
        assert!(poll(&mut waiting).is_none());
        assert!(!admission.waits_beside_a_free_connection());
        // No watcher runs here to grant the connection that opens.
        charges.push(hold(&live));
        assert!(admission.waits_beside_a_free_connection());
        admission.grant_waiting();
        assert!(!admission.waits_beside_a_free_connection());
    }

    #[tokio::test]
    async fn a_new_connection_admits_a_waiter() {
        let (live, mut charges) = holding(MIN_TARGET);
        let admission = ClassAdmission::new(Arc::clone(&live), Arc::default());
        let watcher = spawn_supply_watcher(Arc::clone(&admission), Arc::clone(&live));
        let mut reads = Vec::new();
        while let Some(permit) = poll(&mut acquiring(&admission, DbClass::Read)) {
            reads.push(permit);
        }
        let waiting = tokio::spawn({
            let admission = Arc::clone(&admission);
            async move { admission.acquire(DbClass::Read, None).await.map(drop) }
        });
        charges.push(hold(&live));
        waiting.await.unwrap().unwrap();
        watcher.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn a_node_that_cannot_connect_reports_its_capacity_spent() {
        let (live, _charges) = holding(2);
        let admission = ClassAdmission::new(live, Arc::default());
        let _commit = acquired(&admission, DbClass::Commit);
        let control = acquired(&admission, DbClass::Control);
        let started = TokioInstant::now();
        let error = admission.acquire(DbClass::Read, None).await.unwrap_err();
        assert!(error.is::<PersistenceCapacityExhausted>());
        assert_eq!(started.elapsed(), CHECKOUT_WAIT);
        assert_eq!(admission.in_use(DbClass::Read), 0);

        // One that states a deadline waits until then, and no longer.
        let deadline = TokioInstant::now() + 20 * CHECKOUT_WAIT;
        let error = admission
            .acquire(DbClass::Control, Some(deadline))
            .await
            .unwrap_err();
        assert!(error.is::<PersistenceCapacityExhausted>());
        assert_eq!(TokioInstant::now(), deadline);
        assert_eq!(admission.waiting(DbClass::Control), 0);

        // It takes a connection that frees before then.
        let deadline = TokioInstant::now() + 20 * CHECKOUT_WAIT;
        let waiting = tokio::spawn({
            let admission = Arc::clone(&admission);
            async move { admission.acquire(DbClass::Control, Some(deadline)).await }
        });
        tokio::time::sleep(10 * CHECKOUT_WAIT).await;
        assert_eq!(admission.waiting(DbClass::Control), 1);
        drop(control);
        assert!(waiting.await.unwrap().is_ok());
        assert!(TokioInstant::now() < deadline);
    }

    #[tokio::test(start_paused = true)]
    async fn an_admitted_operation_waits_for_a_ready_connection_as_long_as_it_may() {
        let reservoir = Reservoir::idle_for_tests(ReservoirConfig::default());
        // Held, and not ready: DSQL is rolling its last transaction back.
        let _settling = hold(reservoir.live());
        let director = DsqlConnectionDirector::start(reservoir).unwrap();
        let started = TokioInstant::now();
        let error = ConnectionDirector::acquire(&director, DbClass::Read)
            .await
            .unwrap_err();
        assert!(error.is::<PersistenceCapacityExhausted>());
        assert_eq!(started.elapsed(), CHECKOUT_WAIT);

        let deadline = TokioInstant::now() + 20 * CHECKOUT_WAIT;
        let error = director.acquire_control(deadline).await.unwrap_err();
        assert!(error.is::<PersistenceCapacityExhausted>());
        assert_eq!(TokioInstant::now(), deadline);
        assert_eq!(director.admission.in_use(DbClass::Control), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn closing_admission_ends_every_wait_at_once() {
        let (live, _charges) = holding(MIN_TARGET);
        let admission = ClassAdmission::new(live, Arc::default());
        let running: Vec<_> = (0..MIN_TARGET)
            .map(|_| acquired(&admission, DbClass::Commit))
            .collect();
        // Neither would end by itself soon: one waits for its turn as long as
        // it takes, and the other until a far deadline.
        let far = TokioInstant::now() + 1_000 * CHECKOUT_WAIT;
        let mut waits = [
            Box::pin(admission.acquire(DbClass::Read, None)),
            Box::pin(admission.acquire(DbClass::Control, Some(far))),
        ];
        for wait in &mut waits {
            let waited = tokio::time::timeout(5 * CHECKOUT_WAIT, wait).await;
            assert!(waited.is_err(), "every connection is in use");
        }
        let closed_at = TokioInstant::now();
        admission.close();
        for wait in waits {
            let error = wait.await.unwrap_err();
            assert!(matches!(
                error.downcast_ref::<ReservoirError>(),
                Some(ReservoirError::Closed)
            ));
        }
        let late = admission.acquire(DbClass::Control, Some(far)).await;
        assert!(late.is_err());
        assert_eq!(TokioInstant::now(), closed_at);
        drop(running);
        assert_eq!(admission.in_use(DbClass::Commit), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_fleet_nodes_shutdown_ends_its_waits_for_a_connection() {
        let reservoir = Reservoir::idle_for_tests(ReservoirConfig::default());
        let director = Arc::new(DsqlConnectionDirector::start(reservoir).unwrap());
        let started = TokioInstant::now();
        let waiting = tokio::spawn({
            let director = Arc::clone(&director);
            async move {
                let renewal = started + 30 * CHECKOUT_WAIT;
                director.acquire_control(renewal).await.map(drop)
            }
        });
        while director.admission.waiting(DbClass::Control) == 0 {
            tokio::task::yield_now().await;
        }
        director.shutdown().await.unwrap();
        assert!(waiting.await.unwrap().is_err());
        assert_eq!(TokioInstant::now(), started);
        assert!(director.acquire(DbClass::Read).await.is_err());
        assert_eq!(TokioInstant::now(), started);
    }

    #[test]
    fn the_peak_window_keeps_only_what_can_still_be_the_most() {
        let start = TokioInstant::now();
        let mut peak = WindowMax::default();
        peak.record(start, 3);
        peak.record(start + StdDuration::from_secs(10), 1);
        assert_eq!(peak.most(start + StdDuration::from_secs(30)), 3);
        assert_eq!(peak.most(start + StdDuration::from_secs(61)), 1);
        assert_eq!(peak.most(start + StdDuration::from_secs(71)), 0);
        peak.record(start + StdDuration::from_secs(80), 2);
        peak.record(start + StdDuration::from_secs(81), 5);
        assert_eq!(peak.samples.len(), 1);
    }

    #[tokio::test]
    async fn dsql_permit_mark_bad_and_connection_error_paths_are_stable() {
        let (live, _charges) = holding(MIN_TARGET);
        let admission = ClassAdmission::new(live, Arc::default());
        let class_permit = acquired(&admission, DbClass::Commit);
        let reservoir = Reservoir::idle_for_tests(ReservoirConfig::default());
        let in_flight = Arc::new(AtomicUsize::new(1));
        let leak_tracker = Arc::new(CheckoutLeakTracker::default());
        let leak_checkout = leak_tracker.track(DbClass::Commit, Instant::now());
        let mut permit = DsqlPermit {
            class: DbClass::Commit,
            entry: None,
            class_permit: Some(class_permit),
            return_path: reservoir.return_path(),
            director_in_flight: Arc::clone(&in_flight),
            in_flight_changed: Arc::new(Notify::new()),
            leak_tracker: Arc::clone(&leak_tracker),
            leak_checkout,
            marked_bad: false,
            unsettled: false,
            _ownership_guard: None,
            _operation: None,
        };

        assert!(permit.connection().is_err());
        permit.mark_bad();
        assert!(permit.marked_bad);
        drop(permit);
        assert_eq!(in_flight.load(Ordering::Acquire), 0);
        assert_eq!(leak_tracker.active_count(), 0);
        assert_eq!(admission.in_use(DbClass::Commit), 0);
    }

    #[tokio::test]
    async fn the_commit_ceiling_is_fixed_by_the_reservoir_at_startup() {
        let reservoir = Reservoir::idle_for_tests(ReservoirConfig::default());
        let ceiling = reservoir.concurrency_ceiling();
        let director = DsqlConnectionDirector::start(reservoir).unwrap();
        assert_eq!(director.commit_concurrency_ceiling(), ceiling);
        assert_eq!(
            DsqlConnectionAcquirer::commit_concurrency_ceiling(&director),
            Some(ceiling)
        );
    }

    #[tokio::test]
    async fn a_closed_store_refuses_by_type() {
        let start = || {
            let reservoir = Reservoir::idle_for_tests(ReservoirConfig::default());
            DsqlConnectionDirector::start(reservoir).unwrap()
        };
        let refused = |director: DsqlConnectionDirector| async move {
            let refused = ConnectionDirector::acquire(&director, DbClass::Read)
                .await
                .err();
            refused.is_some_and(|error| error.is::<StorageClosed>())
        };
        for state in [
            OwnershipAdmissionState::Closing,
            OwnershipAdmissionState::Fenced,
        ] {
            let director = start();
            let gate = OwnershipAdmissionGate::new(state);
            director.install_ownership_gate(gate).unwrap();
            assert!(refused(director).await, "{state:?}");
        }
        let director = start();
        director.admission.close();
        assert!(refused(director).await, "closed admission");
    }

    #[test]
    fn class_pressure_requires_a_current_five_second_wait() {
        let start = Instant::now();
        let mut pressure = ClassPressure::default();
        for poll in 0..100 {
            let now = start + StdDuration::from_secs(poll);
            pressure.register(now);
            assert!(!pressure.observe(now + StdDuration::from_millis(999)).warn);
            pressure.complete(now);
        }
        let now = start + StdDuration::from_secs(100);
        assert!(!pressure.observe(now).warn);
        pressure.register(now);
        assert!(!pressure.observe(now + StdDuration::from_millis(4_999)).warn);
        let sample = pressure.observe(now + StdDuration::from_secs(5));
        assert!(sample.warn);
        assert_eq!(sample.waiters, 1);
        assert_eq!(sample.longest_wait, StdDuration::from_secs(5));
    }

    #[test]
    fn class_pressure_cooldown_survives_recovery() {
        let start = Instant::now();
        let mut pressure = ClassPressure::default();
        pressure.register(start);
        assert!(pressure.observe(start + StdDuration::from_secs(5)).warn);
        pressure.complete(start);
        let recovered = pressure.observe(start + StdDuration::from_secs(6));
        assert_eq!(recovered.waiters, 0);
        assert_eq!(recovered.longest_wait, StdDuration::ZERO);
        assert!(!recovered.warn);

        let restarted = start + StdDuration::from_secs(7);
        pressure.register(restarted);
        for millis in [12_000, 20_000, 40_000, 64_999] {
            assert!(
                !pressure
                    .observe(start + StdDuration::from_millis(millis))
                    .warn
            );
        }
        assert!(pressure.observe(start + StdDuration::from_secs(65)).warn);
        assert!(!pressure.observe(start + StdDuration::from_secs(65)).warn);
        assert!(pressure.observe(start + StdDuration::from_secs(125)).warn);
    }

    #[test]
    fn class_pressure_tracks_equal_start_times_and_oldest_waiter_departure() {
        let start = Instant::now();
        let later = start + StdDuration::from_secs(4);
        let mut pressure = ClassPressure::default();
        pressure.register(start);
        pressure.register(start);
        pressure.register(later);
        pressure.complete(start);
        assert_eq!(pressure.observe(later).waiters, 2);
        pressure.complete(start);
        let sample = pressure.observe(start + StdDuration::from_secs(5));
        assert_eq!(sample.waiters, 1);
        assert_eq!(sample.longest_wait, StdDuration::from_secs(1));
        assert!(!sample.warn);
        assert!(pressure.observe(start + StdDuration::from_secs(9)).warn);
    }

    #[test]
    fn class_pressure_warning_reservation_is_atomic_and_class_local() {
        let admission = ClassAdmission::new(LiveCount::new(MIN_TARGET), Arc::default());
        let start = Instant::now();
        let now = start + StdDuration::from_secs(5);
        let commit = &admission.pressure[&DbClass::Commit];
        commit.lock().unwrap().register(start);
        let warnings = std::thread::scope(|scope| {
            let observers: Vec<_> = (0..8)
                .map(|_| scope.spawn(|| commit.lock().unwrap().observe(now).warn))
                .collect();
            observers
                .into_iter()
                .map(|observer| observer.join().unwrap())
                .filter(|warn| *warn)
                .count()
        });
        assert_eq!(warnings, 1);
        let mut read = admission.pressure[&DbClass::Read].lock().unwrap();
        read.register(start);
        assert!(read.observe(now).warn);
    }

    #[test]
    fn checkout_leak_tracker_marks_and_resolves_bounded_call_sites() {
        let tracker = CheckoutLeakTracker::default();
        let started_at = Instant::now() - StdDuration::from_secs(60);
        let checkout = tracker.track(DbClass::Projection, started_at);

        let suspected = tracker.scan(Instant::now(), StdDuration::from_secs(30));

        assert_eq!(suspected.len(), 1);
        assert_eq!(suspected[0].call_site, "db_class_projection");
        tracker.complete(checkout);
        assert_eq!(tracker.active_count(), 0);
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        // Feature: observability-production, Property 4: pressure eligibility and cooldown survive waiter lifecycles.
        #[test]
        fn class_pressure_matches_waiter_lifecycle_model(
            events in prop::collection::vec((0u8..3, 0u64..70_000, any::<usize>()), 1..256),
        ) {
            let start = Instant::now();
            let mut pressure = ClassPressure::default();
            let mut pending = Vec::new();
            let mut elapsed = 0u64;
            let mut last_warning = None;
            for (action, advance_ms, index) in events {
                elapsed += advance_ms;
                let now = start + StdDuration::from_millis(elapsed);
                match action {
                    0 => {
                        pressure.register(now);
                        pending.push(elapsed);
                    }
                    1 if !pending.is_empty() => {
                        let finished = pending.swap_remove(index % pending.len());
                        pressure.complete(start + StdDuration::from_millis(finished));
                    }
                    _ => {}
                }
                let expected_wait = pending.iter().map(|started| elapsed - started).max().unwrap_or(0);
                let expected_warning = expected_wait >= 5_000
                    && last_warning.is_none_or(|previous| elapsed - previous >= 60_000);
                let sample = pressure.observe(now);
                prop_assert_eq!(sample.waiters, pending.len());
                prop_assert_eq!(sample.longest_wait, StdDuration::from_millis(expected_wait));
                prop_assert_eq!(sample.warn, expected_warning);
                if sample.warn {
                    last_warning = Some(elapsed);
                }
            }
        }
    }
}
