//! DSQL connection acquisition and operation-class admission.
//!
//! Runtime storage is not a single homogeneous workload. Transition commits,
//! recovery reads, projection reads, and control-plane maintenance have
//! different failure impact and latency sensitivity. Every operation is first
//! admitted by its class ([`ClassAdmission`]), then takes a connection from
//! the reservoir. Any class takes any free connection, while `commit` and
//! `control` keep a reserve sized by their own recent use, so a large read or
//! projection burst cannot starve commits, and no class waits beside a
//! connection another class is not using.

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
use tokeira_observability::DbClassLabel;
use tokio::{
    sync::{Mutex as AsyncMutex, Notify, oneshot},
    task::JoinHandle,
    time::Instant as TokioInstant,
};

use crate::{ConnectionDirector, DbClass, PersistenceCapacityExhausted, StorageSignals, metrics};

use super::{
    MIN_TARGET, Reservoir, ReservoirEntry, ReservoirError,
    control_lease::{OwnershipAdmissionGate, OwnershipAdmissionPermit, OwnershipAdmissionState},
    operation::note_checkout,
    reservoir::{CHECKOUT_WAIT, Demand, EntryState, LiveCount, ReturnPath},
};

const LEAK_SUSPECT_AFTER: StdDuration = StdDuration::from_secs(30);
const LEAK_SCAN_INTERVAL: StdDuration = StdDuration::from_secs(5);
const EMBEDDED_SHUTDOWN_TIMEOUT: StdDuration = StdDuration::from_secs(30);
const CLASS_BUDGET_PRESSURE_AFTER: StdDuration = StdDuration::from_secs(5);
const CLASS_BUDGET_WARNING_COOLDOWN: StdDuration = StdDuration::from_secs(60);
/// The span a class's recent peak use covers: longer than a burst of work,
/// shorter than a shift in load.
pub(crate) const PEAK_WINDOW: StdDuration = StdDuration::from_secs(60);

#[cfg(test)]
mod transaction_tests;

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
}

impl ClassWaiter {
    fn new(pressure: Arc<Mutex<ClassPressure>>, label: DbClassLabel) -> Self {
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
        }
    }
}

impl Drop for ClassWaiter {
    fn drop(&mut self) {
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

    /// When the window's most next falls: the moment its front sample
    /// leaves the window.
    fn falls_at(&self) -> Option<TokioInstant> {
        self.samples.front().map(|(at, _)| *at + PEAK_WINDOW)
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

/// The classes in the order their waiters are woken: control, then commit,
/// then the rest, each in arrival order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Line {
    Control,
    Commit,
    Rest,
}

impl Line {
    const ALL: [Self; 3] = [Self::Control, Self::Commit, Self::Rest];

    fn of(class: DbClass) -> Self {
        match class {
            DbClass::Control => Self::Control,
            DbClass::Commit => Self::Commit,
            DbClass::Read | DbClass::Projection | DbClass::Maintenance => Self::Rest,
        }
    }

    fn index(self) -> usize {
        match self {
            Self::Control => 0,
            Self::Commit => 1,
            Self::Rest => 2,
        }
    }
}

fn class_index(class: DbClass) -> usize {
    match class {
        DbClass::Control => 0,
        DbClass::Commit => 1,
        DbClass::Read => 2,
        DbClass::Projection => 3,
        DbClass::Maintenance => 4,
    }
}

/// What admission decides on: the connections each class has in use, the
/// connections held, and the reserves of `control` and `commit`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Supply {
    pub(crate) in_use: [usize; 5],
    pub(crate) held: usize,
    /// `[control, commit]`, each `max(1, recent peak)`.
    pub(crate) reserves: [usize; 2],
}

impl Supply {
    /// The free part of each reserve, `[control, commit]`: the reserve less
    /// what its class has in use, never below zero, and together never more
    /// than the connections free. Control's comes first: it is the smaller
    /// and its work keeps the node's ownership.
    pub(crate) fn free_reserves(&self) -> [usize; 2] {
        let free = self.free();
        let control = self.reserves[0]
            .saturating_sub(self.in_use[class_index(DbClass::Control)])
            .min(free);
        let commit = self.reserves[1]
            .saturating_sub(self.in_use[class_index(DbClass::Commit)])
            .min(free - control);
        [control, commit]
    }

    /// Connections held that no admitted operation uses.
    pub(crate) fn free(&self) -> usize {
        self.held.saturating_sub(self.in_use.iter().sum())
    }

    /// Whether an operation of `class` may be admitted: into a free
    /// connection beyond both reserves' free parts, or, for `control` and
    /// `commit`, into the free part of its own reserve. Never into another
    /// class's reserve.
    pub(crate) fn admits(&self, class: DbClass) -> bool {
        let [control, commit] = self.free_reserves();
        if self.free() > control + commit {
            return true;
        }
        match class {
            DbClass::Control => control > 0,
            DbClass::Commit => commit > 0,
            DbClass::Read | DbClass::Projection | DbClass::Maintenance => false,
        }
    }
}

#[derive(Debug)]
struct Waiter {
    class: DbClass,
    ticket: u64,
    grant: oneshot::Sender<()>,
}

#[derive(Debug, Default)]
struct AdmissionState {
    in_use: [usize; 5],
    /// Recent peak use of `control` and `commit`.
    peaks: [WindowMax; 2],
    lines: [VecDeque<Waiter>; 3],
    next_ticket: u64,
    closed: bool,
}

impl AdmissionState {
    fn supply(&mut self, held: usize, now: TokioInstant) -> Supply {
        let control = class_index(DbClass::Control);
        let commit = class_index(DbClass::Commit);
        Supply {
            in_use: self.in_use,
            held,
            reserves: [
                self.peaks[0].most(now).max(self.in_use[control]).max(1),
                self.peaks[1].most(now).max(self.in_use[commit]).max(1),
            ],
        }
    }

    fn take(&mut self, class: DbClass, now: TokioInstant) {
        let index = class_index(class);
        self.in_use[index] += 1;
        match class {
            DbClass::Control => self.peaks[0].record(now, self.in_use[index]),
            DbClass::Commit => self.peaks[1].record(now, self.in_use[index]),
            DbClass::Read | DbClass::Projection | DbClass::Maintenance => {}
        }
    }

    /// Whether no one of `class`'s line waits, so a newcomer of `class`
    /// passes no earlier waiter of its own line.
    ///
    /// Waiters of other lines need no check: every admission decision first
    /// grants every waiter that may be admitted, in line order, under the same
    /// lock, so a waiter still queued could not be admitted, and nothing it
    /// could use is free.
    fn line_empty(&self, class: DbClass) -> bool {
        self.lines[Line::of(class).index()].is_empty()
    }

    /// Admit every waiter that may be admitted now, line by line, each line in
    /// arrival order, and hand back the grants to send once the lock is
    /// released. A line stops at its first waiter that may not be admitted, so
    /// no one passes an earlier waiter of its own line.
    fn grant(&mut self, held: usize, now: TokioInstant) -> Vec<Waiter> {
        let mut granted = Vec::new();
        for line in Line::ALL {
            while let Some(front) = self.lines[line.index()].front() {
                let class = front.class;
                if !self.supply(held, now).admits(class) {
                    break;
                }
                let waiter = self.lines[line.index()]
                    .pop_front()
                    .expect("the front waiter was just seen");
                self.take(class, now);
                granted.push(waiter);
            }
        }
        granted
    }

    /// When a reserve may next shrink while someone waits: the moment the
    /// first of the two peaks falls. A shrinking reserve frees connections
    /// for the waiters, and nothing else would grant them then.
    fn next_reserve_fall(&self) -> Option<TokioInstant> {
        if self.lines.iter().all(VecDeque::is_empty) {
            return None;
        }
        self.peaks.iter().filter_map(WindowMax::falls_at).min()
    }
}

/// Operation-class admission over the connections a node holds.
///
/// Every class counts the connections it has in use. `commit` and `control`
/// also keep a reserve, `max(1, recent peak)` over `PEAK_WINDOW`. Any
/// operation is admitted into a free connection beyond the free parts of both
/// reserves; a `commit` or `control` operation is also admitted into the free
/// part of its own reserve. Waiters are woken in arrival order, control first,
/// then commit, then the rest. Reserves follow the peaks and the connections
/// held, so the free parts of the reserves never exceed the connections free.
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
    /// Where every admission's wait is kept for the engine's start admission.
    signals: Arc<StorageSignals>,
    /// Notified when a caller starts waiting, so the supply watcher learns
    /// when the reserves in its way will fall.
    queued: Notify,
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
            pressure: all_classes()
                .into_iter()
                .map(|class| (class, Arc::new(Mutex::new(ClassPressure::default()))))
                .collect(),
            signals: Arc::new(StorageSignals::default()),
            queued: Notify::new(),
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

    /// Admit one operation of `class`, waiting while it may not be.
    ///
    /// A wait that lasts [`CHECKOUT_WAIT`] while the node holds fewer than its
    /// starting connections gives up as persistence capacity spent: the node
    /// cannot connect, and no admitted operation will bring a connection
    /// back. Otherwise the wait lasts until a connection is free, as a wait
    /// for a busy pool does. Cancellation leaves the counts as they were.
    pub async fn acquire(self: &Arc<Self>, class: DbClass) -> Result<ClassPermit> {
        let label = db_class_label(class);
        let started = Instant::now();
        let (queued, earlier) = {
            let mut state = self.lock();
            if state.closed {
                bail!("DSQL class admission is closed");
            }
            let now = TokioInstant::now();
            let held = self.supply.held();
            let earlier = state.grant(held, now);
            if state.line_empty(class) && state.supply(held, now).admits(class) {
                state.take(class, now);
                (None, earlier)
            } else {
                let (grant, granted) = oneshot::channel();
                let ticket = state.next_ticket;
                state.next_ticket += 1;
                state.lines[Line::of(class).index()].push_back(Waiter {
                    class,
                    ticket,
                    grant,
                });
                (Some((ticket, granted)), earlier)
            }
        };
        self.send(earlier);
        let Some((ticket, granted)) = queued else {
            return Ok(self.admitted(class, started));
        };
        self.queued.notify_waiters();
        let waiter = ClassWaiter::new(Arc::clone(&self.pressure[&class]), label);
        let _waiting = self.demand.wait();
        let mut admitted = AdmittedOrWithdrawn {
            admission: self,
            class,
            ticket: Some(ticket),
            granted,
        };
        let result = admitted.wait().await;
        drop(waiter);
        result?;
        Ok(self.admitted(class, started))
    }

    fn admitted(self: &Arc<Self>, class: DbClass, started: Instant) -> ClassPermit {
        let waited = started.elapsed();
        metrics::record_dsql_class_permit_wait_duration(db_class_label(class), waited);
        // The fast path records its near-zero wait too. A baseline learned
        // only from slow acquisitions would be high, and the permit-wait
        // target would excuse real queueing (`load-driven-admission`).
        self.signals.permit_wait.record(waited);
        ClassPermit {
            admission: Arc::clone(self),
            class,
        }
    }

    fn release(&self, class: DbClass) {
        let granted = {
            let mut state = self.lock();
            let index = class_index(class);
            state.in_use[index] = state.in_use[index].saturating_sub(1);
            state.grant(self.supply.held(), TokioInstant::now())
        };
        self.send(granted);
    }

    /// Admit every waiter that may be admitted now, as the connections held
    /// change.
    ///
    /// Returns when a reserve may next shrink while someone still waits, so
    /// the caller can grant again then.
    pub(crate) fn grant_waiting(&self) -> Option<TokioInstant> {
        let (granted, next_fall) = {
            let mut state = self.lock();
            let granted = state.grant(self.supply.held(), TokioInstant::now());
            (granted, state.next_reserve_fall())
        };
        self.send(granted);
        next_fall
    }

    /// Send grants decided under the lock. A waiter that gave up after it was
    /// granted hands its place back.
    fn send(&self, granted: Vec<Waiter>) {
        for waiter in granted {
            if waiter.grant.send(()).is_err() {
                self.release(waiter.class);
            }
        }
    }

    /// Take a waiter out of its line; false if it was granted meanwhile.
    fn withdraw(&self, class: DbClass, ticket: u64) -> bool {
        let mut state = self.lock();
        let line = &mut state.lines[Line::of(class).index()];
        match line.iter().position(|waiter| waiter.ticket == ticket) {
            Some(position) => {
                line.remove(position);
                true
            }
            None => false,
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

    /// Report each class's reserve, connections in use and waiters, and warn
    /// about a class waiting under sustained pressure.
    fn record_metrics(&self) {
        let supply = self.lock().supply(self.supply.held(), TokioInstant::now());
        let now = Instant::now();
        for class in all_classes() {
            let reserve = match class {
                DbClass::Control => supply.reserves[0],
                DbClass::Commit => supply.reserves[1],
                DbClass::Read | DbClass::Projection | DbClass::Maintenance => 0,
            };
            let in_use = supply.in_use[class_index(class)];
            let pressure = self.pressure[&class]
                .lock()
                .expect("class pressure lock poisoned")
                .observe(now);
            metrics::record_dsql_pool_class_admission(
                db_class_label(class),
                reserve,
                in_use,
                pressure.waiters,
            );
            // Only a still-pending wait of at least five seconds signals
            // pressure; the per-class reservation caps warnings at one per
            // minute even across recovery.
            if pressure.warn {
                tracing::warn!(
                    class = db_class_label(class).as_str(),
                    reserve,
                    in_use,
                    held_connections = supply.held,
                    waiters = pressure.waiters,
                    longest_wait_seconds = pressure.longest_wait.as_secs_f64(),
                    pressure_after_seconds = CLASS_BUDGET_PRESSURE_AFTER.as_secs(),
                    warning_cooldown_seconds = CLASS_BUDGET_WARNING_COOLDOWN.as_secs(),
                    "DSQL class admission is under sustained pressure"
                );
            }
        }
    }

    #[cfg(test)]
    fn in_use(&self, class: DbClass) -> usize {
        self.lock().in_use[class_index(class)]
    }
}

/// A queued waiter. Dropped before it is granted, it leaves its line; granted
/// meanwhile, its place is handed back.
struct AdmittedOrWithdrawn<'a> {
    admission: &'a Arc<ClassAdmission>,
    class: DbClass,
    /// The waiter's ticket while it is queued; `None` once it was admitted or
    /// gave up, when dropping it owes nothing.
    ticket: Option<u64>,
    granted: oneshot::Receiver<()>,
}

impl AdmittedOrWithdrawn<'_> {
    async fn wait(&mut self) -> Result<()> {
        loop {
            match tokio::time::timeout(CHECKOUT_WAIT, &mut self.granted).await {
                Ok(Ok(())) => {
                    // Admitted: the place is the caller's from here.
                    self.ticket = None;
                    return Ok(());
                }
                Ok(Err(_closed)) => {
                    self.ticket = None;
                    bail!("DSQL class admission is closed");
                }
                // A node holding fewer than its starting connections cannot
                // connect: no admitted operation brings a connection back for
                // this waiter, so waiting longer only holds the request.
                Err(_elapsed) if self.admission.supply.held() < MIN_TARGET => {
                    let Some(ticket) = self.ticket else {
                        continue;
                    };
                    if self.admission.withdraw(self.class, ticket) {
                        self.ticket = None;
                        metrics::record_dsql_pool_empty_reservoir();
                        return Err(anyhow::Error::new(ReservoirError::Empty)
                            .context(PersistenceCapacityExhausted));
                    }
                    // Granted as the wait ran out: the grant is already sent
                    // or on its way, and the next turn takes it.
                }
                Err(_elapsed) => {}
            }
        }
    }
}

impl Drop for AdmittedOrWithdrawn<'_> {
    fn drop(&mut self) {
        let Some(ticket) = self.ticket else {
            return;
        };
        if !self.admission.withdraw(self.class, ticket) && self.granted.try_recv().is_ok() {
            // Granted, but the caller is gone: hand the place back. A grant
            // not yet sent fails to send once this receiver drops, and the
            // granting side hands the place back itself.
            self.admission.release(self.class);
        }
    }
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

    /// Warm connections available for immediate checkout, reported to the
    /// placement controller as this node's connection headroom.
    pub fn ready_connections(&self) -> usize {
        self.reservoir.ready_count()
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

    /// Install the singleton-owner gate on the director exactly once.
    ///
    /// The shared gate makes loss of the DSQL owner claim close subsequent
    /// physical connection checkouts, and for the embedded engine its
    /// in-process RPC boundary too. Both modes honour it the same way.
    pub fn install_ownership_gate(&self, gate: OwnershipAdmissionGate) -> Result<()> {
        let mut installed = self
            .ownership_gate
            .write()
            .expect("DSQL ownership gate lock poisoned");
        if installed.is_some() {
            bail!("DSQL ownership admission is already installed");
        }
        *installed = Some(gate);
        Ok(())
    }

    /// Acquire a control connection past the owner gate, for the owner
    /// claim's own renewals and its conditional release once ordinary
    /// admission has closed.
    ///
    /// This narrow seam bypasses only the owner gate. Director shutdown
    /// admission, class admission and the reservoir still apply.
    pub async fn acquire_shutdown_control(&self) -> Result<DsqlPermit> {
        self.acquire_with(DbClass::Control, false).await
    }

    pub async fn shutdown(&self) -> Result<()> {
        match self.mode {
            Mode::Distributed => {
                self.stop_tasks();
                self.reservoir.shutdown().await
            }
            Mode::Embedded => {
                self.shutdown_with_deadline(Instant::now() + EMBEDDED_SHUTDOWN_TIMEOUT)
                    .await
            }
        }
    }

    /// Close admission, drain the connections checked out, and leave the
    /// ledger, all within `deadline`. A fleet node stops at once.
    pub async fn shutdown_with_deadline(&self, deadline: Instant) -> Result<()> {
        if self.mode == Mode::Distributed {
            self.stop_tasks();
            return self.reservoir.shutdown().await;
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
        tokio::time::timeout(
            deadline.saturating_duration_since(now),
            self.reservoir.leave(),
        )
        .await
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

    async fn acquire_with(&self, class: DbClass, enforce_ownership: bool) -> Result<DsqlPermit> {
        if self.mode == Mode::Embedded && !self.accepting.load(Ordering::Acquire) {
            bail!("embedded DSQL connection director is closed");
        }
        // Class admission, then a checkout bounded by `CHECKOUT_WAIT`. An
        // installed owner gate admits the checkout first and holds its
        // admission until the permit drops.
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
            .transpose()?;
        let started = Instant::now();
        let class_permit = self.admission.acquire(class).await?;
        // Admission may have waited while the gate closed: a closed gate
        // starts no checkout, though the admission it counted drains normally.
        if ownership_gate
            .as_ref()
            .is_some_and(|gate| gate.state() != OwnershipAdmissionState::Open)
        {
            bail!("DSQL connection admission is closed");
        }
        // A reservoir still empty after `CHECKOUT_WAIT` is backpressure: the
        // admission drops with this frame. The typed context lets the edge
        // answer as v1.31.0 does when persistence capacity is spent, and the
        // reservoir error stays underneath for callers that retry on it.
        let entry = self
            .reservoir
            .checkout()
            .await
            .map_err(|error| match error {
                ReservoirError::Empty => {
                    anyhow::Error::new(error).context(PersistenceCapacityExhausted)
                }
                ReservoirError::Closed => anyhow::Error::new(error),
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
                return_path.give_back(entry, Some(class_permit));
                bail!("embedded DSQL connection admission is closed");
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
            class_permit: Some(class_permit),
            return_path,
            director_in_flight: Arc::clone(&self.in_flight),
            in_flight_changed: Arc::clone(&self.in_flight_changed),
            leak_tracker: Arc::clone(&self.leak_tracker),
            leak_checkout,
            marked_bad: false,
            unsettled: false,
            _ownership_guard: ownership_guard,
        })
    }
}

#[async_trait]
impl ConnectionDirector for DsqlConnectionDirector {
    type Permit = DsqlPermit;

    async fn acquire(&self, class: DbClass) -> Result<DsqlPermit> {
        self.acquire_with(class, true).await
    }
}

impl Drop for DsqlConnectionDirector {
    fn drop(&mut self) {
        self.stop_tasks();
    }
}

#[async_trait]
pub(crate) trait DsqlConnectionAcquirer: std::fmt::Debug + Send + Sync {
    async fn acquire(&self, class: DbClass) -> Result<DsqlPermit>;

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
    #[allow(clippy::disallowed_methods)] // The permit guards this raw start against cancellation.
    pub async fn begin(&mut self) -> Result<Transaction<'_, Postgres>> {
        let entry = self
            .entry
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("DSQL permit connection already returned"))?;
        Ok(guard_transaction_start(&mut self.unsettled, entry.connection.begin()).await?)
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

/// Admit waiters as the connections held change: a connection arriving can
/// admit a waiter no release would.
/// Grant waiters whenever what they wait on changes outside an acquire or a
/// release: the connections held, or a reserve falling as its peak leaves the
/// window. A waiter that arrives is noted so its reserves' fall is watched.
fn spawn_supply_watcher(admission: Arc<ClassAdmission>, live: Arc<LiveCount>) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let changed = live.held_changed();
            let queued = admission.queued.notified();
            tokio::pin!(changed, queued);
            // Registered before the grant, so a change during it is not missed.
            changed.as_mut().enable();
            queued.as_mut().enable();
            let next_fall = admission.grant_waiting();
            let fall = async {
                match next_fall {
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                () = changed => {}
                () = queued => {}
                () = fall => {}
            }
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

fn all_classes() -> [DbClass; 5] {
    [
        DbClass::Control,
        DbClass::Commit,
        DbClass::Read,
        DbClass::Projection,
        DbClass::Maintenance,
    ]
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

    use proptest::prelude::*;

    use super::*;
    use crate::dsql::{ReservoirConfig, reservoir::LiveCharge};

    /// A supply of `held` connections, as charges the test holds.
    fn holding(held: usize) -> (Arc<LiveCount>, Vec<LiveCharge>) {
        let live = LiveCount::new(usize::MAX);
        let charges = (0..held)
            .map(|_| live.try_charge().expect("an unbounded count has room"))
            .collect();
        (live, charges)
    }

    type Acquire = Pin<Box<dyn Future<Output = Result<ClassPermit>> + Send>>;

    fn acquiring(admission: &Arc<ClassAdmission>, class: DbClass) -> Acquire {
        let admission = Arc::clone(admission);
        Box::pin(async move { admission.acquire(class).await })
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

    #[tokio::test]
    async fn reads_take_free_connections_but_never_the_reserves() {
        let (live, _charges) = holding(4);
        let admission = ClassAdmission::new(live, Arc::default());
        let first = admission.acquire(DbClass::Read).await.unwrap();
        let second = admission.acquire(DbClass::Projection).await.unwrap();
        // Two connections left, one in each reserve.
        let mut third = acquiring(&admission, DbClass::Read);
        assert!(poll(&mut third).is_none());
        let commit = admission.acquire(DbClass::Commit).await.unwrap();
        let control = admission.acquire(DbClass::Control).await.unwrap();
        assert_eq!(admission.in_use(DbClass::Commit), 1);
        assert_eq!(admission.in_use(DbClass::Control), 1);
        drop(first);
        assert!(poll(&mut third).is_some());
        drop((second, commit, control));
    }

    #[tokio::test]
    async fn waiters_wake_control_first_then_commit_then_the_rest() {
        let (live, _charges) = holding(3);
        let admission = ClassAdmission::new(live, Arc::default());
        let held: Vec<_> = futures_from(
            &admission,
            [DbClass::Read, DbClass::Commit, DbClass::Control],
        )
        .into_iter()
        .map(|mut acquire| poll(&mut acquire).expect("three connections, three classes"))
        .collect();
        let mut read = acquiring(&admission, DbClass::Read);
        let mut commit = acquiring(&admission, DbClass::Commit);
        let mut control = acquiring(&admission, DbClass::Control);
        assert!(poll(&mut read).is_none());
        assert!(poll(&mut commit).is_none());
        assert!(poll(&mut control).is_none());
        let mut held = held.into_iter();
        // The read's connection frees: it lies beyond both reserves, so the
        // control waiter, first in line, takes it.
        drop(held.next());
        assert!(poll(&mut control).is_some());
        assert!(poll(&mut commit).is_none());
        assert!(poll(&mut read).is_none());
        drop(held.next());
        assert!(poll(&mut commit).is_some());
        assert!(poll(&mut read).is_none());
    }

    fn futures_from<const N: usize>(
        admission: &Arc<ClassAdmission>,
        classes: [DbClass; N],
    ) -> Vec<Acquire> {
        classes
            .into_iter()
            .map(|class| acquiring(admission, class))
            .collect()
    }

    #[tokio::test]
    async fn a_waiter_that_gives_up_leaves_no_place_behind() {
        let (live, _charges) = holding(2);
        let admission = ClassAdmission::new(live, Arc::default());
        let commit = admission.acquire(DbClass::Commit).await.unwrap();
        let control = admission.acquire(DbClass::Control).await.unwrap();
        let mut waiting = acquiring(&admission, DbClass::Commit);
        assert!(poll(&mut waiting).is_none());
        drop(waiting);
        drop(commit);
        assert_eq!(admission.in_use(DbClass::Commit), 0);
        // Granted, then dropped before it was polled again.
        let mut granted = acquiring(&admission, DbClass::Control);
        assert!(poll(&mut granted).is_none());
        drop(control);
        assert_eq!(admission.in_use(DbClass::Control), 1);
        drop(granted);
        assert_eq!(admission.in_use(DbClass::Control), 0);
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
            async move { admission.acquire(DbClass::Read).await.map(drop) }
        });
        charges.push(live.try_charge().unwrap());
        waiting.await.unwrap().unwrap();
        watcher.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn a_waiter_is_admitted_when_the_reserve_before_it_falls() {
        let (live, _charges) = holding(MIN_TARGET);
        let admission = ClassAdmission::new(Arc::clone(&live), Arc::default());
        let watcher = spawn_supply_watcher(Arc::clone(&admission), Arc::clone(&live));
        // Three commits at once leave the commit reserve at three for a
        // window, though none is in use: with control's one, four of the five
        // connections are reserved.
        let commits = [
            admission.acquire(DbClass::Commit).await.unwrap(),
            admission.acquire(DbClass::Commit).await.unwrap(),
            admission.acquire(DbClass::Commit).await.unwrap(),
        ];
        let peaked = TokioInstant::now();
        drop(commits);
        let _read = admission.acquire(DbClass::Read).await.unwrap();
        let waiting = tokio::spawn({
            let admission = Arc::clone(&admission);
            async move { admission.acquire(DbClass::Read).await.map(drop) }
        });
        waiting.await.unwrap().unwrap();
        assert_eq!(peaked.elapsed(), PEAK_WINDOW);
        watcher.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn a_node_that_cannot_connect_reports_its_capacity_spent() {
        let (live, _charges) = holding(2);
        let admission = ClassAdmission::new(live, Arc::default());
        let _commit = admission.acquire(DbClass::Commit).await.unwrap();
        let _control = admission.acquire(DbClass::Control).await.unwrap();
        let started = tokio::time::Instant::now();
        let error = admission.acquire(DbClass::Read).await.unwrap_err();
        assert!(
            error
                .downcast_ref::<PersistenceCapacityExhausted>()
                .is_some()
        );
        assert_eq!(started.elapsed(), CHECKOUT_WAIT);
        assert_eq!(admission.in_use(DbClass::Read), 0);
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

    fn class_of(index: u8) -> DbClass {
        all_classes()[usize::from(index) % 5]
    }

    proptest! {
        // Feature: dsql-healthy-connections, Property 23: Classes never wait beside a free connection
        #[test]
        fn an_admission_never_takes_from_another_class_reserve(
            in_use in prop::array::uniform5(0usize..6),
            held in 0usize..40,
            reserves in prop::array::uniform2(1usize..8),
            class in 0u8..5,
        ) {
            let class = class_of(class);
            let supply = Supply { in_use, held, reserves };
            let [control, commit] = supply.free_reserves();
            if supply.admits(class) {
                let mut after = supply;
                after.in_use[class_index(class)] += 1;
                let [control_after, commit_after] = after.free_reserves();
                if class != DbClass::Control {
                    prop_assert_eq!(control_after, control);
                }
                if class != DbClass::Commit {
                    prop_assert_eq!(commit_after, commit);
                }
            } else {
                // Every free connection lies in a reserve, and none in its own.
                prop_assert!(supply.free() <= control + commit);
                let own = match class {
                    DbClass::Control => control,
                    DbClass::Commit => commit,
                    DbClass::Read | DbClass::Projection | DbClass::Maintenance => 0,
                };
                prop_assert_eq!(own, 0);
            }
        }
    }

    #[derive(Clone, Debug)]
    enum Step {
        Acquire(u8),
        Release(usize),
        Hold(usize),
    }

    fn step() -> impl Strategy<Value = Step> {
        prop_oneof![
            4 => (0u8..5).prop_map(Step::Acquire),
            3 => any::<usize>().prop_map(Step::Release),
            1 => (0usize..12).prop_map(Step::Hold),
        ]
    }

    proptest! {
        // Feature: dsql-healthy-connections, Property 23: Classes never wait beside a free connection
        #[test]
        fn classes_wait_only_when_every_free_connection_is_reserved_for_another(
            start_held in 0usize..12,
            steps in prop::collection::vec(step(), 1..120),
        ) {
            // Paused, so no admission's wait runs out while the test polls.
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .start_paused(true)
                .build()
                .unwrap();
            let _entered = runtime.enter();
            let (live, mut charges) = holding(start_held);
            let admission = ClassAdmission::new(Arc::clone(&live), Arc::default());
            let mut pending: Vec<(DbClass, Acquire)> = Vec::new();
            let mut admitted: Vec<ClassPermit> = Vec::new();
            let mut peaks = [0usize; 2];
            for step in steps {
                match step {
                    Step::Acquire(class) => {
                        let class = class_of(class);
                        pending.push((class, acquiring(&admission, class)));
                    }
                    Step::Release(index) if !admitted.is_empty() => {
                        admitted.swap_remove(index % admitted.len());
                    }
                    Step::Release(_) => {}
                    Step::Hold(held) => {
                        charges.truncate(held);
                        while charges.len() < held {
                            charges.push(live.try_charge().unwrap());
                        }
                        admission.grant_waiting();
                    }
                }
                let mut still = Vec::new();
                for (class, mut acquire) in pending {
                    match poll(&mut acquire) {
                        Some(permit) => admitted.push(permit),
                        None => still.push((class, acquire)),
                    }
                }
                pending = still;
                let supply = admission.lock().supply(live.held(), TokioInstant::now());
                for (reserve, class) in [DbClass::Control, DbClass::Commit].into_iter().enumerate() {
                    peaks[reserve] = peaks[reserve].max(supply.in_use[class_index(class)]);
                    prop_assert_eq!(supply.reserves[reserve], peaks[reserve].max(1));
                }
                for (class, _) in &pending {
                    prop_assert!(
                        !supply.admits(*class),
                        "{:?} waits beside a connection it may use: {:?}",
                        class,
                        supply
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn dsql_permit_mark_bad_and_connection_error_paths_are_stable() {
        let (live, _charges) = holding(MIN_TARGET);
        let admission = ClassAdmission::new(live, Arc::default());
        let class_permit = admission.acquire(DbClass::Commit).await.unwrap();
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
