//! The DSQL connection reservoir: the one pool of physical connections every
//! engine holds, whether it runs as one node of a `tokeirad` fleet or as the
//! embedded engine that owns its cluster.
//!
//! A caller first gets an operation-class admission, then checkout takes the
//! ready connection returned most recently, waiting up to [`CHECKOUT_WAIT`]
//! for one, or reports `Empty` so the caller can shed work. Background tasks
//! fill the reservoir, replace old connections, check idle ones, settle the
//! ones a caller left mid-exchange and follow the fleet's ledger; checkout
//! never connects or calls DynamoDB itself.
//!
//! The invariants:
//!
//! - **A node holds no more connections than it may.** The most it may hold is
//!   the lower of its allocation, the share of the fleet's connections the
//!   ledger gives it, and what the process's own limits allow
//!   (`ProcessLimits`). Every connection, and every connect in flight, holds
//!   one place in the `LiveCount`, as a `LiveCharge` taken before the
//!   connect and given back when it is dropped. No path releases a place by
//!   hand, so none can release one twice or forget to.
//! - **A process limit never ends a node's service.** However much everything
//!   else in the process uses, the node keeps, and opens again, the connections
//!   that it needs to go on (`process_limits`). It closes others only after a
//!   limit has allowed fewer for `CLOSE_AFTER`.
//! - **A connection counts as held only once it is open.** Class admission
//!   admits one operation for each connection held. A place counts as being
//!   opened from the change that takes it, through the wait for the ledger and
//!   the connect, until its connection is in the ready stack. Counted sooner,
//!   it would admit an operation that finds no connection.
//! - **Replacement comes first, inside the node's share.** The rotator connects
//!   a replacement before it retires the connection it replaces, so the node
//!   never dips while it renews its connections. The replacement takes a place
//!   like any connect: the refiller leaves one place free for it while no
//!   caller waits, so rotation never takes the node past its allocation.
//! - **No connection is handed out too old.** DSQL closes a connection after 60
//!   minutes and a transaction may run for 5, so a connection is handed out
//!   only while `age + GUARD_WINDOW` stays within 55 minutes: at most 54 min
//!   15 s (`hand_out_age`). The rotator renews every connection about every
//!   `LIFETIME`; the scanner retires any connection that reaches the
//!   hand-out age, whether or not its replacement was admitted.
//! - **A dead connection is not handed out.** A connection idle for
//!   `CHECKOUT_PING_IDLE` is pinged before it is handed out, and idle
//!   connections are pinged about every `IDLE_CHECK_INTERVAL`. A connection
//!   whose ping fails is retired, and its place freed at once.
//! - **A caller giving up never costs a connection.** A connection returned in
//!   the middle of an exchange is *unsettled* (`operation`): the settler reads
//!   every reply still owed, rolls back, and returns it to the ready stack. It
//!   closes one that fails to settle within `SETTLE_TIMEOUT`. Either ends a
//!   `COMMIT` that the caller left under way, and until then the background
//!   loops are told of it once a second (`commit_wakes`).
//! - **A class admission travels with its connection.** It is released only
//!   once the connection is back in the ready stack, or retired. Releasing it
//!   first would let the next caller of that class find the stack empty while
//!   the connection it needs is still on its way back.
//! - **Every connect is booked from the fleet's ledger.** The refiller and the
//!   rotator book each connect before they open it, and report a refusal from
//!   DSQL to the ledger, so a refusal pauses every node's connects at once and
//!   one probe ends the pause. Nothing else counts as a refusal. Connects in
//!   flight are bounded by the fleet's learned burst.

use std::{
    cmp::Reverse,
    collections::{HashSet, VecDeque},
    error::Error as StdError,
    fmt,
    future::Future,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration as StdDuration, Instant},
};

use anyhow::{Result, ensure};
use sqlx::{Connection, Executor, PgConnection};
use tokeira_observability::OutcomeLabel;
use tokio::{
    sync::{Notify, Semaphore, futures::Notified, mpsc, watch},
    task::{JoinHandle, JoinSet},
};

use crate::metrics;

use super::{
    DSQL_MAX_CONNECTION_DURATION, DSQL_MAX_TRANSACTION, MIN_TARGET, PhysicalConnectionFactory,
    ReservoirConfig,
    connection::{ClassPermit, WindowMax},
    connection_factory::create_within_timeout,
    ledger::{Ledger, LedgerView, NodeUse, PROBE_TIMEOUT, Priority, Refusal, Withheld},
    operation::ConnectionFlags,
    process_limits::{Allowance, ProcessLimits},
};

/// How long a connection serves before the rotator replaces it. The rotator
/// takes one turn every `LIFETIME / held`, so each connection is replaced
/// about this long after it opened, and the node's connects for replacement
/// are spread evenly instead of arriving in waves.
pub(crate) const LIFETIME: StdDuration = StdDuration::from_secs(50 * 60);
/// No connection is handed out this close to the end of its hand-out time.
pub(crate) const GUARD_WINDOW: StdDuration = StdDuration::from_secs(45);
/// How often the scanner looks over the ready stack.
pub(crate) const SCAN_INTERVAL: StdDuration = StdDuration::from_secs(1);
/// The longest a start waits for its starting connections, one per operation
/// class. A start that runs out of time serves with the connections it holds
/// while the refiller keeps filling: a fleet started at once shares the
/// cluster's connection burst and then its rate, so a node may not fill within
/// this time however healthy.
pub(crate) const WARMUP_TIMEOUT: StdDuration = StdDuration::from_secs(30);
/// How long the refiller waits before looking again when it has nothing to
/// do.
pub(crate) const REFILLER_IDLE_INTERVAL: StdDuration = StdDuration::from_millis(100);
/// How long the refiller waits after a connect that failed because the process
/// has no free file. It fails before it reaches DSQL, so a node that has lost its
/// last connections would otherwise try as often as the fleet's rate allows, each
/// time with a write to the ledger and a warning. The files are counted again
/// about once a second, and a pass of the scanner frees some as often.
pub(crate) const NO_FREE_FILE_PAUSE: StdDuration = StdDuration::from_secs(1);
/// The shortest wait before the refiller asks the ledger again after it
/// booked nothing, so a wait the ledger rounds to nothing never spins.
const LEAST_RETRY: StdDuration = StdDuration::from_millis(1);
/// How often the reservoir reports its use to the ledger for its entry, and
/// asks the ledger to grow its allocation when callers wait with every
/// connection in use.
pub(crate) const USE_REPORT_INTERVAL: StdDuration = StdDuration::from_secs(1);
/// The shortest time between rotation turns when the node holds nothing, so
/// a rotator with nothing to rotate looks again soon without spinning.
const ROTATION_IDLE_INTERVAL: StdDuration = StdDuration::from_secs(1);
/// Longest checkout waits for a connection when none is ready.
///
/// A caller admitted by its class finds a connection unless one is between
/// retirement and its replacement: the scanner retired it, an operation broke
/// it, or the refiller cannot connect. A returned connection arrives within
/// microseconds and a replacement within one connect, a few hundred
/// milliseconds against a loaded cluster, so one second covers the gap with
/// room to spare while staying far below the deadlines clients set on their
/// calls. The storage layer does not see a request's deadline; a cancelled
/// request drops the wait.
pub const CHECKOUT_WAIT: StdDuration = StdDuration::from_secs(1);
/// A connection idle this long is pinged before it is handed out. One used
/// more recently is not: its own traffic shows whether it is alive.
pub(crate) const CHECKOUT_PING_IDLE: StdDuration = StdDuration::from_secs(1);
/// Each idle connection is pinged about this often. An idle connection costs
/// nothing only while it sends nothing: pinging 9,000 idle connections every
/// second would cost a sole owner 9,000 round trips a second, where this
/// interval costs 30. A connection found dead late errs safe: the fleet
/// thinks it holds more than it does, so it opens fewer, never more.
pub(crate) const IDLE_CHECK_INTERVAL: StdDuration = StdDuration::from_secs(5 * 60);
/// A ping is a protocol `Sync`, answered in one round trip: milliseconds,
/// even from another Region.
pub(crate) const PING_TIMEOUT: StdDuration = StdDuration::from_secs(1);
/// The longest a settle may take. Tokeira's statements take milliseconds, so
/// a settle that waits longer is waiting on something stuck; DSQL bills every
/// second a transaction stays open, and closing the connection ends it at
/// once. A new connection costs less than keeping it.
pub(crate) const SETTLE_TIMEOUT: StdDuration = StdDuration::from_secs(5);
/// How often the background loops are told, while a connection settles, of the
/// `COMMIT` that its caller left there. DSQL may have applied it at any moment.
/// A second is about as long as the pace at which these loops look while they
/// have work.
const LEFT_COMMIT_TOLD_EVERY: StdDuration = StdDuration::from_secs(1);

/// The most a connection may have aged when it is handed out: DSQL's
/// connection duration, less the longest transaction begun on it, less
/// `guard_window`. With the default guard window, 54 min 15 s.
pub(crate) fn hand_out_age(guard_window: StdDuration) -> StdDuration {
    let cutoff = DSQL_MAX_CONNECTION_DURATION.saturating_sub(DSQL_MAX_TRANSACTION);
    StdDuration::try_from(cutoff)
        .expect("DSQL's connection duration exceeds its longest transaction")
        .saturating_sub(guard_window)
}

/// The places a node has taken, and how many of them have no connection yet.
#[derive(Clone, Copy, Debug, Default)]
struct Places {
    /// Every place taken: connections held, and connections being opened.
    taken: usize,
    /// Of those, the places whose connection has not reached the ready stack:
    /// they wait for the ledger, or for their connect.
    opening: usize,
}

/// The number of live connections a reservoir holds, against the most it may.
///
/// Live connections are the ready ones, the ones checked out, the ones
/// settling and the ones being opened. Each holds one [`LiveCharge`], so the
/// count changes only when a charge is taken or dropped. The most the node may
/// hold is the lower of its target, what its process allows, and its
/// allocation, the share the fleet's ledger gives it.
///
/// What the process allows is two numbers. The node opens connections up to
/// its target, which follows the latest reading. It closes them only above what
/// it keeps ([`ProcessLimits::keeps`]). While enough of the process's limits is
/// free, one bad reading stops new connections and closes none, but for one whose
/// turn to be replaced comes just then.
///
/// Class admission admits operations against the connections *held*: the live
/// ones less those being opened.
#[derive(Debug)]
pub(crate) struct LiveCount {
    /// One lock over both counts, so a place is never seen as taken and not
    /// yet as being opened. Admission would read such a place as a connection
    /// and admit an operation on it, while the ledger may book nothing for
    /// minutes. Two atomic counts leave that gap however they are ordered.
    places: Mutex<Places>,
    target: AtomicUsize,
    keeps: AtomicUsize,
    allocation: AtomicUsize,
    /// Notified whenever the connections held change, for class admission.
    held_changed: Notify,
}

impl LiveCount {
    /// A count against `target`, with an unbounded allocation until a ledger
    /// sets one.
    pub(crate) fn new(target: usize) -> Arc<Self> {
        metrics::set_dsql_reservoir_live_connections(0);
        Arc::new(Self {
            places: Mutex::default(),
            target: AtomicUsize::new(target),
            keeps: AtomicUsize::new(target),
            allocation: AtomicUsize::new(usize::MAX),
            held_changed: Notify::new(),
        })
    }

    fn places(&self) -> MutexGuard<'_, Places> {
        // Every critical section leaves the two counts consistent.
        self.places.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Take a place if the count is below the most the node may hold. The
    /// place counts as being opened until its connection reaches the ready
    /// stack.
    pub(crate) fn try_charge(self: &Arc<Self>) -> Option<LiveCharge> {
        self.try_charge_within(self.limit())
    }

    /// Take a place for the refiller: below the most the node may hold, less
    /// one place kept for the rotator while no caller waits. Callers waiting
    /// outrank renewal, and a node at its starting size keeps all of them.
    pub(crate) fn try_charge_for_refill(
        self: &Arc<Self>,
        callers_wait: bool,
    ) -> Option<LiveCharge> {
        if callers_wait {
            self.try_charge_within(self.limit())
        } else {
            self.try_charge_within(self.fill_level())
        }
    }

    /// What the refiller fills the node to while no caller waits: the most it
    /// may hold, less the place kept for the rotator's replacement, which a
    /// node at its starting size does not keep.
    pub(crate) fn fill_level(&self) -> usize {
        let limit = self.limit();
        limit - usize::from(limit > MIN_TARGET)
    }

    /// The count is compared and raised under one lock, so two creations can
    /// never both take the last place, and the count never passes a limit that
    /// was not lowered under it.
    fn try_charge_within(self: &Arc<Self>, limit: usize) -> Option<LiveCharge> {
        let taken = {
            let mut places = self.places();
            if places.taken >= limit {
                return None;
            }
            places.taken += 1;
            places.opening += 1;
            places.taken
        };
        metrics::set_dsql_reservoir_live_connections(taken);
        Some(LiveCharge {
            live: Arc::clone(self),
            opening: true,
        })
    }

    pub(crate) fn count(&self) -> usize {
        self.places().taken
    }

    /// Live connections that have opened: those ready, checked out, being
    /// pinged and settling. Never more than are open, so an operation admitted
    /// against this count has a connection to wait for.
    pub(crate) fn held(&self) -> usize {
        let places = self.places();
        places.taken - places.opening
    }

    pub(crate) fn target(&self) -> usize {
        self.target.load(Ordering::Acquire)
    }

    /// Set what the process allows, which the sizer recomputes on every view:
    /// the connections up to which the node may open more, and those above which
    /// it closes some.
    pub(crate) fn set_target(&self, target: usize, keeps: usize) {
        // What the node keeps first, so that a risen target never opens a
        // connection that the scanner takes for one too many.
        self.keeps.store(keeps, Ordering::Release);
        self.target.store(target, Ordering::Release);
    }

    pub(crate) fn allocation(&self) -> usize {
        self.allocation.load(Ordering::Acquire)
    }

    pub(crate) fn set_allocation(&self, allocation: usize) {
        self.allocation.store(allocation, Ordering::Release);
    }

    /// The most live connections the node may open up to now.
    pub(crate) fn limit(&self) -> usize {
        self.target().min(self.allocation())
    }

    /// Live connections above the most the node keeps, which the scanner and
    /// the return path retire as they meet them. Positive only after the ledger
    /// lowered the allocation, or the process what it keeps, under connections
    /// already live.
    pub(crate) fn excess(&self) -> usize {
        let keeps = self.keeps.load(Ordering::Acquire);
        self.count().saturating_sub(keeps.min(self.allocation()))
    }

    /// A future that completes once the connections held change; enable it
    /// before looking at the count, so a change in between is not missed.
    pub(crate) fn held_changed(&self) -> Notified<'_> {
        self.held_changed.notified()
    }
}

/// One place in a reservoir's [`LiveCount`].
///
/// Taken before the ledger is asked for a connect, never cloned, and given
/// back exactly once, when it is dropped — with a failed attempt, or with the
/// connection it travels with, wherever that connection is dropped.
///
/// The place itself carries whether it still counts as being opened, so an
/// attempt that fails, is refused, times out or is cancelled gives up both
/// counts in the one change its drop makes, and no path can give up one of
/// them alone.
#[derive(Debug)]
pub(crate) struct LiveCharge {
    live: Arc<LiveCount>,
    opening: bool,
}

impl LiveCharge {
    /// Count this place's connection as held. The ready stack calls this as
    /// it takes the connection in; for a connection that comes back to it,
    /// nothing changes.
    pub(crate) fn opened(&mut self) {
        if !std::mem::replace(&mut self.opening, false) {
            return;
        }
        self.live.places().opening -= 1;
        self.live.held_changed.notify_waiters();
    }
}

impl Drop for LiveCharge {
    fn drop(&mut self) {
        let taken = {
            let mut places = self.live.places();
            places.taken -= 1;
            if self.opening {
                places.opening -= 1;
            }
            places.taken
        };
        metrics::set_dsql_reservoir_live_connections(taken);
        if !self.opening {
            self.live.held_changed.notify_waiters();
        }
    }
}

/// Callers waiting for a connection, and the most connections in use since
/// the last report, from which the follower keeps the node's recent peak for
/// its entry in the ledger.
#[derive(Debug, Default)]
pub(crate) struct Demand {
    waiting: AtomicUsize,
    peak_in_use: AtomicUsize,
}

impl Demand {
    pub(crate) fn waiting(&self) -> usize {
        self.waiting.load(Ordering::Acquire)
    }

    /// Count one caller waiting for as long as the guard lives.
    pub(crate) fn wait(self: &Arc<Self>) -> Waiting {
        self.waiting.fetch_add(1, Ordering::AcqRel);
        Waiting(Arc::clone(self))
    }

    fn saw_in_use(&self, in_use: usize) {
        self.peak_in_use.fetch_max(in_use, Ordering::AcqRel);
    }

    /// The most in use since the last call, which starts the next span from
    /// `in_use` now.
    fn take_peak(&self, in_use: usize) -> usize {
        self.peak_in_use.swap(in_use, Ordering::AcqRel).max(in_use)
    }
}

/// One caller counted as waiting, until it is dropped.
#[derive(Debug)]
pub(crate) struct Waiting(Arc<Demand>);

impl Drop for Waiting {
    fn drop(&mut self) {
        self.0.waiting.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Where a connection is in its life. The reservoir's paths decide on it: a
/// permit sets it when it returns its connection, and the return path routes
/// the connection by it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum EntryState {
    /// In the ready stack, or on its way there.
    Ready,
    /// Checked out by a caller.
    InUse,
    /// Returned in the middle of an exchange; the settler must settle it
    /// before it serves again.
    Unsettled,
    /// Returned unusable (`mark_bad`); it is closed.
    Retiring,
}

/// One physical connection and what the reservoir knows about it.
#[derive(Debug)]
pub struct ReservoirEntry {
    /// The physical connection.
    pub(crate) connection: PgConnection,
    /// When it opened: its age decides rotation and the hand-out limit.
    pub(crate) created_at: Instant,
    /// When it last answered: a return, a ping or its creation. Its idle time
    /// decides the liveness checks.
    pub(crate) last_used: Instant,
    /// Marks set by an operation that used it, shared with every holder.
    pub(crate) flags: ConnectionFlags,
    pub(crate) state: EntryState,
    /// This connection's place in the live count, given back when the entry
    /// is dropped, wherever that is.
    place: LiveCharge,
    /// Unique within its reservoir, so the rotator and the scanner can take a
    /// particular entry out of the ready stack.
    pub(crate) id: u64,
}

/// What happens to a connection on its way back to the ready stack.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Route {
    Ready,
    Settle,
    Retire(&'static str),
}

/// Route a connection coming back to the ready stack, from a caller, the
/// settler, or the ready stack itself at checkout or a scan.
///
/// A connection that is going to be closed anyway is never settled: closing
/// it ends whatever was unfinished on it.
fn route(
    state: EntryState,
    flags: &ConnectionFlags,
    past_hand_out_age: bool,
    over_limit: bool,
) -> Route {
    if state == EntryState::Retiring {
        Route::Retire("bad_flag")
    } else if flags.is_broken() {
        Route::Retire("broken")
    } else if flags.is_rotated() {
        Route::Retire("expired")
    } else if past_hand_out_age {
        Route::Retire("guard_window")
    } else if over_limit {
        Route::Retire("budget_cap")
    } else if state == EntryState::Unsettled || flags.is_unsettled() {
        Route::Settle
    } else {
        Route::Ready
    }
}

/// The ready connections, the one returned most recently on top.
///
/// Each connection prepares a statement the first time it runs it, in a round
/// trip of its own, and keeps sqlx's default of 100 prepared statements.
/// Handed out oldest first, thousands of connections would take turns and most
/// requests would land on one that had not prepared their statement. Handed
/// out most recent first, a small working set stays prepared, and the rest
/// stay idle and cost nothing. New, rotated-in and idle-checked connections go
/// to the bottom, so they do not displace the working set.
///
/// The stack is unbounded: a raised allocation must never block a return.
#[derive(Debug, Default)]
struct ReadyStack {
    stack: Mutex<Stack>,
    /// Notified once for every connection pushed, waking one waiting checkout.
    arrived: Notify,
}

#[derive(Debug, Default)]
struct Stack {
    /// The back is the top.
    entries: VecDeque<ReservoirEntry>,
    closed: bool,
}

impl ReadyStack {
    fn lock(&self) -> MutexGuard<'_, Stack> {
        // Every critical section leaves the stack consistent, so a panic in
        // one leaves nothing half-done for the next.
        self.stack.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Put `entry` on top; a closed stack hands it back.
    fn push_top(&self, entry: ReservoirEntry) -> Result<(), ReservoirEntry> {
        self.push(entry, true)
    }

    /// Put `entry` at the bottom; a closed stack hands it back.
    fn push_bottom(&self, entry: ReservoirEntry) -> Result<(), ReservoirEntry> {
        self.push(entry, false)
    }

    fn push(&self, mut entry: ReservoirEntry, top: bool) -> Result<(), ReservoirEntry> {
        let len = {
            let mut stack = self.lock();
            if stack.closed {
                return Err(entry);
            }
            // Counted as held under the lock that puts it in the stack, so an
            // operation admitted on it finds it here, and no path can put a
            // connection in without counting it.
            entry.place.opened();
            if top {
                stack.entries.push_back(entry);
            } else {
                stack.entries.push_front(entry);
            }
            stack.entries.len()
        };
        publish_ready(len);
        self.arrived.notify_one();
        Ok(())
    }

    /// The connection on top, if any; a closed stack is an error.
    fn pop_top(&self) -> Result<Option<ReservoirEntry>, ReservoirError> {
        let mut stack = self.lock();
        if stack.closed {
            return Err(ReservoirError::Closed);
        }
        let entry = stack.entries.pop_back();
        if entry.is_some() {
            publish_ready(stack.entries.len());
        }
        Ok(entry)
    }

    fn len(&self) -> usize {
        self.lock().entries.len()
    }

    /// Take out every entry `select` picks, scanning from the bottom.
    fn take_where(&self, mut select: impl FnMut(&ReservoirEntry) -> bool) -> Vec<ReservoirEntry> {
        let mut stack = self.lock();
        let mut taken = Vec::new();
        let mut kept = VecDeque::with_capacity(stack.entries.len());
        for entry in stack.entries.drain(..) {
            if select(&entry) {
                taken.push(entry);
            } else {
                kept.push_back(entry);
            }
        }
        stack.entries = kept;
        publish_ready(stack.entries.len());
        taken
    }

    /// Take out up to `most` entries from the bottom, the longest idle.
    fn take_bottom(&self, most: usize) -> Vec<ReservoirEntry> {
        let mut stack = self.lock();
        let most = most.min(stack.entries.len());
        let taken = stack.entries.drain(..most).collect();
        publish_ready(stack.entries.len());
        taken
    }

    /// Take out the entries whose ids are in `ids`.
    fn take_ids(&self, ids: &HashSet<u64>) -> Vec<ReservoirEntry> {
        self.take_where(|entry| ids.contains(&entry.id))
    }

    /// The ready connection opened longest ago: its id, and its flags so the
    /// rotator can retire it even if a caller takes it meanwhile.
    fn oldest(&self) -> Option<(u64, ConnectionFlags)> {
        self.lock()
            .entries
            .iter()
            .min_by_key(|entry| entry.created_at)
            .map(|entry| (entry.id, entry.flags.clone()))
    }

    /// How long each ready connection has been idle, with its id.
    fn idle_times(&self, now: Instant) -> Vec<(StdDuration, u64)> {
        self.lock()
            .entries
            .iter()
            .map(|entry| (now.saturating_duration_since(entry.last_used), entry.id))
            .collect()
    }

    /// Refuse every later push and hand back what the stack held.
    fn close(&self) -> Vec<ReservoirEntry> {
        let entries = {
            let mut stack = self.lock();
            stack.closed = true;
            stack.entries.drain(..).collect()
        };
        publish_ready(0);
        self.arrived.notify_waiters();
        entries
    }

    fn is_closed(&self) -> bool {
        self.lock().closed
    }
}

fn publish_ready(len: usize) {
    metrics::record_dsql_pool_connections_total(len);
    metrics::set_dsql_reservoir_ready_connections(len);
}

/// What the reservoir's tasks and its callers' permits share.
#[derive(Debug)]
struct Shared {
    ready: ReadyStack,
    live: Arc<LiveCount>,
    demand: Arc<Demand>,
    settle_tx: mpsc::UnboundedSender<Settle>,
    guard_window: StdDuration,
    next_id: AtomicU64,
}

/// A connection for the settler, with the class admission of the caller that
/// left it unsettled, released once it is settled or closed.
#[derive(Debug)]
struct Settle {
    entry: ReservoirEntry,
    class_permit: Option<ClassPermit>,
}

impl Shared {
    fn entry(&self, connection: PgConnection, live: LiveCharge) -> ReservoirEntry {
        let now = Instant::now();
        ReservoirEntry {
            connection,
            created_at: now,
            last_used: now,
            flags: ConnectionFlags::default(),
            state: EntryState::Ready,
            place: live,
            id: self.next_id.fetch_add(1, Ordering::Relaxed),
        }
    }

    fn past_hand_out_age(&self, entry: &ReservoirEntry, now: Instant) -> bool {
        now.saturating_duration_since(entry.created_at) >= hand_out_age(self.guard_window)
    }

    /// Route `entry`. With `count_excess`, a connection above a lowered
    /// limit retires: right for one connection at a time, which lowers the
    /// excess as it goes, and wrong for a sweep over the whole stack, which
    /// retires the excess itself.
    fn route(&self, entry: &ReservoirEntry, count_excess: bool, now: Instant) -> Route {
        route(
            entry.state,
            &entry.flags,
            self.past_hand_out_age(entry, now),
            count_excess && self.live.excess() > 0,
        )
    }

    /// Take back a connection a caller or the settler is done with: put it on
    /// top of the ready stack, settle it, or retire it, then release the
    /// caller's class admission.
    fn give_back(&self, mut entry: ReservoirEntry, class_permit: Option<ClassPermit>) {
        let now = Instant::now();
        match self.route(&entry, true, now) {
            Route::Ready => {
                entry.state = EntryState::Ready;
                entry.last_used = now;
                metrics::record_dsql_pool_connection_returned();
                if let Err(entry) = self.ready.push_top(entry) {
                    retire(entry, "shutdown");
                }
                // Only now may the next caller of this class be admitted: the
                // connection it will check out is already in the stack.
                drop(class_permit);
            }
            Route::Settle => self.settle(entry, class_permit),
            Route::Retire(reason) => {
                // The connection's place goes back before the admission, so
                // the refiller can start the replacement the next caller of
                // this class will wait for.
                retire(entry, reason);
                drop(class_permit);
            }
        }
    }

    fn settle(&self, mut entry: ReservoirEntry, class_permit: Option<ClassPermit>) {
        entry.state = EntryState::Unsettled;
        if let Err(error) = self.settle_tx.send(Settle {
            entry,
            class_permit,
        }) {
            // The settler stopped: the reservoir is shutting down.
            let Settle {
                entry,
                class_permit,
            } = error.0;
            retire(entry, "shutdown");
            drop(class_permit);
        }
    }
}

/// Record a retirement and close the connection; dropping the entry gives its
/// place in the live count back.
fn retire(entry: ReservoirEntry, reason: &'static str) {
    metrics::record_dsql_reservoir_connection_age(reason, entry.created_at.elapsed());
    metrics::record_dsql_pool_connection_retired(reason);
    // Others can hold the flags for longer than the connection lives.
    let flags = entry.flags.clone();
    drop(entry);
    flags.commit_over();
}

/// The way back into a reservoir for a connection a caller checked out.
#[derive(Clone, Debug)]
pub struct ReturnPath(Arc<Shared>);

impl ReturnPath {
    /// Take back a checked-out connection, then release the caller's class
    /// admission. Runs no I/O, so a permit's `Drop` may call it.
    pub(crate) fn give_back(&self, entry: ReservoirEntry, class_permit: Option<ClassPermit>) {
        self.0.give_back(entry, class_permit);
    }
}

#[derive(Debug)]
pub enum ReservoirError {
    Empty,
    Closed,
}

impl fmt::Display for ReservoirError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => formatter.write_str("DSQL reservoir is empty"),
            Self::Closed => formatter.write_str("DSQL reservoir is closed"),
        }
    }
}

impl StdError for ReservoirError {}

/// How warmup ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WarmupOutcome {
    /// The node holds its starting connections, one per operation class.
    Started { held: usize },
    /// The warmup time passed with `held` connections.
    TimedOut { held: usize },
}

/// Caller-owned monotonic deadline for a reservoir's warmup. Warmup also ends
/// at `WARMUP_TIMEOUT`, whichever comes first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WarmupDeadline {
    at: Instant,
}

impl WarmupDeadline {
    /// Wrap an absolute process-monotonic startup deadline.
    pub const fn new(at: Instant) -> Self {
        Self { at }
    }

    /// Absolute process-monotonic instant at which warmup must stop.
    pub const fn instant(self) -> Instant {
        self.at
    }
}

#[derive(Debug)]
pub struct Reservoir {
    shared: Arc<Shared>,
    /// Absent only in the idle reservoirs tests build without a fleet.
    ledger: Option<Ledger>,
    /// The connects in flight, bounded by the learned burst.
    inflight: Arc<Semaphore>,
    tasks: Vec<JoinHandle<()>>,
    config: ReservoirConfig,
    /// See [`Self::concurrency_ceiling`].
    concurrency_ceiling: usize,
}

impl Reservoir {
    /// Start the reservoir's background tasks and wait for warmup.
    ///
    /// Every connect is booked from `ledger`, and the node holds at most the
    /// lower of the allocation it publishes and what `limits` allow. Warmup
    /// ends once the node holds its starting connections, at `warmup_deadline`,
    /// or after [`WARMUP_TIMEOUT`], whichever comes first. A warmup that times
    /// out does not fail the start: the reservoir serves with the connections
    /// it holds, says how many, and the refiller keeps filling.
    pub(crate) async fn start(
        config: ReservoirConfig,
        factory: Arc<dyn PhysicalConnectionFactory>,
        ledger: Ledger,
        limits: Arc<ProcessLimits>,
        warmup_deadline: WarmupDeadline,
    ) -> Result<Self> {
        let never = std::future::pending();
        Self::start_until(config, factory, ledger, limits, warmup_deadline, never).await
    }

    /// [`Self::start`], whose warmup also ends with `stop`. The caller then shuts
    /// the reservoir down, which takes the node out of the ledger.
    pub(crate) async fn start_until(
        config: ReservoirConfig,
        factory: Arc<dyn PhysicalConnectionFactory>,
        ledger: Ledger,
        limits: Arc<ProcessLimits>,
        warmup_deadline: WarmupDeadline,
        stop: impl Future<Output = ()>,
    ) -> Result<Self> {
        config.validate()?;
        let view = ledger.view();
        let (allocation, burst, fleet_ceiling) = {
            let seen = view.borrow();
            (seen.allocation, seen.learned_burst, seen.ceiling)
        };
        let process_most = to_usize(limits.max_connections(0).max);
        let concurrency_ceiling = process_most.min(to_usize(u64::from(fleet_ceiling)));
        let inflight = Arc::new(Semaphore::new(permits_for(burst)));
        let live = LiveCount::new(process_most);
        live.set_allocation(to_usize(u64::from(allocation)));
        metrics::set_dsql_reservoir_target_connections(live.limit());
        let (settle_tx, settle_rx) = mpsc::unbounded_channel();
        let shared = Arc::new(Shared {
            ready: ReadyStack::default(),
            live,
            demand: Arc::new(Demand::default()),
            settle_tx,
            guard_window: to_std(config.guard_window, GUARD_WINDOW),
            next_id: AtomicU64::new(0),
        });
        publish_ready(0);
        let tasks = vec![
            spawn_refiller(
                factory.clone(),
                Arc::clone(&shared),
                ledger.clone(),
                Arc::clone(&inflight),
                Arc::clone(&limits),
            ),
            tokio::spawn(scan(
                Arc::clone(&shared),
                to_std(config.scan_interval, SCAN_INTERVAL),
            )),
            tokio::spawn(settle_returns(Arc::clone(&shared), settle_rx)),
            tokio::spawn(rotate(
                Arc::clone(&shared),
                ledger.clone(),
                factory,
                to_std(config.base_lifetime, LIFETIME),
            )),
            tokio::spawn(follow(
                ledger.clone(),
                view,
                Arc::clone(&inflight),
                permits_for(burst),
                Arc::clone(&shared.live),
                Arc::clone(&shared.demand),
                limits,
                {
                    let shared = Arc::clone(&shared);
                    move || shared.ready.len()
                },
            )),
        ];
        let reservoir = Self {
            shared,
            ledger: Some(ledger),
            inflight,
            tasks,
            config,
            concurrency_ceiling,
        };
        // Tokio's clock, so a test on a paused clock sees warmup end on time.
        let deadline = tokio::time::Instant::from_std(warmup_deadline.instant())
            .min(tokio::time::Instant::now() + WARMUP_TIMEOUT);
        let warmed = tokio::select! {
            biased;
            () = stop => return Ok(reservoir),
            warmed = reservoir.warmup(deadline) => warmed,
        };
        if let WarmupOutcome::TimedOut { held } = warmed {
            tracing::warn!(
                held_connections = held,
                starting_connections = MIN_TARGET,
                warmup_timeout_seconds = WARMUP_TIMEOUT.as_secs(),
                "the DSQL connection reservoir did not open one connection for each operation \
                 class within its warmup time; serving with the connections it holds while it \
                 keeps filling"
            );
        }
        Ok(reservoir)
    }

    /// Wait until the node holds its starting connections, one per operation
    /// class, or `deadline` passes, and report which.
    pub async fn warmup(&self, deadline: tokio::time::Instant) -> WarmupOutcome {
        let live = &self.shared.live;
        loop {
            // Enabled before the count is read, so a connection that lands in
            // between still wakes this wait: serving starts the moment the
            // fifth is held, not at a later look.
            let changed = live.held_changed();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let held = live.held();
            if held >= MIN_TARGET {
                return WarmupOutcome::Started { held };
            }
            if tokio::time::timeout_at(deadline, changed).await.is_err() {
                let held = live.held();
                return if held >= MIN_TARGET {
                    WarmupOutcome::Started { held }
                } else {
                    WarmupOutcome::TimedOut { held }
                };
            }
        }
    }

    /// Take a ready connection, pinged first if it was idle, waiting
    /// [`CHECKOUT_WAIT`] at most.
    pub async fn checkout(&self) -> Result<ReservoirEntry, ReservoirError> {
        self.checkout_until(tokio::time::Instant::now() + CHECKOUT_WAIT, &mut None)
            .await
    }

    /// Take the ready connection returned most recently, or one that arrives
    /// before `deadline`, or report the reservoir empty.
    ///
    /// A connection idle for `CHECKOUT_PING_IDLE` is pinged first; one whose
    /// ping fails is retired and checkout takes the next, within the same
    /// wait. Dropping this future takes no connection out of service: a
    /// connection being pinged goes to the settler.
    ///
    /// `class_permit` is the caller's admission. It stays with the caller,
    /// unless the ping is cut short: then it goes to the settler with the
    /// connection, because the caller's place is free only once that
    /// connection is.
    pub(crate) async fn checkout_until(
        &self,
        deadline: tokio::time::Instant,
        class_permit: &mut Option<ClassPermit>,
    ) -> Result<ReservoirEntry, ReservoirError> {
        loop {
            let Some(entry) = self.shared.ready.pop_top()? else {
                self.wait_for_arrival(deadline).await?;
                continue;
            };
            let now = Instant::now();
            match self.shared.route(&entry, true, now) {
                Route::Ready => {}
                Route::Settle => {
                    self.shared.settle(entry, None);
                    continue;
                }
                Route::Retire(reason) => {
                    retire(entry, reason);
                    continue;
                }
            }
            let entry = if now.saturating_duration_since(entry.last_used) >= CHECKOUT_PING_IDLE {
                match self
                    .ping_before_handing_out(entry, deadline, class_permit)
                    .await
                {
                    Pinged::Alive(entry) => entry,
                    Pinged::Dead => continue,
                    Pinged::OutOfTime => {
                        metrics::record_dsql_pool_empty_reservoir();
                        return Err(ReservoirError::Empty);
                    }
                }
            } else {
                entry
            };
            let mut entry = entry;
            entry.state = EntryState::InUse;
            let held = self.shared.live.held();
            self.shared
                .demand
                .saw_in_use(held.saturating_sub(self.shared.ready.len()));
            return Ok(entry);
        }
    }

    /// Wait for a connection to arrive, counted as a caller waiting so the
    /// refiller books at `Needed` and the ledger sees demand.
    async fn wait_for_arrival(&self, deadline: tokio::time::Instant) -> Result<(), ReservoirError> {
        let _waiting = self.shared.demand.wait();
        let arrived = self.shared.ready.arrived.notified();
        tokio::pin!(arrived);
        // Registered before the second look, so a push between the two is
        // never missed.
        arrived.as_mut().enable();
        if self.shared.ready.len() > 0 {
            return Ok(());
        }
        if self.shared.ready.is_closed() {
            return Err(ReservoirError::Closed);
        }
        match tokio::time::timeout_at(deadline, arrived).await {
            Ok(()) => Ok(()),
            Err(_elapsed) => {
                metrics::record_dsql_pool_empty_reservoir();
                Err(ReservoirError::Empty)
            }
        }
    }

    async fn ping_before_handing_out(
        &self,
        entry: ReservoirEntry,
        deadline: tokio::time::Instant,
        class_permit: &mut Option<ClassPermit>,
    ) -> Pinged {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let mut pinging = Pinging {
            entry: Some(entry),
            class_permit,
            shared: &self.shared,
        };
        let answered =
            tokio::time::timeout(PING_TIMEOUT.min(remaining), pinging.connection().ping()).await;
        match answered {
            Ok(Ok(())) => Pinged::Alive(pinging.passed()),
            Ok(Err(_)) => {
                pinging.retire("dead_idle");
                Pinged::Dead
            }
            // Cut short by the caller's wait, not by its own timeout: the
            // connection is not known to be dead, so the settler pings it
            // again (dropping `pinging` hands it over).
            Err(_elapsed) if remaining < PING_TIMEOUT => Pinged::OutOfTime,
            Err(_elapsed) => {
                pinging.retire("dead_idle");
                Pinged::Dead
            }
        }
    }

    /// The way back into this reservoir for the connections it hands out.
    pub fn return_path(&self) -> ReturnPath {
        ReturnPath(Arc::clone(&self.shared))
    }

    pub fn ready_count(&self) -> usize {
        self.shared.ready.len()
    }

    /// Connections this reservoir holds: ready, checked out, settling and
    /// being created.
    pub fn live_count(&self) -> usize {
        self.shared.live.count()
    }

    /// Connections this reservoir holds that have connected.
    pub fn held(&self) -> usize {
        self.shared.live.held()
    }

    /// The most this node should hold now: the lower of its allocation and
    /// what its process allows.
    pub fn target(&self) -> usize {
        self.shared.live.limit()
    }

    pub(crate) fn live(&self) -> &Arc<LiveCount> {
        &self.shared.live
    }

    /// Callers waiting for a connection, which class admission adds its
    /// waiters to.
    pub(crate) fn demand(&self) -> &Arc<Demand> {
        &self.shared.demand
    }

    pub fn config(&self) -> &ReservoirConfig {
        &self.config
    }

    /// The most connections this node could ever hold: what its process
    /// allowed at startup, capped by the fleet's ceiling. Fixed for the
    /// reservoir's life, so callers can size structures by it once.
    pub fn concurrency_ceiling(&self) -> usize {
        self.concurrency_ceiling
    }

    /// Retire ready connections until `keep` remain, as a mass retirement
    /// would, so tests can watch the refill. Returns how many were retired.
    #[cfg(any(test, feature = "dsql-integration"))]
    pub fn retire_ready_for_tests(&self, keep: usize) -> usize {
        let excess = self.shared.ready.len().saturating_sub(keep);
        let retired = self.shared.ready.take_bottom(excess);
        let count = retired.len();
        for entry in retired {
            retire(entry, "guard_window");
        }
        count
    }

    /// A reservoir with an empty ready stack, no ledger, and no background
    /// task but its settler, for tests of checkout and the return path.
    /// Tests inside this crate can supply connections with `add_ready_for_tests`.
    #[cfg(any(test, feature = "dsql-integration", feature = "test-support"))]
    pub fn idle_for_tests(config: ReservoirConfig) -> Self {
        let (settle_tx, settle_rx) = mpsc::unbounded_channel();
        let shared = Arc::new(Shared {
            ready: ReadyStack::default(),
            live: LiveCount::new(usize::MAX),
            demand: Arc::new(Demand::default()),
            settle_tx,
            guard_window: to_std(config.guard_window, GUARD_WINDOW),
            next_id: AtomicU64::new(0),
        });
        let settler = tokio::spawn(settle_returns(Arc::clone(&shared), settle_rx));
        Self {
            shared,
            ledger: None,
            inflight: Arc::new(Semaphore::new(1)),
            tasks: vec![settler],
            config,
            // The test ledger's ceiling, as a reservoir started alone has.
            concurrency_ceiling: usize::try_from(super::ledger::policy::count::ceiling_target(
                super::quota::TEST_CONNECTION_LIMIT,
            ))
            .expect("the test ledger's ceiling is positive"),
        }
    }

    /// Put `connection` on top of the ready stack as a connection just
    /// returned, taking a place in the live count for it.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn add_ready_for_tests(&self, connection: PgConnection) -> ConnectionFlags {
        self.add_aged_for_tests(connection, StdDuration::ZERO, StdDuration::ZERO)
    }

    /// Put `connection` on top of the ready stack as one opened `age` ago and
    /// idle for `idle`, taking a place in the live count for it. Returns its
    /// flags, shared with whoever checks it out.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn add_aged_for_tests(
        &self,
        connection: PgConnection,
        age: StdDuration,
        idle: StdDuration,
    ) -> ConnectionFlags {
        let charge = self
            .shared
            .live
            .try_charge()
            .expect("a test reservoir has room for the connections it is given");
        let mut entry = self.shared.entry(connection, charge);
        let now = Instant::now();
        entry.created_at = now
            .checked_sub(age)
            .expect("the clock reaches back that far");
        entry.last_used = now
            .checked_sub(idle)
            .expect("the clock reaches back that far");
        let flags = entry.flags.clone();
        if self.shared.ready.push_top(entry).is_err() {
            panic!("a test added a connection to a closed reservoir");
        }
        flags
    }

    /// A reservoir that books from a ledger of its own in memory, as the only
    /// node of its cluster, holding at most `most` connections.
    #[cfg(any(test, feature = "dsql-integration"))]
    pub async fn start_alone_for_tests(
        config: ReservoirConfig,
        factory: Arc<dyn PhysicalConnectionFactory>,
        most: usize,
    ) -> Result<Self> {
        let ledger = Ledger::alone_for_tests("reservoir.dsql.test").await;
        Self::start(
            config,
            factory,
            ledger,
            Arc::new(ProcessLimits::capped(
                u64::try_from(most).unwrap_or(u64::MAX),
            )),
            WarmupDeadline::new(Instant::now() + WARMUP_TIMEOUT),
        )
        .await
    }

    /// A reservoir that books from the fleet's ledger in the DynamoDB `table`,
    /// as `tokeirad` does, for the cluster at `endpoint` in `region`, holding
    /// at most `most` connections.
    #[cfg(feature = "dsql-integration")]
    pub async fn start_in_fleet_for_tests(
        config: ReservoirConfig,
        factory: Arc<dyn PhysicalConnectionFactory>,
        most: usize,
        dynamodb: aws_sdk_dynamodb::Client,
        table: &str,
        endpoint: &str,
        region: &str,
    ) -> Result<Self> {
        let ledger = Ledger::in_dynamodb(dynamodb, table, endpoint, region).await;
        Self::start(
            config,
            factory,
            ledger,
            Arc::new(ProcessLimits::capped(
                u64::try_from(most).unwrap_or(u64::MAX),
            )),
            WarmupDeadline::new(Instant::now() + WARMUP_TIMEOUT),
        )
        .await
    }

    /// A reservoir that books from `ledger`, holding at most `most`
    /// connections, for a test that chooses its own ledger.
    #[cfg(feature = "dsql-integration")]
    pub(crate) async fn start_on_ledger_for_tests(
        config: ReservoirConfig,
        factory: Arc<dyn PhysicalConnectionFactory>,
        ledger: Ledger,
        most: usize,
    ) -> Result<Self> {
        Self::start(
            config,
            factory,
            ledger,
            Arc::new(ProcessLimits::capped(
                u64::try_from(most).unwrap_or(u64::MAX),
            )),
            WarmupDeadline::new(Instant::now() + WARMUP_TIMEOUT),
        )
        .await
    }

    /// The statements prepared on this reservoir's connections, and how many
    /// connections hold them, read at a moment when every connection it holds
    /// is ready. sqlx reports no round trip it spends preparing a statement,
    /// so a test counts them from each connection's statement cache. Waits up
    /// to `within` for the connections in use to come back.
    #[cfg(feature = "dsql-integration")]
    pub async fn prepared_statements_for_tests(
        &self,
        within: StdDuration,
    ) -> anyhow::Result<(usize, usize)> {
        let counted = async {
            loop {
                let arrived = self.shared.ready.arrived.notified();
                tokio::pin!(arrived);
                // Registered before the look, so a return between the two is
                // never missed.
                arrived.as_mut().enable();
                {
                    let stack = self.shared.ready.lock();
                    if stack.entries.len() >= self.shared.live.held() {
                        let prepared = stack
                            .entries
                            .iter()
                            .map(|entry| entry.connection.cached_statements_size())
                            .sum();
                        return (prepared, stack.entries.len());
                    }
                }
                arrived.await;
            }
        };
        tokio::time::timeout(within, counted)
            .await
            .map_err(|_| anyhow::anyhow!("connections were still in use after {within:?}"))
    }

    /// Wait up to `within` for the node to fill to what its refiller holds
    /// while no caller waits: `Ok` with the connections held once it has,
    /// `Err` with those held when the time ran out.
    #[cfg(any(test, feature = "dsql-integration"))]
    pub async fn filled_for_tests(&self, within: StdDuration) -> Result<usize, usize> {
        let live = &self.shared.live;
        let filled = async {
            loop {
                let changed = live.held_changed();
                tokio::pin!(changed);
                changed.as_mut().enable();
                let held = live.held();
                if held >= live.fill_level() {
                    return held;
                }
                changed.await;
            }
        };
        tokio::time::timeout(within, filled)
            .await
            .map_err(|_| live.held())
    }

    /// Stop handing out connections and stop the background tasks. Ready
    /// connections close now; a connection still checked out closes when its
    /// permit drops, because the stack no longer takes returns.
    pub(crate) fn begin_shutdown(&self) {
        for entry in self.shared.ready.close() {
            retire(entry, "shutdown");
        }
        self.abort_tasks();
    }

    /// Leave the fleet's ledger, releasing this node's allocation at once
    /// rather than when its entry lapses. An error means that the entry may
    /// still be there.
    pub(crate) async fn leave(&self) -> Result<()> {
        if let Some(ledger) = &self.ledger {
            ensure!(
                ledger.leave().await?,
                "the DSQL connection ledger refused every try to take this node out, as it does \
                 while other nodes write to it"
            );
        }
        Ok(())
    }

    /// Stop the reservoir and leave the fleet's ledger. Connections still
    /// checked out close as their permits drop; the process stopping closes
    /// any left moments later, well inside the margin the fleet ceiling keeps
    /// below the cluster's limit.
    ///
    /// The reservoir has stopped even when this returns an error, which says
    /// why the node may still be in the ledger.
    pub async fn shutdown(&self) -> Result<()> {
        self.begin_shutdown();
        self.leave().await
    }

    fn abort_tasks(&self) {
        for task in &self.tasks {
            task.abort();
        }
        // Ends any wait to shrink the in-flight permits.
        self.inflight.close();
    }
}

impl Drop for Reservoir {
    fn drop(&mut self) {
        self.begin_shutdown();
    }
}

enum Pinged {
    Alive(ReservoirEntry),
    Dead,
    OutOfTime,
}

/// A connection being pinged at checkout. Dropped before the ping ends — the
/// caller gave up, or its wait ran out — it goes to the settler, which pings
/// it again, so a caller giving up never costs a connection. The caller's
/// admission goes with it: released now, it would admit the next caller to a
/// connection that isn't there.
struct Pinging<'a> {
    entry: Option<ReservoirEntry>,
    class_permit: &'a mut Option<ClassPermit>,
    shared: &'a Shared,
}

impl Pinging<'_> {
    fn connection(&mut self) -> &mut PgConnection {
        &mut self
            .entry
            .as_mut()
            .expect("a connection being pinged is held until the ping ends")
            .connection
    }

    fn passed(mut self) -> ReservoirEntry {
        let mut entry = self
            .entry
            .take()
            .expect("a connection being pinged is held until the ping ends");
        entry.last_used = Instant::now();
        entry
    }

    fn retire(mut self, reason: &'static str) {
        if let Some(entry) = self.entry.take() {
            retire(entry, reason);
        }
    }
}

impl Drop for Pinging<'_> {
    fn drop(&mut self) {
        if let Some(entry) = self.entry.take() {
            self.shared.settle(entry, self.class_permit.take());
        }
    }
}

/// How a connect ended, as the refiller reports it to the ledger.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Connect {
    Connected,
    /// DSQL refused it for one of its limits.
    Refused(Refusal),
    /// Anything else: a DNS lookup, a transport error, a timeout. It says
    /// nothing about the cluster's limits, so the ledger is not told.
    Failed,
    /// Failed likewise, in a process that had no free file when it last counted
    /// them. The next one would most likely fail at once too, so the refiller
    /// waits before it.
    NoFreeFile,
}

/// Keep the reservoir at the most it may hold, booking each connect from the
/// ledger. New connections go to the bottom of the ready stack.
fn spawn_refiller(
    factory: Arc<dyn PhysicalConnectionFactory>,
    shared: Arc<Shared>,
    ledger: Ledger,
    inflight: Arc<Semaphore>,
    limits: Arc<ProcessLimits>,
) -> JoinHandle<()> {
    let live = Arc::clone(&shared.live);
    let demand = Arc::clone(&shared.demand);
    tokio::spawn(refill(
        inflight,
        live,
        ledger,
        demand,
        move |charge, refill_started| {
            let factory = Arc::clone(&factory);
            let shared = Arc::clone(&shared);
            let limits = Arc::clone(&limits);
            async move {
                let (mut outcome, entry) = connect(factory.as_ref(), &shared, charge).await;
                if outcome == Connect::Failed && limits.no_free_file() {
                    outcome = Connect::NoFreeFile;
                }
                record_refill(outcome, refill_started);
                if let Some(entry) = entry
                    && let Err(entry) = shared.ready.push_bottom(entry)
                {
                    // Shutdown won the race after the connection was made.
                    retire(entry, "shutdown");
                }
                outcome
            }
        },
    ))
}

fn record_refill(outcome: Connect, refill_started: Instant) {
    let label = if outcome == Connect::Connected {
        OutcomeLabel::Success
    } else {
        OutcomeLabel::Failure
    };
    metrics::record_dsql_reservoir_refill_duration(label, refill_started.elapsed());
}

/// Open one connection under `live`, and report how the connect ended. A
/// failed, timed-out or cancelled attempt drops `live` and gives its place
/// back.
async fn connect(
    factory: &dyn PhysicalConnectionFactory,
    shared: &Shared,
    live: LiveCharge,
) -> (Connect, Option<ReservoirEntry>) {
    let create_started = Instant::now();
    let created = create_within_timeout(factory).await;
    metrics::record_dsql_reservoir_connection_create_duration(create_started.elapsed());
    match created {
        Ok(connection) => {
            metrics::record_dsql_pool_connection_created();
            (Connect::Connected, Some(shared.entry(connection, live)))
        }
        Err(error) => {
            metrics::record_dsql_reservoir_refill_error("factory");
            metrics::record_dsql_connection_error(error.kind());
            tracing::warn!(error = %error, error_kind = error.kind(), "failed to create DSQL connection");
            (
                error.refusal().map_or(Connect::Failed, Connect::Refused),
                None,
            )
        }
    }
}

/// The refiller's loop. `create` makes one connection under the charge it is
/// given, puts it in the ready stack, which counts it as held, and reports how
/// the connect ended; the fleet simulations drive this same loop with a
/// simulated cluster.
///
/// One task decides, in this order: an in-flight permit, a place in the live
/// count, a booking from the ledger. Each booked connect then runs as its own
/// task in a `JoinSet` this task owns, holding its in-flight permit
/// throughout, so aborting the refiller at shutdown cancels every connect it
/// started, and each cancelled connect's [`LiveCharge`] gives its place back.
/// A connection checked out is still live, so it is not replaced: the node
/// never holds more connections than it may, however many are in use.
///
/// The refiller asks at `Needed` while callers wait or while the node holds
/// fewer than its starting connections, one per class, and at `Refill`
/// otherwise. When the ledger books nothing, it waits the time the ledger
/// gives, holding nothing: during a pause that is the pause's end, the same
/// for every node. After a connect that failed for want of a file, it waits
/// [`NO_FREE_FILE_PAUSE`].
pub(crate) async fn refill<C, F>(
    inflight: Arc<Semaphore>,
    live: Arc<LiveCount>,
    ledger: Ledger,
    demand: Arc<Demand>,
    create: C,
) where
    C: Fn(LiveCharge, Instant) -> F,
    F: Future<Output = Connect> + Send + 'static,
{
    let mut creating = JoinSet::new();
    loop {
        let Ok(inflight_permit) = Arc::clone(&inflight).acquire_owned().await else {
            return;
        };
        let mut no_free_file = false;
        while let Some(ended) = creating.try_join_next() {
            no_free_file |= matches!(ended, Ok(Connect::NoFreeFile));
        }
        if no_free_file {
            tokio::time::sleep(NO_FREE_FILE_PAUSE).await;
            // One pause for all the connects that failed together.
            while creating.try_join_next().is_some() {}
        }
        let callers_wait = demand.waiting() > 0;
        let Some(charge) = live.try_charge_for_refill(callers_wait) else {
            drop(inflight_permit);
            tokio::time::sleep(REFILLER_IDLE_INTERVAL).await;
            continue;
        };
        let priority = if callers_wait || live.held() < MIN_TARGET {
            Priority::Needed
        } else {
            Priority::Refill
        };
        let refill_started = Instant::now();
        // The place is taken before the booking, so this node never spends
        // the fleet's rate on a connection it has no room for.
        let admission = match ledger.admit(priority).await {
            Ok(admission) => admission,
            Err(withheld) => {
                drop(charge);
                drop(inflight_permit);
                tracing::trace!(
                    reason = %withheld.reason,
                    retry_in_ms = withheld.retry_in.as_millis(),
                    "the DSQL connection ledger booked no connect"
                );
                tokio::time::sleep(withheld.retry_in.max(LEAST_RETRY)).await;
                continue;
            }
        };
        let probe = admission.is_probe();
        let attempt = create(charge, refill_started);
        let live = Arc::clone(&live);
        creating.spawn(async move {
            // Held for the whole attempt, so at most the learned burst of
            // connects run at once.
            let _inflight_permit = inflight_permit;
            let ended = if probe {
                // One hung probe must not hold every node's connects; a
                // dropped attempt gives its place back.
                tokio::time::timeout(PROBE_TIMEOUT, attempt)
                    .await
                    .unwrap_or_else(|_elapsed| {
                        metrics::record_dsql_reservoir_refill_error("probe_timeout");
                        Connect::Failed
                    })
            } else {
                attempt.await
            };
            report(admission, ended, &live).await;
            ended
        });
    }
}

/// Tell the ledger how a booked connect ended.
async fn report(admission: super::ledger::Admission, ended: Connect, live: &LiveCount) {
    match ended {
        Connect::Connected => admission.succeeded().await,
        Connect::Refused(refusal) => {
            let held = u32::try_from(live.held()).unwrap_or(u32::MAX);
            admission.refused(refusal, held).await;
        }
        // A probe dropped unanswered frees the probe for the next node that
        // asks.
        Connect::Failed | Connect::NoFreeFile => drop(admission),
    }
}

/// In-flight permits for a learned burst: at least one, so a node can always
/// connect.
fn permits_for(burst: u32) -> usize {
    usize::try_from(burst).unwrap_or(usize::MAX).max(1)
}

/// The rotator: one turn every `lifetime / held`, so a node renews each of its
/// connections about once a lifetime, at an even pace.
async fn rotate(
    shared: Arc<Shared>,
    ledger: Ledger,
    factory: Arc<dyn PhysicalConnectionFactory>,
    lifetime: StdDuration,
) {
    let held = Arc::clone(&shared.live);
    pace_turns(
        lifetime,
        move || held.held(),
        || {
            let (shared, ledger, factory) =
                (Arc::clone(&shared), ledger.clone(), Arc::clone(&factory));
            async move {
                rotation_turn(&shared, &ledger, |charge| {
                    let factory = Arc::clone(&factory);
                    let shared = Arc::clone(&shared);
                    async move { connect(factory.as_ref(), &shared, charge).await }
                })
                .await
            }
        },
    )
    .await;
}

/// Take a `turn` every `lifetime / held`.
///
/// Turns are timed from when the last one was due, not from when it ended, so
/// the time a turn spends booking and connecting does not stretch the
/// interval: a sole owner holding 9,000 connections turns every 333 ms, and a
/// 100 ms connect timed from the end would renew each connection every 65
/// minutes instead of 50, past the hand-out age. A turn that outlasts its
/// whole interval starts the next interval from then, so a stall is never
/// made up in a burst.
///
/// `held` is read again at least every [`ROTATION_IDLE_INTERVAL`] while a
/// turn is awaited, not once per interval: the count moves as the node fills,
/// and an interval fixed while it held one connection would be a whole
/// lifetime, after which the connections it opened together as it filled
/// would all reach the hand-out age at once. The first turn comes one
/// interval after the node last held nothing.
pub(crate) async fn pace_turns<F>(
    lifetime: StdDuration,
    held: impl Fn() -> usize,
    mut turn: impl FnMut() -> F,
) where
    F: Future<Output = Turn>,
{
    // Tokio's clock, so tests on paused time move it.
    let mut last = tokio::time::Instant::now();
    loop {
        let holding = held();
        let now = tokio::time::Instant::now();
        if holding == 0 {
            last = now;
            tokio::time::sleep(ROTATION_IDLE_INTERVAL).await;
            continue;
        }
        let interval = turn_interval(lifetime, holding);
        let due = last + interval;
        if due > now {
            tokio::time::sleep_until(due.min(now + ROTATION_IDLE_INTERVAL)).await;
            continue;
        }
        last = if now.duration_since(due) >= interval {
            now
        } else {
            due
        };
        let ended = turn().await;
        tracing::trace!(turn = ?ended, "DSQL connection rotation turn");
    }
}

/// The time between two rotation turns while the node holds `held`.
pub(crate) fn turn_interval(lifetime: StdDuration, held: usize) -> StdDuration {
    match u32::try_from(held) {
        Ok(0) => ROTATION_IDLE_INTERVAL,
        Ok(held) => lifetime / held,
        Err(_) => lifetime / u32::MAX,
    }
}

/// How one rotation turn ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Turn {
    /// The replacement is in the ready stack and the old connection retired,
    /// or marked to retire when its caller returns it.
    Rotated,
    /// No connection is ready to rotate.
    NothingReady,
    /// Every place is taken: callers waiting took the place kept for
    /// rotation, or the node is at its starting size, which keeps none. The
    /// old connection stays until the scanner retires it at the hand-out age.
    NoPlace,
    /// Every place was taken with no caller waiting, above the refiller's
    /// fill level: the connection whose turn it was is retired without a
    /// replacement, so the node keeps a place for the next turn.
    Trimmed,
    /// The ledger booked nothing, or the connect failed or was refused. The
    /// old connection stays.
    NotReplaced,
}

/// Take one rotation turn on the ready connection opened longest ago: book a
/// `Rotation` admission, connect the replacement, put it in the ready stack,
/// and only then retire the old connection.
async fn rotation_turn<C, F>(shared: &Shared, ledger: &Ledger, create: C) -> Turn
where
    C: FnOnce(LiveCharge) -> F,
    F: Future<Output = (Connect, Option<ReservoirEntry>)>,
{
    let Some((old, old_flags)) = shared.ready.oldest() else {
        return Turn::NothingReady;
    };
    let Some(charge) = shared.live.try_charge() else {
        // A node comes to hold its whole limit, with no place for a
        // replacement, when callers waited and the refiller filled the place
        // kept for rotation, or when a lowered limit left the scanner
        // retiring down to it. Once no caller waits, the connection whose
        // turn this is goes without a replacement, which returns the node to
        // the refiller's fill level. Waiting for a place instead would leave
        // every turn without one, and the node's connections would reach the
        // hand-out age unreplaced, together.
        if shared.demand.waiting() == 0 && shared.live.count() > shared.live.fill_level() {
            let trimmed = shared.ready.take_ids(&HashSet::from([old]));
            if !trimmed.is_empty() {
                for entry in trimmed {
                    retire(entry, "budget_cap");
                }
                return Turn::Trimmed;
            }
        }
        return Turn::NoPlace;
    };
    let Some(admission) = book_rotation(ledger).await else {
        return Turn::NotReplaced;
    };
    let attempt = create(charge);
    let (ended, replacement) = if admission.is_probe() {
        // A rotation can take the fleet's probe like any connect, and one
        // hung probe must not hold every node's connects. A dropped attempt
        // gives its place back.
        tokio::time::timeout(PROBE_TIMEOUT, attempt)
            .await
            .unwrap_or_else(|_elapsed| {
                metrics::record_dsql_reservoir_refill_error("probe_timeout");
                (Connect::Failed, None)
            })
    } else {
        attempt.await
    };
    let turn = match replacement.map(|entry| shared.ready.push_bottom(entry)) {
        None => Turn::NotReplaced,
        // Shutdown won the race after the connection was made.
        Some(Err(replacement)) => {
            retire(replacement, "shutdown");
            Turn::NotReplaced
        }
        Some(Ok(())) => {
            // Marked first, so a caller that took the old connection
            // meanwhile retires it on return, and checkout and the scanner
            // retire it wherever they meet it.
            old_flags.mark_rotated();
            for entry in shared.ready.take_ids(&HashSet::from([old])) {
                retire(entry, "expired");
            }
            Turn::Rotated
        }
    };
    // Reported last: telling the ledger is a store write that can take its
    // whole timeout, and a replacement already open serves meanwhile.
    report(admission, ended, &shared.live).await;
    turn
}

/// Book a rotation's connect, or `None` to skip the turn.
///
/// A rotation told to wait (behind the front of the `Rotation` line, for the
/// open burst, or after a write that met another node's) waits and asks
/// again, as the refiller does: the line admits each priority's waiting
/// requests in turn across nodes, and a node that walked away would leave its
/// place in the line for every node's rotations to wait on until it lapsed.
/// In a fleet whose rotations meet in the line, most turns would be lost and
/// connections would age past the hand-out age unreplaced. Waiting holds only
/// the place the refiller keeps for rotation, and the turns after it are not
/// made up in a burst ([`pace_turns`]).
///
/// The turn is skipped only when the fleet is opening nothing: in a pause,
/// while another node's probe is in flight, or while the node cannot read the
/// store or has opened its whole last allocation out of reach. The connection
/// it would have replaced stays, and the next turn tries again.
pub(crate) async fn book_rotation(ledger: &Ledger) -> Option<super::ledger::Admission> {
    loop {
        match ledger.admit(Priority::Rotation).await {
            Ok(admission) => return Some(admission),
            Err(withheld) => match withheld.reason {
                Withheld::Paused | Withheld::Probing | Withheld::Full | Withheld::Unread => {
                    return None;
                }
                Withheld::Spent | Withheld::Behind | Withheld::Turn | Withheld::Contended => {
                    tokio::time::sleep(withheld.retry_in.max(LEAST_RETRY)).await;
                }
            },
        }
    }
}

/// The scanner: once every `interval`, retire what must go from the ready
/// stack, hand unsettled connections to the settler, and ping the idle
/// connections whose check is due.
async fn scan(shared: Arc<Shared>, interval: StdDuration) {
    loop {
        tokio::time::sleep(interval).await;
        scan_pass(&shared, interval, Instant::now()).await;
    }
}

/// One pass of the scanner, as of `now`, which tests move ahead of the clock.
async fn scan_pass(shared: &Shared, interval: StdDuration, now: Instant) {
    for entry in shared
        .ready
        .take_where(|entry| shared.route(entry, false, now) != Route::Ready)
    {
        match shared.route(&entry, false, now) {
            Route::Settle => shared.settle(entry, None),
            Route::Retire(reason) => retire(entry, reason),
            Route::Ready => {
                if let Err(entry) = shared.ready.push_bottom(entry) {
                    retire(entry, "shutdown");
                }
            }
        }
    }
    // The allocation was lowered under connections already held: the most
    // idle go first, and nothing in use is interrupted.
    for entry in shared.ready.take_bottom(shared.live.excess()) {
        retire(entry, "budget_cap");
    }
    let mut idle = shared.ready.idle_times(now);
    idle.retain(|(idle, _)| *idle >= IDLE_CHECK_INTERVAL / 2);
    idle.sort_unstable_by_key(|(idle, _)| Reverse(*idle));
    let idle_desc: Vec<StdDuration> = idle.iter().map(|(idle, _)| *idle).collect();
    let due = pings_due(&idle_desc, IDLE_CHECK_INTERVAL, interval);
    if due == 0 {
        return;
    }
    let ids = idle.iter().take(due).map(|(_, id)| *id).collect();
    let mut pings = JoinSet::new();
    for mut entry in shared.ready.take_ids(&ids) {
        pings.spawn(async move {
            let answered = tokio::time::timeout(PING_TIMEOUT, entry.connection.ping()).await;
            (entry, matches!(answered, Ok(Ok(()))))
        });
    }
    while let Some(pinged) = pings.join_next().await {
        // A ping task never panics; an aborted one means shutdown.
        let Ok((mut entry, alive)) = pinged else {
            continue;
        };
        if !alive {
            retire(entry, "dead_idle");
            continue;
        }
        entry.last_used = now;
        // Back to the bottom: an idle connection stays idle, and the working
        // set on top keeps its prepared statements.
        if let Err(entry) = shared.ready.push_bottom(entry) {
            retire(entry, "shutdown");
        }
    }
}

/// How many idle connections to ping on this pass, given how long each has
/// been idle, longest first, so that every one is pinged before it has been
/// idle for `interval`, at an even pace.
///
/// The `k` longest idle must all be pinged within the time the `k`-th has
/// left, `interval − idle[k]`, which spans this pass and `(interval −
/// idle[k]) / pass` more; spread evenly, this pass takes `ceil(k / passes)`
/// of them.
/// The pass pings the most any `k` needs. Idle times spread evenly over the
/// interval — the steady state — give `N × pass / interval`: at 9,000 idle
/// connections, 30 a second. Connections that went idle together are pinged
/// in a run that brings them back to the steady state.
pub(crate) fn pings_due(
    idle_desc: &[StdDuration],
    interval: StdDuration,
    pass: StdDuration,
) -> usize {
    let pass_us = pass.as_micros().max(1);
    idle_desc
        .iter()
        .enumerate()
        .map(|(index, idle)| {
            let left = interval.saturating_sub(*idle).as_micros();
            // This pass and every later one up to the deadline.
            let passes = left / pass_us + 1;
            let needed = u128::try_from(index + 1).unwrap_or(u128::MAX);
            usize::try_from(needed.div_ceil(passes)).unwrap_or(usize::MAX)
        })
        .max()
        .unwrap_or(0)
}

/// The settler: settle each unsettled connection as its own task, so one slow
/// settle holds up no other.
async fn settle_returns(shared: Arc<Shared>, mut settle_rx: mpsc::UnboundedReceiver<Settle>) {
    let mut settling = JoinSet::new();
    loop {
        tokio::select! {
            job = settle_rx.recv() => {
                let Some(job) = job else {
                    return;
                };
                let shared = Arc::clone(&shared);
                settling.spawn(async move { settle_one(&shared, job).await });
            }
            Some(_) = settling.join_next(), if !settling.is_empty() => {}
        }
    }
}

async fn settle_one(shared: &Shared, job: Settle) {
    let Settle {
        mut entry,
        class_permit,
    } = job;
    let settled = {
        let settling = tokio::time::timeout(SETTLE_TIMEOUT, settle(&mut entry.connection));
        tokio::pin!(settling);
        loop {
            tokio::select! {
                settled = &mut settling => break settled,
                () = tokio::time::sleep(LEFT_COMMIT_TOLD_EVERY) => {
                    entry.flags.tell_of_left_commit();
                }
            }
        }
    };
    match settled {
        Ok(Ok(())) => {
            entry.flags.settled();
            entry.state = EntryState::Ready;
            shared.give_back(entry, class_permit);
        }
        Ok(Err(_)) => {
            retire(entry, "unsettled");
            drop(class_permit);
        }
        Err(_elapsed) => {
            retire(entry, "unsettled");
            drop(class_permit);
        }
    }
}

/// Read every reply the connection still owes, then end any transaction the
/// server still has open.
///
/// sqlx's `ping` first waits for every reply owed by an exchange a dropped
/// future left unfinished, and flushes a `ROLLBACK` a dropped transaction
/// queued; then it sends a `Sync`. `ROLLBACK` outside a transaction only
/// warns, so it is sent unconditionally: it also ends a transaction a
/// cancelled `BEGIN` opened, which sqlx never learned of.
async fn settle(connection: &mut PgConnection) -> Result<(), sqlx::Error> {
    connection.ping().await?;
    connection.execute(sqlx::raw_sql("ROLLBACK")).await?;
    Ok(())
}

/// Follow the ledger's view and report this node's use to it; `ready` counts
/// the connections ready for checkout. The fleet simulations drive this same
/// loop beside the refiller.
///
/// On every view, the sizer sets the most the node may hold: the live count
/// takes the view's allocation and what the process allows (the scanner and
/// the return path retire what is above the allocation or above what the node
/// keeps, and nothing in use is interrupted), and the in-flight permits follow
/// the learned burst. Once every [`USE_REPORT_INTERVAL`]: the process's allowance is read
/// again, the node's use goes to its entry, and while callers wait with every
/// place taken and the allocation is what holds the node below what its
/// process allows, the node asks the ledger to grow it.
#[allow(clippy::too_many_arguments)] // Each is one shared piece of the reservoir the loop follows.
pub(crate) async fn follow(
    ledger: Ledger,
    mut view: watch::Receiver<LedgerView>,
    inflight: Arc<Semaphore>,
    mut permits: usize,
    live: Arc<LiveCount>,
    demand: Arc<Demand>,
    limits: Arc<ProcessLimits>,
    ready: impl Fn() -> usize,
) {
    let mut report = tokio::time::interval(USE_REPORT_INTERVAL);
    report.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut shares = view.borrow().clone();
    // The node's recent peak is the most in use over `PEAK_WINDOW`, not over
    // the last report: a node whose burst of work ended a second ago must not
    // release the connections it needed for it, nor count as idle to a node
    // whose callers wait.
    let mut recent = WindowMax::default();
    loop {
        tokio::select! {
            changed = view.changed() => {
                if changed.is_err() {
                    return;
                }
                let burst = {
                    let seen = view.borrow_and_update();
                    shares = seen.clone();
                    seen.learned_burst
                };
                live.set_allocation(to_usize(u64::from(shares.allocation)));
                size(&live, &limits, shares.fair_share);
                permits = resize(&inflight, permits, permits_for(burst));
            }
            _ = report.tick() => {
                let keeps = size(&live, &limits, shares.fair_share);
                let held = live.held();
                let in_use = held.saturating_sub(ready());
                let waiting = demand.waiting();
                let count = |value: usize| u32::try_from(value).unwrap_or(u32::MAX);
                ledger.report_use(NodeUse {
                    held: count(held),
                    in_use: count(in_use),
                    waiting: count(waiting),
                    peak: count({
                        let now = tokio::time::Instant::now();
                        recent.record(now, demand.take_peak(in_use));
                        recent.most(now)
                    }),
                    // What it keeps, not its latest reading: the ledger takes
                    // an allocation above this number back at once, and the
                    // node's connections with it.
                    most: u32::try_from(keeps.max).unwrap_or(u32::MAX),
                });
                metrics::record_dsql_node_connections(metrics::DsqlNodeGauges {
                    endpoint: ledger.endpoint(),
                    fair_share: shares.fair_share,
                    allocation: shares.allocation,
                    held,
                    in_use,
                    limited_by: keeps
                        .limited_by
                        .map_or("none", |(kind, _)| kind.label()),
                });
                let (allocation, target) = (live.allocation(), live.target());
                if waiting > 0 && live.count() >= live.limit() && allocation < target {
                    ledger.grow(count(target - allocation), true).await;
                }
            }
        }
    }
}

/// The sizer: set the live count's target to what the process allows now, and
/// what it keeps to what the process has allowed of late. Warns once when that
/// holds the node below its fair share, and when it takes connections away.
/// Returns what the node keeps.
fn size(live: &LiveCount, limits: &ProcessLimits, fair_share: u32) -> Allowance {
    let held = u64::try_from(live.held()).unwrap_or(u64::MAX);
    let latest = limits.max_connections(held);
    let keeps = limits.keeps(latest);
    live.set_target(to_usize(latest.max), to_usize(keeps.max));
    limits.note_fair_share(keeps, u64::from(fair_share));
    limits.note_closing(keeps, held);
    metrics::set_dsql_reservoir_target_connections(live.limit());
    keeps
}

/// Resize `inflight` from `from` permits to `to`. A grown semaphore gains
/// permits at once; a shrunk one forgets them as connects in flight end, so
/// no connect under way is cut short. Returns the new size.
fn resize(inflight: &Arc<Semaphore>, from: usize, to: usize) -> usize {
    if to > from {
        inflight.add_permits(to - from);
    } else if to < from {
        let forget = u32::try_from(from - to).unwrap_or(u32::MAX);
        let inflight = Arc::clone(inflight);
        tokio::spawn(async move {
            // A closed semaphore means the reservoir stopped.
            if let Ok(permits) = inflight.acquire_many_owned(forget).await {
                permits.forget();
            }
        });
    }
    to
}

fn to_usize(value: u64) -> usize {
    usize::try_from(value).unwrap_or(usize::MAX)
}

fn to_std(value: time::Duration, fallback: StdDuration) -> StdDuration {
    value.try_into().unwrap_or(fallback)
}

#[cfg(test)]
mod dropped_call_tests;
#[cfg(test)]
mod fake_server;
#[cfg(test)]
mod fleet_tests;
#[cfg(test)]
mod held_tests;
#[cfg(all(test, feature = "dsql-integration"))]
mod live_tests;
#[cfg(test)]
mod liveness_tests;
#[cfg(test)]
mod scenario_tests;

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;
    use crate::dsql::{DSQL_MAX_CONNECTION_DURATION, DSQL_MAX_TRANSACTION};

    #[test]
    fn the_hand_out_age_leaves_room_for_a_transaction_and_the_guard_window() {
        assert_eq!(
            hand_out_age(GUARD_WINDOW),
            StdDuration::from_secs(54 * 60 + 15)
        );
        let longest = hand_out_age(GUARD_WINDOW) + GUARD_WINDOW;
        assert!(
            longest + StdDuration::try_from(DSQL_MAX_TRANSACTION).unwrap()
                <= StdDuration::try_from(DSQL_MAX_CONNECTION_DURATION).unwrap()
        );
        assert!(LIFETIME < hand_out_age(GUARD_WINDOW));
    }

    #[test]
    fn a_returned_connection_goes_where_its_state_and_flags_say() {
        let clean = ConnectionFlags::default();
        assert_eq!(route(EntryState::InUse, &clean, false, false), Route::Ready);
        assert_eq!(
            route(EntryState::Unsettled, &clean, false, false),
            Route::Settle
        );
        assert_eq!(
            route(EntryState::Retiring, &clean, false, false),
            Route::Retire("bad_flag")
        );
        assert_eq!(
            route(EntryState::Unsettled, &clean, true, false),
            Route::Retire("guard_window")
        );
        assert_eq!(
            route(EntryState::Unsettled, &clean, false, true),
            Route::Retire("budget_cap")
        );
        let unsettled = ConnectionFlags::default();
        unsettled.mark_unsettled();
        assert_eq!(
            route(EntryState::InUse, &unsettled, false, false),
            Route::Settle
        );
        let rotated = ConnectionFlags::default();
        rotated.mark_rotated();
        assert_eq!(
            route(EntryState::InUse, &rotated, false, false),
            Route::Retire("expired")
        );
        let broken = ConnectionFlags::default();
        broken.mark_broken();
        broken.mark_unsettled();
        assert_eq!(
            route(EntryState::Unsettled, &broken, false, false),
            Route::Retire("broken")
        );
    }

    #[test]
    fn rotation_turns_divide_the_lifetime_by_the_connections_held() {
        assert_eq!(
            turn_interval(LIFETIME, 9_000),
            StdDuration::from_millis(333) + StdDuration::from_nanos(333_333)
        );
        assert_eq!(turn_interval(LIFETIME, 1), LIFETIME);
        assert_eq!(turn_interval(LIFETIME, 0), ROTATION_IDLE_INTERVAL);
    }

    #[test]
    fn evenly_spread_idle_connections_are_pinged_at_thirty_a_second_per_nine_thousand() {
        let interval = IDLE_CHECK_INTERVAL;
        let count = 9_000u32;
        // Idle times spread evenly over the eligible half of the interval.
        let idle_desc: Vec<StdDuration> = (0..count / 2)
            .map(|index| interval - interval * (index + 1) / count)
            .collect();
        let due = pings_due(&idle_desc, interval, SCAN_INTERVAL);
        assert!((30..=31).contains(&due), "{due}");
        assert_eq!(pings_due(&[], interval, SCAN_INTERVAL), 0);
    }

    proptest! {
        // Pinging what `pings_due` asks for on every pass, oldest first,
        // reaches every idle connection before it has been idle for the
        // interval.
        #[test]
        fn every_idle_connection_is_pinged_within_the_interval(
            mut idle_secs in prop::collection::vec(150u64..300, 1..400),
        ) {
            let interval = IDLE_CHECK_INTERVAL;
            let pass = SCAN_INTERVAL;
            idle_secs.sort_unstable_by(|left, right| right.cmp(left));
            let mut idle: Vec<StdDuration> =
                idle_secs.into_iter().map(StdDuration::from_secs).collect();
            while !idle.is_empty() {
                let due = pings_due(&idle, interval, pass).min(idle.len());
                prop_assert!(due >= 1);
                idle.drain(..due);
                for left in &mut idle {
                    *left += pass;
                    prop_assert!(*left <= interval, "a connection idled past the interval");
                }
            }
        }
    }

    #[derive(Clone, Debug)]
    enum LiveEvent {
        Charge,
        DropOne(usize),
        /// The target, and how many more the node keeps for a while.
        SetTarget(usize, usize),
        SetAllocation(usize),
    }

    fn live_event() -> impl Strategy<Value = LiveEvent> {
        prop_oneof![
            4 => Just(LiveEvent::Charge),
            3 => any::<usize>().prop_map(LiveEvent::DropOne),
            1 => (0..=40usize, 0..=20usize)
                .prop_map(|(target, more)| LiveEvent::SetTarget(target, more)),
            1 => (0..=50usize).prop_map(LiveEvent::SetAllocation),
        ]
    }

    proptest! {
        // Feature: dsql-reservoir-redesign, Property 9: Live Connections Within the Target
        #[test]
        fn the_live_count_matches_the_charges_held_and_never_grows_past_the_target_or_allocation(
            configured in 0..=40usize,
            events in prop::collection::vec(live_event(), 1..400),
        ) {
            let live = LiveCount::new(configured);
            let mut held = Vec::new();
            let mut target = configured;
            let mut keeps = configured;
            let mut allocation = usize::MAX;
            for event in events {
                let limit = target.min(allocation);
                match event {
                    LiveEvent::Charge => {
                        let before = live.count();
                        match live.try_charge() {
                            Some(charge) => {
                                prop_assert!(before < limit);
                                held.push(charge);
                            }
                            None => prop_assert!(before >= limit),
                        }
                    }
                    LiveEvent::DropOne(index) if !held.is_empty() => {
                        held.swap_remove(index % held.len());
                    }
                    LiveEvent::DropOne(_) => {}
                    LiveEvent::SetTarget(new_target, more) => {
                        target = new_target;
                        keeps = target + more;
                        live.set_target(target, keeps);
                    }
                    LiveEvent::SetAllocation(new_allocation) => {
                        allocation = new_allocation;
                        live.set_allocation(allocation);
                    }
                }
                prop_assert_eq!(live.count(), held.len());
                // Nothing the node keeps is closed, though no more may open.
                prop_assert_eq!(live.excess(), held.len().saturating_sub(keeps.min(allocation)));
                prop_assert!(live.fill_level() <= target.min(allocation));
            }
            // Once every charge taken under an older limit is dropped, the
            // count never passes the current one.
            held.clear();
            while let Some(charge) = live.try_charge() {
                held.push(charge);
            }
            prop_assert_eq!(live.count(), target.min(allocation));
        }
    }

    #[test]
    fn the_refiller_keeps_one_place_for_rotation_unless_callers_wait() {
        let live = LiveCount::new(8);
        let mut held = Vec::new();
        while let Some(charge) = live.try_charge_for_refill(false) {
            held.push(charge);
        }
        assert_eq!(held.len(), 7);
        held.push(live.try_charge_for_refill(true).unwrap());
        assert_eq!(live.count(), 8);
        // A node at its starting size keeps every place.
        let small = LiveCount::new(MIN_TARGET);
        let mut held = Vec::new();
        while let Some(charge) = small.try_charge_for_refill(false) {
            held.push(charge);
        }
        assert_eq!(held.len(), MIN_TARGET);
    }

    #[test]
    fn two_threads_never_both_take_the_last_place() {
        for _ in 0..200 {
            let live = LiveCount::new(MIN_TARGET);
            let taken: Vec<_> = std::thread::scope(|scope| {
                let workers: Vec<_> = (0..4)
                    .map(|_| {
                        let live = Arc::clone(&live);
                        scope.spawn(move || {
                            let mut held = Vec::new();
                            while let Some(charge) = live.try_charge() {
                                held.push(charge);
                            }
                            held
                        })
                    })
                    .collect();
                workers
                    .into_iter()
                    .flat_map(|worker| worker.join().unwrap())
                    .collect()
            });
            assert_eq!(taken.len(), MIN_TARGET);
            assert_eq!(live.count(), MIN_TARGET);
            drop(taken);
            assert_eq!(live.count(), 0);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_empty_reservoir_waits_one_checkout_wait_then_reports_empty() {
        let reservoir = Reservoir::idle_for_tests(ReservoirConfig::default());
        let started = tokio::time::Instant::now();
        assert!(matches!(
            reservoir.checkout().await,
            Err(ReservoirError::Empty)
        ));
        assert_eq!(started.elapsed(), CHECKOUT_WAIT);
    }
}
