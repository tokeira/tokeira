//! Start admission that follows load (`load-driven-admission`).
//!
//! The engine refuses new work only when its own measurements show it cannot
//! take more, and the only work it refuses for load is a client's start that is
//! about to create a run. Work for runs already admitted (polls, completions,
//! heartbeats, signals, updates, queries) is never refused here.
//!
//! Three pieces do this:
//!
//! - **Measurements.** Four load signals, recorded as the work happens and
//!   while it is still going on: how long a run with work waits for an
//!   activation slot ([`ActivationWaits`](crate::ActivationWaits)), how long a
//!   DSQL commit takes, how long a commit or a read waits for a connection, and
//!   the share of DSQL commits that fail (`tokeira_storage::StorageSignals`).
//!   Beside them, the scheduling delay: how long a task at the back of the
//!   runtime's queue waits for its turn (this module's probe). It is reported
//!   and decides nothing, because no value of it tells an engine that keeps up
//!   from an overloaded one.
//! - **The start limit.** Once a tick (one second) the tick loop turns the
//!   measurements into one [`SignalReading`] each, and [`StartLimit`]'s
//!   rule decides whether the limit is open, set, cut, held, raised or
//!   reopened. A token bucket applies a set limit. The same rule says whether
//!   the engine is overloaded ([`StartLimit::is_overloaded`]), limit or no
//!   limit, for background work that should then slow down.
//! - **The check.** Where a client's start is about to create a run, after the
//!   id and conflict policies and before anything is written, the caller asks
//!   [`StartLimit::admit`] for a place. Without one the start is refused with
//!   [`StartRefusedForLoad`], which the edge answers with v1.32.0's
//!   `ErrCacheFull` shape (`common/cache/lru.go @ v1.32.0`, unchanged from
//!   v1.31.0).
//!
//! The fast path, which keeps its runs itself, has a [`StartLimit`] of its own
//! ([`spawn_for_fast_path`]). It follows the same rule from the fast path's own
//! measurements: its appends in place of the commits, and in place of the wait
//! for a slot the time from a request's arrival until its change is handed to
//! the writer. Everything below holds for both limits.
//!
//! # Invariants
//!
//! - An engine that keeps up refuses no start: a first limit needs a load
//!   signal above its target in five ticks in a row. There is one exception.
//!   With fewer than 100 commits to judge by, two that are stuck for more than
//!   about five seconds look like an overload, and then an engine that admits
//!   ten starts a second or more gets a limit.
//! - Ten starts a second are always admitted, whatever the signals say. So few
//!   can't be what overloads an engine, and refusing them would relieve
//!   nothing.
//! - Every constant (window, ticks before a first limit, cut, cooldown, raise,
//!   reopen, the ten starts, minimums, ceilings, fewest samples, probe
//!   interval) is fixed in code. No configuration sets a rate, a limit or a
//!   target.
//! - The rule depends only on its own state, the tick's readings, the tick's
//!   admitted and refused counts, and the time it is given. Every method that
//!   decides takes the time as an argument (`*_at`), so tests drive it with
//!   generated times and never read a clock. The production wrappers read
//!   Tokio's monotonic clock, measured from the limit's creation: the limit
//!   judges rates and gaps between ticks, not stored deadlines, and Tokio's
//!   clock follows paused time in tests and in the simulator.
//! - A shadow limit (`emergency.start_admission = shadow`) decides exactly as
//!   an `on` limit would from the same traffic and refuses nothing: a start it
//!   would have refused is counted as a would-be refusal and not as admitted,
//!   so the admitted rate, and every later decision, match mode `on`.
//! - If the tick loop ends while the engine runs, nothing could ever raise or
//!   reopen the limit, or say that an overload is over, so the loop's guard
//!   does both: the engine fails open.
//!
//! This module never refuses anything by itself: the client entry points in
//! `runtime/lifecycle.rs` and the edge's standalone-activity bridge ask it.

mod signals;
mod tick;

#[cfg(test)]
mod fast_path_tests;
#[cfg(test)]
mod rule_tests;
#[cfg(test)]
mod signals_tests;
#[cfg(test)]
mod stream_tests;
#[cfg(test)]
mod tick_tests;

use std::{
    sync::{
        Mutex, MutexGuard,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

pub use signals::{ACTIVATION_WAIT, HAND_OVER, LatencySpec, SignalReading};
pub use tick::{spawn, spawn_for_fast_path};

/// One tick: the load signals are read and the rule runs once a second.
pub(crate) const TICK: Duration = Duration::from_secs(1);
/// The window is the latest three ticks.
pub(crate) const WINDOW_TICKS: usize = 3;
/// Overloaded ticks in a row before a first limit is set, and before the engine
/// counts as overloaded.
///
/// Work that has ended stays in the window for three ticks, and can have shown
/// in one more while it was under way. A stall of less than a second therefore
/// reads as overload in at most four ticks in a row. The fifth means that the
/// trouble has outlasted it.
const OVERLOADED_AFTER_TICKS: u32 = 5;
/// Starts a second that are always admitted. This one number is the fewest
/// that make a limit worth setting, the lowest limit, and the fewest tokens a
/// full bucket holds.
///
/// A workflow costs about 1.1 ms of CPU (16 cores were 0.89 busy at 13,000 a
/// second), so ten a second are about 1% of one core. An engine that is
/// overloaded while it admits so few is overloaded by other work, and refusing
/// them would hurt their clients and relieve nothing. Ten tokens are one second
/// of the lowest limit: with fewer, a client that starts three runs in one
/// millisecond would be refused two of them.
const ALWAYS_ADMITTED: f64 = 10.0;
/// A set takes the limit to this share of the busiest rate, and a cut to this
/// share of the admitted rate.
const CUT_FACTOR: f64 = 0.9;
/// No cut follows another within this long.
const CUT_COOLDOWN: Duration = Duration::from_secs(6);
/// No cut leaves less than this share of the limit before it.
const DEEPEST_CUT: f64 = 0.5;
/// The raise step, as a share of the limit the last cut left, grows evenly
/// from `RAISE_FROM` to `RAISE_TO` over `RAISE_RAMP` after that cut.
const RAISE_FROM: f64 = 0.005;
const RAISE_TO: f64 = 0.05;
const RAISE_RAMP: Duration = Duration::from_secs(30);
/// A raise adds at least one start a second.
const RAISE_AT_LEAST: f64 = 1.0;
/// Healthy, non-binding ticks in a row after which the limit opens, and healthy
/// ticks in a row after which an engine without a limit is no longer
/// overloaded. One number for both, so that work which follows the state
/// doesn't flap from second to second.
const REOPEN_AFTER_QUIET_TICKS: u32 = 60;
/// The bucket holds a tenth of a second of the limit, and at least
/// [`ALWAYS_ADMITTED`] starts.
const BURST: Duration = Duration::from_millis(100);
/// How far short of a whole token a start may find the bucket.
///
/// A token earned in parts can add up to a little less than one in floating
/// point, and the tenth start of a second would then be refused. The bucket
/// goes that far below zero instead, so no start is gained.
const TOKEN_ROUNDING: f64 = 1e-9;

/// A new-run start was refused because the engine is overloaded. Nothing was
/// written for it.
///
/// The edge answers it with RESOURCE_EXHAUSTED, cause SYSTEM_OVERLOADED and
/// scope SYSTEM: the shape of v1.32.0's `ErrCacheFull`, which can refuse a
/// start when the history cache is full (`common/cache/lru.go @ v1.32.0`). The
/// Go SDK retries RESOURCE_EXHAUSTED and the Rust SDK client waits longer for
/// it than for other retryable codes, so a client retries without code of its
/// own.
#[derive(Clone, Copy, Debug, thiserror::Error, PartialEq, Eq)]
#[error("The server is at capacity; retry the start after a backoff.")]
pub struct StartRefusedForLoad;

/// A call that can create a run, as the start limit's counters label it.
///
/// Only a client's start is ever labelled: a run the engine starts itself (a
/// child, a continued-as-new run, a retry, a cron or scheduled run, a reset,
/// a batch operation's work) never consults the limit.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum StartCall {
    StartWorkflowExecution,
    SignalWithStartWorkflowExecution,
    ExecuteMultiOperation,
    StartActivityExecution,
}

impl StartCall {
    /// Every call, in label order.
    pub const ALL: [StartCall; 4] = [
        StartCall::StartWorkflowExecution,
        StartCall::SignalWithStartWorkflowExecution,
        StartCall::ExecuteMultiOperation,
        StartCall::StartActivityExecution,
    ];

    /// The metric label.
    pub fn as_str(self) -> &'static str {
        match self {
            StartCall::StartWorkflowExecution => "start_workflow_execution",
            StartCall::SignalWithStartWorkflowExecution => "signal_with_start_workflow_execution",
            StartCall::ExecuteMultiOperation => "execute_multi_operation",
            StartCall::StartActivityExecution => "start_activity_execution",
        }
    }
}

/// What one tick did to the start limit.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Decision {
    /// The limit was open and the tick was healthy: it stays open.
    Open,
    /// The limit was open and the tick was overloaded, but not yet the fifth
    /// in a row: it stays open.
    Confirm,
    /// The limit was open and the tick was at least the fifth overloaded one
    /// in a row, but fewer than ten starts a second arrive: it stays open.
    FewStarts,
    /// The limit was open, the tick was at least the fifth overloaded one in a
    /// row, and at least ten starts a second arrive: it is set.
    Set,
    /// The limit was lowered.
    Cut,
    /// The limit is unchanged.
    Hold,
    /// The limit was raised.
    Raise,
    /// A minute of healthy, non-binding ticks opened the limit.
    Reopen,
}

impl Decision {
    /// Every decision, in label order.
    pub const ALL: [Decision; 8] = [
        Decision::Open,
        Decision::Confirm,
        Decision::FewStarts,
        Decision::Set,
        Decision::Cut,
        Decision::Hold,
        Decision::Raise,
        Decision::Reopen,
    ];

    /// The metric label.
    pub fn as_str(self) -> &'static str {
        match self {
            Decision::Open => "open",
            Decision::Confirm => "confirm",
            Decision::FewStarts => "few_starts",
            Decision::Set => "set",
            Decision::Cut => "cut",
            Decision::Hold => "hold",
            Decision::Raise => "raise",
            Decision::Reopen => "reopen",
        }
    }
}

/// What the limit answered one start, before the mode decides what the caller
/// sees.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AdmitOutcome {
    Admitted,
    /// Mode `on`: the start is refused.
    Refused,
    /// Mode `shadow`: the start proceeds, counted as a would-be refusal.
    WouldHaveRefused,
}

/// What one tick did, for its report.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct TickOutcome {
    pub(crate) decision: Decision,
    /// The limit after the tick.
    pub(crate) limit: Option<f64>,
    /// Starts admitted a second over the window.
    pub(crate) admitted_rate: f64,
    /// Whether the engine is overloaded after the tick.
    pub(crate) overloaded: bool,
    /// Whether this tick began or ended the overloaded state.
    pub(crate) state_changed: bool,
}

/// The most new-run starts a second the engine admits, and the rule that moves
/// it once a tick.
///
/// While the limit is open, [`admit`](Self::admit) is one atomic load and one
/// atomic add. While it is set, `admit` locks the state, refills the bucket
/// for the time since its last refill, and takes a token if one is there; it
/// never waits.
pub struct StartLimit {
    /// `true` in mode `on`, `false` in mode `shadow`.
    refuse: bool,
    /// Mirrors `state.rule.limit.is_none()` for the open fast path. It is
    /// written only under the state lock, so it never disagrees with the rule
    /// once the lock is released. A start that reads it just before a tick
    /// flips it is admitted under the old decision, which is harmless: the
    /// next tick counts it.
    open: AtomicBool,
    /// Mirrors `state.rule.overloaded` in the same way.
    overloaded: AtomicBool,
    /// Starts admitted on the open fast path since the last tick.
    admitted_while_open: AtomicU64,
    state: Mutex<LimitState>,
    /// Zero of this limit's time line on Tokio's clock.
    origin: tokio::time::Instant,
}

impl std::fmt::Debug for StartLimit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StartLimit")
            .field("refuse", &self.refuse)
            .field("limit", &self.limit())
            .field("overloaded", &self.is_overloaded())
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
struct LimitState {
    rule: Rule,
    bucket: Bucket,
    /// Starts admitted through the locked path since the last tick.
    admitted: u64,
    /// Refusals, or would-be refusals in shadow mode, since the last tick.
    refused: u64,
}

impl StartLimit {
    /// A limit that starts open. `refuse` is true in mode `on` and false in
    /// mode `shadow`; mode `off` builds no limit at all.
    pub fn new(refuse: bool) -> Self {
        Self {
            refuse,
            open: AtomicBool::new(true),
            overloaded: AtomicBool::new(false),
            admitted_while_open: AtomicU64::new(0),
            state: Mutex::new(LimitState {
                rule: Rule::default(),
                bucket: Bucket::default(),
                admitted: 0,
                refused: 0,
            }),
            origin: tokio::time::Instant::now(),
        }
    }

    /// Whether this limit refuses (mode `on`) or only reports (mode `shadow`).
    pub fn refuses(&self) -> bool {
        self.refuse
    }

    /// The time on this limit's time line: how long since it was created, on
    /// Tokio's clock. A caller that drives [`tick_at`](Self::tick_at) by hand
    /// alongside [`admit`](Self::admit) reads its time here.
    pub fn now(&self) -> Duration {
        self.time_of(tokio::time::Instant::now())
    }

    /// Where `instant` lies on this limit's time line.
    pub(crate) fn time_of(&self, instant: tokio::time::Instant) -> Duration {
        instant.saturating_duration_since(self.origin)
    }

    /// Ask for one new-run start's place. Never waits. In shadow mode always
    /// `Ok`.
    pub fn admit(&self, call: StartCall) -> Result<(), StartRefusedForLoad> {
        // The open fast path reads no clock.
        if self.open.load(Ordering::Acquire) {
            self.admitted_while_open.fetch_add(1, Ordering::Relaxed);
            return Ok(());
        }
        self.admit_at(self.now(), call)
    }

    /// [`admit`](Self::admit) at a given time on this limit's time line.
    pub fn admit_at(&self, now: Duration, call: StartCall) -> Result<(), StartRefusedForLoad> {
        match self.admit_outcome_at(now) {
            AdmitOutcome::Admitted => Ok(()),
            AdmitOutcome::Refused => {
                crate::metrics::record_admission_start_refused(call);
                Err(StartRefusedForLoad)
            }
            AdmitOutcome::WouldHaveRefused => {
                crate::metrics::record_admission_start_would_refuse(call);
                Ok(())
            }
        }
    }

    pub(crate) fn admit_outcome_at(&self, now: Duration) -> AdmitOutcome {
        if self.open.load(Ordering::Acquire) {
            self.admitted_while_open.fetch_add(1, Ordering::Relaxed);
            return AdmitOutcome::Admitted;
        }
        let mut state = self.lock();
        // A tick may have opened the limit since the flag was read.
        let Some(limit) = state.rule.limit else {
            state.admitted += 1;
            return AdmitOutcome::Admitted;
        };
        state.bucket.refill(now, limit);
        if state.bucket.tokens >= 1.0 - TOKEN_ROUNDING {
            state.bucket.tokens -= 1.0;
            state.admitted += 1;
            return AdmitOutcome::Admitted;
        }
        // A would-be refusal is not admitted: shadow mode must compute the
        // same admitted rate as mode `on` would from the same traffic.
        state.refused += 1;
        if self.refuse {
            AdmitOutcome::Refused
        } else {
            AdmitOutcome::WouldHaveRefused
        }
    }

    /// Apply one tick's readings at the current time; see
    /// [`tick_at`](Self::tick_at).
    pub fn tick(&self, readings: &[SignalReading]) -> Decision {
        self.tick_at(self.now(), readings)
    }

    /// Apply one tick's readings at `now` and return its decision. The tick's
    /// admitted and refused counts are drained.
    pub fn tick_at(&self, now: Duration, readings: &[SignalReading]) -> Decision {
        self.tick_outcome_at(now, readings).decision
    }

    pub(crate) fn tick_outcome_at(&self, now: Duration, readings: &[SignalReading]) -> TickOutcome {
        let overloaded = readings.iter().any(SignalReading::is_over_target);
        let mut state = self.lock();
        let was_overloaded = state.rule.overloaded;
        let admitted = self.admitted_while_open.swap(0, Ordering::Relaxed)
            + std::mem::take(&mut state.admitted);
        let refused = std::mem::take(&mut state.refused);
        // Tokens earned under the limit before this tick are kept across a
        // change, so the bucket is brought up to `now` at the old rate first.
        if let Some(limit) = state.rule.limit {
            state.bucket.refill(now, limit);
        }
        let decision = state.rule.tick(now, overloaded, admitted, refused);
        match (decision, state.rule.limit) {
            (Decision::Set, Some(limit)) => {
                state.bucket = Bucket {
                    tokens: burst(limit),
                    refilled_at: now,
                };
            }
            (Decision::Cut | Decision::Raise, Some(limit)) => {
                state.bucket.tokens = state.bucket.tokens.min(burst(limit));
            }
            _ => {}
        }
        self.publish(&state.rule);
        TickOutcome {
            decision,
            limit: state.rule.limit,
            admitted_rate: state.rule.admitted_rate(),
            overloaded: state.rule.overloaded,
            state_changed: state.rule.overloaded != was_overloaded,
        }
    }

    /// The limit in starts a second, or `None` while it is open.
    pub fn limit(&self) -> Option<f64> {
        self.lock().rule.limit
    }

    /// Whether the engine is overloaded, with or without a limit: from the
    /// fifth overloaded tick in a row until the limit is open and a minute of
    /// ticks in a row was healthy.
    ///
    /// For the engine's own background work, which should then slow down: batch
    /// operations ask before every attempt. A batch of terminations can overload
    /// an engine on which no client starts runs, and no limit is set there. One
    /// atomic load. Work that is handed no limit at all, in mode `off`, takes
    /// the engine as not overloaded.
    pub fn is_overloaded(&self) -> bool {
        self.overloaded.load(Ordering::Acquire)
    }

    /// Open the limit and end the overload: the guard's answer to a tick loop
    /// that ended, so an engine that can no longer raise or reopen its limit
    /// fails open.
    pub(crate) fn fail_open(&self) {
        let mut state = self.lock();
        state.rule = Rule::default();
        self.publish(&state.rule);
    }

    /// Bring the flags that are read without the lock in line with `rule`, by
    /// a caller that holds it.
    fn publish(&self, rule: &Rule) {
        self.open.store(rule.limit.is_none(), Ordering::Release);
        self.overloaded.store(rule.overloaded, Ordering::Release);
    }

    /// Count starts as if `admit` had answered them, for tests that drive the
    /// rule with generated counts.
    #[cfg(test)]
    pub(crate) fn add_counts_for_test(&self, admitted: u64, refused: u64) {
        let mut state = self.lock();
        state.admitted += admitted;
        state.refused += refused;
    }

    /// Set the limit with an empty bucket that never refills, so every start
    /// is refused (or would be, in shadow mode) for as long as no tick runs.
    /// For tests that check which calls consult the limit.
    #[cfg(any(test, feature = "test-support"))]
    pub fn refuse_every_start_for_test(&self) {
        let mut state = self.lock();
        state.rule.limit = Some(ALWAYS_ADMITTED);
        state.rule.overloaded = true;
        state.bucket = Bucket {
            tokens: 0.0,
            refilled_at: Duration::MAX,
        };
        self.publish(&state.rule);
    }

    /// Open the limit and end the overload, for tests of what follows its state.
    #[cfg(any(test, feature = "test-support"))]
    pub fn open_for_test(&self) {
        self.fail_open();
    }

    /// The starts admitted and the starts refused (or, in shadow mode, that
    /// would have been) since the last tick. For tests that check which calls
    /// consult the limit.
    #[cfg(any(test, feature = "test-support"))]
    pub fn counts_since_tick_for_test(&self) -> (u64, u64) {
        let state = self.lock();
        (
            self.admitted_while_open.load(Ordering::Relaxed) + state.admitted,
            state.refused,
        )
    }

    #[cfg(test)]
    pub(crate) fn set_for_test(&self, now: Duration, limit: f64) {
        let mut state = self.lock();
        state.rule.cut_to(now, limit);
        state.rule.last_tick_at = now;
        state.rule.overloaded = true;
        state.bucket = Bucket {
            tokens: burst(limit),
            refilled_at: now,
        };
        self.publish(&state.rule);
    }

    fn lock(&self) -> MutexGuard<'_, LimitState> {
        // No critical section can panic part-way: each is plain arithmetic on
        // owned values, so a poisoned lock means a bug elsewhere.
        self.state.lock().expect("start limit lock poisoned")
    }
}

/// The rule's state and its once-a-tick decision, apart from the bucket.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Rule {
    /// `None` while open; starts a second while set.
    pub(crate) limit: Option<f64>,
    /// When the last set or cut happened, for the cooldown and the raise step.
    pub(crate) last_cut_at: Duration,
    /// What the last set or cut left, for the raise step.
    pub(crate) limit_at_last_cut: f64,
    /// Healthy, non-binding ticks in a row. Counted in ticks, not seconds, so
    /// a late tick never shortens the quiet minute.
    pub(crate) quiet_ticks: u32,
    /// Overloaded ticks in a row, for the first limit and the state.
    overloaded_ticks: u32,
    /// Healthy ticks in a row, binding or not, for the state's end.
    healthy_ticks: u32,
    /// Whether the engine is overloaded; see [`StartLimit::is_overloaded`]. A
    /// first limit is set only where this is true or becomes true, and the
    /// limit opens only after enough healthy ticks to end it, so it is true
    /// whenever a limit is set.
    pub(crate) overloaded: bool,
    /// Admitted starts and length of each of the window's ticks, a ring. A
    /// tick that has yet to come has no length.
    admitted_window: [(u64, Duration); WINDOW_TICKS],
    next_slot: usize,
    /// When the last tick was, on the limit's time line.
    last_tick_at: Duration,
}

impl Rule {
    /// One tick. `admitted` and `refused` are the tick's counts; `refused`
    /// includes would-be refusals in shadow mode.
    pub(crate) fn tick(
        &mut self,
        now: Duration,
        overloaded: bool,
        admitted: u64,
        refused: u64,
    ) -> Decision {
        // A tick is as long as the time since the one before it. On a busy CPU
        // the ticks come late, which is when a cut is needed most. The bucket
        // refills by the clock, so a limit of 100 admits 111 starts in a tick
        // of 1.11 s. Counted as one second's, 0.9 × 111 is no lower than the
        // limit, and it would never be cut.
        let length = now.saturating_sub(self.last_tick_at).max(TICK);
        self.last_tick_at = self.last_tick_at.max(now);
        self.admitted_window[self.next_slot] = (admitted, length);
        self.next_slot = (self.next_slot + 1) % WINDOW_TICKS;
        if overloaded {
            self.overloaded_ticks = self.overloaded_ticks.saturating_add(1);
            self.healthy_ticks = 0;
            self.overloaded |= self.overloaded_ticks >= OVERLOADED_AFTER_TICKS;
        } else {
            self.overloaded_ticks = 0;
            self.healthy_ticks = self.healthy_ticks.saturating_add(1);
        }
        let decision = self.decide(now, overloaded, refused >= 1);
        if self.limit.is_none() && self.healthy_ticks >= REOPEN_AFTER_QUIET_TICKS {
            self.overloaded = false;
        }
        decision
    }

    fn decide(&mut self, now: Duration, overloaded: bool, binding: bool) -> Decision {
        let Some(limit) = self.limit else {
            if !overloaded {
                return Decision::Open;
            }
            if self.overloaded_ticks < OVERLOADED_AFTER_TICKS {
                return Decision::Confirm;
            }
            if self.admitted_rate() < ALWAYS_ADMITTED {
                return Decision::FewStarts;
            }
            // From the busiest tick, because the average lags behind a sudden
            // rise. A limit set too low refuses starts the engine had room
            // for, and climbs back slowly; one set a little high is cut again
            // after the cooldown.
            self.cut_to(now, (CUT_FACTOR * self.busiest_rate()).max(ALWAYS_ADMITTED));
            return Decision::Set;
        };
        if overloaded {
            self.quiet_ticks = 0;
            let cut = (CUT_FACTOR * self.admitted_rate())
                .max(DEEPEST_CUT * limit)
                .max(ALWAYS_ADMITTED);
            // A cut never raises the limit. Where 0.9 of the admitted rate is
            // at or above it (the engine is overloaded by work other than new
            // starts, or the limit sits at its floor) the tick holds.
            if now.saturating_sub(self.last_cut_at) >= CUT_COOLDOWN && cut < limit {
                self.cut_to(now, cut);
                return Decision::Cut;
            }
            return Decision::Hold;
        }
        if binding {
            self.quiet_ticks = 0;
            let ramp = now
                .saturating_sub(self.last_cut_at)
                .min(RAISE_RAMP)
                .as_secs_f64()
                / RAISE_RAMP.as_secs_f64();
            let step = self.limit_at_last_cut * (RAISE_FROM + (RAISE_TO - RAISE_FROM) * ramp);
            self.limit = Some(limit + step.max(RAISE_AT_LEAST));
            return Decision::Raise;
        }
        self.quiet_ticks += 1;
        if self.quiet_ticks >= REOPEN_AFTER_QUIET_TICKS {
            self.limit = None;
            self.quiet_ticks = 0;
            return Decision::Reopen;
        }
        Decision::Hold
    }

    fn cut_to(&mut self, now: Duration, limit: f64) {
        self.limit = Some(limit);
        self.last_cut_at = now;
        self.limit_at_last_cut = limit;
        self.quiet_ticks = 0;
    }

    /// Admitted starts for each second the window's ticks took.
    fn admitted_rate(&self) -> f64 {
        let admitted: u64 = self.admitted_window.iter().map(|(starts, _)| starts).sum();
        let took: Duration = self.admitted_window.iter().map(|(_, length)| length).sum();
        admitted as f64 / took.max(TICK).as_secs_f64()
    }

    /// The highest of the window's ticks' own rates.
    fn busiest_rate(&self) -> f64 {
        self.admitted_window
            .iter()
            .map(|(starts, length)| *starts as f64 / length.max(&TICK).as_secs_f64())
            .fold(0.0, f64::max)
    }
}

/// The bucket that applies a set limit.
#[derive(Clone, Debug, Default, PartialEq)]
struct Bucket {
    tokens: f64,
    refilled_at: Duration,
}

impl Bucket {
    /// Add the tokens earned at `limit` since the last refill, up to the burst.
    /// Callers race to the lock with times read just before it, so a time
    /// earlier than the last refill adds nothing and moves nothing back.
    fn refill(&mut self, now: Duration, limit: f64) {
        let elapsed = now.saturating_sub(self.refilled_at);
        self.tokens = (self.tokens + limit * elapsed.as_secs_f64()).min(burst(limit));
        self.refilled_at = self.refilled_at.max(now);
    }
}

/// The most tokens the bucket holds at `limit`: a tenth of a second's worth,
/// and at least the ten starts that are always admitted.
fn burst(limit: f64) -> f64 {
    (limit * BURST.as_secs_f64()).max(ALWAYS_ADMITTED)
}
