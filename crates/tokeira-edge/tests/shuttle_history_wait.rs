//! Randomized and PCT schedule exploration of the history long poll's lost
//! wake-up, and of a `tokio::sync::Notify` drain, with tokio's primitives
//! swapped for `shuttle-tokio`'s.
//!
//! The tests check that the poll's current order keeps every wake-up, and that
//! Shuttle still finds the lost wake-up of the order it replaced, so a change
//! that reopens the window fails. The file builds only with the crate's
//! `shuttle` feature (`required-features` in `Cargo.toml`):
//!
//! ```text
//! cargo nextest run -p tokeira-edge --features shuttle --test shuttle_history_wait
//! ```
//!
//! # What is real and what is modelled
//!
//! The wait registry is the real [`HistoryWaitRegistry`], unmodified. The
//! `shuttle` feature resolves the crate's `tokio` to `shuttle-tokio`'s
//! Shuttle-backed implementation, so the registry's `RwLock` and `watch`
//! channel are Shuttle operations. So are `tokio::spawn` and `Notify` here.
//! Nothing in this file adds a scheduling point by hand.
//!
//! The poll is a model of the wait loop in
//! `WorkflowService::get_workflow_execution_history`, so that both orders can
//! run: production has only the current one. The model waits without a bound,
//! so a lost wake-up shows as Shuttle's deadlock report rather than a
//! twenty-second stall. The real loop's bound behaves the same way under
//! `shuttle-tokio`, which never fires a timeout unless a test forces it;
//! `shuttle_history_poll.rs` runs the real loop.
//!
//! Durable history is one Shuttle atomic, the run's last event ID. The commit
//! stores it and then notifies, as `HistoryNotifyingRepository` notifies only
//! after a commit succeeds.
//!
//! # The race
//!
//! The poll once read history, subscribed, and waited, without reading
//! again. A commit and its notification that land between the read and the
//! subscription are lost:
//!
//! ```text
//! poll                               commit
//! read last event ID -> 1
//!                                    store last event ID 2
//!                                    notify(2): no channel yet, dropped
//! receiver(run, 1): channel at 1
//! changed().await: waits for a value that already came and went
//! ```
//!
//! The poll now subscribes, reads again, and only then waits. Either
//! the second read sees event 2, or the commit's notification finds the
//! receiver.
//!
//! # Where Shuttle can switch tasks
//!
//! Shuttle switches tasks only at a scheduling point, which comes *before* each
//! of its own operations and at each `Pending`. `shuttle-tokio` takes one when
//! an `RwLock` is acquired, in `watch::Sender::subscribe` and `send`, and before
//! `Notify::notified` registers and `notify_waiters` wakes
//! (`shuttle-tokio-impl-inner` 0.1.8, `src/sync/{rwlock,watch,notify}.rs`). The
//! registry's `receiver` takes the write lock and subscribes; its `notify` takes
//! the read lock and updates the channel under the channel's own lock. That is
//! enough for the commit to land between the poll's read and its subscription.
//!
//! The swap applies to the whole test binary, so this file cannot also run the
//! registry on real tokio. Plain `shuttle` beside real tokio cannot reach
//! either race: real tokio's primitives are not Shuttle operations, so the
//! read-to-subscribe gap is part of one step.

use std::{
    any::Any,
    panic::{self, AssertUnwindSafe},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use shuttle::{
    Config, FailurePersistence, Runner,
    scheduler::{
        PctScheduler, RandomScheduler, ReplayScheduler, Schedule, Scheduler, Task, TaskId,
    },
    sync::atomic::AtomicI64,
};
use tokeira_edge::HistoryWaitRegistry;
use tokeira_types::RunKey;
use tokio::sync::Notify;
use uuid::Uuid;

/// A fixed key keeps every execution identical apart from its schedule, which
/// replay requires.
const RUN: RunKey = RunKey(Uuid::from_u128(0x5487_7e57));
/// The last event ID the caller has already seen.
const SEEN: i64 = 1;
/// The event ID the concurrent commit appends.
const NEXT: i64 = 2;

/// Budget for the tests that must find a race. The `measure_*` tests below find
/// both races well inside it for every seed they try.
const FIND_ITERATIONS: usize = 1_000;
/// Budget for the tests that must not fail. A pass is evidence, not proof.
const CLEAN_ITERATIONS: usize = 5_000;
const PCT_DEPTH: usize = 2;

// Shuttle's atomics are sequentially consistent and warn on weaker orderings.
const SEQ: Ordering = Ordering::SeqCst;

/// The order in which the modelled poll reads history and subscribes.
#[derive(Clone, Copy, Debug)]
enum Poll {
    /// The replaced order: read, subscribe, wait.
    ReadThenSubscribe,
    /// The current order: read, subscribe, read again, wait.
    SubscribeThenReread,
}

async fn poll_history(poll: Poll, registry: &HistoryWaitRegistry, history: &AtomicI64) -> i64 {
    let mut kept = None;
    loop {
        let current = history.load(SEQ);
        if current > SEEN {
            return current;
        }
        match poll {
            Poll::ReadThenSubscribe => {
                // The replaced loop took a fresh receiver on every pass, seeded
                // with the read it had just made.
                let mut wait = registry.receiver(RUN, current).await;
                wait.changed().await.expect("the registry keeps the sender");
            }
            Poll::SubscribeThenReread => match kept.as_mut() {
                // Loop to read again before the first wait.
                None => kept = Some(registry.receiver(RUN, current).await),
                Some(wait) => wait.changed().await.expect("the registry keeps the sender"),
            },
        }
    }
}

/// One poll against one concurrent commit of event `NEXT`. Everything is built
/// inside the closure: Shuttle objects, `shuttle-tokio`'s included, belong to
/// one execution.
fn history_scenario(poll: Poll) -> impl Fn() + Send + Sync + 'static {
    move || {
        let registry = HistoryWaitRegistry::default();
        let history = Arc::new(AtomicI64::new(SEEN));
        let commit = tokio::spawn({
            let registry = registry.clone();
            let history = Arc::clone(&history);
            async move {
                history.store(NEXT, SEQ);
                registry.notify(RUN, NEXT).await;
            }
        });
        let observed = shuttle::future::block_on(poll_history(poll, &registry, &history));
        assert_eq!(observed, NEXT);
        shuttle::future::block_on(commit).expect("commit task");
    }
}

/// The order in which the modelled drain checks the in-flight count and
/// registers for the drained notification.
#[derive(Clone, Copy, Debug)]
enum Drain {
    /// Check, then create `notified()`. `notify_waiters` stores no permit, so a
    /// release between the two is lost.
    CheckThenRegister,
    /// Create `notified()`, then check, as `InProcessAdmission::drain` does in
    /// `src/in_process.rs`. A `Notified` receives `notify_waiters` from the
    /// moment it is created, even before it is polled.
    RegisterThenCheck,
}

/// One drain against the release of the last admitted handler. The shape
/// follows `InProcessAdmission` in `src/in_process.rs`, which this test cannot
/// reach: it is private, and its count is a `std` atomic, which Shuttle cannot
/// see even with the swap.
fn drain_scenario(drain: Drain) -> impl Fn() + Send + Sync + 'static {
    move || {
        let in_flight = Arc::new(AtomicI64::new(1));
        let drained = Arc::new(Notify::new());
        let release = tokio::spawn({
            let in_flight = Arc::clone(&in_flight);
            let drained = Arc::clone(&drained);
            async move {
                if in_flight.fetch_sub(1, SEQ) == 1 {
                    drained.notify_waiters();
                }
            }
        });
        shuttle::future::block_on(async {
            loop {
                match drain {
                    Drain::CheckThenRegister => {
                        if in_flight.load(SEQ) == 0 {
                            return;
                        }
                        drained.notified().await;
                    }
                    Drain::RegisterThenCheck => {
                        let notified = drained.notified();
                        if in_flight.load(SEQ) == 0 {
                            return;
                        }
                        notified.await;
                    }
                }
            }
        });
        shuttle::future::block_on(release).expect("release task");
    }
}

#[test]
#[should_panic(expected = "deadlock")]
fn random_finds_the_read_then_subscribe_lost_wakeup() {
    shuttle::check_random(history_scenario(Poll::ReadThenSubscribe), FIND_ITERATIONS);
}

#[test]
#[should_panic(expected = "deadlock")]
fn pct_finds_the_read_then_subscribe_lost_wakeup() {
    shuttle::check_pct(
        history_scenario(Poll::ReadThenSubscribe),
        FIND_ITERATIONS,
        PCT_DEPTH,
    );
}

#[test]
fn subscribe_then_reread_keeps_the_wakeup() {
    shuttle::check_random(
        history_scenario(Poll::SubscribeThenReread),
        CLEAN_ITERATIONS,
    );
    shuttle::check_pct(
        history_scenario(Poll::SubscribeThenReread),
        CLEAN_ITERATIONS,
        PCT_DEPTH,
    );
}

#[test]
#[should_panic(expected = "deadlock")]
fn random_finds_the_check_then_register_drain() {
    shuttle::check_random(drain_scenario(Drain::CheckThenRegister), FIND_ITERATIONS);
}

#[test]
#[should_panic(expected = "deadlock")]
fn pct_finds_the_check_then_register_drain() {
    shuttle::check_pct(
        drain_scenario(Drain::CheckThenRegister),
        FIND_ITERATIONS,
        PCT_DEPTH,
    );
}

#[test]
fn register_then_check_drain_keeps_the_wakeup() {
    shuttle::check_random(drain_scenario(Drain::RegisterThenCheck), CLEAN_ITERATIONS);
    shuttle::check_pct(
        drain_scenario(Drain::RegisterThenCheck),
        CLEAN_ITERATIONS,
        PCT_DEPTH,
    );
}

/// A failing schedule as Shuttle printed it for
/// `random_finds_the_read_then_subscribe_lost_wakeup`. The encoding fixes every scheduling
/// decision, so it reproduces the deadlock exactly, and it goes stale as soon as
/// the code gains or loses a scheduling point, `shuttle-tokio`'s included.
const PRINTED_SCHEDULE: &str = "91010dc6b9b1dd93a4d5a23d808a0000";

#[test]
#[should_panic(expected = "deadlock")]
fn printed_schedule_replays_the_read_then_subscribe_lost_wakeup() {
    shuttle::replay(history_scenario(Poll::ReadThenSubscribe), PRINTED_SCHEDULE);
}

/// Against the fixed poll the same schedule no longer fits: replay fails on the
/// mismatch rather than passing. A stored schedule is for debugging; the
/// randomized test is the regression test.
#[test]
#[should_panic(expected = "schedule ended early")]
fn printed_schedule_does_not_fit_the_fixed_poll() {
    shuttle::replay(
        history_scenario(Poll::SubscribeThenReread),
        PRINTED_SCHEDULE,
    );
}

// ---------------------------------------------------------------------------
// How fast each scheduler finds each race. Run on demand:
//   cargo nextest run -p tokeira-edge --features shuttle \
//     --test shuttle_history_wait --run-ignored only --no-capture
// ---------------------------------------------------------------------------

/// Seeds for a configuration that should fail; each search stops at its find.
const FINDING_SEEDS: u64 = 200;
/// Seeds for a configuration that should not fail; each runs the full budget.
const CLEAN_SEEDS: u64 = 5;
const MEASURE_BUDGET: usize = 10_000;
const REPLAYS: usize = 20;

/// Records the schedule of the current execution as the inner scheduler makes
/// it. Shuttle's own failure persistence cannot serve a measurement that runs
/// many searches in one process: its panic hook keeps the `Config` of the
/// process's first run, and it skips a schedule whose length equals the last
/// one it persisted.
#[derive(Debug)]
struct Recording<S> {
    inner: S,
    current: Arc<std::sync::Mutex<Schedule>>,
}

impl<S: Scheduler> Scheduler for Recording<S> {
    fn new_execution(&mut self) -> Option<Schedule> {
        let schedule = self.inner.new_execution()?;
        *self.current.lock().expect("recorded schedule") = schedule.clone();
        Some(schedule)
    }

    fn next_task(
        &mut self,
        runnable_tasks: &[&Task],
        current_task: Option<TaskId>,
        is_yielding: bool,
    ) -> Option<TaskId> {
        let next = self
            .inner
            .next_task(runnable_tasks, current_task, is_yielding)?;
        self.current
            .lock()
            .expect("recorded schedule")
            .push_task(next);
        Some(next)
    }

    fn next_u64(&mut self) -> u64 {
        self.current
            .lock()
            .expect("recorded schedule")
            .push_random();
        self.inner.next_u64()
    }
}

/// What one seeded search found.
#[derive(Debug)]
struct Search {
    /// Iterations up to and including the failing one, if any failed.
    found_at: Option<usize>,
    /// The failing execution's schedule, if any failed.
    schedule: Option<Schedule>,
    iterations: usize,
    elapsed: Duration,
}

fn panic_text(payload: &(dyn Any + Send)) -> &str {
    payload
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| payload.downcast_ref::<&str>().copied())
        .unwrap_or("")
}

fn quiet_config() -> Config {
    let mut config = Config::new();
    config.failure_persistence = FailurePersistence::None;
    config
}

/// Run `scheduler` over `scenario` and report whether it deadlocked. Any other
/// failure is a defect in the model, not a finding.
fn deadlocks<S, F>(scheduler: S, scenario: F) -> bool
where
    S: Scheduler + 'static,
    F: Fn() + Send + Sync + 'static,
{
    match panic::catch_unwind(AssertUnwindSafe(|| {
        Runner::new(scheduler, quiet_config()).run(scenario);
    })) {
        Ok(()) => false,
        Err(payload) => {
            let text = panic_text(payload.as_ref());
            assert!(text.contains("deadlock"), "unexpected failure: {text}");
            true
        }
    }
}

/// Run one seeded search and keep the failing execution's schedule.
fn search<S, F>(scheduler: S, scenario: F) -> Search
where
    S: Scheduler + 'static,
    F: Fn() + Send + Sync + 'static,
{
    let iterations = Arc::new(AtomicUsize::new(0));
    let counted = {
        let iterations = Arc::clone(&iterations);
        move || {
            iterations.fetch_add(1, Ordering::Relaxed);
            scenario();
        }
    };
    let current = Arc::new(std::sync::Mutex::new(Schedule::new(0)));
    let recording = Recording {
        inner: scheduler,
        current: Arc::clone(&current),
    };
    let started = Instant::now();
    let failed = deadlocks(recording, counted);
    let elapsed = started.elapsed();
    let iterations = iterations.load(Ordering::Relaxed);
    let schedule = failed.then(|| current.lock().expect("recorded schedule").clone());
    Search {
        found_at: failed.then_some(iterations),
        schedule,
        iterations,
        elapsed,
    }
}

fn report(label: &str, searches: &[Search], replays_failing: usize, replays: usize) {
    let mut found: Vec<usize> = searches.iter().filter_map(|s| s.found_at).collect();
    found.sort_unstable();
    let total_elapsed: Duration = searches.iter().map(|s| s.elapsed).sum();
    let total_iterations: usize = searches.iter().map(|s| s.iterations).sum();
    let per_iteration =
        total_elapsed / u32::try_from(total_iterations.max(1)).expect("iterations fit u32");
    let at = |p: usize| {
        found
            .get((found.len() * p / 100).min(found.len().saturating_sub(1)))
            .copied()
    };
    let mut lengths: Vec<usize> = searches
        .iter()
        .filter_map(|s| s.schedule.as_ref().map(Schedule::len))
        .collect();
    lengths.sort_unstable();
    // Measurement output for an on-demand run; nothing parses it.
    #[allow(clippy::print_stderr)]
    {
        eprintln!(
            "{label:<40} found {:>3}/{:<3} | iterations to find min {:?} p50 {:?} p90 {:?} max \
             {:?} | {total_iterations} iterations in {total_elapsed:.2?} ({per_iteration:.1?} \
             each) | failing schedule steps {:?}..{:?} | replays failing again \
             {replays_failing}/{replays}",
            found.len(),
            searches.len(),
            found.first(),
            at(50),
            at(90),
            found.last(),
            lengths.first(),
            lengths.last(),
        );
    }
}

fn measure<F, M, S>(label: &str, seeds: u64, make_scheduler: M, scenario: F)
where
    F: Fn() + Send + Sync + Clone + 'static,
    M: Fn(u64) -> S,
    S: Scheduler + 'static,
{
    let searches: Vec<Search> = (0..seeds)
        .map(|seed| search(make_scheduler(seed), scenario.clone()))
        .collect();
    let mut replays = 0;
    let mut replays_failing = 0;
    for schedule in searches.iter().filter_map(|s| s.schedule.as_ref()) {
        for _ in 0..REPLAYS {
            replays += 1;
            let replay = ReplayScheduler::new_from_schedule(schedule.clone());
            if deadlocks(replay, scenario.clone()) {
                replays_failing += 1;
            }
        }
    }
    report(label, &searches, replays_failing, replays);
}

/// Every scheduler configuration the report compares, over one scenario.
fn measure_all<F>(label: &str, seeds: u64, scenario: F)
where
    F: Fn() + Send + Sync + 'static,
{
    let scenario = Arc::new(scenario);
    let shared = move || scenario();
    measure(
        &format!("{label} / random"),
        seeds,
        |seed| RandomScheduler::new_from_seed(seed, MEASURE_BUDGET),
        shared.clone(),
    );
    for depth in 1..=3 {
        measure(
            &format!("{label} / pct d{depth}"),
            seeds,
            |seed| PctScheduler::new_from_seed(seed, depth, MEASURE_BUDGET),
            shared.clone(),
        );
    }
}

/// Every failure in a measurement is expected. Shuttle's panic hook wraps this
/// one, so its own two-line notice per failure still prints.
fn silence_panics() {
    panic::set_hook(Box::new(|_| {}));
}

// Two tests, so each stays inside nextest's per-test timeout.
#[test]
#[ignore = "measures each scheduler's search; run on demand"]
fn measure_history_schedulers() {
    silence_panics();
    measure_all(
        "history read-then-subscribe",
        FINDING_SEEDS,
        history_scenario(Poll::ReadThenSubscribe),
    );
    measure_all(
        "history subscribe-then-reread",
        CLEAN_SEEDS,
        history_scenario(Poll::SubscribeThenReread),
    );
}

#[test]
#[ignore = "measures each scheduler's search; run on demand"]
fn measure_drain_schedulers() {
    silence_panics();
    measure_all(
        "drain check-then-register",
        FINDING_SEEDS,
        drain_scenario(Drain::CheckThenRegister),
    );
    measure_all(
        "drain register-then-check",
        CLEAN_SEEDS,
        drain_scenario(Drain::RegisterThenCheck),
    );
}
