//! The reservoir and director under load, on a paused clock.
//!
//! Each test opens real `PgConnection`s against a fake server, then pauses the
//! clock. From then on a
//! scripted factory hands out those connections, refuses, or hangs, with
//! latency in virtual time, so refill timing, timeouts, pauses and probes are
//! exact and nothing waits on the wall clock. Each reservoir books from a
//! ledger of its own in memory, as the only node of its cluster.

use std::{
    collections::VecDeque,
    io,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use proptest::prelude::*;
use sqlx::PgConnection;
use tokio::{task::JoinSet, time::Instant};
use tracing::debug_span;

use super::{fake_server::FakeServer, *};
use crate::{
    ConnectionDirector, DbClass,
    dsql::{
        ConnectionFactoryError, DsqlConnectionDirector,
        connection_factory::{CONNECT_TIMEOUT, SQLSTATE_CONNECTION_RATE_EXCEEDED},
        in_operation,
        ledger::policy::rate::{PAUSE_LONGEST_US, Pace},
    },
};

const CONNECT_LATENCY: Duration = Duration::from_millis(100);
/// The resolution of Tokio's timer.
const TIMER_TICK: Duration = Duration::from_millis(1);

const CLASSES: [DbClass; 5] = [
    DbClass::Control,
    DbClass::Commit,
    DbClass::Read,
    DbClass::Projection,
    DbClass::Maintenance,
];

/// Open `count` connections to the fake server. Nothing after the clock is
/// paused talks to it: a connection is pinged only after a second of real
/// idleness, and these tests never let one sit that long.
async fn fake_connections(count: usize) -> Vec<PgConnection> {
    let server = FakeServer::start().await;
    server
        .connections(count)
        .await
        .into_iter()
        .map(|(connection, _wire)| connection)
        .collect()
}

#[derive(Clone, Copy, Debug)]
enum Attempt {
    Connect,
    /// A connect that answers after this long, or times out first if that is
    /// past [`CONNECT_TIMEOUT`].
    ConnectAfter(Duration),
    /// DSQL refusing a connection past its connection rate (SQLSTATE
    /// 53400).
    Refuse,
    Hang,
}

#[derive(Debug)]
struct ScriptedFactory {
    stash: Mutex<Vec<PgConnection>>,
    script: Mutex<VecDeque<Attempt>>,
    otherwise: Mutex<Attempt>,
    attempts: AtomicUsize,
    running: Arc<AtomicUsize>,
    /// When each connect that handed out a connection did, in order.
    connected: Mutex<Vec<Instant>>,
}

impl ScriptedFactory {
    fn new(
        stash: Vec<PgConnection>,
        script: impl IntoIterator<Item = Attempt>,
        otherwise: Attempt,
    ) -> Arc<Self> {
        Arc::new(Self {
            stash: Mutex::new(stash),
            script: Mutex::new(script.into_iter().collect()),
            otherwise: Mutex::new(otherwise),
            attempts: AtomicUsize::new(0),
            running: Arc::new(AtomicUsize::new(0)),
            connected: Mutex::new(Vec::new()),
        })
    }

    fn set_otherwise(&self, attempt: Attempt) {
        *self.otherwise.lock().unwrap() = attempt;
    }

    fn attempts(&self) -> usize {
        self.attempts.load(Ordering::Acquire)
    }

    fn running(&self) -> usize {
        self.running.load(Ordering::Acquire)
    }

    fn connected(&self) -> Vec<Instant> {
        self.connected.lock().unwrap().clone()
    }

    fn hand_out(&self) -> Result<PgConnection, ConnectionFactoryError> {
        let connection = self
            .stash
            .lock()
            .unwrap()
            .pop()
            .ok_or_else(|| ConnectionFactoryError::Connection("stash empty".to_owned()))?;
        self.connected.lock().unwrap().push(Instant::now());
        Ok(connection)
    }
}

struct Running(Arc<AtomicUsize>);

impl Drop for Running {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

#[async_trait]
impl PhysicalConnectionFactory for ScriptedFactory {
    async fn create_connection(&self) -> Result<PgConnection, ConnectionFactoryError> {
        self.attempts.fetch_add(1, Ordering::AcqRel);
        let attempt = self
            .script
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(*self.otherwise.lock().unwrap());
        self.running.fetch_add(1, Ordering::AcqRel);
        let _running = Running(Arc::clone(&self.running));
        match attempt {
            Attempt::Connect => {
                tokio::time::sleep(CONNECT_LATENCY).await;
                self.hand_out()
            }
            Attempt::ConnectAfter(latency) => {
                tokio::time::sleep(latency).await;
                self.hand_out()
            }
            Attempt::Refuse => {
                tokio::time::sleep(CONNECT_LATENCY).await;
                Err(ConnectionFactoryError::Refused {
                    sqlstate: SQLSTATE_CONNECTION_RATE_EXCEEDED,
                    detail: "connection rate exceeded".to_owned(),
                })
            }
            Attempt::Hang => std::future::pending().await,
        }
    }
}

/// A reservoir holding at most `most` connections, booking from a ledger of
/// its own.
async fn start(factory: &Arc<ScriptedFactory>, most: usize) -> Reservoir {
    Reservoir::start_alone_for_tests(
        ReservoirConfig::default(),
        Arc::clone(factory) as Arc<dyn PhysicalConnectionFactory>,
        most,
    )
    .await
    .unwrap()
}

/// The time one connection costs at the ledger's first level, 90 a second.
fn interval() -> Duration {
    Duration::from_micros(u64::try_from(Pace::learned(0).interval_us).unwrap())
}

fn director(reservoir: Reservoir) -> DsqlConnectionDirector {
    DsqlConnectionDirector::start(reservoir).unwrap()
}

/// Advance virtual time until `condition` holds; returns how long that took.
async fn until(mut condition: impl FnMut() -> bool) -> Duration {
    let started = Instant::now();
    while !condition() {
        assert!(
            started.elapsed() < Duration::from_secs(120),
            "not reached within two virtual minutes"
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    started.elapsed()
}

#[tokio::test]
async fn a_mass_retirement_refills_in_parallel_without_overshoot() {
    let factory = ScriptedFactory::new(fake_connections(40).await, [], Attempt::Connect);
    tokio::time::pause();
    let reservoir = start(&factory, 16).await;
    // While no caller waits, the refiller keeps one place for the rotator.
    until(|| reservoir.ready_count() == 15).await;
    assert_eq!(factory.attempts(), 15);

    assert_eq!(reservoir.retire_ready_for_tests(1), 14);
    let refill = until(|| reservoir.ready_count() == 15).await;

    // The refiller notices the gap within its idle interval. The ledger's
    // open step lets ten connects go at once, and the rest follow one
    // interval apart; one at a time would take fourteen connect latencies.
    assert!(
        refill
            <= REFILLER_IDLE_INTERVAL
                + 5 * interval()
                + CONNECT_LATENCY
                + Duration::from_millis(10),
        "{refill:?}"
    );
    assert_eq!(factory.attempts(), 29, "exactly the missing connections");
    assert_eq!(reservoir.live_count(), 15);
}

#[tokio::test]
async fn a_class_permit_comes_back_only_with_its_connection() {
    // After warmup, connects hang, so nothing refills the reservoir.
    let factory = ScriptedFactory::new(
        fake_connections(5).await,
        [Attempt::Connect; 5],
        Attempt::Hang,
    );
    tokio::time::pause();
    let director = director(start(&factory, 5).await);
    // One operation of each class takes every connection.
    let mut held = Vec::new();
    for class in CLASSES {
        held.push(director.acquire(class).await.unwrap());
    }
    let commit = held.remove(1);
    assert_eq!(commit.class, DbClass::Commit);

    drop(commit);
    // The next commit admitted must find the returned connection, not an
    // empty reservoir: its admission is only released once the connection
    // is back.
    let again = director.acquire(DbClass::Commit).await;
    assert!(again.is_ok(), "{:?}", again.err());
}

#[tokio::test]
async fn a_burst_of_admitted_operations_never_finds_the_reservoir_empty() {
    let most = 10;
    let factory = ScriptedFactory::new(fake_connections(most + 4).await, [], Attempt::Connect);
    tokio::time::pause();
    let director = Arc::new(director(start(&factory, most).await));

    let mut workers = JoinSet::new();
    for worker in 0..40 {
        let director = Arc::clone(&director);
        let class = CLASSES[worker % CLASSES.len()];
        workers.spawn(async move {
            for _ in 0..25 {
                let permit = director.acquire(class).await?;
                tokio::time::sleep(Duration::from_millis(3)).await;
                drop(permit);
            }
            anyhow::Ok(())
        });
    }
    while let Some(worker) = workers.join_next().await {
        worker.unwrap().unwrap();
    }
    // A connection in use is still live, so none was retired or remade, and
    // the node never held more than it may.
    assert!(factory.attempts() <= most, "{}", factory.attempts());
}

#[tokio::test]
async fn a_hung_connect_times_out_and_gives_its_place_back() {
    let factory = ScriptedFactory::new(
        fake_connections(10).await,
        [Attempt::Connect; 5].into_iter().chain([Attempt::Hang]),
        Attempt::Connect,
    );
    tokio::time::pause();
    let reservoir = start(&factory, 5).await;
    assert_eq!(reservoir.retire_ready_for_tests(1), 4);

    // One connect hangs; the other three fill. The hung attempt still holds
    // a place, so the reservoir stops one short.
    until(|| reservoir.ready_count() == 4).await;
    assert_eq!(factory.running(), 1);
    assert_eq!(reservoir.live_count(), 5, "four ready and the hung attempt");

    tokio::time::sleep(CONNECT_TIMEOUT).await;
    until(|| factory.running() == 0 && reservoir.ready_count() == 5).await;
    assert_eq!(reservoir.live_count(), 5, "the timed-out place came back");
}

#[tokio::test]
async fn refused_connects_pause_until_a_probe_connects() {
    let factory = ScriptedFactory::new(fake_connections(12).await, [], Attempt::Connect);
    tokio::time::pause();
    let reservoir = start(&factory, 5).await;
    factory.set_otherwise(Attempt::Refuse);
    assert_eq!(reservoir.retire_ready_for_tests(1), 4);

    let before = factory.attempts();
    tokio::time::sleep(Duration::from_secs(60)).await;
    // The four free places are each refused once, and the first refusal
    // pauses new connects. From then on only the probe at the end of each
    // pause connects; each refused probe doubles the next pause. The pauses
    // of 1, 2, 4, 8 and 16 seconds end within the minute; the one of 30 that
    // follows does not. A fixed retry every 250 ms would have made about two
    // hundred attempts.
    assert_eq!(factory.attempts() - before, 4 + 5);
    assert_eq!(
        reservoir.live_count(),
        reservoir.ready_count() + factory.running(),
        "a refused attempt keeps no place"
    );

    factory.set_otherwise(Attempt::Connect);
    let before = factory.attempts();
    let recovered = until(|| reservoir.ready_count() == 5).await;
    // The pause under way ends, its probe connects, and the other three
    // follow at the level the refusals lowered the rate to.
    assert!(
        recovered
            <= Duration::from_micros(PAUSE_LONGEST_US.unsigned_abs()) + Duration::from_secs(5),
        "{recovered:?}"
    );
    assert_eq!(
        factory.attempts() - before,
        4,
        "nothing is refused once the probe has connected"
    );
}

#[tokio::test]
async fn a_connection_an_operation_broke_is_retired_and_replaced() {
    let factory = ScriptedFactory::new(fake_connections(8).await, [], Attempt::Connect);
    tokio::time::pause();
    let director = director(start(&factory, 5).await);

    let failed: anyhow::Result<()> = in_operation(debug_span!("dsql.test"), async {
        let _permit = director.acquire(DbClass::Commit).await?;
        Err(anyhow::Error::new(sqlx::Error::Io(io::Error::new(
            io::ErrorKind::ConnectionReset,
            "connection reset by peer",
        ))))
    })
    .await;
    assert!(failed.is_err());

    // Returned with its broken flag set, the connection retires and the
    // refiller makes a replacement.
    until(|| factory.attempts() == 6).await;
}

#[tokio::test]
async fn checkout_skips_a_connection_flagged_after_its_return() {
    let factory = ScriptedFactory::new(fake_connections(8).await, [], Attempt::Connect);
    tokio::time::pause();
    let reservoir = start(&factory, 5).await;
    let entry = reservoir.checkout().await.unwrap();
    let flags = entry.flags.clone();
    reservoir.return_path().give_back(entry, None);
    tokio::time::sleep(Duration::from_secs(1)).await;

    let ready = reservoir.ready_count();
    flags.mark_broken();
    // Checkout retires the flagged connection when it meets it, and the
    // refiller's replacement arrives within the checkout's wait.
    let mut checked_out = Vec::new();
    while let Ok(entry) = reservoir.checkout().await {
        assert!(!entry.flags.is_broken());
        checked_out.push(entry);
    }
    assert_eq!(checked_out.len(), ready);
    assert_eq!(factory.attempts(), 6);
    assert_eq!(reservoir.live_count(), ready);
}

#[tokio::test]
async fn a_checkout_that_finds_the_reservoir_empty_takes_the_connection_the_refiller_creates() {
    let factory = ScriptedFactory::new(fake_connections(6).await, [], Attempt::Connect);
    tokio::time::pause();
    let reservoir = start(&factory, 5).await;
    let mut held = Vec::new();
    for _ in 0..5 {
        held.push(reservoir.checkout().await.unwrap());
    }
    // A caller marked one of them bad: its return retires it and frees its
    // place for a replacement.
    let mut bad = held.pop().unwrap();
    bad.state = EntryState::Retiring;
    reservoir.return_path().give_back(bad, None);

    let started = Instant::now();
    let entry = reservoir.checkout().await;
    assert!(entry.is_ok(), "{:?}", entry.err());
    assert!(
        started.elapsed() <= REFILLER_IDLE_INTERVAL + CONNECT_LATENCY + Duration::from_millis(10),
        "{:?}",
        started.elapsed()
    );
    assert!(started.elapsed() < CHECKOUT_WAIT);
    assert_eq!(factory.attempts(), 6);
    assert_eq!(reservoir.live_count(), 5);
}

#[tokio::test]
async fn a_lowered_allowance_retires_idle_connections_now_and_the_rest_as_they_return() {
    let factory = ScriptedFactory::new(fake_connections(12).await, [], Attempt::Connect);
    tokio::time::pause();
    let limits = Arc::new(ProcessLimits::capped(10));
    let reservoir = Reservoir::start(
        ReservoirConfig::default(),
        Arc::clone(&factory) as Arc<dyn PhysicalConnectionFactory>,
        Ledger::alone_for_tests("reservoir.dsql.test").await,
        Arc::clone(&limits),
        WarmupDeadline::new(std::time::Instant::now() + WARMUP_TIMEOUT),
    )
    .await
    .unwrap();
    let director = director(reservoir);
    until(|| director.ready_connections() == 9).await;
    // Hold seven connections.
    let mut held = Vec::new();
    for (class, count) in [
        (DbClass::Commit, 3),
        (DbClass::Read, 2),
        (DbClass::Maintenance, 2),
    ] {
        for _ in 0..count {
            held.push(director.acquire(class).await.unwrap());
        }
    }
    assert_eq!(director.ready_connections(), 2);

    // The host's other use grows: the sizer reads the lower allowance on its
    // next report, and the scanner retires the idle two on its next pass.
    limits.set_cap_for_tests(5);
    until(|| director.reservoir_target() == 5 && director.ready_connections() == 0).await;

    // Seven come back: the first two retire, the other five are kept.
    held.clear();
    until(|| director.ready_connections() == 5).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(director.ready_connections(), 5);
    assert_eq!(factory.attempts(), 9, "nothing was replaced or added");
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    // Feature: dsql-reservoir-redesign, Property 11: Bounded Checkout
    #[test]
    fn checkout_takes_what_arrives_within_its_wait_and_otherwise_reports_empty(
        ready in 0usize..=2,
        broken_first in any::<bool>(),
        arrivals in prop::collection::vec(1u64..2_000, 0..=2),
        cancel_at in prop::option::of(1u64..1_500),
    ) {
        let wait = u64::try_from(CHECKOUT_WAIT.as_millis()).unwrap();
        // Two events at the same instant have no defined order.
        prop_assume!(!arrivals.contains(&wait) && cancel_at != Some(wait));
        prop_assume!(cancel_at.is_none_or(|cancel| !arrivals.contains(&cancel)));
        let usable = ready - usize::from(broken_first && ready > 0);
        let taken_at = if usable > 0 {
            Some(0)
        } else {
            arrivals.iter().copied().filter(|at| *at < wait).min()
        };
        let cancelled = cancel_at.is_some_and(|cancel| cancel < taken_at.unwrap_or(wait));

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let mut connections = fake_connections(ready + arrivals.len()).await;
            tokio::time::pause();
            let reservoir = Reservoir::idle_for_tests(ReservoirConfig::default());
            for index in 0..ready {
                let flags = reservoir.add_ready_for_tests(connections.pop().unwrap());
                // The last added is on top: checkout meets it first.
                if index + 1 == ready && broken_first {
                    flags.mark_broken();
                }
            }
            for at in &arrivals {
                let charge = reservoir.live().try_charge().unwrap();
                let entry = reservoir.shared.entry(connections.pop().unwrap(), charge);
                let return_path = reservoir.return_path();
                let at = Duration::from_millis(*at);
                tokio::spawn(async move {
                    tokio::time::sleep(at).await;
                    return_path.give_back(entry, None);
                });
            }

            let started = Instant::now();
            let checkout = reservoir.checkout();
            let outcome = match cancel_at {
                Some(cancel) => {
                    tokio::time::timeout(Duration::from_millis(cancel), checkout).await.ok()
                }
                None => Some(checkout.await),
            };
            let elapsed = started.elapsed();
            let expected = Duration::from_millis(match (cancelled, taken_at) {
                (true, _) => cancel_at.unwrap(),
                (false, Some(at)) => at,
                (false, None) => wait,
            });
            // Paused time advances to whole-millisecond timer ticks.
            prop_assert!(
                elapsed >= expected && elapsed <= expected + Duration::from_millis(1),
                "{:?} instead of {:?}", elapsed, expected
            );
            match outcome {
                None => prop_assert!(cancelled),
                Some(Ok(entry)) => {
                    prop_assert!(!cancelled && taken_at.is_some());
                    prop_assert!(!entry.flags.is_broken());
                }
                Some(Err(error)) => {
                    prop_assert!(!cancelled && taken_at.is_none());
                    prop_assert!(matches!(error, ReservoirError::Empty));
                }
            }

            // Every connection not taken is still in the ready stack once all
            // have arrived, a cancelled wait included.
            tokio::time::sleep(Duration::from_secs(3)).await;
            let taken = usize::from(!cancelled && taken_at.is_some());
            prop_assert_eq!(reservoir.ready_count(), usable + arrivals.len() - taken);
            Ok(())
        })?;
    }
}

fn connect_timing() -> impl Strategy<Value = Attempt> {
    prop_oneof![
        4 => (1u64..45_000).prop_map(|ms| Attempt::ConnectAfter(Duration::from_millis(ms))),
        1 => Just(Attempt::Hang),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    // Feature: dsql-healthy-connections, Property 22: Serving starts with one connection per class
    // Serving begins once five connections are held or after WARMUP_TIMEOUT,
    // whichever is first, and the refiller fills on after it.
    #[test]
    fn serving_starts_at_five_connections_or_the_warmup_timeout(
        timings in prop::collection::vec(connect_timing(), 0..16),
    ) {
        const MOST: usize = 10;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let factory = ScriptedFactory::new(
                fake_connections(timings.len() + MOST).await,
                timings,
                Attempt::Connect,
            );
            tokio::time::pause();
            let began = Instant::now();
            let reservoir = start(&factory, MOST).await;
            let served = began.elapsed();
            let fifth = factory
                .connected()
                .get(MIN_TARGET - 1)
                .map(|at| at.duration_since(began));
            match fifth.filter(|fifth| *fifth < WARMUP_TIMEOUT) {
                // The fifth connection wakes warmup in the same instant.
                Some(fifth) => prop_assert_eq!(served, fifth),
                // The timeout is a timer, which Tokio rounds up to its next
                // millisecond tick.
                None => prop_assert!(
                    served >= WARMUP_TIMEOUT && served <= WARMUP_TIMEOUT + TIMER_TICK,
                    "served after {served:?}; the fifth connection came at {fifth:?}"
                ),
            }
            let filled = reservoir.filled_for_tests(Duration::from_secs(300)).await;
            prop_assert_eq!(filled, Ok(MOST - 1));
            Ok(())
        })?;
    }
}
