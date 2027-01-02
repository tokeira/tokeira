//! The count of connections held never runs ahead of the connections.
//!
//! Class admission admits one operation for each connection the reservoir
//! counts as held. These tests run the production refiller and rotator, and
//! hold back the ledger's answers while each has taken a place: the moment a
//! count that ran ahead would let an operation in on a connection that does
//! not exist. The connections are real ones to a fake server, opened before
//! the clock is paused; from then on every latency is virtual.

use std::{
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::{Context, Poll, Waker},
    time::Duration,
};

use async_trait::async_trait;
use proptest::prelude::*;
use sqlx::PgConnection;
use tokio::sync::watch;
use tracing_subscriber::layer::SubscriberExt;

use super::{fake_server::FakeServer, *};
use crate::{
    ConnectionDirector, DbClass,
    dsql::{
        ConnectionFactoryError, DsqlConnectionDirector,
        connection_factory::SQLSTATE_CONNECTION_RATE_EXCEEDED,
        ledger::{
            clock::VirtualWallClock,
            item::Update,
            policy::{
                count::{CountField, EntryUpdate, Sweep},
                rate::{RateField, RateItem},
            },
            store::{
                InProcessLedgerStore, LedgerStore, LedgerStoreError, Snapshot, Swept, Written,
            },
            tests::Warnings,
        },
        quota::TestQuota,
    },
};

const ENDPOINT: &str = "reservoir.dsql.test";
const EPOCH_US: i64 = 1_800_000_000_000_000;
const CONNECT_LATENCY: Duration = Duration::from_millis(100);
const MOST: usize = 10;

/// Compares the connections counted as held with those that are open, at the
/// moments the store and the factory call it and after each step of a test.
#[derive(Debug, Default)]
struct Watch {
    shared: OnceLock<Arc<Shared>>,
    /// Connections the test has checked out.
    in_use: AtomicUsize,
    /// The first moment more were counted as held than were open.
    ahead: Mutex<Option<String>>,
}

impl Watch {
    fn look(&self, when: &str) {
        let Some(shared) = self.shared.get() else {
            return;
        };
        let held = shared.live.held();
        let open = shared.ready.len() + self.in_use.load(Ordering::SeqCst);
        if held > open {
            self.ahead
                .lock()
                .unwrap()
                .get_or_insert_with(|| format!("{when}: {held} held, {open} open"));
        }
    }

    fn ahead(&self) -> Option<String> {
        self.ahead.lock().unwrap().clone()
    }
}

/// The in-process ledger store, whose answers to bookings and to a node that
/// leaves can be held back, and which can refuse a node that leaves.
#[derive(Debug)]
struct SlowStore {
    store: InProcessLedgerStore,
    held_back: watch::Sender<bool>,
    /// How many more times to refuse a node that leaves, as DynamoDB does while
    /// another node writes the same item.
    refusals: AtomicUsize,
    /// Bookings that wait for their answer.
    asking: watch::Sender<usize>,
    watch: Arc<Watch>,
}

impl SlowStore {
    fn new(watch: &Arc<Watch>) -> Arc<Self> {
        Arc::new(Self {
            store: InProcessLedgerStore::default(),
            held_back: watch::Sender::new(false),
            refusals: AtomicUsize::new(0),
            asking: watch::Sender::new(0),
            watch: Arc::clone(watch),
        })
    }

    fn hold_answers_back(&self) {
        self.held_back.send_replace(true);
    }

    fn answer(&self) {
        self.held_back.send_replace(false);
    }

    async fn until_it_answers(&self) {
        self.held_back
            .subscribe()
            .wait_for(|held_back| !held_back)
            .await
            .map(drop)
            .unwrap();
    }

    /// Wait until `count` bookings wait for their answer.
    async fn until_asking(&self, count: usize) {
        self.asking
            .subscribe()
            .wait_for(|asking| *asking >= count)
            .await
            .map(drop)
            .unwrap();
    }
}

#[async_trait]
impl LedgerStore for SlowStore {
    fn location(&self) -> &str {
        self.store.location()
    }

    async fn read(&self) -> Result<Snapshot, LedgerStoreError> {
        self.store.read().await
    }

    async fn read_rate(&self) -> Result<RateItem, LedgerStoreError> {
        self.store.read_rate().await
    }

    async fn update_rate(
        &self,
        update: &Update<RateField>,
    ) -> Result<Written<RateField>, LedgerStoreError> {
        // Whoever books has just taken a place.
        self.watch.look("a booking");
        self.asking.send_modify(|asking| *asking += 1);
        self.until_it_answers().await;
        self.asking.send_modify(|asking| *asking -= 1);
        self.store.update_rate(update).await
    }

    async fn update_count(
        &self,
        update: &Update<CountField>,
    ) -> Result<Written<CountField>, LedgerStoreError> {
        self.store.update_count(update).await
    }

    async fn update_entry(&self, change: EntryUpdate) -> Result<bool, LedgerStoreError> {
        self.store.update_entry(change).await
    }

    async fn sweep(&self, sweep: &Sweep) -> Result<Swept, LedgerStoreError> {
        self.until_it_answers().await;
        let left = self.refusals.load(Ordering::SeqCst);
        if left > 0 {
            self.refusals.store(left - 1, Ordering::SeqCst);
            return Ok(Swept::Refused);
        }
        self.store.sweep(sweep).await
    }
}

#[derive(Clone, Copy, Debug)]
enum Outcome {
    Connects,
    Refused,
    Fails,
}

/// Hands out connections opened before the clock was paused, and fails once
/// they run out.
#[derive(Debug)]
struct Factory {
    stash: Mutex<Vec<PgConnection>>,
    outcome: Mutex<Outcome>,
    watch: Arc<Watch>,
}

impl Factory {
    async fn new(connections: usize, watch: &Arc<Watch>) -> Arc<Self> {
        let server = FakeServer::start().await;
        let stash = server
            .connections(connections)
            .await
            .into_iter()
            .map(|(connection, _wire)| connection)
            .collect();
        Arc::new(Self {
            stash: Mutex::new(stash),
            outcome: Mutex::new(Outcome::Connects),
            watch: Arc::clone(watch),
        })
    }
}

#[async_trait]
impl PhysicalConnectionFactory for Factory {
    async fn create_connection(&self) -> Result<PgConnection, ConnectionFactoryError> {
        self.watch.look("a connect");
        tokio::time::sleep(CONNECT_LATENCY).await;
        self.watch.look("a connect's answer");
        let outcome = *self.outcome.lock().unwrap();
        match outcome {
            Outcome::Connects => self
                .stash
                .lock()
                .unwrap()
                .pop()
                .ok_or_else(|| ConnectionFactoryError::Connection("stash empty".to_owned())),
            Outcome::Refused => Err(ConnectionFactoryError::Refused {
                sqlstate: SQLSTATE_CONNECTION_RATE_EXCEEDED,
                detail: "connection rate exceeded".to_owned(),
            }),
            Outcome::Fails => Err(ConnectionFactoryError::Connection("no route".to_owned())),
        }
    }
}

struct Node {
    store: Arc<SlowStore>,
    ledger: Ledger,
    factory: Arc<Factory>,
    reservoir: Reservoir,
    watch: Arc<Watch>,
}

/// A node that may hold [`MOST`] connections and renews each about once every
/// `lifetime`, filled to its refiller's level, on a paused clock.
async fn filled_node(connections: usize, lifetime: time::Duration) -> Node {
    let watch = Arc::new(Watch::default());
    let factory = Factory::new(connections, &watch).await;
    tokio::time::pause();
    let store = SlowStore::new(&watch);
    let ledger = Ledger::start(
        ENDPOINT,
        Arc::clone(&store) as Arc<dyn LedgerStore>,
        Arc::new(VirtualWallClock::at(EPOCH_US)),
        Arc::new(TestQuota),
    )
    .await;
    let reservoir = Reservoir::start(
        ReservoirConfig {
            base_lifetime: lifetime,
            ..ReservoirConfig::default()
        },
        Arc::clone(&factory) as Arc<dyn PhysicalConnectionFactory>,
        ledger.clone(),
        Arc::new(ProcessLimits::capped(u64::try_from(MOST).unwrap())),
        WarmupDeadline::new(Instant::now() + WARMUP_TIMEOUT),
    )
    .await
    .unwrap();
    let filled = reservoir.filled_for_tests(Duration::from_secs(30)).await;
    assert_eq!(filled, Ok(MOST - 1));
    watch.shared.set(Arc::clone(&reservoir.shared)).unwrap();
    Node {
        store,
        ledger,
        factory,
        reservoir,
        watch,
    }
}

/// The value of a future that is ready at once.
fn at_once<F: Future>(future: F) -> Option<F::Output> {
    let mut future = std::pin::pin!(future);
    match future
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    {
        Poll::Ready(value) => Some(value),
        Poll::Pending => None,
    }
}

#[tokio::test]
async fn no_operation_is_admitted_on_a_place_that_waits_for_the_ledger() {
    let lifetime = time::Duration::minutes(50);
    let node = filled_node(MOST + 4, lifetime).await;
    node.store.hold_answers_back();
    assert_eq!(node.reservoir.retire_ready_for_tests(6), 3);
    // The rotator takes a place and asks, beside the refiller that does.
    let turn = tokio::spawn({
        let shared = Arc::clone(&node.reservoir.shared);
        let ledger = node.ledger.clone();
        let factory = Arc::clone(&node.factory);
        async move {
            rotation_turn(&shared, &ledger, |charge| {
                let (factory, shared) = (Arc::clone(&factory), Arc::clone(&shared));
                async move { connect(factory.as_ref(), &shared, charge).await }
            })
            .await
        }
    });
    node.store.until_asking(2).await;
    assert_eq!(node.reservoir.live_count(), 8, "six and two places taken");
    assert_eq!(node.reservoir.held(), 6);
    // Read before the director lends connections, which this count of the open
    // ones leaves out.
    assert_eq!(node.watch.ahead(), None);

    let director = DsqlConnectionDirector::start(node.reservoir).unwrap();
    let running: Vec<_> = (0..6)
        .map(|_| {
            at_once(director.acquire(DbClass::Read))
                .expect("a ready connection serves at once")
                .unwrap()
        })
        .collect();
    // Admitted on one of the two places, the next would find no connection
    // and report the node's capacity spent within a second.
    let mut waiting = Box::pin(director.acquire(DbClass::Read));
    let waited = tokio::time::timeout(5 * CHECKOUT_WAIT, &mut waiting).await;
    assert!(waited.is_err(), "admitted on a place: {waited:?}");

    // The connections those places become serve it as they open.
    node.store.answer();
    let opened = tokio::time::timeout(2 * CONNECT_LATENCY, waiting).await;
    assert!(matches!(opened, Ok(Ok(_))), "{opened:?}");
    assert_eq!(turn.await.unwrap(), Turn::Rotated);
    drop(running);
}

/// Shutting a fleet node's director down gives its allocation back at once.
#[tokio::test]
async fn a_node_that_stops_leaves_the_ledger() {
    let node = filled_node(MOST, time::Duration::minutes(50)).await;
    assert_eq!(node.store.read().await.unwrap().entries().count(), 1);
    let director = DsqlConnectionDirector::start(node.reservoir).unwrap();
    let started = tokio::time::Instant::now();
    director.shutdown().await.unwrap();
    assert_eq!(started.elapsed(), Duration::ZERO);
    let left = node.store.read().await.unwrap();
    assert_eq!(left.entries().count(), 0);
    assert_eq!(
        left.count.get(CountField::Unallocated),
        left.count.get(CountField::Ceiling)
    );
}

/// Stop `node`, which must succeed; return how long that took and the warnings
/// it logged.
async fn stopped(node: Node) -> (Duration, Vec<String>) {
    let director = DsqlConnectionDirector::start(node.reservoir).unwrap();
    let warnings = Warnings::default();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(warnings.clone()));
    let started = tokio::time::Instant::now();
    let stopped = tokio::time::timeout(Duration::from_secs(60), director.shutdown()).await;
    assert!(matches!(stopped, Ok(Ok(()))), "{stopped:?}");
    (started.elapsed(), warnings.messages())
}

#[tokio::test]
async fn a_node_whose_departure_is_refused_once_still_leaves() {
    let node = filled_node(MOST, time::Duration::minutes(50)).await;
    let store = Arc::clone(&node.store);
    store.refusals.store(1, Ordering::SeqCst);
    let (_, warnings) = stopped(node).await;
    assert_eq!(warnings, Vec::<String>::new());
    let left = store.read().await.unwrap();
    assert_eq!(left.entries().count(), 0);
    assert_eq!(
        left.count.get(CountField::Unallocated),
        left.count.get(CountField::Ceiling)
    );
}

/// The one warning of a node that stops and stays in the ledger.
fn assert_says_it_stayed(warnings: &[String]) {
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert!(
        warnings[0].contains("stopped without leaving the DSQL connection ledger"),
        "{warnings:?}"
    );
}

/// A ledger's table that doesn't answer holds a stop up for five seconds, not
/// for as long as it is silent.
#[tokio::test]
async fn a_node_stops_though_the_ledger_does_not_answer() {
    let node = filled_node(MOST, time::Duration::minutes(50)).await;
    let store = Arc::clone(&node.store);
    store.hold_answers_back();
    let (took, warnings) = stopped(node).await;
    assert_eq!(took.as_secs(), 5);
    assert_says_it_stayed(&warnings);
    assert_eq!(store.read().await.unwrap().entries().count(), 1);
}

#[tokio::test]
async fn a_node_stops_though_the_ledger_always_refuses() {
    let node = filled_node(MOST, time::Duration::minutes(50)).await;
    let store = Arc::clone(&node.store);
    store.refusals.store(usize::MAX, Ordering::SeqCst);
    let (took, warnings) = stopped(node).await;
    assert!(took < Duration::from_secs(5), "{took:?}");
    assert_says_it_stayed(&warnings);
    assert!(
        store.refusals.load(Ordering::SeqCst) < usize::MAX - 1,
        "asked only once"
    );
    assert_eq!(store.read().await.unwrap().entries().count(), 1);
}

#[tokio::test]
async fn a_node_stops_though_the_ledger_fails() {
    let node = filled_node(MOST, time::Duration::minutes(50)).await;
    let store = Arc::clone(&node.store);
    store.store.set_failing(true);
    let (_, warnings) = stopped(node).await;
    assert_says_it_stayed(&warnings);
    store.store.set_failing(false);
    assert_eq!(store.read().await.unwrap().entries().count(), 1);
}

/// One thread takes places and gives them up unopened while another reads the
/// count: a place must never show as a connection, however briefly.
#[test]
fn a_place_never_shows_as_a_connection_before_it_is_one() {
    let live = LiveCount::new(MOST);
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let reader = scope.spawn(|| {
            let mut most = 0;
            while !done.load(Ordering::Acquire) {
                most = most.max(live.held());
            }
            most
        });
        for _ in 0..200_000 {
            drop(live.try_charge().expect("no other place is taken"));
        }
        done.store(true, Ordering::Release);
        assert_eq!(reader.join().unwrap(), 0);
    });
    assert_eq!(live.count(), 0);
}

#[derive(Clone, Copy, Debug)]
enum Step {
    HoldAnswersBack,
    Answer,
    Connects(Outcome),
    CheckOut,
    Return(usize),
    /// A caller marked its connection bad.
    ReturnBad(usize),
    /// Retire ready connections until this many remain.
    Retire(usize),
    Wait(u64),
}

fn step() -> impl Strategy<Value = Step> {
    let outcome = prop_oneof![
        3 => Just(Outcome::Connects),
        1 => Just(Outcome::Refused),
        1 => Just(Outcome::Fails),
    ];
    prop_oneof![
        1 => Just(Step::HoldAnswersBack),
        2 => Just(Step::Answer),
        1 => outcome.prop_map(Step::Connects),
        4 => Just(Step::CheckOut),
        3 => any::<usize>().prop_map(Step::Return),
        1 => any::<usize>().prop_map(Step::ReturnBad),
        1 => (0..MOST).prop_map(Step::Retire),
        6 => (1u64..400).prop_map(Step::Wait),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    // Feature: dsql-healthy-connections, Property 28: The count of connections held never runs ahead
    #[test]
    fn the_count_of_connections_held_never_runs_ahead(
        steps in prop::collection::vec(step(), 1..80),
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            // Renewing each connection every three seconds keeps the rotator
            // at work beside the refiller.
            let node = filled_node(60, time::Duration::seconds(3)).await;
            let return_path = node.reservoir.return_path();
            let mut in_use = Vec::new();
            for step in steps {
                match step {
                    Step::HoldAnswersBack => node.store.hold_answers_back(),
                    Step::Answer => node.store.answer(),
                    Step::Connects(outcome) => *node.factory.outcome.lock().unwrap() = outcome,
                    Step::CheckOut => {
                        if let Some(Ok(entry)) = at_once(node.reservoir.checkout()) {
                            node.watch.in_use.fetch_add(1, Ordering::SeqCst);
                            in_use.push(entry);
                        }
                    }
                    Step::Return(index) | Step::ReturnBad(index) if !in_use.is_empty() => {
                        let mut entry: ReservoirEntry = in_use.swap_remove(index % in_use.len());
                        if matches!(step, Step::ReturnBad(_)) {
                            entry.state = EntryState::Retiring;
                        }
                        return_path.give_back(entry, None);
                        node.watch.in_use.fetch_sub(1, Ordering::SeqCst);
                    }
                    Step::Return(_) | Step::ReturnBad(_) => {}
                    Step::Retire(keep) => {
                        node.reservoir.retire_ready_for_tests(keep);
                    }
                    Step::Wait(ms) => tokio::time::sleep(Duration::from_millis(ms)).await,
                }
                node.watch.look("a step");
                prop_assert_eq!(node.watch.ahead(), None);
            }
            // With every task stopped, each place left is a connection: an
            // attempt cut short gave up both counts.
            node.reservoir.abort_tasks();
            tokio::time::sleep(Duration::from_millis(1)).await;
            let open = node.reservoir.ready_count() + in_use.len();
            prop_assert_eq!(node.reservoir.live_count(), open);
            prop_assert_eq!(node.reservoir.held(), open);
            Ok(())
        })?;
    }
}
