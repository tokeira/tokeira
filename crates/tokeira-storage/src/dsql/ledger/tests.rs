//! `Ledger` over `InProcessLedgerStore`, on paused time.

mod miscount;

use std::{
    fmt,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use tokio::{
    sync::watch,
    time::{Instant, sleep},
};
use tracing::{
    Event, Level, Subscriber,
    field::{Field, Visit},
};
use tracing_subscriber::{Layer, layer::Context, prelude::*};

use super::{
    Ledger, LimitSource, NodeUse, Priority, Refusal, Withheld,
    clock::{VirtualWallClock, WallClock},
    item::{Effect, Update},
    policy::{
        count::{
            CountField, EntryUpdate, NodeEntry, Sweep, lapse_us, refresh_interval_us, shard_of,
        },
        rate::{NodeId, RateField, RateItem},
    },
    store::{
        CALL_LIMIT, InProcessLedgerStore, LedgerStore, LedgerStoreError, Snapshot, Swept, Written,
    },
};
use crate::dsql::quota::{QuotaReadError, QuotaReader};

const T0: i64 = 1_800_000_000_000_000;
const ENDPOINT: &str = "cluster.dsql.example.on.aws";
/// One connection's cost at level 0, 90 a second.
const INTERVAL_US: i64 = 11_111;

/// Past the next `count` refreshes of a small fleet, which come once a
/// second: a millisecond past, so a refresh due at the same instant has run.
async fn after_refreshes(count: u64) {
    sleep(Duration::from_secs(count) + Duration::from_millis(1)).await;
}

#[derive(Debug)]
struct FixedQuota(Option<(u32, LimitSource)>);

#[async_trait]
impl QuotaReader for FixedQuota {
    async fn read(&self, _: &str) -> Result<(u32, LimitSource), QuotaReadError> {
        self.0.ok_or_else(|| QuotaReadError::Call {
            scope: "account",
            reason: "access denied".to_owned(),
        })
    }
}

fn clock() -> Arc<dyn WallClock> {
    Arc::new(VirtualWallClock::at(T0))
}

async fn start(store: Arc<dyn LedgerStore>, clock: Arc<dyn WallClock>) -> Ledger {
    Ledger::start(
        ENDPOINT,
        store,
        clock,
        Arc::new(FixedQuota(Some((10_000, LimitSource::Account)))),
    )
    .await
}

fn usage(held: u32, in_use: u32) -> NodeUse {
    NodeUse {
        held,
        in_use,
        waiting: 0,
        peak: in_use,
        most: u32::MAX,
    }
}

/// A store whose rate item another node changes just before each of this
/// node's first `races` rate updates: alternately one busy and one idle
/// arrival time, so every condition this node planned from the last answer
/// fails. A sweep takes [`SWEEP_LATENCY`], and one that comes while another is
/// under way is refused, as DynamoDB refuses a transaction on an item that
/// another is writing.
#[derive(Debug)]
struct Racing {
    inner: InProcessLedgerStore,
    clock: Arc<dyn WallClock>,
    races: usize,
    updates: AtomicUsize,
    sweeping: AtomicBool,
    refused_sweeps: AtomicUsize,
}

const SWEEP_LATENCY: Duration = Duration::from_millis(5);

impl Racing {
    fn new(clock: &Arc<dyn WallClock>, races: usize) -> Arc<Self> {
        Arc::new(Self {
            inner: InProcessLedgerStore::default(),
            clock: Arc::clone(clock),
            races,
            updates: AtomicUsize::new(0),
            sweeping: AtomicBool::new(false),
            refused_sweeps: AtomicUsize::new(0),
        })
    }
}

#[async_trait]
impl LedgerStore for Racing {
    fn location(&self) -> &str {
        self.inner.location()
    }

    async fn read(&self) -> Result<Snapshot, LedgerStoreError> {
        self.inner.read().await
    }

    async fn read_rate(&self) -> Result<RateItem, LedgerStoreError> {
        self.inner.read_rate().await
    }

    async fn update_rate(
        &self,
        update: &Update<RateField>,
    ) -> Result<Written<RateField>, LedgerStoreError> {
        let made = self.updates.fetch_add(1, Ordering::AcqRel);
        if made < self.races {
            let now = self.clock.now_us();
            let arrival = if made.is_multiple_of(2) {
                now + 50_000
            } else {
                now - 1_000_000
            };
            let other = Update::new()
                .effect(Effect::Set(RateField::Arrival, arrival))
                .effect(Effect::Set(RateField::LastAdmit, now));
            self.inner.update_rate(&other).await?;
        }
        self.inner.update_rate(update).await
    }

    async fn update_count(
        &self,
        update: &Update<CountField>,
    ) -> Result<Written<CountField>, LedgerStoreError> {
        self.inner.update_count(update).await
    }

    async fn update_entry(&self, change: EntryUpdate) -> Result<bool, LedgerStoreError> {
        self.inner.update_entry(change).await
    }

    async fn sweep(&self, sweep: &Sweep) -> Result<Swept, LedgerStoreError> {
        if self.sweeping.swap(true, Ordering::AcqRel) {
            self.refused_sweeps.fetch_add(1, Ordering::AcqRel);
            return Ok(Swept::Refused);
        }
        sleep(SWEEP_LATENCY).await;
        let swept = self.inner.sweep(sweep).await;
        self.sweeping.store(false, Ordering::Release);
        swept
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Write {
    Count,
    Entry,
}

/// The in-process store, which can apply one kind of write and hold its answer
/// back.
#[derive(Debug)]
struct Unanswered {
    inner: InProcessLedgerStore,
    held_back: watch::Sender<Option<Write>>,
    /// Whether a write has applied and waits for its answer.
    applied: watch::Sender<bool>,
}

impl Unanswered {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: InProcessLedgerStore::default(),
            held_back: watch::Sender::new(None),
            applied: watch::Sender::new(false),
        })
    }

    fn hold_back(&self, write: Write) {
        self.held_back.send_replace(Some(write));
    }

    async fn until_applied(&self) {
        let mut applied = self.applied.subscribe();
        let applied = applied.wait_for(|applied| *applied);
        tokio::time::timeout(Duration::from_millis(1), applied)
            .await
            .expect("the node writes at once")
            .map(drop)
            .unwrap();
    }

    fn answer(&self) {
        self.held_back.send_replace(None);
    }

    async fn until_answered(&self, write: Write) {
        let mut held_back = self.held_back.subscribe();
        if *held_back.borrow() != Some(write) {
            return;
        }
        self.applied.send_replace(true);
        held_back
            .wait_for(|held_back| *held_back != Some(write))
            .await
            .map(drop)
            .unwrap();
    }
}

#[async_trait]
impl LedgerStore for Unanswered {
    fn location(&self) -> &str {
        self.inner.location()
    }

    async fn read(&self) -> Result<Snapshot, LedgerStoreError> {
        self.inner.read().await
    }

    async fn read_rate(&self) -> Result<RateItem, LedgerStoreError> {
        self.inner.read_rate().await
    }

    async fn update_rate(
        &self,
        update: &Update<RateField>,
    ) -> Result<Written<RateField>, LedgerStoreError> {
        self.inner.update_rate(update).await
    }

    async fn update_count(
        &self,
        update: &Update<CountField>,
    ) -> Result<Written<CountField>, LedgerStoreError> {
        let written = self.inner.update_count(update).await;
        self.until_answered(Write::Count).await;
        written
    }

    async fn update_entry(&self, change: EntryUpdate) -> Result<bool, LedgerStoreError> {
        let applied = self.inner.update_entry(change).await;
        self.until_answered(Write::Entry).await;
        applied
    }

    async fn sweep(&self, sweep: &Sweep) -> Result<Swept, LedgerStoreError> {
        self.inner.sweep(sweep).await
    }
}

/// The messages logged while it is the default subscriber, from information up.
#[derive(Clone, Debug, Default)]
pub(in crate::dsql) struct Warnings(Arc<Mutex<Vec<(Level, String)>>>);

impl Warnings {
    pub(in crate::dsql) fn messages(&self) -> Vec<String> {
        self.at(Level::WARN)
    }

    fn at(&self, level: Level) -> Vec<String> {
        let logged = self.0.lock().unwrap();
        logged
            .iter()
            .filter(|(at, _)| *at == level)
            .map(|(_, message)| message.clone())
            .collect()
    }
}

impl<S: Subscriber> Layer<S> for Warnings {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        let level = *event.metadata().level();
        if level <= Level::INFO {
            let mut message = String::new();
            event.record(&mut Message(&mut message));
            self.0.lock().unwrap().push((level, message));
        }
    }
}

struct Message<'a>(&'a mut String);

impl Visit for Message<'_> {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if field.name() == "message" {
            *self.0 = format!("{value:?}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn an_admission_waits_at_most_its_lead_and_one_booking_per_priority() {
    let store = Arc::new(InProcessLedgerStore::default());
    let ledger = start(store.clone(), clock()).await;
    // Another node has booked the bucket 600 ms ahead.
    let spent = Update::new()
        .effect(Effect::Set(RateField::Arrival, T0 + 600_000))
        .effect(Effect::Set(RateField::LastAdmit, T0))
        .effect(Effect::Set(RateField::StepAdmitted, 1))
        .effect(Effect::Set(RateField::StepAt, T0));
    assert!(store.update_rate(&spent).await.unwrap().applied);

    let started = Instant::now();
    let (first, second, refill) = tokio::join!(
        ledger.admit(Priority::Needed),
        ledger.admit(Priority::Needed),
        ledger.admit(Priority::Refill)
    );
    // A need may book ahead by the whole open burst of 10, nine intervals,
    // and waits for the rest, within its lead of a second.
    let waited = started.elapsed();
    let booked = Duration::from_micros(600_000 - 9 * INTERVAL_US as u64);
    assert!(
        waited >= booked && waited <= booked + Duration::from_millis(1),
        "waited {waited:?} for a booking at {booked:?}"
    );
    assert!(waited <= Duration::from_secs(1), "within the lead");
    first.unwrap().succeeded().await;
    // The second need waited for the first's booking, then is told to ask
    // one interval after the booked time, less the timer's rounding.
    let second = second.unwrap_err();
    assert_eq!(second.reason, Withheld::Turn);
    let turn = Duration::from_micros(INTERVAL_US as u64);
    assert!(second.retry_in <= turn && second.retry_in + Duration::from_millis(1) >= turn);
    // A refill may book ahead only eight intervals, and waits at most 100 ms,
    // so it books nothing.
    let refill = refill.unwrap_err();
    assert_eq!(refill.reason, Withheld::Spent);
    assert_eq!(
        refill.retry_in,
        Duration::from_micros((600_000 + INTERVAL_US - 8 * INTERVAL_US - 100_000) as u64)
    );
}

#[tokio::test(start_paused = true)]
async fn a_failed_condition_corrects_the_view_and_is_retried_up_to_four_times() {
    let clock = clock();
    let once = Racing::new(&clock, 1);
    let ledger = start(once.clone(), Arc::clone(&clock)).await;
    ledger
        .admit(Priority::Refill)
        .await
        .unwrap()
        .succeeded()
        .await;
    assert_eq!(
        once.updates.load(Ordering::Acquire),
        2,
        "the failed condition's item is the next attempt's view"
    );

    let always = Racing::new(&clock, usize::MAX);
    let ledger = start(always.clone(), Arc::clone(&clock)).await;
    let contended = ledger.admit(Priority::Refill).await.unwrap_err();
    assert_eq!(contended.reason, Withheld::Contended);
    assert_eq!(always.updates.load(Ordering::Acquire), 4);
}

#[tokio::test(start_paused = true)]
async fn a_probes_result_reaches_the_ledger_through_its_admission() {
    let store = Arc::new(InProcessLedgerStore::default());
    let ledger = start(store.clone(), clock()).await;
    let other = start(store.clone(), clock()).await;
    let mut view = ledger.view();

    ledger
        .admit(Priority::Needed)
        .await
        .unwrap()
        .refused(Refusal::Rate, 0)
        .await;
    assert!(
        view.borrow_and_update().paused_until.is_some(),
        "a change is published at once"
    );
    let paused = ledger.admit(Priority::Needed).await.unwrap_err();
    assert_eq!(paused.reason, Withheld::Paused);
    assert_eq!(paused.retry_in, Duration::from_secs(1));

    // The pause ends: the next connect is the probe, and no one else books
    // while it is in flight.
    sleep(paused.retry_in).await;
    let probe = ledger.admit(Priority::Needed).await.unwrap();
    assert!(probe.is_probe());
    assert_eq!(
        other.admit(Priority::Needed).await.unwrap_err().reason,
        Withheld::Probing
    );

    // Refused: the next pause is twice as long.
    probe.refused(Refusal::Rate, 0).await;
    let paused = other.admit(Priority::Needed).await.unwrap_err();
    assert_eq!(paused.reason, Withheld::Paused);
    assert_eq!(paused.retry_in, Duration::from_secs(2));

    // Dropped unanswered: freed at once, without doubling.
    sleep(paused.retry_in).await;
    drop(other.admit(Priority::Needed).await.unwrap());
    sleep(Duration::from_millis(1)).await;
    let probe = ledger.admit(Priority::Needed).await.unwrap();
    assert!(
        probe.is_probe(),
        "the dropped probe passed to the next node that asked"
    );

    // Connected: the pause ends, and connects book again.
    probe.succeeded().await;
    assert!(view.borrow_and_update().paused_until.is_none());
    let booked = other.admit(Priority::Needed).await.unwrap();
    assert!(!booked.is_probe());
}

#[tokio::test(start_paused = true)]
async fn a_node_waiting_on_a_probe_asks_again_by_its_next_refresh() {
    let store = Arc::new(InProcessLedgerStore::default());
    let ledger = start(store.clone(), clock()).await;
    let other = start(store.clone(), clock()).await;
    ledger
        .admit(Priority::Needed)
        .await
        .unwrap()
        .refused(Refusal::Rate, 0)
        .await;
    sleep(Duration::from_secs(1)).await;
    let probe = ledger.admit(Priority::Needed).await.unwrap();
    assert!(probe.is_probe());

    // The probe may hold everyone for five seconds, but two nodes refresh
    // once a second, and so ask again within one.
    for node in [&ledger, &other] {
        let waiting = node.admit(Priority::Needed).await.unwrap_err();
        assert_eq!(waiting.reason, Withheld::Probing);
        assert_eq!(waiting.retry_in, Duration::from_secs(1));
    }

    probe.succeeded().await;
    sleep(Duration::from_secs(1)).await;
    assert!(
        !other.admit(Priority::Needed).await.unwrap().is_probe(),
        "the next ask after the probe connected books"
    );
}

/// The sum at [`CALL_LIMIT`]: four calls that hang, a quota read and the refresh
/// interval lie between two renewals.
#[test]
fn calls_that_hang_leave_time_to_renew_the_entry() {
    let hanging = 4 * CALL_LIMIT + super::QUOTA_CALL_TIMEOUT;
    let time = |us: i64| Duration::from_micros(us.try_into().unwrap());
    for nodes in 1..=10_000 {
        let between = hanging + time(refresh_interval_us(nodes));
        let spare = time(lapse_us(nodes)).checked_sub(between);
        assert!(
            spare >= Some(Duration::from_secs(6)),
            "{between:?} between two renewals of {nodes} nodes"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn out_of_reach_a_node_keeps_to_its_share_and_charges_the_fleet_on_return() {
    let store = Arc::new(InProcessLedgerStore::default());
    let ledger = start(store.clone(), clock()).await;
    let mut view = ledger.view();
    let allocation = view.borrow().allocation;
    assert_eq!(
        allocation, 9_000,
        "a lone node is allocated the whole ceiling"
    );

    store.set_failing(true);
    let opened = 3;
    for _ in 0..opened {
        ledger
            .admit(Priority::Refill)
            .await
            .unwrap()
            .succeeded()
            .await;
    }
    assert!(!view.borrow_and_update().reachable);
    ledger.report_use(usage(allocation, 1));
    assert_eq!(
        ledger.admit(Priority::Needed).await.unwrap_err().reason,
        Withheld::Full,
        "out of reach, a node holds at most its last allocation"
    );

    store.set_failing(false);
    after_refreshes(1).await;
    assert!(
        view.borrow_and_update().reachable,
        "the store's return ends it"
    );
    let charged = store.read_rate().await.unwrap();
    assert!(
        charged.get(RateField::Arrival) >= T0 + 1_000_000 + opened * INTERVAL_US - INTERVAL_US,
        "the fleet's pace counts what the node opened meanwhile"
    );
}

#[tokio::test(start_paused = true)]
async fn a_node_that_never_read_the_store_opens_nothing_and_warns_once() {
    let warnings = Warnings::default();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(warnings.clone()));
    let store = Arc::new(InProcessLedgerStore::default());
    store.set_failing(true);
    let ledger = start(store.clone(), clock()).await;
    for _ in 0..3 {
        let refused = ledger.admit(Priority::Needed).await.unwrap_err();
        assert_eq!(refused.reason, Withheld::Unread);
        sleep(refused.retry_in).await;
    }
    let messages = warnings.messages();
    let unread: Vec<_> = messages
        .iter()
        .filter(|message| message.contains("has not answered this node yet"))
        .collect();
    assert_eq!(unread.len(), 1, "{messages:?}");
    assert!(
        unread[0].contains("this process"),
        "names where the ledger is"
    );
    assert_eq!(ledger.view().borrow().allocation, 0);
}

#[tokio::test(start_paused = true)]
async fn the_view_follows_every_refresh_and_allocation_moves_to_a_new_nodes_fair_share() {
    let store = Arc::new(InProcessLedgerStore::default());
    let first = start(store.clone(), clock()).await;
    let mut view = first.view();
    {
        let seen = view.borrow_and_update();
        assert_eq!(
            (seen.limit, seen.limit_source),
            (10_000, LimitSource::Account)
        );
        assert_eq!(
            (seen.ceiling, seen.nodes, seen.fair_share),
            (9_000, 1, 9_000)
        );
        assert_eq!(seen.allocation, 9_000);
        assert_eq!((seen.learned_rate, seen.learned_burst), (90.0, 900));
        assert!(seen.reachable);
    }
    first.report_use(usage(20, 5));

    // A second node finds nothing unallocated, and says so on the count item.
    let second = start(store.clone(), clock()).await;
    assert_eq!(second.view().borrow().allocation, 0);

    // The first node's next refresh sees it and offers back what it does not
    // use above its new fair share; the one after releases it, and the second
    // node allocates its fair share.
    after_refreshes(3).await;
    assert_eq!(view.borrow().nodes, 2);
    assert_eq!(view.borrow().fair_share, 4_500);
    assert_eq!(view.borrow().allocation, 4_500);
    assert_eq!(second.view().borrow().allocation, 4_500);
    let count = store.read().await.unwrap().count;
    assert_eq!(count.get(CountField::Unallocated), 0);

    // Leaving releases the second node's allocation at once.
    assert!(second.leave().await.unwrap());
    assert_eq!(
        store
            .read()
            .await
            .unwrap()
            .count
            .get(CountField::Unallocated),
        4_500
    );
    after_refreshes(1).await;
    assert_eq!(view.borrow().nodes, 1);
    // Its own refreshes go on until its process ends, and don't put it back.
    after_refreshes(3).await;
    assert_eq!(view.borrow().nodes, 1);
}

#[tokio::test(start_paused = true)]
async fn two_nodes_that_leave_at_once_both_leave() {
    let clock = clock();
    let store = Racing::new(&clock, 0);
    let first = start(store.clone(), Arc::clone(&clock)).await;
    let second = start(store.clone(), clock).await;
    after_refreshes(3).await;
    assert_eq!(store.read().await.unwrap().entries().count(), 2);

    let left = tokio::join!(first.leave(), second.leave());
    assert!(matches!(left, (Ok(true), Ok(true))), "{left:?}");
    assert!(
        store.refused_sweeps.load(Ordering::Acquire) > 0,
        "the departures never met"
    );
    assert_everything_returned(&*store).await;
}

/// Asserts that no node is left in the ledger, and that no connection counts as
/// allocated.
async fn assert_everything_returned(store: &dyn LedgerStore) {
    let after = store.read().await.unwrap();
    assert_eq!(after.entries().count(), 0);
    assert_eq!(
        after.count.get(CountField::Unallocated),
        after.count.get(CountField::Ceiling)
    );
}

/// Asserts that the count item and the entries account for every connection of
/// the ceiling, each once.
async fn assert_every_connection_counts_once(store: &dyn LedgerStore) {
    let snapshot = store.read().await.unwrap();
    let allocated: i64 = snapshot
        .entries()
        .map(|entry| i64::from(entry.allocation))
        .sum();
    assert_eq!(
        snapshot.count.get(CountField::Unallocated) + allocated,
        snapshot.count.get(CountField::Ceiling),
        "{snapshot:?}"
    );
}

/// Give a store without a count item the lapsed entry of a node that has 40
/// connections allocated.
async fn with_a_lapsed_entry(store: &dyn LedgerStore) -> NodeEntry {
    let lapsed = NodeEntry {
        node: NodeId::from_raw(7).unwrap(),
        allocation: 40,
        usage: usage(40, 0),
        expires_us: T0 - 1,
    };
    let register = EntryUpdate::Register(lapsed);
    assert!(store.update_entry(register).await.unwrap());
    lapsed
}

#[tokio::test(start_paused = true)]
async fn a_missing_count_item_counts_a_lapsed_entry_that_is_swept_once() {
    let store = Arc::new(InProcessLedgerStore::default());
    with_a_lapsed_entry(&*store).await;
    let _ledger = start(store.clone(), clock()).await;
    assert_eq!(store.read().await.unwrap().entries().count(), 1);
    assert_every_connection_counts_once(&*store).await;
}

#[tokio::test(start_paused = true)]
async fn a_missing_count_item_counts_a_lapsed_entry_that_its_node_renews() {
    let store = Racing::new(&clock(), 0);
    let mut entry = with_a_lapsed_entry(&*store).await;
    // The sweep meets another write, so the entry is there when its node wakes.
    store.sweeping.store(true, Ordering::Release);
    let _ledger = start(store.clone(), clock()).await;
    assert_every_connection_counts_once(&*store).await;

    entry.expires_us = T0 + 3_600_000_000;
    let renewal = EntryUpdate::Renew(entry);
    assert!(store.update_entry(renewal).await.unwrap());
    store.sweeping.store(false, Ordering::Release);
    after_refreshes(3).await;
    assert_eq!(store.read().await.unwrap().entries().count(), 2);
    assert_every_connection_counts_once(&*store).await;
}

#[tokio::test(start_paused = true)]
async fn a_node_counts_its_own_lapsed_entry_when_it_recreates_the_count_item() {
    let store = Arc::new(InProcessLedgerStore::default());
    let ledger = start(store.clone(), clock()).await;
    let mut entry = only_entry(&*store).await;
    entry.expires_us = T0 - 1;
    let lapse = EntryUpdate::Renew(entry);
    assert!(store.update_entry(lapse).await.unwrap());
    store.delete_count();

    after_refreshes(1).await;
    assert_eq!(only_entry(&*store).await.allocation, entry.allocation);
    assert_eq!(ledger.view().borrow().allocation, entry.allocation);
    assert_every_connection_counts_once(&*store).await;
}

/// The entry of the only node.
async fn only_entry(store: &dyn LedgerStore) -> NodeEntry {
    let snapshot = store.read().await.unwrap();
    assert_eq!(snapshot.entries().count(), 1);
    *snapshot.entries().next().unwrap()
}

/// A node with ten connections allocated, which may now allocate many more: its
/// process has allowed it only ten until now.
async fn node_with_room_to_grow(store: Arc<dyn LedgerStore>) -> Ledger {
    let ledger = start(store, clock()).await;
    ledger.report_use(NodeUse {
        most: 10,
        ..usage(0, 0)
    });
    after_refreshes(4).await;
    assert_eq!(ledger.view().borrow().allocation, 10);
    ledger.report_use(usage(0, 0));
    ledger
}

#[tokio::test(start_paused = true)]
async fn a_node_that_stops_while_it_grows_returns_everything() {
    for write in [Write::Count, Write::Entry] {
        let store = Unanswered::new();
        let ledger = node_with_room_to_grow(store.clone()).await;
        store.hold_back(write);
        let growing = tokio::spawn({
            let ledger = ledger.clone();
            async move { ledger.grow(5, false).await }
        });
        store.until_applied().await;
        // As a stop cuts the reservoir's tasks.
        growing.abort();
        assert!(growing.await.unwrap_err().is_cancelled());

        let mut leaving = Box::pin(ledger.leave());
        let early = tokio::time::timeout(Duration::from_millis(1), &mut leaving).await;
        assert!(early.is_err(), "{write:?}: it didn't wait for the answer");
        store.answer();
        assert!(leaving.await.unwrap());
        assert_everything_returned(&*store).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_node_that_left_allocates_nothing() {
    let store = Racing::new(&clock(), 0);
    let ledger = node_with_room_to_grow(store.clone()).await;
    // Every departure meets another node's, so this node's entry stays behind.
    store.sweeping.store(true, Ordering::Release);
    assert!(!ledger.leave().await.unwrap());
    let left = store.read().await.unwrap();
    assert_eq!(left.entries().count(), 1);
    assert_eq!(ledger.grow(5, false).await, 0);
    assert_eq!(store.read().await.unwrap(), left);
}

#[tokio::test(start_paused = true)]
async fn a_node_that_another_node_swept_leaves_at_once() {
    let store = Arc::new(InProcessLedgerStore::default());
    let ledger = start(store.clone(), clock()).await;
    let entry = only_entry(&*store).await;
    let sweep = Sweep {
        shard: shard_of(entry.node),
        remove: EntryUpdate::Remove {
            node: entry.node,
            expires_us: entry.expires_us,
        },
        release: entry.allocation,
    };
    assert_eq!(store.sweep(&sweep).await.unwrap(), Swept::Applied);

    let started = Instant::now();
    assert!(ledger.leave().await.unwrap());
    assert_eq!(started.elapsed(), Duration::ZERO);
    assert_everything_returned(&*store).await;
}

#[tokio::test(start_paused = true)]
async fn a_node_leaves_at_once_though_the_answer_to_its_last_renewal_was_lost() {
    let store = Arc::new(InProcessLedgerStore::default());
    let ledger = start(store.clone(), clock()).await;
    let mut renewed = only_entry(&*store).await;
    renewed.expires_us += 1_000_000;
    let renewal = EntryUpdate::Renew(renewed);
    assert!(store.update_entry(renewal).await.unwrap());

    let started = Instant::now();
    assert!(ledger.leave().await.unwrap());
    assert_eq!(started.elapsed(), Duration::ZERO);
    assert_everything_returned(&*store).await;
}
