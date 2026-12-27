//! Counts that nodes leave wrong, and their correction: real ledgers over one
//! in-process store, each through a [`Link`] of its own.

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicI64, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use rand::{Rng, SeedableRng, rngs::StdRng};
use tokio::{
    sync::watch,
    time::{Instant, sleep},
};
use tracing::Level;
use tracing_subscriber::prelude::*;

use super::{
    T0, Warnings, after_refreshes, assert_every_connection_counts_once, clock, only_entry, start,
    usage,
};
use crate::dsql::ledger::{
    Ledger, NodeUse, Priority, Refusal, Withheld,
    clock::WallClock,
    item::{Effect, Update},
    policy::{
        count::{CountField, EntryUpdate, NodeEntry, Sweep, shard_of},
        rate::{NodeId, Pace, RateField, RateItem},
    },
    store::{
        CALL_LIMIT, InProcessLedgerStore, LedgerStore, LedgerStoreError, Snapshot, Swept, Written,
    },
};

/// The writes that move connections between the count and the entries, and the
/// one to the rate item, which can fail or be held before it applies.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Write {
    Rate,
    Creation,
    Allocation,
    Return,
    Correction,
    LoweredEntry,
    Entry,
    Sweep,
    Other,
}

/// Every write that the count item takes, a sweep's among them.
const COUNT_WRITES: &[Write] = &[
    Write::Creation,
    Write::Allocation,
    Write::Return,
    Write::Correction,
    Write::Sweep,
    Write::Other,
];

fn count_write(update: &Update<CountField>) -> Write {
    let sets = |field| {
        update
            .effects
            .iter()
            .any(|effect| matches!(effect, Effect::Set(set, _) if *set == field))
    };
    match added(update) {
        _ if sets(CountField::Unallocated) => Write::Creation,
        0 => Write::Other,
        _ if sets(CountField::Ceiling) => Write::Other,
        _ if sets(CountField::CeilingAt) => Write::Correction,
        ..0 => Write::Allocation,
        1.. => Write::Return,
    }
}

/// What the update adds to `unallocated`.
fn added(update: &Update<CountField>) -> i64 {
    let added = update.effects.iter().find_map(|effect| match effect {
        Effect::Add(CountField::Unallocated, added) => Some(*added),
        _ => None,
    });
    added.unwrap_or(0)
}

/// What befalls a write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fault {
    /// It applies, its answer is lost, and the client sends it again.
    SentAgain,
    /// It applies, and the node gets an error.
    Unanswered,
    /// It doesn't apply, and the node gets an error.
    Failed,
    /// It applies, and its answer waits for [`Link::go_on`].
    HeldAfter,
    /// It reaches the store only after [`Link::go_on`].
    HeldBefore,
}

/// One node's way to the store that all nodes share.
#[derive(Debug)]
struct Link {
    store: Arc<InProcessLedgerStore>,
    /// What befalls the next write of a kind.
    next: Mutex<Option<(Write, Fault)>>,
    /// The writes that fail without applying, but for one that `next` awaits,
    /// until [`Self::fail`] says otherwise, and how long each takes to.
    failing: Mutex<(&'static [Write], Duration)>,
    /// Whether the store is out of this node's reach.
    away: AtomicBool,
    held: watch::Sender<bool>,
    /// Set for a way that takes time: a few milliseconds there and back, and
    /// as many between a read of the count and one of the entries, because
    /// DynamoDB doesn't read several items at one moment.
    random: Option<Mutex<StdRng>>,
    /// Whether answers are lost now and then on a way that takes time.
    losing: AtomicBool,
    /// What the node's corrections have added to the count.
    corrected: AtomicI64,
}

impl Link {
    fn new(store: &Arc<InProcessLedgerStore>) -> Arc<Self> {
        Self::with(store, None)
    }

    fn slow(store: &Arc<InProcessLedgerStore>, seed: u64) -> Arc<Self> {
        Self::with(store, Some(StdRng::seed_from_u64(seed)))
    }

    fn with(store: &Arc<InProcessLedgerStore>, random: Option<StdRng>) -> Arc<Self> {
        Arc::new(Self {
            store: Arc::clone(store),
            next: Mutex::new(None),
            failing: Mutex::new((&[], Duration::ZERO)),
            away: AtomicBool::new(false),
            held: watch::Sender::new(false),
            random: random.map(Mutex::new),
            losing: AtomicBool::new(false),
            corrected: AtomicI64::new(0),
        })
    }

    fn befall(&self, write: Write, fault: Fault) {
        *self.next.lock().unwrap() = Some((write, fault));
    }

    fn fail(&self, writes: &'static [Write]) {
        *self.failing.lock().unwrap() = (writes, Duration::ZERO);
    }

    /// Give these writes no answer: each fails when the store gives it up.
    fn leave_unanswered(&self, writes: &'static [Write]) {
        *self.failing.lock().unwrap() = (writes, CALL_LIMIT);
    }

    fn fails(&self, write: Write) -> bool {
        self.failing.lock().unwrap().0.contains(&write)
    }

    async fn failure(&self) -> LedgerStoreError {
        let time = self.failing.lock().unwrap().1;
        if !time.is_zero() {
            sleep(time).await;
        }
        no_answer().await
    }

    fn set_away(&self, away: bool) {
        self.away.store(away, Ordering::Release);
    }

    async fn reach(&self) -> Result<(), LedgerStoreError> {
        if self.away.load(Ordering::Acquire) {
            return Err(no_answer().await);
        }
        self.travel().await;
        Ok(())
    }

    async fn hold(&self) {
        self.held.send_replace(true);
        self.held
            .subscribe()
            .wait_for(|held| !*held)
            .await
            .map(drop)
            .unwrap();
    }

    /// Until the node waits for a write that [`Self::befall`] holds.
    async fn until_held(&self) {
        let mut held = self.held.subscribe();
        tokio::time::timeout(Duration::from_secs(10), held.wait_for(|held| *held))
            .await
            .expect("the node makes the write within a few refreshes")
            .map(drop)
            .unwrap();
    }

    fn go_on(&self) {
        self.held.send_replace(false);
    }

    async fn travel(&self) {
        let time = self
            .random
            .as_ref()
            .map(|random| random.lock().unwrap().gen_range(1_000..=20_000));
        if let Some(time) = time {
            sleep(Duration::from_micros(time)).await;
        }
    }

    fn awaited(&self, write: Write) -> Option<Fault> {
        let mut next = self.next.lock().unwrap();
        next.take_if(|(awaited, _)| *awaited == write)
            .map(|(_, fault)| fault)
    }

    fn fault(&self, write: Write) -> Option<Fault> {
        if let Some(fault) = self.awaited(write) {
            return Some(fault);
        }
        if self.fails(write) {
            return Some(Fault::Failed);
        }
        let losing = self.losing.load(Ordering::Acquire);
        let mut random = self.random.as_ref()?.lock().unwrap();
        if !losing || !random.gen_ratio(1, 20) {
            return None;
        }
        Some(match random.gen_range(0..3) {
            0 => Fault::SentAgain,
            1 => Fault::Unanswered,
            _ => Fault::Failed,
        })
    }

    async fn send<T, F>(
        &self,
        write: Write,
        apply: impl Fn() -> F + Send + Sync,
    ) -> Result<T, LedgerStoreError>
    where
        T: Send,
        F: Future<Output = Result<T, LedgerStoreError>> + Send,
    {
        self.reach().await?;
        let fault = self.fault(write);
        match fault {
            Some(Fault::Failed) => return Err(self.failure().await),
            Some(Fault::HeldBefore) => self.hold().await,
            _ => {}
        }
        let mut answer = apply().await;
        match fault {
            Some(Fault::SentAgain) => {
                self.travel().await;
                answer = apply().await;
            }
            Some(Fault::Unanswered) => return Err(no_answer().await),
            Some(Fault::HeldAfter) => self.hold().await,
            Some(Fault::HeldBefore | Fault::Failed) | None => {}
        }
        self.travel().await;
        answer
    }
}

#[async_trait]
impl LedgerStore for Link {
    fn location(&self) -> &str {
        self.store.location()
    }

    async fn read(&self) -> Result<Snapshot, LedgerStoreError> {
        self.reach().await?;
        let first = self.store.read().await?;
        self.travel().await;
        let second = self.store.read().await?;
        self.travel().await;
        let count_first = self
            .random
            .as_ref()
            .is_some_and(|random| random.lock().unwrap().r#gen());
        let (count, entries) = if count_first {
            (first.count, second)
        } else {
            (second.count, first)
        };
        Ok(Snapshot { count, ..entries })
    }

    async fn read_rate(&self) -> Result<RateItem, LedgerStoreError> {
        self.store.read_rate().await
    }

    async fn update_rate(
        &self,
        update: &Update<RateField>,
    ) -> Result<Written<RateField>, LedgerStoreError> {
        if self.fails(Write::Rate) || self.away.load(Ordering::Acquire) {
            return Err(self.failure().await);
        }
        if self.awaited(Write::Rate) == Some(Fault::HeldBefore) {
            self.hold().await;
        }
        self.store.update_rate(update).await
    }

    async fn update_count(
        &self,
        update: &Update<CountField>,
    ) -> Result<Written<CountField>, LedgerStoreError> {
        let write = count_write(update);
        self.send(write, || async {
            let written = self.store.update_count(update).await?;
            if write == Write::Correction && written.applied {
                self.corrected.fetch_add(added(update), Ordering::AcqRel);
            }
            Ok(written)
        })
        .await
    }

    async fn update_entry(&self, change: EntryUpdate) -> Result<bool, LedgerStoreError> {
        let write = match change {
            EntryUpdate::Renew(entry) => {
                let shard = &self.store.read().await?.shards[shard_of(entry.node) as usize];
                let lowered = shard
                    .entries
                    .get(&entry.node)
                    .is_some_and(|stored| entry.allocation < stored.allocation);
                if lowered {
                    Write::LoweredEntry
                } else {
                    Write::Entry
                }
            }
            EntryUpdate::Register(_) | EntryUpdate::Remove { .. } => Write::Entry,
        };
        self.send(write, || self.store.update_entry(change)).await
    }

    // One transaction, which the client sends with a token: sent again, it
    // applies once.
    async fn sweep(&self, sweep: &Sweep) -> Result<Swept, LedgerStoreError> {
        self.reach().await?;
        if self.fails(Write::Sweep) {
            return Err(self.failure().await);
        }
        if self.awaited(Write::Sweep) == Some(Fault::HeldBefore) {
            self.hold().await;
        }
        let swept = self.store.sweep(sweep).await;
        self.travel().await;
        swept
    }
}

/// What a node gets from a store that doesn't answer.
async fn no_answer() -> LedgerStoreError {
    let store = InProcessLedgerStore::default();
    store.set_failing(true);
    store.read().await.unwrap_err()
}

async fn count(store: &InProcessLedgerStore, field: CountField) -> i64 {
    store.read().await.unwrap().count.get(field)
}

/// How many connections are in no entry and not unallocated.
async fn missing(store: &InProcessLedgerStore) -> i64 {
    let snapshot = store.read().await.unwrap();
    let allocated: i64 = snapshot
        .entries()
        .map(|entry| i64::from(entry.allocation))
        .sum();
    let count = &snapshot.count;
    count.get(CountField::Ceiling) - count.get(CountField::Unallocated) - allocated
}

/// Take `connections` out of the count, as an allocation does whose node never
/// records it, or put more in when negative.
async fn lose(store: &InProcessLedgerStore, connections: i64) {
    let update = Update::new().effect(Effect::Add(CountField::Unallocated, -connections));
    assert!(store.update_count(&update).await.unwrap().applied);
}

fn at_most(most: u32) -> NodeUse {
    NodeUse {
        most,
        ..usage(0, 0)
    }
}

fn allocation(ledger: &Ledger) -> u32 {
    ledger.view().borrow().allocation
}

/// The first allocation of a lone node is the whole ceiling. Without its
/// answer, the node would hold nothing while nothing is unallocated.
#[tokio::test(start_paused = true)]
async fn a_lone_node_that_missed_its_first_answer_has_connections_after_three_refreshes() {
    for fault in [Fault::SentAgain, Fault::Unanswered] {
        let store = Arc::new(InProcessLedgerStore::default());
        let link = Link::new(&store);
        link.befall(Write::Allocation, fault);
        let ledger = start(link, clock()).await;
        assert_eq!(allocation(&ledger), 0, "{fault:?}");
        assert_eq!(count(&store, CountField::Unallocated).await, 0, "{fault:?}");

        after_refreshes(3).await;
        assert_eq!(allocation(&ledger), 9_000, "{fault:?}");
        assert_every_connection_counts_once(&*store).await;
    }
}

#[tokio::test(start_paused = true)]
async fn what_a_node_killed_at_its_start_had_taken_goes_to_the_next_node() {
    let clock = clock();
    let store = Arc::new(InProcessLedgerStore::default());
    let link = Link::new(&store);
    link.befall(Write::Allocation, Fault::HeldAfter);
    let killed = tokio::spawn(start(link.clone(), Arc::clone(&clock)));
    link.until_held().await;
    killed.abort();
    assert!(killed.await.unwrap_err().is_cancelled());

    let next = start(store.clone(), clock).await;
    assert_eq!(allocation(&next), 0);
    // The killed node may only be stalled until its entry lapses.
    after_refreshes(33).await;
    assert_eq!(allocation(&next), 9_000);
    assert_eq!(only_entry(&*store).await.allocation, 9_000);
    assert_every_connection_counts_once(&*store).await;
}

#[tokio::test(start_paused = true)]
async fn a_return_that_applied_twice_is_taken_back() {
    let clock = clock();
    let store = Arc::new(InProcessLedgerStore::default());
    let link = Link::new(&store);
    let first = start(link.clone(), Arc::clone(&clock)).await;
    link.befall(Write::Return, Fault::SentAgain);
    let second = start(store.clone(), clock).await;
    // The first releases what the second is short of.
    after_refreshes(2).await;
    assert_eq!(missing(&store).await, -4_500);

    after_refreshes(5).await;
    assert_every_connection_counts_once(&*store).await;
    assert_eq!((allocation(&first), allocation(&second)), (4_500, 4_500));
    assert_eq!(count(&store, CountField::Unallocated).await, 0);
}

#[tokio::test(start_paused = true)]
async fn a_node_that_lowers_its_entry_while_the_count_is_missing_ends_with_a_right_count() {
    let clock = clock();
    let store = Arc::new(InProcessLedgerStore::default());
    let (link, other) = (Link::new(&store), Link::new(&store));
    let first = start(link.clone(), Arc::clone(&clock)).await;
    link.befall(Write::LoweredEntry, Fault::HeldAfter);
    let second = start(other.clone(), clock).await;
    link.until_held().await;
    // The second node reads the lowered entry. Before its count is there, the
    // first node's return finds none, and the first raises its entry again.
    store.delete_count();
    other.befall(Write::Creation, Fault::HeldBefore);
    other.until_held().await;
    link.go_on();
    sleep(Duration::from_millis(1)).await;
    other.go_on();
    sleep(Duration::from_millis(1)).await;
    assert_eq!(missing(&store).await, -4_500);

    after_refreshes(4).await;
    assert_every_connection_counts_once(&*store).await;
    // The first gives back half of what is too much at a time.
    after_refreshes(25).await;
    assert_every_connection_counts_once(&*store).await;
    assert_eq!((allocation(&first), allocation(&second)), (4_500, 4_500));
}

/// A departure is one transaction, refused while the count is missing.
#[tokio::test(start_paused = true)]
async fn a_node_that_leaves_while_the_count_is_missing_leaves_it_right() {
    let clock = clock();
    let store = Arc::new(InProcessLedgerStore::default());
    let other = Link::new(&store);
    let first = start(store.clone(), Arc::clone(&clock)).await;
    let _second = start(other.clone(), clock).await;
    // Just before the second node's next refresh, which creates the count from
    // the entry of the first, while the first asks to be taken out.
    after_refreshes(3).await;
    sleep(Duration::from_millis(990)).await;
    store.delete_count();
    other.befall(Write::Creation, Fault::HeldBefore);
    let leaving = tokio::spawn(async move { first.leave().await });
    other.until_held().await;
    sleep(Duration::from_millis(50)).await;
    other.go_on();
    assert!(leaving.await.unwrap().unwrap());
    assert_every_connection_counts_once(&*store).await;
}

#[tokio::test(start_paused = true)]
async fn two_nodes_that_find_the_same_fault_correct_it_once() {
    let clock = clock();
    let store = Arc::new(InProcessLedgerStore::default());
    let (faster, slower) = (Link::new(&store), Link::new(&store));
    let first = start(faster.clone(), Arc::clone(&clock)).await;
    let second = start(slower.clone(), Arc::clone(&clock)).await;
    for node in [&first, &second] {
        node.report_use(at_most(1_000));
    }
    after_refreshes(5).await;
    // A third node, whose writes the test makes.
    let third = NodeEntry {
        node: NodeId::from_raw(7).unwrap(),
        allocation: 300,
        usage: usage(200, 0),
        expires_us: clock.now_us() + 3_600_000_000,
    };
    lose(&store, 300).await;
    let registered = store.update_entry(EntryUpdate::Register(third)).await;
    assert!(registered.unwrap());
    assert_every_connection_counts_once(&*store).await;

    lose(&store, -100).await;
    let read = count(&store, CountField::Unallocated).await;
    for link in [&faster, &slower] {
        link.befall(Write::Correction, Fault::HeldBefore);
    }
    faster.until_held().await;
    slower.until_held().await;
    faster.go_on();
    sleep(Duration::from_millis(1)).await;
    assert_every_connection_counts_once(&*store).await;

    // Before the slower node's correction arrives, the third node releases as
    // many, which brings the count back to what the slower one read.
    let lowered = NodeEntry {
        allocation: 200,
        ..third
    };
    let renewed = store.update_entry(EntryUpdate::Renew(lowered)).await;
    assert!(renewed.unwrap());
    lose(&store, -100).await;
    assert_eq!(count(&store, CountField::Unallocated).await, read);

    slower.go_on();
    sleep(Duration::from_millis(1)).await;
    assert_every_connection_counts_once(&*store).await;
}

/// Two nodes of a few connections each; the first is about to allocate 490 more
/// or to return 90, and is held between its two writes.
async fn held_between_two_writes(
    store: &Arc<InProcessLedgerStore>,
    write: Write,
) -> (Arc<Link>, Ledger, Ledger) {
    let clock = clock();
    let link = Link::new(store);
    let first = start(link.clone(), Arc::clone(&clock)).await;
    let second = start(store.clone(), clock).await;
    first.report_use(at_most(100));
    second.report_use(at_most(50));
    after_refreshes(4).await;
    assert_eq!((allocation(&first), allocation(&second)), (100, 50));
    assert_every_connection_counts_once(&**store).await;

    link.befall(write, Fault::HeldAfter);
    first.report_use(at_most(if write == Write::Allocation { 590 } else { 10 }));
    link.until_held().await;
    (link, first, second)
}

const MOVES: [(Write, i64, u32); 2] =
    [(Write::Allocation, 490, 590), (Write::LoweredEntry, 90, 10)];

#[tokio::test(start_paused = true)]
async fn a_move_is_not_taken_for_a_fault_while_its_node_waits_for_an_answer() {
    for (write, under_way, after) in MOVES {
        let store = Arc::new(InProcessLedgerStore::default());
        let (link, first, _second) = held_between_two_writes(&store, write).await;
        let corrected = count(&store, CountField::CeilingAt).await;
        after_refreshes(20).await;
        assert_eq!(missing(&store).await, under_way, "{write:?}");

        link.go_on();
        after_refreshes(4).await;
        assert_eq!(allocation(&first), after, "{write:?}");
        assert_every_connection_counts_once(&*store).await;
        assert_eq!(
            count(&store, CountField::CeilingAt).await,
            corrected,
            "{write:?}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_node_that_stalls_past_its_lapse_between_two_writes_leaves_the_count_right() {
    for (write, _, after) in MOVES {
        let store = Arc::new(InProcessLedgerStore::default());
        let (link, first, _second) = held_between_two_writes(&store, write).await;
        after_refreshes(35).await;
        assert_eq!(store.read().await.unwrap().entries().count(), 1);
        assert_every_connection_counts_once(&*store).await;

        link.go_on();
        after_refreshes(8).await;
        assert_eq!(allocation(&first), after, "{write:?}");
        assert_every_connection_counts_once(&*store).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_return_that_keeps_failing_is_not_taken_for_a_fault() {
    let clock = clock();
    let store = Arc::new(InProcessLedgerStore::default());
    let link = Link::new(&store);
    let first = start(link.clone(), Arc::clone(&clock)).await;
    let second = start(store.clone(), clock).await;
    first.report_use(at_most(100));
    second.report_use(at_most(50));
    after_refreshes(4).await;
    let created = count(&store, CountField::CeilingAt).await;

    link.fail(&[Write::Return]);
    first.report_use(at_most(10));
    for _ in 0..40 {
        after_refreshes(1).await;
        assert_every_connection_counts_once(&*store).await;
    }
    assert_eq!(store.read().await.unwrap().entries().count(), 2);

    link.fail(&[]);
    after_refreshes(2).await;
    assert_eq!((allocation(&first), allocation(&second)), (10, 50));
    assert_eq!(count(&store, CountField::Unallocated).await, 9_000 - 60);
    assert_every_connection_counts_once(&*store).await;
    assert_eq!(count(&store, CountField::CeilingAt).await, created);
}

/// A node whose release keeps failing, as looks see it that never fall where its
/// entry has the whole allocation again.
#[tokio::test(start_paused = true)]
async fn a_return_that_comes_after_its_correction_is_taken_back() {
    let clock = clock();
    let store = Arc::new(InProcessLedgerStore::default());
    let ledger = start(store.clone(), Arc::clone(&clock)).await;
    ledger.report_use(at_most(1_000));
    after_refreshes(4).await;
    let mut returning = NodeEntry {
        node: NodeId::from_raw(7).unwrap(),
        allocation: 300,
        usage: usage(200, 0),
        expires_us: clock.now_us() + 30_000_000,
    };
    lose(&store, 300).await;
    let registered = store.update_entry(EntryUpdate::Register(returning)).await;
    assert!(registered.unwrap());
    assert_every_connection_counts_once(&*store).await;

    returning.allocation = 200;
    for returned in [false, true] {
        if returned {
            lose(&store, -100).await;
            assert_eq!(missing(&store).await, -100);
        }
        for _ in 0..5 {
            returning.expires_us += 1_000_000;
            let renewed = store.update_entry(EntryUpdate::Renew(returning)).await;
            assert!(renewed.unwrap());
            after_refreshes(1).await;
        }
        assert_every_connection_counts_once(&*store).await;
    }
}

/// Two nodes; the first holds 100 connections and is held at a renewal until the
/// second has swept its entry.
async fn swept_while_it_holds_connections(
    store: &Arc<InProcessLedgerStore>,
) -> (Arc<Link>, Ledger, Ledger) {
    let clock = clock();
    let link = Link::new(store);
    let first = start(link.clone(), Arc::clone(&clock)).await;
    let second = start(store.clone(), clock).await;
    first.report_use(NodeUse {
        most: 100,
        ..usage(100, 100)
    });
    second.report_use(at_most(50));
    after_refreshes(4).await;
    assert_eq!((allocation(&first), allocation(&second)), (100, 50));

    link.befall(Write::Entry, Fault::HeldBefore);
    link.until_held().await;
    after_refreshes(35).await;
    assert_eq!(only_entry(&**store).await.allocation, 50);
    assert_every_connection_counts_once(&**store).await;
    (link, first, second)
}

/// The second node corrects what the first took at its third look, so the later
/// tries find the count without it.
#[tokio::test(start_paused = true)]
async fn a_node_whose_entry_keeps_failing_takes_its_connections_once() {
    for failing in 1..=9 {
        let store = Arc::new(InProcessLedgerStore::default());
        let (link, first, second) = swept_while_it_holds_connections(&store).await;
        link.fail(&[Write::Entry]);
        link.go_on();
        for refresh in 0..failing {
            after_refreshes(1).await;
            let missing = missing(&store).await;
            assert!(
                (0..=100).contains(&missing),
                "{missing} missing after {refresh} of {failing}"
            );
        }

        link.fail(&[]);
        after_refreshes(1).await;
        assert_eq!((allocation(&first), allocation(&second)), (100, 50));
        assert_eq!(store.read().await.unwrap().entries().count(), 2);
        assert_every_connection_counts_once(&*store).await;
    }
}

/// The second node sweeps the entry too, and with it returns what the first took.
#[tokio::test(start_paused = true)]
async fn a_node_whose_unanswered_entry_was_swept_takes_its_connections_again() {
    let store = Arc::new(InProcessLedgerStore::default());
    let (link, first, second) = swept_while_it_holds_connections(&store).await;
    link.befall(Write::Entry, Fault::Unanswered);
    link.fail(&[Write::Entry]);
    link.go_on();
    after_refreshes(2).await;
    assert_eq!(store.read().await.unwrap().entries().count(), 2);
    assert_every_connection_counts_once(&*store).await;
    for refresh in 0..40 {
        after_refreshes(1).await;
        let missing = missing(&store).await;
        assert!((0..=100).contains(&missing), "{missing} after {refresh}");
    }
    assert_eq!(only_entry(&*store).await.allocation, 50);

    link.fail(&[]);
    after_refreshes(1).await;
    assert_eq!((allocation(&first), allocation(&second)), (100, 50));
    assert_every_connection_counts_once(&*store).await;
}

/// Its entry is written without an answer and later swept, which returns the 100
/// that the count then held for it. Shortly before, it had taken ten more.
#[tokio::test(start_paused = true)]
async fn a_node_that_took_more_while_its_entry_failed_takes_all_again_after_its_sweep() {
    let store = Arc::new(InProcessLedgerStore::default());
    let (link, first, second) = swept_while_it_holds_connections(&store).await;
    link.befall(Write::Entry, Fault::Unanswered);
    link.fail(&[Write::Entry]);
    link.go_on();
    after_refreshes(28).await;
    first.report_use(NodeUse {
        most: 110,
        ..usage(110, 110)
    });
    after_refreshes(1).await;
    assert_eq!(missing(&store).await, 10);
    after_refreshes(1).await;

    // The second node sweeps the entry just before the first writes its next.
    link.fail(&[]);
    after_refreshes(1).await;
    assert_eq!(allocation(&first), 110);
    assert_eq!(missing(&store).await, 10);
    after_refreshes(5).await;
    assert_eq!((allocation(&first), allocation(&second)), (110, 50));
    assert_every_connection_counts_once(&*store).await;
}

/// A new count item starts from the sum of the entries.
#[tokio::test(start_paused = true)]
async fn a_node_that_finds_no_count_to_register_in_records_what_it_holds() {
    let store = Arc::new(InProcessLedgerStore::default());
    let (link, first, second) = swept_while_it_holds_connections(&store).await;
    link.befall(Write::Allocation, Fault::HeldBefore);
    link.go_on();
    link.until_held().await;
    store.delete_count();
    link.go_on();
    sleep(Duration::from_millis(1)).await;
    assert_eq!(allocation(&first), 100);
    after_refreshes(2).await;
    assert_eq!((allocation(&first), allocation(&second)), (100, 50));
    assert_every_connection_counts_once(&*store).await;
}

/// Its first try to register fails, so the next refresh begins without an entry
/// and writes two: the one that registers it, after the stall, and a renewal.
#[tokio::test(start_paused = true)]
async fn an_entry_written_after_a_stall_stands_for_its_whole_time() {
    let clock = clock();
    let store = Arc::new(InProcessLedgerStore::default());
    let (link, first, second) = swept_while_it_holds_connections(&store).await;
    link.befall(Write::Allocation, Fault::Failed);
    link.go_on();
    sleep(Duration::from_millis(1)).await;
    link.befall(Write::Allocation, Fault::HeldAfter);
    link.until_held().await;
    after_refreshes(35).await;

    link.go_on();
    sleep(Duration::from_millis(1)).await;
    let now = clock.now_us();
    let snapshot = store.read().await.unwrap();
    assert_eq!(snapshot.entries().count(), 2);
    for entry in snapshot.entries() {
        assert!(entry.expires_us - now > 28_000_000, "{entry:?} at {now}");
    }
    after_refreshes(10).await;
    assert_eq!((allocation(&first), allocation(&second)), (100, 50));
    assert_every_connection_counts_once(&*store).await;
}

/// The store is out of one node's reach for longer than its entry stands. When it
/// answers again, the node's writes to the count fail for a while, as they can
/// while other nodes sweep.
#[tokio::test(start_paused = true)]
async fn a_node_without_an_entry_keeps_what_it_holds_and_never_has_more() {
    let clock = clock();
    let store = Arc::new(InProcessLedgerStore::default());
    let link = Link::new(&store);
    let first = start(link.clone(), Arc::clone(&clock)).await;
    let second = start(store.clone(), clock).await;
    let holds = |held| {
        first.report_use(NodeUse {
            most: 100,
            waiting: 5,
            ..usage(held, held)
        });
    };
    holds(60);
    second.report_use(at_most(50));
    after_refreshes(4).await;
    assert_eq!((allocation(&first), allocation(&second)), (100, 50));

    link.set_away(true);
    after_refreshes(35).await;
    assert_eq!(only_entry(&*store).await.allocation, 50);
    assert_eq!(allocation(&first), 100, "it doesn't know of the sweep");

    link.fail(COUNT_WRITES);
    link.set_away(false);
    for held in [60, 60, 58] {
        holds(held);
        after_refreshes(1).await;
        assert_eq!(allocation(&first), held);
        let refused = first.admit(Priority::Needed).await.unwrap_err();
        assert_eq!(refused.reason, Withheld::Full);
        assert_eq!(first.grow(10, true).await, 0);
    }

    link.fail(&[]);
    after_refreshes(1).await;
    assert_eq!(allocation(&first), 58);
    assert_every_connection_counts_once(&*store).await;
    after_refreshes(1).await;
    assert_eq!((allocation(&first), allocation(&second)), (100, 50));
    assert_every_connection_counts_once(&*store).await;
}

#[tokio::test(start_paused = true)]
async fn a_node_that_takes_long_to_register_again_ends_with_a_right_count() {
    let store = Arc::new(InProcessLedgerStore::default());
    let (link, first, second) = swept_while_it_holds_connections(&store).await;
    link.befall(Write::Allocation, Fault::HeldAfter);
    link.go_on();
    link.until_held().await;
    assert_eq!(missing(&store).await, 100);
    // Nothing in the store says that the node is there.
    after_refreshes(4).await;
    assert_every_connection_counts_once(&*store).await;

    link.go_on();
    sleep(Duration::from_millis(1)).await;
    assert_eq!(missing(&store).await, -100);
    after_refreshes(10).await;
    assert_eq!((allocation(&first), allocation(&second)), (100, 50));
    assert_every_connection_counts_once(&*store).await;
}

/// A node that renewed its entry only after a write to the count would lapse with
/// all the others, and the first to sweep them would find the connections they
/// hold unallocated.
#[tokio::test(start_paused = true)]
async fn no_entry_lapses_while_the_count_takes_no_writes() {
    no_entry_lapses_while(|link| link.fail(COUNT_WRITES)).await;
}

#[tokio::test(start_paused = true)]
async fn no_entry_lapses_while_writes_to_the_count_get_no_answer() {
    no_entry_lapses_while(|link| link.leave_unanswered(COUNT_WRITES)).await;
}

async fn no_entry_lapses_while(the_count_fails: impl Fn(&Link)) {
    let clock = clock();
    let store = Arc::new(InProcessLedgerStore::default());
    let mut nodes = Vec::new();
    for _ in 0..4 {
        let link = Link::new(&store);
        let ledger = start(link.clone(), Arc::clone(&clock)).await;
        ledger.report_use(at_most(100));
        nodes.push((link, ledger));
    }
    after_refreshes(6).await;
    for (link, ledger) in &nodes {
        assert_eq!(allocation(ledger), 100);
        the_count_fails(link);
    }
    let lapsed = async || {
        let now = clock.now_us();
        let snapshot = store.read().await.unwrap();
        assert_eq!(snapshot.entries().count(), 4);
        snapshot.entries().filter(|entry| entry.lapsed(now)).count()
    };

    // One node has connections to return, one wants more, and each of the others
    // has only the correction to write.
    nodes[0].1.report_use(at_most(10));
    nodes[1].1.report_use(at_most(300));
    lose(&store, 60).await;
    after_refreshes(40).await;
    assert_eq!(lapsed().await, 0);
    for (_, ledger) in &nodes {
        assert!(!ledger.view().borrow().reachable);
    }

    // One ends, and the others have its entry to sweep.
    drop(nodes.pop());
    after_refreshes(70).await;
    assert_eq!(lapsed().await, 1);

    for (link, _) in &nodes {
        link.fail(&[]);
    }
    // A refresh under way may first wait for a call or two that get no answer.
    after_refreshes(12).await;
    let allocations: Vec<_> = nodes.iter().map(|(_, ledger)| allocation(ledger)).collect();
    assert_eq!(allocations, [10, 300, 100]);
    assert_every_connection_counts_once(&*store).await;
}

/// The charge for what a node opened meanwhile fails at each refresh.
#[tokio::test(start_paused = true)]
async fn no_entry_lapses_while_the_rate_item_takes_no_writes() {
    let clock = clock();
    let store = Arc::new(InProcessLedgerStore::default());
    let link = Link::new(&store);
    let ledger = start(link.clone(), Arc::clone(&clock)).await;
    link.fail(&[Write::Rate]);
    let admission = ledger.admit(Priority::Needed).await.unwrap();
    admission.succeeded().await;
    after_refreshes(40).await;
    assert!(!ledger.view().borrow().reachable);
    assert!(!only_entry(&*store).await.lapsed(clock.now_us()));

    link.fail(&[]);
    after_refreshes(1).await;
    assert!(ledger.view().borrow().reachable);
    let rate = store.read_rate().await.unwrap();
    assert!(rate.get(RateField::Arrival) > clock.now_us() - 1_000_000);
}

/// The node opens a second connection while the charge for the first is on its
/// way.
#[tokio::test(start_paused = true)]
async fn an_outage_ends_only_once_every_connection_is_charged() {
    let clock = clock();
    let store = Arc::new(InProcessLedgerStore::default());
    let link = Link::new(&store);
    let ledger = start(link.clone(), Arc::clone(&clock)).await;
    let open = async || {
        let admission = ledger.admit(Priority::Needed).await.unwrap();
        admission.succeeded().await;
    };
    link.fail(&[Write::Rate]);
    open().await;
    link.fail(&[]);
    link.befall(Write::Rate, Fault::HeldBefore);
    link.until_held().await;
    open().await;
    link.go_on();
    sleep(Duration::from_millis(1)).await;
    assert!(!ledger.view().borrow().reachable);

    let first_charged = clock.now_us();
    after_refreshes(1).await;
    assert!(ledger.view().borrow().reachable);
    let rate = store.read_rate().await.unwrap();
    assert!(rate.get(RateField::Arrival) > first_charged + 500_000);
}

/// The first node of a hundred reads the store at each refresh, and then fails to
/// return connections to the count.
#[tokio::test(start_paused = true)]
async fn a_node_keeps_to_its_share_of_the_pace_while_only_the_count_fails() {
    let store = Arc::new(InProcessLedgerStore::default());
    for raw in 1..100 {
        let entry = NodeEntry {
            node: NodeId::from_raw(raw).unwrap(),
            allocation: 0,
            usage: usage(0, 0),
            expires_us: T0 + 3_600_000_000,
        };
        let registered = store.update_entry(EntryUpdate::Register(entry)).await;
        assert!(registered.unwrap());
    }
    let link = Link::new(&store);
    let ledger = start(link.clone(), clock()).await;
    after_refreshes(4).await;
    assert_eq!(allocation(&ledger), 90);
    link.fail(COUNT_WRITES);
    ledger.report_use(at_most(80));
    after_refreshes(2).await;
    assert!(!ledger.view().borrow().reachable);

    let next = async || loop {
        match ledger.admit(Priority::Needed).await {
            Ok(admission) => return admission,
            Err(refused) => sleep(refused.retry_in.max(Duration::from_millis(1))).await,
        }
    };
    let share = Pace::learned(0).share(100);
    let started = Instant::now();
    let mut opened = 0.0;
    while started.elapsed() < Duration::from_secs(20) {
        next().await.succeeded().await;
        opened += 1.0;
    }
    let most = f64::from(share.burst) + share.rate * started.elapsed().as_secs_f64();
    assert!(
        opened <= most + 1.0,
        "{opened} opened, for a share of {most}"
    );
    // The fleet has paid as it went, and not only when the count answers again.
    let rate = store.read_rate().await.unwrap();
    assert!(rate.has(RateField::Arrival));

    // The refresh within the pause reads a fleet without a refusal.
    next().await.refused(Refusal::Rate, 1).await;
    after_refreshes(1).await;
    assert!(next().await.is_probe());
}

/// Each refresh reads the store and then fails to write the count.
#[tokio::test(start_paused = true)]
async fn a_count_that_takes_no_writes_for_a_while_is_one_outage_in_the_log() {
    let logged = Warnings::default();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(logged.clone()));
    let store = Arc::new(InProcessLedgerStore::default());
    let link = Link::new(&store);
    let ledger = start(link.clone(), clock()).await;
    ledger.report_use(at_most(100));
    after_refreshes(4).await;

    for (outages, returned) in [(1, 10), (2, 5)] {
        link.fail(COUNT_WRITES);
        ledger.report_use(at_most(returned));
        after_refreshes(2).await;
        for _ in 0..3 {
            assert!(!ledger.view().borrow().reachable);
            let admission = ledger.admit(Priority::Refill).await.unwrap();
            admission.succeeded().await;
            after_refreshes(1).await;
        }
        assert_eq!(logged.at(Level::WARN).len(), outages, "{logged:?}");

        link.fail(&[]);
        after_refreshes(2).await;
        assert!(ledger.view().borrow().reachable);
        let ends: Vec<_> = logged
            .at(Level::INFO)
            .into_iter()
            .filter(|message| message.contains("answers again"))
            .collect();
        assert_eq!(ends.len(), outages, "{ends:?}");
        assert!(ends.iter().all(|end| end.contains("the 3 connections")));
        assert_eq!(logged.at(Level::WARN).len(), outages, "{logged:?}");
    }
}

/// The second node looks half a second after the first has written, and so sees
/// the first's entry lapse only at its 31st look.
#[tokio::test(start_paused = true)]
async fn a_node_that_records_its_allocation_just_before_its_sweep_leaves_the_count_right() {
    let clock = clock();
    let store = Arc::new(InProcessLedgerStore::default());
    let (stalled, other) = (Link::new(&store), Link::new(&store));
    let first = start(stalled.clone(), Arc::clone(&clock)).await;
    first.report_use(at_most(100));
    sleep(Duration::from_millis(500)).await;
    let second = start(other.clone(), clock).await;
    second.report_use(at_most(50));
    after_refreshes(4).await;
    sleep(Duration::from_millis(500)).await;
    assert_eq!((allocation(&first), allocation(&second)), (100, 50));
    assert_every_connection_counts_once(&*store).await;

    stalled.befall(Write::Allocation, Fault::HeldAfter);
    other.befall(Write::Sweep, Fault::HeldBefore);
    first.report_use(at_most(590));
    let growing = first.clone();
    let grown = tokio::spawn(async move { growing.grow(490, true).await });
    stalled.until_held().await;
    after_refreshes(30).await;
    other.until_held().await;
    stalled.go_on();
    assert_eq!(grown.await.unwrap(), 490);
    assert_every_connection_counts_once(&*store).await;

    other.go_on();
    sleep(Duration::from_millis(1)).await;
    assert_every_connection_counts_once(&*store).await;
}

#[tokio::test(start_paused = true)]
async fn a_fleet_that_moves_connections_all_the_time_gets_lost_ones_back_within_a_lapse() {
    let clock = clock();
    let store = Arc::new(InProcessLedgerStore::default());
    let ledger = start(store.clone(), Arc::clone(&clock)).await;
    ledger.report_use(at_most(1_000));
    after_refreshes(3).await;
    let mut other = NodeEntry {
        node: NodeId::from_raw(7).unwrap(),
        allocation: 0,
        usage: usage(0, 0),
        expires_us: clock.now_us(),
    };
    assert!(
        store
            .update_entry(EntryUpdate::Register(other))
            .await
            .unwrap()
    );
    lose(&store, 60).await;
    for _ in 0..32 {
        other.allocation += 1;
        other.expires_us = clock.now_us() + 30_000_000;
        lose(&store, 1).await;
        assert!(store.update_entry(EntryUpdate::Renew(other)).await.unwrap());
        after_refreshes(1).await;
    }
    assert_every_connection_counts_once(&*store).await;
}

/// A fleet of real nodes whose calls cross, under a demand that changes all the
/// time.
struct Churn {
    store: Arc<InProcessLedgerStore>,
    clock: Arc<dyn WallClock>,
    random: StdRng,
    nodes: Vec<(Arc<Link>, Ledger)>,
}

impl Churn {
    async fn new(seed: u64, nodes: u32) -> Self {
        let mut churn = Self {
            store: Arc::new(InProcessLedgerStore::default()),
            clock: clock(),
            random: StdRng::seed_from_u64(seed),
            nodes: Vec::new(),
        };
        for _ in 0..nodes {
            churn.join().await;
        }
        churn
    }

    /// What the corrections of the nodes that are here have added up to.
    fn corrected(&self) -> i64 {
        self.nodes
            .iter()
            .map(|(link, _)| link.corrected.load(Ordering::Acquire))
            .sum()
    }

    async fn join(&mut self) {
        let link = Link::slow(&self.store, self.random.r#gen());
        let ledger = start(link.clone(), Arc::clone(&self.clock)).await;
        self.nodes.push((link, ledger));
    }

    /// Another use for one node, which makes one and a half a second for each.
    async fn step(&mut self) {
        let pause = self.random.gen_range(80_000..1_200_000) / self.nodes.len() as u64;
        sleep(Duration::from_micros(pause)).await;
        let node = self.random.gen_range(0..self.nodes.len());
        let ledger = &self.nodes[node].1;
        let held = allocation(ledger);
        let in_use = self.random.gen_range(0..=held);
        let waiting = if self.random.r#gen() { 0 } else { 40 };
        ledger.report_use(NodeUse {
            held,
            in_use: if waiting > 0 { held } else { in_use },
            waiting,
            peak: in_use,
            most: if self.random.gen_ratio(1, 3) {
                self.random.gen_range(50..3_000)
            } else {
                u32::MAX
            },
        });
        if waiting > 0 {
            let ledger = ledger.clone();
            tokio::spawn(async move { ledger.grow(waiting, true).await });
        }
    }

    /// One node stops, by itself or killed, and another starts.
    async fn replace(&mut self, killed: bool) {
        let node = self.random.gen_range(0..self.nodes.len());
        let (_, ledger) = self.nodes.swap_remove(node);
        if !killed {
            assert!(ledger.leave().await.unwrap());
        }
        drop(ledger);
        self.join().await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_fleet_without_faults_is_never_corrected() {
    for seed in 0..12 {
        let mut churn = Churn::new(seed, 4).await;
        let created = count(&churn.store, CountField::CeilingAt).await;
        for step in 0..1_200 {
            churn.step().await;
            if step % 100 == 99 {
                churn.replace(false).await;
            }
        }
        let after = count(&churn.store, CountField::CeilingAt).await;
        assert_eq!(after, created, "seed {seed}");
        for (_, ledger) in &churn.nodes {
            ledger.report_use(usage(0, 0));
        }
        after_refreshes(6).await;
        assert_every_connection_counts_once(&*churn.store).await;
    }
}

/// Moves under way hide connections that are counted twice, the more nodes the
/// more often.
#[tokio::test(start_paused = true)]
async fn a_busy_fleet_takes_connections_counted_twice_back_within_a_minute() {
    for nodes in [3, 20] {
        for seed in 0..10 {
            let mut churn = Churn::new(seed, nodes).await;
            for _ in 0..200 {
                churn.step().await;
            }
            assert_eq!(churn.corrected(), 0);
            lose(&churn.store, -50).await;
            let doubled = Instant::now();
            while churn.corrected() != -50 {
                churn.step().await;
                let took = doubled.elapsed();
                assert!(took.as_secs() < 60, "{nodes} nodes, seed {seed}");
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_fleet_with_every_kind_of_fault_ends_with_a_right_count() {
    let mut wrong = 0;
    for seed in 0..40 {
        let mut churn = Churn::new(seed, 4).await;
        for step in 0..400 {
            for (link, _) in &churn.nodes {
                link.losing.store(true, Ordering::Release);
            }
            churn.step().await;
            match step {
                100 | 300 => churn.replace(true).await,
                200 => churn.store.delete_count(),
                _ => {}
            }
        }
        for (link, ledger) in &churn.nodes {
            link.losing.store(false, Ordering::Release);
            ledger.report_use(usage(0, 0));
        }
        wrong += u32::from(missing(&churn.store).await != 0);

        // The entry of the node killed last lapses first.
        after_refreshes(70).await;
        assert_every_connection_counts_once(&*churn.store).await;
        let snapshot = churn.store.read().await.unwrap();
        assert_eq!(snapshot.entries().count(), churn.nodes.len());
        let allocated: u32 = churn.nodes.iter().map(|(_, node)| allocation(node)).sum();
        assert_eq!(allocated, 9_000, "seed {seed}");
        assert_eq!(snapshot.count.get(CountField::Unallocated), 0);
    }
    assert!(wrong > 10, "only {wrong} runs ended with a wrong count");
}
