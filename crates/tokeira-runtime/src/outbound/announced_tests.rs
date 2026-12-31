//! Work that a commit names is tried at once, with no more places than its share, and
//! never before a wait that a failure set has ended.

use tokeira_kernel::{HistoryEvent, HistoryEventKind, OperationIncarnation};
use tokeira_types::{NamespaceId, TransitionSeq, execution_home_bundle};

use super::*;
use crate::outbound::announced::{ANNOUNCED_SLOTS, added_by};

const HOMES: u32 = 32;

const KINDS: [OperationKind; 4] = [
    OperationKind::ChildStart,
    OperationKind::ChildRelease,
    OperationKind::ExternalSignal,
    OperationKind::ExternalCancel,
];

const INTENTS: [IntentKind; 5] = [
    IntentKind::ParentClose,
    IntentKind::ChildResult,
    IntentKind::Successor,
    IntentKind::ChildRelease,
    IntentKind::CloseBatch,
];

/// Records each attempt. It fails the keys in `fails`, and keeps the others of the runs
/// in `holds` until `release`.
#[derive(Default)]
struct Tries {
    announced: Arc<Announced>,
    tried: Mutex<Vec<(Key, ShardId, Instant)>>,
    fails: Mutex<BTreeSet<Key>>,
    holds: Mutex<BTreeSet<RunKey>>,
    release: tokio::sync::Notify,
    under_way: Mutex<BTreeMap<ShardId, usize>>,
}

impl Tries {
    fn count(&self, key: Key) -> usize {
        let tried = self.tried.lock().unwrap();
        tried.iter().filter(|(tried, ..)| *tried == key).count()
    }
}

#[async_trait]
impl Executor for Tries {
    fn announced(&self) -> Option<&Arc<Announced>> {
        Some(&self.announced)
    }

    fn operation_kinds(&self) -> &'static [OperationKind] {
        &KINDS
    }

    fn accepts_intent(&self, _: IntentKind) -> bool {
        true
    }

    async fn deliver(&self, work: Work, _: Attempt) -> Result<()> {
        let (key, home) = (work.key(), work.home());
        self.tried.lock().unwrap().push((key, home, Instant::now()));
        let run = match &work {
            Work::Operation(row) => row.incarnation.key.source_run,
            Work::Intent(row) => row.key.source_run,
            Work::Publication(token) => token.target_run,
        };
        let holds = self.holds.lock().unwrap().contains(&run);
        if holds {
            *self.under_way.lock().unwrap().entry(home).or_default() += 1;
            self.release.notified().await;
            *self.under_way.lock().unwrap().get_mut(&home).unwrap() -= 1;
        }
        anyhow::ensure!(!self.fails.lock().unwrap().contains(&key), "injected");
        Ok(())
    }
}

fn owner_of(homes: u32) -> Arc<RwLock<ShardOwner>> {
    let mut owner = ShardOwner::new(homes);
    for home in (0..homes).map(ShardId) {
        owner.record_acquired(home, ShardEpoch(1));
        owner.mark_active(home);
    }
    Arc::new(RwLock::new(owner))
}

fn run_of(home: ShardId) -> RunKey {
    RunKey(uuid::Uuid::from_u128(1_000 + u128::from(home.0)))
}

pub(super) fn operation(home: ShardId, kind: OperationKind, event: i64, clock: &dyn Clock) -> Work {
    Work::Operation(OperationRow {
        incarnation: OperationIncarnation {
            key: OperationKey {
                source_run: run_of(home),
                kind,
                initiating_event: event,
            },
            requested_event: 0,
            attempt: 0,
        },
        source_home: home,
        due_at: clock.now(),
        target: None,
    })
}

fn intent(home: ShardId, kind: IntentKind, clock: &dyn Clock) -> Work {
    Work::Intent(IntentDescriptor {
        key: IntentKey {
            source_run: run_of(home),
            close_seq: TransitionSeq(7),
            kind,
            ordinal: 0,
        },
        source_home: home,
        created_at: clock.now(),
    })
}

struct Driver {
    executor: Arc<Tries>,
    owner: Arc<RwLock<ShardOwner>>,
    cancel: CancellationToken,
    worker: tokio::task::JoinHandle<()>,
}

impl Driver {
    /// Start one over `repo`, and wait until it stands between two ticks.
    async fn start(repo: Arc<InMemoryStore>, homes: u32, clock: Arc<dyn Clock>) -> Self {
        let executor = Arc::new(Tries::default());
        let owner = owner_of(homes);
        let cancel = CancellationToken::new();
        let worker = tokio::spawn(run(
            repo,
            executor.clone(),
            owner.clone(),
            cancel.clone(),
            clock,
        ));
        tokio::time::sleep(TICK / 2).await;
        Self {
            executor,
            owner,
            cancel,
            worker,
        }
    }

    async fn stop(self) {
        self.cancel.cancel();
        self.worker.await.unwrap();
    }
}

/// The paused clock moves only when every task waits, so nothing that can happen without
/// waiting is left after this.
async fn settle() {
    tokio::time::sleep(Duration::from_millis(1)).await;
}

fn empty(homes: u32, clock: Arc<dyn Clock>) -> Arc<InMemoryStore> {
    Arc::new(InMemoryStore::with_shard_count(homes).with_clock(clock))
}

#[test]
fn every_kind_is_tried_on_every_home_without_a_tick() {
    runtime().block_on(async {
        let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
        // The store is empty, so only the announcement can lead to an attempt.
        let driver = Driver::start(empty(HOMES, clock.clone()), HOMES, clock.clone()).await;
        let work: Vec<_> = (0..HOMES)
            .map(ShardId)
            .flat_map(|home| {
                let clock = clock.as_ref();
                KINDS
                    .map(|kind| operation(home, kind, 5, clock))
                    .into_iter()
                    .chain(INTENTS.map(|kind| intent(home, kind, clock)))
            })
            .collect();
        let expected: BTreeSet<_> = work.iter().map(Work::key).collect();
        let began = Instant::now();
        driver.executor.announced.add(work);
        settle().await;
        let tried = std::mem::take(&mut *driver.executor.tried.lock().unwrap());
        assert_eq!(tried.len(), expected.len(), "each piece is tried once");
        assert_eq!(
            tried.iter().map(|(key, ..)| *key).collect::<BTreeSet<_>>(),
            expected
        );
        assert!(tried.iter().all(|(.., at)| *at == began), "no time passes");
        driver.stop().await;
    });
}

#[test]
fn announced_work_leaves_places_for_the_round() {
    runtime().block_on(async {
        let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
        let driver = Driver::start(empty(HOMES, clock.clone()), HOMES, clock.clone()).await;
        let homes = || (0..HOMES).map(ShardId);
        driver
            .executor
            .holds
            .lock()
            .unwrap()
            .extend(homes().map(run_of));
        let work = homes().flat_map(|home| {
            (1..=8).map({
                let clock = &clock;
                move |event| operation(home, OperationKind::ExternalSignal, event, clock.as_ref())
            })
        });
        driver.executor.announced.add(work.collect());
        settle().await;
        let under_way = driver.executor.under_way.lock().unwrap().clone();
        assert_eq!(under_way.values().sum::<usize>(), EARLY_IN_FLIGHT);
        assert!(
            under_way.values().all(|count| *count == 1),
            "each home has its turn"
        );
        // Each end makes room for another piece at once.
        driver.executor.holds.lock().unwrap().clear();
        driver.executor.release.notify_waiters();
        settle().await;
        assert_eq!(
            driver.executor.tried.lock().unwrap().len(),
            8 * HOMES as usize
        );
        driver.stop().await;

        // One home, and rows in its store that no commit named.
        let (repo, state) = fixture(4, clock.clone()).await;
        let driver = Driver::start(repo, 1, clock.clone()).await;
        let executor = driver.executor.clone();
        executor.tried.lock().unwrap().clear();
        executor.holds.lock().unwrap().insert(run_of(ShardId(0)));
        let work = (1..=100).map(|event| {
            operation(
                ShardId(0),
                OperationKind::ExternalSignal,
                event,
                clock.as_ref(),
            )
        });
        executor.announced.add(work.collect());
        settle().await;
        assert_eq!(executor.tried.lock().unwrap().len(), EARLY_PER_HOME);
        tokio::time::sleep(Duration::from_secs(5)).await;
        for row in tokeira_storage::derive_operations(&state, ShardId(0)).unwrap() {
            let key = Key::of_operation(&row);
            assert!(executor.count(key) > 0, "the round tries {key:?} meanwhile");
        }
        driver.stop().await;
    });
}

/// Names more work each time the driver asks for some, and waits there until every attempt
/// is over. So the driver finds one that has ended whenever it looks, as with commits that
/// keep coming and attempts that take less time than a turn of its loop.
///
/// It goes on until the driver has delivered the Nexus call, which nobody names, or until
/// it is clear that the driver never will.
struct Flood {
    announced: Arc<Announced>,
    named: AtomicUsize,
    cancel: CancellationToken,
    delivered: std::sync::atomic::AtomicBool,
    began: Instant,
}

const FLOODED: u32 = 4;

#[async_trait]
impl Executor for Flood {
    fn announced(&self) -> Option<&Arc<Announced>> {
        if self.began.elapsed() > Duration::from_secs(10) {
            self.cancel.cancel();
        }
        if !self.cancel.is_cancelled() {
            let event = self.named.fetch_add(1, Ordering::Relaxed);
            let event = i64::try_from(event).unwrap();
            let signal = |home| {
                let kind = OperationKind::ExternalSignal;
                operation(ShardId(home), kind, event, &TestClock::new())
            };
            self.announced.add((0..FLOODED).map(signal).collect());
            // The driver doesn't run as a task, so only attempts count here. One that is
            // over has told the driver so.
            let tasks = tokio::runtime::Handle::current().metrics();
            while tasks.num_alive_tasks() > 0 {
                std::thread::yield_now();
            }
        }
        Some(&self.announced)
    }

    fn operation_kinds(&self) -> &'static [OperationKind] {
        &[OperationKind::ExternalSignal, OperationKind::NexusStart]
    }

    fn accepts_intent(&self, _: IntentKind) -> bool {
        true
    }

    async fn deliver(&self, work: Work, _: Attempt) -> Result<()> {
        if work.stream().1 == StreamKind::Operation(OperationKind::NexusStart) {
            self.delivered
                .store(!self.cancel.is_cancelled(), Ordering::SeqCst);
            self.cancel.cancel();
        }
        Ok(())
    }
}

/// Whether a Nexus call of `home` goes out while the flood lasts, if it is due `after` the
/// start and the round has a tick every `interval`.
fn gets_through(home: ShardId, homes: u32, after: Duration, interval: Duration) -> bool {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let clock = tokeira_clock::system_clock();
        let store = InMemoryStore::with_shard_count(homes).with_clock(clock.clone());
        let mut start = start_on_home(home, homes, clock.now());
        let call = deadline_operation(clock.now() + after);
        let calls = &mut start.next_state.pending_nexus_operations;
        calls.insert(call.operation_id.clone(), call);
        let run = start.next_state.run_key;
        let done = store
            .commit_transition(run, start, WriteFence::Unfenced)
            .await;
        assert!(matches!(done.unwrap(), CommitResult::Applied { .. }));
        let flood = Arc::new(Flood {
            announced: Arc::default(),
            named: AtomicUsize::new(1),
            cancel: CancellationToken::new(),
            delivered: Default::default(),
            began: Instant::now(),
        });
        let cancel = flood.cancel.clone();
        let owner = owner_of(homes);
        run_with_interval(
            Arc::new(store),
            flood.clone(),
            owner,
            cancel,
            clock,
            interval,
        )
        .await;
        assert!(flood.named.load(Ordering::Relaxed) > MAX_IN_FLIGHT);
        flood.delivered.load(Ordering::SeqCst)
    })
}

#[test]
fn quick_attempts_without_end_leave_the_other_work_its_turn() {
    // The round gets there with its eighth tick.
    let last = ShardId(HOMES - 1);
    let tick = Duration::from_millis(1);
    let round = gets_through(last, HOMES, Duration::ZERO, tick);
    // The first tick finds the call before its time. No other tick comes, so it needs the
    // timer of its own.
    let (home, never) = (ShardId(0), Duration::from_secs(3_600));
    let soon = Duration::from_millis(200);
    let retry = gets_through(home, FLOODED, soon, never);
    assert_eq!((round, retry), (true, true), "the round, and a retry");
}

#[test]
fn a_full_list_and_a_lost_hint_leave_the_work_to_the_round() {
    runtime().block_on(async {
        let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
        let (repo, state) = fixture(20, clock.clone()).await;
        let rows = tokeira_storage::derive_operations(&state, ShardId(0)).unwrap();
        let executor = Arc::new(Tries::default());
        let others = (1..=ANNOUNCED_SLOTS).map(|event| {
            let event = i64::try_from(event).unwrap();
            operation(
                ShardId(0),
                OperationKind::ExternalSignal,
                event,
                clock.as_ref(),
            )
        });
        executor.announced.add(others.collect());
        executor
            .announced
            .add(rows.iter().cloned().map(Work::Operation).collect());
        assert_eq!(executor.announced.len(), ANNOUNCED_SLOTS);

        let cancel = CancellationToken::new();
        let worker = tokio::spawn(run(
            repo,
            executor.clone(),
            owner_of(1),
            cancel.clone(),
            clock,
        ));
        // Six streams, twenty rows in two of them, and eight rows in each visit.
        tokio::time::sleep(TICK * 8).await;
        for row in &rows {
            assert!(executor.count(Key::of_operation(row)) > 0, "{row:?}");
        }
        assert_eq!(executor.announced.len(), 0);
        cancel.cancel();
        worker.await.unwrap();
    });
}

#[test]
fn announced_work_waits_after_a_failure_and_not_after_a_success() {
    runtime().block_on(async {
        let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
        let (repo, state) = fixture(1, clock.clone()).await;
        let driver = Driver::start(repo, 1, clock).await;
        let executor = driver.executor.clone();
        let rows = tokeira_storage::derive_operations(&state, ShardId(0)).unwrap();
        let [signal, cancel] = rows.as_slice() else {
            panic!("a signal and a cancellation");
        };
        let (failing, settled) = (Key::of_operation(signal), Key::of_operation(cancel));
        let announce = || {
            let work = rows.iter().cloned().map(Work::Operation).collect();
            executor.announced.add(work);
        };
        // The round has tried both at the start. From here on one of them fails.
        assert_eq!((executor.count(failing), executor.count(settled)), (1, 1));
        executor.fails.lock().unwrap().insert(failing);
        announce();
        settle().await;
        assert_eq!((executor.count(failing), executor.count(settled)), (2, 2));
        announce();
        settle().await;
        assert_eq!((executor.count(failing), executor.count(settled)), (2, 3));
        assert_eq!(executor.announced.len(), 0, "nothing stays behind");
        // The end of the wait brings it back, as before.
        tokio::time::sleep(Duration::from_secs(4)).await;
        assert!(executor.count(failing) > 2);
        driver.stop().await;
    });
}

#[test]
fn a_piece_named_during_its_attempt_is_tried_after_it() {
    runtime().block_on(async {
        let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
        let driver = Driver::start(empty(1, clock.clone()), 1, clock.clone()).await;
        let executor = driver.executor.clone();
        let release = || operation(ShardId(0), OperationKind::ChildRelease, 5, clock.as_ref());
        executor.holds.lock().unwrap().insert(run_of(ShardId(0)));
        executor.announced.add(vec![release()]);
        settle().await;
        executor.announced.add(vec![release()]);
        settle().await;
        assert_eq!(executor.count(release().key()), 1);
        assert_eq!(executor.announced.len(), 1);
        executor.release.notify_waiters();
        settle().await;
        assert_eq!(executor.count(release().key()), 2);
        assert_eq!(executor.announced.len(), 0);
        driver.stop().await;
    });
}

#[test]
fn work_of_a_home_that_left_is_forgotten() {
    runtime().block_on(async {
        let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
        let driver = Driver::start(empty(HOMES, clock.clone()), HOMES, clock.clone()).await;
        driver.owner.write().unwrap().mark_draining(ShardId(5));
        let work = |home| operation(ShardId(home), OperationKind::ChildStart, 5, clock.as_ref());
        driver
            .executor
            .announced
            .add(vec![work(5), work(5), work(6)]);
        settle().await;
        let tried = std::mem::take(&mut *driver.executor.tried.lock().unwrap());
        assert_eq!(
            tried.iter().map(|(_, home, _)| *home).collect::<Vec<_>>(),
            [ShardId(6)]
        );
        assert_eq!(driver.executor.announced.len(), 0);
        driver.stop().await;
    });
}

fn any_intent() -> impl Strategy<Value = IntentKey> {
    let ordinal = prop_oneof![Just(0), Just(1), Just(u32::MAX), any::<u32>()];
    (1u64..4, 0usize..INTENTS.len(), ordinal).prop_map(|(seq, kind, ordinal)| IntentKey {
        source_run: run_of(ShardId(0)),
        close_seq: TransitionSeq(seq),
        kind: INTENTS[kind],
        ordinal,
    })
}

proptest! {
    // A targeted look that begins there finds the row itself first, whatever else the run owes.
    #[test]
    fn no_intent_lies_between_a_row_and_the_key_before_it(id in any_intent(), other in any_intent()) {
        let PageStart::Intent(Some(before)) = PageStart::just_before_intent(id) else {
            panic!("an intent's page begins after an intent");
        };
        prop_assert!(before < id);
        prop_assert!(other <= before || other >= id);
    }
}

/// A transition that writes `events`, numbered from `first`.
fn transition(state: tokeira_kernel::WorkflowState, first: i64, events: usize) -> Transition {
    let kind = HistoryEventKind::WorkflowExecutionTerminated {
        reason: "ended by the test".into(),
        details: None,
        identity: "test".into(),
        links: Vec::new(),
    };
    let history_events = (first..).take(events).map(|event_id| HistoryEvent {
        event_id,
        happened_at: state.started_at,
        kind: kind.clone(),
        event_group_markers: Vec::new(),
        user_metadata: None,
    });
    Transition {
        expected_seq: state.transition_seq,
        history_events: history_events.collect(),
        next_state: state,
        event_principals: Default::default(),
        request_dedupe_ops: Default::default(),
        activity_ops: Default::default(),
        timer_ops: Default::default(),
        dispatch_ops: Default::default(),
        events_numbered_at_close: 0,
        workflow_task_heartbeat_timed_out: false,
        growth_limits: None,
        current_run_seen: None,
    }
}

#[test]
fn only_new_work_between_this_nodes_homes_is_named() {
    let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
    let (_, state) = runtime().block_on(fixture(3, clock));
    let home = |namespace: NamespaceId, workflow: &WorkflowId| {
        execution_home_bundle(namespace.0.as_bytes(), workflow.0.as_bytes(), HOMES)
    };
    let source = home(state.namespace_id, &state.workflow_id);
    let owner = owner_of(HOMES);
    let events = |work: Vec<Work>| -> BTreeSet<_> {
        work.iter()
            .map(|work| match work {
                Work::Operation(row) => row.incarnation.key.initiating_event,
                other => panic!("{other:?} of an open run"),
            })
            .collect()
    };
    let named = |state: &tokeira_kernel::WorkflowState, first, count| {
        let transition = transition(state.clone(), first, count);
        events(added_by(None, &transition, None, source, &owner))
    };
    assert_eq!(named(&state, 100, 3), [100, 101, 102].into());
    assert_eq!(named(&state, 102, 1), [102].into(), "the others are older");
    assert_eq!(named(&state, 103, 1), [].into());
    assert_eq!(named(&state, 100, 0), [].into(), "no event, no new work");

    // The home of the last target is on another node, or its node isn't known.
    let away = home(state.namespace_id, &WorkflowId("target-102".into()));
    owner.write().unwrap().mark_draining(away);
    assert!(!named(&state, 100, 3).contains(&102));
}
