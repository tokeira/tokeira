//! Work that waited for a shard goes out as soon as the shard has moved.
//!
//! The clock is Tokio's paused one, so every time here is exact.

use super::*;

const KINDS: &[OperationKind] = &[OperationKind::ExternalSignal];

/// Three shards that receive work.
const A: ShardId = ShardId(101);
const B: ShardId = ShardId(102);
const C: ShardId = ShardId(103);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Try {
    home: ShardId,
    event: i64,
    began: Instant,
}

/// Delivers signals to shards of which some refuse all work.
struct Peers {
    unmoved: Option<UnmovedShards>,
    receiver: fn(&OperationRow) -> ShardId,
    refusing: Mutex<BTreeSet<ShardId>>,
    /// What fails is of the sending shard itself, and the error names no other.
    own_failure: AtomicBool,
    /// How long an answer takes.
    latency: Mutex<Duration>,
    tries: tokio::sync::mpsc::UnboundedSender<Try>,
    active: AtomicUsize,
    peak: AtomicUsize,
    taken: Mutex<BTreeSet<(ShardId, i64)>>,
}

#[async_trait]
impl Executor for Peers {
    fn unmoved_shards(&self) -> Option<&UnmovedShards> {
        self.unmoved.as_ref()
    }
    fn operation_kinds(&self) -> &'static [OperationKind] {
        KINDS
    }
    fn accepts_intent(&self, _: IntentKind) -> bool {
        false
    }
    async fn deliver(&self, work: Work, _: Attempt) -> Result<()> {
        let Work::Operation(row) = work else {
            panic!("the store has operations only");
        };
        let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        let _active = Active(&self.active);
        self.peak.fetch_max(active, Ordering::SeqCst);
        let piece = (row.source_home, row.incarnation.key.initiating_event);
        let _ = self.tries.send(Try {
            home: piece.0,
            event: piece.1,
            began: Instant::now(),
        });
        // Which owner takes it is decided when the attempt begins.
        let shard = (self.receiver)(&row);
        let refused = self.refusing.lock().unwrap().contains(&shard);
        let latency = *self.latency.lock().unwrap();
        tokio::time::sleep(latency).await;
        if refused {
            let error = NotShardOwner::local(shard, ShardEpoch::ZERO);
            return Err(if self.own_failure.load(Ordering::SeqCst) {
                error.into()
            } else {
                WaitsForShard(shard).after(error)
            });
        }
        self.taken.lock().unwrap().insert(piece);
        Ok(())
    }
}

/// A running driver, and the tries that it makes.
struct Running {
    peers: Arc<Peers>,
    unmoved: UnmovedShards,
    tries: tokio::sync::mpsc::UnboundedReceiver<Try>,
    _stop: tokio_util::sync::DropGuard,
}

impl Running {
    async fn next(&mut self) -> Try {
        self.tries.recv().await.expect("the driver runs")
    }

    /// The next time that this piece is tried.
    async fn next_of(&mut self, event: i64) -> Instant {
        loop {
            let tried = self.next().await;
            if tried.event == event {
                return tried.began;
            }
        }
    }

    /// Let `event` fail six times. It then waits for 64 seconds.
    async fn six_failures(&mut self, event: i64) -> Instant {
        let mut last = Instant::now();
        for _ in 0..6 {
            last = self.next_of(event).await;
        }
        settle().await;
        last
    }

    fn moves(&self, shard: ShardId) {
        self.peers.refusing.lock().unwrap().remove(&shard);
    }
}

/// Let every task do what it can do at this moment.
async fn settle() {
    for _ in 0..64 {
        tokio::task::yield_now().await;
    }
}

fn set(shards: impl IntoIterator<Item = ShardId>) -> Option<BTreeSet<ShardId>> {
    Some(shards.into_iter().collect())
}

fn peers(
    receiver: fn(&OperationRow) -> ShardId,
    refusing: impl IntoIterator<Item = ShardId>,
) -> (Peers, tokio::sync::mpsc::UnboundedReceiver<Try>) {
    let (tries, tried) = tokio::sync::mpsc::unbounded_channel();
    let peers = Peers {
        unmoved: Some(UnmovedShards::default()),
        receiver,
        refusing: Mutex::new(refusing.into_iter().collect()),
        own_failure: AtomicBool::new(false),
        latency: Mutex::default(),
        tries,
        active: AtomicUsize::new(0),
        peak: AtomicUsize::new(0),
        taken: Mutex::default(),
    };
    (peers, tried)
}

fn start<R: RunRepository + 'static>(
    repo: Arc<R>,
    owner: Arc<RwLock<ShardOwner>>,
    clock: Arc<dyn Clock>,
    (peers, tries): (Peers, tokio::sync::mpsc::UnboundedReceiver<Try>),
) -> Running {
    let stop = CancellationToken::new();
    let peers = Arc::new(peers);
    tokio::spawn(run(repo, peers.clone(), owner, stop.clone(), clock));
    Running {
        unmoved: peers.unmoved.clone().unwrap_or_default(),
        peers,
        tries,
        _stop: stop.drop_guard(),
    }
}

/// One sending shard with `count` signals for `receiver`, from event 100 on.
async fn one_sender(
    count: i64,
    peers: (Peers, tokio::sync::mpsc::UnboundedReceiver<Try>),
) -> Running {
    let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
    let (repo, _) = fixture(count, clock.clone()).await;
    start(repo, owner(), clock, peers)
}

/// Shards from 0 on, each with a run that has `each` signals, from event 100 on.
async fn many_senders(
    homes: u32,
    each: i64,
    peers: (Peers, tokio::sync::mpsc::UnboundedReceiver<Try>),
) -> Running {
    let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
    let repo = Arc::new(InMemoryStore::with_shard_count(homes).with_clock(clock.clone()));
    let mut ownership = ShardOwner::new(homes);
    for home in (0..homes).map(ShardId) {
        let mut transition = start_on_home(home, homes, clock.now());
        for event in 100..100 + each {
            insert(&mut transition.next_state, event);
        }
        let run = transition.next_state.run_key;
        repo.commit_transition(run, transition, WriteFence::Unfenced)
            .await
            .unwrap();
        ownership.record_acquired(home, ShardEpoch(1));
        ownership.mark_active(home);
    }
    start(repo, Arc::new(RwLock::new(ownership)), clock, peers)
}

/// Event 100 is for A, 101 for B and 102 for C.
fn one_each(row: &OperationRow) -> ShardId {
    [A, B, C][usize::try_from(row.incarnation.key.initiating_event - 100).unwrap()]
}

#[tokio::test(start_paused = true)]
async fn work_for_a_moved_shard_is_tried_within_five_seconds() {
    let mut driver = one_sender(1, peers(|_| A, [A])).await;
    driver.unmoved.set(set([A, B]));
    driver.six_failures(100).await;

    // The view that shows the move can be four seconds old: two until it is
    // read, and two for the read.
    let moved = Instant::now();
    driver.moves(A);
    tokio::time::advance(Duration::from_secs(4)).await;
    assert!(driver.tries.try_recv().is_err(), "it would wait for 64 s");
    driver.unmoved.set(set([B]));
    let tried = driver.next().await.began - moved;
    // This sending shard comes first in the spread, and others up to all of it
    // later.
    let latest = tried + RELEASE_SPREAD;
    assert!(latest <= Duration::from_secs(5), "{latest:?}");
    settle().await;
    assert_eq!(driver.peers.taken.lock().unwrap().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn work_for_a_shard_that_has_not_moved_keeps_its_delay() {
    let mut driver = one_sender(1, peers(|_| A, [A, B])).await;
    driver.unmoved.set(set([A, B]));
    let last = driver.six_failures(100).await;
    driver.moves(B);
    driver.unmoved.set(set([A]));
    let waited = driver.next().await.began - last;
    assert_eq!(waited.as_secs(), 64);
}

#[tokio::test(start_paused = true)]
async fn each_shard_releases_its_own_work() {
    let mut driver = one_sender(3, peers(one_each, [A, B, C])).await;
    let mut left = BTreeSet::from([A, B, C]);
    driver.unmoved.set(Some(left.clone()));
    driver.six_failures(102).await;
    while driver.tries.try_recv().is_ok() {}
    for (event, shard) in [(101, B), (102, C), (100, A)] {
        driver.moves(shard);
        left.remove(&shard);
        let released = Instant::now();
        driver.unmoved.set(Some(left.clone()));
        let tried = driver.next().await;
        assert_eq!(tried.event, event, "only the work for {shard:?}");
        assert!(tried.began - released <= RELEASE_SPREAD);
        settle().await;
        assert!(
            driver
                .peers
                .taken
                .lock()
                .unwrap()
                .contains(&(tried.home, event))
        );
        // It is done. The store would forget it, but this one offers it again.
        assert!(driver.tries.try_recv().is_err());
    }
}

/// The attempt still met the older owner, but its failure arrives when the
/// driver knows of the move. An error of the sending shard can take the place of
/// the refusal.
#[tokio::test(start_paused = true)]
async fn a_failure_that_arrives_after_the_release_waits_no_minute() {
    for own_failure in [false, true] {
        let mut driver = one_sender(1, peers(|_| A, [A])).await;
        driver.unmoved.set(set([A]));
        for _ in 0..5 {
            driver.next().await;
        }
        settle().await;
        *driver.peers.latency.lock().unwrap() = Duration::from_secs(4);
        driver
            .peers
            .own_failure
            .store(own_failure, Ordering::SeqCst);
        let sixth = driver.next().await.began;
        tokio::time::advance(Duration::from_secs(1)).await;
        driver.moves(A);
        driver.unmoved.set(set([]));
        let seventh = driver.next().await.began - sixth;
        // Four until the failure, and then one.
        assert_eq!(seventh.as_secs(), 5, "own failure: {own_failure}");
    }
}

/// The last thing that failed was the sending shard itself, such as its store.
/// The work was waiting for the other shard before, and still does.
#[tokio::test(start_paused = true)]
async fn a_failure_of_the_own_shard_hides_no_earlier_wait() {
    let mut driver = one_sender(1, peers(|_| A, [A])).await;
    driver.unmoved.set(set([A]));
    for _ in 0..4 {
        driver.next().await;
    }
    settle().await;
    // Two in a row, so the second has to know what the first one was told.
    driver.peers.own_failure.store(true, Ordering::SeqCst);
    for _ in 0..2 {
        driver.next().await;
    }
    settle().await;

    // It would wait for 64 seconds.
    tokio::time::advance(Duration::from_secs(1)).await;
    driver.moves(A);
    let released = Instant::now();
    driver.unmoved.set(set([]));
    let waited = driver.next().await.began - released;
    assert!(waited <= RELEASE_SPREAD, "{waited:?}");
    settle().await;
    assert_eq!(driver.peers.taken.lock().unwrap().len(), 1);
}

/// A shard has no owner for a while, or an older one again. Each time that it
/// leaves the set, the work that has waited since goes out.
#[tokio::test(start_paused = true)]
async fn a_shard_that_comes_back_releases_its_work_again() {
    let mut driver = one_sender(1, peers(|_| A, [A])).await;
    for round in 1..=3 {
        driver.unmoved.set(set([A, B]));
        driver.six_failures(100).await;
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(driver.tries.try_recv().is_err(), "it would wait for 64 s");
        if round == 3 {
            driver.moves(A);
        }
        let released = Instant::now();
        driver.unmoved.set(set([B]));
        let waited = driver.next().await.began - released;
        assert!(waited <= RELEASE_SPREAD, "round {round}: {waited:?}");
        settle().await;
    }
    assert_eq!(driver.peers.taken.lock().unwrap().len(), 1);
}

/// An attempt that begins after the move and fails has met the new owner. Its
/// waits grow as usual.
#[tokio::test(start_paused = true)]
async fn a_new_owner_that_refuses_is_asked_less_and_less_often() {
    let mut driver = one_sender(1, peers(|_| A, [A])).await;
    driver.unmoved.set(set([A]));
    driver.six_failures(100).await;
    tokio::time::advance(Duration::from_secs(1)).await;
    driver.unmoved.set(set([]));
    let mut last = driver.next().await.began;
    let mut waits = Vec::new();
    for _ in 0..5 {
        let tried = driver.next().await.began;
        waits.push((tried - last).as_secs());
        last = tried;
    }
    // On this clock the first try begins at the very moment of the release, so
    // it may still have met the old owner. The second one can't.
    assert_eq!(waits, [1, 2, 4, 8, 16]);
}

#[tokio::test(start_paused = true)]
async fn the_end_of_the_upgrade_releases_the_rest() {
    let mut driver = one_sender(3, peers(one_each, [A, B, C])).await;
    driver.unmoved.set(set([A, B, C]));
    driver.six_failures(102).await;
    while driver.tries.try_recv().is_ok() {}
    driver.peers.refusing.lock().unwrap().clear();
    let finished = Instant::now();
    driver.unmoved.set(None);
    for _ in 0..3 {
        assert!(driver.next().await.began - finished <= RELEASE_SPREAD);
    }
    settle().await;
    assert_eq!(driver.peers.taken.lock().unwrap().len(), 3);
}

/// When each try of one piece for A begins, in whole seconds from the first.
async fn times(peers: (Peers, tokio::sync::mpsc::UnboundedReceiver<Try>)) -> Vec<u64> {
    let mut driver = one_sender(1, peers).await;
    let first = driver.next().await.began;
    let mut times = Vec::new();
    for tries in 0..8 {
        // Meanwhile another set, in which A was never seen.
        match tries {
            2 => driver.unmoved.set(set([B, C])),
            6 => driver.unmoved.set(set([])),
            _ => {}
        }
        times.push((driver.next().await.began - first).as_secs());
    }
    times
}

/// Waits of 2, 4, 8, 16 and 32 seconds, and from then on of 64.
const ORDINARY: [u64; 8] = [2, 6, 14, 30, 62, 126, 190, 254];

#[tokio::test(start_paused = true)]
async fn the_first_set_releases_nothing() {
    assert_eq!(times(peers(|_| A, [A])).await, ORDINARY);
}

#[tokio::test(start_paused = true)]
async fn without_an_upgrade_nothing_changes() {
    let (mut nobody_says, tries) = peers(|_| A, [A]);
    nobody_says.unmoved = None;
    assert_eq!(times((nobody_says, tries)).await, ORDINARY);
}

#[tokio::test(start_paused = true)]
async fn a_failure_of_the_own_shard_is_not_released() {
    let mut driver = one_sender(1, peers(|_| A, [A])).await;
    driver.peers.own_failure.store(true, Ordering::SeqCst);
    driver.unmoved.set(set([A]));
    let last = driver.six_failures(100).await;
    driver.unmoved.set(set([]));
    let waited = driver.next().await.began - last;
    assert_eq!(waited.as_secs(), 64);
}

/// A Nexus call that waits for a worker's reply, and one that the store holds
/// back for an hour.
#[tokio::test(start_paused = true)]
async fn a_stored_time_and_a_nexus_gate_stay() {
    let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
    let repo = Arc::new(Repo::with_inner(
        InMemoryStore::with_shard_count(1).with_clock(clock.clone()),
    ));
    let run = commit_starts(&repo, ShardId(0), 1, clock.now(), 1, 1).await;
    let LoadedRun::Existing(state) = repo.load_run(run).await.unwrap() else {
        panic!("the run was just stored");
    };
    let rows = tokeira_storage::derive_operations(&state, ShardId(0)).unwrap();
    let [first, second] = rows.try_into().expect("two calls");
    let after_first = PageStart::Operation(Some(first.incarnation.key));
    let (gated, stored) = (Work::Operation(first).key(), Work::Operation(second).key());
    let (issued, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let mut pass = OutboundPass::new(
        repo,
        Arc::new(WorkerReplies {
            wake: Default::default(),
            issued,
        }),
        owner(),
        CancellationToken::new(),
        clock,
        None,
    );
    let unmoved = UnmovedShards::default();
    unmoved.set(set([A]));
    pass.moves = Moves::new(Some(&unmoved));

    pass.discover(DiscoveryPass::Tick).await;
    let delivery = rx.recv().await.unwrap();
    assert!(rx.try_recv().is_err(), "the store holds the other one back");
    assert_eq!(Work::Operation(delivery.row.clone()).key(), gated);
    let stream = (ShardId(0), StreamKind::Operation(OperationKind::NexusStart));
    let reply_by = Instant::now() + Duration::from_secs(9);
    delivery.attempt.hold_nexus_reply(reply_by);
    let (id, _) = pass.tasks.join_next_with_id().await.unwrap().unwrap();
    let refusal = WaitsForShard(A).after(anyhow::anyhow!("not now"));
    pass.complete(Ok((id, Err(refusal))));
    assert_eq!(pass.retry.entries[&gated].waits_for, Some(A));

    pass.retry.insert(
        stored,
        Retry {
            failures: 6,
            due: Instant::now() + Duration::from_secs(64),
            after: after_first,
            stream,
            pending: true,
            waits_for: Some(A),
        },
    );

    unmoved.set(set([]));
    pass.release_moved();
    let now = Instant::now();
    assert!(!pass.retry.entries[&gated].pending, "the reply decides");
    assert_eq!(
        pass.nexus[&stream].state().gates[&gated].due,
        Some(reply_by)
    );
    pass.refresh_timers();
    assert_eq!(pass.deadline(), Some((now, DeadlineSource::Retry(stored))));

    pass.read_deadline(DeadlineSource::Retry(stored)).await;
    pass.discover(DiscoveryPass::Tick).await;
    assert!(pass.tasks.is_empty() && rx.try_recv().is_err());
    pass.refresh_timers();
    assert_eq!(
        pass.deadline(),
        Some((now + Duration::from_secs(3600), DeadlineSource::Row(stream))),
        "the time that the store holds"
    );
}

/// What was read of the signals since the last call.
fn signal_reads(repo: &Repo) -> usize {
    take_limits(repo, OperationKind::ExternalSignal).len()
}

#[tokio::test(start_paused = true)]
async fn a_thousand_waiting_pieces_share_their_reads() {
    let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
    let (store, _) = fixture(1000, clock.clone()).await;
    let repo = Arc::new(Repo::with_inner(Arc::try_unwrap(store).unwrap()));
    let mut driver = start(repo.clone(), owner(), clock, peers(|_| A, [A]));
    driver.unmoved.set(set([A]));
    // Long enough for each to have failed six times.
    tokio::time::sleep(Duration::from_secs(200)).await;
    settle().await;
    while driver.tries.try_recv().is_ok() {}
    signal_reads(&repo);
    driver.moves(A);
    *driver.peers.latency.lock().unwrap() = Duration::from_millis(5);
    let released = Instant::now();
    driver.unmoved.set(set([]));
    let mut done = BTreeSet::new();
    let mut last = released;
    while done.len() < 1000 {
        let tried = driver.next().await;
        done.insert(tried.event);
        last = tried.began;
    }
    // One page for eight pieces, and what the ticks of that second read.
    let reads = signal_reads(&repo);
    assert!((125..=140).contains(&reads), "{reads}");
    assert_eq!(driver.peers.peak.load(Ordering::SeqCst), MAX_PER_HOME);
    assert!(
        last - released < Duration::from_secs(1),
        "{:?}",
        last - released
    );
    settle().await;
    tokio::time::advance(Duration::from_millis(5)).await;
    settle().await;
    assert_eq!(driver.peers.taken.lock().unwrap().len(), 1000);
}

#[tokio::test(start_paused = true)]
async fn releases_of_many_shards_spread_their_reads() {
    const HOMES: u32 = 64;
    let mut driver = many_senders(HOMES, 1, peers(|_| A, [A])).await;
    driver.unmoved.set(set([A]));
    tokio::time::sleep(Duration::from_secs(200)).await;
    settle().await;
    while driver.tries.try_recv().is_ok() {}
    driver.moves(A);
    *driver.peers.latency.lock().unwrap() = Duration::from_millis(50);
    driver.peers.peak.store(0, Ordering::SeqCst);
    let released = Instant::now();
    driver.unmoved.set(set([]));
    let mut first = BTreeMap::new();
    while first.len() < HOMES as usize {
        let tried = driver.next().await;
        first.entry(tried.home).or_insert(tried.began - released);
    }
    let mut times = first.into_values().collect::<Vec<_>>();
    times.sort();
    assert!(times.iter().all(|at| *at <= RELEASE_SPREAD), "{times:?}");
    // Evenly: any eighth of the spread has about an eighth of the shards.
    for part in 0..8 {
        let within = RELEASE_SPREAD * part / 8..RELEASE_SPREAD * (part + 1) / 8;
        let reads = times.iter().filter(|at| within.contains(*at)).count();
        assert!((4..=12).contains(&reads), "{reads} of 64 in {within:?}");
    }
    assert!(driver.peers.peak.load(Ordering::SeqCst) <= MAX_IN_FLIGHT);
}

/// More pieces wait than the driver can remember. A release finds every one
/// that it remembers. It keeps no delay for the others, so the scan finds them.
#[tokio::test(start_paused = true)]
async fn a_release_loses_none_of_more_work_than_the_driver_remembers() {
    const HOMES: u32 = 16;
    const EACH: i64 = 300;
    let all = HOMES as usize * EACH as usize;
    assert!(all > RETRY_SLOTS);
    let mut driver = many_senders(HOMES, EACH, peers(|_| A, [A])).await;
    driver.unmoved.set(set([A]));
    tokio::time::sleep(Duration::from_secs(90)).await;
    settle().await;
    let mut waiting = BTreeSet::new();
    while let Ok(tried) = driver.tries.try_recv() {
        waiting.insert((tried.home, tried.event));
    }
    assert_eq!(waiting.len(), all, "each has been refused");

    driver.moves(A);
    let released = Instant::now();
    driver.unmoved.set(set([]));
    let mut first = BTreeMap::new();
    while first.len() < all {
        let tried = driver.next().await;
        first
            .entry((tried.home, tried.event))
            .or_insert(tried.began - released);
    }
    let remembered = first.values().filter(|at| **at <= RELEASE_SPREAD).count();
    assert!(remembered >= RETRY_SLOTS, "{remembered} of {all}");
    let last = first.values().max().unwrap();
    assert!(*last <= Duration::from_secs(15), "{last:?}");
    settle().await;
    assert_eq!(driver.peers.taken.lock().unwrap().len(), all);
}

#[derive(Clone, Debug)]
enum Step {
    /// An attempt has ended, with this many failures.
    Ends {
        piece: u8,
        failures: u32,
        due: u64,
        pending: bool,
        waits_for: Option<u32>,
    },
    /// Its time has come.
    Due(u8),
    /// It has been admitted.
    Taken(u8),
    Moves(BTreeSet<u32>),
    /// This node loses a sending shard.
    Departs(u32),
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        4 => (
            any::<u8>(),
            0..=6_u32,
            0..90_000_u64,
            any::<bool>(),
            prop::option::of(0..4_u32),
        )
            .prop_map(|(piece, failures, due, pending, waits_for)| Step::Ends {
                piece,
                failures,
                due,
                pending,
                waits_for,
            }),
        1 => any::<u8>().prop_map(Step::Due),
        1 => any::<u8>().prop_map(Step::Taken),
        2 => prop::collection::btree_set(0..4_u32, 0..4).prop_map(Step::Moves),
        1 => (0..4_u32).prop_map(Step::Departs),
    ]
}

/// The three indexes, made anew from the map.
#[allow(clippy::type_complexity)] // The very types of the fields, for one use.
fn indexes(
    entries: &BTreeMap<Key, Retry>,
) -> (
    BTreeSet<(bool, Instant, Key)>,
    BTreeMap<ShardId, BTreeSet<(Instant, Key)>>,
    BTreeSet<(Instant, Key, ShardId)>,
) {
    let mut eviction = BTreeSet::new();
    let mut pending = BTreeMap::<_, BTreeSet<_>>::new();
    for (&key, retry) in entries {
        if retry.pending {
            let home = pending.entry(retry.stream.0).or_default();
            home.insert((retry.due, key));
        } else {
            eviction.insert((retry.failures != 0, retry.due, key));
        }
    }
    let first = pending
        .iter()
        .map(|(&home, timers)| {
            let &(due, key) = timers.first().unwrap();
            (due, key, home)
        })
        .collect();
    (eviction, pending, first)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    // Whatever has happened, the three indexes hold exactly what the map holds,
    // and a release changes only the work that waited for a moved shard.
    #[test]
    fn a_release_keeps_the_indexes_true(
        full in any::<bool>(),
        steps in prop::collection::vec(step(), 1..80),
    ) {
        let start = Instant::now();
        let key = |piece: u8| Key::Publication(uuid::Uuid::from_u128(u128::from(piece)));
        let home = |piece: u8| ShardId(u32::from(piece) % 4);
        let mut cooldowns = Cooldowns::default();
        if full {
            // Of a fifth shard. Each new piece now drives one out.
            for id in 0..RETRY_SLOTS as u128 {
                cooldowns.insert(
                    Key::Publication(uuid::Uuid::from_u128(1000 + id)),
                    Retry {
                        failures: 1,
                        due: start + Duration::from_secs(id as u64 % 90),
                        after: PageStart::Publication(None),
                        stream: (ShardId(4), StreamKind::Publication),
                        pending: id % 2 == 0,
                        waits_for: None,
                    },
                );
            }
        }
        for step in steps {
            match step {
                Step::Ends { piece, failures, due, pending, waits_for } => cooldowns.insert(
                    key(piece),
                    Retry {
                        failures,
                        due: start + Duration::from_millis(due),
                        after: PageStart::Publication(None),
                        stream: (home(piece), StreamKind::Publication),
                        pending,
                        waits_for: waits_for.map(ShardId),
                    },
                ),
                Step::Due(piece) => {
                    cooldowns.consume(key(piece));
                }
                Step::Taken(piece) => {
                    cooldowns.remove(key(piece));
                }
                Step::Departs(shard) => {
                    let gone = cooldowns.entries.iter()
                        .filter(|(_, retry)| retry.stream.0 == ShardId(shard))
                        .map(|(&key, _)| key)
                        .collect::<Vec<_>>();
                    for key in gone {
                        cooldowns.remove(key);
                    }
                }
                Step::Moves(shards) => {
                    let moved = shards.into_iter().map(ShardId).collect::<BTreeSet<_>>();
                    let seen = |cooldowns: &Cooldowns| cooldowns.entries.iter()
                        .map(|(&key, r)| (key, (r.failures, r.due, r.pending, r.waits_for)))
                        .collect::<BTreeMap<_, _>>();
                    let before = seen(&cooldowns);
                    let gated = key(7);
                    let released = cooldowns.release(&moved, start, |_, key| key == gated);
                    let after = seen(&cooldowns);
                    prop_assert!(before.keys().eq(after.keys()));
                    let mut waited = 0;
                    for (key, old) in &before {
                        if !old.3.is_some_and(|shard| moved.contains(&shard)) {
                            prop_assert_eq!(&after[key], old);
                            continue;
                        }
                        waited += 1;
                        let (failures, due, pending, waits_for) = after[key];
                        prop_assert_eq!((failures, waits_for), (0, old.3));
                        prop_assert!(due <= old.1 && due <= start + RELEASE_SPREAD);
                        prop_assert_eq!(pending, *key != gated);
                    }
                    prop_assert_eq!(released, waited);
                }
            }
        }
        prop_assert!(cooldowns.entries.len() <= RETRY_SLOTS);
        let (eviction, pending, first) = indexes(&cooldowns.entries);
        prop_assert_eq!(&cooldowns.eviction, &eviction);
        prop_assert_eq!(&cooldowns.pending, &pending);
        prop_assert_eq!(&cooldowns.first, &first);
    }
}
