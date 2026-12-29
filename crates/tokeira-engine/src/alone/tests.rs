//! The takes run on a runtime of their own, without a node around it. The
//! clock is paused, so every time is exact.

use std::collections::VecDeque;

use anyhow::bail;
use async_trait::async_trait;
use tokeira_storage::{
    CallFault, FailedTake, FinishWrite, GenerationAdvanceResult, InMemoryStore, LeaseCall,
    NodeSighting, PlannedFault, SightingWrite, UpgradeRows,
};
use tokeira_types::{
    GenerationCounter, IncarnationId, ShardEpoch,
    data_version::{DATA_VERSION, DataVersion},
};
use tokio::{sync::Notify, task::JoinHandle, time::sleep};
use tracing::subscriber::DefaultGuard;

use super::*;
use crate::{
    membership_stop_tests::SHARDS,
    peer::delivery_harness::{Repository, TakeCall},
    start_order_tests::{Node, Stores, standalone_config, start_with, stop, until_answering},
    tests::self_assigning_runtime,
};

/// The process before this one. It has ended and has left its leases.
const LAST: &str = "last-process";

async fn left_by_last(shards: u32) -> Arc<Repository<InMemoryStore>> {
    let store = InMemoryStore::with_shard_count(shards);
    for shard in (0..shards).map(ShardId) {
        store
            .try_acquire_bundle(shard, LAST.to_owned(), String::new())
            .await
            .expect("a free shard");
    }
    Arc::new(Repository::new(Arc::new(store)))
}

/// The takes of a process, under way.
struct Taking {
    runtime: Arc<TokeiraRuntime<Repository<InMemoryStore>>>,
    start: AloneStart,
    each_tried: CancellationToken,
    background: CancellationToken,
    /// Whether every shard was recovered.
    task: JoinHandle<bool>,
    began: Instant,
}

impl Taking {
    fn begin(repository: &Arc<Repository<InMemoryStore>>, start: AloneStart, shards: u32) -> Self {
        start.recorded(shards);
        let runtime = self_assigning_runtime(Arc::clone(repository), shards);
        let (each_tried, background) = (CancellationToken::new(), CancellationToken::new());
        let task = tokio::spawn(take_every_shard(
            Arc::clone(&runtime),
            shards,
            start.clone(),
            each_tried.clone(),
            background.clone(),
        ));
        Self {
            runtime,
            start,
            each_tried,
            background,
            task,
            began: Instant::now(),
        }
    }

    fn takes(&self) -> ShardTakes {
        match &*self.start.watch().borrow() {
            Stage::Taking(takes) => takes.clone(),
            stage => panic!("{stage:?}"),
        }
    }

    async fn until_answering(&self, shards: usize) {
        let mut stage = self.start.watch();
        let reached = stage.wait_for(|stage| stage.answering() == shards).await;
        drop(reached.expect("the start's handle is open"));
    }
}

/// Let everything run that doesn't wait for the clock.
async fn settle() {
    for _ in 0..1_000 {
        tokio::task::yield_now().await;
    }
}

/// What the engine logs, from news on, a line for each event.
pub(crate) struct Log {
    file: tempfile::NamedTempFile,
    _logging: DefaultGuard,
}

impl Log {
    pub(crate) fn start() -> Self {
        let file = tempfile::NamedTempFile::new().expect("a file for the log");
        let writer = file.reopen().expect("a second handle");
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(writer)
            .finish();
        Self {
            file,
            _logging: tracing::subscriber::set_default(subscriber),
        }
    }

    pub(super) fn lines(&self) -> Vec<String> {
        self.lines_with(" tokeira_engine::alone:")
    }

    pub(crate) fn lines_with(&self, text: &str) -> Vec<String> {
        let log = std::fs::read_to_string(self.file.path()).expect("the log");
        log.lines()
            .filter(|line| line.contains(text))
            .map(str::to_owned)
            .collect()
    }
}

const NOW: Duration = Duration::ZERO;

#[tokio::test(start_paused = true)]
async fn a_process_running_alone_leaves_a_live_fleet_lease_in_place() {
    let store = InMemoryStore::with_shard_count(1)
        .with_clock(tokeira_storage::tokio_store_clock())
        .with_lease_duration(time::Duration::seconds(30));
    let shard = ShardId(0);
    let owner = IncarnationId::new().to_string();
    store
        .try_acquire_bundle(shard, owner.clone(), "node:1".into())
        .await
        .unwrap();
    let runtime = self_assigning_runtime(Arc::new(store), 1);
    let read = runtime.read_leases().await.unwrap().remove(0);
    let attempt = take(&runtime, shard, Some(Some(read.clone()))).await;
    assert!(attempt.is_err());
    assert!(runtime.active_shards().is_empty());
    assert_eq!(
        runtime.read_leases().await.unwrap(),
        std::slice::from_ref(&read)
    );

    runtime
        .repo()
        .relinquish_bundle(shard, owner, read.epoch)
        .await
        .unwrap();
    take(&runtime, shard, None).await.unwrap();
    assert_eq!(runtime.active_shards(), [shard]);
}

#[tokio::test(start_paused = true)]
async fn a_failed_shard_is_taken_again() {
    let log = Log::start();
    let repository = left_by_last(4).await;
    repository.fail_recoveries(ShardId(2), 2);
    let taking = Taking::begin(&repository, AloneStart::default(), 4);

    // It holds nobody back.
    taking.each_tried.cancelled().await;
    assert_eq!(taking.began.elapsed(), NOW);
    let takes = taking.takes();
    assert_eq!(takes.answering(), 3);
    let error = "failed to recover it: the runs can't be read";
    let failed: Vec<_> = takes.failed().collect();
    assert_eq!(failed, [(ShardId(2), error, taking.began)]);

    assert!(taking.task.await.expect("no panic"));
    assert_eq!(taking.start.watch().borrow().answering(), 4);
    let tries = |shard: u32| -> Vec<Duration> {
        let recoveries = repository.takes(TakeCall::Recover);
        let of_shard = recoveries.iter().filter(|(of, _)| of.0 == shard);
        of_shard.map(|(_, at)| *at - taking.began).collect()
    };
    let again = Duration::from_secs(5);
    assert_eq!(tries(2), [NOW, again, again * 2]);
    for shard in [0, 1, 3] {
        assert_eq!(tries(shard), [NOW], "shard {shard}");
    }

    let lines = log.lines();
    let [failed, tried, recovered] = &lines[..] else {
        panic!("{lines:#?}");
    };
    assert!(failed.contains(" WARN "), "{failed}");
    assert!(
        failed.contains("shard=2") && failed.contains(error),
        "{failed}"
    );
    assert!(tried.contains("each shard has been tried once"), "{tried}");
    assert!(tried.contains("shards_answering=3"), "{tried}");
    assert!(recovered.contains("shard=2"), "{recovered}");
    assert!(recovered.contains(" INFO "), "{recovered}");
}

/// A change of the schema makes the store refuse the next statement of each
/// open connection once.
#[tokio::test(start_paused = true)]
async fn a_conflict_costs_a_shard_no_time() {
    let log = Log::start();
    let repository = left_by_last(3).await;
    for (shard, call) in [(1, LeaseCall::Release), (2, LeaseCall::Take)] {
        for _ in 0..2 {
            let fault = PlannedFault::next(call, CallFault::Conflict);
            let fault = fault.for_shard(ShardId(shard));
            repository.inner.plan_lease_fault(fault);
        }
    }
    let taking = Taking::begin(&repository, AloneStart::default(), 3);
    taking.each_tried.cancelled().await;
    assert_eq!(taking.began.elapsed(), NOW);
    assert_eq!(taking.takes().answering(), 3);
    taking.task.await.expect("no panic");
    let lines = log.lines();
    assert!(
        !lines.iter().any(|line| line.contains(" WARN ")),
        "{lines:#?}"
    );
}

/// The error says what is wrong, and the newer release's lease stays as it is.
#[tokio::test(start_paused = true)]
async fn a_newer_releases_lease_is_left_alone() {
    let repository = left_by_last(2).await;
    let leases = repository.list_bundle_leases().await.expect("the leases");
    let mut newer = leases[1].clone();
    let shard = newer.bundle_id;
    newer.data_version = DataVersion(DATA_VERSION.0 + 1);
    repository.inner.seed_lease(newer.clone()).await;
    let taking = Taking::begin(&repository, AloneStart::default(), 2);
    taking.each_tried.cancelled().await;

    let takes = taking.takes();
    let failed: Vec<_> = takes.failed().map(|(of, error, _)| (of, error)).collect();
    let error = format!(
        "its lease has data version {}, which only a newer release can take",
        newer.data_version.0
    );
    assert_eq!(failed, [(shard, error.as_str())]);
    let leases = repository.list_bundle_leases().await.expect("the leases");
    assert!(leases.contains(&newer), "{leases:?}");

    // It is this release's again.
    newer.data_version = DATA_VERSION;
    repository.inner.seed_lease(newer).await;
    taking.task.await.expect("no panic");
    assert_eq!(taking.start.watch().borrow().answering(), 2);
}

/// A take that fails after it got the lease leaves it to this process, under
/// the next epoch, if its release fails as well.
#[tokio::test(start_paused = true)]
async fn a_failed_shard_is_freed_by_its_present_lease() {
    let repository = left_by_last(2).await;
    let shard = ShardId(1);
    repository.fail_recoveries(shard, 1);
    // The first release ends the last process's lease. The three after it are
    // the tries to release this one's.
    for _ in 0..3 {
        let fault = PlannedFault::next(LeaseCall::Release, CallFault::Conflict);
        repository
            .inner
            .plan_lease_fault(fault.for_shard(shard).after(1));
    }
    let taking = Taking::begin(&repository, AloneStart::default(), 2);
    taking.task.await.expect("no panic");

    let leases = repository.list_bundle_leases().await.expect("the leases");
    let lease = leases.iter().find(|lease| lease.bundle_id == shard);
    let lease = lease.expect("the shard's lease");
    let owner = lease.owner_node_id.clone().expect("this process holds it");
    let own = (owner, ShardEpoch(3));
    let last = (LAST.to_owned(), ShardEpoch(1));
    assert_eq!(
        repository.released(shard),
        [last, own.clone(), own.clone(), own.clone(), own]
    );
    assert_eq!(lease.epoch, ShardEpoch(5));
    let mut active = taking.runtime.active_shards();
    active.sort();
    assert_eq!(active, [ShardId(0), shard]);
}

#[tokio::test(start_paused = true)]
async fn a_slow_release_holds_up_only_its_own_shard() {
    let repository = left_by_last(32).await;
    let release = repository.hold_takes(TakeCall::Release, ShardId(0));
    let taking = Taking::begin(&repository, AloneStart::default(), 32);
    taking.until_answering(31).await;
    assert_eq!(taking.began.elapsed(), NOW);
    assert!(!taking.each_tried.is_cancelled());

    // It counts as failed after the limit of every lease call.
    taking.each_tried.cancelled().await;
    assert_eq!(taking.began.elapsed(), Duration::from_secs(4));
    let takes = taking.takes();
    let failed: Vec<_> = takes
        .failed()
        .map(|(shard, error, _)| (shard, error))
        .collect();
    let error = "failed to free the lease of its last owner: the store didn't answer within 4s";
    assert_eq!(failed, [(ShardId(0), error)]);
    release.send_replace(true);
    taking.until_answering(32).await;
    assert_eq!(taking.began.elapsed(), Duration::from_secs(9));
    taking.task.await.expect("no panic");
}

/// From the release of the old lease to the end of the recovery.
#[tokio::test(start_paused = true)]
async fn at_most_ten_shards_are_taken_at_once() {
    let repository = left_by_last(32).await;
    let recoveries: Vec<_> = (0..32)
        .map(|shard| repository.hold_takes(TakeCall::Recover, ShardId(shard)))
        .collect();
    let taking = Taking::begin(&repository, AloneStart::default(), 32);
    for (ended, recovery) in recoveries.iter().enumerate() {
        settle().await;
        let begun = (ended + 10).min(32);
        for call in [TakeCall::Release, TakeCall::Acquire, TakeCall::Recover] {
            let calls = repository.takes(call).len();
            assert_eq!(calls, begun, "{call:?} with {ended} ended");
        }
        recovery.send_replace(true);
    }
    taking.task.await.expect("no panic");
    assert_eq!(taking.start.watch().borrow().answering(), 32);
}

/// The claim is released once the statements under way have ended, so the task
/// must not drop them. The next process takes the shards again.
#[tokio::test(start_paused = true)]
async fn a_stop_ends_the_takes() {
    for told in [true, false] {
        let repository = left_by_last(32).await;
        repository.fail_recoveries(ShardId(12), usize::MAX);
        let held: Vec<_> = (13..32)
            .map(|shard| repository.hold_takes(TakeCall::Recover, ShardId(shard)))
            .collect();
        let taking = Taking::begin(&repository, AloneStart::default(), 32);
        settle().await;
        let takes = taking.takes();
        assert_eq!((takes.answering(), takes.failed().count()), (12, 1));

        // The process is told to stop, or it gives up by itself.
        if told {
            taking.start.stop().cancel();
        } else {
            taking.background.cancel();
        }
        sleep(SHARD_RETRY_INTERVAL * 2).await;
        assert!(!taking.task.is_finished(), "ten takes are under way");
        for recovery in &held {
            recovery.send_replace(true);
        }
        let (start, each_tried) = (taking.start.clone(), taking.each_tried.clone());
        assert!(!taking.task.await.expect("no panic"), "{told}");
        assert_eq!(repository.takes(TakeCall::Acquire).len(), 23, "{told}");
        assert_eq!(*start.watch().borrow(), Stage::Taking(takes));
        assert!(!each_tried.is_cancelled());
    }
}

/// Without the last owners no lease can be freed, so nothing begins.
#[tokio::test(start_paused = true)]
async fn an_unanswered_look_at_the_leases_is_repeated() {
    let log = Log::start();
    let repository = left_by_last(2).await;
    for _ in 0..2 {
        let fault = PlannedFault::next(LeaseCall::ListLeases, CallFault::Conflict);
        repository.inner.plan_lease_fault(fault);
    }
    let taking = Taking::begin(&repository, AloneStart::default(), 2);
    sleep(Duration::from_secs(9)).await;
    assert_eq!(taking.takes(), ShardTakes::all_waiting(2));
    taking.each_tried.cancelled().await;
    assert_eq!(taking.began.elapsed(), Duration::from_secs(10));
    assert_eq!(taking.takes().answering(), 2);
    let lines = log.lines();
    let warnings = lines.iter().filter(|line| line.contains(" WARN "));
    assert_eq!(warnings.count(), 1, "{lines:#?}");
}

#[tokio::test(start_paused = true)]
async fn the_log_says_where_the_time_without_an_answer_went() {
    let log = Log::start();
    let repository = left_by_last(3).await;
    let recovery = repository.hold_takes(TakeCall::Recover, ShardId(2));
    let start = AloneStart::default();
    sleep(Duration::from_secs(1)).await;
    let parts = [Part::Claim, Part::Quiescence, Part::Build, Part::Record];
    for (part, seconds) in parts.into_iter().zip([2, 3, 5, 7]) {
        start.enter(part);
        sleep(Duration::from_secs(seconds)).await;
    }
    start.noticed_after(Duration::from_millis(250));
    let taking = Taking::begin(&repository, start, 3);
    taking.until_answering(2).await;
    sleep(Duration::from_millis(1_500)).await;
    recovery.send_replace(true);
    taking.task.await.expect("no panic");

    let lines = log.lines();
    let [line] = &lines[..] else {
        panic!("{lines:#?}");
    };
    for field in [
        "prepare_ms=1000",
        "claim_wait_ms=2000",
        "noticed_ms=250",
        "quiescence_ms=3000",
        "build_ms=5000",
        "record_ms=7000",
        "first_shard_ms=0",
        "last_shard_ms=1500",
        "shards_answering=3",
        "shard_count=3",
    ] {
        assert!(line.contains(&format!(" {field}")), "{field}: {line}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_build_that_was_given_up_belongs_to_the_wait_after_it() {
    let start = AloneStart::default();
    let parts = [
        Part::Claim,
        Part::Quiescence,
        Part::Build,
        Part::Claim,
        Part::Build,
        Part::Record,
    ];
    for (part, seconds) in parts.into_iter().zip([1, 2, 4, 8, 16, 32]) {
        start.enter(part);
        sleep(Duration::from_secs(seconds)).await;
    }
    start.enter(Part::Take);
    assert_eq!(start.length(Part::Claim), Some(15_000));
    assert_eq!(start.length(Part::Quiescence), None);
    assert_eq!(start.length(Part::Build), Some(16_000));
    assert_eq!(start.length(Part::Record), Some(32_000));
}

/// An embedded host can keep a preparation for days before it takes over.
#[tokio::test(start_paused = true)]
async fn a_preparation_before_the_start_counts_as_long_as_it_took() {
    let start = AloneStart::default().prepared_in(Duration::from_secs(4));
    start.enter(Part::Claim);
    assert_eq!(start.length(Part::Prepare), Some(4_000));
    sleep(Duration::from_secs(2)).await;
    let quiet = Some(OffsetDateTime::UNIX_EPOCH);
    start.took(tokeira_storage::dsql::EMBEDDED_OWNER, quiet);
    sleep(Duration::from_secs(300)).await;
    start.enter(Part::Build);
    assert_eq!(start.length(Part::Prepare), Some(4_000));
    assert_eq!(start.length(Part::Claim), Some(2_000));
    assert_eq!(start.length(Part::Quiescence), Some(300_000));
}

/// What a store does with one call that records the end of the upgrade.
#[derive(Clone, Copy, Debug)]
enum Finishing {
    Fails,
    Hangs,
}

/// Where the end of an upgrade is recorded. It notes each call, with the time
/// and how many shards answered by then.
#[derive(Debug, Default)]
struct Finishes {
    start: AloneStart,
    store: InMemoryStore,
    first: Mutex<VecDeque<Finishing>>,
    calls: Mutex<Vec<(Instant, usize)>>,
    /// The process has been told that the upgrade is finished.
    known: Notify,
}

impl Finishes {
    /// The end is recorded in `store`.
    fn of(store: InMemoryStore) -> Arc<Self> {
        Arc::new(Self {
            store,
            ..Self::default()
        })
    }

    /// The store is one of the release before. The calls go wrong in this way, and any after
    /// them succeed.
    async fn after(first: impl IntoIterator<Item = Finishing>) -> Arc<Self> {
        Arc::new(Self {
            store: of_the_release_before(1).await,
            first: Mutex::new(first.into_iter().collect()),
            ..Self::default()
        })
    }

    fn calls(&self) -> Vec<(Instant, usize)> {
        self.calls.lock().unwrap().clone()
    }

    /// Let a process take `shards` shards and then record the end here.
    fn serve(
        self: &Arc<Self>,
        shards: u32,
        shared_forms: &SharedFormsHandle,
        background: &CancellationToken,
    ) -> JoinHandle<()> {
        let repository = Repository::new(Arc::new(InMemoryStore::with_shard_count(shards)));
        self.start.recorded(shards);
        let own = OwnShards {
            runtime: self_assigning_runtime(Arc::new(repository), shards),
            shards,
            start: self.start.clone(),
            each_tried: CancellationToken::new(),
            background: background.clone(),
            control: Arc::clone(self) as Arc<dyn ControlRepository>,
            shared_forms: shared_forms.clone(),
        };
        tokio::spawn(own.serve())
    }
}

#[async_trait]
impl ControlRepository for Finishes {
    async fn record_upgrade_finished(&self) -> Result<FinishWrite> {
        let answering = self.start.watch().borrow().answering();
        self.calls.lock().unwrap().push((Instant::now(), answering));
        let first = self.first.lock().unwrap().pop_front();
        match first {
            Some(Finishing::Fails) => bail!("the store is away"),
            Some(Finishing::Hangs) => std::future::pending().await,
            None => {}
        }
        let written = self.store.record_upgrade_finished().await?;
        self.known.notify_one();
        Ok(written)
    }

    async fn upgrade_finished(&self) -> Result<bool> {
        let finished = self.store.upgrade_finished().await?;
        if finished {
            self.known.notify_one();
        }
        Ok(finished)
    }

    async fn upgrade_rows(&self) -> Result<UpgradeRows> {
        unreachable!("only a controller needs every row")
    }

    async fn record_sighting(&self, _: &NodeSighting, _: &[FailedTake]) -> Result<SightingWrite> {
        unreachable!("only a controller writes it")
    }

    async fn clear_take_failures(&self, _: ShardId, _: IncarnationId) -> Result<()> {
        unreachable!("only a controller writes them")
    }

    async fn forget_old_sightings(&self) -> Result<()> {
        unreachable!("only a controller writes them")
    }

    async fn advance_generation(&self, _: GenerationCounter) -> Result<GenerationAdvanceResult> {
        unreachable!("only a controller writes it")
    }

    async fn current_generation(&self) -> Result<GenerationCounter> {
        unreachable!("only a controller reads it")
    }
}

/// A store that has finished the upgrade before this release's own.
async fn of_the_release_before(shards: u32) -> InMemoryStore {
    let store = InMemoryStore::with_shard_count(shards);
    let before = DataVersion(DATA_VERSION.0 - 1);
    store.make_store_of(before).await;
    store
}

/// What an operator looks for in the log. A fleet's nodes write the same.
const FINISHED: &str = "the upgrade is finished; shared data now has its new form";

/// The line of an upgrade that brought no new form. The other line begins with it.
const FINISHED_WITHOUT_FORM: &str = "the upgrade is finished";

/// Every message of the log about the end of the upgrade, whole.
fn finishes_told(lines: &[String]) -> Vec<&str> {
    let told = lines.iter().filter_map(|line| {
        let begins = line.find(FINISHED_WITHOUT_FORM)?;
        Some(&line[begins..])
    });
    told.collect()
}

fn count(lines: &[String], text: &str) -> usize {
    lines.iter().filter(|line| line.contains(text)).count()
}

/// The finish says that no lease of the release before is left, and a shard that
/// isn't taken yet still has one.
#[tokio::test]
async fn the_finish_is_recorded_once_every_shard_answers() {
    for node in [Node::Listener, Node::Embedded] {
        let log = Log::start();
        let forms = SharedFormsHandle::new(SharedForms::Previous);
        let store = InMemoryStore::with_shard_count(SHARDS).with_shared_forms(forms.clone());
        let repository = Arc::new(Repository::new(Arc::new(store)));
        repository.fail_recoveries(ShardId(3), 2);
        let finishes = Finishes::after([]).await;
        let any = "127.0.0.1:0".parse().expect("an address");
        let stack = start_with(
            node,
            any,
            standalone_config(any),
            repository,
            Stores::with_control(Arc::clone(&finishes) as Arc<dyn ControlRepository>),
            finishes.start.clone(),
        )
        .await
        .expect("the node starts");
        tokio::time::pause();
        until_answering(&finishes.start, SHARDS - 1).await;
        assert_eq!(finishes.calls(), [], "{node:?}");
        assert_eq!(forms.get(), SharedForms::Previous, "{node:?}");

        until_answering(&finishes.start, SHARDS).await;
        forms.wait_until_current().await;
        sleep(Duration::from_secs(60)).await;
        let calls = finishes.calls();
        let answering: Vec<_> = calls.iter().map(|(_, answering)| *answering).collect();
        assert_eq!(answering, [SHARDS as usize], "{node:?}");
        let lines = log.lines();
        assert_eq!(finishes_told(&lines), [FINISHED], "{node:?}");
        tokio::time::resume();
        stop(stack).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_failed_finish_is_tried_again() {
    let log = Log::start();
    let finishes = Finishes::after([Finishing::Fails; 3]).await;
    let forms = SharedFormsHandle::new(SharedForms::Previous);
    let began = Instant::now();
    let served = finishes.serve(2, &forms, &CancellationToken::new());
    forms.wait_until_current().await;
    served.await.expect("no panic");
    let times: Vec<_> = finishes.calls().iter().map(|(at, _)| *at - began).collect();
    assert_eq!(times, [0, 5, 10, 15].map(Duration::from_secs));
    let lines = log.lines();
    assert_eq!(count(&lines, " WARN "), 1, "{lines:#?}");
    assert_eq!(finishes_told(&lines), [FINISHED]);
}

/// A connection can hang without an error.
#[tokio::test(start_paused = true)]
async fn a_finish_without_an_answer_is_tried_again() {
    let finishes = Finishes::after([Finishing::Hangs]).await;
    let forms = SharedFormsHandle::new(SharedForms::Previous);
    let began = Instant::now();
    let served = finishes.serve(1, &forms, &CancellationToken::new());
    served.await.expect("no panic");
    let times: Vec<_> = finishes.calls().iter().map(|(at, _)| *at - began).collect();
    assert_eq!(times, [0, 10].map(Duration::from_secs));
    assert_eq!(forms.get(), SharedForms::Current);
}

/// The next try finds the end recorded. An operator waits for the line all the same.
#[tokio::test(start_paused = true)]
async fn a_finish_whose_answer_was_lost_is_told_too() {
    for lost in [CallFault::LostAnswer, CallFault::Hang { applied: true }] {
        for (at_start, line) in [
            (SharedForms::Previous, FINISHED),
            (SharedForms::Current, FINISHED_WITHOUT_FORM),
        ] {
            let log = Log::start();
            let store = of_the_release_before(1).await;
            let lost = PlannedFault::next(LeaseCall::FinishUpgrade, lost);
            store.plan_lease_fault(lost.clone());
            let finishes = Finishes::of(store);
            let forms = SharedFormsHandle::new(at_start);
            let served = finishes.serve(1, &forms, &CancellationToken::new());
            served.await.expect("no panic");
            assert!(lost.has_hit());
            assert_eq!(finishes.calls().len(), 1, "{lost}");
            let lines = log.lines();
            let case = format!("{lost}, {at_start:?}: {lines:#?}");
            assert_eq!(finishes_told(&lines), [line], "{case}");
        }
    }
}

/// Each start would write to the store otherwise.
#[tokio::test(start_paused = true)]
async fn a_finished_store_is_not_written_again() {
    // Another process can finish the upgrade after this one has read the forms.
    for (at_start, told) in [
        (SharedForms::Current, &[][..]),
        (SharedForms::Previous, &[FINISHED]),
    ] {
        let log = Log::start();
        // Nothing is left to upgrade in a new store.
        let finishes = Finishes::of(InMemoryStore::default());
        let forms = SharedFormsHandle::new(at_start);
        let served = finishes.serve(2, &forms, &CancellationToken::new());
        served.await.expect("no panic");
        assert_eq!(finishes.start.watch().borrow().answering(), 2);
        assert_eq!(finishes.calls(), []);
        assert_eq!(forms.get(), SharedForms::Current);
        assert_eq!(finishes_told(&log.lines()), told);
    }
}

/// Without this release's finish the next one would refuse the store. The release
/// before has finished its own upgrade, and with it every form of shared data.
#[tokio::test]
async fn an_upgrade_without_a_new_form_is_finished_too() -> Result<()> {
    // A process can end between the recording of the migrations and the finish.
    for (node, open, recorded) in [
        (Node::Listener, false, false),
        (Node::Embedded, true, false),
        (Node::Embedded, false, true),
        (Node::Listener, true, true),
    ] {
        let case = format!("{node:?}, open: {open}, recorded: {recorded}");
        let log = Log::start();
        let store = of_the_release_before(SHARDS).await;
        assert_eq!(store.shared_forms().get(), SharedForms::Current);
        if open {
            store.open_upgrade(DATA_VERSION).await;
        }
        if recorded {
            store.prepare_to_take().await?;
        }
        let mut finish = None;
        // How many shards answered at each write: all of them, and a second start writes nothing.
        for writes in [&[SHARDS as usize][..], &[]] {
            let any = "127.0.0.1:0".parse()?;
            let repository = Arc::new(Repository::new(Arc::new(store.clone())));
            let config = standalone_config(any);
            let finishes = Finishes::of(store.clone());
            let stores = Stores::with_control(Arc::clone(&finishes) as Arc<dyn ControlRepository>);
            let start = finishes.start.clone();
            let stack = start_with(node, any, config, repository, stores, start).await?;
            // On this one thread, the process has logged what it was told before this goes on.
            finishes.known.notified().await;
            let calls = finishes.calls();
            let answering: Vec<_> = calls.iter().map(|(_, answering)| *answering).collect();
            assert_eq!(answering, writes, "{case}");
            let at = store.upgrade_time(DATA_VERSION).await;
            assert!(at.is_some(), "{case}: the finish is missing");
            assert_eq!(*finish.get_or_insert(at), at, "{case}");
            stop(stack).await;
        }
        let lines = log.lines();
        let told = finishes_told(&lines);
        assert_eq!(told, [FINISHED_WITHOUT_FORM], "{case}: {lines:#?}");
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_failed_finish_says_what_it_holds_up() {
    for (forms, holds_up) in [
        (SharedForms::Previous, "few changes that the release before"),
        (SharedForms::Current, "a later release refuses this store"),
    ] {
        let log = Log::start();
        let finishes = Finishes::after([Finishing::Fails]).await;
        let forms = SharedFormsHandle::new(forms);
        let served = finishes.serve(1, &forms, &CancellationToken::new());
        served.await.expect("no panic");
        assert_eq!(finishes.calls().len(), 2);
        let lines = log.lines_with(" WARN ");
        assert_eq!(count(&lines, holds_up), 1, "{lines:#?}");
    }
}

#[tokio::test(start_paused = true)]
async fn the_end_of_the_process_ends_the_tries_to_finish() {
    for told in [true, false] {
        let finishes = Finishes::after([Finishing::Fails; 9]).await;
        let forms = SharedFormsHandle::new(SharedForms::Previous);
        let background = CancellationToken::new();
        let served = finishes.serve(1, &forms, &background);
        sleep(Duration::from_secs(12)).await;
        if told {
            finishes.start.stop().cancel();
        } else {
            background.cancel();
        }
        let ended = Instant::now();
        served.await.expect("no panic");
        assert_eq!(ended.elapsed(), NOW, "{told}");
        assert_eq!(finishes.calls().len(), 3, "{told}");
        assert_eq!(forms.get(), SharedForms::Previous, "{told}");
    }
}
