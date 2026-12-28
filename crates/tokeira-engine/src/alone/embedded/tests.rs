//! The engine is the one that an embedded start builds for DSQL, on a store in
//! memory. The clock is paused once it is built, so every time is exact.

use std::sync::atomic::Ordering;

use tokeira_proto::workflowservice::workflow_service_client::WorkflowServiceClient;
use tokeira_storage::{
    BundleLease, CallFault, InMemoryStore, LeaseCall, PlannedFault, dsql::SchemaCompatibilityError,
};
use tokeira_types::ShardId;
use tokio::{
    task::JoinHandle,
    time::{pause, sleep},
};
use tonic::service::Routes;

use super::{super::tests::Log, *};
use crate::{
    ConstructedStack, EmbeddedShutdownCoordinator, EmbeddedShutdownFailure, EmbeddedStack,
    RECORD_AGAIN_AFTER,
    listener::ListenerRegistry,
    membership_stop_tests::SHARDS,
    peer::delivery_harness::{Repository, TakeCall},
    refuses_recording,
    start_order_tests::{
        Node, Stores, build_with, standalone_config, start_workflow_in, until_answering,
    },
};

const NOW: Duration = Duration::ZERO;
const SECOND: Duration = Duration::from_secs(1);
/// The time limit of a host that has enough of it.
const ENOUGH: Duration = Duration::from_secs(900);
/// The shard that makes trouble.
const SHARD: ShardId = ShardId(3);

fn repository() -> Arc<Repository<InMemoryStore>> {
    let store = InMemoryStore::with_shard_count(SHARDS);
    Arc::new(Repository::new(Arc::new(store)))
}

async fn held(repository: &Repository<InMemoryStore>) -> Vec<BundleLease> {
    let mut leases = repository.list_bundle_leases().await.expect("the leases");
    leases.retain(|lease| !lease.is_free());
    leases.sort_by_key(|lease| lease.bundle_id);
    leases
}

/// How a start ended, and how long after its last steps had begun.
type Ended = (Result<(), EmbeddedEngineStartError>, Duration);

/// An engine that is complete, and has its last steps before it.
struct Built {
    repository: Arc<Repository<InMemoryStore>>,
    alone: AloneStart,
    engine: EmbeddedStack,
}

impl Built {
    async fn on(repository: &Arc<Repository<InMemoryStore>>) -> Self {
        let any = "127.0.0.1:0".parse().expect("an address");
        let alone = AloneStart::default();
        let stack = build_with(
            Node::Embedded,
            any,
            standalone_config(any),
            Arc::clone(repository),
            Stores::default(),
            alone.clone(),
        );
        let ConstructedStack::Embedded(engine) = stack.await.expect("it is built") else {
            panic!("an engine without a listener");
        };
        pause();
        Self {
            repository: Arc::clone(repository),
            alone,
            engine,
        }
    }

    /// Begin the last steps, beside the test, for a host that waits for `limit`.
    fn begin(&mut self, limit: Duration) -> JoinHandle<Ended> {
        let last_steps = self.engine.last_steps.take().expect("they are to be done");
        let began = Instant::now();
        tokio::spawn(async move {
            let ended = last_steps.run(began + limit).await;
            // The clock ran until it was paused, so it stands between two
            // milliseconds, and a timer rounds up to the next one.
            let elapsed = began.elapsed().as_millis() / 10 * 10;
            let elapsed = u64::try_from(elapsed).expect("a short time");
            (ended, Duration::from_millis(elapsed))
        })
    }

    async fn start(&mut self, limit: Duration) -> Ended {
        self.begin(limit).await.expect("no panic")
    }

    fn preparations(&self) -> usize {
        self.repository.preparations.load(Ordering::SeqCst)
    }

    /// Whether the engine's tasks have been told to end.
    fn ends(&self) -> bool {
        self.engine.background_cancel.is_cancelled()
    }

    /// Shut the engine down as its host does.
    async fn shut_down(self) -> Vec<EmbeddedShutdownFailure> {
        self.shut_down_within(ENOUGH).await
    }

    async fn shut_down_within(self, limit: Duration) -> Vec<EmbeddedShutdownFailure> {
        let mut coordinator = EmbeddedShutdownCoordinator {
            service: self.engine.service,
            call_waits: self.engine.call_waits,
            runtime_tasks: self.engine.runtime_tasks,
            engine_tasks: self.engine.engine_tasks,
            shard_cleanup: self.engine.shard_cleanup,
            director: None,
            ownership: None,
        };
        let mut failures = Vec::new();
        let deadline = std::time::Instant::now() + limit;
        let listeners = ListenerRegistry::default();
        assert!(coordinator.end_calls(&listeners, deadline).await);
        coordinator.begin_shutdown();
        coordinator.shutdown(deadline, &mut failures).await;
        failures
    }
}

fn is_over_time(ended: &Result<(), EmbeddedEngineStartError>) -> bool {
    let phase = EmbeddedStartupPhase::RuntimeRestore;
    matches!(ended, Err(EmbeddedEngineStartError::DeadlineExceeded { phase: at }) if *at == phase)
}

fn is_without_claim(ended: &Result<(), EmbeddedEngineStartError>) -> bool {
    let phase = EmbeddedStartupPhase::Ownership;
    matches!(ended, Err(EmbeddedEngineStartError::Phase { phase: at }) if *at == phase)
}

/// The warnings of these last steps.
fn warnings(log: &Log) -> Vec<String> {
    let mut lines = log.lines();
    lines.retain(|line| line.contains(" WARN tokeira_engine::alone::embedded: "));
    lines
}

/// Its host can go back to the release before.
#[tokio::test]
async fn a_deadline_before_the_recording_leaves_the_store_open_to_the_previous_release() {
    let repository = repository();
    let mut built = Built::on(&repository).await;
    let (ended, _) = built.start(NOW).await;
    assert!(is_over_time(&ended), "{ended:?}");
    assert_eq!(built.preparations(), 0);
    assert_eq!(repository.list_bundle_leases().await.unwrap(), []);
    assert!(built.ends());
}

#[tokio::test]
async fn a_deadline_during_the_recording_doesnt_cut_it_off() {
    let repository = repository();
    let (asked, go_on) = repository.pause_preparation();
    let mut built = Built::on(&repository).await;
    let starting = built.begin(SECOND * 10);
    asked.await.expect("the engine comes to record");
    sleep(SECOND * 25).await;
    assert!(!starting.is_finished());
    go_on.send(()).expect("it waits");

    let (ended, elapsed) = starting.await.expect("no panic");
    ended.expect("the host gets its engine");
    assert_eq!(elapsed, SECOND * 25);
    assert_eq!(built.preparations(), 1);
    assert!(!built.ends());
    until_answering(&built.alone, SHARDS).await;
}

/// A connection can hang without an error. Its host must get an answer all the
/// same, and the log says what isn't known.
#[tokio::test]
async fn a_recording_without_an_answer_fails_the_start_in_the_end() {
    let log = Log::start();
    let repository = repository();
    let (_asked, _go_on) = repository.pause_preparation();
    let mut built = Built::on(&repository).await;
    let (ended, elapsed) = built.start(SECOND * 10).await;
    assert!(is_over_time(&ended), "{ended:?}");
    assert_eq!(elapsed, SECOND * 40);
    // The second one began when the first had had its 30 seconds.
    assert_eq!(built.preparations(), 2);
    assert!(built.ends());
    assert_eq!(repository.list_bundle_leases().await.unwrap(), []);
    let lines = log.lines();
    let unknown = lines
        .iter()
        .filter(|line| line.contains(" ERROR ") && line.contains("it isn't known whether"));
    assert_eq!(unknown.count(), 1, "{lines:#?}");
}

#[tokio::test]
async fn an_unknown_recording_is_asked_again() {
    let log = Log::start();
    let repository = repository();
    let lost = PlannedFault::next(LeaseCall::PrepareToTake, CallFault::LostAnswer);
    repository.inner.plan_lease_fault(lost.clone());
    let mut built = Built::on(&repository).await;
    let (ended, elapsed) = built.start(ENOUGH).await;
    ended.expect("the host gets its engine");
    assert!(lost.has_hit());
    assert_eq!(elapsed, RECORD_AGAIN_AFTER);
    assert_eq!(built.preparations(), 2);
    assert_eq!(built.alone.watch().borrow().answering(), SHARDS as usize);
    assert_eq!(log.lines_with("; asking again").len(), 1);
}

#[test]
fn only_a_refusal_of_the_store_ends_the_recording() {
    let gone = || std::io::Error::from(std::io::ErrorKind::ConnectionReset);
    let held = EmbeddedEngineStartError::OwnerLeaseHeld {
        owner_id: "another".into(),
        expires_at: std::time::UNIX_EPOCH,
    };
    for (error, ends) in [
        (anyhow::Error::new(SchemaCompatibilityError::Fenced), true),
        (anyhow::Error::new(held), true),
        (
            SchemaCompatibilityError::Database(sqlx::Error::Io(gone())).into(),
            false,
        ),
        // The pool has no connection to give.
        (anyhow::Error::new(gone()), false),
    ] {
        assert_eq!(refuses_recording(&error), ends, "{error:#}");
    }
}

/// Another process serves the store by then.
#[tokio::test]
async fn a_lost_claim_ends_the_start_at_any_time() {
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Lost {
        Before,
        DuringTheRecording,
        DuringTheTakes,
    }
    for lost in [Lost::Before, Lost::DuringTheRecording, Lost::DuringTheTakes] {
        let repository = repository();
        let recording = (lost == Lost::DuringTheRecording).then(|| repository.pause_preparation());
        let _take = repository.hold_takes(TakeCall::Recover, SHARD);
        let mut built = Built::on(&repository).await;
        let claim_lost = built.engine.background_cancel.clone();
        if lost == Lost::Before {
            claim_lost.cancel();
        }
        let starting = built.begin(ENOUGH);
        let _go_on = match recording {
            Some((asked, go_on)) => {
                asked.await.expect("the engine comes to record");
                Some(go_on)
            }
            None => None,
        };
        if lost == Lost::DuringTheTakes {
            until_answering(&built.alone, SHARDS - 1).await;
        }
        claim_lost.cancel();
        let (ended, elapsed) = starting.await.expect("no panic");
        assert!(is_without_claim(&ended), "{lost:?}: {ended:?}");
        assert_eq!(elapsed, NOW, "{lost:?}");
        let asked = usize::from(lost != Lost::Before);
        assert_eq!(built.preparations(), asked, "{lost:?}");
        tokio::time::resume();
    }
}

/// A host that doesn't want to wait any more drops the start.
#[tokio::test]
async fn a_dropped_start_ends_the_engines_tasks() {
    let repository = repository();
    let (asked, _go_on) = repository.pause_preparation();
    let mut built = Built::on(&repository).await;
    let starting = built.begin(ENOUGH);
    asked.await.expect("the engine comes to record");
    assert!(!built.ends());
    starting.abort();
    assert!(starting.await.expect_err("it is dropped").is_cancelled());
    assert!(built.ends());
}

#[tokio::test]
async fn a_failed_shard_doesnt_fail_an_embedded_start() {
    let log = Log::start();
    let repository = repository();
    repository.fail_recoveries(SHARD, 1);
    let mut built = Built::on(&repository).await;
    let (ended, elapsed) = built.start(ENOUGH).await;
    ended.expect("the host gets its engine");
    assert_eq!(elapsed, NOW);
    let warnings = warnings(&log);
    assert_eq!(warnings.len(), 1, "{warnings:#?}");
    assert!(warnings[0].contains("shards=\"shard 3\""), "{warnings:#?}");

    let mut client: WorkflowServiceClient<Routes> =
        WorkflowServiceClient::new(built.engine.service.routes().await);
    let answered = start_workflow_in(&mut client, ShardId(1), SHARDS).await;
    answered.expect("shard 1 answers");
    let refused = start_workflow_in(&mut client, SHARD, SHARDS).await;
    let refused = refused.expect_err("shard 3 isn't recovered");
    // Clients try again after exactly this answer.
    assert_eq!(refused.code(), tonic::Code::Unavailable, "{refused}");

    until_answering(&built.alone, SHARDS).await;
    let answered = start_workflow_in(&mut client, SHARD, SHARDS).await;
    answered.expect("shard 3 answers");
}

#[tokio::test]
async fn an_embedded_start_returns_at_its_deadline() {
    let log = Log::start();
    let repository = repository();
    let recovery = repository.hold_takes(TakeCall::Recover, SHARD);
    let mut built = Built::on(&repository).await;
    let (ended, elapsed) = built.start(SECOND * 10).await;
    ended.expect("the host gets its engine");
    assert_eq!(elapsed, SECOND * 10);
    assert_eq!(built.alone.watch().borrow().answering(), 3);
    let warnings = warnings(&log);
    assert_eq!(warnings.len(), 1, "{warnings:#?}");
    assert!(warnings[0].contains("shards=\"shard 3\""), "{warnings:#?}");
    recovery.send_replace(true);
    until_answering(&built.alone, SHARDS).await;
}

#[tokio::test]
async fn a_shutdown_gives_back_a_shard_taken_later() {
    let repository = repository();
    repository.fail_recoveries(SHARD, 1);
    let mut built = Built::on(&repository).await;
    let (ended, _) = built.start(ENOUGH).await;
    ended.expect("the host gets its engine");
    assert!(built.alone.watch().borrow().answering() < SHARDS as usize);
    until_answering(&built.alone, SHARDS).await;
    assert_eq!(held(&repository).await.len(), SHARDS as usize);

    assert_eq!(built.shut_down().await, []);
    assert_eq!(held(&repository).await, []);
}

/// The take ends first, whatever the shutdown finds it doing. One that then
/// fails to recover its shard, and to give the lease back three times, leaves
/// the lease for the cleanup.
#[tokio::test]
async fn a_shutdown_during_a_take_leaves_no_lease() {
    for (call, failed_releases) in [(TakeCall::Recover, 0), (TakeCall::Acquire, 3)] {
        let repository = repository();
        let going = repository.hold_takes(call, SHARD);
        repository.fail_recoveries(SHARD, failed_releases.min(1));
        for _ in 0..failed_releases {
            let conflict = PlannedFault::next(LeaseCall::Release, CallFault::Conflict);
            repository.inner.plan_lease_fault(conflict.for_shard(SHARD));
        }
        let mut built = Built::on(&repository).await;
        let (ended, elapsed) = built.start(SECOND).await;
        ended.expect("the host gets its engine");
        assert_eq!(elapsed, SECOND, "{call:?}");

        let go_on = async {
            sleep(SECOND).await;
            going.send_replace(true);
        };
        let (failures, ()) = tokio::join!(built.shut_down(), go_on);
        assert_eq!(failures, [], "{call:?}");
        assert_eq!(held(&repository).await, [], "{call:?}");
        let releases = repository.released(SHARD).len();
        assert_eq!(releases, failed_releases + 1, "{call:?}");
        tokio::time::resume();
    }
}

/// The store doesn't answer for two shards. Each is asked for three times, which
/// takes 7 seconds, for both at once. That neither keeps the other shards held nor
/// lasts longer than the shutdown may.
#[tokio::test]
async fn a_shutdown_gives_back_every_shard_that_it_can() {
    const SILENT: [ShardId; 2] = [ShardId(0), ShardId(1)];
    // The limit goes by the real clock. The other one is ahead of it by all that a
    // case has waited, so the case with the short limit comes first.
    for (limit, takes) in [(SECOND * 3, SECOND * 3), (ENOUGH, SECOND * 7)] {
        let repository = repository();
        let mut built = Built::on(&repository).await;
        let (ended, _) = built.start(ENOUGH).await;
        ended.expect("the host gets its engine");
        for shard in SILENT.repeat(3) {
            let silence = CallFault::Hang { applied: false };
            let silence = PlannedFault::next(LeaseCall::Release, silence);
            repository.inner.plan_lease_fault(silence.for_shard(shard));
        }

        let began = Instant::now();
        let failures = built.shut_down_within(limit).await;
        assert_eq!(failures, [EmbeddedShutdownFailure::ShardRelease]);
        // Not to the millisecond, because the real clock went on meanwhile.
        let took = began.elapsed();
        assert!((takes..takes + SECOND).contains(&took), "{took:?}");
        let held = held(&repository).await;
        let held: Vec<_> = held.iter().map(|lease| lease.bundle_id).collect();
        assert_eq!(held, SILENT);
        tokio::time::resume();
    }
}
