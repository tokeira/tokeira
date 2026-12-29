//! The close of a run and the run that follows it, committed as one.

use std::{
    collections::BTreeMap,
    sync::{
        Arc, OnceLock, Weak,
        atomic::{AtomicI64, Ordering},
    },
};

use async_trait::async_trait;
use prost::Message;
use tokeira_chasm::{
    ChasmError, ChasmNode, ComponentRef, DispatchableTask, ExecutionKey, LifecycleState, Task,
    VersionedTransition, task_type_id_for_fqn,
};
use tokeira_storage::{
    ChasmNodeRepository, CurrentExecution, CurrentExecutionCursor, CurrentRun,
    InMemoryChasmNodeStore, NodePersistOutcome, NodeWrite,
};

use super::{
    ChasmEngine, ChasmTimerSweeper, CollectingDispatchSink, CollectingVisibilitySink,
    CommitOutcome, DispatchSink, Engine, NewExecution, StagedTask, UpdateRequest,
    test_support::{self as ts, ConflictingStore, Data, Work},
};

struct Fixture {
    repo: Arc<ConflictingStore>,
    engine: Arc<ChasmEngine>,
    dispatched: Arc<CollectingDispatchSink>,
    first: ComponentRef,
}

fn next_key() -> ExecutionKey {
    let first = ts::key(0);
    ExecutionKey::new(first.namespace_id, first.business_id, "next")
}

fn staged<const E: bool>(work: Work<E>) -> StagedTask {
    StagedTask {
        kind: Work::<E>::KIND,
        task_type_id: task_type_id_for_fqn(Work::<E>::FQN),
        payload: Task::encode(&work).unwrap(),
        fire_at_unix_nanos: work.fire_at(),
    }
}

/// The close of the first run, computed from its state at `expected`.
fn close(expected: VersionedTransition) -> UpdateRequest {
    let data = Data {
        closed: true,
        ..Data::default()
    };
    UpdateRequest {
        key: ts::key(0),
        expected_execution_vt: expected,
        new_root_data: data.encode_to_vec(),
        new_lifecycle: LifecycleState::Completed,
        tasks: Vec::new(),
        resolved: Vec::new(),
        search_attributes: Vec::new(),
        visibility: None,
    }
}

/// The run after it, which has a call to make and a timer to wait for.
fn next() -> NewExecution {
    let effect = Work::<true>::default();
    let timer = Work::<false> {
        deadline: 50,
        ..Default::default()
    };
    NewExecution {
        key: next_key(),
        data: Data::default().encode_to_vec(),
        request_id: Some("next-request".into()),
        tasks: vec![staged(effect), staged(timer)],
        visibility: None,
    }
}

/// A run that has ended for its clients, with `work` left for others.
fn owing(expected: VersionedTransition, work: Work<true>) -> UpdateRequest {
    UpdateRequest {
        new_root_data: Data::default().encode_to_vec(),
        new_lifecycle: LifecycleState::Running,
        tasks: vec![staged(work)],
        ..close(expected)
    }
}

/// Does what the first run owes as soon as it gets it, and gives the next run a timer
/// for it.
#[derive(Default)]
struct SettlesAtOnce {
    engine: OnceLock<Weak<ChasmEngine>>,
}

#[async_trait]
impl DispatchSink for SettlesAtOnce {
    async fn dispatch(&self, key: &ExecutionKey, _: Vec<DispatchableTask>) -> anyhow::Result<()> {
        if *key != ts::key(0) {
            return Ok(());
        }
        let engine = self.engine.get().and_then(Weak::upgrade).unwrap();
        wake_next_sooner(&engine).await;
        Ok(())
    }
}

/// Give the next run a timer that is due before the one it began with, and of no use
/// long after that.
async fn wake_next_sooner(engine: &ChasmEngine) {
    let next = engine.read_component(&next_key()).await.unwrap();
    let sooner = Work::<false> {
        token: 7,
        deadline: 20,
        drop_at: 30,
        ..Default::default()
    };
    let request = UpdateRequest {
        key: next_key(),
        tasks: vec![staged(sooner)],
        ..owing(next.execution_vt, Work::default())
    };
    let changed = engine.update_component(request).await.unwrap();
    assert!(matches!(changed, CommitOutcome::Applied(_)));
}

/// A store that leaves [`persist_continuation`](ChasmNodeRepository::persist_continuation)
/// as the trait has it. Its test starts a run and reads, so nothing else is there.
#[derive(Default)]
struct NoPairs(InMemoryChasmNodeStore);

#[async_trait]
impl ChasmNodeRepository for NoPairs {
    async fn persist_new_execution(
        &self,
        key: &ExecutionKey,
        archetype_id: u32,
        batch: Vec<NodeWrite>,
        current: CurrentRun,
        expected: Option<CurrentRun>,
    ) -> anyhow::Result<NodePersistOutcome> {
        let start = self
            .0
            .persist_new_execution(key, archetype_id, batch, current, expected);
        start.await
    }

    async fn current_run(
        &self,
        namespace_id: &str,
        archetype_id: u32,
        business_id: &str,
    ) -> anyhow::Result<Option<CurrentRun>> {
        let current = self.0.current_run(namespace_id, archetype_id, business_id);
        current.await
    }

    async fn load_execution(
        &self,
        key: &ExecutionKey,
    ) -> anyhow::Result<Vec<(Vec<u8>, ChasmNode)>> {
        self.0.load_execution(key).await
    }

    async fn persist_dirty(
        &self,
        _: &ExecutionKey,
        _: Vec<NodeWrite>,
    ) -> anyhow::Result<NodePersistOutcome> {
        unimplemented!()
    }

    async fn scan_current_executions(
        &self,
        _: LifecycleState,
        _: Option<CurrentExecutionCursor>,
        _: usize,
    ) -> anyhow::Result<Vec<CurrentExecution>> {
        unimplemented!()
    }

    async fn forget_replaced_execution(&self, _: &ExecutionKey, _: u32) -> anyhow::Result<()> {
        unimplemented!()
    }

    async fn distinct_archetypes(&self) -> anyhow::Result<Vec<(u32, u64)>> {
        unimplemented!()
    }

    async fn load_subtree(
        &self,
        _: &ExecutionKey,
        _: &[u8],
    ) -> anyhow::Result<Vec<(Vec<u8>, ChasmNode)>> {
        unimplemented!()
    }

    async fn delete_execution(
        &self,
        _: &ExecutionKey,
        _: Option<VersionedTransition>,
    ) -> anyhow::Result<NodePersistOutcome> {
        unimplemented!()
    }

    async fn scan_executions(&self) -> anyhow::Result<Vec<(ExecutionKey, ChasmNode)>> {
        unimplemented!()
    }

    async fn namespace_executions(
        &self,
        _: &str,
        _: Option<&ExecutionKey>,
        _: usize,
    ) -> anyhow::Result<Vec<ExecutionKey>> {
        unimplemented!()
    }
}

impl Fixture {
    async fn new() -> Self {
        let clock = Arc::new(AtomicI64::new(0));
        Self::with_clock(move || clock.load(Ordering::SeqCst)).await
    }

    async fn with_clock(clock: impl Fn() -> i64 + Send + Sync + 'static) -> Self {
        let repo = Arc::new(ConflictingStore::default());
        let dispatched = ts::sink();
        let visibility = Arc::new(CollectingVisibilitySink::default());
        let engine = ChasmEngine::new(repo.clone(), ts::registry(), dispatched.clone(), visibility);
        let engine = Arc::new(engine.with_clock(Arc::new(clock)));
        let first = ts::start(&engine, ts::key(0)).await;
        Self {
            repo,
            engine,
            dispatched,
            first,
        }
    }

    async fn current(&self) -> ComponentRef {
        let key = ts::key(0);
        let current = self
            .engine
            .current_reference(&key.namespace_id, self.first.archetype_id, &key.business_id)
            .await
            .unwrap();
        current.expect("the business ID has a run")
    }

    async fn lifecycle(&self, key: &ExecutionKey) -> Option<LifecycleState> {
        let root = self.engine.root_node(key).await.unwrap()?;
        root.metadata.lifecycle_state
    }

    fn dispatched_for(&self) -> Vec<ExecutionKey> {
        let dispatched = self.dispatched.dispatched.lock().unwrap();
        dispatched.iter().map(|(key, _)| key.clone()).collect()
    }
}

#[tokio::test]
async fn a_close_and_the_next_run_commit_together() {
    let fixture = Fixture::new().await;
    let at = fixture.first.execution_versioned_transition;
    let outcome = fixture
        .engine
        .update_and_start(close(at), next())
        .await
        .unwrap();
    let CommitOutcome::Applied(outcome) = outcome else {
        panic!("nothing stood in the way");
    };
    assert!(outcome.closed);
    assert_eq!(outcome.reference.execution_key, ts::key(0));
    assert_eq!(
        fixture.lifecycle(&ts::key(0)).await,
        Some(LifecycleState::Completed)
    );

    let current = fixture.current().await;
    assert_eq!(current.execution_key, next_key());
    assert_eq!(
        fixture.lifecycle(&next_key()).await,
        Some(LifecycleState::Running)
    );
    let key = next_key();
    let pointer = fixture
        .engine
        .current_run(&key.namespace_id, current.archetype_id, &key.business_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pointer.request_id, "next-request");
    assert_eq!(pointer.vt_epoch, current.execution_versioned_transition);

    // The next run's work begins at once, and the closed one has none.
    assert_eq!(fixture.dispatched_for(), [next_key()]);
    assert_eq!(fixture.engine.armed_timer(&next_key()), Some(50));
    assert_eq!(fixture.engine.armed_timer(&ts::key(0)), None);
}

// Each reading of this clock is a later one, and the work here is of use at 0 only.
#[tokio::test]
async fn a_refused_update_leaves_the_clock_alone_and_a_pair_reads_it_once() {
    let clock = Arc::new(AtomicI64::new(0));
    let steps = clock.clone();
    let fixture = Fixture::with_clock(move || steps.fetch_add(1, Ordering::SeqCst)).await;
    let engine = &fixture.engine;
    let brief = Work::<true> {
        drop_at: 1,
        ..Default::default()
    };
    let started = fixture.first.execution_versioned_transition;

    clock.store(0, Ordering::SeqCst);
    let too_old = VersionedTransition::default();
    let refused = engine.update_component(owing(too_old, brief.clone())).await;
    assert_eq!(refused.unwrap(), CommitOutcome::Conflict);
    let update = engine.update_component(owing(started, brief.clone()));
    let CommitOutcome::Applied(updated) = update.await.unwrap() else {
        panic!("nothing stood in the way");
    };
    assert_eq!(fixture.dispatched_for(), [ts::key(0)]);

    clock.store(0, Ordering::SeqCst);
    let next = NewExecution {
        tasks: vec![staged(brief.clone())],
        ..next()
    };
    let pair = engine.update_and_start(owing(updated.execution_vt, brief), next);
    assert!(matches!(pair.await, Ok(CommitOutcome::Applied(_))));
    assert_eq!(fixture.dispatched_for().last(), Some(&next_key()));
    assert_eq!(clock.load(Ordering::SeqCst), 1);
}

// An executor may change the next run while the first one's work is handed out. The
// timer that this sets is the newer one and must stay.
#[tokio::test]
async fn work_of_the_first_run_can_change_the_next_one_at_once() {
    let settles = Arc::new(SettlesAtOnce::default());
    let repo = Arc::new(ConflictingStore::default());
    let engine = ts::engine(repo, Arc::new(AtomicI64::new(0)), settles.clone());
    settles.engine.set(Arc::downgrade(&engine)).unwrap();
    let first = ts::start(&engine, ts::key(0)).await;
    let owing = owing(first.execution_versioned_transition, Work::default());
    let pair = engine.update_and_start(owing, next()).await;
    assert!(matches!(pair, Ok(CommitOutcome::Applied(_))));
    assert_eq!(engine.armed_timer(&next_key()), Some(20));
}

// The store shows both runs before the pair's own call hears of its commit. So another
// caller can change the next run first.
#[tokio::test]
async fn a_pair_that_hears_late_of_its_commit_keeps_the_next_runs_newer_timer() {
    let clock = Arc::new(AtomicI64::new(0));
    let time = clock.clone();
    let fixture = Fixture::with_clock(move || time.load(Ordering::SeqCst)).await;
    let engine = &fixture.engine;
    let at = fixture.first.execution_versioned_transition;
    let (committed, answer) = fixture.repo.held_write.hold();
    let (pair, ()) = tokio::join!(engine.update_and_start(close(at), next()), async {
        committed.await.unwrap();
        wake_next_sooner(engine).await;
        answer.send(()).unwrap();
    });
    assert!(matches!(pair, Ok(CommitOutcome::Applied(_))));

    clock.store(20, Ordering::SeqCst);
    let sweeper = ChasmTimerSweeper::new(engine.clone());
    assert_eq!(sweeper.sweep_once().await, 1);
    assert_eq!(ts::data(engine, &next_key()).await.pure, [7]);
}

#[tokio::test]
async fn after_a_conflict_neither_is_there_and_both_can_be_tried_again() {
    let fixture = Fixture::new().await;
    let started = fixture.first.execution_versioned_transition;
    // Another commit on the first run, so that a close computed before it is too late.
    let timer = Work::<false> {
        deadline: 9,
        ..Default::default()
    };
    ts::stage(&fixture.engine, &fixture.first, &[timer]).await;
    let now = fixture.current().await.execution_versioned_transition;
    fixture.repo.conflicts.store(1, Ordering::SeqCst);
    // The first of these is refused before it comes to the store's conflict.
    for expected in [started, now] {
        let outcome = fixture.engine.update_and_start(close(expected), next());
        assert_eq!(outcome.await.unwrap(), CommitOutcome::Conflict);
        assert_eq!(
            fixture.lifecycle(&ts::key(0)).await,
            Some(LifecycleState::Running)
        );
        assert_eq!(fixture.lifecycle(&next_key()).await, None);
        assert_eq!(fixture.current().await.execution_key, ts::key(0));
        assert!(fixture.dispatched_for().is_empty());
        assert_eq!(fixture.engine.armed_timer(&ts::key(0)), Some(9));
    }
    let again = fixture.engine.update_and_start(close(now), next()).await;
    assert!(matches!(again, Ok(CommitOutcome::Applied(_))));
    assert_eq!(fixture.current().await.execution_key, next_key());
}

#[tokio::test]
async fn a_store_that_cannot_write_pairs_refuses_one_and_keeps_the_run() {
    let dispatched = ts::sink();
    let clock = Arc::new(AtomicI64::new(0));
    let engine = ts::engine(Arc::new(NoPairs::default()), clock, dispatched.clone());
    let first = ts::start(&engine, ts::key(0)).await;
    let at = first.execution_versioned_transition;
    let refused = engine.update_and_start(close(at), next()).await;
    let Err(ChasmError::Internal(message)) = refused else {
        panic!("no repetition helps, so it is neither a conflict nor an outage: {refused:?}");
    };
    assert!(
        message.contains("can't write a run's close and its next run together"),
        "{message}"
    );

    let key = ts::key(0);
    let current = engine
        .current_reference(&key.namespace_id, first.archetype_id, &key.business_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(current.execution_key, key);
    let read = engine.read_component(&key).await.unwrap();
    assert_eq!(read.execution_vt, at);
    assert!(engine.root_node(&next_key()).await.unwrap().is_none());
    assert_eq!(engine.armed_timer(&next_key()), None);
    assert!(dispatched.dispatched.lock().unwrap().is_empty());
}

#[tokio::test]
async fn only_the_current_run_can_be_followed() {
    let fixture = Fixture::new().await;
    let engine = &fixture.engine;
    let at = fixture.first.execution_versioned_transition;

    let itself = NewExecution {
        key: ts::key(0),
        ..next()
    };
    let elsewhere = NewExecution {
        key: ts::key(1),
        ..next()
    };
    for wrong in [itself, elsewhere] {
        let refused = engine.update_and_start(close(at), wrong).await;
        assert!(matches!(refused, Err(ChasmError::Internal(_))));
    }

    let owing = engine.update_and_start(owing(at, Work::default()), next());
    let CommitOutcome::Applied(owing) = owing.await.unwrap() else {
        panic!("nothing stood in the way");
    };
    let listed = fixture
        .repo
        .scan_current_executions(LifecycleState::Running, None, 10)
        .await
        .unwrap();
    let runs = listed
        .iter()
        .map(|row| (row.key.run_id.as_str(), row.replaced));
    assert_eq!(
        runs.collect::<BTreeMap<_, _>>(),
        BTreeMap::from([("next", false), ("run", true)])
    );

    let third = || NewExecution {
        key: ExecutionKey::new(next_key().namespace_id, next_key().business_id, "third"),
        ..next()
    };
    let replaced = engine
        .update_and_start(close(owing.execution_vt), third())
        .await;
    assert!(matches!(replaced, Err(ChasmError::BusinessIdConflict(_))));

    // It can still settle what it owes, but after that it is closed.
    let settled = engine.update_component(close(owing.execution_vt)).await;
    let Ok(CommitOutcome::Applied(settled)) = settled else {
        panic!("{settled:?}");
    };
    let closed = engine
        .update_and_start(close(settled.execution_vt), third())
        .await;
    assert!(matches!(closed, Err(ChasmError::ExecutionClosed)));
    assert_eq!(fixture.current().await.execution_key, next_key());
}
