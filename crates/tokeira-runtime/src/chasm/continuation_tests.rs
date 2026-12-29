//! The close of a run and the run that follows it, committed as one.

use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    },
};

use prost::Message;
use tokeira_chasm::{
    ChasmError, ComponentRef, ExecutionKey, LifecycleState, Task, VersionedTransition,
    task_type_id_for_fqn,
};
use tokeira_storage::ChasmNodeRepository;

use super::{
    ChasmEngine, CollectingDispatchSink, CommitOutcome, Engine, NewExecution, StagedTask,
    UpdateRequest,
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

impl Fixture {
    async fn new() -> Self {
        let repo = Arc::new(ConflictingStore::default());
        let dispatched = ts::sink();
        let clock = Arc::new(AtomicI64::new(0));
        let engine = ts::engine(repo.clone(), clock, dispatched.clone());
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

    // A run that has ended for its clients, with work left for others.
    let owing = UpdateRequest {
        new_root_data: Data::default().encode_to_vec(),
        new_lifecycle: LifecycleState::Running,
        tasks: vec![staged(Work::<true>::default())],
        ..close(at)
    };
    let CommitOutcome::Applied(owing) = engine.update_and_start(owing, next()).await.unwrap()
    else {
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
