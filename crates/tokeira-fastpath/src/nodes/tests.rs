use tokeira_chasm::{
    LifecycleState::{Completed, Running},
    NodeMetadata,
};
use tokeira_storage::fast_path::InMemoryFastPathStore;

use super::*;
use crate::{
    residents::Residents,
    testing::{ARCHETYPE, NAMESPACE, NoCopies, metadata, segments_of},
};

/// The logs of one store as the engine sees them.
struct Engine {
    store: InMemoryFastPathStore,
    logs: Arc<Logs>,
    nodes: LogNodes,
}

/// What came of a commit, and what the log said of it.
type Came = (Result<NodePersistOutcome>, Option<WriteError>);

fn key(run: u128) -> ExecutionKey {
    ExecutionKey::new(NAMESPACE, "workflow", Uuid::from_u128(run).to_string())
}

/// The root's `n`th version, made from the one before it.
fn root(n: u32, state: LifecycleState) -> NodeWrite {
    let version = |n| metadata(n, Some(state)).versioned_transition;
    NodeWrite {
        encoded_path: ROOT.to_vec(),
        node: ChasmNode {
            metadata: NodeMetadata {
                initial_versioned_transition: version(1),
                ..metadata(n, Some(state))
            },
            data: Some(format!("version {n}").into_bytes()),
        },
        expected: match n {
            1 => ExpectedVersion::Absent,
            _ => ExpectedVersion::Vt(version(n - 1)),
        },
    }
}

fn pointer(run: u128, status: LifecycleState) -> CurrentRun {
    CurrentRun {
        run_id: key(run).run_id,
        request_id: String::new(),
        status,
        vt_epoch: metadata(1, None).initial_versioned_transition,
    }
}

impl Engine {
    async fn new() -> Self {
        let store = InMemoryFastPathStore::default();
        let residents = Residents::default();
        let logs = Logs::new(
            Arc::new(store.clone()),
            Arc::new(NoCopies),
            residents,
            || true,
        );
        logs.open();
        logs.ready().await.unwrap();
        let nodes = LogNodes::new(logs.clone());
        Self { store, logs, nodes }
    }

    async fn locked<T>(&self, change: impl Future<Output = T>) -> (T, Option<WriteError>) {
        let (log, _) = place(&key(1)).unwrap();
        let id = id_hash(NAMESPACE, ARCHETYPE, "workflow");
        let guard = self.logs.lock(log, &[id]).await.unwrap();
        committing(guard, change).await
    }

    async fn create(&self, run: u128, expected: Option<CurrentRun>) -> Came {
        let batch = vec![root(1, Running)];
        let current = pointer(run, Running);
        let key = key(run);
        let create = self
            .nodes
            .persist_new_execution(&key, ARCHETYPE, batch, current, expected);
        self.locked(create).await
    }

    async fn change(&self, run: u128, write: NodeWrite) -> Came {
        let key = key(run);
        self.locked(self.nodes.persist_dirty(&key, vec![write]))
            .await
    }

    async fn close_and_start(&self, close: NodeWrite, closing: CurrentRun, next: u128) -> Came {
        let batch = vec![root(1, Running)];
        let current = pointer(next, Running);
        let key = key(next);
        let continues =
            self.nodes
                .persist_continuation(&key, ARCHETYPE, vec![close], batch, current, closing);
        self.locked(continues).await
    }

    /// How many segments the log of the workflow has.
    async fn segments(&self) -> usize {
        let (log, _) = place(&key(1)).unwrap();
        segments_of(&self.store, log).await.len()
    }
}

fn applied(came: Came) {
    assert_eq!(came.0.unwrap(), NodePersistOutcome::Applied);
    assert_eq!(came.1, None);
}

// The engine commits only what it made from what memory has. Anything else is a conflict, for which
// it reads again, and nothing is written.
#[tokio::test(start_paused = true)]
async fn only_a_change_of_what_memory_has_is_written() {
    let engine = Engine::new().await;
    let runs = |run| Some(pointer(run, Running));
    applied(engine.create(1, None).await);
    applied(engine.change(1, root(2, Running)).await);
    let written = engine.segments().await;
    let refused = [
        engine.create(1, runs(1)).await,
        engine.create(2, None).await,
        engine.create(2, runs(3)).await,
        engine.change(1, root(2, Running)).await,
        engine.change(1, root(1, Running)).await,
        engine.change(9, root(3, Running)).await,
        engine
            .close_and_start(root(2, Completed), pointer(1, Running), 2)
            .await,
        engine
            .close_and_start(root(3, Completed), pointer(9, Running), 2)
            .await,
        engine
            .close_and_start(root(3, Completed), pointer(1, Running), 1)
            .await,
    ];
    for (n, (outcome, refused)) in refused.into_iter().enumerate() {
        let outcome = outcome.unwrap();
        assert!(
            matches!(outcome, NodePersistOutcome::Conflict { .. }),
            "{n}: {outcome:?}"
        );
        assert_eq!(refused, None);
    }
    assert_eq!(engine.segments().await, written);

    applied(
        engine
            .close_and_start(root(3, Completed), pointer(1, Running), 2)
            .await,
    );
    let current = engine
        .nodes
        .current_run(NAMESPACE, ARCHETYPE, "workflow")
        .await;
    assert_eq!(current.unwrap(), runs(2));
    let nodes = engine.nodes.load_execution(&key(1)).await.unwrap();
    assert_eq!(nodes, [(ROOT.to_vec(), root(3, Completed).node)]);
}

// Without the lock two changes could come from the same state, so that is a defect of the caller.
#[tokio::test(start_paused = true)]
async fn a_commit_needs_the_lock_of_its_workflow_id() {
    let engine = Engine::new().await;
    applied(engine.create(1, None).await);
    let written = engine.segments().await;
    let change = async |n| {
        let batch = vec![root(n, Running)];
        engine.nodes.persist_dirty(&key(1), batch).await
    };
    change(2).await.unwrap_err();
    let (twice, refused) = engine
        .locked(async { (change(2).await, change(3).await) })
        .await;
    assert_eq!(twice.0.unwrap(), NodePersistOutcome::Applied);
    twice.1.unwrap_err();
    assert_eq!(refused, None);
    assert_eq!(engine.segments().await, written + 1);
}

// The engine makes a text of what its store says. The caller hears what it was.
#[tokio::test(start_paused = true)]
async fn the_caller_hears_why_the_log_took_nothing() {
    let engine = Engine::new().await;
    applied(engine.create(1, None).await);
    let without_a_root = NodeWrite {
        encoded_path: b"child".to_vec(),
        expected: ExpectedVersion::Absent,
        ..root(1, Running)
    };
    let (outcome, refused) = engine.change(1, without_a_root).await;
    outcome.unwrap_err();
    assert!(
        matches!(refused, Some(WriteError::ChangeRefused(_))),
        "{refused:?}"
    );
    engine.logs.shut_down().await;
    let (outcome, refused) = {
        let guard = engine.logs.residents().lock(0, &[]).await;
        let key = key(1);
        let batch = vec![root(2, Running)];
        committing(guard, engine.nodes.persist_dirty(&key, batch)).await
    };
    outcome.unwrap_err();
    assert!(
        matches!(refused, Some(WriteError::Stopped(_))),
        "{refused:?}"
    );
}
