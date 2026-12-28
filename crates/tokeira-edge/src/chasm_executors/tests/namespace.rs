//! A deleted namespace takes every execution with it, whatever that still has to do.

use tokeira_chasm::{BusinessIdConflictPolicy as Conflict, BusinessIdReusePolicy as Reuse};
use tokeira_storage::test_hooks::{
    ResourceKey, StoreCall, StoreCompletion, StoreDecision, StoreFault, StoreHook, TaskKey,
    in_task, repository::HookedRepository,
};
use tokeira_types::NamespaceId;
use tokio_util::sync::CancellationToken;

use super::{
    reuse::{Close, closed, in_the_scan, start, start_again},
    *,
};
use crate::{
    chasm_activity::DELETION_PAGE,
    operator_service::{NamespaceDeletionApi, WholeNamespace},
};

const NEIGHBOUR: &str = "00000000-0000-0000-0000-000000000002";

fn id(namespace: &str) -> NamespaceId {
    NamespaceId(namespace.parse().unwrap())
}

async fn delete_namespace(
    fixture: &Fixture,
    stopping: &CancellationToken,
) -> anyhow::Result<usize> {
    let deletion = fixture.bridge.delete_namespace(id(NAMESPACE), stopping);
    deletion.await
}

/// Start an activity that has an ID of its own.
async fn open(fixture: &Fixture, namespace: &str, activity_id: &str) -> ExecutionKey {
    let mut request = start("run", Reuse::AllowDuplicate, Conflict::Fail);
    request.namespace_id = namespace.into();
    request.activity_id = activity_id.into();
    let outcome = fixture.bridge.start(request).await.unwrap();
    outcome.reference.execution_key
}

/// The namespace and the business ID of each run in the store.
async fn stored(store: &Arc<dyn ChasmNodeRepository>) -> Vec<(String, String)> {
    let runs = store.scan_executions().await.unwrap();
    runs.into_iter()
        .map(|(key, _)| (key.namespace_id, key.business_id))
        .collect()
}

/// v1.32.0 deletes an execution without closing it and without waiting for what it
/// still has to do (`service/worker/deletenamespace/deleteexecutions/activities.go:189-215`,
/// `service/history/api/forcedeleteworkflowexecution/api.go @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_deleted_namespace_takes_every_execution_with_it() {
    let fixture = Fixture::delivering();
    // A run whose callback is on its way, the run that took its ID, a component's
    // execution, and more activities than one listing returns.
    closed(&fixture, "old", SILENT, Close::Completed).await;
    start_again(&fixture, "new").await;
    fixture.parent(staged_request(), false).await;
    for n in 0..DELETION_PAGE {
        open(&fixture, NAMESPACE, &format!("many-{n}")).await;
    }
    fixture.parent_in(NEIGHBOUR, staged_request(), false).await;
    open(&fixture, NEIGHBOUR, "activity").await;
    fixture.let_it_send().await;
    assert_eq!(fixture.calls(), 1);

    let stopping = CancellationToken::new();
    let deleted = delete_namespace(&fixture, &stopping).await.unwrap();
    assert_eq!(deleted, DELETION_PAGE + 3);
    let neighbour = ["activity", "parent"].map(|id| (NEIGHBOUR.to_owned(), id.to_owned()));
    assert_eq!(stored(&fixture.store).await, neighbour);
    // With the pointers went the row of the replaced run.
    assert_eq!(in_the_scan(&fixture).await, 2);
    assert_eq!(delete_namespace(&fixture, &stopping).await.unwrap(), 0);

    // The attempt that was under way comes back without a result, and none follows.
    tokio::time::advance(std::time::Duration::from_secs(3_600)).await;
    fixture.let_it_send().await;
    fixture.rebuild().await;
    fixture.let_it_send().await;
    assert_eq!(fixture.calls(), 1);
    assert_eq!(stored(&fixture.store).await, neighbour);
}

/// What another server does just before the first deletion is written.
#[derive(Debug)]
enum Meanwhile {
    Finishes(Arc<ActivityBridge>, ExecutionKey),
    Deletes(Arc<ActivityBridge>),
}

/// Refuses to load one activity, or stops the server as a deletion is being written, or
/// lets another server write first.
#[derive(Debug, Default)]
struct Trouble {
    unreadable: Mutex<Option<&'static str>>,
    stops: Mutex<Option<CancellationToken>>,
    meanwhile: Mutex<Option<Meanwhile>>,
    deletions: AtomicI64,
}

#[async_trait]
impl StoreHook for Trouble {
    async fn before(&self, call: &StoreCall) -> StoreDecision {
        if call.method == "delete_execution" {
            self.deletions.fetch_add(1, Ordering::SeqCst);
            if let Some(stopping) = &*self.stops.lock().unwrap() {
                stopping.cancel();
            }
            let meanwhile = self.meanwhile.lock().unwrap().take();
            match meanwhile {
                Some(Meanwhile::Finishes(other, key)) => {
                    let done = other.record_completed(key, Vec::new(), "worker".into());
                    done.await.unwrap();
                }
                Some(Meanwhile::Deletes(other)) => {
                    let all = CancellationToken::new();
                    let deleted = other.delete_namespace(id(NAMESPACE), &all).await;
                    assert_eq!(deleted.unwrap(), 3);
                }
                None => {}
            }
        }
        let unreadable = *self.unreadable.lock().unwrap();
        let names = |key: &ResourceKey, id: &str| matches!(key, ResourceKey::Named { key, .. } if key.contains(&format!("/{id}/")));
        if call.method == "load_execution"
            && let Some(id) = unreadable
            && call.resources.iter().any(|key| names(key, id))
        {
            return StoreDecision::Fault(StoreFault::TimeoutBeforeApply);
        }
        StoreDecision::Apply
    }

    fn after(&self, _: &StoreCall, _: &StoreCompletion) {}

    fn synchronous(&self, _: &StoreCall, _: &StoreCompletion) {}
}

/// A server on a store with trouble, and three open activities in the namespace.
async fn in_trouble() -> (Fixture, Arc<dyn ChasmNodeRepository>, Arc<Trouble>) {
    let store: Arc<dyn ChasmNodeRepository> = Arc::new(InMemoryChasmNodeStore::new());
    let trouble = Arc::new(Trouble::default());
    let hooked = Arc::new(HookedRepository::new(store.clone(), trouble.clone()));
    let clock = Arc::new(AtomicI64::new(100 * SEC));
    let fixture = Fixture::on(hooked, clock, None, false, Default::default());
    for id in ["a", "b", "c"] {
        open(&fixture, NAMESPACE, id).await;
    }
    (fixture, store, trouble)
}

#[tokio::test(start_paused = true)]
async fn a_stopped_deletion_finishes_its_execution_and_another_server_goes_on() {
    in_task(TaskKey::root("deletion"), async {
        let (fixture, store, trouble) = in_trouble().await;
        let stopping = CancellationToken::new();
        *trouble.stops.lock().unwrap() = Some(stopping.clone());
        assert_eq!(delete_namespace(&fixture, &stopping).await.unwrap(), 1);
        assert_eq!(stored(&store).await.len(), 2);
        assert_eq!(delete_namespace(&fixture, &stopping).await.unwrap(), 0);

        let next = Fixture::on(
            store.clone(),
            fixture.clock,
            None,
            false,
            Default::default(),
        );
        let stopping = CancellationToken::new();
        assert_eq!(delete_namespace(&next, &stopping).await.unwrap(), 2);
        assert!(stored(&store).await.is_empty());
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn an_execution_that_stays_keeps_its_namespace_but_not_the_others() {
    in_task(TaskKey::root("deletion"), async {
        let (fixture, store, trouble) = in_trouble().await;
        *trouble.unreadable.lock().unwrap() = Some("b");
        let stopping = CancellationToken::new();
        assert!(delete_namespace(&fixture, &stopping).await.is_err());
        assert_eq!(stored(&store).await, [(NAMESPACE.into(), "b".into())]);

        *trouble.unreadable.lock().unwrap() = None;
        assert_eq!(delete_namespace(&fixture, &stopping).await.unwrap(), 1);
        assert!(stored(&store).await.is_empty());
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn what_another_server_finishes_or_deletes_first_is_no_failure() {
    in_task(TaskKey::root("deletion"), async {
        for deletes in [false, true] {
            let (fixture, store, trouble) = in_trouble().await;
            let clock = fixture.clock.clone();
            let other = Fixture::on(store.clone(), clock, None, false, Default::default());
            let bridge = other.bridge.clone();
            let meanwhile = if deletes {
                Meanwhile::Deletes(bridge)
            } else {
                let (first, _) = store.scan_executions().await.unwrap().remove(0);
                let started =
                    bridge.record_started(first.clone(), other.engine.now(), "worker".into());
                started.await.unwrap();
                Meanwhile::Finishes(bridge, first)
            };
            *trouble.meanwhile.lock().unwrap() = Some(meanwhile);
            let stopping = CancellationToken::new();
            assert_eq!(delete_namespace(&fixture, &stopping).await.unwrap(), 3);
            assert!(stored(&store).await.is_empty());
            // The first one was no longer as it had been read, so it was deleted again.
            assert_eq!(trouble.deletions.load(Ordering::SeqCst), 4, "{deletes}");
        }
    })
    .await;
}

/// Has no workflow runs. While it looks for them, a client that asks another server
/// starts an activity, as long as one is left in `starts`. Or it has one that can't be
/// deleted, as long as that is `stuck`.
struct LateStarts {
    fixture: Arc<Fixture>,
    starts: Mutex<Vec<&'static str>>,
    stuck: Mutex<bool>,
    passes: AtomicI64,
}

impl LateStarts {
    fn new(starts: Vec<&'static str>, stuck: bool) -> (Arc<Self>, WholeNamespace) {
        let fixture = Arc::new(Fixture::new(None, false, Default::default()));
        let components = fixture.bridge.clone();
        let runs = Arc::new(Self {
            fixture,
            starts: Mutex::new(starts),
            stuck: Mutex::new(stuck),
            passes: AtomicI64::new(0),
        });
        let whole = WholeNamespace {
            runs: runs.clone(),
            components,
        };
        (runs, whole)
    }
}

#[async_trait]
impl NamespaceDeletionApi for LateStarts {
    async fn reclaim_namespace_runs(
        &self,
        _: NamespaceId,
        _: &CancellationToken,
    ) -> anyhow::Result<()> {
        self.passes.fetch_add(1, Ordering::SeqCst);
        let late = self.starts.lock().unwrap().pop();
        if let Some(id) = late {
            open(&self.fixture, NAMESPACE, id).await;
        }
        anyhow::ensure!(!*self.stuck.lock().unwrap(), "a run can't be deleted");
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn a_namespace_is_empty_when_a_whole_pass_finds_nothing() {
    let (runs, whole) = LateStarts::new(vec!["late", "later"], false);
    let stopping = CancellationToken::new();
    let reclaim = whole.reclaim_namespace_runs(id(NAMESPACE), &stopping);
    reclaim.await.unwrap();
    assert!(stored(&runs.fixture.store).await.is_empty());
    assert_eq!(runs.passes.load(Ordering::SeqCst), 3);
}

#[tokio::test(start_paused = true)]
async fn a_workflow_that_stays_keeps_its_namespace_but_not_the_activities() {
    let (runs, whole) = LateStarts::new(vec!["activity"], true);
    let stopping = CancellationToken::new();
    let reclaim = whole.reclaim_namespace_runs(id(NAMESPACE), &stopping);
    assert!(reclaim.await.is_err());
    assert!(stored(&runs.fixture.store).await.is_empty());

    *runs.stuck.lock().unwrap() = false;
    let reclaim = whole.reclaim_namespace_runs(id(NAMESPACE), &stopping);
    reclaim.await.unwrap();
}
