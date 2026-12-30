//! What the store in memory tells the loops of the server that writes.

use proptest::prelude::*;

use super::{
    close_batch_tests::parent,
    outbound_tests::close,
    projection_accumulator_tests::{applied, fresh_transition},
    *,
};
use crate::{
    IntentKind, ScanBound,
    wakes::contract::{Backend, Ears, ScheduleTimes, World, each_write, now, step},
    write_budget::WriteBudget,
};

#[async_trait]
impl Backend for InMemoryStore {
    fn log(&self) -> &dyn ProjectionLog {
        self
    }

    fn leases(&self) -> &dyn LeaseRepository {
        self
    }

    fn schedules(&self) -> &dyn crate::schedule::ScheduleRepository {
        self
    }

    fn wakes(&self) -> Arc<StoreWakes> {
        InMemoryStore::wakes(self)
    }

    fn partitions(&self) -> u32 {
        16
    }

    async fn schedule_times(&self, namespace_id: NamespaceId) -> Result<Vec<ScheduleTimes>> {
        Ok(InMemoryStore::schedule_times(self, namespace_id).await)
    }

    async fn lose_derived_rows(&self, run: RunKey) -> Result<()> {
        let mut store = self.inner.lock().await;
        store.workflow_dispatch.remove(&run);
        store.activity_dispatch.retain(|(key, _), _| *key != run);
        store
            .outbound_operations
            .retain(|key, _| key.source_run != run);
        Ok(())
    }
}

/// The loops of the server that writes through `store`.
fn ears(store: &InMemoryStore) -> Ears {
    Ears::new(store.wakes(), 16, 1)
}

async fn start(store: &InMemoryStore) -> WorkflowState {
    let start = fresh_transition(RunKey::new());
    let run = start.next_state.run_key;
    let started = store.commit_transition(run, start, WriteFence::Unfenced);
    applied(started.await.unwrap())
}

#[tokio::test]
async fn each_write_wakes_its_part() {
    each_write(&InMemoryStore::default()).await.unwrap();
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(200))]

    // Feature: quiet-scanners, Property 2: What is written wakes its part, and nothing else
    #[test]
    fn what_is_written_wakes_its_part_and_nothing_else(
        steps in prop::collection::vec(step(), 1..14),
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        runtime.block_on(crate::pin_case(|| async {
            let store = InMemoryStore::default();
            let mut world = World::new(&store).await.unwrap();
            for step in &steps {
                Box::pin(world.step(step)).await.unwrap();
            }
        }));
    }
}

// A large batch of what a closed run leaves behind is split while the loop works on it. The
// loop reads on from where it is, so it has to come back for the pieces.
#[tokio::test]
async fn a_split_batch_wakes_the_stream_of_its_pieces() {
    let store = InMemoryStore::default();
    let budget = WriteBudget {
        rows: 8,
        bytes: 100_000,
    };
    store.set_outbound_write_budget(budget).await;
    let start = parent(30, 10, false);
    let run = start.next_state.run_key;
    let commit = async |transition| {
        let committed = store.commit_transition(run, transition, WriteFence::Unfenced);
        applied(committed.await.unwrap())
    };
    let open = commit(start).await;
    commit(close(&open)).await;
    let page = store.read_intent_page(ShardId(0), ScanBound::Capture, None, 100);
    let left = page.await.unwrap().rows.into_iter().map(|row| row.key);
    let batches: Vec<_> = left
        .filter(|key| key.kind == IntentKind::CloseBatch)
        .collect();
    assert!(!batches.is_empty());
    let ears = ears(&store);
    for key in batches {
        for (split, told) in [(true, 1), (false, 0)] {
            let expanded = store.expand_close_batch(key, WriteFence::Unfenced);
            assert_eq!(expanded.await.unwrap(), split);
            let kinds = ears.kinds();
            assert!(kinds.iter().all(|kind| kind == "Intent"), "{kinds:?}");
            assert_eq!(kinds.len(), told);
        }
    }
}

#[tokio::test]
async fn a_commit_that_lost_tells_nothing() {
    let store = InMemoryStore::default();
    let ears = ears(&store);
    let start = fresh_transition(RunKey::new());
    let run = start.next_state.run_key;
    store.inject_conflict(run, 1).await;
    let commit = || store.commit_transition(run, start.clone(), WriteFence::Unfenced);
    let lost = commit().await.unwrap();
    assert!(matches!(lost, CommitResult::Conflict { .. }));
    assert_eq!(ears.kinds(), BTreeSet::new());
    applied(commit().await.unwrap());
    assert!(!ears.kinds().is_empty());
}

// The commit waits for the store when its caller goes away, so it never gets there.
#[tokio::test]
async fn a_commit_whose_caller_goes_before_it_is_made_tells_nothing() {
    let store = InMemoryStore::default();
    let ears = ears(&store);
    store.stall_commits();
    assert!(now(start(&store)).is_none());
    store.resume_commits();
    assert_eq!(ears.kinds(), BTreeSet::new());
    assert!(store.inner.lock().await.runs.is_empty());
}

#[tokio::test]
async fn a_server_hears_only_of_its_own_commits() {
    let first = InMemoryStore::default();
    let second = first.clone().with_own_wakes();
    let (first_ears, second_ears) = (ears(&first), ears(&second));
    let run = start(&second).await.run_key;
    assert_eq!(first_ears.kinds(), BTreeSet::new());
    assert!(!second_ears.kinds().is_empty());
    // It is the same store all the same.
    assert_ne!(first.load_run(run).await.unwrap(), LoadedRun::Absent);
    // A clone of a handle belongs to the same server.
    start(&first.clone()).await;
    assert!(!first_ears.kinds().is_empty());
    assert_eq!(second_ears.kinds(), BTreeSet::new());
}

// A test holds the store that it hands to a server, and not the handle that the server makes
// of it.
#[test]
fn a_server_never_rests_if_its_store_was_told_so() {
    let store = InMemoryStore::default();
    assert!(store.clone().with_own_wakes().wakes().may_rest());
    store.wakes().never_rest();
    assert!(!store.with_own_wakes().wakes().may_rest());
}
