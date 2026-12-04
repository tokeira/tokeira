//! Registry bucket placement cannot order scheduled retirement notifications.

use super::{
    tests::{Homes, home},
    *,
};
use proptest::prelude::*;
use tokeira_storage::{
    InMemoryStore,
    test_hooks::{Hint, HintDelivery, TaskKey, activity::TaskActivity, in_task},
};
use tokeira_types::{NamespaceId, TaskKind, TaskQueueName};

#[derive(Debug, Default)]
struct Hints(Mutex<Vec<Hint>>);

impl HintGate for Hints {
    fn send(&self, hint: Hint, delivery: HintDelivery) {
        self.0
            .lock()
            .expect("hint recorder lock poisoned")
            .push(hint);
        delivery.deliver();
    }
}

async fn retire_hints(names: &[String], reverse: bool) -> Vec<Hint> {
    let store = Arc::new(InMemoryStore::default());
    let home = home(0);
    let homes = Arc::new(Homes(Mutex::new(home.clone())));
    let shutdown = crate::RuntimeShutdownHandle::manual();
    shutdown.set_activity(Some(TaskActivity::default()));
    let hints = Arc::new(Hints::default());
    let broker = InMemoryBroker::with_discovery(homes.clone())
        .with_hint_gate(Some(hints.clone()), shutdown.clone());
    let registry = DiscoveryRegistry::default();
    for name in names {
        let queue = QueueKey {
            namespace_id: NamespaceId(uuid::Uuid::nil()),
            task_queue: TaskQueueName(name.clone()),
            task_kind: TaskKind::Workflow,
            deployment: None,
            build_id: None,
        };
        drop(registry.register_poll(queue, home.clone(), Instant::now()));
    }
    {
        let mut state = registry.state.lock().expect("registry lock poisoned");
        let mut entries: Vec<_> = state.ranges.drain().collect();
        entries.sort_by(|(a, _), (b, _)| crate::broker::compare_queues(&a.queue, &b.queue));
        if reverse {
            entries.reverse();
        }
        state.ranges = entries.into_iter().collect();
    }
    let mut pass = DiscoveryPass::new(
        WorkflowSource {
            repo: store.clone(),
            registry: Arc::new(RwLock::new(None)),
        },
        registry,
        broker,
        crate::activity_discovery::ActivityDiscovery {
            source: Arc::new(crate::activity_discovery::ActivitySource {
                repo: store,
                registry: Arc::new(RwLock::new(None)),
                owner: Arc::new(RwLock::new(crate::shard::ShardOwner::new(1))),
            }),
            registry: crate::activity_discovery::ActivityDiscoveryRegistry::default(),
            broker: crate::InMemoryActivityBroker::with_discovery(homes),
            clock: Arc::new(crate::test_clock::TestClock::new()),
        },
        shutdown.cancellation_token(),
        Some(shutdown.clone()),
    );
    tokio::time::advance(IDLE_GRACE).await;
    in_task(TaskKey::root("discovery"), pass.run_once()).await;
    pass.join().await;
    shutdown.begin_shutdown();
    shutdown.join().await;
    hints.0.lock().expect("hint recorder lock poisoned").clone()
}

// Feature: conformance-harness, Property 1
// Opposite insertion orders preserve retirement's full notification identities and order.
proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]
    #[test]
    fn retirement_hints_ignore_hash_insertion_order(names in prop::collection::btree_set("[a-z]{1,8}", 2..12)) {
        let names: Vec<_> = names.into_iter().collect();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all().start_paused(true).build().unwrap();
        let (first, second) = runtime.block_on(async {
            (retire_hints(&names, false).await, retire_hints(&names, true).await)
        });
        prop_assert_eq!(first.len(), names.len());
        prop_assert_eq!(first, second);
    }
}
