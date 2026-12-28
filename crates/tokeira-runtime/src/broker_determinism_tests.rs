//! Host-layout perturbations must not choose scheduled broker observations.

use super::*;
use proptest::prelude::*;
use std::{
    future::Future,
    sync::Mutex as StdMutex,
    task::{Context, Wake, Waker},
};
use tokeira_storage::test_hooks::{Hint, HintDelivery, TaskKey, activity::TaskActivity, in_task};
use tokeira_types::{NamespaceId, TaskQueueName, WorkerTaskClass, WorkerTaskOrigin};

#[derive(Debug, Default)]
struct Hints(StdMutex<Vec<Hint>>);

impl HintGate for Hints {
    fn send(&self, hint: Hint, delivery: HintDelivery) {
        self.0
            .lock()
            .expect("hint recorder lock poisoned")
            .push(hint);
        delivery.deliver();
    }
}

#[derive(Debug)]
struct RecordedWake {
    name: String,
    order: Arc<StdMutex<Vec<String>>>,
}

impl Wake for RecordedWake {
    fn wake(self: Arc<Self>) {
        self.order
            .lock()
            .expect("wake recorder lock poisoned")
            .push(self.name.clone());
    }
}

async fn shutdown_wakes(names: &[String], reverse: bool, activity: bool) -> Vec<String> {
    let owner = crate::RuntimeShutdownHandle::manual();
    owner.set_activity(Some(TaskActivity::default()));
    let workflow = InMemoryBroker::default().with_hint_gate(None, owner.clone());
    let activities = InMemoryActivityBroker::default().with_hint_gate(None, owner);
    let order = Arc::new(StdMutex::new(Vec::new()));
    let mut pending = Vec::new();
    let mut names = names.to_vec();
    if reverse {
        names.reverse();
    }
    for name in names {
        let queue = QueueKey {
            namespace_id: NamespaceId(uuid::Uuid::nil()),
            task_queue: TaskQueueName(name.clone()),
            task_kind: if activity {
                tokeira_types::TaskKind::Activity
            } else {
                tokeira_types::TaskKind::Workflow
            },
            deployment: None,
            build_id: None,
        };
        let notify = Arc::new(Notify::new());
        let mut future = Box::pin(notify.clone().notified_owned());
        let waker = Waker::from(Arc::new(RecordedWake {
            name,
            order: order.clone(),
        }));
        assert!(
            future
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        pending.push(future);
        if activity {
            activities.inner.lock().await.wakes.insert(queue, notify);
        } else {
            workflow.inner.lock().await.wakes.insert(queue, notify);
        }
    }
    let namespace = NamespaceId(uuid::Uuid::nil());
    let queue = TaskQueueName("sticky".into());
    let worker = WorkerIdentity("worker".into());
    if activity {
        activities.deny_worker(namespace, queue, worker).await;
    } else {
        workflow.deny_worker(namespace, queue, worker).await;
    }
    order.lock().expect("wake recorder lock poisoned").clone()
}

async fn sticky_queries(names: &[String], reverse: bool) -> Vec<String> {
    let owner = crate::RuntimeShutdownHandle::manual();
    owner.set_activity(Some(TaskActivity::default()));
    let broker = InMemoryBroker::default().with_hint_gate(None, owner);
    let sticky = QueueKey {
        namespace_id: NamespaceId(uuid::Uuid::nil()),
        task_queue: TaskQueueName("sticky".into()),
        task_kind: tokeira_types::TaskKind::Workflow,
        deployment: None,
        build_id: None,
    };
    let worker = WorkerIdentity("worker".into());
    let mut names = names.to_vec();
    if reverse {
        names.reverse();
    }
    let mut waiting = Vec::new();
    for name in names {
        let queue = QueueKey {
            task_queue: TaskQueueName(format!("normal-{name}")),
            ..sticky.clone()
        };
        let (response_tx, response_rx) = oneshot::channel();
        let task = QueryTask {
            claim: None,
            required_barrier: 0,
            priority_key: 0,
            run_key: RunKey(uuid::Uuid::nil()),
            query_type: name,
            query_args: Default::default(),
            origin: WorkerTaskOrigin::from_queue_key(
                &queue,
                queue.task_queue.clone(),
                WorkerTaskClass::Query,
            ),
            queue: queue.clone(),
            sticky_preferred: Some(worker.clone()),
            sticky_queue: Some(sticky.task_queue.clone()),
            deadline: broker.clock.now() + time::Duration::minutes(1),
            response_tx,
        };
        broker.record_workflow_poller(&sticky, &worker).await;
        waiting.push((broker.publish_query_task(task).await, response_rx));
    }
    let mut observed = Vec::new();
    while let Some(task) = broker.try_take_query(&sticky, &worker).await {
        observed.push(task.query_type);
    }
    observed
}

/// What two new tasks tell the polls of their queue and of its aliases, and then what
/// both tell when they come back together from polls that went away.
async fn alias_hints(names: &[String], reverse: bool) -> [Vec<Hint>; 2] {
    let owner = crate::RuntimeShutdownHandle::manual();
    owner.set_activity(Some(TaskActivity::default()));
    let hints = Arc::new(Hints::default());
    let (broker, _) = super::admission_tests::fixture();
    let broker = broker.with_hint_gate(Some(hints.clone()), owner);
    let queue = QueueKey {
        namespace_id: NamespaceId(uuid::Uuid::nil()),
        task_queue: TaskQueueName("normal".into()),
        task_kind: tokeira_types::TaskKind::Workflow,
        deployment: None,
        build_id: None,
    };
    let mut aliases = names.to_vec();
    if reverse {
        aliases.reverse();
    }
    {
        let mut state = broker.inner.lock().await;
        for name in aliases {
            let alias = QueueKey {
                task_queue: TaskQueueName(name),
                ..queue.clone()
            };
            state.wakes.insert(alias.clone(), Arc::new(Notify::new()));
            state
                .normal_alias_wakes
                .entry(queue.clone())
                .or_default()
                .insert(alias);
        }
    }
    let heard = || std::mem::take(&mut *hints.0.lock().expect("hint recorder lock poisoned"));
    in_task(TaskKey::root("publication"), async {
        for id in 0..2 {
            let task = DispatchableWorkflowTask {
                run_key: RunKey(uuid::Uuid::from_u128(id)),
                queue: queue.clone(),
                logical_seq: LogicalTaskSeq::ONE,
                sticky_preferred: None,
                normal_queue: None,
                sticky_deadline: None,
                priority: None,
                order: None,
            };
            broker.publish_workflow_task(task, None).await;
        }
    })
    .await;
    let published = heard();
    in_task(TaskKey::root("return"), async {
        let worker = WorkerIdentity("worker".into());
        let mut taken = Vec::new();
        for _ in 0..2 {
            let take = broker.try_take(&queue, None, false, &worker, None, Instant::now());
            let took = take.await.expect("the take is answered");
            taken.push(took.expect("a task is ready"));
        }
        for (task, stamp) in taken {
            drop(broker.start_taken(task, &stamp, |_| std::future::pending::<()>()));
        }
        broker.expire_offers(Instant::now()).await;
    })
    .await;
    [published, heard()]
}

// Feature: conformance-harness, Property 1
// Shutdown wakes retain full queue order across independent map layouts.
proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]
    #[test]
    fn shutdown_wakes_ignore_hash_insertion_order(names in prop::collection::btree_set("[a-z]{1,8}", 2..12)) {
        let names: Vec<_> = names.into_iter().collect();
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        for activity in [false, true] {
            let (first, second) = runtime.block_on(async {
                (shutdown_wakes(&names, false, activity).await, shutdown_wakes(&names, true, activity).await)
            });
            prop_assert_eq!(&first, &names);
            prop_assert_eq!(first, second);
        }
    }
}

/// The queues in the order in which their Nexus polls are woken when the node
/// stops.
async fn stopped_nexus_polls(names: &[String], reverse: bool) -> Vec<String> {
    let broker = crate::NexusTaskBroker::default();
    let order = Arc::new(StdMutex::new(Vec::new()));
    let mut names = names.to_vec();
    if reverse {
        names.reverse();
    }
    let mut polls = Vec::new();
    for name in names {
        let queue = TaskQueueName(name.clone());
        let mut poll = Box::pin(broker.poll(
            NamespaceId(uuid::Uuid::nil()),
            queue,
            Duration::from_secs(60),
        ));
        let waker = Waker::from(Arc::new(RecordedWake {
            name,
            order: order.clone(),
        }));
        assert!(
            poll.as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        polls.push(poll);
    }
    broker.stop_polls().await;
    order.lock().expect("wake recorder lock poisoned").clone()
}

// A node that stops ends its Nexus polls in one order, whatever order its map of
// queues has.
proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]
    #[test]
    fn a_stop_wakes_nexus_polls_in_the_order_of_their_queues(names in prop::collection::btree_set("[a-z]{1,8}", 2..12)) {
        let names: Vec<_> = names.into_iter().collect();
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        for reverse in [false, true] {
            let woken = runtime.block_on(stopped_nexus_polls(&names, reverse));
            prop_assert_eq!(&woken, &names);
        }
    }
}

// Feature: conformance-harness, Property 1
// A shared sticky queue selects the same queries regardless of normal-map layout.
proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]
    #[test]
    fn sticky_queries_ignore_hash_insertion_order(names in prop::collection::btree_set("[a-z]{1,8}", 2..12)) {
        let names: Vec<_> = names.into_iter().collect();
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let (first, second) = runtime.block_on(async {
            (sticky_queries(&names, false).await, sticky_queries(&names, true).await)
        });
        prop_assert_eq!(&first, &names);
        prop_assert_eq!(first, second);
    }
}

// Feature: conformance-harness, Property 1
// Opposite set insertion orders preserve the complete ordered notification trace.
proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]
    #[test]
    fn alias_hints_ignore_hash_insertion_order(names in prop::collection::btree_set("[a-z]{1,8}", 2..12)) {
        let names: Vec<_> = names.into_iter().collect();
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let (first, second) = runtime.block_on(async {
            (alias_hints(&names, false).await, alias_hints(&names, true).await)
        });
        // Each new task wakes its polls. Tasks that come back together wake them once.
        for (hints, times) in first.iter().zip([2, 1]) {
            let told = |kind: &str| hints.iter().filter(|hint| hint.kind == kind).count();
            prop_assert_eq!(told("workflow_poller"), times);
            prop_assert_eq!(told("workflow_alias_poller"), times * names.len());
        }
        // That one wake-up names all the work that the two new tasks named to these polls.
        let [published, returned] = &first;
        for hint in returned.iter().filter(|hint| hint.kind.ends_with("_poller")) {
            let to_them = |new: &&Hint| new.kind == hint.kind && new.recipient == hint.recipient;
            let mut work = Vec::new();
            for key in published.iter().filter(to_them).flat_map(|new| &new.work) {
                if !work.contains(key) {
                    work.push(key.clone());
                }
            }
            prop_assert_eq!(&hint.work, &work);
        }
        prop_assert_eq!(first, second);
    }
}
