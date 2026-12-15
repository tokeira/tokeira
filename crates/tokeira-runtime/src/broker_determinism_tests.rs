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
    for name in names {
        let queue = QueueKey {
            task_queue: TaskQueueName(format!("normal-{name}")),
            ..sticky.clone()
        };
        let (response_tx, _) = oneshot::channel();
        let task = QueryTask {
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
            sticky_deadline: None,
            deadline: OffsetDateTime::UNIX_EPOCH,
            response_tx,
        };
        broker
            .inner
            .lock()
            .await
            .query_ready
            .insert(queue, VecDeque::from([task]));
    }
    let mut observed = Vec::new();
    while let Some(task) = broker.try_take_query(&sticky, &worker).await {
        observed.push(task.query_type);
    }
    observed
}

async fn alias_hints(names: &[String], reverse: bool) -> Vec<Hint> {
    let owner = crate::RuntimeShutdownHandle::manual();
    owner.set_activity(Some(TaskActivity::default()));
    let hints = Arc::new(Hints::default());
    let broker = InMemoryBroker::default().with_hint_gate(Some(hints.clone()), owner);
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
    in_task(
        TaskKey::root("publication"),
        broker.publish_workflow_task(
            DispatchableWorkflowTask {
                run_key: RunKey(uuid::Uuid::nil()),
                queue,
                logical_seq: LogicalTaskSeq::ONE,
                sticky_preferred: None,
                normal_queue: None,
                sticky_deadline: None,
                priority: None,
                order: None,
            },
            None,
        ),
    )
    .await;
    hints.0.lock().expect("hint recorder lock poisoned").clone()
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
        prop_assert_eq!(first.iter().filter(|hint| hint.kind == "workflow_alias_poller").count(), names.len());
        prop_assert_eq!(first, second);
    }
}
