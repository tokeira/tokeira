//! Registration order, queue membership and the lifetime of a held poll.

use super::*;
use tokio::time::Instant as TokioInstant;

fn poll(ns: NamespaceId) -> RegisterPolledDeployment {
    register_polled_cmd(ns, "d", "b", "q", DeploymentTaskQueueType::Workflow)
}

#[tokio::test]
async fn zero_queue_limit_keeps_the_inactive_version_without_a_delivery() {
    let (registry, store) = registry_with_store();
    let ns = NamespaceId::new();
    let key = deployment_key(ns, "d");
    let refusal = RegistryError::RegistrationLimitReached(
        "cannot add task queue q since maximum number of task queues (0) have been registered in deployment".into(),
    );
    assert_eq!(
        registry.register_worker(poll(ns), 0).await,
        Err(refusal.clone())
    );
    let started = store.load_deployment(&key).await.unwrap().unwrap();
    let version = &started.versions[&BuildId("b".into())];
    assert_eq!(version.status, WorkerDeploymentVersionStatus::Inactive);
    assert!(version.polled_task_queues.is_empty());
    assert!(started.queue_routing.is_empty());
    assert_eq!(registry.register_worker(poll(ns), 0).await, Err(refusal));
    assert_eq!(store.load_deployment(&key).await.unwrap().unwrap(), started);
    registry.register_worker(poll(ns), 1).await.unwrap();
    assert_eq!(
        store
            .load_deployment(&key)
            .await
            .unwrap()
            .unwrap()
            .queue_routing
            .len(),
        1
    );
}

#[tokio::test(start_paused = true)]
async fn queue_limit_counts_each_version_across_deployments_of_one_family_and_type() {
    let (registry, store) = registry_with_store();
    let ns = NamespaceId::new();
    for name in ["first", "second"] {
        let mut record = auto_created_deployment(ns, &DeploymentName(name.into()), registry.now());
        for i in 0..100 {
            let mut version = stored_version(&format!("build-{i}"));
            version.status = WorkerDeploymentVersionStatus::Inactive;
            version.polled_task_queues.insert(VersionTaskQueue {
                name: "q".into(),
                task_queue_type: DeploymentTaskQueueType::Workflow,
            });
            record.versions.insert(version.build_id.clone(), version);
        }
        store.put_deployment(record, None).await.unwrap();
    }

    let start = TokioInstant::now();
    let mut partition = poll(ns);
    partition.task_queue = "/_sys/q/1".into();
    registry.ensure_poll_registered(partition).await.unwrap();
    registry.ensure_poll_registered(poll(ns)).await.unwrap();
    let mut extra = poll(ns);
    extra.build_id = BuildId("extra".into());
    let mut activity = extra.clone();
    activity.task_queue_type = DeploymentTaskQueueType::Activity;
    registry.ensure_poll_registered(activity).await.unwrap();
    assert_eq!(start.elapsed(), StdDuration::ZERO);
    let key = deployment_key(ns, "d");
    let before = store.load_deployment(&key).await.unwrap().unwrap();
    let error = registry.ensure_poll_registered(extra).await.unwrap_err();
    assert_eq!(start.elapsed(), StdDuration::from_secs(5));
    assert_eq!(
        error,
        RegistryError::RegistrationLimitReached(
            "exceeding maximum number of Deployment Versions in this task queue (limit = 200)"
                .into()
        )
    );
    assert_eq!(store.load_deployment(&key).await.unwrap().unwrap(), before);
}

#[tokio::test(start_paused = true)]
async fn registration_failures_hold_only_the_same_physical_queue_and_hide_storage_errors() {
    let ns = NamespaceId::new();
    let store = Arc::new(ReactivationStore {
        allow_writes: true,
        ..Default::default()
    });
    let registry = DeploymentRegistry::new(store.clone(), WorkerRegistry::default());
    let peer = registry.clone();
    store.fail_next_read.store(true, Ordering::Relaxed);
    let start = TokioInstant::now();
    let mut other_worker = poll(ns);
    other_worker.identity = "peer".into();
    let (first, second, ()) = tokio::join!(
        biased;
        async {
            let result = registry.ensure_poll_registered(poll(ns)).await;
            assert_eq!(start.elapsed(), StdDuration::from_secs(5));
            result
        },
        peer.ensure_poll_registered(other_worker),
        async {
            assert_eq!(store.reads.load(Ordering::Relaxed), 1);
            for (name, build, kind) in [
                ("other", "b", DeploymentTaskQueueType::Workflow),
                ("q", "other", DeploymentTaskQueueType::Workflow),
                ("q", "b", DeploymentTaskQueueType::Activity),
                ("/_sys/q/1", "b", DeploymentTaskQueueType::Nexus),
            ] {
                registry.ensure_poll_registered(register_polled_cmd(ns, "d", build, name, kind)).await.unwrap();
            }
            assert_eq!(start.elapsed(), StdDuration::ZERO);
            store.fail_next_read.store(true, Ordering::Relaxed);
        }
    );
    assert_eq!(start.elapsed(), StdDuration::from_secs(10));
    for result in [first, second] {
        assert_eq!(result, Err(RegistryError::DeploymentVersionNotReady));
    }
    assert!(registry.registrations.lock().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn membership_delivered_by_another_partition_bypasses_a_hold_and_satisfies_waiters() {
    let ns = NamespaceId::new();
    let store = Arc::new(ReactivationStore {
        allow_writes: true,
        ..Default::default()
    });
    let registry = DeploymentRegistry::new(store.clone(), WorkerRegistry::default());
    store.fail_next_read.store(true, Ordering::Relaxed);
    let start = TokioInstant::now();
    let (held, waiter, ()) = tokio::join!(
        biased;
        registry.ensure_poll_registered(poll(ns)),
        registry.ensure_poll_registered(poll(ns)),
        async {
            let mut partition = poll(ns);
            partition.task_queue = "/_sys/q/1".into();
            registry.ensure_poll_registered(partition).await.unwrap();
            registry.ensure_poll_registered(poll(ns)).await.unwrap();
            assert_eq!(start.elapsed(), StdDuration::ZERO);
        }
    );
    assert_eq!(held, Err(RegistryError::DeploymentVersionNotReady));
    assert_eq!(waiter, Ok(()));
    assert_eq!(start.elapsed(), StdDuration::from_secs(5));
    assert_eq!(store.reads.load(Ordering::Relaxed), 2);
    assert_eq!(store.writes.load(Ordering::Relaxed), 1);
}

#[tokio::test(start_paused = true)]
async fn shutdown_cancels_the_held_registration_and_its_waiter() {
    let ns = NamespaceId::new();
    let (registry, store, _, shutdown) = reactivation_fixture(ns).await;
    store.fail_next_read.store(true, Ordering::Relaxed);
    let mut request = poll(ns);
    request.task_queue = "new".into();
    let start = TokioInstant::now();
    let (first, second, ()) = tokio::join!(
        biased;
        registry.ensure_poll_registered(request.clone()),
        registry.ensure_poll_registered(request),
        async {
            assert_eq!(store.reads.load(Ordering::Relaxed), 1);
            shutdown.begin_shutdown();
        }
    );
    for result in [first, second] {
        assert_eq!(result, Err(RegistryError::RegistrationCancelled));
    }
    assert_eq!(start.elapsed(), StdDuration::ZERO);
    assert_eq!(store.reads.load(Ordering::Relaxed), 1);
    assert!(registry.registrations.lock().unwrap().is_empty());
}
