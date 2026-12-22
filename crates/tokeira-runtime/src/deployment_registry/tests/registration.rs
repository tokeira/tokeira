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
    let deadline = start + StdDuration::from_secs(60);
    let mut partition = poll(ns);
    partition.task_queue = "/_sys/q/1".into();
    registry
        .ensure_poll_registered(partition, deadline)
        .await
        .unwrap();
    registry
        .ensure_poll_registered(poll(ns), deadline)
        .await
        .unwrap();
    let mut extra = poll(ns);
    extra.build_id = BuildId("extra".into());
    let mut activity = extra.clone();
    activity.task_queue_type = DeploymentTaskQueueType::Activity;
    registry
        .ensure_poll_registered(activity, deadline)
        .await
        .unwrap();
    assert_eq!(start.elapsed(), StdDuration::ZERO);
    let key = deployment_key(ns, "d");
    let before = store.load_deployment(&key).await.unwrap().unwrap();
    let error = registry
        .ensure_poll_registered(extra, deadline)
        .await
        .unwrap_err();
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
async fn four_root_refusals_release_permits_on_cancellation_timeout_and_shutdown() {
    let ns = NamespaceId::new();
    let (registry, store, _, shutdown) = reactivation_fixture(ns).await;
    let mut request = poll(ns);
    request.task_queue = "new".into();
    let start = TokioInstant::now();
    let deadline = start + StdDuration::from_secs(60);
    let refuse = || Box::pin(registry.ensure_poll_registered(request.clone(), deadline));
    let mut held = Vec::new();
    for attempt in 1..=4 {
        store.fail_next_read.store(true, Ordering::Relaxed);
        let mut refusal = refuse();
        std::future::poll_fn(|cx| {
            assert!(refusal.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        assert_eq!(store.reads.load(Ordering::Relaxed), attempt);
        held.push(refusal);
    }
    let mut fifth = refuse();
    store.fail_next_read.store(true, Ordering::Relaxed);
    std::future::poll_fn(|cx| {
        assert!(fifth.as_mut().poll(cx).is_pending());
        assert_eq!(store.reads.load(Ordering::Relaxed), 4);
        drop(held.pop().unwrap());
        assert!(fifth.as_mut().poll(cx).is_pending());
        assert_eq!(store.reads.load(Ordering::Relaxed), 5);
        Poll::Ready(())
    })
    .await;
    assert_eq!(start.elapsed(), StdDuration::ZERO);

    let short = start + StdDuration::from_secs(1);
    assert_eq!(
        registry
            .ensure_poll_registered(request.clone(), short)
            .await,
        Err(RegistryError::RoutingTimedOut)
    );
    assert_eq!(TokioInstant::now(), short);
    assert_eq!(store.reads.load(Ordering::Relaxed), 5);
    let release = start + StdDuration::from_secs(5);
    assert!(
        tokio::time::timeout_at(release - StdDuration::from_millis(1), &mut fifth)
            .await
            .is_err()
    );
    tokio::time::advance(StdDuration::from_millis(1)).await;
    assert_eq!(fifth.await, Err(RegistryError::DeploymentVersionNotReady));
    assert_eq!(TokioInstant::now(), release);
    store.fail_next_read.store(true, Ordering::Relaxed);
    let mut replacement = refuse();
    let mut queued = refuse();
    std::future::poll_fn(|cx| {
        assert!(replacement.as_mut().poll(cx).is_pending());
        assert!(queued.as_mut().poll(cx).is_pending());
        assert_eq!(store.reads.load(Ordering::Relaxed), 6);
        Poll::Ready(())
    })
    .await;
    shutdown.begin_shutdown();
    for pending in held.into_iter().chain([replacement, queued]) {
        assert_eq!(pending.await, Err(RegistryError::RegistrationCancelled));
    }
    assert_eq!(TokioInstant::now(), release);
    assert!(registry.registrations.lock().unwrap().is_empty());
}

fn partition_poll(ns: NamespaceId) -> RegisterPolledDeployment {
    RegisterPolledDeployment {
        task_queue: "/_sys/q/1".into(),
        ..poll(ns)
    }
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
    let deadline = start + StdDuration::from_secs(60);
    let mut other_worker = partition_poll(ns);
    other_worker.identity = "peer".into();
    let (first, second, ()) = tokio::join!(
        biased;
        async {
            let result = registry.ensure_poll_registered(partition_poll(ns), deadline).await;
            assert_eq!(start.elapsed(), StdDuration::from_secs(5));
            result
        },
        peer.ensure_poll_registered(other_worker, deadline),
        async {
            assert_eq!(store.reads.load(Ordering::Relaxed), 1);
            for (name, build, kind) in [
                ("other", "b", DeploymentTaskQueueType::Workflow),
                ("q", "other", DeploymentTaskQueueType::Workflow),
                ("q", "b", DeploymentTaskQueueType::Activity),
                ("/_sys/q/1", "b", DeploymentTaskQueueType::Nexus),
            ] {
                registry.ensure_poll_registered(register_polled_cmd(ns, "d", build, name, kind), deadline).await.unwrap();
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
    let deadline = start + StdDuration::from_secs(60);
    let (held, waiter, ()) = tokio::join!(
        biased;
        registry.ensure_poll_registered(partition_poll(ns), deadline),
        registry.ensure_poll_registered(partition_poll(ns), deadline),
        async {
            let mut partition = partition_poll(ns);
            partition.task_queue = "/_sys/q/2".into();
            registry.ensure_poll_registered(partition, deadline).await.unwrap();
            registry.ensure_poll_registered(partition_poll(ns), deadline).await.unwrap();
            assert_eq!(start.elapsed(), StdDuration::ZERO);
        }
    );
    assert_eq!(held, Err(RegistryError::DeploymentVersionNotReady));
    // The other partition's poll made the member, so to this one it isn't new.
    assert_eq!(waiter, Ok(false));
    assert_eq!(start.elapsed(), StdDuration::from_secs(5));
    assert_eq!(store.reads.load(Ordering::Relaxed), 2);
    assert_eq!(store.writes.load(Ordering::Relaxed), 1);
}

#[tokio::test(start_paused = true)]
async fn the_poll_deadline_bounds_the_lock_wait_but_not_a_refusal_hold() {
    let ns = NamespaceId::new();
    let store = Arc::new(ReactivationStore::default());
    let registry = DeploymentRegistry::new(store.clone(), WorkerRegistry::default());
    store.fail_next_read.store(true, Ordering::Relaxed);
    let start = TokioInstant::now();
    let deadline = start + StdDuration::from_secs(2);
    let (held, ()) = tokio::join!(
        biased;
        registry.ensure_poll_registered(partition_poll(ns), deadline),
        async {
            let waiter = registry.ensure_poll_registered(partition_poll(ns), deadline).await;
            assert_eq!(waiter, Err(RegistryError::RoutingTimedOut));
            assert_eq!(TokioInstant::now(), deadline);
        }
    );
    assert_eq!(held, Err(RegistryError::DeploymentVersionNotReady));
    assert_eq!(start.elapsed(), StdDuration::from_secs(5));
    assert_eq!(store.reads.load(Ordering::Relaxed), 1);
    assert!(registry.registrations.lock().unwrap().is_empty());
}

#[cfg(feature = "conformance")]
#[tokio::test(start_paused = true)]
async fn conformance_queue_limit_is_live_and_counts_versions_across_deployments() {
    crate::conformance::install_registry_reads();
    let overrides = tokeira_conformance::overrides();
    overrides.reset();
    overrides
        .set("matching.maxVersionsInTaskQueue", OverrideValue::Int(5))
        .unwrap();
    let (registry, _) = registry_with_store();
    let ns = NamespaceId::new();
    let start = TokioInstant::now();
    let deadline = start + StdDuration::from_secs(60);
    for i in 0..=5 {
        let mut request = poll(ns);
        request.deployment_name = DeploymentName(format!("deployment-{i}"));
        registry
            .ensure_poll_registered(request, deadline)
            .await
            .unwrap();
    }
    assert_eq!(start.elapsed(), StdDuration::ZERO);
    assert_eq!(
        registry.ensure_poll_registered(poll(ns), deadline).await,
        Err(RegistryError::RegistrationLimitReached(
            "exceeding maximum number of Deployment Versions in this task queue (limit = 5)".into()
        ))
    );
    assert_eq!(start.elapsed(), StdDuration::from_secs(5));
    overrides.reset();
    registry
        .ensure_poll_registered(poll(ns), deadline)
        .await
        .unwrap();
    assert_eq!(start.elapsed(), StdDuration::from_secs(5));
}

#[tokio::test(start_paused = true)]
async fn shutdown_admits_members_and_lets_an_in_flight_registration_commit() {
    let ns = NamespaceId::new();
    let (registry, store, _, shutdown) = reactivation_fixture(ns).await;
    let mut request = poll(ns);
    request.task_queue = "/_sys/new/1".into();
    let start = TokioInstant::now();
    let deadline = start + StdDuration::from_secs(60);
    let (result, queued, ()) = tokio::join!(
        biased;
        registry.ensure_poll_registered(request.clone(), deadline),
        registry.ensure_poll_registered(request.clone(), deadline),
        async {
            store.writing.notified().await;
            shutdown.begin_shutdown();
            store.release.notify_one();
        }
    );
    assert_eq!(result, Ok(true));
    assert_eq!(queued, Err(RegistryError::RegistrationCancelled));
    for member in [poll(ns), request] {
        let again = registry.ensure_poll_registered(member, deadline).await;
        assert_eq!(again, Ok(false));
    }
    assert_eq!(store.writes.load(Ordering::Relaxed), 1);
    assert_eq!(start.elapsed(), StdDuration::ZERO);
    assert!(registry.registrations.lock().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn shutdown_cancels_the_held_registration_and_its_waiter() {
    let ns = NamespaceId::new();
    let (registry, store, _, shutdown) = reactivation_fixture(ns).await;
    store.fail_next_read.store(true, Ordering::Relaxed);
    let mut request = poll(ns);
    request.task_queue = "/_sys/new/1".into();
    let start = TokioInstant::now();
    let deadline = start + StdDuration::from_secs(60);
    let (first, second, ()) = tokio::join!(
        biased;
        registry.ensure_poll_registered(request.clone(), deadline),
        registry.ensure_poll_registered(request, deadline),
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
