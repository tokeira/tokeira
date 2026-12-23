//! Check delivery independently of the deployment's latest targets, including
//! queues that receive a change through a version leaving routing.

use super::*;
use crate::runtime::workflow_task::{
    directive_target_with_revision, routing_config_target, tests::open_state,
};
use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use std::sync::RwLock;
use tokeira_kernel::{
    OperationIncarnation, OperationKey, OperationKind, VersioningBehavior, WorkflowVersioningInfo,
};
use tokeira_storage::OperationRow;
use tokeira_types::{ShardEpoch, ShardId};

fn poll(ns: NamespaceId, build: &str, queue: &str) -> RegisterPolledDeployment {
    register_polled_cmd(ns, "d", build, queue, DeploymentTaskQueueType::Workflow)
}

async fn register(registry: &DeploymentRegistry, ns: NamespaceId, members: &[(&str, &str)]) {
    for (build, queue) in members {
        registry
            .register_polled_deployment(poll(ns, build, queue))
            .await
            .unwrap();
    }
}

async fn answer(
    registry: &DeploymentRegistry,
    ns: NamespaceId,
    queue: &str,
) -> StoredRoutingConfig {
    registry
        .workflow_task_routing_config(ns, queue)
        .await
        .unwrap()
}

const TYPES: [DeploymentTaskQueueType; 3] = [
    DeploymentTaskQueueType::Workflow,
    DeploymentTaskQueueType::Activity,
    DeploymentTaskQueueType::Nexus,
];

struct Deliveries {
    registry: DeploymentRegistry,
    store: Arc<InMemoryStore>,
    ns: NamespaceId,
}

fn delivery(
    revision: i64,
    current: &str,
    ramp: Option<&str>,
    percentage: f32,
) -> StoredQueueRouting {
    StoredQueueRouting {
        revision_number: revision,
        current: Some(BuildId(current.into())),
        current_changed_time: Some(OffsetDateTime::UNIX_EPOCH),
        ramping: ramp.map(|b| BuildId(b.into())),
        ramp_percentage: percentage,
        ramp_percentage_changed_time: (revision > 1).then_some(OffsetDateTime::UNIX_EPOCH),
    }
}

impl Deliveries {
    async fn new() -> Self {
        let (registry, store) = registry_with_store();
        let ns = NamespaceId::new();
        for (build, kind) in ["C", "R", "N"].into_iter().zip(TYPES) {
            for queue_type in TYPES {
                registry
                    .register_polled_deployment(register_polled_cmd(
                        ns, "d", build, build, queue_type,
                    ))
                    .await
                    .unwrap();
            }
            registry
                .register_polled_deployment(register_polled_cmd(ns, "d", build, "same", kind))
                .await
                .unwrap();
        }
        registry
            .set_current_version(set_current_cmd(ns, "d", Some("C"), None))
            .await
            .unwrap();
        Self {
            registry,
            store,
            ns,
        }
    }

    async fn ramp(&self, build: Option<&str>, percentage: f32) {
        self.registry
            .set_ramping_version(set_ramping_cmd(self.ns, "d", build, percentage, None))
            .await
            .unwrap();
    }

    async fn check(
        &self,
        c: &StoredQueueRouting,
        r: &StoredQueueRouting,
        n: &StoredQueueRouting,
        late: Option<&StoredQueueRouting>,
    ) {
        let mut expected = BTreeMap::new();
        for ((name, kind), route) in ["C", "R", "N"].into_iter().zip(TYPES).zip([c, r, n]) {
            for task_queue_type in TYPES {
                expected.insert(
                    VersionTaskQueue {
                        name: name.into(),
                        task_queue_type,
                    },
                    route.clone(),
                );
            }
            expected.insert(
                VersionTaskQueue {
                    name: "same".into(),
                    task_queue_type: kind,
                },
                route.clone(),
            );
        }
        if let Some(route) = late {
            expected.insert(
                VersionTaskQueue {
                    name: "C".into(),
                    task_queue_type: DeploymentTaskQueueType::Nexus,
                },
                route.clone(),
            );
        }
        let record = self
            .store
            .load_deployment(&deployment_key(self.ns, "d"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(record.queue_routing, expected);
    }
}

// service/worker/workerdeployment/workflow.go:728-741 and service/worker/workerdeployment/version_workflow.go:1531-1552 @ v1.32.0
#[tokio::test]
async fn first_poll_on_inactive_build_delivers_only_the_registered_type() {
    let d = Deliveries::new().await;
    d.ramp(Some("R"), 25.0).await;
    d.registry
        .register_polled_deployment(register_polled_cmd(
            d.ns,
            "d",
            "N",
            "C",
            DeploymentTaskQueueType::Nexus,
        ))
        .await
        .unwrap();
    let ramp = delivery(2, "C", Some("R"), 25.0);
    d.check(
        &delivery(1, "C", None, 0.0),
        &ramp,
        &Default::default(),
        Some(&ramp),
    )
    .await;
}

// service/worker/workerdeployment/version_workflow.go:774-790 and service/worker/workerdeployment/workflow.go:895-897 @ v1.32.0
#[tokio::test]
async fn repeat_poll_and_modifier_only_change_deliver_nothing() {
    let d = Deliveries::new().await;
    d.ramp(Some("R"), 25.0).await;
    register(&d.registry, d.ns, &[("C", "C")]).await;
    let mut change = set_ramping_cmd(d.ns, "d", Some("R"), 25.0, None);
    change.identity = "other".into();
    d.registry.set_ramping_version(change).await.unwrap();
    d.check(
        &delivery(1, "C", None, 0.0),
        &delivery(2, "C", Some("R"), 25.0),
        &Default::default(),
        None,
    )
    .await;
}

// service/worker/workerdeployment/workflow.go:1433-1458,1486-1497 @ v1.32.0
#[tokio::test]
async fn promotion_delivers_the_cleared_ramp_to_both_currents() {
    let d = Deliveries::new().await;
    d.ramp(Some("R"), 25.0).await;
    d.registry
        .set_current_version(set_current_cmd(d.ns, "d", Some("R"), None))
        .await
        .unwrap();
    let promoted = delivery(3, "R", None, 0.0);
    d.check(&promoted, &promoted, &Default::default(), None)
        .await;
}

// service/worker/workerdeployment/workflow.go:1063-1066,1080-1098,1120-1126 @ v1.32.0
#[tokio::test]
async fn named_ramp_reaches_the_new_and_displaced_build_only() {
    let d = Deliveries::new().await;
    d.ramp(None, 10.0).await;
    d.ramp(Some("R"), 20.0).await;
    let retained = delivery(2, "C", None, 10.0);
    d.check(
        &retained,
        &delivery(3, "C", Some("R"), 20.0),
        &Default::default(),
        None,
    )
    .await;
    d.ramp(Some("N"), 30.0).await;
    let moved = delivery(4, "C", Some("N"), 30.0);
    d.check(&retained, &moved, &moved, None).await;
    d.ramp(Some("N"), 40.0).await;
    d.check(&retained, &moved, &delivery(5, "C", Some("N"), 40.0), None)
        .await;
}

// service/worker/workerdeployment/workflow.go:1067-1072,1080-1098 @ v1.32.0
#[tokio::test]
async fn unversioned_ramp_reaches_current_and_the_displaced_build() {
    let d = Deliveries::new().await;
    d.ramp(Some("R"), 25.0).await;
    d.ramp(None, 10.0).await;
    let moved = delivery(3, "C", None, 10.0);
    d.check(&moved, &moved, &Default::default(), None).await;
    d.ramp(None, 15.0).await;
    d.check(
        &delivery(4, "C", None, 15.0),
        &moved,
        &Default::default(),
        None,
    )
    .await;
}

// service/worker/workerdeployment/workflow.go:989-1005 @ v1.32.0
#[tokio::test]
async fn clearing_reaches_the_named_ramp_or_current_for_unversioned() {
    let d = Deliveries::new().await;
    d.ramp(Some("R"), 25.0).await;
    d.ramp(None, 0.0).await;
    let cleared = delivery(3, "C", None, 0.0);
    d.check(
        &delivery(1, "C", None, 0.0),
        &cleared,
        &Default::default(),
        None,
    )
    .await;
    d.ramp(None, 10.0).await;
    d.ramp(None, 0.0).await;
    d.check(
        &delivery(5, "C", None, 0.0),
        &cleared,
        &Default::default(),
        None,
    )
    .await;
}

fn routing_broker(registry: &DeploymentRegistry) -> crate::NexusTaskBroker {
    crate::NexusTaskBroker::default().with_stack(
        Arc::new(tokeira_types::RandomIdentities),
        RuntimeShutdownHandle::new(),
        Arc::new(RwLock::new(Some(registry.clone()))),
    )
}

#[tokio::test(start_paused = true)]
async fn routing_cache_coalesces_all_types_including_empty_namespaces() {
    let store = Arc::new(ReactivationStore::default());
    let ns = NamespaceId::new();
    let registry = DeploymentRegistry::new(store.clone(), WorkerRegistry::default());
    let broker = routing_broker(&registry);
    store.pause_listing.store(true, Ordering::Relaxed);
    let (workflow, activity, nexus, ()) = tokio::join!(
        registry.workflow_task_routing_config(ns, "q"),
        registry.activity_task_routing_config(ns, "q"),
        broker.dispatch_queue(ns, TaskQueueName("q".into())),
        async {
            store.captured.notified().await;
            assert_eq!(store.listings.load(Ordering::Relaxed), 1);
            store.resume.notify_one();
        }
    );
    assert_eq!(workflow.unwrap(), StoredRoutingConfig::default());
    assert_eq!(activity.unwrap(), StoredRoutingConfig::default());
    assert!(nexus.unwrap().key.build_id.is_none());
    assert!(
        registry
            .routing_snapshot(ns)
            .await
            .unwrap()
            .activity_versions("q")
            .is_empty()
    );
    assert!(registry.stats_deployments(ns).await.unwrap().is_empty());
    assert_eq!(store.reads.load(Ordering::Relaxed), 0);
    assert_eq!(store.listings.load(Ordering::Relaxed), 1);
    let other_ns = NamespaceId::new();
    tokio::time::advance(StdDuration::from_millis(500)).await;
    answer(&registry, other_ns, "q").await;
    for (id, expected) in [(ns, 3), (other_ns, 4)] {
        tokio::time::advance(StdDuration::from_millis(500)).await;
        answer(&registry, id, "q").await;
        broker
            .dispatch_queue(id, TaskQueueName("q".into()))
            .await
            .unwrap();
        assert_eq!(store.listings.load(Ordering::Relaxed), expected);
    }
}

// Another node decided by routing that this one hasn't read yet. Every start that
// meets that decision doubts the same listing, and one read answers them all.
#[tokio::test(start_paused = true)]
async fn callers_that_doubt_one_listing_share_one_read() {
    let store = Arc::new(ReactivationStore {
        allow_writes: true,
        ..Default::default()
    });
    let ns = NamespaceId::new();
    let [registry, other] =
        [(); 2].map(|()| DeploymentRegistry::new(store.clone(), WorkerRegistry::default()));
    register(&registry, ns, &[("blue", "q"), ("green", "q")]).await;
    let doubted = registry.workflow_task_listing(ns, "q").await.unwrap();
    other
        .set_current_version(set_current_cmd(ns, "d", Some("green"), None))
        .await
        .unwrap();
    assert_eq!(answer(&registry, ns, "q").await.current_version, None);

    let before = store.listings.load(Ordering::Relaxed);
    store.pause_listing.store(true, Ordering::Relaxed);
    let (first, second, ()) = tokio::join!(
        registry.routing_after(ns, &doubted),
        registry.routing_after(ns, &doubted),
        async {
            store.captured.notified().await;
            store.resume.notify_one();
        }
    );
    let third = registry.routing_after(ns, &doubted).await;
    for listing in [first, second, third] {
        let current = listing.unwrap().workflow_routing("q").current_version;
        assert_eq!(current.unwrap().build_id, BuildId("green".into()));
    }
    assert_eq!(store.listings.load(Ordering::Relaxed), before + 1);
}

// While a refresh runs, and for a second after one has failed, callers get the
// listing before it. A caller that doubts that one must not get it again, nor what
// the refresh read before the change.
#[tokio::test(start_paused = true)]
async fn a_doubted_listing_is_read_again_although_a_refresh_runs_or_has_failed() {
    for failed in [false, true] {
        let store = Arc::new(ReactivationStore {
            allow_writes: true,
            ..Default::default()
        });
        let ns = NamespaceId::new();
        let [registry, other] =
            [(); 2].map(|()| DeploymentRegistry::new(store.clone(), WorkerRegistry::default()));
        register(&registry, ns, &[("blue", "q"), ("green", "q")]).await;
        let held = registry.workflow_task_listing(ns, "q").await.unwrap();
        tokio::time::advance(ROUTING_CACHE_TTL).await;
        store.pause_listing.store(true, Ordering::Relaxed);
        let refresh = tokio::spawn({
            let registry = registry.clone();
            async move { registry.workflow_task_listing(ns, "q").await }
        });
        store.captured.notified().await;
        other
            .set_current_version(set_current_cmd(ns, "d", Some("green"), None))
            .await
            .unwrap();
        if failed {
            store.fail_listing.store(true, Ordering::Relaxed);
            store.resume.notify_one();
            while !refresh.is_finished() {
                tokio::task::yield_now().await;
            }
            store.fail_listing.store(false, Ordering::Relaxed);
        }

        let doubted = registry.workflow_task_listing(ns, "q").await.unwrap();
        assert_eq!(doubted.sequence(), held.sequence(), "failed: {failed}");
        let before = store.listings.load(Ordering::Relaxed);
        let current = async || {
            let listing = registry.routing_after(ns, &doubted).await.unwrap();
            listing.workflow_routing("q").current_version
        };
        let green = |current: Option<WorkerDeploymentVersionKey>| {
            current.is_some_and(|version| version.build_id == BuildId("green".into()))
        };
        assert!(green(current().await), "failed: {failed}");
        if !failed {
            store.resume.notify_one();
        }
        refresh.await.unwrap().unwrap();
        assert!(green(current().await), "failed: {failed}");
        assert!(green(answer(&registry, ns, "q").await.current_version));
        assert_eq!(store.listings.load(Ordering::Relaxed), before + 1);
    }
}

// A worker can disconnect, or its deadline pass, while its start reads the routing
// for everyone who asks meanwhile.
#[tokio::test(start_paused = true)]
async fn a_read_goes_on_for_the_others_when_the_caller_that_began_it_goes_away() {
    for written_here in [false, true] {
        let (registry, store, ns) = promotion_fixture().await;
        let doubted = registry.workflow_task_listing(ns, "q").await.unwrap();
        let writer = if written_here {
            registry.clone()
        } else {
            DeploymentRegistry::new(store.clone(), WorkerRegistry::default())
        };
        writer
            .set_current_version(set_current_cmd(ns, "d", Some("R"), None))
            .await
            .unwrap();
        let before = store.listings.load(Ordering::Relaxed);
        store.pause_listing.store(true, Ordering::Relaxed);
        let caller = tokio::spawn({
            let registry = registry.clone();
            async move { registry.routing_after(ns, &doubted).await }
        });
        store.captured.notified().await;
        caller.abort();
        assert!(caller.await.unwrap_err().is_cancelled());

        store.resume.notify_one();
        let current = registry.workflow_task_routing_config(ns, "q").await;
        let current = current.map(|routing| routing.current_version.unwrap().build_id.0);
        assert_eq!(current, Ok("R".into()), "written here: {written_here}");
        assert_eq!(store.listings.load(Ordering::Relaxed), before + 1);
    }
}

fn cancel_request() -> crate::NexusTaskRequest {
    crate::NexusTaskRequest::CancelOperation {
        service: "service".into(),
        operation: "cancel".into(),
        operation_id: "operation".into(),
        operation_token: "token".into(),
    }
}

// A poll's answer never waits for storage. It uses the routing this node holds,
// even past its refresh time, and without any the queue keeps all of its work.
#[tokio::test(start_paused = true)]
async fn nexus_scaling_divides_rates_by_the_routing_held_and_reads_none() {
    let d = Deliveries::new().await;
    let store = Arc::new(ReactivationStore {
        inner: d.store,
        ..Default::default()
    });
    let registry = DeploymentRegistry::new(store.clone(), WorkerRegistry::default());
    let broker = routing_broker(&registry);
    let default = crate::NexusQueueKey::unversioned(d.ns, TaskQueueName("C".into()));
    let version = |build: &str| crate::NexusQueueKey {
        deployment: Some(DeploymentId("d".into())),
        build_id: Some(tokeira_types::BuildId(build.into())),
        ..default.clone()
    };
    let (current, other) = (version("C"), version("N"));
    let publish = async |key: &crate::NexusQueueKey, event_id: i64| {
        broker
            .publish_workflow_versioned(
                key.clone(),
                RunKey::new(),
                event_id.to_string(),
                event_id,
                Default::default(),
                cancel_request(),
            )
            .await;
    };
    let decide = async |key: &crate::NexusQueueKey| {
        let matched = crate::PollMatch {
            at: tokio::time::Instant::now(),
            retried_at: None,
            backlog: Default::default(),
        };
        broker
            .poller_scaling_decision(key, &matched, matched.at, 1)
            .await
    };
    // Unpinned work outpaces its dispatch, and each version's own is level.
    let work = async || {
        for event_id in 0..4 {
            publish(&default, event_id).await;
        }
        for key in [&default, &current, &other] {
            if *key != default {
                publish(key, 9).await;
            }
            assert!(
                broker
                    .poll_versioned(key.clone(), StdDuration::ZERO)
                    .await
                    .is_some()
            );
        }
        tokio::time::advance(StdDuration::from_secs(1)).await;
    };
    work().await;
    for (key, expected) in [(&default, Some(1)), (&current, None), (&other, None)] {
        assert_eq!(decide(key).await, expected);
    }
    assert_eq!(store.listings.load(Ordering::Relaxed), 0);

    answer(&registry, d.ns, "C").await;
    let listings = store.listings.load(Ordering::Relaxed);
    for _ in 0..3 {
        for (key, expected) in [(&default, None), (&current, Some(1)), (&other, None)] {
            assert_eq!(decide(key).await, expected);
        }
        tokio::time::advance(ROUTING_CACHE_TTL * 60).await;
        work().await;
    }
    assert_eq!(store.listings.load(Ordering::Relaxed), listings);
    assert_eq!(store.reads.load(Ordering::Relaxed), 0);
}

#[tokio::test(start_paused = true)]
async fn slow_listings_leave_nexus_dispatchable_and_space_out_refreshes() {
    let store = Arc::new(ReactivationStore::default());
    let ns = NamespaceId::new();
    let registry = DeploymentRegistry::new(store.clone(), WorkerRegistry::default());
    let broker = routing_broker(&registry);
    let queue = TaskQueueName("q".into());
    store.pause_listing.store(true, Ordering::Relaxed);
    let (first, ()) = tokio::join!(
        broker.publish_http(ns, queue.clone(), "first".into(), cancel_request()),
        async {
            store.captured.notified().await;
            tokio::time::advance(ROUTING_CACHE_TTL * 2).await;
            store.resume.notify_one();
        }
    );
    let first = first.unwrap();
    let second = broker
        .publish_http(ns, queue.clone(), "second".into(), cancel_request())
        .await
        .unwrap();
    assert_eq!(store.listings.load(Ordering::Relaxed), 1);
    assert!(
        broker
            .poll(ns, queue.clone(), StdDuration::ZERO)
            .await
            .is_some()
    );
    store.pause_listing.store(true, Ordering::Relaxed);
    let start = tokio::time::Instant::now();
    store.captured.notified().await;
    assert_eq!(start.elapsed(), ROUTING_CACHE_TTL);
    tokio::time::advance(ROUTING_CACHE_TTL * 2).await;
    assert!(
        broker
            .poll(ns, queue.clone(), StdDuration::ZERO)
            .await
            .is_some()
    );
    store.resume.notify_one();
    let third = broker
        .publish_http(ns, queue.clone(), "third".into(), cancel_request())
        .await
        .unwrap();
    assert_eq!(store.listings.load(Ordering::Relaxed), 2);
    store.fail_listing.store(true, Ordering::Relaxed);
    store.pause_listing.store(true, Ordering::Relaxed);
    let start = tokio::time::Instant::now();
    store.captured.notified().await;
    assert_eq!(start.elapsed(), ROUTING_CACHE_TTL);
    store.resume.notify_one();
    tokio::task::yield_now().await;
    tokio::time::advance(ROUTING_CACHE_TTL / 2).await;
    assert_eq!(store.listings.load(Ordering::Relaxed), 3);
    assert!(broker.poll(ns, queue, StdDuration::ZERO).await.is_some());
    first.cancel().await;
    second.cancel().await;
    third.cancel().await;
}

#[tokio::test(start_paused = true)]
async fn first_hanging_refresh_leaves_loaded_routing_available_to_dispatch() {
    let d = Deliveries::new().await;
    let store = Arc::new(ReactivationStore {
        inner: d.store,
        ..Default::default()
    });
    let registry = DeploymentRegistry::new(store.clone(), WorkerRegistry::default());
    let broker = routing_broker(&registry);
    let ns = d.ns;
    let before = answer(&registry, ns, "C").await;
    tokio::time::advance(ROUTING_CACHE_TTL).await;
    store.pause_listing.store(true, Ordering::Relaxed);
    let (refresh, ()) = tokio::join!(registry.routing_snapshot(ns), async {
        store.captured.notified().await;
        tokio::time::timeout(StdDuration::ZERO, async {
            assert_eq!(answer(&registry, ns, "C").await, before);
            let activity = registry
                .activity_task_routing_config(ns, "C")
                .await
                .unwrap();
            assert_eq!(activity.current_version.unwrap().build_id.0, "C");
            let nexus = broker
                .dispatch_queue(ns, TaskQueueName("C".into()))
                .await
                .unwrap();
            assert_eq!(nexus.key.build_id.unwrap().0, "C");
        })
        .await
        .unwrap();
        assert_eq!(store.listings.load(Ordering::Relaxed), 2);
        store.resume.notify_one();
    });
    refresh.unwrap();
}

#[tokio::test(start_paused = true)]
async fn failed_refresh_serves_the_last_delivery_until_the_shared_retry() {
    let d = Deliveries::new().await;
    let store = Arc::new(ReactivationStore {
        inner: d.store,
        ..Default::default()
    });
    let registry = DeploymentRegistry::new(store.clone(), WorkerRegistry::default());
    let ns = d.ns;
    let before = answer(&registry, ns, "C").await;
    assert_eq!(before.current_version.as_ref().unwrap().build_id.0, "C");
    d.registry
        .set_current_version(set_current_cmd(ns, "d", None, None))
        .await
        .unwrap();
    tokio::time::advance(ROUTING_CACHE_TTL).await;
    answer(&registry, NamespaceId::new(), "q").await;
    store.pause_listing.store(true, Ordering::Relaxed);
    store.fail_listing.store(true, Ordering::Relaxed);
    let broker = routing_broker(&registry);
    let (workflow, activity, nexus, stats, describe, ()) = tokio::join!(
        registry.workflow_task_routing_config(ns, "C"),
        registry.activity_task_routing_config(ns, "C"),
        broker.dispatch_queue(ns, TaskQueueName("C".into())),
        registry.stats_deployments(ns),
        registry.task_queue_versioning(ns, "C", DeploymentTaskQueueType::Nexus),
        async {
            store.captured.notified().await;
            store.resume.notify_one();
        }
    );
    assert_eq!(workflow.unwrap(), before);
    assert_eq!(activity.unwrap(), before);
    assert_eq!(nexus.unwrap().key.build_id.unwrap().0, "C");
    assert_eq!(stats.unwrap().len(), 1);
    assert!(describe.unwrap().is_some());
    assert_eq!(store.listings.load(Ordering::Relaxed), 3);
    store.fail_listing.store(false, Ordering::Relaxed);
    let mut callers = JoinSet::new();
    for _ in 0..64 {
        let registry = registry.clone();
        callers.spawn(async move { answer(&registry, ns, "C").await });
    }
    while let Some(answer) = callers.join_next().await {
        assert_eq!(answer.unwrap(), before);
    }
    assert_eq!(store.listings.load(Ordering::Relaxed), 3);
    tokio::time::advance(ROUTING_CACHE_TTL).await;
    store.pause_listing.store(true, Ordering::Relaxed);
    let (recovered, ()) = tokio::join!(answer(&registry, ns, "C"), async {
        store.captured.notified().await;
        let during = tokio::time::timeout(ROUTING_CACHE_TTL, answer(&registry, ns, "C"))
            .await
            .unwrap();
        assert_eq!(during, before);
        store.resume.notify_one();
    });
    assert!(recovered.current_version.is_none());
    assert_eq!(store.listings.load(Ordering::Relaxed), 4);
}

#[tokio::test(start_paused = true)]
async fn sparse_dispatch_keeps_the_last_delivery_until_the_partition_idle_timeout() {
    let d = Deliveries::new().await;
    let store = Arc::new(ReactivationStore {
        inner: d.store,
        ..Default::default()
    });
    let registry = DeploymentRegistry::new(store.clone(), WorkerRegistry::default());
    let before = answer(&registry, d.ns, "C").await;
    assert_eq!(before.current_version.as_ref().unwrap().build_id.0, "C");
    store.fail_listing.store(true, Ordering::Relaxed);
    let other = NamespaceId::new();
    for _ in 0..3 {
        for _ in 0..2 {
            tokio::time::advance(ROUTING_IDLE_TIMEOUT / 3).await;
            registry.routing_snapshot(other).await.unwrap_err();
        }
        assert_eq!(answer(&registry, d.ns, "C").await, before);
    }
    tokio::time::advance(ROUTING_IDLE_TIMEOUT).await;
    registry.routing_snapshot(other).await.unwrap_err();
    assert_eq!(
        registry.routing_snapshot(d.ns).await.unwrap_err(),
        RegistryError::RoutingUnavailable
    );
}

#[tokio::test(start_paused = true)]
async fn held_snapshot_survives_an_idle_sweep_until_the_reader_releases_it() {
    let store = Arc::new(ReactivationStore::default());
    let registry = DeploymentRegistry::new(store.clone(), WorkerRegistry::default());
    let ns = NamespaceId::new();
    let held = registry.routing_snapshot(ns).await.unwrap();
    store.fail_listing.store(true, Ordering::Relaxed);
    tokio::time::advance(ROUTING_IDLE_TIMEOUT).await;
    registry
        .routing_snapshot(NamespaceId::new())
        .await
        .unwrap_err();
    assert!(Arc::ptr_eq(
        &registry.routing_snapshot(ns).await.unwrap(),
        &held
    ));
    drop(held);
    tokio::time::advance(ROUTING_IDLE_TIMEOUT).await;
    assert_eq!(
        registry.routing_snapshot(ns).await.unwrap_err(),
        RegistryError::RoutingUnavailable
    );
}

fn http_request(now: OffsetDateTime, budget: Duration) -> crate::NexusTaskRequest {
    crate::NexusTaskRequest::Http(crate::NexusHttpTaskRequest {
        header: Default::default(),
        scheduled_time: now,
        temporal_failure_responses: true,
        endpoint: "orders".into(),
        dispatch_deadline: now + budget,
        variant: crate::NexusHttpTaskRequestVariant::CancelOperation {
            service: "service".into(),
            operation: "cancel".into(),
            operation_id: "operation".into(),
            operation_token: "token".into(),
        },
    })
}

#[tokio::test(start_paused = true)]
async fn cancelled_http_reader_paces_both_its_joiner_and_new_callers() {
    let store = Arc::new(ReactivationStore::default());
    let ns = NamespaceId::new();
    let now = OffsetDateTime::UNIX_EPOCH;
    let registry = DeploymentRegistry::with_clock(
        store.clone(),
        WorkerRegistry::default(),
        Arc::new(FixedClock(now)),
    );
    let broker = routing_broker(&registry);
    let queue = TaskQueueName("q".into());
    store.pause_listing.store(true, Ordering::Relaxed);
    let start = tokio::time::Instant::now();
    let (short, long, ()) = tokio::join!(
        biased;
        broker.publish_http(ns, queue.clone(), "short".into(), http_request(now, Duration::milliseconds(250))),
        broker.publish_http(ns, queue.clone(), "long".into(), http_request(now, Duration::seconds(2))),
        async {
            store.captured.notified().await;
            tokio::time::advance(StdDuration::from_millis(250)).await;
            tokio::task::yield_now().await;
            tokio::time::advance(StdDuration::from_millis(999)).await;
            assert_eq!(registry.routing_snapshot(ns).await.unwrap_err(), RegistryError::RoutingUnavailable);
            assert_eq!(store.listings.load(Ordering::Relaxed), 1);
        }
    );
    short.unwrap_err();
    assert_eq!(start.elapsed(), StdDuration::from_millis(1250));
    assert_eq!(store.listings.load(Ordering::Relaxed), 2);
    long.unwrap().cancel().await;
}

#[tokio::test(start_paused = true)]
async fn matching_timeout_bounds_hanging_root_and_publications_without_a_shorter_deadline() {
    let store = Arc::new(ReactivationStore::default());
    let now = OffsetDateTime::UNIX_EPOCH;
    let registry = DeploymentRegistry::with_clock(
        store.clone(),
        WorkerRegistry::default(),
        Arc::new(FixedClock(now)),
    );
    let broker = routing_broker(&registry);
    let queue = TaskQueueName("q".into());
    let ns = NamespaceId::new();
    store.pause_listing.store(true, Ordering::Relaxed);
    let start = tokio::time::Instant::now();
    let (root, non_http, http) = tokio::join!(
        biased;
        registry.task_queue_versioning(ns, "q", DeploymentTaskQueueType::Workflow),
        broker.publish_http(ns, queue.clone(), "internal".into(), cancel_request()),
        broker.publish_http(ns, queue.clone(), "http".into(), http_request(now, Duration::minutes(2)))
    );
    assert_eq!(start.elapsed(), StdDuration::from_secs(60));
    assert_eq!(root.unwrap_err(), RegistryError::RoutingTimedOut);
    non_http.unwrap_err();
    http.unwrap_err();
    assert_eq!(store.listings.load(Ordering::Relaxed), 1);
    assert_eq!(broker.route_counts().await, (0, 0));
}

#[tokio::test(start_paused = true)]
async fn first_load_failure_never_dispatches_unversioned_and_http_waits_only_to_its_deadline() {
    let store = Arc::new(ReactivationStore::default());
    let ns = NamespaceId::new();
    let now = OffsetDateTime::UNIX_EPOCH;
    let registry = DeploymentRegistry::with_clock(
        store.clone(),
        WorkerRegistry::default(),
        Arc::new(FixedClock(now)),
    );
    let broker = routing_broker(&registry);
    let queue = TaskQueueName("q".into());
    store.fail_listing.store(true, Ordering::Relaxed);
    assert_eq!(
        registry.workflow_task_routing_config(ns, "q").await,
        Err(RegistryError::RoutingUnavailable)
    );
    assert_eq!(
        registry.activity_task_routing_config(ns, "q").await,
        Err(RegistryError::RoutingUnavailable)
    );
    let err = broker.dispatch_queue(ns, queue.clone()).await.unwrap_err();
    assert_eq!(err.downcast_ref(), Some(&RegistryError::RoutingUnavailable));
    assert_eq!(store.listings.load(Ordering::Relaxed), 1);
    let start = tokio::time::Instant::now();
    let mut waiters = JoinSet::new();
    for index in 0..64 {
        let broker = broker.clone();
        let queue = queue.clone();
        let budget = if index == 0 { 250 } else { 1500 };
        waiters.spawn(async move {
            let request = http_request(now, Duration::milliseconds(budget));
            broker
                .publish_http(ns, queue, index.to_string(), request)
                .await
                .unwrap_err();
            assert_eq!(start.elapsed(), StdDuration::from_millis(budget as u64));
        });
    }
    while let Some(result) = waiters.join_next().await {
        result.unwrap();
    }
    assert_eq!(store.listings.load(Ordering::Relaxed), 2);
    assert_eq!(broker.route_counts().await, (0, 0));
    store.pause_listing.store(true, Ordering::Relaxed);
    let (lease, activity, nexus, ()) = tokio::join!(
        broker.publish_http(
            ns,
            queue.clone(),
            "new".into(),
            http_request(now, Duration::SECOND)
        ),
        registry.task_queue_versioning(ns, "q", DeploymentTaskQueueType::Activity),
        registry.task_queue_versioning(ns, "q", DeploymentTaskQueueType::Nexus),
        async {
            store.captured.notified().await;
            assert_eq!(store.listings.load(Ordering::Relaxed), 3);
            store.fail_listing.store(false, Ordering::Relaxed);
            store.resume.notify_one();
        }
    );
    assert_eq!(start.elapsed(), ROUTING_CACHE_TTL * 2);
    assert!(activity.unwrap().is_none());
    assert!(nexus.unwrap().is_none());
    assert_eq!(store.listings.load(Ordering::Relaxed), 3);
    assert_eq!(broker.route_counts().await, (1, 1));
    assert!(broker.versioned_backlog_counts().await.is_empty());
    lease.unwrap().cancel().await;
    assert_eq!(broker.route_counts().await, (0, 0));
}

#[cfg(feature = "conformance")]
#[tokio::test(start_paused = true)]
async fn routing_expiry_is_independent_of_the_membership_override() {
    crate::conformance::install_registry_reads();
    let overrides = tokeira_conformance::overrides();
    overrides.reset();
    overrides
        .set(
            "history.versionMembershipCacheTTL",
            OverrideValue::Duration(StdDuration::from_secs(5)),
        )
        .unwrap();
    let store = Arc::new(ReactivationStore::default());
    let ns = NamespaceId::new();
    let registry = DeploymentRegistry::new(store.clone(), WorkerRegistry::default());
    assert_eq!(version_membership_cache_ttl(), Duration::seconds(5));
    answer(&registry, ns, "q").await;
    tokio::time::advance(StdDuration::from_secs(1)).await;
    answer(&registry, ns, "q").await;
    assert_eq!(store.listings.load(Ordering::Relaxed), 2);
    overrides.reset();
}

#[tokio::test(start_paused = true)]
async fn watcher_and_late_enqueue_record_demand_once_for_each_destination() {
    let d = Deliveries::new().await;
    let store = Arc::new(ReactivationStore {
        inner: d.store.clone(),
        ..Default::default()
    });
    let registry = DeploymentRegistry::new(store.clone(), WorkerRegistry::default());
    let broker = routing_broker(&registry);
    let ns = d.ns;
    let queue = TaskQueueName("C".into());
    d.registry
        .register_polled_deployment(register_polled_cmd(
            ns,
            "d",
            "R",
            "C",
            DeploymentTaskQueueType::Nexus,
        ))
        .await
        .unwrap();
    let (sender, mut observations) = tokio::sync::mpsc::channel(8);
    broker.set_demand_observation_sink(Arc::new(crate::ChannelDemandObservationSink::new(sender)));
    let selected = broker.dispatch_queue(ns, queue.clone()).await.unwrap();
    let first = broker
        .publish_http(ns, queue.clone(), "first".into(), cancel_request())
        .await
        .unwrap();
    assert_eq!(observations.try_recv().unwrap().build_id.0, "C");
    d.registry
        .set_current_version(set_current_cmd(ns, "d", Some("R"), None))
        .await
        .unwrap();
    let moved = observations.recv().await.unwrap();
    assert_eq!(moved.build_id.0, "R");
    assert_eq!(moved.match_kind, crate::DemandMatchKind::NoSync);
    let second = broker
        .publish_worker_compute(selected, uuid::Uuid::nil(), 1, cancel_request())
        .await;
    assert_eq!(observations.try_recv().unwrap(), moved);
    store.pause_listing.store(true, Ordering::Relaxed);
    store.captured.notified().await;
    store.pause_listing.store(true, Ordering::Relaxed);
    store.resume.notify_one();
    store.captured.notified().await;
    assert!(observations.try_recv().is_err());
    store.resume.notify_one();
    let key = crate::NexusQueueKey {
        namespace_id: ns,
        task_queue: queue,
        deployment: Some(DeploymentId("d".into())),
        build_id: Some(RuntimeBuildId("R".into())),
    };
    for _ in 0..2 {
        let task = broker
            .poll_versioned(key.clone(), StdDuration::ZERO)
            .await
            .unwrap();
        assert_eq!(task.origin, key.worker_task_origin());
    }
    first.cancel().await;
    second.cancel().await;
}

#[tokio::test(start_paused = true)]
async fn recent_poll_suppresses_no_poller_demand_on_enqueue_and_move() {
    let (registry, store, ns) = promotion_fixture().await;
    let broker = routing_broker(&registry);
    let metrics = crate::WorkerComputeQueueMetrics::default();
    broker.set_worker_compute_queue_metrics(metrics.clone());
    let (sender, mut observations) = tokio::sync::mpsc::channel(8);
    broker.set_demand_observation_sink(Arc::new(crate::ChannelDemandObservationSink::new(sender)));
    let queue = TaskQueueName("q".into());
    let key = |build: &str| crate::NexusQueueKey {
        namespace_id: ns,
        task_queue: queue.clone(),
        deployment: Some(DeploymentId("d".into())),
        build_id: Some(RuntimeBuildId(build.into())),
    };
    for build in ["C", "R"] {
        assert!(
            broker
                .poll_versioned_for_worker(
                    key(build),
                    &WorkerIdentity("worker".into()),
                    StdDuration::ZERO
                )
                .await
                .is_none()
        );
    }
    let lease = broker
        .publish_http(ns, queue.clone(), "first".into(), cancel_request())
        .await
        .unwrap();
    let destination = |build: &str| tokeira_types::WorkerComputeQueueKey {
        namespace_id: ns,
        task_queue: queue.clone(),
        task_type: tokeira_types::WorkerComputeTaskType::Nexus,
        deployment_name: DeploymentId("d".into()),
        build_id: RuntimeBuildId(build.into()),
    };
    assert_eq!(
        broker.versioned_backlog_counts().await,
        BTreeMap::from([(destination("C"), 1)])
    );
    assert!(observations.try_recv().is_err());
    store.pause_listing.store(true, Ordering::Relaxed);
    registry
        .set_current_version(set_current_cmd(ns, "d", Some("R"), None))
        .await
        .unwrap();
    store.captured.notified().await;
    store.pause_listing.store(true, Ordering::Relaxed);
    store.resume.notify_one();
    store.captured.notified().await;
    assert_eq!(
        broker.versioned_backlog_counts().await,
        BTreeMap::from([(destination("R"), 1)])
    );
    assert!(observations.try_recv().is_err());
    store.resume.notify_one();
    lease.cancel().await;
    let counts = metrics.snapshot();
    for build in ["C", "R"] {
        let count = counts[&destination(build)];
        assert_eq!((count.adds, count.removals, count.dispatches), (1, 1, 0));
    }
    tokio::time::advance(StdDuration::from_secs(5)).await;
    let next = broker
        .publish_http(ns, queue.clone(), "next".into(), cancel_request())
        .await
        .unwrap();
    let demand = observations.try_recv().unwrap();
    assert_eq!(demand.build_id.0, "R");
    assert_eq!(demand.match_kind, crate::DemandMatchKind::NoSync);
    next.cancel().await;
}

#[tokio::test(start_paused = true)]
async fn changed_ramp_on_the_same_nexus_build_repeats_demand_without_a_recent_poll() {
    let d = Deliveries::new().await;
    d.ramp(Some("R"), 10.0).await;
    let broker = routing_broker(&d.registry);
    let metrics = crate::WorkerComputeQueueMetrics::default();
    broker.set_worker_compute_queue_metrics(metrics.clone());
    let (sender, mut observations) = tokio::sync::mpsc::channel(8);
    broker.set_demand_observation_sink(Arc::new(crate::ChannelDemandObservationSink::new(sender)));
    let key = crate::NexusQueueKey {
        namespace_id: d.ns,
        task_queue: TaskQueueName("R".into()),
        deployment: Some(DeploymentId("d".into())),
        build_id: Some(RuntimeBuildId("R".into())),
    };
    let lease = broker
        .publish_http(
            d.ns,
            key.task_queue.clone(),
            "first".into(),
            cancel_request(),
        )
        .await
        .unwrap();
    let first = observations.try_recv().unwrap();
    assert_eq!(first.build_id.0, "R");
    assert_eq!(first.match_kind, crate::DemandMatchKind::NoSync);
    d.ramp(Some("R"), 20.0).await;
    assert_eq!(observations.recv().await.unwrap(), first);
    let second = broker
        .publish_http(
            d.ns,
            key.task_queue.clone(),
            "second".into(),
            cancel_request(),
        )
        .await
        .unwrap();
    assert_eq!(observations.try_recv().unwrap(), first);
    assert!(
        broker
            .poll_versioned_for_worker(
                key.clone(),
                &WorkerIdentity("worker".into()),
                StdDuration::ZERO
            )
            .await
            .is_some()
    );
    lease.cancel().await;

    d.ramp(Some("R"), 30.0).await;
    let start = tokio::time::Instant::now();
    assert!(
        tokio::time::timeout(StdDuration::from_secs(5), observations.recv())
            .await
            .is_err()
    );
    d.ramp(Some("R"), 40.0).await;
    assert_eq!(observations.recv().await.unwrap(), first);
    assert!(start.elapsed() >= StdDuration::from_secs(5));
    assert!(
        broker
            .poll_versioned(key, StdDuration::ZERO)
            .await
            .is_some()
    );
    second.cancel().await;
    let counts = metrics.snapshot();
    assert_eq!(counts.len(), 1);
    let count = counts[&first.queue_key()];
    assert_eq!((count.adds, count.removals, count.dispatches), (2, 0, 2));
}

#[tokio::test(start_paused = true)]
async fn failed_detached_read_leaves_the_post_write_attempt_available() {
    let store = Arc::new(ReactivationStore {
        allow_writes: true,
        ..Default::default()
    });
    let ns = NamespaceId::new();
    let registry = DeploymentRegistry::new(store.clone(), WorkerRegistry::default());
    store.pause_listing.store(true, Ordering::Relaxed);
    store.fail_listing.store(true, Ordering::Relaxed);
    let (first, ()) = tokio::join!(registry.routing_snapshot(ns), async {
        store.captured.notified().await;
        register(&registry, ns, &[("C", "q")]).await;
        store.resume.notify_one();
    });
    first.unwrap_err();
    store.fail_listing.store(false, Ordering::Relaxed);
    answer(&registry, ns, "q").await;
    assert_eq!(store.listings.load(Ordering::Relaxed), 2);
}

#[tokio::test(start_paused = true)]
async fn detached_success_wakes_a_retrying_initializer_and_expires_after_idle_timeout() {
    let store = Arc::new(ReactivationStore {
        allow_writes: true,
        ..Default::default()
    });
    let ns = NamespaceId::new();
    let registry = DeploymentRegistry::new(store.clone(), WorkerRegistry::default());
    store.pause_listing.store(true, Ordering::Relaxed);
    let reader = registry.clone();
    let detached = tokio::spawn(async move { reader.routing_snapshot(ns).await.unwrap() });
    store.captured.notified().await;
    register(&registry, ns, &[("C", "q")]).await;
    store.fail_listing.store(true, Ordering::Relaxed);
    let start = tokio::time::Instant::now();
    let (fallback, ()) = tokio::join!(
        biased;
        registry.wait_for_routing(ns, ROUTING_CACHE_TTL + ROUTING_CACHE_TTL / 2),
        async {
            assert_eq!(store.listings.load(Ordering::Relaxed), 2);
            tokio::time::advance(ROUTING_CACHE_TTL).await;
            tokio::task::yield_now().await;
            assert_eq!(store.listings.load(Ordering::Relaxed), 3);
            store.fail_listing.store(false, Ordering::Relaxed);
            store.resume.notify_one();
            assert!(detached.await.unwrap().invalidated());
            store.fail_listing.store(true, Ordering::Relaxed);
        }
    );
    assert!(fallback.unwrap().invalidated());
    assert_eq!(start.elapsed(), ROUTING_CACHE_TTL);
    assert_eq!(
        registry.routing_after_local_writes(ns).await.unwrap_err(),
        RegistryError::RoutingUnavailable
    );
    assert_eq!(store.listings.load(Ordering::Relaxed), 3);
    tokio::time::advance(ROUTING_IDLE_TIMEOUT).await;
    assert_eq!(
        registry.routing_snapshot(ns).await.unwrap_err(),
        RegistryError::RoutingUnavailable
    );
    assert_eq!(store.listings.load(Ordering::Relaxed), 4);
}

async fn promotion_fixture() -> (DeploymentRegistry, Arc<ReactivationStore>, NamespaceId) {
    let store = Arc::new(ReactivationStore {
        allow_writes: true,
        ..Default::default()
    });
    let ns = NamespaceId::new();
    let registry = DeploymentRegistry::new(store.clone(), WorkerRegistry::default());
    for build in ["C", "D", "R"] {
        for kind in TYPES {
            registry
                .register_polled_deployment(register_polled_cmd(ns, "d", build, "q", kind))
                .await
                .unwrap();
        }
    }
    registry
        .set_current_version(set_current_cmd(ns, "d", Some("C"), None))
        .await
        .unwrap();
    assert_eq!(
        answer(&registry, ns, "q")
            .await
            .current_version
            .unwrap()
            .build_id
            .0,
        "C"
    );
    (registry, store, ns)
}

#[tokio::test(start_paused = true)]
async fn expired_http_request_leaves_the_post_write_attempt_available() {
    let (registry, store, ns) = promotion_fixture().await;
    registry
        .set_current_version(set_current_cmd(ns, "d", Some("R"), None))
        .await
        .unwrap();
    store.pause_listing.store(true, Ordering::Relaxed);
    let broker = routing_broker(&registry);
    let queue = TaskQueueName("q".into());
    broker
        .publish_http(
            ns,
            queue,
            "expired".into(),
            http_request(registry.now(), Duration::ZERO),
        )
        .await
        .unwrap_err();
    assert_eq!(broker.route_counts().await, (0, 0));
    assert_eq!(store.listings.load(Ordering::Relaxed), 1);
    store.pause_listing.store(false, Ordering::Relaxed);
    let current = answer(&registry, ns, "q").await.current_version.unwrap();
    assert_eq!(current.build_id.0, "R");
    assert_eq!(store.listings.load(Ordering::Relaxed), 2);
}

#[tokio::test(start_paused = true)]
async fn children_dispatch_while_workflow_roots_wait_for_a_post_write_refresh() {
    let (registry, store, ns) = promotion_fixture().await;
    let broker = routing_broker(&registry);
    registry
        .set_current_version(set_current_cmd(ns, "d", Some("R"), None))
        .await
        .unwrap();
    store.pause_listing.store(true, Ordering::Relaxed);
    let (root, ()) = tokio::join!(answer(&registry, ns, "q"), async {
        store.captured.notified().await;
        tokio::time::timeout(StdDuration::ZERO, async {
            let activity = registry
                .activity_task_routing_config(ns, "q")
                .await
                .unwrap();
            assert_eq!(activity.current_version.unwrap().build_id.0, "C");
            let child = answer(&registry, ns, "/_sys/q/1").await;
            assert_eq!(child.current_version.unwrap().build_id.0, "C");
            let queue = TaskQueueName("q".into());
            let nexus = broker.dispatch_queue(ns, queue.clone()).await.unwrap();
            assert_eq!(nexus.key.build_id.unwrap().0, "C");
            let lease = broker
                .publish_http(
                    ns,
                    queue,
                    "waiting".into(),
                    http_request(registry.now(), Duration::SECOND),
                )
                .await
                .unwrap();
            lease.cancel().await;
        })
        .await
        .unwrap();
        tokio::time::timeout(StdDuration::ZERO, answer(&registry, ns, "q"))
            .await
            .unwrap_err();
        assert_eq!(store.listings.load(Ordering::Relaxed), 2);
        store.resume.notify_one();
    });
    assert_eq!(root.current_version.unwrap().build_id.0, "R");
}

#[tokio::test(start_paused = true)]
async fn shutdown_releases_a_pending_refresh_started_by_nexus_dispatch() {
    let (registry, store, ns) = promotion_fixture().await;
    let shutdown = RuntimeShutdownHandle::new();
    let registry = registry.with_shutdown(shutdown.clone());
    registry
        .set_current_version(set_current_cmd(ns, "d", Some("R"), None))
        .await
        .unwrap();
    store.pause_listing.store(true, Ordering::Relaxed);
    let start = tokio::time::Instant::now();
    let dispatch = routing_broker(&registry)
        .dispatch_queue(ns, TaskQueueName("q".into()))
        .await
        .unwrap();
    assert_eq!(dispatch.key.build_id.unwrap().0, "C");
    store.captured.notified().await;
    assert_eq!(shutdown.remaining_tasks(), 1);
    shutdown.begin_shutdown();
    shutdown
        .wait(Instant::now() + ROUTING_CACHE_TTL)
        .await
        .unwrap();
    assert_eq!(shutdown.remaining_tasks(), 0);
    assert_eq!(start.elapsed(), StdDuration::ZERO);
    assert_eq!(
        registry.routing_after_local_writes(ns).await.unwrap_err(),
        RegistryError::RoutingUnavailable
    );
    assert_eq!(store.listings.load(Ordering::Relaxed), 2);
}

#[tokio::test(start_paused = true)]
async fn shutdown_answers_a_workflow_root_that_waits_for_its_read() {
    let (registry, store, ns) = promotion_fixture().await;
    let shutdown = RuntimeShutdownHandle::new();
    let registry = registry.with_shutdown(shutdown.clone());
    registry
        .set_current_version(set_current_cmd(ns, "d", Some("R"), None))
        .await
        .unwrap();
    store.pause_listing.store(true, Ordering::Relaxed);
    let start = tokio::time::Instant::now();
    let (root, ()) = tokio::join!(registry.workflow_task_routing_config(ns, "q"), async {
        store.captured.notified().await;
        shutdown.begin_shutdown();
    });
    assert_eq!(root.unwrap_err(), RegistryError::RoutingUnavailable);
    shutdown
        .wait(Instant::now() + ROUTING_CACHE_TTL)
        .await
        .unwrap();
    assert_eq!(start.elapsed(), StdDuration::ZERO);
}

#[tokio::test(start_paused = true)]
async fn http_starts_a_refresh_without_waiting_and_the_watcher_joins_it() {
    let (registry, store, ns) = promotion_fixture().await;
    let broker = routing_broker(&registry);
    registry
        .set_current_version(set_current_cmd(ns, "d", Some("R"), None))
        .await
        .unwrap();
    store.pause_listing.store(true, Ordering::Relaxed);
    let queue = TaskQueueName("q".into());
    let key = |build: &str| crate::NexusQueueKey {
        namespace_id: ns,
        task_queue: queue.clone(),
        deployment: Some(DeploymentId("d".into())),
        build_id: Some(RuntimeBuildId(build.into())),
    };
    let start = tokio::time::Instant::now();
    let lease = broker
        .publish_http(
            ns,
            queue.clone(),
            "waiting".into(),
            http_request(registry.now(), Duration::SECOND),
        )
        .await
        .unwrap();
    assert_eq!(start.elapsed(), StdDuration::ZERO);
    let current = tokeira_types::WorkerComputeQueueKey {
        namespace_id: ns,
        task_queue: queue.clone(),
        task_type: tokeira_types::WorkerComputeTaskType::Nexus,
        deployment_name: DeploymentId("d".into()),
        build_id: RuntimeBuildId("C".into()),
    };
    assert_eq!(
        broker.versioned_backlog_counts().await,
        BTreeMap::from([(current, 1)])
    );
    store.captured.notified().await;
    assert!(
        broker
            .poll_versioned(key("R"), ROUTING_CACHE_TTL / 4)
            .await
            .is_none()
    );
    assert_eq!(store.listings.load(Ordering::Relaxed), 2);
    let resumed = tokio::time::Instant::now();
    store.resume.notify_one();
    let task = broker
        .poll_versioned(key("R"), ROUTING_CACHE_TTL / 2)
        .await
        .unwrap();
    assert_eq!(resumed.elapsed(), StdDuration::ZERO);
    assert_eq!(task.origin, key("R").worker_task_origin());
    assert_eq!(store.listings.load(Ordering::Relaxed), 2);
    lease.cancel().await;
}

#[tokio::test(start_paused = true)]
async fn remote_promotion_reaches_the_root_after_a_hanging_refresh_and_retry() {
    let (registry, store, ns) = promotion_fixture().await;
    let remote = DeploymentRegistry::new(store.clone(), WorkerRegistry::default());
    remote
        .set_current_version(set_current_cmd(ns, "d", Some("R"), None))
        .await
        .unwrap();
    tokio::time::advance(ROUTING_CACHE_TTL).await;
    store.pause_listing.store(true, Ordering::Relaxed);
    let start = tokio::time::Instant::now();
    let activity = registry
        .activity_task_routing_config(ns, "q")
        .await
        .unwrap();
    assert_eq!(activity.current_version.unwrap().build_id.0, "C");
    assert_eq!(start.elapsed(), StdDuration::ZERO);
    store.captured.notified().await;
    let root = answer(&registry, ns, "q").await;
    assert_eq!(root.current_version.unwrap().build_id.0, "C");
    let mut refresh = registry.routing_cache.lock().unwrap().namespaces[&ns]
        .load
        .clone()
        .unwrap();
    refresh.changed().await.unwrap();
    assert!(refresh.borrow().is_none());
    assert_eq!(start.elapsed(), MATCHING_CALL_TIMEOUT);
    let root = answer(&registry, ns, "q").await;
    assert_eq!(root.current_version.unwrap().build_id.0, "C");
    assert_eq!(store.listings.load(Ordering::Relaxed), 2);
    tokio::time::advance(ROUTING_CACHE_TTL).await;
    let root = answer(&registry, ns, "q").await;
    assert_eq!(root.current_version.unwrap().build_id.0, "R");
    assert_eq!(store.listings.load(Ordering::Relaxed), 3);
}

#[tokio::test(start_paused = true)]
async fn detached_success_advances_parent_fallback_but_cannot_route_the_workflow_root() {
    let (registry, store, ns) = promotion_fixture().await;
    registry
        .set_current_version(set_current_cmd(ns, "d", Some("D"), None))
        .await
        .unwrap();
    store.pause_listing.store(true, Ordering::Relaxed);
    let (first, joined, ()) = tokio::join!(
        biased;
        registry.routing_snapshot(ns),
        registry.routing_from(ns, RoutingSource::WorkflowRoot),
        async {
            store.captured.notified().await;
            registry.set_current_version(set_current_cmd(ns, "d", Some("R"), None)).await.unwrap();
            store.resume.notify_one();
        }
    );
    assert_eq!(
        first
            .unwrap()
            .nexus_routing("q")
            .current_version
            .unwrap()
            .build_id
            .0,
        "C"
    );
    let delivered = joined.unwrap();
    assert!(delivered.invalidated());
    assert_eq!(
        delivered
            .nexus_routing("q")
            .current_version
            .unwrap()
            .build_id
            .0,
        "D"
    );
    store.fail_listing.store(true, Ordering::Relaxed);
    assert!(Arc::ptr_eq(
        &delivered,
        &registry.routing_snapshot(ns).await.unwrap()
    ));
    assert_eq!(
        answer(&registry, ns, "/_sys/q/1")
            .await
            .current_version
            .unwrap()
            .build_id
            .0,
        "D"
    );
    assert_eq!(
        registry
            .activity_task_routing_config(ns, "q")
            .await
            .unwrap()
            .current_version
            .unwrap()
            .build_id
            .0,
        "D"
    );
    assert_eq!(
        registry
            .workflow_task_routing_config(ns, "q")
            .await
            .unwrap_err(),
        RegistryError::RoutingUnavailable
    );
    assert_eq!(store.listings.load(Ordering::Relaxed), 3);
    store.fail_listing.store(false, Ordering::Relaxed);
    tokio::time::advance(ROUTING_CACHE_TTL).await;
    assert_eq!(
        answer(&registry, ns, "q")
            .await
            .current_version
            .unwrap()
            .build_id
            .0,
        "R"
    );
}

#[tokio::test(start_paused = true)]
async fn promotion_clears_a_failed_refresh_once_and_workflow_roots_share_the_retry() {
    let (registry, store, ns) = promotion_fixture().await;
    tokio::time::advance(ROUTING_CACHE_TTL).await;
    store.fail_listing.store(true, Ordering::Relaxed);
    assert_eq!(
        answer(&registry, ns, "q")
            .await
            .current_version
            .unwrap()
            .build_id
            .0,
        "C"
    );
    registry
        .set_current_version(set_current_cmd(ns, "d", Some("R"), None))
        .await
        .unwrap();
    store.pause_listing.store(true, Ordering::Relaxed);
    let (root, parent, ()) = tokio::join!(
        biased;
        registry.workflow_task_routing_config(ns, "q"),
        registry.activity_task_routing_config(ns, "q"),
        async {
            store.captured.notified().await;
            store.resume.notify_one();
        }
    );
    assert_eq!(root.unwrap_err(), RegistryError::RoutingUnavailable);
    assert_eq!(parent.unwrap().current_version.unwrap().build_id.0, "C");
    for _ in 0..32 {
        assert_eq!(
            registry
                .workflow_task_routing_config(ns, "q")
                .await
                .unwrap_err(),
            RegistryError::RoutingUnavailable
        );
    }
    assert_eq!(store.listings.load(Ordering::Relaxed), 3);
    store.fail_listing.store(false, Ordering::Relaxed);
    tokio::time::advance(ROUTING_CACHE_TTL).await;
    store.pause_listing.store(true, Ordering::Relaxed);
    let (owner, joiner, ()) = tokio::join!(
        biased;
        answer(&registry, ns, "q"),
        answer(&registry, ns, "q"),
        async {
            store.captured.notified().await;
            store.resume.notify_one();
        }
    );
    assert_eq!(owner, joiner);
    assert_eq!(owner.current_version.unwrap().build_id.0, "R");
    assert_eq!(store.listings.load(Ordering::Relaxed), 4);
}

#[tokio::test(start_paused = true)]
async fn applied_write_fences_a_listing_that_started_before_it() {
    let store = Arc::new(ReactivationStore {
        allow_writes: true,
        ..Default::default()
    });
    let ns = NamespaceId::new();
    let registry = DeploymentRegistry::new(store.clone(), WorkerRegistry::default());
    register(&registry, ns, &[("C", "q")]).await;
    store.pause_listing.store(true, Ordering::Relaxed);
    let (before, after) = tokio::join!(registry.routing_snapshot(ns), async {
        store.captured.notified().await;
        registry
            .set_current_version(set_current_cmd(ns, "d", Some("C"), None))
            .await
            .unwrap();
        let after = registry.routing_snapshot(ns).await.unwrap();
        store.resume.notify_one();
        after
    });
    let before = before.unwrap();
    assert!(before.invalidated());
    assert!(after.newer_than(&before));
    assert!(Arc::ptr_eq(
        &registry.routing_snapshot(ns).await.unwrap(),
        &after
    ));
    assert_eq!(
        answer(&registry, ns, "q")
            .await
            .current_version
            .unwrap()
            .build_id
            .0,
        "C"
    );
    assert_eq!(store.listings.load(Ordering::Relaxed), 2);
}

#[tokio::test(start_paused = true)]
async fn registrations_during_a_slow_listing_do_not_restart_dispatch() {
    let store = Arc::new(ReactivationStore {
        allow_writes: true,
        ..Default::default()
    });
    let ns = NamespaceId::new();
    let registry = DeploymentRegistry::new(store.clone(), WorkerRegistry::default());
    register(&registry, ns, &[("C", "base")]).await;
    registry
        .set_current_version(set_current_cmd(ns, "d", Some("C"), None))
        .await
        .unwrap();
    store.pause_listing.store(true, Ordering::Relaxed);
    let (one, two, ()) = tokio::join!(
        biased;
        answer(&registry, ns, "q0"),
        answer(&registry, ns, "q1"),
        async {
            store.captured.notified().await;
            for index in 0..24 {
                register(&registry, ns, &[("C", &format!("q{index}"))]).await;
            }
            store.resume.notify_one();
        }
    );
    assert!(one.current_version.is_none());
    assert!(two.current_version.is_none());
    assert_eq!(store.listings.load(Ordering::Relaxed), 1);
    assert_eq!(
        answer(&registry, ns, "q0")
            .await
            .current_version
            .unwrap()
            .build_id
            .0,
        "C"
    );
    assert_eq!(store.listings.load(Ordering::Relaxed), 2);
}

#[tokio::test(start_paused = true)]
async fn waiting_nexus_follows_local_and_remote_changes_without_extending_the_attempt() {
    for remote in [false, true] {
        let d = Deliveries::new().await;
        let broker = routing_broker(&d.registry);
        let ns = d.ns;
        let queue = TaskQueueName("C".into());
        d.registry
            .register_polled_deployment(register_polled_cmd(
                ns,
                "d",
                "R",
                "C",
                DeploymentTaskQueueType::Nexus,
            ))
            .await
            .unwrap();
        let lease = broker
            .publish_http(ns, queue.clone(), "waiter".into(), cancel_request())
            .await
            .unwrap();
        let key = |build: &str| crate::NexusQueueKey {
            namespace_id: ns,
            task_queue: queue.clone(),
            deployment: Some(DeploymentId("d".into())),
            build_id: Some(RuntimeBuildId(build.into())),
        };
        let queued = broker.versioned_backlog_counts().await;
        assert_eq!(queued.len(), 1);
        let (destination, count) = queued.first_key_value().unwrap();
        assert_eq!(destination.namespace_id, ns);
        assert_eq!(destination.task_queue, queue);
        assert_eq!(destination.deployment_name.0, "d");
        assert_eq!(destination.build_id.0, "C");
        assert_eq!(*count, 1);
        let writer = if remote {
            registry_for_store_at(d.store, OffsetDateTime::UNIX_EPOCH)
        } else {
            d.registry
        };
        let start = tokio::time::Instant::now();
        let (task, ()) = tokio::join!(
            broker.poll_versioned(key("R"), StdDuration::from_secs(2)),
            async {
                writer
                    .set_current_version(set_current_cmd(ns, "d", Some("R"), None))
                    .await
                    .unwrap();
            }
        );
        let task = task.unwrap();
        assert_eq!(start.elapsed(), StdDuration::from_secs(u64::from(remote)));
        assert_eq!(task.origin, key("R").worker_task_origin());
        assert_eq!(
            broker.consume(&task.token.task_id).await,
            Some(crate::NexusTaskCorrelation::Http {
                waiter_id: "waiter".into(),
                origin: task.origin,
            })
        );
        assert!(
            broker
                .poll_versioned(key("C"), StdDuration::ZERO)
                .await
                .is_none()
        );
        assert!(broker.consume(&task.token.task_id).await.is_none());
        lease.cancel().await;
    }
}

#[tokio::test(start_paused = true)]
async fn redirected_workflow_offers_keep_their_reply_deadline_and_cleanup_index() {
    let d = Deliveries::new().await;
    let ns = d.ns;
    d.registry
        .register_polled_deployment(register_polled_cmd(
            ns,
            "d",
            "R",
            "C",
            DeploymentTaskQueueType::Nexus,
        ))
        .await
        .unwrap();
    let shutdown = RuntimeShutdownHandle::new();
    let broker = crate::NexusTaskBroker::default().with_stack(
        Arc::new(tokeira_types::RandomIdentities),
        shutdown.clone(),
        Arc::new(RwLock::new(Some(d.registry.clone()))),
    );
    let metrics = crate::WorkerComputeQueueMetrics::default();
    broker.set_worker_compute_queue_metrics(metrics.clone());
    let (sender, mut observations) = tokio::sync::mpsc::channel(6);
    broker.set_demand_observation_sink(Arc::new(crate::ChannelDemandObservationSink::new(sender)));
    let owner = Arc::new(RwLock::new(crate::ShardOwner::new(1)));
    let home = ShardId(0);
    owner.write().unwrap().record_acquired(home, ShardEpoch(1));
    owner.write().unwrap().mark_active(home);
    let run = RunKey::new();
    let queue = TaskQueueName("C".into());
    let now = d.registry.now();
    let row = |event| OperationRow {
        incarnation: OperationIncarnation {
            key: OperationKey {
                source_run: run,
                kind: OperationKind::NexusCancel,
                initiating_event: event,
            },
            requested_event: event + 3,
            attempt: 0,
        },
        source_home: home,
        due_at: now,
        target: None,
    };
    for event in 1..=3 {
        let authority = crate::NexusDeliveryAuthority::new(
            row(event),
            crate::outbound::driver::Attempt::capture(&owner, home).unwrap(),
            now,
            StdDuration::from_secs(3),
        );
        broker
            .publish_recoverable_workflow(
                broker.dispatch_queue(ns, queue.clone()).await.unwrap(),
                run,
                "operation".into(),
                event,
                crate::NexusWorkflowAttempt {
                    generation: 0,
                    requested_event_id: Some(event + 3),
                },
                cancel_request(),
                authority,
                BTreeMap::from([("x-tenant".into(), "acme".into())]),
            )
            .await;
        assert_eq!(observations.try_recv().unwrap().build_id.0, "C");
    }
    d.registry
        .set_current_version(set_current_cmd(ns, "d", Some("R"), None))
        .await
        .unwrap();
    for _ in 0..3 {
        assert_eq!(observations.recv().await.unwrap().build_id.0, "R");
    }
    broker.remove_operation(run, 2).await;
    assert_eq!(broker.route_counts().await, (2, 2));
    assert!(broker.workflow_delivery(&row(2)).await.is_none());
    tokio::time::advance(StdDuration::from_secs(1)).await;
    let key = crate::NexusQueueKey {
        namespace_id: ns,
        task_queue: queue,
        deployment: Some(DeploymentId("d".into())),
        build_id: Some(RuntimeBuildId("R".into())),
    };
    let task = broker
        .poll_versioned(key.clone(), StdDuration::ZERO)
        .await
        .unwrap();
    assert_eq!(task.header["x-tenant"], "acme");
    assert_eq!(task.header["request-timeout"], "1s");
    assert_eq!(task.origin, key.worker_task_origin());
    assert!(matches!(
        broker.consume(&task.token.task_id).await,
        Some(crate::NexusTaskCorrelation::Workflow { origin, scheduled_event_id: 1, .. })
            if origin == task.origin
    ));
    assert!(broker.consume(&task.token.task_id).await.is_none());
    tokio::time::advance(StdDuration::from_secs(1)).await;
    shutdown.close_registration();
    shutdown
        .wait(Instant::now() + StdDuration::from_secs(4))
        .await
        .unwrap();
    assert_eq!(broker.route_counts().await, (1, 0));
    assert!(
        broker
            .poll_versioned(key, StdDuration::ZERO)
            .await
            .is_none()
    );
    assert_eq!(broker.route_counts().await, (1, 0));
    let expired = broker.workflow_delivery(&row(3)).await.unwrap();
    assert_eq!(expired.deadline(), now + Duration::seconds(2));
    broker.retire_delivery(&expired).await;
    assert_eq!(broker.route_counts().await, (0, 0));
    let counts: Vec<_> = metrics
        .snapshot()
        .into_iter()
        .map(|(key, c)| (key.build_id.0, c.adds, c.removals, c.dispatches))
        .collect();
    assert_eq!(counts, [("C".into(), 3, 3, 0), ("R".into(), 3, 2, 1)]);
}

#[tokio::test(start_paused = true)]
async fn waiting_nexus_never_moves_an_expired_attempt() {
    let d = Deliveries::new().await;
    let ns = d.ns;
    let clock = Arc::new(AdjustableClock(Mutex::new(OffsetDateTime::UNIX_EPOCH)));
    let registry =
        DeploymentRegistry::with_clock(d.store, WorkerRegistry::default(), clock.clone());
    let broker = routing_broker(&registry);
    let queue = TaskQueueName("C".into());
    let request = http_request(clock.now(), Duration::milliseconds(500));
    let lease = broker
        .publish_http(ns, queue.clone(), "waiter".into(), request)
        .await
        .unwrap();
    d.registry
        .set_current_version(set_current_cmd(ns, "d", None, None))
        .await
        .unwrap();
    clock.advance(Duration::milliseconds(500));
    assert!(
        broker
            .poll(ns, queue.clone(), StdDuration::from_secs(2))
            .await
            .is_none()
    );
    assert_eq!(broker.route_counts().await, (0, 0));
    assert!(broker.versioned_backlog_counts().await.is_empty());
    lease.cancel().await;
}

#[tokio::test(start_paused = true)]
async fn watcher_exits_before_another_failed_read_when_the_last_task_expires() {
    let store = Arc::new(ReactivationStore::default());
    let ns = NamespaceId::new();
    let clock = Arc::new(AdjustableClock(Mutex::new(OffsetDateTime::UNIX_EPOCH)));
    let registry =
        DeploymentRegistry::with_clock(store.clone(), WorkerRegistry::default(), clock.clone());
    let shutdown = RuntimeShutdownHandle::new();
    let broker = crate::NexusTaskBroker::default().with_stack(
        Arc::new(tokeira_types::RandomIdentities),
        shutdown.clone(),
        Arc::new(RwLock::new(Some(registry))),
    );
    let queue = TaskQueueName("q".into());
    let request = http_request(clock.now(), Duration::seconds(2));
    let lease = broker
        .publish_http(ns, queue.clone(), "waiter".into(), request)
        .await
        .unwrap();
    store.fail_listing.store(true, Ordering::Relaxed);
    store.pause_listing.store(true, Ordering::Relaxed);
    store.captured.notified().await;
    store.resume.notify_one();
    clock.advance(Duration::seconds(2));
    shutdown.close_registration();
    shutdown
        .wait(Instant::now() + StdDuration::from_secs(4))
        .await
        .unwrap();
    assert_eq!(store.listings.load(Ordering::Relaxed), 2);
    assert_eq!(broker.route_counts().await, (0, 0));
    lease.cancel().await;
}

fn assert_notification(config: &StoredRoutingConfig, id: &str, build: Option<&str>, revision: i64) {
    let mut state = open_state(
        id.into(),
        Some(WorkflowVersioningInfo {
            behavior: VersioningBehavior::Pinned,
            deployment_version: Some(WorkerDeploymentVersionRef {
                deployment_name: "d".into(),
                build_id: "pin".into(),
            }),
            ..Default::default()
        }),
    );
    let (target, observed) = directive_target_with_revision(config, &state.workflow_id, false);
    assert_eq!(target.as_ref().map(|v| v.build_id.as_str()), build);
    assert_eq!(observed, revision);
    assert!(state.apply_target_version_observation(true, target, observed));
    assert_eq!(
        state.versioning_info.unwrap().last_notified_revision,
        revision
    );
}

#[tokio::test]
async fn skipped_activity_and_nexus_keep_their_split_when_the_workflow_queue_receives_a_build() {
    let (registry, _) = registry_with_store();
    let ns = NamespaceId::new();
    for kind in TYPES {
        registry
            .register_polled_deployment(register_polled_cmd(ns, "d", "C", "same", kind))
            .await
            .unwrap();
    }
    register(&registry, ns, &[("R", "same")]).await;
    registry
        .set_current_version(set_current_cmd(ns, "d", Some("C"), None))
        .await
        .unwrap();
    let broker = routing_broker(&registry);
    let queue = TaskQueueName("same".into());
    assert_eq!(
        broker
            .dispatch_queue(ns, queue.clone())
            .await
            .unwrap()
            .key
            .build_id
            .unwrap()
            .0,
        "C"
    );
    registry
        .set_ramping_version(set_ramping_cmd(ns, "d", None, 10.0, None))
        .await
        .unwrap();
    registry
        .set_ramping_version(set_ramping_cmd(ns, "d", Some("R"), 100.0, None))
        .await
        .unwrap();
    for kind in TYPES {
        let view = registry
            .task_queue_versioning(ns, "same", kind)
            .await
            .unwrap()
            .unwrap();
        if kind == DeploymentTaskQueueType::Workflow {
            assert_eq!(view.ramping_version.unwrap().build_id.0, "R");
            assert_eq!(view.ramping_percentage, 100.0);
        } else {
            assert!(view.ramping_to_unversioned);
            assert_eq!(view.ramping_percentage, 10.0);
        }
    }
    {
        let config = registry
            .activity_task_routing_config(ns, "same")
            .await
            .unwrap();
        assert_eq!(
            directive_target_with_revision(&config, &WorkflowId("wf-3".into()), false),
            (None, 2)
        );
        let (target, revision) =
            directive_target_with_revision(&config, &WorkflowId("wf-1".into()), false);
        assert_eq!((target.unwrap().build_id, revision), ("C".to_owned(), 2));
    }
    let lease = broker
        .publish_http(
            ns,
            queue.clone(),
            "waiter".into(),
            crate::NexusTaskRequest::CancelOperation {
                service: "svc".into(),
                operation: "cancel".into(),
                operation_id: "op".into(),
                operation_token: "token".into(),
            },
        )
        .await
        .unwrap();
    assert!(broker.poll(ns, queue, StdDuration::ZERO).await.is_some());
    lease.cancel().await;
}

#[tokio::test]
async fn late_registration_delivers_the_ramp_revision_but_repolls_do_not() {
    let (registry, _) = registry_with_store();
    let ns = NamespaceId::new();
    register(&registry, ns, &[("C", "early"), ("R", "ramp")]).await;
    registry
        .set_current_version(set_current_cmd(ns, "d", Some("C"), None))
        .await
        .unwrap();
    registry
        .set_ramping_version(set_ramping_cmd(ns, "d", Some("R"), 25.0, None))
        .await
        .unwrap();
    register(&registry, ns, &[("C", "/_sys/early/1"), ("C", "late")]).await;
    let mut activity = poll(ns, "R", "early");
    activity.task_queue_type = DeploymentTaskQueueType::Activity;
    registry.register_polled_deployment(activity).await.unwrap();
    let workflow = registry
        .task_queue_versioning(ns, "early", DeploymentTaskQueueType::Workflow)
        .await
        .unwrap()
        .unwrap();
    let activity = registry
        .task_queue_versioning(ns, "early", DeploymentTaskQueueType::Activity)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(workflow.current_version.unwrap().build_id.0, "C");
    assert_eq!(workflow.ramping_version, None);
    assert_eq!(activity.current_version, None);
    assert_eq!(activity.ramping_version.unwrap().build_id.0, "R");
    assert_eq!(
        answer(&registry, ns, "early")
            .await
            .current_version_revision_number,
        1
    );
    let late = answer(&registry, ns, "/_sys/late/2").await;
    assert_notification(&answer(&registry, ns, "early").await, "wf-1", Some("C"), 1);
    assert_notification(&late, "wf-1", Some("C"), 2);
    assert_eq!(late.current_version_revision_number, 2);
    assert_eq!(late.ramping_version, None);
    register(&registry, ns, &[("W", "early")]).await;
    assert_eq!(answer(&registry, ns, "early").await, late);
}

#[tokio::test]
async fn demoted_current_and_displaced_ramp_deliver_to_their_own_queues() {
    let (registry, store) = registry_with_store();
    let ns = NamespaceId::new();
    register(
        &registry,
        ns,
        &[("C", "old"), ("C", "shared"), ("R", "shared"), ("N", "new")],
    )
    .await;
    registry
        .set_current_version(set_current_cmd(ns, "d", Some("C"), None))
        .await
        .unwrap();
    registry
        .set_ramping_version(set_ramping_cmd(ns, "d", Some("R"), 25.0, None))
        .await
        .unwrap();
    registry
        .set_current_version(set_current_cmd(ns, "d", Some("N"), None))
        .await
        .unwrap();
    let demoted = answer(&registry, ns, "shared").await;
    assert_notification(&demoted, "wf-3", Some("R"), 3);
    assert_eq!(demoted.current_version_revision_number, 0);
    assert_eq!(demoted.ramping_version_revision_number, 3);
    assert_eq!(demoted.ramping_version.unwrap().build_id.0, "R");
    registry
        .set_ramping_version(set_ramping_cmd(ns, "d", Some("C"), 50.0, None))
        .await
        .unwrap();
    assert_eq!(
        answer(&registry, ns, "old")
            .await
            .ramping_version_revision_number,
        4
    );
    registry
        .set_ramping_version(set_ramping_cmd(ns, "d", Some("R"), 75.0, None))
        .await
        .unwrap();
    let old = answer(&registry, ns, "old").await;
    assert_eq!(old.revision_number, 0);
    assert_eq!(old.ramping_version_revision_number, 0);
    assert_eq!(old.ramping_version, None);
    assert_eq!(old.ramping_version_percentage, 0.0);
    registry
        .set_ramping_version(set_ramping_cmd(ns, "d", None, 10.0, None))
        .await
        .unwrap();
    let shared = answer(&registry, ns, "shared").await;
    assert_notification(&shared, "wf-3", None, 6);
    assert!(shared.ramping_to_unversioned);
    assert_eq!(shared.ramping_version_revision_number, 6);
    registry
        .apply_version_drainage(
            ns,
            DeploymentName("d".into()),
            BuildId("C".into()),
            VersionDrainageStatus::Drained,
        )
        .await
        .unwrap();
    assert_eq!(answer(&registry, ns, "old").await, old);
    registry
        .delete_version(delete_version_cmd(ns, "d", Some("C"), "", false))
        .await
        .unwrap();
    let record = store
        .load_deployment(&deployment_key(ns, "d"))
        .await
        .unwrap()
        .unwrap();
    assert!(!record.queue_routing.keys().any(|key| key.name == "old"));
    assert_eq!(answer(&registry, ns, "shared").await, shared);
    registry
        .delete_version(delete_version_cmd(ns, "d", Some("R"), "", true))
        .await
        .unwrap();
    let record = store
        .load_deployment(&deployment_key(ns, "d"))
        .await
        .unwrap()
        .unwrap();
    assert!(!record.queue_routing.keys().any(|key| key.name == "shared"));
    assert_eq!(
        answer(&registry, ns, "shared").await,
        StoredRoutingConfig::default()
    );
}

#[tokio::test]
async fn legacy_answers_survive_an_unrelated_change_and_snapshot_restart() {
    let (registry, store) = registry_with_store();
    let ns = NamespaceId::new();
    register(
        &registry,
        ns,
        &[("C", "c"), ("C", "both"), ("R", "both"), ("R", "r")],
    )
    .await;
    registry
        .set_current_version(set_current_cmd(ns, "d", Some("C"), None))
        .await
        .unwrap();
    registry
        .set_ramping_version(set_ramping_cmd(ns, "d", Some("R"), 25.0, None))
        .await
        .unwrap();
    let key = deployment_key(ns, "d");
    let mut legacy = store.load_deployment(&key).await.unwrap().unwrap();
    legacy.queue_routing.clear();
    let token = legacy.conflict_token;
    assert!(matches!(
        store.put_deployment(legacy, Some(token)).await.unwrap(),
        DeploymentCasResult::Applied { .. }
    ));
    let restored =
        Arc::new(InMemoryStore::from_snapshot(&store.snapshot().await.unwrap()).unwrap());
    let registry = registry_for_store_at(restored.clone(), OffsetDateTime::UNIX_EPOCH);
    for (queue, current, ramp) in [("c", 1, 0), ("both", 2, 2), ("r", 0, 2)] {
        let config = answer(&registry, ns, queue).await;
        assert_eq!(
            (
                config.current_version_revision_number,
                config.ramping_version_revision_number
            ),
            (current, ramp)
        );
        assert_eq!(config.current_version.is_some(), current > 0);
        assert_eq!(config.ramping_version.is_some(), ramp > 0);
    }
    let before = answer(&registry, ns, "c").await;
    let recorder = DebuggingRecorder::new();
    let _guard = metrics::set_default_local_recorder(&recorder);
    registry
        .set_ramping_version(set_ramping_cmd(ns, "d", Some("R"), 50.0, None))
        .await
        .unwrap();
    register(&registry, ns, &[("C", "new")]).await;
    let counters = recorder.snapshotter().snapshot().into_vec();
    let (_, _, _, value) = counters
        .iter()
        .find(|(key, ..)| key.key().name() == crate::metrics::QUEUE_ROUTING_RESEEDS_TOTAL)
        .unwrap();
    assert!(matches!(value, DebugValue::Counter(1)));
    let snapshot = restored.snapshot().await.unwrap();
    let registry = registry_for_store_at(
        Arc::new(InMemoryStore::from_snapshot(&snapshot).unwrap()),
        OffsetDateTime::UNIX_EPOCH,
    );
    assert_eq!(answer(&registry, ns, "c").await, before);
    assert_eq!(
        answer(&registry, ns, "both")
            .await
            .current_version_revision_number,
        3
    );
}

#[tokio::test]
async fn concurrent_registration_and_routing_retry_both_orders() {
    for register_first in [false, true] {
        let ns = NamespaceId::new();
        let store = Arc::new(ReactivationStore::default());
        let immediate = registry_for_store_at(store.inner.clone(), OffsetDateTime::UNIX_EPOCH);
        let paused = DeploymentRegistry::new(store.clone(), WorkerRegistry::default());
        register(&immediate, ns, &[("C", "base"), ("R", "base"), ("C", "q")]).await;
        immediate
            .set_current_version(set_current_cmd(ns, "d", Some("C"), None))
            .await
            .unwrap();
        let run = |registry: DeploymentRegistry, registration: bool| async move {
            if registration {
                register(&registry, ns, &[("R", "q")]).await;
            } else {
                registry
                    .set_ramping_version(set_ramping_cmd(ns, "d", Some("R"), 70.0, None))
                    .await
                    .unwrap();
            }
        };
        tokio::join!(run(paused, !register_first), async {
            store.writing.notified().await;
            run(immediate.clone(), register_first).await;
            store.release.notify_one();
            store.writing.notified().await;
            store.release.notify_one();
        });
        assert_eq!(store.writes.load(Ordering::Relaxed), 2);
        let config = answer(&immediate, ns, "q").await;
        assert_notification(&config, "wf-3", Some("R"), 2);
        assert_eq!(config.ramping_version.unwrap().build_id.0, "R");
        assert_eq!(config.ramping_version_percentage, 70.0);
        assert_eq!(config.current_version_revision_number, 2);
        assert_eq!(config.ramping_version_revision_number, 2);
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct ModelRoute {
    current: Option<&'static str>,
    current_set: bool,
    ramp: Option<&'static str>,
    percentage: u8,
    revision: i64,
}

#[derive(Default)]
struct ModelQueue {
    members: BTreeSet<&'static str>,
    route: ModelRoute,
}

impl ModelQueue {
    fn receives(&self, sender: Option<&str>) -> bool {
        sender.is_some_and(|build| self.members.contains(build))
    }

    fn seed(&mut self, mut route: ModelRoute, current_revision: i64, ramp_revision: i64) {
        if self.members.is_empty() {
            return;
        }
        let has_current = route.current.is_none() || self.receives(route.current);
        if route.ramp.is_none() && !has_current {
            route.percentage = 0;
        }
        let has_ramp = self.receives(route.ramp) || (route.ramp.is_none() && route.percentage > 0);
        route.revision = match (has_current, has_ramp) {
            (true, true) => route.revision,
            (true, false) => current_revision,
            (false, true) => ramp_revision,
            (false, false) => 0,
        };
        self.route = route;
    }

    fn check(&self, actual: StoredRoutingConfig) {
        let route = self.route;
        let current = route.current.filter(|build| self.members.contains(build));
        let ramp = route.ramp.filter(|build| self.members.contains(build));
        let percentage = if route.ramp == ramp {
            route.percentage
        } else {
            0
        };
        let current_revision = if route.current_set && current == route.current {
            route.revision
        } else {
            0
        };
        assert_eq!(
            actual
                .current_version
                .as_ref()
                .map(|v| v.build_id.0.as_str()),
            current
        );
        assert_eq!(actual.current_version_revision_number, current_revision);
        assert_eq!(actual.ramping_version_percentage, f32::from(percentage));
        assert_eq!(
            actual
                .ramping_version
                .as_ref()
                .map(|v| v.build_id.0.as_str()),
            ramp
        );
        if ramp.is_some() || percentage > 0 {
            assert_eq!(actual.ramping_version_revision_number, route.revision);
        }
        for (id, on_ramp) in [("wf-1", percentage == 100), ("wf-3", percentage > 0)] {
            let selected = routing_config_target(&actual, &WorkflowId(id.into()));
            assert_eq!(
                selected.as_ref().map(|v| v.build_id.as_str()),
                if on_ramp { ramp } else { current }
            );
        }
    }
}

async fn evict(registry: &DeploymentRegistry, ns: NamespaceId, build: &str) {
    let key = deployment_key(ns, "d");
    registry
        .mutate_deployment(&key, |loaded, now| {
            let mut record = loaded.unwrap().clone();
            record
                .versions
                .get_mut(&BuildId(build.into()))
                .unwrap()
                .create_time = now - time::Duration::SECOND;
            let mut filler = record.versions[&BuildId(build.into())].clone();
            filler.create_time = now;
            filler.polled_task_queues.clear();
            while record.versions.len() < max_versions_per_deployment() {
                filler.build_id = BuildId(format!("filler-{}", record.versions.len()));
                record
                    .versions
                    .insert(filler.build_id.clone(), filler.clone());
            }
            Ok(RegistryMutation::Put(record, ()))
        })
        .await
        .unwrap();
    register(registry, ns, &[("overflow", "base")]).await;
    registry
        .delete_version(delete_version_cmd(ns, "d", Some("overflow"), "", true))
        .await
        .unwrap();
}

async fn run_sequence(operations: Vec<(u8, usize, usize, u8)>) {
    let (registry, store) = registry_with_store();
    let ns = NamespaceId::new();
    register(
        &registry,
        ns,
        &[("A", "base"), ("B", "base"), ("C", "base")],
    )
    .await;
    let mut latest = ModelRoute::default();
    let key = deployment_key(ns, "d");
    let mut current_revision = 0;
    let mut ramp_revision = 0;
    let keys: Vec<_> = ["alpha", "beta", "gamma"]
        .into_iter()
        .flat_map(|name| {
            TYPES.map(|task_queue_type| VersionTaskQueue {
                name: name.into(),
                task_queue_type,
            })
        })
        .collect();
    let mut queues: [ModelQueue; 9] = Default::default();
    for (i, q) in queues.iter_mut().take(3).enumerate() {
        registry
            .register_polled_deployment(register_polled_cmd(ns, "d", "A", "alpha", TYPES[i]))
            .await
            .unwrap();
        q.members.insert("A");
    }
    let builds = ["A", "B", "C"];
    for (action, index, queue, percentage) in operations {
        let target = builds.get(index).copied();
        let build = builds[index % builds.len()];
        if action >= 9 {
            let mut record = store.load_deployment(&key).await.unwrap().unwrap();
            record.queue_routing.clear();
            let token = record.conflict_token;
            assert!(matches!(
                store.put_deployment(record, Some(token)).await.unwrap(),
                DeploymentCasResult::Applied { .. }
            ));
            for q in &mut queues {
                q.seed(latest, current_revision, ramp_revision);
            }
        } else if action >= 6 {
            registry
                .apply_version_drainage(
                    ns,
                    DeploymentName("d".into()),
                    BuildId(build.into()),
                    VersionDrainageStatus::Drained,
                )
                .await
                .unwrap();
            if action != 6 && latest.current != Some(build) && latest.ramp != Some(build) {
                if action == 7 {
                    registry
                        .delete_version(delete_version_cmd(ns, "d", Some(build), "", false))
                        .await
                        .unwrap();
                } else {
                    evict(&registry, ns, build).await;
                }
                for q in &mut queues {
                    if q.members.remove(build) && q.members.is_empty() {
                        q.route = ModelRoute::default();
                    }
                }
                register(&registry, ns, &[(build, "base")]).await;
            }
        } else if action < 3 {
            let k = &keys[queue];
            registry
                .register_polled_deployment(register_polled_cmd(
                    ns,
                    "d",
                    build,
                    &k.name,
                    k.task_queue_type,
                ))
                .await
                .unwrap();
            if queues[queue].members.insert(build) {
                queues[queue].route = latest;
            }
        } else if action == 3 {
            registry
                .set_current_version(set_current_cmd(ns, "d", target, None))
                .await
                .unwrap();
            if latest.current != target {
                let old = latest.current;
                latest.current = target;
                latest.current_set = true;
                latest.revision += 1;
                current_revision = latest.revision;
                if latest.ramp == target {
                    ramp_revision = latest.revision;
                    latest.ramp = None;
                    latest.percentage = 0;
                }
                for q in &mut queues {
                    if q.receives(old) || q.receives(target) {
                        q.route = latest;
                    }
                }
            }
        } else if target != latest.current || (target.is_none() && percentage == 0) {
            registry
                .set_ramping_version(set_ramping_cmd(
                    ns,
                    "d",
                    target,
                    f32::from(percentage),
                    None,
                ))
                .await
                .unwrap();
            if (latest.ramp, latest.percentage) != (target, percentage) {
                let old = latest;
                latest.ramp = target;
                latest.percentage = percentage;
                latest.revision += 1;
                ramp_revision = latest.revision;
                if old.ramp.is_none() && old.percentage > 0 && target.is_none() && percentage == 0 {
                    current_revision = latest.revision;
                }
                for q in &mut queues {
                    let clearing = target.is_none() && percentage == 0;
                    let sent = if clearing {
                        q.receives(old.ramp.or(old.current))
                    } else {
                        q.receives(target.or(old.current)) || q.receives(old.ramp)
                    };
                    if sent {
                        q.route = latest;
                    }
                }
            }
        }
        let record = store.load_deployment(&key).await.unwrap().unwrap();
        for (k, q) in keys.iter().zip(&queues) {
            if !record.queue_routing.is_empty() {
                assert_eq!(record.queue_routing.contains_key(k), !q.members.is_empty());
            }
            q.check(queue_routing(std::slice::from_ref(&record), k).unwrap_or_default());
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    // Feature: v132-worker-deployments, Property 12: each queue answers from its last delivery.
    #[test]
    fn typed_queue_delivery_matches_model(
        operations in prop::collection::vec((0..10u8, 0..4usize, 0..9usize, prop::sample::select(vec![0u8, 10, 100])), 1..48)
    ) {
        tokio::runtime::Builder::new_current_thread()
            .enable_all().build().unwrap().block_on(run_sequence(operations));
    }
}

#[derive(Clone, Copy, Debug)]
enum Target {
    Implicit,
    Unversioned,
    Member,
    OtherQueue,
    OtherType,
}

fn target() -> impl Strategy<Value = Target> {
    prop_oneof![
        Just(Target::Implicit),
        Just(Target::Unversioned),
        Just(Target::Member),
        Just(Target::OtherQueue),
        Just(Target::OtherType),
    ]
}

#[derive(Clone, Copy, Debug)]
struct Delivery {
    current: (Target, u8),
    ramp: (Target, u8),
    percentage: u8,
}

fn generated_delivery() -> impl Strategy<Value = Delivery> {
    (
        (target(), 1u8..6),
        (target(), 1u8..6),
        prop_oneof![Just(0u8), 1u8..=100],
    )
        .prop_map(|(current, ramp, percentage)| Delivery {
            current,
            ramp,
            percentage,
        })
}

fn change_time(seconds: u8) -> OffsetDateTime {
    OffsetDateTime::UNIX_EPOCH + Duration::seconds(i64::from(seconds))
}

fn check_winners(deliveries: &[Delivery], queue: &VersionTaskQueue, reverse_names: bool) {
    let ns = NamespaceId::new();
    let name = |index: usize| {
        DeploymentName(format!(
            "d{}",
            if reverse_names {
                deliveries.len() - index
            } else {
                index
            }
        ))
    };
    let mut records = Vec::new();
    for (index, delivery) in deliveries.iter().enumerate() {
        let mut record = auto_created_deployment(ns, &name(index), OffsetDateTime::UNIX_EPOCH);
        let mut add = |id: &str, target| {
            let mut served = queue.clone();
            match target {
                Target::Member => (),
                Target::OtherQueue => served.name.push('x'),
                Target::OtherType => {
                    served.task_queue_type = *TYPES
                        .iter()
                        .find(|kind| **kind != queue.task_queue_type)
                        .unwrap()
                }
                _ => return None,
            }
            let mut version = stored_version(id);
            version.polled_task_queues.insert(served);
            let build = version.build_id.clone();
            record.versions.insert(build.clone(), version);
            Some(build)
        };
        add("inactive", Target::Member);
        let when =
            |(target, seconds)| (!matches!(target, Target::Implicit)).then(|| change_time(seconds));
        record.queue_routing.insert(
            queue.clone(),
            StoredQueueRouting {
                revision_number: index as i64 + 1,
                current: add("c", delivery.current.0),
                current_changed_time: when(delivery.current),
                ramping: add("r", delivery.ramp.0),
                ramp_percentage: if matches!(delivery.ramp.0, Target::Implicit) {
                    0.0
                } else {
                    f32::from(delivery.percentage)
                },
                ramp_percentage_changed_time: when(delivery.ramp),
            },
        );
        records.push(record);
    }

    let mut expected = StoredRoutingConfig::default();
    for ramp in [false, true] {
        let side = |d: &Delivery| if ramp { d.ramp } else { d.current };
        let mut ordered: Vec<_> = deliveries.iter().enumerate().collect();
        ordered.sort_by_key(|(i, d)| (Reverse(side(d).1), name(*i)));
        let find = |member| {
            ordered.iter().copied().find(|(_, d)| {
                matches!(
                    (member, side(d).0),
                    (true, Target::Member) | (false, Target::Unversioned)
                )
            })
        };
        if let Some((index, winner)) = find(true).or_else(|| find(false)) {
            let (target, seconds) = side(winner);
            let version = matches!(target, Target::Member).then(|| WorkerDeploymentVersionKey {
                deployment_name: name(index),
                build_id: BuildId(if ramp { "r".into() } else { "c".into() }),
            });
            if ramp {
                expected.ramping_to_unversioned = version.is_none() && winner.percentage > 0;
                expected.ramping_version = version;
                expected.ramping_version_percentage = f32::from(winner.percentage);
                expected.ramping_version_percentage_changed_time = Some(change_time(seconds));
                expected.ramping_version_revision_number = index as i64 + 1;
            } else {
                expected.current_version = version;
                expected.current_version_changed_time = Some(change_time(seconds));
                expected.current_version_revision_number = index as i64 + 1;
            }
        }
    }
    assert_eq!(queue_routing(&records, queue).unwrap(), expected);
    records.reverse();
    assert_eq!(queue_routing(&records, queue).unwrap(), expected);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    // Feature: v132-worker-deployments, Property 10: current and ramping version across deployments
    // Each side uses its latest serving build or its latest explicit fallback, regardless of listing order.
    #[test]
    fn current_and_ramp_match_independent_time_ordered_searches(
        deliveries in prop::collection::vec(generated_delivery(), 2..9),
        name in "[a-z]{1,5}", kind in 0usize..3,
    ) {
        let queue = VersionTaskQueue { name, task_queue_type: TYPES[kind] };
        check_winners(&deliveries, &queue, false);
        check_winners(&deliveries, &queue, true);
    }
}
