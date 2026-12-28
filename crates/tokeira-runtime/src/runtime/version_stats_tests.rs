//! A version described by a node that is home to none of the version's queues.

use std::{
    collections::BTreeMap,
    sync::atomic::{AtomicBool, Ordering},
};

use async_trait::async_trait;
use tokeira_storage::{
    BuildId as StoredBuildId, DeploymentTaskQueueType, InMemoryStore, WorkerDeploymentVersionKey,
    WriteFence,
};

use super::{
    activity_backlog_tests::{activity_queue, fixture},
    discovery_tests::{offer, runtime_over, stop},
    *,
};
use crate::{
    DescribeVersion, HeldQueueStats, NexusQueueKey, NexusTaskRequest, PeerPollRecords, PeerPolls,
    RegisterPolledDeployment, SetCurrent, VersionTaskQueueView, discovery::tests::transition,
};

/// The home of every queue. While `silent`, it gives no answer.
#[derive(Debug)]
struct Home {
    runtime: Arc<TokeiraRuntime<InMemoryStore>>,
    silent: AtomicBool,
}

#[async_trait]
impl PeerPollRecords for Home {
    async fn recently_polled(
        &self,
        _: NamespaceId,
        _: &DeploymentName,
        _: &BTreeSet<StoredBuildId>,
        _: &BTreeSet<VersionTaskQueue>,
    ) -> PeerPolls {
        unreachable!("no test here deletes a version")
    }

    async fn held_stats(
        &self,
        namespace_id: NamespaceId,
        version: &WorkerDeploymentVersionKey,
        queues: &BTreeSet<VersionTaskQueue>,
    ) -> BTreeMap<VersionTaskQueue, [HeldQueueStats; 2]> {
        if self.silent.load(Ordering::SeqCst) {
            return BTreeMap::new();
        }
        let queues: Vec<_> = queues.iter().cloned().collect();
        let held = self
            .runtime
            .version_stats_held_here(namespace_id, version, &queues)
            .await
            .unwrap();
        queues.into_iter().zip(held).collect()
    }

    async fn routing_changed(&self, _: NamespaceId) {
        unreachable!("no test here announces a change")
    }
}

/// Stands still, so that two describes find tasks of the same age.
#[derive(Debug)]
struct Still(OffsetDateTime);

impl Clock for Still {
    fn now(&self) -> OffsetDateTime {
        self.0
    }
}

async fn describe(
    node: &TokeiraRuntime<InMemoryStore>,
    namespace_id: NamespaceId,
) -> Vec<VersionTaskQueueView> {
    let mut view = node
        .deployment_registry()
        .unwrap()
        .describe_version(DescribeVersion {
            namespace_id,
            deployment_name: DeploymentName("orders".into()),
            build_id: Some(StoredBuildId("blue".into())),
            version: String::new(),
            report_task_queue_stats: true,
        })
        .await
        .unwrap();
    node.populate_version_stats(namespace_id, &mut view)
        .await
        .unwrap();
    view.task_queues
}

#[tokio::test(start_paused = true)]
async fn every_node_describes_a_version_with_the_rates_of_its_queues_homes() {
    let store = Arc::new(InMemoryStore::with_shard_count(8));
    let clock = Arc::new(Still(OffsetDateTime::now_utc()));
    let node = || {
        Arc::new(
            runtime_over(store.clone(), clock.clone())
                .with_worker_deployment_repository(store.clone()),
        )
    };
    let (home, serving) = (node(), node());
    home.ready().await.unwrap();
    serving.ready().await.unwrap();
    let homes = Arc::new(Home {
        runtime: home.clone(),
        silent: AtomicBool::new(false),
    });
    serving
        .deployment_registry()
        .unwrap()
        .set_peer_poll_records(homes.clone());

    let activities = activity_queue();
    let namespace_id = activities.namespace_id;
    let registry = home.deployment_registry().unwrap();
    for task_queue_type in [
        DeploymentTaskQueueType::Workflow,
        DeploymentTaskQueueType::Activity,
        DeploymentTaskQueueType::Nexus,
    ] {
        registry
            .register_polled_deployment(RegisterPolledDeployment {
                namespace_id,
                deployment_name: DeploymentName("orders".into()),
                build_id: StoredBuildId("blue".into()),
                task_queue: activities.task_queue.0.clone(),
                task_queue_type,
                identity: "worker".into(),
            })
            .await
            .unwrap();
    }
    registry
        .set_current_version(SetCurrent {
            namespace_id,
            deployment_name: DeploymentName("orders".into()),
            build_id: Some(StoredBuildId("blue".into())),
            conflict_token: None,
            identity: "operator".into(),
            allow_no_pollers: true,
            ignore_missing_task_queues: false,
        })
        .await
        .unwrap();

    // A speculative workflow task, which isn't stored, two stored activities of
    // which the home offers one to a worker over its rate, and a Nexus task for the
    // version. The serving node is the home until its shards move away, and has the
    // same tasks but the last.
    let workflows = QueueKey {
        task_kind: TaskKind::Workflow,
        ..activities.clone()
    };
    let item = fixture(&activities, &[3, 3], false);
    let state = item.next_state.clone();
    let owner = execution_home_bundle(
        state.namespace_id.0.as_bytes(),
        state.workflow_id.0.as_bytes(),
        8,
    );
    let rows = tokeira_storage::derive_activity_dispatch(&state, owner).unwrap();
    store
        .commit_transition(state.run_key, item, WriteFence::Unfenced)
        .await
        .unwrap();
    for node in [&home, &serving] {
        node.broker
            .publish_speculative_workflow_task(
                offer(&transition(&workflows, 0)),
                crate::TaskSource::Default,
                None,
            )
            .await;
        node.activity_broker
            .publish_activity_task(rows.values().next().unwrap().task(), None)
            .await
            .unwrap();
        node.activity_broker
            .observe_worker_rate_limit(&activities)
            .await;
    }
    home.nexus_task_broker()
        .publish_workflow_versioned(
            NexusQueueKey {
                deployment: Some(DeploymentId("orders".into())),
                build_id: Some(BuildId("blue".into())),
                ..NexusQueueKey::unversioned(namespace_id, activities.task_queue.clone())
            },
            RunKey::new(),
            "5".into(),
            5,
            Default::default(),
            NexusTaskRequest::CancelOperation {
                endpoint: "endpoint".into(),
                service: "service".into(),
                operation: "operation".into(),
                operation_id: "5".into(),
                operation_token: "token".into(),
            },
        )
        .await;
    tokio::time::advance(std::time::Duration::from_secs(1)).await;

    let at_home = describe(&home, namespace_id).await;
    let counts = |queues: &[VersionTaskQueueView]| -> BTreeMap<_, _> {
        queues
            .iter()
            .map(|queue| (queue.task_queue.task_queue_type, queue.stats.unwrap().count))
            .collect()
    };
    assert_eq!(
        counts(&at_home),
        BTreeMap::from([
            (DeploymentTaskQueueType::Workflow, 1),
            (DeploymentTaskQueueType::Activity, 2),
            (DeploymentTaskQueueType::Nexus, 0),
        ])
    );
    for queue in &at_home {
        let (kind, stats) = (queue.task_queue.task_queue_type, queue.stats.unwrap());
        assert!(stats.add_rate > 0.0, "{kind:?}");
        assert_eq!(
            stats.rate_limiting_active,
            kind == DeploymentTaskQueueType::Activity,
            "{kind:?}"
        );
    }

    // Without an answer a node shows what its own memory has, but only as the home.
    homes.silent.store(true, Ordering::SeqCst);
    let before = describe(&serving, namespace_id).await;
    assert_eq!(counts(&before), counts(&at_home));
    assert!(before.iter().any(|queue| {
        let stats = queue.stats.unwrap();
        stats.add_rate > 0.0 && stats.rate_limiting_active
    }));
    for shard in 0..8 {
        serving.relinquish_shard(ShardId(shard)).await;
    }
    homes.silent.store(false, Ordering::SeqCst);
    assert_eq!(describe(&serving, namespace_id).await, at_home);

    // Without the home there is still what is stored.
    homes.silent.store(true, Ordering::SeqCst);
    let alone = describe(&serving, namespace_id).await;
    assert_eq!(
        counts(&alone),
        BTreeMap::from([
            (DeploymentTaskQueueType::Workflow, 0),
            (DeploymentTaskQueueType::Activity, 2),
            (DeploymentTaskQueueType::Nexus, 0),
        ])
    );
    for queue in &alone {
        let stats = queue.stats.unwrap();
        assert_eq!((stats.add_rate, stats.dispatch_rate), (0.0, 0.0));
        assert!(!stats.rate_limiting_active);
    }
    stop(&home).await;
    stop(&serving).await;
}
