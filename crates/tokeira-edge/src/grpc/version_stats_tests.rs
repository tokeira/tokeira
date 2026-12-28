//! The question about a version's rates over the real unary transport, without a
//! socket.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, atomic::Ordering},
};

use tokeira_runtime::{
    DescribeVersion, NexusQueueKey, NexusTaskRequest, PeerPollRecords, PriorityBacklogStats,
    RegisterPolledDeployment,
};
use tokeira_storage::{DeploymentTaskQueueType, InMemoryStore};
use tokeira_types::{DeploymentId, RunKey, TaskQueueName, workflow_queue_partition};
use tonic::Code;

use super::*;
use crate::grpc::{
    version_pollers::tests::{
        Connections, Home, dispatch, endpoint, queue_on, records, routing, runtime, serve,
    },
    workflow_offer::PeerOfferEndpoint,
};

fn version() -> WorkerDeploymentVersionKey {
    WorkerDeploymentVersionKey {
        deployment_name: DeploymentName("orders".into()),
        build_id: BuildId("blue".into()),
    }
}

fn held(bands: PriorityBacklogStats, rate_limited: bool) -> HeldQueueStats {
    HeldQueueStats {
        bands,
        rate_limited,
    }
}

#[test]
fn what_a_home_holds_survives_the_wire() {
    let band = |rate_limiting_active| BrokerBacklogStats {
        count: 7,
        oldest_age: Duration::new(3, 5),
        add_rate: 0.5,
        dispatch_rate: 0.25,
        rate_limiting_active,
    };
    for stats in [
        held(PriorityBacklogStats::new(), false),
        // A queue can be held back before any of its tasks has been counted.
        held(PriorityBacklogStats::new(), true),
        held([(1, band(false)), (900, band(false))].into(), false),
        held([(3, band(true))].into(), true),
    ] {
        assert_eq!(from_wire(to_wire(stats.clone())).unwrap(), stats);
    }
    let negative = PriorityBand {
        oldest_age: Some(prost_types::Duration {
            seconds: -1,
            nanos: 0,
        }),
        ..Default::default()
    };
    let refused = from_wire(TaskQueueMemory {
        bands: vec![negative],
        rate_limiting_active: false,
    });
    assert_eq!(refused.unwrap_err().code(), Code::Internal);
}

#[tokio::test]
async fn each_answer_goes_to_the_queue_and_type_that_it_is_for() {
    let (ns, peer) = (NamespaceId::new(), endpoint());
    let home = Home::new(1);
    let homes = home.clone().serve(&peer);
    let types = [
        DeploymentTaskQueueType::Nexus,
        DeploymentTaskQueueType::Workflow,
        DeploymentTaskQueueType::Activity,
    ];
    let queues: BTreeSet<_> = (0..)
        .map(|index| format!("q{index}"))
        .filter(|name| workflow_queue_partition(ns, name, 2).0 == 1)
        .take(101)
        .zip(types.into_iter().cycle())
        .map(|(name, task_queue_type)| VersionTaskQueue {
            name,
            task_queue_type,
        })
        .collect();
    let answers = records(routing(2), peer, homes)
        .held_stats(ns, &version(), &queues)
        .await;
    assert!(answers.keys().eq(&queues));
    for (queue, [unversioned, version]) in answers {
        let band = match queue.task_queue_type {
            DeploymentTaskQueueType::Workflow => 1,
            DeploymentTaskQueueType::Activity => 2,
            _ => 3,
        };
        assert!(unversioned.bands.keys().eq([&band]), "{queue:?}");
        assert_eq!(unversioned.bands[&band].count.to_string(), queue.name[1..]);
        assert_eq!(version, HeldQueueStats::default());
    }
    assert_eq!(home.calls.load(Ordering::SeqCst), 2);
}

/// Describe a version through a node that is home to none of its queues.
async fn describe(
    store: &Arc<InMemoryStore>,
    namespace_id: NamespaceId,
    peer: &Arc<PeerOfferEndpoint>,
    homes: Connections,
) -> BTreeMap<DeploymentTaskQueueType, BrokerBacklogStats> {
    let serving = runtime(store, 64);
    let registry = serving.deployment_registry().unwrap();
    registry.set_peer_poll_records(Arc::new(records(routing(2), peer.clone(), homes)));
    let mut view = registry
        .describe_version(DescribeVersion {
            namespace_id,
            deployment_name: version().deployment_name,
            build_id: Some(version().build_id),
            version: String::new(),
            report_task_queue_stats: true,
        })
        .await
        .unwrap();
    serving
        .populate_version_stats(namespace_id, &mut view)
        .await
        .unwrap();
    serving.shutdown_handle().begin_shutdown();
    view.task_queues
        .into_iter()
        .map(|queue| (queue.task_queue.task_queue_type, queue.stats.unwrap()))
        .collect()
}

#[tokio::test]
async fn a_describe_shows_the_rates_that_another_node_counted() {
    let (ns, peer) = (NamespaceId::new(), endpoint());
    let store = Arc::new(InMemoryStore::default());
    // The runtime holds bundle 0, so it is home to every queue of a placement with
    // one bundle, and to only some of a larger one.
    let home = runtime(&store, 1);
    let elsewhere = runtime(&store, 64);
    let queue = queue_on(ns, 1, 2);
    assert_ne!(workflow_queue_partition(ns, &queue, 64).0, 0);
    let (nexus, activity) = (
        DeploymentTaskQueueType::Nexus,
        DeploymentTaskQueueType::Activity,
    );
    for task_queue_type in [nexus, activity] {
        home.deployment_registry()
            .unwrap()
            .register_polled_deployment(RegisterPolledDeployment {
                namespace_id: ns,
                deployment_name: version().deployment_name,
                build_id: version().build_id,
                task_queue: queue.clone(),
                task_queue_type,
                identity: "worker".into(),
            })
            .await
            .unwrap();
    }
    home.nexus_task_broker()
        .publish_workflow_versioned(
            NexusQueueKey {
                deployment: Some(DeploymentId("orders".into())),
                build_id: Some(tokeira_types::BuildId("blue".into())),
                ..NexusQueueKey::unversioned(ns, TaskQueueName(queue))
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

    let answers = |receiver: &Arc<TokeiraRuntime<InMemoryStore>>| {
        serve(dispatch(receiver.clone(), peer.clone()).into_service())
    };
    let stats = describe(&store, ns, &peer, answers(&home)).await;
    assert!(stats[&nexus].add_rate > 0.0);
    assert_eq!(stats[&activity], BrokerBacklogStats::default());

    // A node that isn't the home says so, and one of an earlier release doesn't know
    // the question. The describe succeeds without their rates.
    for homes in [
        answers(&elsewhere),
        Home::refusing(Code::Unimplemented).serve(&peer),
    ] {
        let stats = describe(&store, ns, &peer, homes).await;
        assert_eq!(stats[&nexus], BrokerBacklogStats::default());
    }
    home.shutdown_handle().begin_shutdown();
    elsewhere.shutdown_handle().begin_shutdown();
}
