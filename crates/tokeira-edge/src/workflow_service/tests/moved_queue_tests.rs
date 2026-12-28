//! Polls that wait at a node while another node takes their queue over.
//!
//! No task for the queue comes to the old node any more. A poll that stayed would keep
//! its worker away from the new home for up to a minute, so every kind of poll ends empty
//! soon after the routes name that home.

use super::*;
use std::time::Duration;
use tokeira_proto::{enums::TaskQueueKind, workflowservice as wire};
use tokeira_types::{
    BundleOwner, IncarnationId, NodeEndpoint, PlacementConfig, RoutingSnapshot, ShardEpoch,
    ShardId, TaskKind,
};
use tokio::time::{Instant, timeout};
use tonic::Request;
use uuid::Uuid;

use crate::{
    errors::EdgeResult,
    grpc::workflow_service::WorkflowServiceGrpc,
    routing::{CacheBackedRouter, EdgeRouter, RouteTarget},
    routing_cache::RoutingCache,
};

const BUNDLE: ShardId = ShardId(0);

fn node(id: u128) -> IncarnationId {
    IncarnationId(Uuid::from_u128(id))
}

/// Two nodes, and one bundle that holds every queue.
fn owned_by(owner: u128) -> RoutingSnapshot {
    let mut snapshot = RoutingSnapshot::new(PlacementConfig {
        shard_count: 1,
        bundle_count: 1,
        partition_count: 1,
        hash_version: 1,
    });
    for id in [1, 2] {
        snapshot.node_endpoints.insert(
            node(id),
            NodeEndpoint {
                host: format!("node{id}.invalid"),
                port: 7233,
            },
        );
    }
    snapshot.execution_bundle_owners.insert(
        BUNDLE,
        BundleOwner {
            node_id: node(owner),
            epoch: ShardEpoch(1),
        },
    );
    snapshot
}

/// Node 1 with a real runtime behind it, and the routes that it reads.
async fn first_node() -> Result<(WorkflowServiceGrpc, Arc<RoutingCache>)> {
    let routes = Arc::new(RoutingCache::new(owned_by(1).placement_config));
    routes.replace_snapshot(owned_by(1));
    let router = CacheBackedRouter::new(routes.clone(), node(1), |_| true);
    Ok((node_with(Arc::new(router)).await?, routes))
}

async fn node_with(router: Arc<dyn EdgeRouter>) -> Result<WorkflowServiceGrpc> {
    let (service, ..) = routed_update_test_service(Default::default(), router).await?;
    Ok(WorkflowServiceGrpc::new(service))
}

/// Finds every queue at home, and has it move as soon as that has been said.
struct MovesAfterTheCheck {
    routes: Arc<RoutingCache>,
    router: CacheBackedRouter,
}

#[async_trait::async_trait]
impl EdgeRouter for MovesAfterTheCheck {
    async fn route_workflow(
        &self,
        namespace_id: NamespaceId,
        workflow_id: &str,
    ) -> EdgeResult<RouteTarget> {
        self.router.route_workflow(namespace_id, workflow_id).await
    }

    async fn route_task_queue(
        &self,
        _namespace_id: NamespaceId,
        _task_queue: &str,
        _task_kind: TaskKind,
    ) -> EdgeResult<RouteTarget> {
        self.routes.replace_snapshot(owned_by(2));
        Ok(RouteTarget::Local)
    }

    async fn task_queue_moved(
        &self,
        namespace_id: NamespaceId,
        task_queue: &str,
        task_kind: TaskKind,
    ) {
        self.router
            .task_queue_moved(namespace_id, task_queue, task_kind)
            .await
    }
}

fn poll<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.set_timeout(Duration::from_secs(70));
    request
}

fn idle_queue() -> Option<TaskQueue> {
    Some(TaskQueue {
        name: "idle".into(),
        ..Default::default()
    })
}

/// One poll of each kind, at the same time. Says for each whether it got a task.
async fn poll_every_kind(grpc: &WorkflowServiceGrpc) -> [(&'static str, bool); 4] {
    let answers = answer_every_kind(grpc).await;
    answers.map(|(kind, answer)| (kind, answer.unwrap()))
}

async fn answer_every_kind(
    grpc: &WorkflowServiceGrpc,
) -> [(&'static str, Result<bool, tonic::Status>); 4] {
    let workflow = |task_queue| {
        grpc.poll_workflow_task_queue(poll(wire::PollWorkflowTaskQueueRequest {
            namespace: "default".into(),
            task_queue,
            identity: "worker".into(),
            ..Default::default()
        }))
    };
    let (normal, sticky, activity, nexus) = tokio::join!(
        workflow(idle_queue()),
        workflow(Some(TaskQueue {
            name: "idle-sticky".into(),
            kind: TaskQueueKind::Sticky as i32,
            normal_name: "idle".into(),
        })),
        grpc.poll_activity_task_queue(poll(wire::PollActivityTaskQueueRequest {
            namespace: "default".into(),
            task_queue: idle_queue(),
            identity: "worker".into(),
            ..Default::default()
        })),
        grpc.poll_nexus_task_queue(poll(wire::PollNexusTaskQueueRequest {
            namespace: "default".into(),
            task_queue: idle_queue(),
            identity: "worker".into(),
            ..Default::default()
        })),
    );
    let got = |token: Vec<u8>| !token.is_empty();
    [
        ("workflow", normal.map(|r| got(r.into_inner().task_token))),
        ("sticky", sticky.map(|r| got(r.into_inner().task_token))),
        ("activity", activity.map(|r| got(r.into_inner().task_token))),
        ("nexus", nexus.map(|r| got(r.into_inner().task_token))),
    ]
}

const ALL_EMPTY: [(&str, bool); 4] = [
    ("workflow", false),
    ("sticky", false),
    ("activity", false),
    ("nexus", false),
];

#[tokio::test(start_paused = true)]
async fn every_poll_ends_soon_after_its_queue_has_moved() -> Result<()> {
    let (grpc, routes) = first_node().await?;
    let mut polls = Box::pin(poll_every_kind(&grpc));
    assert!(
        timeout(Duration::from_secs(5), polls.as_mut())
            .await
            .is_err(),
        "polls wait at their queue's home"
    );

    routes.replace_snapshot(owned_by(2));
    let moved = Instant::now();
    assert_eq!(polls.await, ALL_EMPTY);
    assert!(
        moved.elapsed() < Duration::from_secs(1),
        "the last poll ended {:?} after the move",
        moved.elapsed()
    );
    Ok(())
}

// No later change of the routes tells these polls of the move, so the wait has to begin
// with a look at them.
#[tokio::test(start_paused = true)]
async fn a_poll_ends_soon_when_its_queue_moves_before_it_waits() -> Result<()> {
    let routes = Arc::new(RoutingCache::new(owned_by(1).placement_config));
    routes.replace_snapshot(owned_by(1));
    let grpc = node_with(Arc::new(MovesAfterTheCheck {
        router: CacheBackedRouter::new(routes.clone(), node(1), |_| true),
        routes,
    }))
    .await?;
    let began = Instant::now();
    assert_eq!(poll_every_kind(&grpc).await, ALL_EMPTY);
    assert!(began.elapsed() < Duration::from_secs(1));
    Ok(())
}

// While a queue has no home, its polls go to a fallback node and wait there. They would
// miss the new home as surely as polls at the old one.
#[tokio::test(start_paused = true)]
async fn polls_wait_while_their_queue_has_no_home_and_then_go_to_the_new_one() -> Result<()> {
    let (grpc, routes) = first_node().await?;
    routes.invalidate_bundle(BUNDLE);
    let mut polls = Box::pin(poll_every_kind(&grpc));
    assert!(
        timeout(Duration::from_secs(20), polls.as_mut())
            .await
            .is_err(),
        "no other node has the queue"
    );

    routes.replace_snapshot(owned_by(2));
    let moved = Instant::now();
    assert_eq!(polls.await, ALL_EMPTY);
    assert!(moved.elapsed() < Duration::from_secs(1));
    Ok(())
}

// The routes name this node a little longer, or a little sooner, than it has the shard.
// An activity poll can't wait here then. Its worker is told to try again, as the caller
// of anything else for a shard on the move is, and not that the server has failed.
#[tokio::test(start_paused = true)]
async fn no_poll_fails_for_good_at_a_node_that_has_lost_the_shard() -> Result<()> {
    let routes = Arc::new(RoutingCache::new(owned_by(1).placement_config));
    routes.replace_snapshot(owned_by(1));
    let router = Arc::new(CacheBackedRouter::new(routes, node(1), |_| true));
    let (service, runtime, ..) = routed_update_test_service(Default::default(), router).await?;
    for home in runtime.active_shards() {
        runtime.relinquish_shard(home).await;
    }
    let grpc = WorkflowServiceGrpc::new(service);
    for (kind, answer) in answer_every_kind(&grpc).await {
        if kind == "activity" {
            let refused = answer.unwrap_err();
            assert_eq!(refused.code(), tonic::Code::Unavailable);
            assert_eq!(refused.message(), crate::routing::SHARD_UNAVAILABLE);
        } else {
            assert!(!answer.unwrap(), "{kind}");
        }
    }
    Ok(())
}

// A worker's own rate limit can hold its poll back before the poll reaches the broker.
#[tokio::test(start_paused = true)]
async fn a_rate_limited_activity_poll_ends_soon_after_its_queue_has_moved() -> Result<()> {
    let (grpc, routes) = first_node().await?;
    let limited = || {
        grpc.poll_activity_task_queue(poll(wire::PollActivityTaskQueueRequest {
            namespace: "default".into(),
            task_queue: idle_queue(),
            identity: "worker".into(),
            task_queue_metadata: Some(tokeira_proto::taskqueue::TaskQueueMetadata {
                max_tasks_per_second: Some(0.01),
            }),
            ..Default::default()
        }))
    };
    // The first poll takes the only slot of the next hundred seconds, the second waits
    // for the one after it.
    let mut polls = Box::pin(async { tokio::join!(limited(), limited()) });
    assert!(
        timeout(Duration::from_secs(5), polls.as_mut())
            .await
            .is_err()
    );

    routes.replace_snapshot(owned_by(2));
    let moved = Instant::now();
    let (first, second) = polls.await;
    assert!(first?.into_inner().task_token.is_empty());
    assert!(second?.into_inner().task_token.is_empty());
    assert!(moved.elapsed() < Duration::from_secs(1));
    Ok(())
}
