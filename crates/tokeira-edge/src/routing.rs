//! Shard-ownership-aware request forwarding — a transport decision, not a
//! correctness one.
//!
//! In a multi-node deployment a request can land on a node that does not own the
//! target shard. [`EdgeRouter`] resolves whether the request is [`RouteTarget::Local`]
//! or must be forwarded to the owning node ([`RouteTarget::Remote`]), using the
//! controller-published placement snapshot (via [`CacheBackedRouter`] over
//! [`RoutingCache`]). The critical invariant:
//! "remote" means *forward the identical request elsewhere*, never *change how the
//! workflow behaves* — shard ownership is authoritative below the edge, so the edge
//! only chooses where to send the bytes. [`LocalOnlyRouter`] is the single-node
//! default.
//!
//! A published route says where a shard is meant to be, not that this node holds
//! it. A call that names a run is therefore local only when the runtime holds the
//! run's home, and a call that no node is known to serve is refused as
//! UNAVAILABLE, which every client retries. A poll names no run, so a queue
//! route keeps its fallback to a local broker.

use std::{fmt, sync::Arc};

use async_trait::async_trait;
use tokeira_types::{
    BundleId, IncarnationId, NamespaceId, NodeEndpoint, QueuePartitionKey, TaskKind, TaskQueueName,
};

use crate::{
    errors::{EdgeError, EdgeResult},
    routing_cache::{RoutedBundle, RoutingCache},
};

/// How long the routes must have named another node before waiting polls end. A queue
/// that comes back within this time loses no poll. v1.32.0 waits as long, give or take
/// a tenth, before it unloads a queue (`matching.membershipUnloadDelay`,
/// `common/dynamicconfig/constants.go:1482-1487 @ v1.32.0`).
const QUEUE_MOVE_CONFIRMATION: std::time::Duration = std::time::Duration::from_millis(500);

// The matching client routes this partition by namespace alone
// (client/matching/client_gen.go:139,256,450,470 @ v1.32.0).
const REGISTRY_QUEUE: &str = "not-applicable";

/// The public answer to a call for a run whose shard this node can't serve,
/// whether another node holds it or none is known to.
///
/// v1.32.0's frontend gives every lost shard this text as UNAVAILABLE
/// (common/rpc/interceptor/frontend_service_error.go:39-44 @ v1.32.0), so an SDK
/// retries, and the caller learns nothing about the nodes behind it.
pub const SHARD_UNAVAILABLE: &str = "shard unavailable, please backoff and retry";

/// Transport-level routing decision made at the edge.
///
/// This is intentionally *not* a correctness decision. If a request is remote,
/// it means "forward the same request to another edge/runtime node", not "change
/// how the workflow behaves".
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RouteTarget {
    Local,
    Remote { target: String },
}

#[async_trait]
pub trait EdgeRouter: Send + Sync + 'static {
    /// When every execution route is local, task replies can skip the run
    /// read used for owner selection. Admission is required on either path.
    fn routes_locally(&self) -> bool {
        false
    }

    async fn route_workflow(
        &self,
        namespace_id: NamespaceId,
        workflow_id: &str,
    ) -> EdgeResult<RouteTarget>;

    /// Resolve the same namespace partition for every worker read and write.
    /// A worker's own queue cannot select it because a list can span queues
    /// (client/matching/client_gen.go:139,256,450,470 @ v1.32.0).
    async fn route_worker_registry(&self, namespace_id: NamespaceId) -> EdgeResult<RouteTarget> {
        self.route_task_queue(namespace_id, REGISTRY_QUEUE, TaskKind::Workflow)
            .await
    }

    /// Choose a queue owner using the same resolved ID as its durable queue key.
    async fn route_task_queue(
        &self,
        namespace_id: NamespaceId,
        task_queue: &str,
        task_kind: TaskKind,
    ) -> EdgeResult<RouteTarget>;

    /// Find the home of the queue that a Nexus task came from. It alone knows the task.
    /// While the queue has no home the worker gets a retryable error, since any other
    /// node would call the task unknown.
    async fn route_nexus_reply(
        &self,
        namespace_id: NamespaceId,
        task_queue: &str,
    ) -> EdgeResult<RouteTarget> {
        self.route_task_queue(namespace_id, task_queue, TaskKind::Workflow)
            .await
    }

    /// Resolve once another node has taken `task_queue` over from this one.
    ///
    /// A poll that waits here for the queue then ends empty. Its worker polls again
    /// and reaches the new home. Without this the poll would wait out its minute at a
    /// node that gets no more tasks for the queue.
    ///
    /// A router without other nodes never resolves it.
    async fn task_queue_moved(
        &self,
        _namespace_id: NamespaceId,
        _task_queue: &str,
        _task_kind: TaskKind,
    ) {
        std::future::pending().await
    }
}

#[derive(Debug, Default)]
pub struct LocalOnlyRouter;

#[async_trait]
impl EdgeRouter for LocalOnlyRouter {
    fn routes_locally(&self) -> bool {
        true
    }

    async fn route_workflow(
        &self,
        _namespace_id: NamespaceId,
        _workflow_id: &str,
    ) -> EdgeResult<RouteTarget> {
        Ok(RouteTarget::Local)
    }

    async fn route_task_queue(
        &self,
        _namespace_id: NamespaceId,
        _task_queue: &str,
        _task_kind: TaskKind,
    ) -> EdgeResult<RouteTarget> {
        Ok(RouteTarget::Local)
    }
}

/// Edge router backed by the controller-published placement snapshot and by the
/// runtime's own record of the homes it holds.
pub struct CacheBackedRouter {
    cache: Arc<RoutingCache>,
    local_node_id: IncarnationId,
    holds_home: Box<dyn Fn(BundleId) -> bool + Send + Sync>,
}

impl fmt::Debug for CacheBackedRouter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CacheBackedRouter")
            .field("cache", &self.cache)
            .field("local_node_id", &self.local_node_id)
            .finish_non_exhaustive()
    }
}

impl CacheBackedRouter {
    /// Route by `cache`, serving as `local_node_id`. `holds_home` answers from
    /// the runtime whether this node holds an execution home now.
    pub fn new(
        cache: Arc<RoutingCache>,
        local_node_id: IncarnationId,
        holds_home: impl Fn(BundleId) -> bool + Send + Sync + 'static,
    ) -> Self {
        Self {
            cache,
            local_node_id,
            holds_home: Box::new(holds_home),
        }
    }

    fn target_for(&self, node_id: IncarnationId, endpoint: NodeEndpoint) -> RouteTarget {
        if node_id == self.local_node_id {
            RouteTarget::Local
        } else {
            RouteTarget::Remote {
                target: endpoint.as_authority(),
            }
        }
    }

    /// The node that the routes name as the queue's home, if they name one.
    fn queue_owner(
        &self,
        namespace_id: NamespaceId,
        task_queue: &str,
        task_kind: TaskKind,
    ) -> Option<RoutedBundle> {
        // Workflow, activity and Nexus tasks share a queue home: use the same
        // workflow-key partition as PlacementQueueHomes::local_home for every kind.
        let partition = tokeira_types::workflow_queue_partition(
            namespace_id,
            task_queue,
            self.cache.snapshot().placement_config.partition_count,
        );
        self.cache.resolve_queue_route(&QueuePartitionKey {
            namespace_id,
            task_queue: TaskQueueName(task_queue.to_owned()),
            task_kind,
            partition,
        })
    }

    /// The way to the queue's home, without the fallback that polls have.
    fn named_owner(&self, namespace_id: NamespaceId, task_queue: &str) -> Option<RouteTarget> {
        self.queue_owner(namespace_id, task_queue, TaskKind::Workflow)
            .map(|route| self.target_for(route.node_id, route.endpoint))
    }

    fn fallback_node(&self) -> Option<(IncarnationId, NodeEndpoint)> {
        self.cache
            .snapshot()
            .node_endpoints
            .iter()
            .min_by_key(|(node_id, _)| node_id.0)
            .map(|(node_id, endpoint)| (*node_id, endpoint.clone()))
    }
}

#[async_trait]
impl EdgeRouter for CacheBackedRouter {
    async fn route_workflow(
        &self,
        namespace_id: NamespaceId,
        workflow_id: &str,
    ) -> EdgeResult<RouteTarget> {
        // One snapshot supplies the bundle count and the route, so that the
        // home and its owner belong to the same placement.
        let snapshot = self.cache.snapshot();
        let home = tokeira_types::execution_home_bundle(
            namespace_id.0.as_bytes(),
            workflow_id.as_bytes(),
            snapshot.placement_config.bundle_count,
        );
        // This node goes on serving a home until it lets it go, although the
        // route can already name the next owner.
        if (self.holds_home)(home) {
            return Ok(RouteTarget::Local);
        }
        // A route that names this node before the runtime holds the home isn't
        // an owner either: nobody can serve the run yet.
        snapshot
            .lookup_bundle_owner(home)
            .filter(|owner| owner.node_id != self.local_node_id)
            .and_then(|owner| snapshot.lookup_node_endpoint(owner.node_id))
            .map(|endpoint| RouteTarget::Remote {
                target: endpoint.as_authority(),
            })
            .ok_or_else(|| EdgeError::ServiceUnavailable(SHARD_UNAVAILABLE.into()))
    }

    async fn route_worker_registry(&self, namespace_id: NamespaceId) -> EdgeResult<RouteTarget> {
        // A queue poll can fall back to a local broker during placement gaps.
        // Doing that for the registry would acknowledge writes to an isolated map.
        self.named_owner(namespace_id, REGISTRY_QUEUE)
            .ok_or_else(|| {
                EdgeError::ServiceUnavailable("worker registry owner unavailable".into())
            })
    }

    async fn route_nexus_reply(
        &self,
        namespace_id: NamespaceId,
        task_queue: &str,
    ) -> EdgeResult<RouteTarget> {
        self.named_owner(namespace_id, task_queue).ok_or_else(|| {
            EdgeError::ServiceUnavailable("the task queue has no home at the moment".into())
        })
    }

    async fn route_task_queue(
        &self,
        namespace_id: NamespaceId,
        task_queue: &str,
        task_kind: TaskKind,
    ) -> EdgeResult<RouteTarget> {
        if let Some(route) = self.queue_owner(namespace_id, task_queue, task_kind) {
            return Ok(self.target_for(route.node_id, route.endpoint));
        }
        if let Some((node_id, endpoint)) = self.fallback_node() {
            return Ok(self.target_for(node_id, endpoint));
        }
        Ok(RouteTarget::Local)
    }

    // The signal comes from the routes and not from the lost lease. The lease goes
    // first, and until the routes follow, the worker's next poll would come straight
    // back to this node. Matching waits and looks a second time for the same reason
    // (service/matching/matching_engine.go:378-430 @ v1.32.0).
    async fn task_queue_moved(
        &self,
        namespace_id: NamespaceId,
        task_queue: &str,
        task_kind: TaskKind,
    ) {
        // Only a named owner counts. While the queue has no home, the fallback may name
        // another node, but a poll that ended for it would find no tasks there either.
        let elsewhere = || {
            self.queue_owner(namespace_id, task_queue, task_kind)
                .is_some_and(|route| route.node_id != self.local_node_id)
        };
        let mut changes = self.cache.changes();
        loop {
            // Mark the snapshot as seen before the look, so that a change after the look
            // ends the wait below. (Shuttle's receiver has no `mark_unchanged`.)
            drop(changes.borrow_and_update());
            if elsewhere() {
                tokio::time::sleep(QUEUE_MOVE_CONFIRMATION).await;
                if elsewhere() {
                    return;
                }
            }
            if changes.changed().await.is_err() {
                // The cache owns the sender and outlives this borrow of the router.
                std::future::pending::<()>().await;
            }
        }
    }
}

pub fn ensure_local(route: RouteTarget) -> EdgeResult<()> {
    match route {
        RouteTarget::Local => Ok(()),
        RouteTarget::Remote { target } => Err(EdgeError::RemoteRouteUnsupported { target }),
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, sync::Arc, time::Duration};

    use proptest::prelude::*;
    use tokeira_types::{
        BundleOwner, GenerationCounter, PlacementConfig, RoutingSnapshot, ShardEpoch, ShardId,
        bundle_for_partition, execution_home_bundle, queue_partition_for, workflow_queue_partition,
    };
    use uuid::Uuid;

    use super::*;

    // Nexus polls pass TaskKind::Workflow in poll_nexus_task_queue, so these two
    // kinds cover every poll.
    const POLL_TASK_KINDS: [TaskKind; 2] = [TaskKind::Workflow, TaskKind::Activity];

    fn placement_config() -> PlacementConfig {
        PlacementConfig {
            shard_count: 8,
            bundle_count: 8,
            partition_count: 16,
            hash_version: 1,
        }
    }

    fn incarnation(value: u128) -> IncarnationId {
        IncarnationId(Uuid::from_u128(value))
    }

    fn endpoint(port: u16) -> NodeEndpoint {
        NodeEndpoint {
            host: "127.0.0.1".to_owned(),
            port,
        }
    }

    #[tokio::test]
    async fn cache_router_routes_workflow_to_bundle_owner() {
        let config = placement_config();
        let local = incarnation(1);
        let remote = incarnation(2);
        let namespace_id = tokeira_types::DEFAULT_NAMESPACE_ID;
        let workflow_id = "wf";
        let bundle_id = execution_home_bundle(namespace_id.0.as_bytes(), workflow_id.as_bytes(), 8);
        let mut snapshot = RoutingSnapshot {
            execution_bundle_owners: HashMap::new(),
            node_endpoints: HashMap::new(),
            placement_config: config,
            generation: GenerationCounter(1),
        };
        snapshot.execution_bundle_owners.insert(
            bundle_id,
            BundleOwner {
                node_id: remote,
                epoch: ShardEpoch(9),
            },
        );
        snapshot.node_endpoints.insert(remote, endpoint(7234));

        let cache = Arc::new(RoutingCache::new(config));
        cache.replace_snapshot(snapshot);
        let router = CacheBackedRouter::new(cache, local, |_| false);

        assert_eq!(
            router
                .route_workflow(namespace_id, workflow_id)
                .await
                .unwrap(),
            RouteTarget::Remote {
                target: "127.0.0.1:7234".to_owned()
            }
        );
    }

    #[tokio::test]
    async fn cache_router_routes_all_task_kinds_to_workflow_queue_home() {
        let config = placement_config();
        let local = incarnation(1);
        let remote = incarnation(2);
        let namespace = "default";
        let namespace_id = tokeira_types::DEFAULT_NAMESPACE_ID;
        let task_queue = "worker";
        let placement_key = format!(
            "{namespace}\0{task_queue}\0{}",
            TaskKind::Activity.to_db_smallint()
        );
        let old_activity_partition =
            queue_partition_for(placement_key.as_bytes(), config.partition_count);
        let old_activity_bundle = bundle_for_partition(old_activity_partition, config.bundle_count);
        let partition = workflow_queue_partition(namespace_id, task_queue, config.partition_count);
        let bundle_id = bundle_for_partition(partition, config.bundle_count);
        assert_ne!(old_activity_bundle, bundle_id);
        let mut snapshot = RoutingSnapshot {
            execution_bundle_owners: HashMap::new(),
            node_endpoints: HashMap::new(),
            placement_config: config,
            generation: GenerationCounter(1),
        };
        snapshot.execution_bundle_owners.insert(
            old_activity_bundle,
            BundleOwner {
                node_id: local,
                epoch: ShardEpoch(11),
            },
        );
        snapshot.execution_bundle_owners.insert(
            bundle_id,
            BundleOwner {
                node_id: remote,
                epoch: ShardEpoch(12),
            },
        );
        assert_ne!(
            snapshot.execution_bundle_owners[&old_activity_bundle].node_id,
            snapshot.execution_bundle_owners[&bundle_id].node_id,
        );
        snapshot.node_endpoints.insert(local, endpoint(8233));
        snapshot.node_endpoints.insert(remote, endpoint(8234));

        let cache = Arc::new(RoutingCache::new(config));
        cache.replace_snapshot(snapshot);
        let router = CacheBackedRouter::new(cache, local, |_| false);

        for kind in POLL_TASK_KINDS {
            assert_eq!(
                router
                    .route_task_queue(namespace_id, task_queue, kind)
                    .await
                    .unwrap(),
                RouteTarget::Remote {
                    target: "127.0.0.1:8234".to_owned()
                },
                "{kind:?} must reach the workflow-key queue home",
            );
        }
    }

    const ONE_BUNDLE: PlacementConfig = PlacementConfig {
        shard_count: 1,
        bundle_count: 1,
        partition_count: 1,
        hash_version: 1,
    };

    fn owner(id: u128) -> BundleOwner {
        BundleOwner {
            node_id: incarnation(id),
            epoch: ShardEpoch(1),
        }
    }

    async fn moves_within(moved: impl Future<Output = ()>, millis: u64) -> bool {
        tokio::time::timeout(Duration::from_millis(millis), moved)
            .await
            .is_ok()
    }

    #[tokio::test(start_paused = true)]
    async fn a_queue_has_moved_once_another_node_still_has_it_half_a_second_later() {
        let bundle = ShardId(0);
        let cache = Arc::new(RoutingCache::new(ONE_BUNDLE));
        let router = CacheBackedRouter::new(cache.clone(), incarnation(1), |_| false);
        let mut moved = router.task_queue_moved(
            tokeira_types::DEFAULT_NAMESPACE_ID,
            "worker",
            TaskKind::Workflow,
        );
        assert!(!moves_within(moved.as_mut(), 60_000).await, "no home yet");

        cache.apply_dsql_fallback(bundle, owner(1), endpoint(1));
        assert!(!moves_within(moved.as_mut(), 60_000).await, "at home here");

        let mut unreachable = RoutingSnapshot::new(ONE_BUNDLE);
        unreachable.execution_bundle_owners.insert(bundle, owner(2));
        cache.replace_snapshot(unreachable);
        assert!(
            !moves_within(moved.as_mut(), 60_000).await,
            "an owner without an address can't take the worker's next poll"
        );

        cache.apply_dsql_fallback(bundle, owner(2), endpoint(2));
        assert!(!moves_within(moved.as_mut(), 400).await, "not settled yet");
        cache.apply_dsql_fallback(bundle, owner(1), endpoint(1));
        assert!(!moves_within(moved.as_mut(), 60_000).await, "back in time");

        cache.apply_dsql_fallback(bundle, owner(2), endpoint(2));
        assert!(!moves_within(moved.as_mut(), 400).await, "not settled yet");
        cache.invalidate_bundle(bundle);
        assert!(!moves_within(moved.as_mut(), 60_000).await, "no home again");

        cache.apply_dsql_fallback(bundle, owner(2), endpoint(2));
        assert!(moves_within(moved.as_mut(), 600).await, "moved for good");
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        // Feature: shard-placement-membership, Property 9. A queue has moved only if
        // another node had it half a second ago and has it now, and at the latest when
        // that node has had it for half a second without a break.
        #[test]
        fn a_queue_moves_exactly_when_another_node_keeps_it(
            // Owner 0 is no owner, 1 this node, 2 the other one. Sums of these times stay
            // 50 ms away from half a second, so no look falls on a change.
            routes in prop::collection::vec((0u128..3, (1u64..6).prop_map(|n| n * 150)), 1..12),
        ) {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .start_paused(true)
                .build()
                .unwrap();
            runtime.block_on(async {
                let cache = Arc::new(RoutingCache::new(ONE_BUNDLE));
                let router = CacheBackedRouter::new(cache.clone(), incarnation(1), |_| false);
                let mut moved = router.task_queue_moved(
                    tokeira_types::DEFAULT_NAMESPACE_ID,
                    "worker",
                    TaskKind::Workflow,
                );
                let mut changes: Vec<(tokio::time::Instant, u128)> = Vec::new();
                for (id, millis) in routes {
                    match id {
                        0 => cache.invalidate_bundle(ShardId(0)),
                        id => cache.apply_dsql_fallback(ShardId(0), owner(id), endpoint(1)),
                    }
                    changes.push((tokio::time::Instant::now(), id));
                    let ended = moves_within(moved.as_mut(), millis).await;
                    let now = tokio::time::Instant::now();
                    if ended {
                        let before = now - QUEUE_MOVE_CONFIRMATION;
                        let then = changes.iter().rev().find(|(at, _)| *at <= before);
                        prop_assert_eq!(id, 2, "ended while the queue was not elsewhere");
                        prop_assert_eq!(then.map(|(_, id)| *id), Some(2), "ended too early");
                        return Ok(());
                    }
                    let kept = changes
                        .iter()
                        .rev()
                        .take_while(|(_, id)| *id == 2)
                        .last()
                        .map_or(Duration::ZERO, |(since, _)| now - *since);
                    prop_assert!(kept < Duration::from_millis(510), "waited for {kept:?}");
                }
                Ok(())
            })?;
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        // Every task kind reaches the workflow-key bundle owner from every node.
        #[test]
        fn cache_router_task_kinds_match_workflow_queue_home(
            namespace in "[a-zA-Z0-9_-]{1,40}",
            task_queue in "[a-zA-Z0-9_/-]{1,80}",
            partition_count in 1u32..257,
            owners in prop::collection::vec(0u16..4, 1..33),
        ) {
            let namespace_id = crate::ResolvedNamespace::active(&namespace).namespace_id;
            let config = PlacementConfig {
                shard_count: owners.len() as u32,
                bundle_count: owners.len() as u32,
                partition_count,
                hash_version: 1,
            };
            let mut snapshot = RoutingSnapshot::new(config);
            for node in 0u16..4 {
                snapshot.node_endpoints.insert(incarnation(u128::from(node)), endpoint(8234 + node));
            }
            for (bundle, node) in owners.iter().enumerate() {
                snapshot.execution_bundle_owners.insert(
                    ShardId(bundle as u32),
                    BundleOwner { node_id: incarnation(u128::from(*node)), epoch: ShardEpoch(1) },
                );
            }
            let home = bundle_for_partition(
                workflow_queue_partition(
                    namespace_id,
                    &task_queue,
                    partition_count,
                ),
                config.bundle_count,
            );
            let expected_owner = owners[home.0 as usize];
            let cache = Arc::new(RoutingCache::new(config));
            cache.replace_snapshot(snapshot);
            let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();

            for local in 0u16..4 {
                let router = CacheBackedRouter::new(cache.clone(), incarnation(u128::from(local)), |_| false);
                let expected = if local == expected_owner {
                    RouteTarget::Local
                } else {
                    RouteTarget::Remote { target: endpoint(8234 + expected_owner).as_authority() }
                };
                for kind in POLL_TASK_KINDS {
                    let actual = runtime.block_on(router.route_task_queue(namespace_id, &task_queue, kind)).unwrap();
                    prop_assert_eq!(&actual, &expected, "kind={:?}, local={}", kind, local);
                }
            }
        }

        // Only the runtime's own record makes a run local. Without it the run
        // belongs to the node its route names, or to nobody.
        #[test]
        fn a_run_is_local_only_while_the_runtime_holds_its_home(
            workflow_id in "[a-zA-Z0-9_-]{1,40}",
            bundle_count in 1u32..33,
            owner in prop::option::of(0u16..3),
            published in any::<bool>(),
            held in any::<bool>(),
        ) {
            let namespace_id = tokeira_types::DEFAULT_NAMESPACE_ID;
            let config = PlacementConfig {
                shard_count: bundle_count,
                bundle_count,
                partition_count: 1,
                hash_version: 1,
            };
            let home = execution_home_bundle(
                namespace_id.0.as_bytes(),
                workflow_id.as_bytes(),
                bundle_count,
            );
            let mut snapshot = RoutingSnapshot::new(config);
            if let Some(owner) = owner {
                let node_id = incarnation(u128::from(owner));
                snapshot
                    .execution_bundle_owners
                    .insert(home, BundleOwner { node_id, epoch: ShardEpoch(1) });
                if published {
                    snapshot.node_endpoints.insert(node_id, endpoint(8234 + owner));
                }
            }
            let cache = Arc::new(RoutingCache::new(config));
            cache.replace_snapshot(snapshot);
            // Node 0 is this one, and the runtime is asked for exactly this home.
            let router = CacheBackedRouter::new(cache, incarnation(0), move |asked| {
                assert_eq!(asked, home);
                held
            });
            let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
            let route = runtime.block_on(router.route_workflow(namespace_id, &workflow_id));
            match (held, owner) {
                (true, _) => prop_assert_eq!(route.unwrap(), RouteTarget::Local),
                (false, Some(owner @ 1..)) if published => prop_assert_eq!(
                    route.unwrap(),
                    RouteTarget::Remote { target: endpoint(8234 + owner).as_authority() }
                ),
                _ => prop_assert!(matches!(
                    route,
                    Err(EdgeError::ServiceUnavailable(text)) if text == SHARD_UNAVAILABLE
                )),
            }
        }
    }
}
