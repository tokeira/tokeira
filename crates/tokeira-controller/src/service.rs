//! Shared placement-controller state and directive publication.
//!
//! Transport handling lives in `connect_service`; this module owns the stateful
//! operations used by both RPC handlers and the controller's periodic loops.
//! Keeping one served transport implementation prevents membership behavior
//! from diverging between a wired server and an unused protocol twin.

use std::sync::Arc;

use tokeira_observability::ControllerCasOutcomeLabel;
use tokeira_storage::{ControlRepository, GenerationAdvanceResult, LeaseRepository};
use tokeira_types::{IncarnationId, PlacementConfig, RoutingSnapshot};
use tonic::Status;

use crate::{
    ControllerConfig, DrainCoordinator, GenerationManager, LiveMembership,
    membership::{ControllerDirective, NodeDrainState},
    metrics,
    placement::{
        DesiredPlacementDirective, compute_desired_placement, compute_routing_snapshot,
        empty_previous_snapshot,
    },
};

/// Shared controller state used by the served Connect/gRPC implementation and
/// its periodic placement loop.
///
/// The controller budgets no DSQL connections: the engine manages them itself,
/// so no connection-budget directive is ever queued on a membership stream.
#[derive(Clone)]
pub struct PlacementControllerState {
    pub config: ControllerConfig,
    pub leases: Arc<dyn LeaseRepository>,
    pub generation: GenerationManager,
    pub membership: Arc<tokio::sync::RwLock<LiveMembership>>,
    pub drain: Arc<tokio::sync::RwLock<DrainCoordinator>>,
}

impl std::fmt::Debug for PlacementControllerState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PlacementControllerState")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl PlacementControllerState {
    pub fn new(
        config: ControllerConfig,
        leases: Arc<dyn LeaseRepository>,
        control: Arc<dyn ControlRepository>,
    ) -> Self {
        Self {
            config,
            leases,
            generation: GenerationManager::new(control),
            membership: Arc::new(tokio::sync::RwLock::new(LiveMembership::default())),
            drain: Arc::new(tokio::sync::RwLock::new(DrainCoordinator::default())),
        }
    }

    pub(crate) async fn current_snapshot(&self) -> Result<RoutingSnapshot, Status> {
        let leases = self
            .leases
            .list_bundle_leases()
            .await
            .map_err(|err| Status::internal(err.to_string()))?;
        let previous = empty_previous_snapshot(self.placement_config());
        let (snapshot, delta) =
            compute_routing_snapshot(&leases, self.placement_config(), &previous);
        metrics::set_routing_snapshot_size(snapshot.execution_bundle_owners.len());
        metrics::record_bundle_ownership_churn(delta.bundle_updates.len());
        Ok(snapshot)
    }

    pub async fn advance_snapshot_generation(
        &self,
        expected: tokeira_types::GenerationCounter,
    ) -> Result<tokeira_types::GenerationCounter, Status> {
        let result = match self.generation.advance_generation(expected).await {
            Ok(result) => result,
            Err(err) => {
                metrics::record_generation_cas(ControllerCasOutcomeLabel::Error);
                return Err(Status::internal(err.to_string()));
            }
        };
        match result {
            GenerationAdvanceResult::Advanced(generation) => {
                metrics::record_generation_cas(ControllerCasOutcomeLabel::Success);
                Ok(generation)
            }
            GenerationAdvanceResult::Conflict(generation) => {
                metrics::record_generation_cas(ControllerCasOutcomeLabel::Conflict);
                Ok(generation)
            }
        }
    }

    /// Compute desired placement from durable lease truth and publish one
    /// directive to every connected active runtime.
    ///
    /// The membership lock is released before awaiting channel capacity. A
    /// slow runtime stream therefore cannot stall heartbeat processing or node
    /// registration for the rest of the controller.
    pub async fn publish_desired_placements(&self) -> Result<usize, Status> {
        let leases = self
            .leases
            .list_bundle_leases()
            .await
            .map_err(|err| Status::internal(err.to_string()))?;
        let outbound = {
            let membership = self.membership.read().await;
            compute_desired_placement(&membership, &leases, self.config.bundle_count)
                .into_iter()
                .filter_map(|(node_id, directive)| {
                    membership
                        .directive_sender(node_id)
                        .map(|sender| (sender, ControllerDirective::DesiredPlacement(directive)))
                })
                .collect::<Vec<_>>()
        };
        Ok(send_directives(outbound).await)
    }

    /// Queue the required placement baseline for a newly registered runtime
    /// before its response stream is returned.
    ///
    /// A node the coordinator already holds under drain gets the drain again
    /// instead of a baseline: drain is level-triggered, so an incarnation that
    /// reopens its stream mid-drain must not acquire bundles. Registration
    /// reset its membership state to `Active`; it is put back to `Draining`
    /// here. The placement loop may run in the short window between the two,
    /// which is benign: any acquire it sends is undone by the drain that
    /// follows on the same stream.
    pub(crate) async fn publish_initial_directives(
        &self,
        node_id: IncarnationId,
    ) -> Result<(), Status> {
        if self.drain.read().await.is_draining(node_id) {
            let sender = {
                let mut membership = self.membership.write().await;
                membership.mark_draining(node_id);
                membership
                    .directive_sender(node_id)
                    .ok_or_else(|| Status::internal("membership directive stream is unavailable"))?
            };
            return sender
                .send(ControllerDirective::Drain)
                .await
                .map_err(|_| Status::internal("membership directive stream closed"));
        }
        let leases = self
            .leases
            .list_bundle_leases()
            .await
            .map_err(|err| Status::internal(err.to_string()))?;
        let (sender, desired) = {
            let membership = self.membership.read().await;
            let sender = membership
                .directive_sender(node_id)
                .ok_or_else(|| Status::internal("membership directive stream is unavailable"))?;
            let desired = compute_desired_placement(&membership, &leases, self.config.bundle_count)
                .remove(&node_id)
                .unwrap_or_else(empty_desired_placement);
            (sender, desired)
        };
        sender
            .send(ControllerDirective::DesiredPlacement(desired))
            .await
            .map_err(|_| Status::internal("membership directive stream closed"))
    }

    /// Mark a node draining and deliver the drain directive on its membership
    /// stream (Req 8.1.1, 8.1.4). Returns `false` for a node this controller
    /// does not know: there is nothing to tell to drain.
    ///
    /// A known node whose stream is down is still accepted: the intent is
    /// recorded in the coordinator and the directive is re-sent when the
    /// node's stream reopens (`publish_initial_directives`). The membership and
    /// coordinator locks are released before awaiting channel capacity, as
    /// `publish_desired_placements` does, so a slow runtime stream cannot stall
    /// heartbeat processing for the rest of the controller.
    pub async fn mark_node_draining(&self, node_id: IncarnationId) -> bool {
        let sender = {
            let mut membership = self.membership.write().await;
            if !membership.mark_draining(node_id) {
                return false;
            }
            membership.directive_sender(node_id)
        };
        {
            let mut drain = self.drain.write().await;
            drain.mark_draining(node_id);
            metrics::set_drain_active_nodes(drain.active_count());
        }
        match sender {
            Some(sender) => {
                if sender.send(ControllerDirective::Drain).await.is_err() {
                    tracing::warn!(
                        %node_id,
                        "drain directive not delivered: membership stream closed; \
                         it is re-sent when the node reconnects"
                    );
                }
            }
            None => tracing::warn!(
                %node_id,
                "drain directive deferred: node has no live membership stream"
            ),
        }
        true
    }

    /// Drain progress for one node as this controller knows it: the latest
    /// heartbeat verdict for a node under drain, `Active` for a registered
    /// node that is not draining, `None` for a node never seen.
    pub async fn describe_node_drain(&self, node_id: IncarnationId) -> Option<NodeDrainState> {
        if let Some(state) = self.drain.read().await.drain_state(node_id) {
            return Some(state);
        }
        self.membership
            .read()
            .await
            .get(node_id)
            .map(|_| NodeDrainState::Active)
    }

    fn placement_config(&self) -> PlacementConfig {
        PlacementConfig {
            shard_count: self.config.shard_count,
            bundle_count: self.config.bundle_count,
            partition_count: self.config.partition_count,
            hash_version: self.config.hash_version,
        }
    }

    /// Public accessor for the connect-rust service impl.
    pub(crate) fn placement_config_value(&self) -> PlacementConfig {
        self.placement_config()
    }
}

async fn send_directives(
    outbound: Vec<(
        tokio::sync::mpsc::Sender<ControllerDirective>,
        ControllerDirective,
    )>,
) -> usize {
    let mut delivered = 0;
    for (sender, directive) in outbound {
        if sender.send(directive).await.is_ok() {
            delivered += 1;
        }
    }
    delivered
}

fn empty_desired_placement() -> DesiredPlacementDirective {
    DesiredPlacementDirective {
        acquire_bundles: Vec::new(),
        relinquish_bundles: Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tokeira_storage::{ControlRepository, InMemoryStore, LeaseRepository};
    use tokeira_types::ShardId;

    use super::*;
    use crate::membership::{ControllerDirective, RuntimeHeartbeat};

    fn state() -> PlacementControllerState {
        let store = Arc::new(InMemoryStore::default());
        PlacementControllerState::new(
            ControllerConfig {
                bundle_count: 4,
                partition_count: 16,
                shard_count: 4,
                ..ControllerConfig::default()
            },
            Arc::clone(&store) as Arc<dyn LeaseRepository>,
            store as Arc<dyn ControlRepository>,
        )
    }

    async fn register_with_directives(
        state: &PlacementControllerState,
        node_id: IncarnationId,
    ) -> tokio::sync::mpsc::Receiver<ControllerDirective> {
        let (tx, rx) = tokio::sync::mpsc::channel(8);
        state.membership.write().await.register_node(
            crate::RuntimeRegistration {
                node_id,
                host: "127.0.0.1".to_owned(),
                port: 7233,
                zone: None,
                version: "v".to_owned(),
                build_id: "b".to_owned(),
            },
            RuntimeHeartbeat::empty(),
            Some(tx),
        );
        rx
    }

    #[tokio::test]
    async fn current_snapshot_returns_current_owner_with_epoch_and_endpoint() {
        let state = state();
        let node_id = IncarnationId::new();
        let epoch = match state
            .leases
            .try_acquire_bundle(ShardId(1), node_id.to_string(), "127.0.0.1:7233".to_owned())
            .await
            .unwrap()
        {
            tokeira_storage::LeaseOutcome::Acquired { epoch } => epoch,
            other => panic!("unexpected lease outcome: {other:?}"),
        };

        let snapshot = state.current_snapshot().await.unwrap();

        assert_eq!(
            snapshot.lookup_bundle_owner(ShardId(1)).copied(),
            Some(tokeira_types::BundleOwner { node_id, epoch })
        );
        let endpoint = snapshot
            .node_endpoints_iter()
            .find_map(|(candidate, endpoint)| (candidate == node_id).then_some(endpoint));
        assert_eq!(endpoint, Some(&"127.0.0.1:7233".parse().unwrap()));
    }

    #[tokio::test]
    async fn stream_open_queues_placement_and_no_connection_budget() {
        let state = state();
        let node_id = IncarnationId::new();
        let mut rx = register_with_directives(&state, node_id).await;

        state.publish_initial_directives(node_id).await.unwrap();

        let ControllerDirective::DesiredPlacement(desired) = rx.recv().await.unwrap() else {
            panic!("placement must be the first stream directive");
        };
        assert_eq!(
            desired.acquire_bundles,
            vec![ShardId(0), ShardId(1), ShardId(2), ShardId(3)]
        );
        // The baseline is placement alone.
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn marking_a_node_draining_sends_the_directive_and_excludes_it_from_placement() {
        let state = state();
        let node_id = IncarnationId::new();
        let mut rx = register_with_directives(&state, node_id).await;

        assert!(!state.mark_node_draining(IncarnationId::new()).await);
        assert!(state.mark_node_draining(node_id).await);
        assert_eq!(rx.recv().await, Some(ControllerDirective::Drain));
        assert_eq!(
            state.describe_node_drain(node_id).await,
            Some(NodeDrainState::Draining)
        );
        assert_eq!(state.publish_desired_placements().await.unwrap(), 0);

        // A stream reopened by the draining incarnation gets the drain again,
        // never a placement baseline.
        let mut reopened = register_with_directives(&state, node_id).await;
        state.publish_initial_directives(node_id).await.unwrap();
        assert_eq!(reopened.recv().await, Some(ControllerDirective::Drain));
        assert_eq!(state.publish_desired_placements().await.unwrap(), 0);
    }

    #[tokio::test]
    async fn placement_loop_publishes_fresh_placement() {
        let state = state();
        let node_id = IncarnationId::new();
        let mut rx = register_with_directives(&state, node_id).await;

        assert_eq!(state.publish_desired_placements().await.unwrap(), 1);
        assert!(matches!(
            rx.recv().await,
            Some(ControllerDirective::DesiredPlacement(_))
        ));
    }
}
