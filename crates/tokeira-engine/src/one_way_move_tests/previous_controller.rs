//! A placement controller of 0.9.1, as its nodes and those of this release meet
//! it.
//!
//! Which shards it offers, and to whom, is a copy of
//! `compute_desired_placement` (`crates/tokeira-controller/src/placement.rs @
//! v0.9.1`). Around it is only what the nodes in these tests can notice: a pass
//! every five seconds over the rows as 0.9.1 reads them, directives that name no
//! data version, one table for each routing subscription, and no answer to the
//! question for the controller's release
//! (`crates/tokeira-controller/src/{service,connect_service}.rs @ v0.9.1`). It
//! sends no connection budget, because these nodes don't use one.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use connectrpc::{
    ConnectError, ErrorCode, InboundStream, RequestContext, Response, Router, ServiceRequest,
    ServiceResult, ServiceStream,
};
use tokeira_proto::connect::tokeira::internal::controller::v1::{
    self as pb, BundleOwnerMessage, BundleOwnershipEntry, ControllerDirective,
    DescribeControllerResponse, DescribeNodeDrainResponse, DesiredPlacementDirective,
    FullRoutingSnapshot, MarkDrainingResponse, NodeEndpointEntry, NodeEndpointMessage,
    NominateResponse, PlacementConfigMessage, PlacementController, PlacementControllerExt as _,
    RefreshBundleResponse, RoutingUpdate, bundle_ownership_entry, controller_directive::Directive,
    node_endpoint_entry, routing_update, runtime_membership_request::Request,
};
use tokeira_storage::{BundleLease, InMemoryStore, LeaseRepository};
use tokeira_types::{IncarnationId, NodeEndpoint, ShardId};
use tokio::{
    sync::mpsc,
    task::JoinHandle,
    time::{MissedTickBehavior, interval},
};
use tokio_stream::{StreamExt as _, wrappers::ReceiverStream};

use super::placement_cluster::{PLACEMENT_INTERVAL, Server};

/// `compute_desired_placement @ v0.9.1`, for the active nodes in the order of
/// their ids. It asks no node to give a shard up.
fn compute_desired_placement(
    nodes: &[IncarnationId],
    leases: &[BundleLease],
    bundle_count: u32,
) -> HashMap<IncarnationId, Vec<ShardId>> {
    if nodes.is_empty() {
        return HashMap::new();
    }
    let owned = leases
        .iter()
        .filter(|lease| lease.owner_node_id.is_some())
        .map(|lease| lease.bundle_id)
        .collect::<HashSet<_>>();
    let mut directives = nodes
        .iter()
        .copied()
        .map(|node_id| (node_id, Vec::new()))
        .collect::<HashMap<_, _>>();
    for bundle in 0..bundle_count {
        let shard_id = ShardId(bundle);
        if owned.contains(&shard_id) {
            continue;
        }
        let node_id = nodes[usize::try_from(bundle).unwrap_or_default() % nodes.len()];
        if let Some(acquire_bundles) = directives.get_mut(&node_id) {
            acquire_bundles.push(shard_id);
        }
    }
    directives
}

fn directive(acquire: Vec<ShardId>) -> ControllerDirective {
    ControllerDirective {
        directive: Some(Directive::DesiredPlacement(
            DesiredPlacementDirective {
                acquire_bundles: acquire.into_iter().map(|shard| shard.0).collect(),
                ..Default::default()
            }
            .into(),
        )),
        ..Default::default()
    }
}

struct Registered {
    /// Not once its stream has ended (`GracePeriod @ v0.9.1`).
    active: bool,
    directives: mpsc::Sender<ControllerDirective>,
}

/// What the calls and the passes share.
struct State {
    leases: Arc<dyn LeaseRepository>,
    shards: u32,
    /// In the order of their ids.
    nodes: Mutex<BTreeMap<uuid::Uuid, Registered>>,
}

impl State {
    fn nodes(&self) -> MutexGuard<'_, BTreeMap<uuid::Uuid, Registered>> {
        self.nodes.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn placement(&self) -> HashMap<IncarnationId, Vec<ShardId>> {
        let leases = self.leases.list_bundle_leases().await.unwrap();
        let active = self
            .nodes()
            .iter()
            .filter(|(_, node)| node.active)
            .map(|(id, _)| IncarnationId(*id))
            .collect::<Vec<_>>();
        compute_desired_placement(&active, &leases, self.shards)
    }

    async fn pass(&self) {
        for (node, acquire) in self.placement().await {
            let sender = self
                .nodes()
                .get(&node.0)
                .map(|node| node.directives.clone());
            if let Some(sender) = sender {
                // A node whose stream has just ended hears nothing.
                let _ = sender.send(directive(acquire)).await;
            }
        }
    }

    fn stream_ended(&self, node: uuid::Uuid, stream: &mpsc::Sender<ControllerDirective>) {
        if let Some(node) = self.nodes().get_mut(&node)
            && node.directives.same_channel(stream)
        {
            node.active = false;
        }
    }
}

/// No node in these tests calls it.
fn uncalled() -> ConnectError {
    ConnectError::unimplemented("not part of this stand-in")
}

struct Service(Arc<State>);

impl PlacementController for Service {
    async fn runtime_membership(
        &self,
        _: RequestContext,
        mut requests: InboundStream<pb::RuntimeMembershipRequest>,
    ) -> ServiceResult<ServiceStream<ControllerDirective>> {
        let first = requests
            .next()
            .await
            .ok_or_else(|| ConnectError::new(ErrorCode::InvalidArgument, "no registration"))??;
        let Some(Request::Registration(registration)) = first.to_owned_message().request else {
            return Err(ConnectError::new(
                ErrorCode::InvalidArgument,
                "first membership message must be registration",
            ));
        };
        let node = registration
            .node_id
            .parse::<uuid::Uuid>()
            .map_err(|error| ConnectError::new(ErrorCode::InvalidArgument, error.to_string()))?;
        let (directives, stream) = mpsc::channel(16);
        self.0.nodes().insert(
            node,
            Registered {
                active: true,
                directives: directives.clone(),
            },
        );
        let offered = self.0.placement().await.remove(&IncarnationId(node));
        directives
            .send(directive(offered.unwrap_or_default()))
            .await
            .map_err(|_| ConnectError::internal("membership directive stream closed"))?;
        let state = Arc::clone(&self.0);
        tokio::spawn(async move {
            // A heartbeat says nothing that these passes go by.
            while let Some(Ok(_)) = requests.next().await {}
            state.stream_ended(node, &directives);
        });
        Response::stream_ok(ReceiverStream::new(stream).map(Ok))
    }

    /// One table, and the end of the stream.
    async fn subscribe_routing(
        &self,
        _: RequestContext,
        _: ServiceRequest<'_, pb::SubscribeRoutingRequest>,
    ) -> ServiceResult<ServiceStream<RoutingUpdate>> {
        let leases = self.0.leases.list_bundle_leases().await.unwrap();
        let owned = leases.iter().filter_map(|lease| {
            let owner = lease.owner_node_id.as_ref()?;
            let endpoint: NodeEndpoint = lease.node_endpoint.as_ref()?.parse().ok()?;
            Some((lease, owner, endpoint))
        });
        let (bundles, nodes) = owned
            .map(|(lease, owner, endpoint)| {
                (
                    BundleOwnershipEntry {
                        bundle_id: lease.bundle_id.0,
                        state: Some(bundle_ownership_entry::State::Owner(
                            BundleOwnerMessage {
                                owner_node_id: owner.clone(),
                                epoch: lease.epoch.0,
                                ..Default::default()
                            }
                            .into(),
                        )),
                        ..Default::default()
                    },
                    NodeEndpointEntry {
                        node_id: owner.clone(),
                        state: Some(node_endpoint_entry::State::Endpoint(
                            NodeEndpointMessage {
                                host: endpoint.host,
                                port: u32::from(endpoint.port),
                                ..Default::default()
                            }
                            .into(),
                        )),
                        ..Default::default()
                    },
                )
            })
            .unzip();
        let table = RoutingUpdate {
            update: Some(routing_update::Update::Full(
                FullRoutingSnapshot {
                    bundles,
                    nodes,
                    placement_config: PlacementConfigMessage {
                        shard_count: self.0.shards,
                        bundle_count: self.0.shards,
                        partition_count: self.0.shards,
                        hash_version: 1,
                        ..Default::default()
                    }
                    .into(),
                    generation: 1,
                    ..Default::default()
                }
                .into(),
            )),
            ..Default::default()
        };
        Response::stream_ok(tokio_stream::once(Ok(table)))
    }

    /// 0.9.1 doesn't know the question.
    async fn describe_controller(
        &self,
        _: RequestContext,
        _: ServiceRequest<'_, pb::DescribeControllerRequest>,
    ) -> ServiceResult<DescribeControllerResponse> {
        Err(ConnectError::unimplemented("unknown method"))
    }

    async fn refresh_bundle(
        &self,
        _: RequestContext,
        _: ServiceRequest<'_, pb::RefreshBundleRequest>,
    ) -> ServiceResult<RefreshBundleResponse> {
        Err(uncalled())
    }

    async fn nominate_scale_in_candidates(
        &self,
        _: RequestContext,
        _: ServiceRequest<'_, pb::NominateRequest>,
    ) -> ServiceResult<NominateResponse> {
        Err(uncalled())
    }

    async fn mark_node_draining(
        &self,
        _: RequestContext,
        _: ServiceRequest<'_, pb::MarkDrainingRequest>,
    ) -> ServiceResult<MarkDrainingResponse> {
        Err(uncalled())
    }

    async fn describe_node_drain(
        &self,
        _: RequestContext,
        _: ServiceRequest<'_, pb::DescribeNodeDrainRequest>,
    ) -> ServiceResult<DescribeNodeDrainResponse> {
        Err(uncalled())
    }
}

pub(super) struct PreviousController {
    pub(super) server: Arc<Server>,
    state: Arc<State>,
    passes: JoinHandle<()>,
}

impl PreviousController {
    pub(super) fn start(store: &InMemoryStore, shards: u32) -> Self {
        let state = Arc::new(State {
            leases: Arc::new(store.previous_lease_repository()),
            shards,
            nodes: Mutex::default(),
        });
        let router = Arc::new(Service(Arc::clone(&state))).register(Router::new());
        let placed = Arc::clone(&state);
        let passes = tokio::spawn(async move {
            // `run_placement_loop`, `apps/tokeira-controller/src/main.rs @ v0.9.1`.
            let mut ticks = interval(PLACEMENT_INTERVAL);
            ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
            loop {
                ticks.tick().await;
                placed.pass().await;
            }
        });
        Self {
            server: Server::new(router),
            state,
            passes,
        }
    }

    /// One of its passes, for a test that wants it to come at a certain moment.
    pub(super) async fn pass(&self) {
        self.state.pass().await;
    }

    /// End it as a killed process ends. Its nodes find their connections
    /// broken, which makes them look for a controller again.
    pub(super) fn end(&self) {
        self.passes.abort();
        self.server.cut_connections();
    }
}
