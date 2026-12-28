//! Connect-rust service implementation for the placement controller.
//!
//! Wraps `PlacementControllerState` and implements the connect-rust
//! `PlacementController` trait. Provides zero-copy request views and
//! serves Connect, gRPC, and gRPC-Web on the same handlers.
//!
//! Membership and routing streams never end without an error. A node that is told why its
//! stream is over connects again, to this controller's successor when this one
//! stops, and a node without a stream is offered no bundle.

use std::sync::Arc;

use buffa::EnumValue;
use connectrpc::{
    InboundStream, RequestContext, Response, ServiceRequest, ServiceResult, ServiceStream,
};
use futures::StreamExt;
use tokeira_proto::connect::tokeira::internal::controller::v1::{
    self as pb, BundleOwnerMessage, BundleOwnershipEntry,
    ControllerDirective as WireControllerDirective, DescribeControllerResponse,
    DescribeNodeDrainResponse, FullRoutingSnapshot, MarkDrainingResponse,
    NodeDrainState as PbDrainState, NodeEndpointEntry, NodeEndpointMessage, NominateResponse,
    PlacementConfigMessage, PlacementController, RefreshBundleResponse, RoutingUpdate,
    ScaleInCandidate, bundle_ownership_entry, node_endpoint_entry, routing_update,
    runtime_membership_request::Request,
};
use tokeira_storage::LastTake;
use tokeira_types::{
    BundleOwner, GenerationCounter, IncarnationId, NodeEndpoint, PlacementConfig, ShardId,
    data_version::{DataVersion, own_data_version},
};
use tokio::sync::watch;

use crate::{
    PlacementControllerState,
    membership::{
        ControllerDirective, NodeDrainState, RuntimeHeartbeat, RuntimeRegistration, TakeOutcome,
    },
    metrics,
    service::{STORE_TIMEOUT, routes::Table, store_call},
};

/// Connect-rust service wrapper around the shared controller state.
#[derive(Debug)]
pub struct ConnectPlacementController {
    pub(crate) state: PlacementControllerState,
    stop: StopSignal,
}

impl ConnectPlacementController {
    /// Serve the controller until [`with_stop_signal`](Self::with_stop_signal)
    /// signals shutdown. Routing streams also end when placement can no
    /// longer confirm the table against the store.
    pub fn new(state: PlacementControllerState) -> Self {
        Self {
            state,
            // The sender is gone, so this one never becomes true.
            stop: StopSignal(watch::channel(false).1),
        }
    }

    /// End every membership and routing stream with `UNAVAILABLE` once `stop` becomes true,
    /// and refuse later registrations and subscriptions.
    ///
    /// A server that shuts down gracefully waits for its open calls, and a
    /// membership stream has no end of its own. Without this signal a stopping
    /// controller would keep its nodes until its process is killed, and they
    /// would be offered nothing meanwhile.
    pub fn with_stop_signal(mut self, stop: watch::Receiver<bool>) -> Self {
        self.stop = StopSignal(stop);
        self
    }
}

/// Becomes true when the controller stops.
#[derive(Clone, Debug)]
struct StopSignal(watch::Receiver<bool>);

impl StopSignal {
    /// Resolves once the controller stops: never, if whoever could stop it is
    /// gone without having done so.
    async fn raised(&mut self) {
        if self.0.wait_for(|stopping| *stopping).await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

fn controller_stops() -> connectrpc::ConnectError {
    connectrpc::ConnectError::new(
        connectrpc::ErrorCode::Unavailable,
        "this placement controller is stopping; connect again",
    )
}

fn routes_unavailable() -> connectrpc::ConnectError {
    connectrpc::ConnectError::new(
        connectrpc::ErrorCode::Unavailable,
        "no recent placement snapshot, connect again",
    )
}

impl PlacementController for ConnectPlacementController {
    async fn runtime_membership(
        &self,
        _ctx: RequestContext,
        requests: InboundStream<pb::RuntimeMembershipRequest>,
    ) -> ServiceResult<ServiceStream<WireControllerDirective>> {
        let mut stream = requests;
        let mut stop = self.stop.clone();
        // Every local end, including shutdown before registration, must
        // fail the RPC. A clean EOF makes 0.9.1 return from run forever
        // (crates/tokeira-runtime/src/membership.rs:205-224,291-294 @ v0.9.1).
        let first = tokio::select! {
            biased;
            () = stop.raised() => return Err(controller_stops()),
            first = stream.next() => first,
        };
        let Some(first) = first else {
            return Err(connectrpc::ConnectError::new(
                connectrpc::ErrorCode::InvalidArgument,
                "membership stream closed before registration",
            ));
        };
        let first = first?;
        let Some(Request::Registration(registration)) = first.to_owned_message().request else {
            return Err(connectrpc::ConnectError::new(
                connectrpc::ErrorCode::InvalidArgument,
                "first membership message must be registration",
            ));
        };
        let registration = decode_registration(*registration)?;
        let node_id = registration.node_id;
        let (tx, rx) = tokio::sync::mpsc::channel::<ControllerDirective>(16);
        let sightings = self
            .state
            .publish_initial_directives(registration, tx.clone())
            .await
            .map_err(|error| {
                if error.code() == tonic::Code::Unavailable {
                    connectrpc::ConnectError::new(
                        connectrpc::ErrorCode::Unavailable,
                        error.message().to_owned(),
                    )
                } else {
                    connectrpc::ConnectError::internal(error.to_string())
                }
            })?;
        self.state.start_writer(sightings.clone());
        let state = self.state.clone();
        let stream_tx = tx;
        let mut reader_stop = self.stop.clone();
        tokio::spawn(async move {
            let peer_left = loop {
                // The call is over only when its requests are let go as well. A
                // node that has gone silent would never end them.
                let msg = tokio::select! {
                    biased;
                    () = reader_stop.raised() => break false,
                    () = sightings.retired() => break false,
                    () = stream_tx.closed() => None,
                    msg = stream.next() => msg,
                };
                let Some(Ok(msg)) = msg else {
                    // A broken connection and a departure are indistinguishable.
                    // Shutdown and local retirement take precedence above.
                    sightings.peer_left();
                    break true;
                };
                let owned = msg.to_owned_message();

                match owned.request {
                    Some(Request::Heartbeat(hb)) => {
                        state
                            .heartbeat(node_id, &stream_tx, decode_heartbeat(&hb))
                            .await;
                    }
                    // Registration is a stream-opening frame. Re-registration
                    // uses a new stream so its response channel and disconnect
                    // fencing are replaced atomically in LiveMembership.
                    Some(Request::Registration(_)) => {}
                    None => {}
                }
            };
            let mut membership = state.membership.write().await;
            membership.mark_grace_period_for_stream(node_id, &stream_tx);
            metrics::set_membership_nodes_total(membership.nodes().count());
            drop(membership);
            if peer_left {
                // A node that stops gives up its shards first and then lets go of the
                // call, and the heartbeat that says so can be lost with it. Without
                // this its shards would be silent until the next regular tick. The
                // pass offers what the store shows as free, so a node that is still
                // there keeps its leases. It comes after the mark, or it could offer
                // them to the node that has just left.
                state.wake_placement();
            }
        });

        // Stop, replacement and failed sighting writes must all send
        // UNAVAILABLE. On a clean end 0.9.1 stops registering while keeping
        // its shards (crates/tokeira-runtime/src/membership.rs:205-224,291-294
        // and crates/tokeira-runtime/src/runtime/membership.rs:277-294 @ v0.9.1).
        let directives = futures::stream::unfold(Some((rx, stop)), |open| async move {
            let (mut rx, mut stop) = open?;
            tokio::select! {
                biased;
                () = stop.raised() => Some((Err(controller_stops()), None)),
                directive = rx.recv() => Some(match directive {
                    Some(directive) => (
                        Ok(encode_controller_directive(directive)),
                        Some((rx, stop)),
                    ),
                    None => (
                        Err(connectrpc::ConnectError::new(
                            connectrpc::ErrorCode::Unavailable,
                            "this membership stream is over; connect again",
                        )),
                        None,
                    ),
                }),
            }
        });
        Response::stream_ok(directives)
    }

    async fn subscribe_routing(
        &self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, pb::SubscribeRoutingRequest>,
    ) -> ServiceResult<ServiceStream<RoutingUpdate>> {
        let mut stop = self.stop.clone();
        let mut rx = self.state.watch_routes();
        let limit = self.state.route_max_age();
        // Give the pass woken by this subscription one store call to
        // produce a usable snapshot, even after a previous read outage.
        tokio::select! {
            biased;
            () = stop.raised() => return Err(controller_stops()),
            result = tokio::time::timeout(STORE_TIMEOUT, rx.wait_for(|slot| {
                slot.as_ref().is_some_and(|p| p.accepted.elapsed() < limit)
            })) => {
                result.map_err(|_| routes_unavailable())?.map_err(|_| controller_stops())?;
            }
        }
        let config = self.state.placement_config_value();
        // A reachable controller can miss another controller's moves.
        // End the stream so the node can try another controller. If the
        // store is down for everyone, all streams end and nodes must keep
        // their last routes until a fresh snapshot arrives.
        let open = (rx, stop, None::<Arc<Table>>, GenerationCounter::ZERO);
        let updates = futures::stream::unfold(Some(open), move |open| async move {
            let (mut rx, mut stop, mut last, base) = open?;
            loop {
                // Recheck on every poll that can send a message, including
                // the first one. A slow reader can outlive its admission
                // snapshot or miss both a route change and its reversal.
                if *stop.0.borrow() {
                    return Some((Err(controller_stops()), None));
                }
                let current = rx
                    .borrow_and_update()
                    .clone()
                    .expect("published tables are never withdrawn");
                let remaining = limit.saturating_sub(current.accepted.elapsed());
                if remaining.is_zero() {
                    return Some((Err(routes_unavailable()), None));
                }
                let update = match &last {
                    None => Some(encode_routing_update(&current.table, &config)),
                    Some(prior) if Arc::ptr_eq(prior, &current.table) => None,
                    Some(prior) => encode_delta(prior, &current.table, base),
                };
                last = Some(current.table);
                if let Some(update) = update {
                    return Some((Ok(update), Some((rx, stop, last, base.next()))));
                }
                // An unchanged pass extends the deadline silently. Consult
                // the watch again before deciding that this timer ends it.
                tokio::select! {
                    biased;
                    () = stop.raised() => return Some((Err(controller_stops()), None)),
                    result = rx.changed() => {
                        if result.is_err() {
                            return Some((Err(controller_stops()), None));
                        }
                    }
                    () = tokio::time::sleep(remaining) => {}
                }
            }
        });
        Response::stream_ok(updates)
    }

    async fn refresh_bundle(
        &self,
        _ctx: RequestContext,
        req: ServiceRequest<'_, pb::RefreshBundleRequest>,
    ) -> ServiceResult<RefreshBundleResponse> {
        let bundle_id = ShardId(req.bundle_id);
        let leases = store_call(self.state.leases.list_bundle_leases())
            .await
            .map_err(|e| connectrpc::ConnectError::internal(e.to_string()))?;

        let lease = leases.iter().find(|l| l.bundle_id == bundle_id);
        let (bundle_entry, node_entry) =
            encode_route(bundle_id, self.state.refresh_route(bundle_id, lease));
        Response::ok(RefreshBundleResponse {
            bundle: bundle_entry.into(),
            node: node_entry.into(),
            ..Default::default()
        })
    }

    async fn nominate_scale_in_candidates(
        &self,
        _ctx: RequestContext,
        req: ServiceRequest<'_, pb::NominateRequest>,
    ) -> ServiceResult<NominateResponse> {
        let membership = self.state.membership.read().await;
        let candidates = membership.nominate_scale_in(req.limit);
        let (agg_connections, agg_rate) = membership.aggregate_headroom();

        Response::ok(NominateResponse {
            candidates: candidates
                .into_iter()
                .map(|c| ScaleInCandidate {
                    node_id: c.node_id.0.to_string(),
                    owned_bundle_count: c.owned_bundle_count,
                    runnable_transitions: c.runnable_transitions,
                    active_actor_count: c.active_actor_count,
                    backlog_depth: c.backlog_depth,
                    ..Default::default()
                })
                .collect(),
            aggregate_available_connections: agg_connections,
            aggregate_connection_rate_headroom: agg_rate,
            ..Default::default()
        })
    }

    async fn mark_node_draining(
        &self,
        _ctx: RequestContext,
        req: ServiceRequest<'_, pb::MarkDrainingRequest>,
    ) -> ServiceResult<MarkDrainingResponse> {
        let node_id = parse_node_id(req.node_id)?;
        let accepted = self.state.mark_node_draining(node_id).await;
        Response::ok(MarkDrainingResponse {
            accepted,
            ..Default::default()
        })
    }

    async fn describe_node_drain(
        &self,
        _ctx: RequestContext,
        req: ServiceRequest<'_, pb::DescribeNodeDrainRequest>,
    ) -> ServiceResult<DescribeNodeDrainResponse> {
        let node_id = parse_node_id(req.node_id)?;
        let state = self.state.describe_node_drain(node_id).await;
        Response::ok(DescribeNodeDrainResponse {
            known: state.is_some(),
            state: buffa::EnumValue::Known(encode_drain_state(state)),
            ..Default::default()
        })
    }

    /// Answers from the program alone, so that a controller whose store is away
    /// isn't taken for one of an earlier release.
    async fn describe_controller(
        &self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, pb::DescribeControllerRequest>,
    ) -> ServiceResult<DescribeControllerResponse> {
        Response::ok(DescribeControllerResponse {
            data_version: own_data_version().0,
            ..Default::default()
        })
    }
}

// ── Helpers ─────────────────────────────────────────────────────────────────

fn parse_node_id(node_id: &str) -> Result<IncarnationId, connectrpc::ConnectError> {
    node_id
        .parse::<uuid::Uuid>()
        .map(IncarnationId)
        .map_err(|_| {
            connectrpc::ConnectError::new(
                connectrpc::ErrorCode::InvalidArgument,
                "invalid node_id UUID",
            )
        })
}

fn encode_drain_state(state: Option<NodeDrainState>) -> pb::NodeDrainState {
    match state {
        None => pb::NodeDrainState::NODE_DRAIN_STATE_UNSPECIFIED,
        Some(NodeDrainState::Active) => pb::NodeDrainState::NODE_DRAIN_STATE_ACTIVE,
        Some(NodeDrainState::Draining) => pb::NodeDrainState::NODE_DRAIN_STATE_DRAINING,
        Some(NodeDrainState::SafeToTerminate) => {
            pb::NodeDrainState::NODE_DRAIN_STATE_SAFE_TO_TERMINATE
        }
    }
}

fn decode_heartbeat(hb: &pb::RuntimeHeartbeat) -> RuntimeHeartbeat {
    let drain_state = match &hb.drain_state {
        EnumValue::Known(PbDrainState::NODE_DRAIN_STATE_ACTIVE) => NodeDrainState::Active,
        EnumValue::Known(PbDrainState::NODE_DRAIN_STATE_DRAINING) => NodeDrainState::Draining,
        EnumValue::Known(PbDrainState::NODE_DRAIN_STATE_SAFE_TO_TERMINATE) => {
            NodeDrainState::SafeToTerminate
        }
        _ => NodeDrainState::Active,
    };
    RuntimeHeartbeat {
        serving_bundles: hb.serving_bundles.iter().copied().map(ShardId).collect(),
        taking_bundles: hb.taking_bundles.iter().copied().map(ShardId).collect(),
        take_outcomes: hb
            .take_outcomes
            .iter()
            .filter_map(|outcome| {
                let shard = ShardId(outcome.bundle_id);
                match outcome.result {
                    EnumValue::Known(pb::TakeResult::TAKE_RESULT_SERVES) => {
                        Some(TakeOutcome::Serves(shard))
                    }
                    EnumValue::Known(pb::TakeResult::TAKE_RESULT_REFUSED) => {
                        Some(TakeOutcome::Refused(shard))
                    }
                    EnumValue::Known(pb::TakeResult::TAKE_RESULT_FAILED) => {
                        Some(TakeOutcome::Failed(shard, outcome.error.clone()))
                    }
                    // An unknown outcome cannot acknowledge an offer.
                    _ => None,
                }
            })
            .collect(),
        last_take: match hb.last_take {
            EnumValue::Known(pb::LastTake::LAST_TAKE_SERVED) => LastTake::Served,
            EnumValue::Known(pb::LastTake::LAST_TAKE_FAILED) => LastTake::Failed,
            _ => LastTake::None,
        },
        owned_bundle_count: hb.owned_bundle_count,
        owned_bundles: hb.owned_bundles.iter().copied().map(ShardId).collect(),
        runnable_transitions: hb.runnable_transitions,
        active_actor_count: hb.active_actor_count,
        backlog_depth: hb.backlog_depth,
        available_connections: hb.available_connections,
        connection_rate_headroom: hb.connection_rate_headroom,
        drain_state,
        lane_pressures: hb
            .lane_pressures
            .iter()
            .map(|lp| crate::membership::LanePressure {
                lane_id: lp.lane_id,
                runnable_depth: lp.runnable_depth,
                active_actors: lp.active_actors,
                utilization: lp.utilization,
            })
            .collect(),
    }
}

fn decode_registration(
    registration: pb::RuntimeRegistration,
) -> Result<RuntimeRegistration, connectrpc::ConnectError> {
    let node_id = registration
        .node_id
        .parse::<uuid::Uuid>()
        .map(IncarnationId)
        .map_err(|_| {
            connectrpc::ConnectError::new(
                connectrpc::ErrorCode::InvalidArgument,
                "registration node_id must be a UUID",
            )
        })?;
    let port = u16::try_from(registration.port).map_err(|_| {
        connectrpc::ConnectError::new(
            connectrpc::ErrorCode::InvalidArgument,
            "registration port exceeds u16",
        )
    })?;
    Ok(RuntimeRegistration {
        node_id,
        host: registration.host,
        port,
        zone: (!registration.zone.is_empty()).then_some(registration.zone),
        version: registration.version,
        build_id: registration.build_id,
        data_version: DataVersion(registration.data_version),
        stream: registration.stream,
    })
}

fn encode_controller_directive(directive: ControllerDirective) -> WireControllerDirective {
    use pb::controller_directive::Directive;

    let directive = match directive {
        ControllerDirective::DesiredPlacement(desired) => Directive::DesiredPlacement(
            pb::DesiredPlacementDirective {
                acquire_bundles: desired
                    .acquire_bundles
                    .into_iter()
                    .map(|bundle| bundle.0)
                    .collect(),
                relinquish_bundles: desired
                    .relinquish_bundles
                    .into_iter()
                    .map(|bundle| bundle.0)
                    .collect(),
                // Here, where every placement passes: a node gives its stream
                // up over a single one without it.
                data_version: own_data_version().0,
                ..Default::default()
            }
            .into(),
        ),
        ControllerDirective::Drain => Directive::Drain(pb::DrainDirective::default().into()),
    };
    WireControllerDirective {
        directive: Some(directive),
        ..Default::default()
    }
}

fn bundle_entry(id: ShardId, owner: BundleOwner) -> BundleOwnershipEntry {
    BundleOwnershipEntry {
        bundle_id: id.0,
        state: Some(bundle_ownership_entry::State::Owner(
            BundleOwnerMessage {
                owner_node_id: owner.node_id.to_string(),
                epoch: owner.epoch.0,
                ..Default::default()
            }
            .into(),
        )),
        ..Default::default()
    }
}

fn node_entry(id: IncarnationId, endpoint: Option<&NodeEndpoint>) -> NodeEndpointEntry {
    NodeEndpointEntry {
        node_id: id.to_string(),
        state: Some(match endpoint {
            Some(ep) => node_endpoint_entry::State::Endpoint(
                NodeEndpointMessage {
                    host: ep.host.clone(),
                    port: u32::from(ep.port),
                    ..Default::default()
                }
                .into(),
            ),
            None => node_endpoint_entry::State::Removed(true),
        }),
        ..Default::default()
    }
}

fn encode_delta(last: &Table, newest: &Table, base: GenerationCounter) -> Option<RoutingUpdate> {
    // An epoch-only change repairs the cache of a client that called
    // the next owner too early and removed its route on refusal.
    let bundle_updates: Vec<_> = newest
        .bundles
        .iter()
        .filter(|(s, o)| last.bundles.get(s) != Some(*o))
        .map(|(&s, &owner)| bundle_entry(s, owner))
        .collect();
    let node_updates: Vec<_> = newest
        .nodes
        .iter()
        .filter(|(id, ep)| last.nodes.get(id) != Some(*ep))
        .map(|(&id, ep)| node_entry(id, Some(ep)))
        .chain(
            last.nodes
                .keys()
                .filter(|id| !newest.nodes.contains_key(id))
                .map(|&id| node_entry(id, None)),
        )
        .collect();
    if bundle_updates.is_empty() && node_updates.is_empty() {
        return None;
    }
    Some(RoutingUpdate {
        update: Some(routing_update::Update::Delta(
            pb::RoutingDeltaMessage {
                base_generation: base.0,
                generation: base.next().0,
                bundle_updates,
                node_updates,
                ..Default::default()
            }
            .into(),
        )),
        ..Default::default()
    })
}

fn encode_routing_update(snapshot: &Table, config: &PlacementConfig) -> RoutingUpdate {
    let bundles = snapshot
        .bundles
        .iter()
        .map(|(&s, &owner)| bundle_entry(s, owner))
        .collect();
    let nodes = snapshot
        .nodes
        .iter()
        .map(|(&id, ep)| node_entry(id, Some(ep)))
        .collect();

    RoutingUpdate {
        update: Some(routing_update::Update::Full(
            FullRoutingSnapshot {
                bundles,
                nodes,
                placement_config: PlacementConfigMessage {
                    shard_count: config.shard_count,
                    bundle_count: config.bundle_count,
                    partition_count: config.partition_count,
                    hash_version: config.hash_version,
                    ..Default::default()
                }
                .into(),
                generation: GenerationCounter::ZERO.next().0,
                ..Default::default()
            }
            .into(),
        )),
        ..Default::default()
    }
}

fn encode_route(
    shard: ShardId,
    route: Option<(BundleOwner, NodeEndpoint)>,
) -> (BundleOwnershipEntry, NodeEndpointEntry) {
    match route {
        Some((owner, ep)) => (
            bundle_entry(shard, owner),
            node_entry(owner.node_id, Some(&ep)),
        ),
        None => (
            BundleOwnershipEntry {
                bundle_id: shard.0,
                state: Some(bundle_ownership_entry::State::Unowned(true)),
                ..Default::default()
            },
            NodeEndpointEntry::default(),
        ),
    }
}

#[cfg(test)]
mod tests {
    mod upgrades;

    use std::sync::Arc;

    use connectrpc::{
        ConnectRpcService, ErrorCode, Router, StreamMessage,
        client::{ClientConfig, ServiceTransport},
        handler_fn,
    };
    use futures::{StreamExt, stream};
    use pb::{
        OwnedDescribeNodeDrainRequestView, OwnedMarkDrainingRequestView, PlacementControllerClient,
        PlacementControllerExt, controller_directive, runtime_membership_request,
    };
    use tokeira_storage::{ControlRepository, InMemoryStore, LeaseOutcome, LeaseRepository};
    use tokeira_types::{ShardEpoch, data_version::DATA_VERSION};
    use tokio::sync::mpsc;
    use tokio_stream::wrappers::ReceiverStream;

    use super::*;
    use crate::{
        ControllerConfig,
        membership::NodeMembershipState::{self, Active, GracePeriod, Unavailable},
        placement::DesiredPlacementDirective,
    };

    #[tokio::test]
    async fn a_released_lease_answers_unowned_without_an_endpoint() {
        let store = InMemoryStore::default();
        let owner = IncarnationId::new().to_string();
        let LeaseOutcome::Acquired { epoch } = store
            .try_acquire_bundle(ShardId(1), owner.clone(), "127.0.0.1:7233".into())
            .await
            .unwrap()
        else {
            panic!("expected a lease")
        };
        store
            .relinquish_bundle(ShardId(1), owner, epoch)
            .await
            .unwrap();
        let lease = store.list_bundle_leases().await.unwrap().pop().unwrap();
        assert!(lease.is_marked() && lease.is_free());
        let route = service().state.refresh_route(lease.bundle_id, Some(&lease));
        let (entry, node) = encode_route(lease.bundle_id, route);
        assert!(matches!(
            entry.state,
            Some(bundle_ownership_entry::State::Unowned(true))
        ));
        assert!(node.state.is_none());
    }

    fn service() -> ConnectPlacementController {
        service_with_store(Arc::new(InMemoryStore::default()))
    }

    fn service_with_store(store: Arc<InMemoryStore>) -> ConnectPlacementController {
        ConnectPlacementController::new(PlacementControllerState::new(
            ControllerConfig {
                bundle_count: 1,
                shard_count: 1,
                ..ControllerConfig::default()
            },
            Arc::clone(&store) as Arc<dyn LeaseRepository>,
            store as Arc<dyn ControlRepository>,
        ))
    }

    fn registration_request(node_id: IncarnationId) -> StreamMessage<pb::RuntimeMembershipRequest> {
        let request = pb::RuntimeMembershipRequest {
            request: Some(runtime_membership_request::Request::Registration(
                pb::RuntimeRegistration {
                    node_id: node_id.to_string(),
                    host: "127.0.0.1".to_owned(),
                    port: 7233,
                    version: "test".to_owned(),
                    build_id: "test".to_owned(),
                    data_version: DATA_VERSION.0,
                    stream: 1,
                    ..Default::default()
                }
                .into(),
            )),
            ..Default::default()
        };
        StreamMessage::from_message(&request)
    }

    fn heartbeat_request(
        drain_state: pb::NodeDrainState,
    ) -> StreamMessage<pb::RuntimeMembershipRequest> {
        let request = pb::RuntimeMembershipRequest {
            request: Some(runtime_membership_request::Request::Heartbeat(
                pb::RuntimeHeartbeat {
                    drain_state: buffa::EnumValue::Known(drain_state),
                    ..Default::default()
                }
                .into(),
            )),
            ..Default::default()
        };
        StreamMessage::from_message(&request)
    }

    /// A heartbeat that reports `mark` owned bundles, so a test can see when
    /// the controller has recorded it.
    fn marked_heartbeat_request(
        mark: u32,
        refused: bool,
    ) -> StreamMessage<pb::RuntimeMembershipRequest> {
        let request = pb::RuntimeMembershipRequest {
            request: Some(runtime_membership_request::Request::Heartbeat(
                pb::RuntimeHeartbeat {
                    owned_bundle_count: mark,
                    last_take: EnumValue::Known(pb::LastTake::LAST_TAKE_NONE),
                    take_outcomes: if refused {
                        vec![pb::TakeOutcome {
                            bundle_id: 0,
                            result: EnumValue::Known(pb::TakeResult::TAKE_RESULT_REFUSED),
                            ..Default::default()
                        }]
                    } else {
                        vec![]
                    },
                    drain_state: buffa::EnumValue::Known(
                        pb::NodeDrainState::NODE_DRAIN_STATE_ACTIVE,
                    ),
                    ..Default::default()
                }
                .into(),
            )),
            ..Default::default()
        };
        StreamMessage::from_message(&request)
    }

    /// A request stream that stays open and can be fed heartbeats after the
    /// registration frame, standing in for a live runtime.
    fn open_requests(
        node_id: IncarnationId,
    ) -> (
        mpsc::Sender<Result<StreamMessage<pb::RuntimeMembershipRequest>, connectrpc::ConnectError>>,
        InboundStream<pb::RuntimeMembershipRequest>,
    ) {
        let (tx, rx) = mpsc::channel(8);
        tx.try_send(Ok(registration_request(node_id)))
            .expect("fresh channel accepts the registration frame");
        (tx, Box::pin(ReceiverStream::new(rx)))
    }

    /// Mark `node_id` draining through the served handler; `true` when the
    /// controller accepted the mark.
    async fn mark(service: &ConnectPlacementController, node_id: IncarnationId) -> bool {
        let request = OwnedMarkDrainingRequestView::from_owned(&pb::MarkDrainingRequest {
            node_id: node_id.to_string(),
            ..Default::default()
        })
        .unwrap();
        service
            .mark_node_draining(
                RequestContext::default(),
                ServiceRequest::from_parts(request.reborrow(), request.bytes()),
            )
            .await
            .unwrap()
            .body
            .accepted
    }

    async fn describe(
        service: &ConnectPlacementController,
        node_id: IncarnationId,
    ) -> (bool, pb::NodeDrainState) {
        let request =
            OwnedDescribeNodeDrainRequestView::from_owned(&pb::DescribeNodeDrainRequest {
                node_id: node_id.to_string(),
                ..Default::default()
            })
            .unwrap();
        let response = service
            .describe_node_drain(
                RequestContext::default(),
                ServiceRequest::from_parts(request.reborrow(), request.bytes()),
            )
            .await
            .unwrap()
            .body;
        let buffa::EnumValue::Known(state) = response.state else {
            panic!("drain state must be a known enum value");
        };
        (response.known, state)
    }

    /// Yield to the served stream's reader task until `condition` holds.
    async fn wait_until(mut condition: impl AsyncFnMut() -> bool) {
        for _ in 0..10_000 {
            if condition().await {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("condition was not reached");
    }

    async fn first_offer(
        service: &ConnectPlacementController,
        node_id: IncarnationId,
        tx: &RequestSender,
        directives: &mut ServiceStream<WireControllerDirective>,
    ) -> Vec<u32> {
        tx.send(Ok(marked_heartbeat_request(u32::MAX, false)))
            .await
            .unwrap();
        wait_until(async || {
            service
                .state
                .membership
                .read()
                .await
                .get(node_id)
                .unwrap()
                .heartbeat
                .owned_bundle_count
                == u32::MAX
        })
        .await;
        service.state.publish_desired_placements().await.unwrap();
        let placement = placement_of(directives.next().await.unwrap().unwrap());
        assert_eq!(placement.data_version, DATA_VERSION.0);
        placement.acquire_bundles
    }

    #[tokio::test]
    async fn served_membership_stream_delivers_initial_and_loop_directives() {
        let service = service();
        let node_id = IncarnationId::new();
        let (tx, requests) = open_requests(node_id);
        let mut directives = service
            .runtime_membership(RequestContext::default(), requests)
            .await
            .unwrap()
            .body;

        let first = directives.next().await.unwrap().unwrap();
        let Some(controller_directive::Directive::DesiredPlacement(desired)) = first.directive
        else {
            panic!("first directive must be desired placement");
        };
        assert!(desired.acquire_bundles.is_empty());
        assert_eq!(
            first_offer(&service, node_id, &tx, &mut directives).await,
            [0]
        );
    }

    #[tokio::test]
    async fn served_drain_reaches_the_stream_and_describe_follows_the_heartbeat() {
        let store = Arc::new(InMemoryStore::default());
        let service = service_with_store(Arc::clone(&store));
        let draining = IncarnationId::new();
        let (requests_tx, requests) = open_requests(draining);
        let mut directives = service
            .runtime_membership(RequestContext::default(), requests)
            .await
            .unwrap()
            .body;
        assert!(matches!(
            directives.next().await.unwrap().unwrap().directive,
            Some(controller_directive::Directive::DesiredPlacement(_))
        ));
        assert_eq!(
            first_offer(&service, draining, &requests_tx, &mut directives).await,
            [0]
        );
        let epoch = match store
            .try_acquire_bundle(
                ShardId(0),
                draining.to_string(),
                "127.0.0.1:7233".to_owned(),
            )
            .await
            .unwrap()
        {
            LeaseOutcome::Acquired { epoch } => epoch,
            other => panic!("unexpected lease outcome: {other:?}"),
        };

        assert!(mark(&service, draining).await);
        assert!(matches!(
            directives.next().await.unwrap().unwrap().directive,
            Some(controller_directive::Directive::Drain(_))
        ));
        assert_eq!(
            describe(&service, draining).await,
            (true, pb::NodeDrainState::NODE_DRAIN_STATE_DRAINING)
        );

        // Progress arrives only through the runtime's heartbeat.
        requests_tx
            .send(Ok(heartbeat_request(
                pb::NodeDrainState::NODE_DRAIN_STATE_SAFE_TO_TERMINATE,
            )))
            .await
            .unwrap();
        wait_until(async || {
            describe(&service, draining).await.1
                == pb::NodeDrainState::NODE_DRAIN_STATE_SAFE_TO_TERMINATE
        })
        .await;

        // A repeated mark is accepted and never demotes the verdict.
        assert!(mark(&service, draining).await);
        assert_eq!(
            describe(&service, draining).await,
            (true, pb::NodeDrainState::NODE_DRAIN_STATE_SAFE_TO_TERMINATE)
        );

        // Once the runtime relinquishes, placement hands the bundle to an
        // active node and never back to the draining one.
        assert!(matches!(
            store
                .relinquish_bundle(ShardId(0), draining.to_string(), epoch)
                .await
                .unwrap(),
            LeaseOutcome::Acquired { .. }
        ));
        let successor = IncarnationId::new();
        let (successor_tx, successor_requests) = open_requests(successor);
        let mut successor_directives = service
            .runtime_membership(RequestContext::default(), successor_requests)
            .await
            .unwrap()
            .body;
        let Some(controller_directive::Directive::DesiredPlacement(desired)) = successor_directives
            .next()
            .await
            .unwrap()
            .unwrap()
            .directive
        else {
            panic!("successor's first directive must be desired placement");
        };
        assert!(desired.acquire_bundles.is_empty());
        assert_eq!(
            first_offer(
                &service,
                successor,
                &successor_tx,
                &mut successor_directives
            )
            .await,
            [0]
        );
        assert_eq!(service.state.publish_desired_placements().await.unwrap(), 1);
    }

    fn placement_of(directive: WireControllerDirective) -> pb::DesiredPlacementDirective {
        let Some(controller_directive::Directive::DesiredPlacement(desired)) = directive.directive
        else {
            panic!("expected a placement");
        };
        *desired
    }

    #[tokio::test]
    async fn every_placement_directive_carries_the_data_version() {
        for (offer, relinquish) in [(vec![1, 2], vec![]), (vec![], vec![3]), (vec![], vec![])] {
            let shards = |shards: &[u32]| shards.iter().copied().map(ShardId).collect();
            let desired = placement_of(encode_controller_directive(
                ControllerDirective::DesiredPlacement(DesiredPlacementDirective {
                    acquire_bundles: shards(&offer),
                    relinquish_bundles: shards(&relinquish),
                }),
            ));
            assert_eq!(desired.acquire_bundles, offer);
            assert_eq!(desired.relinquish_bundles, relinquish);
            assert_eq!(desired.data_version, DATA_VERSION.0);
        }

        // The answer to a registration, with a bundle to offer and without one.
        let store = Arc::new(InMemoryStore::default());
        let service = service_with_store(Arc::clone(&store));
        let mut requests = Vec::new();
        for offered in [vec![0], vec![]] {
            let node_id = IncarnationId::new();
            let (requests_tx, node_requests) = open_requests(node_id);
            requests.push(requests_tx.clone());
            let mut directives = service
                .runtime_membership(RequestContext::default(), node_requests)
                .await
                .unwrap()
                .body;
            let first = placement_of(directives.next().await.unwrap().unwrap());
            assert!(first.acquire_bundles.is_empty());
            assert_eq!(
                first_offer(&service, node_id, &requests_tx, &mut directives).await,
                offered
            );
            assert_eq!(first.data_version, DATA_VERSION.0);
            // The first node takes the only bundle; for the second one this
            // changes nothing.
            store
                .try_acquire_bundle(ShardId(0), node_id.to_string(), "127.0.0.1:7233".to_owned())
                .await
                .unwrap();
        }
    }

    /// Nodes of 0.9.x send neither field.
    #[test]
    fn a_registration_without_a_version_reads_as_zero() {
        let old = pb::RuntimeRegistration {
            node_id: IncarnationId::new().to_string(),
            host: "127.0.0.1".to_owned(),
            port: 7233,
            ..Default::default()
        };
        let read = decode_registration(old.clone()).unwrap();
        assert_eq!((read.data_version, read.stream), (DataVersion(0), 0));

        let new = pb::RuntimeRegistration {
            data_version: 7,
            stream: u64::MAX,
            ..old
        };
        let read = decode_registration(new).unwrap();
        assert_eq!((read.data_version, read.stream), (DataVersion(7), u64::MAX));
    }

    /// Ask what `router` serves for its data version, as a node does.
    async fn data_version_of(router: Router) -> Result<u32, ErrorCode> {
        let client = PlacementControllerClient::new(
            ServiceTransport::new(ConnectRpcService::new(router)),
            ClientConfig::new("http://controller".parse().unwrap()),
        );
        match client
            .describe_controller(pb::DescribeControllerRequest::default())
            .await
        {
            Ok(answer) => Ok(answer.into_owned().data_version),
            Err(error) => Err(error.code),
        }
    }

    #[tokio::test]
    async fn a_controller_says_which_data_it_can_read() {
        let router = Arc::new(service()).register(Router::new());
        assert_eq!(data_version_of(router).await, Ok(DATA_VERSION.0));
    }

    /// As 0.9.x does, whose controllers serve everything but this method.
    #[tokio::test]
    async fn a_controller_without_the_method_answers_unimplemented() {
        let router = Router::new().route(
            pb::PLACEMENT_CONTROLLER_SERVICE_NAME,
            "MarkNodeDraining",
            handler_fn(async |_, _: pb::MarkDrainingRequest| {
                Response::ok(MarkDrainingResponse::default())
            }),
        );
        assert_eq!(data_version_of(router).await, Err(ErrorCode::Unimplemented));
    }

    /// Neither an open stream nor a node that hasn't registered yet keeps a
    /// stopping controller, and a node that comes later is sent on at once.
    #[tokio::test]
    async fn a_stop_ends_every_membership_stream_with_unavailable() {
        let (stop, stopping) = watch::channel(false);
        let service = service().with_stop_signal(stopping);
        let mut open = Vec::new();
        for _ in 0..2 {
            let (requests_tx, requests) = open_requests(IncarnationId::new());
            let directives = service
                .runtime_membership(RequestContext::default(), requests)
                .await
                .unwrap()
                .body;
            open.push((requests_tx, directives));
        }
        let unregistered = async {
            service
                .runtime_membership(RequestContext::default(), Box::pin(stream::pending()))
                .await
                .map(|_| ())
        };
        tokio::pin!(unregistered);
        assert!(futures::poll!(unregistered.as_mut()).is_pending());

        stop.send_replace(true);
        for (requests_tx, directives) in &mut open {
            // Directives that no one has read yet don't delay the end.
            let ended = directives.next().await.unwrap().unwrap_err();
            assert_eq!(ended.code, connectrpc::ErrorCode::Unavailable);
            assert!(directives.next().await.is_none());
            requests_tx.closed().await;
        }
        let refused = unregistered.await.unwrap_err();
        assert_eq!(refused.code, connectrpc::ErrorCode::Unavailable);

        let (_requests_tx, requests) = open_requests(IncarnationId::new());
        let refused = service
            .runtime_membership(RequestContext::default(), requests)
            .await
            .map(|_| ())
            .unwrap_err();
        assert_eq!(refused.code, connectrpc::ErrorCode::Unavailable);
        assert_eq!(service.state.membership.read().await.nodes().count(), 2);
    }

    #[tokio::test]
    async fn a_replaced_membership_stream_ends_with_an_error() {
        let service = service();
        let node_id = IncarnationId::new();
        let (first_tx, first_requests) = open_requests(node_id);
        let mut first = service
            .runtime_membership(RequestContext::default(), first_requests)
            .await
            .unwrap()
            .body;
        assert!(first.next().await.unwrap().is_ok());

        let (_second_tx, second_requests) = open_requests(node_id);
        let mut second = service
            .runtime_membership(RequestContext::default(), second_requests)
            .await
            .unwrap()
            .body;
        assert!(second.next().await.unwrap().is_ok());
        drop(first_tx);
        let ended = first.next().await.unwrap().unwrap_err();
        assert_eq!(ended.code, connectrpc::ErrorCode::Unavailable);
        assert!(first.next().await.is_none());
    }

    #[tokio::test]
    async fn reopened_stream_of_a_draining_node_receives_the_drain_again() {
        let service = service();
        let node_id = IncarnationId::new();
        let (first_tx, first_requests) = open_requests(node_id);
        let mut first = service
            .runtime_membership(RequestContext::default(), first_requests)
            .await
            .unwrap()
            .body;
        first.next().await.unwrap().unwrap();
        assert!(service.state.mark_node_draining(node_id).await);
        assert!(matches!(
            first.next().await.unwrap().unwrap().directive,
            Some(controller_directive::Directive::Drain(_))
        ));

        // The stream drops mid-drain and the same incarnation reconnects.
        drop(first_tx);
        let (_second_tx, second_requests) = open_requests(node_id);
        let mut second = service
            .runtime_membership(RequestContext::default(), second_requests)
            .await
            .unwrap()
            .body;

        assert!(matches!(
            second.next().await.unwrap().unwrap().directive,
            Some(controller_directive::Directive::Drain(_))
        ));
        assert_eq!(service.state.publish_desired_placements().await.unwrap(), 0);
    }

    type RequestSender =
        mpsc::Sender<Result<StreamMessage<pb::RuntimeMembershipRequest>, connectrpc::ConnectError>>;

    /// Two nodes on a controller with the controller binary's default timing,
    /// over a store whose leases last 30 seconds. The first node took bundle
    /// 0 when it joined and has renewed nothing since; the second holds
    /// nothing. Both request streams are open.
    struct OwnerAndLiveNode {
        service: ConnectPlacementController,
        store: Arc<InMemoryStore>,
        owner: IncarnationId,
        owner_epoch: ShardEpoch,
        owner_requests: Option<RequestSender>,
        _owner_directives: ServiceStream<WireControllerDirective>,
        live: IncarnationId,
        live_requests: RequestSender,
        live_directives: ServiceStream<WireControllerDirective>,
    }

    async fn owner_and_live_node() -> OwnerAndLiveNode {
        let store =
            Arc::new(InMemoryStore::default().with_lease_duration(time::Duration::seconds(30)));
        let service = ConnectPlacementController::new(PlacementControllerState::new(
            ControllerConfig {
                bundle_count: 1,
                shard_count: 1,
                heartbeat_interval: time::Duration::seconds(5),
                grace_interval: time::Duration::seconds(30),
                ..ControllerConfig::default()
            },
            Arc::clone(&store) as Arc<dyn LeaseRepository>,
            Arc::clone(&store) as Arc<dyn ControlRepository>,
        ));

        let owner = IncarnationId::new();
        let (owner_requests, requests) = open_requests(owner);
        let mut owner_directives = service
            .runtime_membership(RequestContext::default(), requests)
            .await
            .unwrap()
            .body;
        let Some(controller_directive::Directive::DesiredPlacement(desired)) =
            owner_directives.next().await.unwrap().unwrap().directive
        else {
            panic!("the first directive must be desired placement");
        };
        assert!(desired.acquire_bundles.is_empty());
        assert_eq!(
            first_offer(&service, owner, &owner_requests, &mut owner_directives).await,
            [0]
        );
        let LeaseOutcome::Acquired { epoch: owner_epoch } = store
            .try_acquire_bundle(ShardId(0), owner.to_string(), "127.0.0.1:7233".to_owned())
            .await
            .unwrap()
        else {
            panic!("the owner must acquire the free bundle");
        };

        let live = IncarnationId::new();
        let (live_requests, requests) = open_requests(live);
        let mut live_directives = service
            .runtime_membership(RequestContext::default(), requests)
            .await
            .unwrap()
            .body;
        let Some(controller_directive::Directive::DesiredPlacement(desired)) =
            live_directives.next().await.unwrap().unwrap().directive
        else {
            panic!("the first directive must be desired placement");
        };
        assert!(desired.acquire_bundles.is_empty());

        OwnerAndLiveNode {
            service,
            store,
            owner,
            owner_epoch,
            owner_requests: Some(owner_requests),
            _owner_directives: owner_directives,
            live,
            live_requests,
            live_directives,
        }
    }

    /// Eight placement steps, five seconds of paused time apart. In each the
    /// live node heartbeats, the owner too if it `keeps_up` (then renewing its
    /// lease as well), then the placement loop runs once. Per step: the
    /// seconds elapsed, the owner's state, the live node's state, and whether
    /// the live node was directed to acquire bundle 0.
    async fn eight_placement_steps(
        nodes: &mut OwnerAndLiveNode,
        owner_keeps_up: bool,
    ) -> Vec<(
        u32,
        Option<NodeMembershipState>,
        Option<NodeMembershipState>,
        bool,
    )> {
        let mut timeline = Vec::new();
        let mut refused = false;
        for step in 1..=8u32 {
            tokio::time::advance(std::time::Duration::from_secs(5)).await;
            let (live, owner) = (nodes.live, nodes.owner);
            let state = &nodes.service.state;
            if owner_keeps_up {
                nodes
                    .owner_requests
                    .as_ref()
                    .expect("a node that keeps up keeps its stream")
                    .send(Ok(marked_heartbeat_request(step, false)))
                    .await
                    .unwrap();
                assert!(matches!(
                    nodes
                        .store
                        .renew_bundle(
                            ShardId(0),
                            owner.to_string(),
                            nodes.owner_epoch,
                            "127.0.0.1:7233".to_owned(),
                            None,
                        )
                        .await
                        .unwrap(),
                    LeaseOutcome::Renewed { .. }
                ));
            }
            nodes
                .live_requests
                .send(Ok(marked_heartbeat_request(step, refused)))
                .await
                .unwrap();
            wait_until(async || {
                let membership = state.membership.read().await;
                let heard = |node_id| {
                    membership
                        .get(node_id)
                        .is_some_and(|node| node.heartbeat.owned_bundle_count == step)
                };
                heard(live) && (!owner_keeps_up || heard(owner))
            })
            .await;
            state.publish_desired_placements().await.unwrap();
            let Some(controller_directive::Directive::DesiredPlacement(desired)) = nodes
                .live_directives
                .next()
                .await
                .unwrap()
                .unwrap()
                .directive
            else {
                panic!("the live node's directive must be desired placement");
            };
            let membership = state.membership.read().await;
            // A refused takeover can be offered again on the following pass.
            refused = desired.acquire_bundles.contains(&0);
            timeline.push((
                step * 5,
                membership
                    .get(nodes.owner)
                    .map(|node| node.membership_state),
                membership.get(live).map(|node| node.membership_state),
                desired.acquire_bundles.contains(&0),
            ));
        }
        timeline
    }

    #[tokio::test(start_paused = true)]
    async fn an_owner_that_keeps_heartbeating_and_renewing_keeps_its_bundle() {
        let mut nodes = owner_and_live_node().await;

        assert_eq!(
            eight_placement_steps(&mut nodes, true).await,
            (1..=8)
                .map(|step| (step * 5, Some(Active), Some(Active), false))
                .collect::<Vec<_>>(),
            "seconds elapsed, the owner's state, the live node's state, and whether the live \
             node is directed to acquire the owner's bundle"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_silent_node_on_an_open_stream_is_declared_lost_and_its_lapsed_bundle_moves() {
        let mut nodes = owner_and_live_node().await;

        assert_eq!(
            eight_placement_steps(&mut nodes, false).await,
            vec![
                (5, Some(Active), Some(Active), false),
                (10, Some(Active), Some(Active), false),
                (15, Some(GracePeriod), Some(Active), false),
                (20, Some(GracePeriod), Some(Active), false),
                (25, Some(GracePeriod), Some(Active), false),
                (30, Some(Unavailable), Some(Active), true),
                (35, Some(Unavailable), Some(Active), true),
                (40, Some(Unavailable), Some(Active), true),
            ],
            "seconds of silence, the silent node's state, the live node's state, and whether \
             the live node is directed to acquire the silent node's bundle"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_closed_streams_lapsed_bundle_moves() {
        let mut nodes = owner_and_live_node().await;
        drop(nodes.owner_requests.take());
        let (owner, state) = (nodes.owner, &nodes.service.state);
        wait_until(async || {
            state
                .membership
                .read()
                .await
                .get(owner)
                .is_some_and(|node| node.membership_state == GracePeriod)
        })
        .await;

        assert_eq!(
            eight_placement_steps(&mut nodes, false).await,
            vec![
                (5, Some(GracePeriod), Some(Active), false),
                (10, Some(GracePeriod), Some(Active), false),
                (15, Some(GracePeriod), Some(Active), false),
                (20, Some(GracePeriod), Some(Active), false),
                (25, Some(GracePeriod), Some(Active), false),
                (30, Some(Unavailable), Some(Active), true),
                (35, Some(Unavailable), Some(Active), true),
                (40, Some(Unavailable), Some(Active), true),
            ],
            "seconds since the stream closed, the closed node's state, the live node's state, \
             and whether the live node is directed to acquire the closed node's bundle"
        );
    }

    #[tokio::test]
    async fn describe_node_drain_distinguishes_unknown_active_and_unmarkable_nodes() {
        let service = service();
        let never_seen = IncarnationId::new();
        assert_eq!(
            describe(&service, never_seen).await,
            (false, pb::NodeDrainState::NODE_DRAIN_STATE_UNSPECIFIED)
        );
        assert!(!mark(&service, never_seen).await);

        let active = IncarnationId::new();
        let (_tx, requests) = open_requests(active);
        let _directives = service
            .runtime_membership(RequestContext::default(), requests)
            .await
            .unwrap()
            .body;
        assert_eq!(
            describe(&service, active).await,
            (true, pb::NodeDrainState::NODE_DRAIN_STATE_ACTIVE)
        );
    }
}
