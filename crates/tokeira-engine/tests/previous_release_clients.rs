//! Nodes of 0.9.1 under this release's placement controller.
//!
//! The first nodes of an upgrade keep the clients they were built with, so what
//! those clients do with this controller's messages, stops and silences decides
//! whether a shard moves and whether a node that lost its controller comes back.
//! These tests run copies of both clients and state what they do.
// The measured times are a result, and nextest can show them.
#![allow(clippy::print_stdout, clippy::unwrap_used)]

// The crate's own tests of a whole move use the parts that this file doesn't.
#[allow(dead_code)]
#[path = "support/placement_cluster.rs"]
mod placement_cluster;
#[path = "support/previous_release_membership.rs"]
mod previous_release_membership;
#[path = "support/previous_release_routing.rs"]
mod previous_release_routing;

use std::{
    collections::BTreeSet,
    future::ready,
    sync::{Arc, Mutex, RwLock},
    time::Duration,
};

use anyhow::Result;
use async_trait::async_trait;
use connectrpc::{
    StreamMessage,
    client::{ClientConfig, Http2Connection, SharedHttp2Connection},
};
use http_body_util::Full;
use hyper::{Response, Version, service::service_fn};
use hyper_util::rt::{TokioExecutor, TokioIo};
use placement_cluster::{
    Address, Cluster, Controller, Event, LOOPBACK, MEMBERSHIP, OldNode, PLACEMENT_INTERVAL,
    ROUTING, SHARDS, Trouble,
};
use previous_release_routing::{NotShardOwner, RoutingError};
use prost::Message as _;
use tokeira_proto::{
    connect::tokeira::internal::controller::v1::{
        self as pb, PlacementControllerClient, RefreshBundleRequest, RuntimeMembershipRequest,
        RuntimeRegistration, controller_directive, runtime_membership_request,
    },
    internal::controller as wire,
};
use tokeira_runtime::{RuntimeDrain, RuntimeDrainState, ShardOwner};
use tokeira_storage::{
    CallFault, ControlRepository as _, LastTake, LeaseCall, LeaseRepository as _, NodeSighting,
    PlannedFault,
};
use tokeira_types::{
    IncarnationId, NodeEndpoint, PlacementConfig, ShardEpoch, ShardId,
    data_version::{DATA_VERSION, DataVersion},
};
use tokio::time::Instant;
use uuid::Uuid;

fn fact(what: &str, took: Duration) {
    println!("fact: {what}: {took:?}");
}

/// Let time go by on the paused clock, which jumps ahead as soon as nobody has
/// anything to do.
async fn elapse(time: Duration) {
    tokio::time::sleep(time).await;
}

/// Each old node's clients have opened one stream each, and no more.
fn assert_streams_opened_once(cluster: &Cluster, controller: &Controller) {
    for old in &cluster.old {
        for (client, path) in [(old.membership(), MEMBERSHIP), (old.routing(), ROUTING)] {
            assert_eq!(controller.calls_of(&client, path).len(), 1, "{client}");
        }
    }
}

fn assert_all_keep_trying(cluster: &Cluster) {
    for old in &cluster.old {
        assert!(old.keeps_trying(), "{} has given up", old.node.name);
    }
}

/// Start every old node without a controller, until each of its clients waits
/// the longest time between two tries. The wait never gets shorter again.
async fn let_waits_grow(cluster: &Cluster) {
    cluster
        .until("each client was refused six times", |cluster| {
            cluster.old.iter().all(|old| {
                cluster.address.refused(&old.membership()) >= 6
                    && cluster.address.refused(&old.routing()) >= 6
            })
        })
        .await;
}

/// Add two new nodes and stop `first` once it has moved a shard. Returns when it
/// had stopped.
///
/// In this store a whole move can be over before anybody has seen that it has
/// begun. So the nodes take only the first shard until the controller has
/// stopped. Then one node has room for ten more, and the other, which has served
/// none yet, for one: four stay for the next controller to ask for.
async fn stop_in_the_middle(cluster: &mut Cluster, first: &Controller) -> Instant {
    cluster
        .held
        .send_replace((1..SHARDS).map(ShardId).collect());
    let address = cluster.address.clone();
    cluster.add_new_nodes(&address, 2);
    cluster
        .until("the move is under way", |cluster| cluster.moved() > 0)
        .await;
    cluster.measure_anew();
    cluster.address.lead_nowhere();
    first.stop().await;
    let stopped = Instant::now();
    // The nodes take what they were offered, and have room for the rest, but
    // nobody asks for it.
    cluster.held.send_replace(BTreeSet::new());
    stopped
}

fn assert_some_are_left(cluster: &Cluster) {
    let left = cluster.old.iter().map(|old| old.node.owned().len());
    let left = left.sum::<usize>();
    assert!(left >= 4, "{left} are left to ask for\n{cluster}");
}

async fn until_settled(cluster: &Cluster) {
    cluster
        .until("new nodes serve every shard", Cluster::settled)
        .await;
}

#[tokio::test(start_paused = true)]
async fn an_old_node_gives_up_every_shard_and_learns_each_new_owner() {
    let mut cluster = Cluster::of_previous_release(Address::of_pipes(), 2).await;
    let controller = cluster.start_controller();
    let address = cluster.address.clone();
    cluster.add_new_nodes(&address, 2);
    cluster.record_when_told();

    until_settled(&cluster).await;

    let asked = cluster
        .journal
        .times(|entry| matches!(entry.event, Event::Asked));
    assert_eq!(asked.len(), SHARDS as usize, "each shard is asked for once");
    let recorded = cluster.recorded_at();
    assert!(
        asked.iter().all(|at| *at >= recorded),
        "a shard was asked for before the migrations were recorded"
    );
    cluster.assert_offers_follow_releases();
    assert_streams_opened_once(&cluster, &controller);
    assert_all_keep_trying(&cluster);

    let routed = cluster.longest_from_take_to_route();
    let corrected = cluster.longest_route_to_old_owner();
    fact("a take until every old node routes to it", routed);
    fact("a release until no old node routes to it", corrected);
    fact("a shard without an owner", cluster.longest_without_owner());
    // One pass while shards move, and one look of the observer.
    let pass = Duration::from_millis(260);
    assert!(routed <= pass, "{routed:?}");
    assert!(corrected <= pass, "{corrected:?}");
}

/// Ask the controller for the shard's route, as an old node's sender does.
async fn refresh(
    cluster: &Cluster,
    old: &OldNode,
    shard: ShardId,
) -> Result<Option<(NodeEndpoint, ShardEpoch)>, RoutingError> {
    let answer = placement_client(&cluster.address)
        .refresh_bundle(RefreshBundleRequest {
            bundle_id: shard.0,
            ..Default::default()
        })
        .await
        .expect("the controller answers");
    previous_release_routing::apply_refresh_response(&old.routes, shard, answer.into_owned())
}

fn placement_client(address: &Address) -> PlacementControllerClient<SharedHttp2Connection> {
    let endpoint = address.endpoint.parse::<hyper::Uri>().unwrap();
    let connection = address
        .connection("caller")
        .unwrap_or_else(|| Http2Connection::lazy_plaintext(endpoint.clone()).shared(1));
    PlacementControllerClient::new(connection, ClientConfig::new(endpoint))
}

#[tokio::test(start_paused = true)]
async fn a_call_before_the_take_is_refused_and_then_finds_the_owner() {
    let shard = ShardId(7);
    let mut cluster = Cluster::of_previous_release(Address::of_pipes(), 2).await;
    cluster.store.prepare_to_take().await.unwrap();
    cluster.held.send_replace(BTreeSet::from([shard]));
    let _controller = cluster.start_controller();
    let address = cluster.address.clone();
    cluster.add_new_nodes(&address, 2);
    cluster
        .until("a route names the shard's next owner", |cluster| {
            cluster.old[0].route(shard).is_some_and(|(owner, _)| {
                cluster.new.iter().any(|new| new.node.id == owner.node_id)
            })
        })
        .await;

    let old = &cluster.old[0];
    let call = |endpoint: NodeEndpoint, epoch| ready(cluster.node_at(&endpoint).call(shard, epoch));
    let (next, endpoint) = old.route(shard).unwrap();
    assert!(matches!(
        call(endpoint.clone(), next.epoch).await,
        Err(RoutingError::NotShardOwner(NotShardOwner { .. }))
    ));
    assert_eq!(
        refresh(&cluster, old, shard).await.unwrap(),
        Some((endpoint.clone(), next.epoch)),
        "the controller names another node than the route"
    );

    // With an answer from the controller for each refusal, the sender uses up
    // its tries. With none, it finds no owner in the leases either and is left
    // without a route.
    let refused = previous_release_routing::route_with_retry_with_refresh(
        &old.routes,
        old.leases.as_ref(),
        shard,
        endpoint.clone(),
        next.epoch,
        2,
        call,
        |shard| refresh(&cluster, old, shard),
    )
    .await;
    assert!(refused.is_err(), "nobody serves the shard yet: {refused:?}");
    let refused = previous_release_routing::route_with_retry(
        &old.routes,
        old.leases.as_ref(),
        shard,
        endpoint,
        next.epoch,
        2,
        call,
    )
    .await;
    assert!(
        matches!(refused, Err(RoutingError::NotShardOwner(_))),
        "{refused:?}"
    );
    assert_eq!(old.route(shard), None, "a refusal drops the route");

    cluster.held.send_replace(BTreeSet::new());
    cluster
        .until("the route is back", |cluster| {
            cluster.old[0].route(shard).is_some()
        })
        .await;
    let (owner, endpoint) = old.route(shard).unwrap();
    let served = previous_release_routing::route_with_retry_with_refresh(
        &old.routes,
        old.leases.as_ref(),
        shard,
        endpoint,
        owner.epoch,
        2,
        call,
        |shard| refresh(&cluster, old, shard),
    )
    .await;
    assert_eq!(served.unwrap(), owner.node_id);
    until_settled(&cluster).await;
}

#[tokio::test(start_paused = true)]
async fn a_stopped_controller_is_found_again() {
    let mut cluster = Cluster::of_previous_release(Address::of_pipes(), 2).await;
    cluster.store.prepare_to_take().await.unwrap();
    let_waits_grow(&cluster).await;
    let first = cluster.start_controller();
    cluster
        .until("the old nodes are connected", |cluster| {
            cluster.old.iter().all(|old| {
                first.calls_of(&old.membership(), MEMBERSHIP).len() == 1
                    && first.calls_of(&old.routing(), ROUTING).len() == 1
            })
        })
        .await;

    let stopped = stop_in_the_middle(&mut cluster, &first).await;
    elapse(Duration::from_secs(10)).await;
    assert_all_keep_trying(&cluster);
    assert_some_are_left(&cluster);
    let second = cluster.start_controller();

    until_settled(&cluster).await;
    assert_streams_opened_once(&cluster, &second);
    assert_all_keep_trying(&cluster);
    cluster.assert_offers_follow_releases();
    let mut longest = Duration::ZERO;
    for old in &cluster.old {
        let back = second.calls_of(&old.membership(), MEMBERSHIP)[0];
        let routed = second.calls_of(&old.routing(), ROUTING)[0];
        longest = longest.max(back - stopped).max(routed - stopped);
        fact(
            "no controller heard the node",
            cluster.longest_unheard(&old.node),
        );
    }
    fact(
        "a stop until both clients of every old node are back",
        longest,
    );
    assert!(longest <= Duration::from_secs(31), "{longest:?}");
}

#[tokio::test(start_paused = true)]
async fn an_old_node_moves_to_another_controller() {
    let mut cluster = Cluster::of_previous_release(Address::of_pipes(), 2).await;
    cluster.store.prepare_to_take().await.unwrap();
    let first = cluster.start_controller();
    let second = Controller::start(&cluster.store, PLACEMENT_INTERVAL);
    let address = cluster.address.clone();
    // Shards that are free when the first controller stops are taken without
    // its knowledge, so only the second one's table can lead to them.
    let held = (SHARDS / 2..SHARDS).map(ShardId).collect::<BTreeSet<_>>();
    cluster.held.send_replace(held.clone());
    cluster.add_new_nodes(&address, 2);
    cluster
        .until("half of the move is done", |cluster| {
            let released = cluster
                .journal
                .times(|entry| entry.event == Event::Released && held.contains(&entry.shard));
            !released.is_empty()
                && cluster.moved() == SHARDS / 2
                && cluster.generations(0).last() > Some(&1)
        })
        .await;

    cluster.address.lead_to(&second);
    first.stop().await;
    cluster.held.send_replace(BTreeSet::new());
    until_settled(&cluster).await;

    assert_streams_opened_once(&cluster, &second);
    assert_all_keep_trying(&cluster);
    for index in 0..cluster.old.len() {
        let seen = cluster.generations(index);
        let back = seen
            .windows(2)
            .filter(|pair| pair[1] < pair[0])
            .map(|pair| pair[1])
            .collect::<Vec<_>>();
        assert_eq!(back, [1], "one table, the second controller's: {seen:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn an_old_node_that_is_busy_is_not_forgotten() {
    let mut cluster = Cluster::of_previous_release(Address::of_pipes(), 2).await;
    cluster.store.prepare_to_take().await.unwrap();
    cluster.old[0].next_release(Trouble::Slow(Duration::from_secs(20)));
    let controller = cluster.start_controller();
    let address = cluster.address.clone();
    cluster.add_new_nodes(&address, 2);
    let busy = cluster.old[0].node.clone();
    let first = |cluster: &Cluster, event| {
        cluster
            .journal
            .times(|entry| entry.node == busy.id && entry.event == event)
            .first()
            .copied()
    };
    cluster
        .until("the busy node is asked for a shard", |cluster| {
            first(cluster, Event::Asked).is_some()
        })
        .await;
    cluster.measure_anew();
    cluster
        .until("the store lets the release through", |cluster| {
            first(cluster, Event::Released).is_some()
        })
        .await;

    let held = first(&cluster, Event::Released).unwrap() - first(&cluster, Event::Asked).unwrap();
    assert!(held >= Duration::from_secs(20), "{held:?}");
    fact(
        "no controller heard the node",
        cluster.longest_unheard(&busy),
    );
    // Everything that the node still held was left with it.
    cluster.assert_offers_follow_releases();
    assert_eq!(cluster.fewest_old_nodes(), 2, "the node counted as gone");
    let membership = controller.state.membership.read().await;
    assert!(
        membership
            .get(busy.id)
            .is_some_and(|node| node.directive_tx.is_some()),
        "the controller has dropped the node's stream"
    );
    drop(membership);

    until_settled(&cluster).await;
    assert_streams_opened_once(&cluster, &controller);
    cluster.assert_offers_follow_releases();
}

#[tokio::test(start_paused = true)]
async fn a_release_that_loses_against_a_renewal_is_asked_for_again() {
    let mut cluster = Cluster::of_previous_release(Address::of_pipes(), 2).await;
    cluster.store.prepare_to_take().await.unwrap();
    cluster.old[0].next_release(Trouble::Lost);
    let controller = cluster.start_controller();
    let address = cluster.address.clone();
    cluster.add_new_nodes(&address, 2);

    until_settled(&cluster).await;

    let old = &cluster.old[0];
    assert_eq!(
        controller.calls_of(&old.membership(), MEMBERSHIP).len(),
        2,
        "the lost release ends one stream"
    );
    assert_eq!(controller.calls_of(&old.routing(), ROUTING).len(), 1);
    assert_all_keep_trying(&cluster);
    let asked = cluster
        .journal
        .entries()
        .into_iter()
        .find(|entry| entry.node == old.node.id && entry.event == Event::Asked)
        .unwrap();
    let again = cluster
        .journal
        .times(|entry| entry.shard == asked.shard && entry.event == Event::Asked);
    assert_eq!(again.len(), 2, "the shard is asked for once more");
    fact(
        "a lost release until the shard is asked for again",
        again[1] - again[0],
    );
    cluster.assert_offers_follow_releases();
}

/// The directive as 0.9.1 knows it
/// (`proto/tokeira/internal/controller/v1/controller.proto @ v0.9.1`).
#[derive(Clone, PartialEq, prost::Message)]
struct PreviousPlacement {
    #[prost(uint32, repeated, tag = "1")]
    acquire_bundles: Vec<u32>,
    #[prost(uint32, repeated, tag = "2")]
    relinquish_bundles: Vec<u32>,
}

#[derive(Debug, Default)]
struct Recorder {
    acquired: Mutex<Vec<ShardId>>,
    relinquished: Mutex<Vec<ShardId>>,
}

#[async_trait]
impl previous_release_membership::MembershipShardLifecycle for Recorder {
    async fn acquire_shard(&self, shard: ShardId) -> Result<ShardEpoch> {
        self.acquired.lock().unwrap().push(shard);
        Ok(ShardEpoch(1))
    }

    async fn relinquish_shard(&self, shard: ShardId) -> Result<()> {
        self.relinquished.lock().unwrap().push(shard);
        Ok(())
    }

    fn heartbeat_inputs(&self, _: u32, _: f32) -> previous_release_membership::HeartbeatInputs {
        previous_release_membership::HeartbeatInputs::from_shard_owner(
            &ShardOwner::new(SHARDS),
            RuntimeDrainState::Active,
        )
    }
}

#[async_trait]
impl previous_release_membership::ConnectionBudgetApplier for Recorder {
    async fn apply_budget(&self, _: f64, _: u64, _: u32) -> Result<()> {
        unreachable!("this controller sends no budget")
    }

    fn available_connections(&self) -> u32 {
        0
    }
}

#[tokio::test]
async fn an_old_node_ignores_the_new_fields() {
    let bytes = wire::DesiredPlacementDirective {
        acquire_bundles: vec![3],
        relinquish_bundles: vec![5, 6],
        data_version: DATA_VERSION.0,
    }
    .encode_to_vec();
    assert_eq!(
        PreviousPlacement::decode(bytes.as_slice()).unwrap(),
        PreviousPlacement {
            acquire_bundles: vec![3],
            relinquish_bundles: vec![5, 6],
        }
    );

    let work = Arc::new(Recorder::default());
    let id = IncarnationId(Uuid::from_u128(1));
    let client = previous_release_membership::MembershipClient::new(
        previous_release_membership::MembershipConfig {
            controller_endpoint: String::new(),
            heartbeat_interval: Duration::from_secs(5),
            reconnect_base_delay: Duration::from_secs(1),
            reconnect_max_delay: Duration::from_secs(30),
            node_id: id,
            node_endpoint: "old:7233".parse().unwrap(),
            zone: None,
            version: "0.9.1".to_owned(),
            build_id: String::new(),
        },
        work.clone(),
        Arc::new(RwLock::new(ShardOwner::new(SHARDS))),
        Arc::new(RuntimeDrain::default()),
        work.clone(),
    );
    let message = StreamMessage::from_message(&pb::ControllerDirective {
        directive: Some(controller_directive::Directive::DesiredPlacement(
            pb::DesiredPlacementDirective {
                acquire_bundles: vec![3],
                relinquish_bundles: vec![5, 6],
                data_version: DATA_VERSION.0,
                ..Default::default()
            }
            .into(),
        )),
        ..Default::default()
    });
    client.handle_directive_view(message.view()).await.unwrap();
    assert_eq!(*work.acquired.lock().unwrap(), [ShardId(3)]);
    assert_eq!(*work.relinquished.lock().unwrap(), [ShardId(5), ShardId(6)]);
}

// Each way in which this controller ends a membership stream. A client of 0.9.1
// that sees a stream end without an error returns for good, and its node is
// never heard again (`crates/tokeira-runtime/src/membership.rs:205-224 @ v0.9.1`).

/// One old node, with both of its streams open.
async fn one_old_node(address: Address) -> (Cluster, Arc<Controller>) {
    let cluster = Cluster::of_previous_release(address, 1).await;
    let controller = cluster.start_controller();
    cluster
        .until("the old node is heard", |cluster| {
            cluster.heard_at(&cluster.old[0].node).is_some() && !cluster.generations(0).is_empty()
        })
        .await;
    (cluster, controller)
}

fn registrations(cluster: &Cluster, controller: &Controller) -> usize {
    let client = cluster.address.counts_as(cluster.old[0].membership());
    controller.calls_of(&client, MEMBERSHIP).len()
}

/// Wait until `controller` has more than `before` calls from the old node's
/// membership client, and the store shows that it heard the node.
async fn registers_again(cluster: &Cluster, controller: &Controller, before: usize) {
    let node = &cluster.old[0].node;
    let heard = cluster.heard_at(node);
    cluster
        .until("the old node registers again", |cluster| {
            registrations(cluster, controller) > before && cluster.heard_at(node) > heard
        })
        .await;
    assert_all_keep_trying(cluster);
}

/// The controller stops. It also refuses the node, for as long as the node still
/// finds it, and then another one takes its place.
async fn after_a_stop(cluster: &Cluster, controller: &Controller) -> Arc<Controller> {
    let before = registrations(cluster, controller);
    controller.end_streams();
    cluster
        .until("the stopping controller refuses the node", |cluster| {
            registrations(cluster, controller) > before
        })
        .await;
    assert_all_keep_trying(cluster);
    let next = cluster.start_controller();
    // The server closes its connections only now, as its process does last.
    controller.stop().await;
    registers_again(cluster, &next, 0).await;
    next
}

/// A later registration of the same node takes the stream's place.
async fn after_a_replacement(cluster: &Cluster, controller: &Controller) {
    let node = &cluster.old[0].node;
    let registration = RuntimeMembershipRequest {
        request: Some(runtime_membership_request::Request::Registration(
            RuntimeRegistration {
                node_id: node.id.to_string(),
                host: node.endpoint.host.clone(),
                port: u32::from(node.endpoint.port),
                ..Default::default()
            }
            .into(),
        )),
        ..Default::default()
    };
    let client = placement_client(&cluster.address);
    let mut other = client.runtime_membership().await.unwrap();
    other.send(registration).await.unwrap();
    other
        .message()
        .await
        .unwrap()
        .expect("the controller takes the registration");
    let before = registrations(cluster, controller);
    registers_again(cluster, controller, before).await;
    // The old node's next stream takes the place back.
    let ended = loop {
        match other.message().await {
            Ok(Some(_)) => {}
            ended => break ended.map(|_| ()),
        }
    };
    assert_eq!(
        ended.unwrap_err().code,
        connectrpc::ErrorCode::Unavailable,
        "a replaced stream asks its node to connect again"
    );
}

/// The store turns a registration away.
async fn after_a_refusal(cluster: &Cluster, controller: &Controller) {
    // Passes read the same rows, so plan more faults than they can use up
    // before the node comes back, a second later.
    let refused = (0..8)
        .map(|_| PlannedFault::next(LeaseCall::ReadUpgrade, CallFault::Conflict))
        .collect::<Vec<_>>();
    for fault in &refused {
        controller.store.plan_lease_fault(fault.clone());
    }
    let before = registrations(cluster, controller);
    controller.cut_connections();
    registers_again(cluster, controller, before + 1).await;
    assert!(refused[0].has_hit());
}

/// The controller learns that a later stream of the node reports elsewhere.
///
/// Nodes of 0.9.1 don't number their streams, so no real one gets there. The
/// controller would end its stream in the same way, though, and must not lose it.
async fn after_a_retirement(cluster: &Cluster, controller: &Controller) {
    let node = &cluster.old[0].node;
    let before = registrations(cluster, controller);
    cluster
        .store
        .record_sighting(
            &NodeSighting {
                node_id: node.id,
                data_version: DataVersion::default(),
                stream: 1,
                stream_open: true,
                endpoint: node.endpoint.as_authority(),
                places_free: 0,
                offers: Vec::new(),
                last_take: LastTake::None,
                heartbeat_age: Duration::ZERO,
            },
            &[],
        )
        .await
        .unwrap();
    // Every later stream is retired as well, so the store never hears it.
    cluster
        .until("the retired node registers again", |cluster| {
            registrations(cluster, controller) > before + 1
        })
        .await;
    assert_all_keep_trying(cluster);
}

#[tokio::test(start_paused = true)]
async fn a_stopping_controller_sends_an_old_node_to_the_next() {
    let (cluster, controller) = one_old_node(Address::of_pipes()).await;
    after_a_stop(&cluster, &controller).await;
}

#[tokio::test(start_paused = true)]
async fn an_old_node_whose_stream_is_replaced_registers_again() {
    let (cluster, controller) = one_old_node(Address::of_pipes()).await;
    after_a_replacement(&cluster, &controller).await;
}

#[tokio::test(start_paused = true)]
async fn an_old_node_whose_stream_is_retired_registers_again() {
    let (cluster, controller) = one_old_node(Address::of_pipes()).await;
    after_a_retirement(&cluster, &controller).await;
}

#[tokio::test(start_paused = true)]
async fn an_old_node_that_is_turned_away_registers_again() {
    let (cluster, controller) = one_old_node(Address::of_pipes()).await;
    after_a_refusal(&cluster, &controller).await;
}

#[tokio::test(start_paused = true)]
async fn an_old_node_whose_controller_is_killed_registers_again() {
    let (cluster, controller) = one_old_node(Address::of_pipes()).await;
    let before = registrations(&cluster, &controller);
    controller.cut_connections();
    registers_again(&cluster, &controller, before).await;
}

/// 0.9.1 has no ping, so nothing but its own operating system can tell it that
/// the host of its controller has gone. Until then no other controller hears it.
#[tokio::test(start_paused = true)]
async fn an_old_node_does_not_notice_that_its_controllers_host_has_gone() {
    let (cluster, controller) = one_old_node(Address::of_pipes()).await;
    cluster.address.lead_nowhere();
    controller.go_silent();
    let next = cluster.start_controller();
    elapse(Duration::from_secs(600)).await;
    assert_eq!(registrations(&cluster, &next), 0);
    assert_eq!(next.calls(ROUTING).len(), 0);
    assert_all_keep_trying(&cluster);

    // The operating system gives the connection up.
    controller.cut_connections();
    registers_again(&cluster, &next, 0).await;
}

/// How long no controller hears an old node whose waits have grown to 30
/// seconds, when its controller stops and the next one starts after `outage`.
async fn unheard_through(outage: Duration) -> Duration {
    let cluster = Cluster::of_previous_release(Address::of_pipes(), 1).await;
    let_waits_grow(&cluster).await;
    let first = cluster.start_controller();
    cluster
        .until("the old node is connected", |cluster| {
            registrations(cluster, &first) == 1
        })
        .await;
    // Until its reports have their steady rhythm.
    elapse(Duration::from_secs(60)).await;
    cluster.measure_anew();
    elapse(Duration::from_secs(60)).await;
    // A controller that stops writes down what it knows, and one that is killed
    // doesn't. This much longer can a node seem unheard after a kill.
    fact(
        "the store's last news of a connected node is as old as",
        cluster.longest_unheard(&cluster.old[0].node),
    );
    cluster.measure_anew();
    cluster.address.lead_nowhere();
    first.stop().await;
    elapse(outage).await;
    let next = cluster.start_controller();
    registers_again(&cluster, &next, 0).await;
    let unheard = cluster.longest_unheard(&cluster.old[0].node);
    fact(&format!("unheard after an outage of {outage:?}"), unheard);
    unheard
}

/// One try that finds nobody is enough to leave a living node unheard for more
/// than a minute. So the controllers take an old node whose stream has ended for
/// gone only after two.
#[tokio::test(start_paused = true)]
async fn an_old_node_that_misses_a_try_is_unheard_for_over_a_minute() {
    let restarted = unheard_through(Duration::from_secs(10)).await;
    assert!(
        restarted > Duration::from_secs(29) && restarted < Duration::from_secs(45),
        "{restarted:?}"
    );
    let missed = unheard_through(Duration::from_secs(35)).await;
    assert!(
        missed > Duration::from_secs(59) && missed < Duration::from_secs(75),
        "{missed:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn an_old_node_that_looks_for_a_controller_holds_the_end_of_the_upgrade_back() {
    let mut cluster = Cluster::of_previous_release(Address::of_pipes(), 1).await;
    cluster.store.prepare_to_take().await.unwrap();
    let_waits_grow(&cluster).await;
    let first = cluster.start_controller();
    // The new node is connected to another controller, which goes on.
    let elsewhere = Address::of_pipes();
    let second = Controller::start(&cluster.store, PLACEMENT_INTERVAL);
    elsewhere.lead_to(&second);
    cluster.add_new_nodes(&elsewhere, 1);
    until_settled(&cluster).await;
    elapse(Duration::from_secs(200)).await;
    assert!(!cluster.finished(), "the old node is connected");

    let client = cluster.old[0].membership();
    let refused = cluster.address.refused(&client);
    cluster.address.lead_nowhere();
    first.stop().await;
    cluster
        .until("the old node finds nobody, twice", |cluster| {
            cluster.address.refused(&client) == refused + 2
        })
        .await;
    cluster.address.lead_to(&second);
    registers_again(&cluster, &second, 0).await;
    assert!(
        !cluster.finished(),
        "the upgrade was over before its last old node had gone"
    );
}

/// A controller of 0.9.1 reads the owner of a freed lease and not its mark, so
/// it answers with the owner of nobody and an empty address
/// (`encode_lease_entry`, `crates/tokeira-controller/src/connect_service.rs @ v0.9.1`).
#[tokio::test]
async fn a_new_node_asks_an_older_controller_about_a_freed_shard() {
    let shard = ShardId(7);
    let known = (
        "somewhere:7233".parse::<NodeEndpoint>().unwrap(),
        ShardEpoch(3),
    );
    let answer = |id: IncarnationId, epoch, endpoint: Option<(&str, u32)>| {
        let node = endpoint.map_or_else(wire::NodeEndpointEntry::default, |(host, port)| {
            wire::NodeEndpointEntry {
                node_id: id.to_string(),
                state: Some(wire::node_endpoint_entry::State::Endpoint(
                    wire::NodeEndpointMessage {
                        host: host.to_owned(),
                        port,
                    },
                )),
            }
        });
        wire::RefreshBundleResponse {
            bundle: Some(wire::BundleOwnershipEntry {
                bundle_id: shard.0,
                state: Some(wire::bundle_ownership_entry::State::Owner(
                    wire::BundleOwnerMessage {
                        owner_node_id: id.to_string(),
                        epoch,
                    },
                )),
            }),
            node: Some(node),
        }
    };
    let answers = Arc::new(Mutex::new(answer(IncarnationId(Uuid::nil()), 4, None)));
    let endpoint = answer_refreshes(Arc::clone(&answers)).await;

    let placement = PlacementConfig {
        shard_count: SHARDS,
        bundle_count: SHARDS,
        partition_count: SHARDS,
        hash_version: 1,
    };
    let routes = tokeira_edge::RoutingCache::new(placement);
    let owner = tokeira_types::BundleOwner {
        node_id: IncarnationId(Uuid::from_u128(1)),
        epoch: known.1,
    };
    routes.apply_dsql_fallback(shard, owner, known.0.clone());
    let before = routes.snapshot();

    let refreshed = tokeira_edge::refresh_bundle_from_controller(&routes, endpoint.clone(), shard);
    let refreshed = refreshed.await;
    assert!(!matches!(refreshed, Ok(Some(_))), "{refreshed:?}");
    assert_eq!(
        *routes.snapshot(),
        *before,
        "an answer without a route may not touch the one that is there"
    );

    // The sender asks again, and by then a node has taken the shard.
    let next = IncarnationId(Uuid::from_u128(2));
    *answers.lock().unwrap() = answer(next, 5, Some(("next", 7233)));
    let refreshed = tokeira_edge::refresh_bundle_from_controller(&routes, endpoint, shard).await;
    assert_eq!(
        refreshed.unwrap(),
        Some(("next:7233".parse().unwrap(), ShardEpoch(5)))
    );
}

/// Serve `answer` to every call of `RefreshBundle`, at the returned address.
async fn answer_refreshes(answer: Arc<Mutex<wire::RefreshBundleResponse>>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("this test needs local sockets");
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let answer = Arc::clone(&answer);
            tokio::spawn(async move {
                let service = service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
                    assert!(request.uri().path().ends_with("/RefreshBundle"));
                    let body = bytes::Bytes::from(answer.lock().unwrap().encode_to_vec());
                    ready(
                        Response::builder()
                            .header("content-type", "application/proto")
                            .body(Full::new(body)),
                    )
                });
                hyper_util::server::conn::auto::Builder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(stream), service)
                    .await
            });
        }
    });
    endpoint
}

/// The same with real sockets, which the clients dial themselves as they do in
/// the process, and in real time. Only these show what 0.9.1 speaks.
mod over_loopback {
    use super::*;

    /// Old clients open streams over HTTP/1.1, this release's over HTTP/2.
    fn streams(controller: &Controller, path: &str, version: Version) -> usize {
        controller
            .calls(path)
            .iter()
            .filter(|call| call.version == version)
            .count()
    }

    #[tokio::test]
    async fn an_old_node_gives_up_every_shard_and_learns_each_new_owner() {
        let address = Address::of_loopback().await;
        let mut cluster = Cluster::of_previous_release(address.clone(), 2).await;
        cluster.store.prepare_to_take().await.unwrap();
        let controller = cluster.start_controller();
        cluster.add_new_nodes(&address, 2);

        until_settled(&cluster).await;

        assert_eq!(streams(&controller, MEMBERSHIP, Version::HTTP_11), 2);
        assert_eq!(streams(&controller, ROUTING, Version::HTTP_11), 2);
        assert_eq!(streams(&controller, MEMBERSHIP, Version::HTTP_2), 2);
        assert_eq!(controller.calls(MEMBERSHIP).len(), 4);
        assert_eq!(controller.calls(ROUTING).len(), 2);
        assert_all_keep_trying(&cluster);
        cluster.assert_offers_follow_releases();
        fact(
            "a take until every old node routes to it",
            cluster.longest_from_take_to_route(),
        );
        fact("a shard without an owner", cluster.longest_without_owner());
    }

    #[tokio::test]
    async fn a_stopped_controller_is_found_again() {
        let mut cluster = Cluster::of_previous_release(Address::of_loopback().await, 2).await;
        cluster.store.prepare_to_take().await.unwrap();
        let first = cluster.start_controller();
        let stopped = stop_in_the_middle(&mut cluster, &first).await;
        // Six clients: this takes each of them a few tries.
        cluster
            .until("the clients find nobody", |cluster| {
                cluster.address.refused(LOOPBACK) >= 18
            })
            .await;
        assert_all_keep_trying(&cluster);
        assert_some_are_left(&cluster);
        fact("the controller was away", stopped.elapsed());
        let second = cluster.start_controller();

        until_settled(&cluster).await;
        assert_eq!(streams(&second, MEMBERSHIP, Version::HTTP_11), 2);
        assert_eq!(streams(&second, ROUTING, Version::HTTP_11), 2);
        assert_all_keep_trying(&cluster);
        cluster.assert_offers_follow_releases();
        for old in &cluster.old {
            fact(
                "no controller heard the node",
                cluster.longest_unheard(&old.node),
            );
        }
    }

    // Two tests, because an old node waits twice as long after each end.
    #[tokio::test]
    async fn an_old_node_registers_again_with_the_same_controller() {
        let (cluster, controller) = one_old_node(Address::of_loopback().await).await;
        let before = registrations(&cluster, &controller);
        controller.cut_connections();
        registers_again(&cluster, &controller, before).await;
        after_a_replacement(&cluster, &controller).await;
        after_a_refusal(&cluster, &controller).await;
    }

    #[tokio::test]
    async fn an_old_node_registers_again_with_the_next_controller() {
        let (cluster, controller) = one_old_node(Address::of_loopback().await).await;
        let next = after_a_stop(&cluster, &controller).await;
        after_a_retirement(&cluster, &next).await;
    }
}
