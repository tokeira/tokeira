//! One of an upgrade's placement controllers, with the journal between it and
//! everything it talks to.
//!
//! It is composed and ended as `apps/tokeira-controller` composes and ends one.
//! Its service and its control repository are wrapped, so that the journal hears
//! each message and sees each read of the store, and so that a check can be shown
//! to fail: a [`Broken`] controller is told something else than the truth.

use std::{
    error::Error,
    future::Future as _,
    net::{IpAddr, Ipv4Addr},
    pin::{Pin, pin},
    sync::Arc,
    task::{Context, Poll, ready},
    time::Duration,
};

use connectrpc::{
    ConnectError, InboundStream, RequestContext, ServiceRequest, ServiceResult, ServiceStream,
    StreamMessage,
};
use hyper::server::conn::http2;
use hyper_util::{
    rt::{TokioExecutor, TokioIo, TokioTimer},
    service::TowerToHyperService,
};
use tokeira_controller::{ConnectPlacementController, ControllerConfig, PlacementControllerState};
use tokeira_proto::connect::tokeira::internal::controller::v1::{
    self as pb, ControllerDirective, DescribeControllerResponse, DescribeNodeDrainResponse,
    DesiredPlacementDirective, MarkDrainingResponse, NominateResponse, PlacementController,
    PlacementControllerExt as _, RefreshBundleResponse, RoutingUpdate, TakeResult,
    controller_directive::Directive, runtime_membership_request::Request,
};
use tokeira_storage::{
    ControlRepository, FailedTake, FinishWrite, GenerationAdvanceResult, InMemoryStore,
    NodeSighting, SightingWrite, UpgradeRows,
};
use tokeira_types::{
    GenerationCounter, IncarnationId, PlacementConfig, SHARDS_RECOVERED_AT_ONCE, ShardId,
    data_version::DataVersion,
};
use tokio::{
    sync::{Notify, watch},
    task::JoinSet,
    time::{Interval, interval},
};
use tokio_util::sync::{CancellationToken, WaitForCancellationFutureOwned};
use tonic::{
    async_trait,
    codegen::tokio_stream::{Stream, StreamExt as _},
};
use turmoil::net::{TcpListener, TcpStream};
use uuid::Uuid;

use super::{Broken, OLD_NODES};
use crate::{
    oracle::upgrade::Journal,
    releases::{Releases, runs_as},
    topology::{CONTROLLER_PORT, placement_loop},
};

/// How often the controller asks a silent peer whether it is there, and how long
/// it waits for the answer (`apps/tokeira-controller`).
const KEEP_ALIVE: (Duration, Duration) = (Duration::from_secs(5), Duration::from_secs(10));
const LOOK_FOR_OLDER_OFFERS_EVERY: Duration = Duration::from_millis(250);
/// How long an older controller takes new calls on a new node's connection.
///
/// In the product a node that hears of the older release opens a new connection
/// for its next question, which a load balancer may lead elsewhere. Here all its
/// calls to the controllers share one connection, and only its end leads the next
/// call to the other controller. A second is enough for the answer.
const LET_GO_AFTER: Duration = Duration::from_secs(1);

/// One start of a controller on its host.
#[derive(Clone, Debug)]
pub(super) struct Controller {
    pub(super) host: &'static str,
    /// Which of the two releases it is of.
    pub(super) version: DataVersion,
    pub(super) store: InMemoryStore,
    pub(super) placement: PlacementConfig,
    pub(super) placement_interval: Duration,
    pub(super) journal: Journal,
    pub(super) releases: Releases,
    pub(super) broken: Option<Broken>,
}

impl Controller {
    /// Run until `stop`, then keep the host up with nothing on it.
    pub(super) async fn run(self, stop: Arc<Notify>) -> Result<(), Box<dyn Error>> {
        runs_as(self.version);
        self.journal.controller_starts(self.host, self.version);
        // A defect belongs to the new release.
        let broken = self.broken.filter(|_| self.version == self.releases.new);
        let config = ControllerConfig {
            controller_addr: format!("{}:{CONTROLLER_PORT}", self.host),
            bundle_count: self.placement.bundle_count,
            partition_count: self.placement.partition_count,
            shard_count: self.placement.shard_count,
            ..ControllerConfig::default()
        };
        let rows = Rows {
            store: self.store.clone(),
            controller: self.host,
            journal: self.journal.clone(),
            new: self.releases.new,
            broken,
        };
        let state =
            PlacementControllerState::new(config, Arc::new(self.store.clone()), Arc::new(rows))
                .with_placement_interval(self.placement_interval);
        let cancel = CancellationToken::new();
        let passes = tokio::spawn(placement_loop(state.clone(), cancel.clone()));

        let (stopping, stops) = watch::channel(false);
        let service = Watched {
            inner: ConnectPlacementController::new(state.clone()).with_stop_signal(stops.clone()),
            controller: self.host,
            journal: self.journal,
            // The copy of a 0.9.1 node takes them from the fleet itself.
            older_offers_as: (self.version > self.releases.old && !self.releases.begin_at_0_9_1())
                .then_some(self.releases.old),
            broken,
        };
        let router = Arc::new(service).register(connectrpc::Router::new());
        let service = connectrpc::ConnectRpcService::new(router);
        let mut connections = JoinSet::new();
        {
            let listener =
                TcpListener::bind((IpAddr::V4(Ipv4Addr::UNSPECIFIED), CONTROLLER_PORT)).await?;
            let mut stop = pin!(stop.notified());
            loop {
                let (stream, peer) = tokio::select! {
                    accepted = listener.accept() => accepted?,
                    () = &mut stop => break,
                };
                let of_an_old_node = turmoil::reverse_lookup(peer.ip())
                    .is_some_and(|host| OLD_NODES.contains(&host.as_str()));
                let without_pings = self.releases.begin_at_0_9_1() && of_an_old_node;
                let let_go = self.version < self.releases.new && !of_an_old_node;
                connections.spawn(serve_connection(
                    stream,
                    service.clone(),
                    without_pings,
                    let_go.then_some(LET_GO_AFTER),
                    stops.clone(),
                ));
            }
            // Nobody else is let in from here on.
        }

        cancel.cancel();
        stopping.send_replace(true);
        passes.await?;
        while connections.join_next().await.is_some() {}
        state.finish_sightings().await;
        std::future::pending().await
    }
}

/// Serve what comes on `stream` until its peer ends it. Take no more calls on it
/// once `stops` says that the controller stops, or after `let_go`, and end it when
/// those under way are over.
async fn serve_connection(
    stream: TcpStream,
    service: connectrpc::ConnectRpcService,
    without_pings: bool,
    let_go: Option<Duration>,
    mut stops: watch::Receiver<bool>,
) {
    let mut builder = http2::Builder::new(TokioExecutor::new());
    // It would be the machine's date, which differs from run to run.
    builder.auto_date_header(false);
    // A node of 0.9.1 speaks HTTP/1.1, which has no pings, so a controller can't
    // tell that one is gone without a word. Its copy here speaks HTTP/2, because
    // the harness hands it a connection.
    if !without_pings {
        builder
            .timer(TokioTimer::new())
            .keep_alive_interval(KEEP_ALIVE.0)
            .keep_alive_timeout(KEEP_ALIVE.1);
    }
    let mut connection =
        pin!(builder.serve_connection(TokioIo::new(stream), TowerToHyperService::new(service)));
    // What the wait returns borrows the channel, and this task may not hold that
    // while it waits for the connection.
    let stopping = async move {
        let stop = async { drop(stops.wait_for(|stopping| *stopping).await) };
        match let_go {
            Some(after) => drop(tokio::time::timeout(after, stop).await),
            None => stop.await,
        }
    };
    let ended = tokio::select! {
        ended = connection.as_mut() => ended,
        () = stopping => {
            connection.as_mut().graceful_shutdown();
            connection.await
        }
    };
    if let Err(error) = ended {
        tracing::debug!(%error, "a connection to the controller ended with an error");
    }
}

/// The control repository of one controller. It shows the journal every read.
struct Rows {
    store: InMemoryStore,
    controller: &'static str,
    journal: Journal,
    /// The controller's own data version.
    new: DataVersion,
    broken: Option<Broken>,
}

#[async_trait]
impl ControlRepository for Rows {
    async fn upgrade_rows(&self) -> anyhow::Result<UpgradeRows> {
        let mut rows = self.store.upgrade_rows().await?;
        self.journal.read(self.controller, &rows);
        match self.broken {
            Some(Broken::PlacesIgnored) => {
                let every = u32::try_from(SHARDS_RECOVERED_AT_ONCE.get())
                    .expect("a node recovers a few shards at once");
                for sighting in &mut rows.sightings {
                    sighting.places_free = every;
                    sighting.offers.clear();
                }
            }
            Some(Broken::FailureForgotten) => {
                for failure in &mut rows.failures {
                    failure.node_id = IncarnationId(Uuid::nil());
                }
            }
            Some(Broken::AnyMarkCounts) => {
                for lease in rows.leases.iter_mut().filter(|lease| lease.is_marked()) {
                    lease.data_version = self.new;
                }
            }
            Some(Broken::StreamEndsOnFailure | Broken::OwnerCleared | Broken::TakesUncounted)
            | None => {}
        }
        Ok(rows)
    }

    async fn record_upgrade_finished(&self) -> anyhow::Result<FinishWrite> {
        self.store.record_upgrade_finished().await
    }

    async fn record_sighting(
        &self,
        sighting: &NodeSighting,
        failures: &[FailedTake],
    ) -> anyhow::Result<SightingWrite> {
        self.store.record_sighting(sighting, failures).await
    }

    async fn clear_take_failures(
        &self,
        shard: ShardId,
        owner: IncarnationId,
    ) -> anyhow::Result<()> {
        self.store.clear_take_failures(shard, owner).await
    }

    async fn forget_old_sightings(&self) -> anyhow::Result<()> {
        self.store.forget_old_sightings().await
    }

    async fn advance_generation(
        &self,
        expected: GenerationCounter,
    ) -> anyhow::Result<GenerationAdvanceResult> {
        self.store.advance_generation(expected).await
    }

    async fn current_generation(&self) -> anyhow::Result<GenerationCounter> {
        self.store.current_generation().await
    }
}

/// The controller's service, with the journal at its membership streams.
struct Watched {
    inner: ConnectPlacementController,
    controller: &'static str,
    journal: Journal,
    /// The data version with which a planned offer of an older controller goes to
    /// the old node on a stream, if they go that way.
    older_offers_as: Option<DataVersion>,
    broken: Option<Broken>,
}

/// An open membership stream. The journal hears of its end when both halves are
/// gone, whoever ended it.
struct Open {
    journal: Journal,
    stream: u64,
}

impl Drop for Open {
    fn drop(&mut self) {
        self.journal.closed(self.stream);
    }
}

/// The directives of a membership stream, each shown to the journal as it is
/// sent.
struct Directives {
    inner: ServiceStream<ControllerDirective>,
    open: Arc<Open>,
    /// Ends the stream from outside, for a node that gives its stream up.
    cut: Pin<Box<WaitForCancellationFutureOwned>>,
    /// The planned offers of an older controller, for a node of its release that
    /// has no other way to hear them.
    older: Option<OlderOffers>,
}

/// What a controller of the release before offers a node of its own release, when
/// a schedule says so.
///
/// Such a controller offers only what it finds free. The schedule offers any
/// shard at any time, on the one stream that the node has: a node takes an offer
/// by what the message says, not by who is at the other end.
struct OlderOffers {
    version: DataVersion,
    look: Interval,
}

impl OlderOffers {
    /// The next offer for the node on `open`, if there is one.
    fn poll(&mut self, open: &Open, context: &mut Context<'_>) -> Poll<ControllerDirective> {
        loop {
            ready!(self.look.poll_tick(context));
            let shards = open.journal.older_offers(open.stream);
            if !shards.is_empty() {
                let placement = DesiredPlacementDirective {
                    acquire_bundles: shards.into_iter().map(|shard| shard.0).collect(),
                    data_version: self.version.0,
                    ..Default::default()
                };
                return Poll::Ready(ControllerDirective {
                    directive: Some(Directive::DesiredPlacement(placement.into())),
                    ..Default::default()
                });
            }
        }
    }
}

impl Stream for Directives {
    type Item = Result<ControllerDirective, ConnectError>;

    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.cut.as_mut().poll(context).is_ready() {
            return Poll::Ready(None);
        }
        let open = Arc::clone(&self.open);
        if let Some(older) = &mut self.older
            && let Poll::Ready(offer) = older.poll(&open, context)
        {
            return Poll::Ready(Some(Ok(offer)));
        }
        let next = self.inner.as_mut().poll_next(context);
        if let Poll::Ready(Some(Ok(directive))) = &next {
            self.open.journal.sent(self.open.stream, directive);
        }
        next
    }
}

#[allow(
    refining_impl_trait_internal,
    refining_impl_trait_reachable,
    reason = "each call hands on what the wrapped service answers"
)]
impl PlacementController for Watched {
    async fn runtime_membership(
        &self,
        context: RequestContext,
        requests: InboundStream<pb::RuntimeMembershipRequest>,
    ) -> ServiceResult<ServiceStream<ControllerDirective>> {
        let open = Arc::new(Open {
            journal: self.journal.clone(),
            stream: self.journal.opened(self.controller),
        });
        let cut = CancellationToken::new();
        let heard = {
            let open = Arc::clone(&open);
            let cut = cut.clone();
            let broken = self.broken;
            requests.map(move |message| {
                let message = message?;
                let request = message.to_owned_message();
                open.journal.heard(open.stream, &request);
                match broken {
                    Some(Broken::StreamEndsOnFailure) if names_a_failure(&request) => cut.cancel(),
                    Some(Broken::TakesUncounted) => {
                        return Ok(StreamMessage::from_message(&with_takes_as_served(request)));
                    }
                    _ => {}
                }
                Ok(message)
            })
        };
        let answer = self
            .inner
            .runtime_membership(context, Box::pin(heard))
            .await?;
        let older = self.older_offers_as.map(|version| OlderOffers {
            version,
            look: interval(LOOK_FOR_OLDER_OFFERS_EVERY),
        });
        Ok(
            answer.map_body(|inner| -> ServiceStream<ControllerDirective> {
                Box::pin(Directives {
                    inner,
                    open,
                    cut: Box::pin(cut.cancelled_owned()),
                    older,
                })
            }),
        )
    }

    async fn subscribe_routing(
        &self,
        context: RequestContext,
        request: ServiceRequest<'_, pb::SubscribeRoutingRequest>,
    ) -> ServiceResult<ServiceStream<RoutingUpdate>> {
        self.inner.subscribe_routing(context, request).await
    }

    async fn refresh_bundle(
        &self,
        context: RequestContext,
        request: ServiceRequest<'_, pb::RefreshBundleRequest>,
    ) -> ServiceResult<RefreshBundleResponse> {
        self.inner.refresh_bundle(context, request).await
    }

    async fn nominate_scale_in_candidates(
        &self,
        context: RequestContext,
        request: ServiceRequest<'_, pb::NominateRequest>,
    ) -> ServiceResult<NominateResponse> {
        self.inner
            .nominate_scale_in_candidates(context, request)
            .await
    }

    async fn mark_node_draining(
        &self,
        context: RequestContext,
        request: ServiceRequest<'_, pb::MarkDrainingRequest>,
    ) -> ServiceResult<MarkDrainingResponse> {
        self.inner.mark_node_draining(context, request).await
    }

    async fn describe_node_drain(
        &self,
        context: RequestContext,
        request: ServiceRequest<'_, pb::DescribeNodeDrainRequest>,
    ) -> ServiceResult<DescribeNodeDrainResponse> {
        self.inner.describe_node_drain(context, request).await
    }

    async fn describe_controller(
        &self,
        context: RequestContext,
        request: ServiceRequest<'_, pb::DescribeControllerRequest>,
    ) -> ServiceResult<DescribeControllerResponse> {
        self.inner.describe_controller(context, request).await
    }
}

fn names_a_failure(request: &pb::RuntimeMembershipRequest) -> bool {
    matches!(
        &request.request,
        Some(Request::Heartbeat(heartbeat)) if heartbeat
            .take_outcomes
            .iter()
            .any(|outcome| outcome.result == TakeResult::TAKE_RESULT_FAILED)
    )
}

/// `request`, but each take that it says is under way has ended well.
fn with_takes_as_served(mut request: pb::RuntimeMembershipRequest) -> pb::RuntimeMembershipRequest {
    if let Some(Request::Heartbeat(heartbeat)) = &mut request.request {
        let served = std::mem::take(&mut heartbeat.taking_bundles)
            .into_iter()
            .map(|shard| pb::TakeOutcome {
                bundle_id: shard,
                result: TakeResult::TAKE_RESULT_SERVES.into(),
                ..Default::default()
            });
        heartbeat.take_outcomes.extend(served);
    }
    request
}
