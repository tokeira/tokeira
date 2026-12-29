//! Runtime side of the placement-controller membership stream.
//!
//! Owns the runtime node's relationship with the placement controller: it asks
//! the controller for its release, registers the node, sends periodic
//! heartbeats describing owned bundles and lane pressure, and applies the
//! directives the controller streams back (desired placement, drain, routing).
//! This is the runtime's only voice in cluster membership — the controller
//! decides placement, this client enacts it locally.
//!
//! Uses connect-rust for the bidirectional streaming RPC. One `tokio::select!`
//! loop in [`MembershipClient::run`] multiplexes the heartbeat ticks, the
//! inbound directives, and the ends of the takes and releases that the node has
//! under way. Nothing that can take long is awaited in that loop: a take or a
//! release runs in a task of its own (`membership/takes.rs`), and a request on
//! its way to the connection is one more thing the loop waits for beside the
//! others (`membership/stream.rs`).
//!
//! Invariants this client upholds:
//! - **The controller owns placement; bundle ownership is lease-gated.** Acquiring
//!   or relinquishing a bundle is delegated to one runtime lifecycle unit: local
//!   [`ShardOwner`] state is only made active after the lease store confirms the
//!   acquire and durable recovery completes.
//! - **No shard moves at the word of an older controller.** A node's first take
//!   ends what the release before it can read, and only controllers of the
//!   node's own release or a later one can move the other shards after it. So the
//!   node registers only with a controller that has said it is one, and leaves
//!   the stream at the first placement that doesn't say so too: the controller
//!   that was asked and the one that places can be two behind one address. The
//!   shards that the node holds it keeps, in either case.
//! - **Every offer it accepts is answered.** A take ends by serving, failing or being
//!   refused, and a heartbeat says which. None of the three ends the stream or
//!   another take, and the end of a stream ends no take.
//! - **A node gives up everything before it goes.** A drain and a stop end the
//!   takes under way and release every lease. Until no take is left the node
//!   never reports itself safe to terminate, and `run` doesn't return.
//! - **A connection budget directive changes nothing.** How many DSQL
//!   connections a node holds is decided by the fleet's connection ledger and
//!   the node's process limits, not by the controller. A controller of an
//!   earlier version may still send the directive; it is logged at debug level
//!   and dropped, so mixed versions keep working.
//! - **The client connects again after every end of a stream** but its own
//!   stop, with an error or without. The wait doubles from
//!   `reconnect_base_delay` to `reconnect_max_delay` while no stream works, so a
//!   flapping controller does not amplify into a reconnect storm. A stream on
//!   which a directive arrived did work, and the wait starts over after it: a
//!   node without a stream is offered no shard. A question without an answer, an
//!   older controller and a placement that the node didn't obey are no such
//!   stream.

use std::{
    ops::ControlFlow,
    pin::Pin,
    sync::{Arc, RwLock},
    time::Duration as StdDuration,
};

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use buffa::EnumValue;
use connectrpc::ErrorCode;
use serde::{Deserialize, Serialize};
use tokeira_proto::connect::tokeira::internal::controller::v1::{
    self as pb, LanePressure, RuntimeHeartbeat, RuntimeMembershipRequest, RuntimeRegistration,
    runtime_membership_request,
};
use tokeira_types::{
    IncarnationId, NodeEndpoint, ShardId,
    data_version::{DataVersion, own_data_version},
};
use tokio::{
    sync::watch,
    time::{Interval, MissedTickBehavior},
};
use tokio_util::sync::CancellationToken;

use self::{
    stream::{Connect, Dialer, Directive, MembershipStream, Requests},
    takes::{LastTake, Outcome, TakeResult, Takes},
};
use crate::{LaneHandle, RuntimeDrain, RuntimeDrainState, ShardOwner};

mod stream;
pub use stream::{PING_INTERVAL, PING_TIMEOUT, controller_connection_builder};
#[cfg(test)]
#[cfg(feature = "test-support")]
mod take_tests;
mod takes;
#[cfg(test)]
pub(crate) mod test_stream;

/// The longest time between two heartbeats, whatever the configuration says.
///
/// While shards move, the controllers count the free places of a node only if
/// they heard it in the last 10 seconds, so one late heartbeat must not take it
/// out of the count. It holds at all times, because a node doesn't know whether
/// shards move. A controller that expects fewer heartbeats isn't misled by more
/// of them: it suspects a node after three of its own intervals.
const LONGEST_HEARTBEAT_INTERVAL: StdDuration = StdDuration::from_secs(5);

/// How long a controller may take to say which data it can read.
///
/// It answers from memory, so this ends only the wait for one that hangs. The
/// ping doesn't: the connection of such a controller still answers it. Three
/// questions and the waits between them take 18 seconds, less than a lost shard
/// waits for its lease to lapse.
const ANSWER_TIMEOUT: StdDuration = StdDuration::from_secs(5);

/// What a node knows of the release of its placement controllers.
///
/// It is what the last controller that said something about it showed. A
/// controller that can't be reached, or doesn't answer, says nothing.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ControllerRelease {
    /// No controller has said anything yet, or the node has none.
    #[default]
    Unknown,
    /// It can't read all that this node stores. The node takes no shard from it
    /// and waits for it to be replaced.
    Older,
    /// It can read all that this node stores.
    Current,
}

/// One HTTP/2 connection to the placement controller, opened through a
/// connector the caller supplies instead of a TCP dial.
///
/// Production never builds one: without it, the membership stream and the
/// edge's routing subscription each dial the controller endpoint afresh. A
/// harness that carries the cluster's traffic over its own network, such as the
/// turmoil simulator in `tools/simulation/turmoil`, builds one with
/// `Http2Connection::lazy_with_connector(..).shared(..)` and hands it in. The
/// calls and messages are the same either way; only the connection underneath
/// differs. It redials through its connector when it breaks.
pub type ControllerConnection = connectrpc::client::SharedHttp2Connection;

/// Runtime-side placement-controller stream configuration.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MembershipConfig {
    /// Controller endpoint the membership stream dials.
    pub controller_endpoint: String,
    /// Interval between outbound heartbeats once the stream is up. The client
    /// sends one every five seconds if this is longer.
    pub heartbeat_interval: StdDuration,
    /// First reconnect delay after a stream drop; doubles each attempt.
    pub reconnect_base_delay: StdDuration,
    /// Ceiling on the exponential reconnect backoff.
    pub reconnect_max_delay: StdDuration,
    /// This node's incarnation identity, used as the lease owner and reported in
    /// registration/heartbeats so the controller can distinguish restarts.
    pub node_id: IncarnationId,
    /// Network endpoint other nodes use to reach this runtime.
    pub node_endpoint: NodeEndpoint,
    /// Optional availability zone, reported for zone-aware placement.
    pub zone: Option<String>,
    /// Build/version strings reported to the controller for placement and
    /// versioning decisions.
    pub version: String,
    /// Build identifier reported to the controller.
    pub build_id: String,
}

impl MembershipConfig {
    /// Lease owner string for this node — its incarnation id. Used when
    /// acquiring/relinquishing bundle leases so ownership is attributable to a
    /// specific node incarnation.
    pub fn owner_identity(&self) -> String {
        self.node_id.to_string()
    }
}

/// Runtime-owned shard takeover, relinquishment, and load-reporting unit used
/// by membership directives and heartbeats.
///
/// The client takes and relinquishes several distinct shards at once, so those
/// of different shards must not depend on one another. For one shard it never
/// has more than one call under way.
#[async_trait]
pub trait MembershipShardLifecycle: Send + Sync + std::fmt::Debug {
    /// Take one controller-assigned shard: its lease, its recovery, and its
    /// activation.
    ///
    /// Implementations must not answer [`TakeEnd::Serves`] until the shard is
    /// ready for admission. In production that means the durable lease is held,
    /// lease renewal is running, recovery has swept durable history, and the
    /// local owner state has transitioned from `Sweeping` to `Active`. A shard
    /// that already serves on this node serves on, undisturbed.
    ///
    /// With any other answer the node doesn't hold the shard: a lease the take
    /// had got is released before this returns. If that release can't be
    /// written, the lease lapses by itself.
    ///
    /// Cancelling `end` tells the take to stop as soon as it is safe to. A
    /// lease statement on its way is still awaited, because only its answer
    /// says whether the node holds the shard. For the same reason the caller
    /// must await the returned future to its end rather than drop it.
    async fn take_shard(&self, shard_id: ShardId, end: CancellationToken) -> TakeEnd;

    /// Relinquish one controller-assigned shard and its durable lease.
    ///
    /// On an error the node still owns the shard, and the caller may ask again.
    async fn relinquish_shard(&self, shard_id: ShardId) -> Result<()>;

    /// Snapshot this node's load for one heartbeat. Connection headroom is
    /// supplied by the caller because the connection reservoir is owned
    /// outside the runtime (see [`ConnectionHeadroom`]).
    fn heartbeat_inputs(
        &self,
        available_connections: u32,
        connection_rate_headroom: f32,
    ) -> HeartbeatInputs;
}

/// How a take of one shard ended.
#[derive(Debug)]
pub enum TakeEnd {
    /// The shard is recovered and active on this node.
    Serves,
    /// The node tried and couldn't. It doesn't hold the shard.
    Failed(anyhow::Error),
    /// The node didn't try, or was told to stop trying: another node holds the
    /// lease, or this node is draining, stopping, or was asked to give the
    /// shard up. That counts against nobody. It doesn't hold the shard.
    Refused,
}

/// How a node's membership ended, as [`MembershipClient::run`] returns it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MembershipEnd {
    /// The node was told to stop and has given up every shard that it held.
    GaveUp,
    /// Something ended the client or the node's work before it had done so.
    /// Leases that the node still holds lapse by themselves.
    CutOff,
}

/// Client that drives the runtime's placement-controller membership stream.
///
/// Placement directives cross a lifecycle boundary rather than manipulating
/// leases and [`ShardOwner`] independently. Production supplies the enclosing
/// `TokeiraRuntime`, whose acquisition unit performs the recovery sweep and
/// starts lease renewal before making a shard active.
pub struct MembershipClient {
    config: MembershipConfig,
    shard_lifecycle: Arc<dyn MembershipShardLifecycle>,
    shard_owner: Arc<RwLock<ShardOwner>>,
    drain: Arc<RuntimeDrain>,
    headroom: Arc<dyn ConnectionHeadroom>,
    connector: Arc<dyn Connect>,
    controller_release: watch::Sender<ControllerRelease>,
    stop: CancellationToken,
    runtime_shutdown: CancellationToken,
}

impl Clone for MembershipClient {
    fn clone(&self) -> Self {
        Self {
            config: self.config.clone(),
            shard_lifecycle: Arc::clone(&self.shard_lifecycle),
            shard_owner: Arc::clone(&self.shard_owner),
            drain: Arc::clone(&self.drain),
            headroom: Arc::clone(&self.headroom),
            connector: Arc::clone(&self.connector),
            controller_release: self.controller_release.clone(),
            stop: self.stop.clone(),
            runtime_shutdown: self.runtime_shutdown.clone(),
        }
    }
}

impl std::fmt::Debug for MembershipClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MembershipClient")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl MembershipClient {
    /// Construct a client. Does not open the stream — call [`run`](Self::run).
    pub fn new(
        config: MembershipConfig,
        shard_lifecycle: Arc<dyn MembershipShardLifecycle>,
        shard_owner: Arc<RwLock<ShardOwner>>,
        drain: Arc<RuntimeDrain>,
        headroom: Arc<dyn ConnectionHeadroom>,
    ) -> Self {
        let connector = Arc::new(Dialer {
            endpoint: config.controller_endpoint.clone(),
            connection: None,
        });
        Self {
            config,
            shard_lifecycle,
            shard_owner,
            drain,
            headroom,
            connector,
            controller_release: watch::Sender::default(),
            stop: CancellationToken::new(),
            runtime_shutdown: CancellationToken::new(),
        }
    }

    /// Carry the membership stream over `connection` instead of dialing
    /// [`MembershipConfig::controller_endpoint`] over TCP. The endpoint still
    /// names the controller in each request; see [`ControllerConnection`].
    pub fn with_controller_connection(mut self, connection: ControllerConnection) -> Self {
        self.connector = Arc::new(Dialer {
            endpoint: self.config.controller_endpoint.clone(),
            connection: Some(connection),
        });
        self
    }

    /// Say in `controller_release` what the controllers show of their release.
    pub fn with_controller_release(
        mut self,
        controller_release: watch::Sender<ControllerRelease>,
    ) -> Self {
        self.controller_release = controller_release;
        self
    }

    /// Stop when `stop` fires, by giving up every shard first: the node drains
    /// as it does on the controller's drain directive, and [`run`](Self::run)
    /// returns once it owns nothing. Raise it as soon as the process knows that
    /// it is going to end, so that the other nodes can take its shards while it
    /// finishes its open requests.
    pub fn with_stop_signal(mut self, stop: CancellationToken) -> Self {
        self.stop = stop;
        self
    }

    /// The token whose cancellation ends the runtime's own work.
    ///
    /// A runtime that shuts down drops its shards from the ownership map and
    /// leaves their leases, so from then on an empty map doesn't say that the
    /// node has given them up.
    pub fn with_runtime_shutdown(mut self, runtime_shutdown: CancellationToken) -> Self {
        self.runtime_shutdown = runtime_shutdown;
        self
    }

    /// Reach the controller with `connector` instead of dialing.
    #[cfg(test)]
    fn with_connector(mut self, connector: Arc<dyn Connect>) -> Self {
        self.connector = connector;
        self
    }

    /// Keep a membership stream to the controller until the node stops.
    ///
    /// Returns once the stop signal has fired and the node owns no shard (see
    /// [`with_stop_signal`](Self::with_stop_signal)), or at once when `shutdown`
    /// fires. `shutdown` is the hard way out: it drops the takes under way, whose
    /// leases then lapse by themselves. No end of a stream makes this return.
    pub async fn run(self, shutdown: CancellationToken) -> MembershipEnd {
        let mut takes = Takes::new(
            Arc::clone(&self.shard_lifecycle),
            Arc::clone(&self.shard_owner),
            Arc::clone(&self.drain),
        );
        // One ticker for all streams: a draining node tries failed releases
        // again at each tick, whether or not it has a stream.
        let mut heartbeats = tokio::time::interval(
            self.config
                .heartbeat_interval
                .min(LONGEST_HEARTBEAT_INTERVAL),
        );
        heartbeats.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut wait = self.config.reconnect_base_delay;
        // How often the node has registered. It numbers the streams, and so
        // outlives them.
        let mut registrations = 0;
        loop {
            match self
                .run_stream(&mut takes, &mut heartbeats, &mut registrations, &shutdown)
                .await
            {
                StreamEnd::NodeStops => return self.ended(&takes),
                // `check_release` has warned of it, once for all the questions.
                StreamEnd::OlderController => {
                    tracing::debug!(
                        ?wait,
                        "the placement controller is of an earlier release; asking again after a wait"
                    );
                }
                StreamEnd::Lost { worked, error } => {
                    if worked {
                        wait = self.config.reconnect_base_delay;
                    }
                    tracing::warn!(%error, ?wait, "membership stream ended; connecting again after a wait");
                }
            }
            let waited = tokio::time::sleep(wait);
            if self
                .meanwhile(waited, &mut takes, &mut heartbeats, &shutdown)
                .await
                .is_none()
            {
                return self.ended(&takes);
            }
            wait = (wait * 2).min(self.config.reconnect_max_delay);
        }
    }

    fn ended(&self, takes: &Takes) -> MembershipEnd {
        // The order counts. A runtime cancels its token before it drops a
        // shard, so if the token is still whole after the look at the shards,
        // it was the releases that emptied the map.
        if takes.finished() && !self.runtime_shutdown.is_cancelled() {
            MembershipEnd::GaveUp
        } else {
            MembershipEnd::CutOff
        }
    }

    /// Wait for the next thing that happens on this node, as opposed to its
    /// stream, and apply it. Breaks when the node must stop at once.
    ///
    /// Dropping the future loses nothing: what it waits for keeps, and once
    /// something has happened it is applied without another wait.
    async fn node_event(
        &self,
        takes: &mut Takes,
        heartbeats: &mut Interval,
        shutdown: &CancellationToken,
    ) -> ControlFlow<()> {
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => return ControlFlow::Break(()),
            _ = self.stop.cancelled(), if !takes.stopping() => takes.begin_stop(),
            ended = takes.next_end(), if takes.working() => takes.settle(ended),
            _ = heartbeats.tick() => takes.heartbeat_due(),
        }
        ControlFlow::Continue(())
    }

    /// Wait for `wanted` while everything else on this node goes on. `None` when
    /// the node stops first.
    async fn meanwhile<T>(
        &self,
        wanted: impl Future<Output = T>,
        takes: &mut Takes,
        heartbeats: &mut Interval,
        shutdown: &CancellationToken,
    ) -> Option<T> {
        tokio::pin!(wanted);
        loop {
            if takes.finished() {
                return None;
            }
            tokio::select! {
                biased;
                node = self.node_event(takes, heartbeats, shutdown) => {
                    if node.is_break() {
                        return None;
                    }
                }
                wanted = &mut wanted => return Some(wanted),
            }
        }
    }

    /// Ask a controller for its release and open a stream to it, if this node
    /// may take shards from it.
    async fn open_stream(
        &self,
        takes: &mut Takes,
        heartbeats: &mut Interval,
        shutdown: &CancellationToken,
    ) -> Result<MembershipStream, StreamEnd> {
        let connection = self.connector.connection().map_err(StreamEnd::unopened)?;
        let question = tokio::time::timeout(ANSWER_TIMEOUT, connection.describe());
        let answer = self
            .meanwhile(question, takes, heartbeats, shutdown)
            .await
            .ok_or(StreamEnd::NodeStops)?;
        let data_version = match answer {
            Ok(Ok(data_version)) => data_version,
            // Not a failure: a controller of 0.9.x answers every method that it
            // doesn't know so.
            Ok(Err(error)) if error.code == ErrorCode::Unimplemented => DataVersion::default(),
            Ok(Err(error)) => {
                return Err(StreamEnd::unopened(anyhow!(
                    "asking the controller for its release failed: {error}"
                )));
            }
            Err(_) => {
                return Err(StreamEnd::unopened(anyhow!(
                    "the controller didn't say its release within {ANSWER_TIMEOUT:?}"
                )));
            }
        };
        self.check_release(data_version)?;
        self.meanwhile(connection.open(), takes, heartbeats, shutdown)
            .await
            .ok_or(StreamEnd::NodeStops)?
            .map_err(StreamEnd::unopened)
    }

    /// Record what a controller has shown of its release, and fail if this node
    /// must take nothing from it.
    ///
    /// Warns when the controllers turn out to be older, and not again at every
    /// further question: an operator who starts the nodes first may leave them
    /// so for hours.
    fn check_release(&self, controller: DataVersion) -> Result<(), StreamEnd> {
        let release = if controller < own_data_version() {
            ControllerRelease::Older
        } else {
            ControllerRelease::Current
        };
        let news = self
            .controller_release
            .send_if_modified(|known| std::mem::replace(known, release) != release);
        if release == ControllerRelease::Current {
            return Ok(());
        }
        if news {
            tracing::warn!(
                controller_data_version = controller.0,
                node_data_version = own_data_version().0,
                "the placement controller is of an earlier release than this node, which takes no shard from it; replace the controllers before the nodes",
            );
        }
        Err(StreamEnd::OlderController)
    }

    /// Open one stream and serve it until it or the node ends.
    async fn run_stream(
        &self,
        takes: &mut Takes,
        heartbeats: &mut Interval,
        registrations: &mut u64,
        shutdown: &CancellationToken,
    ) -> StreamEnd {
        let MembershipStream {
            requests,
            mut directives,
        } = match self.open_stream(takes, heartbeats, shutdown).await {
            Ok(stream) => stream,
            Err(end) => return end,
        };

        let mut worked = false;
        // Counted whether or not the controller ever gets it: it may have, even
        // if its answer never comes.
        *registrations += 1;
        // The registration is the first message, and the first heartbeat
        // follows it at once: it tells a controller that may be new to this
        // node which shards it serves and takes, and carries the outcomes that
        // no earlier stream did.
        let mut heartbeat_due = true;
        let mut requests = Outbound::Sending(sending(
            requests,
            runtime_membership_request::Request::Registration(
                self.registration_message(*registrations).into(),
            ),
            0,
        ));
        loop {
            heartbeat_due |= takes.take_news();
            requests = match requests {
                Outbound::Idle(requests) if heartbeat_due => {
                    heartbeat_due = false;
                    let heartbeat = self.heartbeat_message(takes);
                    let outcomes = heartbeat.take_outcomes.len();
                    Outbound::Sending(sending(
                        requests,
                        runtime_membership_request::Request::Heartbeat(heartbeat.into()),
                        outcomes,
                    ))
                }
                requests => requests,
            };
            // The last heartbeat of a node that stops says that it owns nothing
            // more. The controller doesn't depend on it: the leases are free by
            // now, and that is what it goes by.
            if takes.finished() && matches!(requests, Outbound::Idle(_)) {
                return StreamEnd::NodeStops;
            }
            tokio::select! {
                biased;
                node = self.node_event(takes, heartbeats, shutdown) => {
                    if node.is_break() {
                        return StreamEnd::NodeStops;
                    }
                }
                sent = requests.sent() => {
                    // A queued message can still be lost with its connection,
                    // and an outcome with it. That is safe: every heartbeat
                    // repeats which shards serve and how the last take ended,
                    // and the controller offers a shard again whose lease is
                    // free.
                    match sent.result {
                        Ok(()) => takes.carried(sent.outcomes),
                        Err(error) => return StreamEnd::Lost { worked, error },
                    }
                    requests = Outbound::Idle(sent.requests);
                }
                directive = directives.next() => match directive {
                    Ok(Some(directive)) => {
                        // Before any shard of it reaches a task: a placement
                        // that is obeyed in part can't be taken back. One that
                        // asks for nothing counts as well. An older controller
                        // sends it at once, and would keep every shard waiting
                        // that it plans for this node.
                        if let Directive::Place { data_version, .. } = &directive
                            && let Err(end) = self.check_release(*data_version)
                        {
                            return end;
                        }
                        worked = true;
                        obey(takes, directive);
                    }
                    Ok(None) => {
                        return StreamEnd::Lost {
                            worked,
                            error: anyhow!("the controller ended the stream"),
                        };
                    }
                    Err(error) => return StreamEnd::Lost { worked, error },
                },
            }
        }
    }

    /// Build the registration message sent as the first frame on this node's
    /// stream number `stream`, announcing its identity, endpoint, zone, build and
    /// data version to the controller.
    fn registration_message(&self, stream: u64) -> RuntimeRegistration {
        RuntimeRegistration {
            node_id: self.config.node_id.to_string(),
            host: self.config.node_endpoint.host.clone(),
            port: u32::from(self.config.node_endpoint.port),
            zone: self.config.zone.clone().unwrap_or_default(),
            version: self.config.version.clone(),
            build_id: self.config.build_id.clone(),
            data_version: own_data_version().0,
            stream,
            ..Default::default()
        }
    }

    /// Build the next heartbeat from live runtime load and re-evaluate drain
    /// progress against it.
    ///
    /// Drain progress is re-checked on every heartbeat, not only when the
    /// drain begins, so a node whose queued commands or outstanding workflow
    /// tasks finish after relinquishment still reaches `SafeToTerminate` on a
    /// later heartbeat instead of reporting `Draining` until it is killed.
    fn heartbeat_message(&self, takes: &Takes) -> RuntimeHeartbeat {
        let mut inputs = self.shard_lifecycle.heartbeat_inputs(
            self.headroom.available_connections(),
            // There is no per-node creation-rate limiter to measure: the
            // distributed reservoir draws tokens from the cluster-shared
            // DynamoDB bucket, so a node cannot know its own share of the
            // rate. Reported as no headroom rather than a fabricated fraction.
            0.0,
        );
        // A take before its lease has been granted, or between its local cleanup
        // and its release, isn't in the ownership map. Count every one that
        // hasn't ended, or the node could be terminated while it gets a lease.
        self.drain.record_progress(
            inputs.owned_bundles.len() + takes.unfinished(),
            usize::try_from(inputs.runnable_transitions).unwrap_or(usize::MAX),
            usize::try_from(inputs.pending_wft_replies).unwrap_or(usize::MAX),
        );
        inputs.drain_state = self.drain.state();
        RuntimeHeartbeat {
            taking_bundles: takes.taking().into_iter().map(|id| id.0).collect(),
            take_outcomes: takes.outcomes().iter().map(outcome_message).collect(),
            last_take: EnumValue::Known(match takes.last_take() {
                LastTake::None => pb::LastTake::LAST_TAKE_NONE,
                LastTake::Served => pb::LastTake::LAST_TAKE_SERVED,
                LastTake::Failed => pb::LastTake::LAST_TAKE_FAILED,
            }),
            ..load_message(inputs)
        }
    }
}

/// How a stream ended, or why there was none.
enum StreamEnd {
    /// The node stops; there is no further stream.
    NodeStops,
    /// The controller is of an earlier release than this node, which asks again.
    OlderController,
    /// Anything else, with an error or without. The client connects again.
    Lost {
        /// Whether a directive arrived on the stream.
        worked: bool,
        error: anyhow::Error,
    },
}

impl StreamEnd {
    /// No stream was opened, and the controller said nothing about its release.
    fn unopened(error: anyhow::Error) -> Self {
        Self::Lost {
            worked: false,
            error,
        }
    }
}

/// The sending half of a stream, or the request it is busy with.
///
/// Sending waits while the connection takes nothing, which can last until the
/// ping gives it up. The loop holds that wait as one more thing that can happen,
/// so that takes still begin and end meanwhile.
enum Outbound {
    Idle(Box<dyn Requests>),
    Sending(Pin<Box<dyn Future<Output = Sent> + Send>>),
}

/// A request that has been queued, or couldn't be.
struct Sent {
    requests: Box<dyn Requests>,
    /// How many take outcomes the request carried.
    outcomes: usize,
    result: Result<()>,
}

impl Outbound {
    /// Wait until the request under way is sent; forever when there is none.
    async fn sent(&mut self) -> Sent {
        match self {
            Self::Idle(_) => std::future::pending().await,
            Self::Sending(sending) => sending.await,
        }
    }
}

fn sending(
    mut requests: Box<dyn Requests>,
    request: runtime_membership_request::Request,
    outcomes: usize,
) -> Pin<Box<dyn Future<Output = Sent> + Send>> {
    let request = RuntimeMembershipRequest {
        request: Some(request),
        ..Default::default()
    };
    Box::pin(async move {
        let result = requests.send(request).await;
        Sent {
            requests,
            outcomes,
            result,
        }
    })
}

/// Do what the controller asks. Starts work and returns; the loop learns later
/// how it ended.
fn obey(takes: &mut Takes, directive: Directive) {
    match directive {
        Directive::Place {
            offer, relinquish, ..
        } => {
            takes.offer(offer);
            takes.relinquish(relinquish);
        }
        Directive::Drain => takes.begin_drain(),
        Directive::ConnectionBudget => ignore_connection_budget(),
        Directive::Nothing => {}
    }
}

fn outcome_message(outcome: &Outcome) -> pb::TakeOutcome {
    let (result, error) = match &outcome.result {
        TakeResult::Serves => (pb::TakeResult::TAKE_RESULT_SERVES, String::new()),
        TakeResult::Failed(error) => (pb::TakeResult::TAKE_RESULT_FAILED, error.clone()),
        TakeResult::Refused => (pb::TakeResult::TAKE_RESULT_REFUSED, String::new()),
    };
    pb::TakeOutcome {
        bundle_id: outcome.shard.0,
        result: EnumValue::Known(result),
        error,
        ..Default::default()
    }
}

/// The part of a heartbeat that reports the node's load.
fn load_message(inputs: HeartbeatInputs) -> RuntimeHeartbeat {
    let drain_state = EnumValue::Known(match inputs.drain_state {
        RuntimeDrainState::Active => pb::NodeDrainState::NODE_DRAIN_STATE_ACTIVE,
        RuntimeDrainState::Draining => pb::NodeDrainState::NODE_DRAIN_STATE_DRAINING,
        RuntimeDrainState::SafeToTerminate => {
            pb::NodeDrainState::NODE_DRAIN_STATE_SAFE_TO_TERMINATE
        }
    });
    RuntimeHeartbeat {
        owned_bundle_count: inputs.owned_bundles.len() as u32,
        owned_bundles: inputs.owned_bundles.into_iter().map(|id| id.0).collect(),
        serving_bundles: inputs.serving_bundles.into_iter().map(|id| id.0).collect(),
        runnable_transitions: inputs.runnable_transitions,
        active_actor_count: inputs.active_actor_count,
        backlog_depth: inputs.backlog_depth,
        available_connections: inputs.available_connections,
        connection_rate_headroom: inputs.connection_rate_headroom,
        drain_state,
        lane_pressures: inputs
            .lane_pressures
            .into_iter()
            .map(|lp| LanePressure {
                lane_id: lp.lane_id,
                runnable_depth: lp.runnable_depth,
                active_actors: lp.active_actors,
                utilization: lp.utilization,
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    }
}

/// Snapshot of runtime load reported in a single heartbeat.
///
/// Decouples heartbeat *content* from how it is gathered, so the basic path
/// (owned bundles + drain state) and the rich path (lane pressure, connection
/// headroom) can both produce a heartbeat without the client re-reading shared
/// state inline.
#[derive(Clone, Debug, PartialEq)]
pub struct HeartbeatInputs {
    /// Bundles this node currently owns, in ascending order. Includes those it
    /// is still recovering.
    pub owned_bundles: Vec<ShardId>,
    /// The owned bundles that answer requests, in ascending order.
    pub serving_bundles: Vec<ShardId>,
    /// Total runnable transitions across lanes.
    pub runnable_transitions: u64,
    /// Count of actors with work in flight.
    pub active_actor_count: u64,
    /// Pending backlog depth.
    pub backlog_depth: u64,
    /// Connections currently available to this node.
    pub available_connections: u32,
    /// Fraction of the connection rate budget still unused (0.0–1.0).
    pub connection_rate_headroom: f32,
    /// This node's drain state, so the controller knows whether it is safe to
    /// terminate.
    pub drain_state: RuntimeDrainState,
    /// Per-lane pressure detail.
    pub lane_pressures: Vec<HeartbeatLanePressure>,
    /// Workflow tasks handed to workers whose completion has not arrived.
    /// Not carried on the wire; drain progress consults it (Req 8.2.8).
    pub pending_wft_replies: u64,
}

/// Lane pressure data collected for heartbeat reporting.
#[derive(Clone, Debug, PartialEq)]
pub struct HeartbeatLanePressure {
    /// Index of the lane within the runtime's lane set.
    pub lane_id: u32,
    /// Number of runnable items queued on the lane.
    pub runnable_depth: u64,
    /// Number of actors actively executing on the lane.
    pub active_actors: u64,
    /// Lane utilization in [0.0, 1.0].
    pub utilization: f32,
}

impl HeartbeatInputs {
    /// Minimal inputs: owned bundles and drain state only, with load counters
    /// zeroed. Used when richer per-lane metrics are not being collected.
    pub fn from_shard_owner(owner: &ShardOwner, drain_state: RuntimeDrainState) -> Self {
        Self {
            owned_bundles: ascending(owner.owned_shards()),
            serving_bundles: ascending(owner.active_shards()),
            runnable_transitions: 0,
            active_actor_count: 0,
            backlog_depth: 0,
            available_connections: 0,
            connection_rate_headroom: 0.0,
            drain_state,
            lane_pressures: Vec::new(),
            pending_wft_replies: 0,
        }
    }

    /// Full inputs: derives per-lane pressure and aggregate runnable/active
    /// counts from live lane handles, and folds in connection availability,
    /// rate headroom, and outstanding workflow-task replies. Used on the rich
    /// heartbeat path.
    pub fn from_runtime_components(
        owner: &ShardOwner,
        drain_state: RuntimeDrainState,
        lanes: &[LaneHandle],
        available_connections: u32,
        connection_rate_headroom: f32,
        pending_wft_replies: u64,
    ) -> Self {
        let lane_pressures = lanes
            .iter()
            .enumerate()
            .map(|(lane_id, lane)| {
                let runnable_depth = lane.queued_depth() as u64;
                let utilization = if lane.queued_depth() == 0 { 0.0 } else { 1.0 };
                HeartbeatLanePressure {
                    lane_id: lane_id as u32,
                    runnable_depth,
                    // Different runs on a lane run concurrently, so the
                    // lane's actors are its in-flight activations.
                    active_actors: lane.active_activations() as u64,
                    utilization,
                }
            })
            .collect::<Vec<_>>();
        let runnable_transitions = lane_pressures.iter().map(|p| p.runnable_depth).sum();
        let active_actor_count = lane_pressures.iter().map(|p| p.active_actors).sum();
        Self {
            owned_bundles: ascending(owner.owned_shards()),
            serving_bundles: ascending(owner.active_shards()),
            runnable_transitions,
            active_actor_count,
            backlog_depth: 0,
            available_connections,
            connection_rate_headroom,
            drain_state,
            lane_pressures,
            pending_wft_replies,
        }
    }
}

fn ascending(shards: impl Iterator<Item = ShardId>) -> Vec<ShardId> {
    let mut shards = shards.collect::<Vec<_>>();
    shards.sort_unstable();
    shards
}

/// Log a connection budget directive and drop it.
///
/// A controller of an earlier version sends one on every budget interval, so
/// the log stays at debug level. Nothing else happens: the fleet's connection
/// ledger and the node's process limits decide how many connections it holds.
fn ignore_connection_budget() {
    tracing::debug!(
        "ignored a connection budget directive from the placement controller; the connection \
         ledger decides this node's connections"
    );
}

/// The node's spare DSQL connections, as the heartbeat reports them.
///
/// Implemented by whatever owns the connection reservoir, which lives outside
/// the runtime; tests supply a fixed count.
pub trait ConnectionHeadroom: Send + Sync + std::fmt::Debug {
    /// Warm connections this node could hand to new work right now, reported
    /// in heartbeats so the controller's aggregate headroom reflects the
    /// reservoirs rather than a placeholder zero.
    fn available_connections(&self) -> u32;
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeSet,
        sync::atomic::{AtomicUsize, Ordering},
    };

    use proptest::{prelude::*, sample::Index};
    use tokeira_proto::connect::tokeira::internal::controller::v1::{
        controller_directive, runtime_membership_request::Request,
    };
    use tokeira_storage::{InMemoryStore, LeaseOutcome, LeaseRepository};
    use tokeira_types::{ShardEpoch, data_version::DATA_VERSION};
    use tokio::{
        net::TcpListener,
        sync::{Semaphore, mpsc},
        time::Instant,
    };
    use tracing_subscriber::layer::SubscriberExt as _;

    use super::{
        test_stream::{TestController, TestStream, outcomes_of, pass, settle},
        *,
    };

    #[derive(Debug, Default)]
    struct FixedHeadroom {
        available: AtomicUsize,
    }

    impl ConnectionHeadroom for FixedHeadroom {
        fn available_connections(&self) -> u32 {
            self.available.load(Ordering::Acquire) as u32
        }
    }

    /// Takes shards without recovering anything.
    #[derive(Debug)]
    struct TestShardLifecycle {
        store: Arc<InMemoryStore>,
        shard_owner: Arc<RwLock<ShardOwner>>,
        owner_identity: String,
        node_endpoint: String,
        inflight_transitions: AtomicUsize,
        pending_wft_replies: AtomicUsize,
        take_calls: AtomicUsize,
        taking: AtomicUsize,
        most_taking: AtomicUsize,
        /// Shards whose take panics.
        panics: BTreeSet<ShardId>,
        /// Shards whose take fails with this text.
        failure: Option<String>,
        /// Each take waits here for a permit, if there is one.
        gate: Option<Arc<Semaphore>>,
    }

    #[async_trait]
    impl MembershipShardLifecycle for TestShardLifecycle {
        fn heartbeat_inputs(
            &self,
            available_connections: u32,
            connection_rate_headroom: f32,
        ) -> HeartbeatInputs {
            let owner = self.shard_owner.read().expect("shard_owner lock poisoned");
            HeartbeatInputs {
                runnable_transitions: self.inflight_transitions.load(Ordering::Acquire) as u64,
                pending_wft_replies: self.pending_wft_replies.load(Ordering::Acquire) as u64,
                available_connections,
                connection_rate_headroom,
                ..HeartbeatInputs::from_shard_owner(&owner, RuntimeDrainState::Active)
            }
        }

        async fn take_shard(&self, shard_id: ShardId, _end: CancellationToken) -> TakeEnd {
            self.take_calls.fetch_add(1, Ordering::AcqRel);
            let going = self.taking.fetch_add(1, Ordering::AcqRel) + 1;
            self.most_taking.fetch_max(going, Ordering::AcqRel);
            tokio::task::yield_now().await;
            if let Some(gate) = &self.gate {
                gate.acquire().await.unwrap().forget();
            }
            self.taking.fetch_sub(1, Ordering::AcqRel);
            assert!(!self.panics.contains(&shard_id), "this take panics");
            if let Some(failure) = &self.failure {
                return TakeEnd::Failed(anyhow!("{failure}"));
            }
            let outcome = self
                .store
                .try_acquire_bundle(
                    shard_id,
                    self.owner_identity.clone(),
                    self.node_endpoint.clone(),
                )
                .await
                .unwrap();
            let epoch = match outcome {
                LeaseOutcome::Acquired { epoch } | LeaseOutcome::Renewed { epoch } => epoch,
                LeaseOutcome::Rejected { .. } => return TakeEnd::Refused,
            };
            let mut owner = self.shard_owner.write().expect("shard_owner lock poisoned");
            let _ = owner.record_acquired(shard_id, epoch);
            owner.mark_active(shard_id);
            TakeEnd::Serves
        }

        async fn relinquish_shard(&self, shard_id: ShardId) -> Result<()> {
            let epoch = self
                .shard_owner
                .read()
                .expect("shard_owner lock poisoned")
                .epoch_of(shard_id)
                .unwrap_or(ShardEpoch::ZERO);
            if epoch == ShardEpoch::ZERO {
                return Ok(());
            }
            self.store
                .relinquish_bundle(shard_id, self.owner_identity.clone(), epoch)
                .await?;
            self.shard_owner
                .write()
                .expect("shard_owner lock poisoned")
                .remove(shard_id);
            Ok(())
        }
    }

    fn config() -> MembershipConfig {
        MembershipConfig {
            controller_endpoint: "http://127.0.0.1:7240".to_owned(),
            heartbeat_interval: StdDuration::from_secs(5),
            reconnect_base_delay: StdDuration::from_secs(1),
            reconnect_max_delay: StdDuration::from_secs(30),
            node_id: IncarnationId::new(),
            node_endpoint: NodeEndpoint {
                host: "127.0.0.1".to_owned(),
                port: 7233,
            },
            zone: Some("z1".to_owned()),
            version: "test-version".to_owned(),
            build_id: "test-build".to_owned(),
        }
    }

    /// A client over a store of its own, and what a test looks at.
    struct Fixture {
        client: MembershipClient,
        store: Arc<InMemoryStore>,
        lifecycle: Arc<TestShardLifecycle>,
        headroom: Arc<FixedHeadroom>,
    }

    fn fixture(shard_count: u32) -> Fixture {
        fixture_with(shard_count, |_| {})
    }

    fn fixture_with(shard_count: u32, adjust: impl FnOnce(&mut TestShardLifecycle)) -> Fixture {
        let config = config();
        let store = Arc::new(InMemoryStore::default());
        let headroom = Arc::new(FixedHeadroom::default());
        let shard_owner = Arc::new(RwLock::new(ShardOwner::new(shard_count)));
        let mut lifecycle = TestShardLifecycle {
            store: Arc::clone(&store),
            shard_owner: Arc::clone(&shard_owner),
            owner_identity: config.owner_identity(),
            node_endpoint: config.node_endpoint.as_authority(),
            inflight_transitions: AtomicUsize::new(0),
            pending_wft_replies: AtomicUsize::new(0),
            take_calls: AtomicUsize::new(0),
            taking: AtomicUsize::new(0),
            most_taking: AtomicUsize::new(0),
            panics: BTreeSet::new(),
            failure: None,
            gate: None,
        };
        adjust(&mut lifecycle);
        let lifecycle = Arc::new(lifecycle);
        let client = MembershipClient::new(
            config,
            Arc::clone(&lifecycle) as Arc<dyn MembershipShardLifecycle>,
            shard_owner,
            Arc::new(RuntimeDrain::default()),
            Arc::clone(&headroom) as Arc<dyn ConnectionHeadroom>,
        );
        Fixture {
            client,
            store,
            lifecycle,
            headroom,
        }
    }

    /// The takes of a client that has none yet.
    fn no_takes(client: &MembershipClient) -> Takes {
        Takes::new(
            Arc::clone(&client.shard_lifecycle),
            Arc::clone(&client.shard_owner),
            Arc::clone(&client.drain),
        )
    }

    /// The outcomes of `shards` when each of them serves.
    fn all_serve(shards: impl IntoIterator<Item = u32>) -> Vec<(u32, pb::TakeResult, String)> {
        shards
            .into_iter()
            .map(|shard| (shard, pb::TakeResult::TAKE_RESULT_SERVES, String::new()))
            .collect()
    }

    #[test]
    fn registration_message_includes_runtime_identity() {
        let Fixture { client, .. } = fixture(4);
        let registration = client.registration_message(3);

        assert_eq!(registration.node_id, client.config.node_id.to_string());
        assert_eq!(registration.host, "127.0.0.1");
        assert_eq!(registration.port, 7233);
        assert_eq!(registration.zone, "z1");
        assert_eq!(registration.version, "test-version");
        assert_eq!(registration.build_id, "test-build");
        assert_eq!(registration.data_version, DATA_VERSION.0);
        assert_eq!(registration.stream, 3);
    }

    /// The next stream, with the registration that is its first message.
    async fn registered(controller: &mut TestController) -> (TestStream, RuntimeRegistration) {
        let mut stream = controller.stream().await;
        match stream.request().await {
            Some(Request::Registration(registration)) => (stream, *registration),
            other => panic!("expected a registration, not {other:?}"),
        }
    }

    /// The shards whose lease isn't free. Only the node under test takes any.
    async fn leased(store: &InMemoryStore) -> BTreeSet<ShardId> {
        let leases = store.list_bundle_leases().await.unwrap();
        leases
            .into_iter()
            .filter(|lease| !lease.is_free())
            .map(|lease| lease.bundle_id)
            .collect()
    }

    fn known(controller: &TestController) -> ControllerRelease {
        *controller.release.borrow()
    }

    /// Passes on the text of every warning.
    struct Warnings(mpsc::UnboundedSender<String>);

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Warnings {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _: tracing_subscriber::layer::Context<'_, S>,
        ) {
            if *event.metadata().level() != tracing::Level::WARN {
                return;
            }
            event.record(
                &mut |field: &tracing::field::Field, value: &dyn std::fmt::Debug| {
                    if field.name() == "message" {
                        let _ = self.0.send(format!("{value:?}"));
                    }
                },
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn registration_and_placement_compare_the_callers_own_version() {
        tokio::task_local! {
            static VERSION: DataVersion;
        }
        tokeira_types::data_version::of_simulated_processes(|| VERSION.try_with(|v| *v).ok());
        for own in [DATA_VERSION.0, DATA_VERSION.0 + 1] {
            VERSION
                .scope(DataVersion(own), async {
                    let Fixture { client, .. } = fixture(4);
                    assert_eq!(client.registration_message(1).data_version, own);
                    for version in [own - 1, own, own + 1, own - 1, own] {
                        assert_eq!(
                            client.check_release(DataVersion(version)).is_ok(),
                            version >= own
                        );
                    }
                })
                .await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_node_asks_before_it_registers() {
        let Fixture { client, .. } = fixture(4);
        let mut controller = TestController::start_asked(client);

        let question = controller.question().await;
        settle().await;
        assert_eq!(known(&controller), ControllerRelease::Unknown);
        question.answer(DATA_VERSION.0);
        let (_stream, registration) = registered(&mut controller).await;
        assert_eq!(
            (registration.data_version, registration.stream),
            (DATA_VERSION.0, 1)
        );
        assert_eq!(known(&controller), ControllerRelease::Current);
    }

    /// An operator can leave it so for hours, so the log says it once.
    #[tokio::test(start_paused = true)]
    async fn an_older_controller_gets_no_registration() {
        let (warnings_tx, mut warnings) = mpsc::unbounded_channel();
        let _logging = tracing::subscriber::set_default(
            tracing_subscriber::registry().with(Warnings(warnings_tx)),
        );
        let Fixture { client, .. } = fixture(4);
        let mut controller = TestController::start_asked(client);

        let mut question = controller.question().await;
        for wait in [1, 2, 4] {
            let asked_at = question.asked_at;
            question.fail(ErrorCode::Unimplemented);
            question = controller.question().await;
            assert_eq!(question.asked_at - asked_at, StdDuration::from_secs(wait));
            assert_eq!(known(&controller), ControllerRelease::Older);
        }
        let warning = warnings.try_recv().expect("a warning");
        assert!(warning.contains("replace the controllers before the nodes"));
        assert!(warnings.try_recv().is_err(), "it is given once");

        // One that knows the question and still can't read this node's data.
        question.answer(DATA_VERSION.0 - 1);
        controller.question().await.answer(DATA_VERSION.0);
        let (_stream, registration) = registered(&mut controller).await;
        assert_eq!(registration.stream, 1);
        assert_eq!(known(&controller), ControllerRelease::Current);
        assert!(warnings.try_recv().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn a_controller_that_cannot_be_reached_is_not_called_older() {
        let Fixture { client, .. } = fixture(4);
        let mut controller = TestController::start_asked(client);

        let first = controller.question().await;
        let asked_at = first.asked_at;
        first.fail(ErrorCode::Unavailable);
        let silent = controller.question().await;
        assert_eq!(silent.asked_at - asked_at, StdDuration::from_secs(1));
        assert_eq!(known(&controller), ControllerRelease::Unknown);

        // Five seconds without an answer, and the wait after them.
        let third = controller.question().await;
        assert_eq!(third.asked_at - silent.asked_at, StdDuration::from_secs(7));
        assert_eq!(known(&controller), ControllerRelease::Unknown);

        third.answer(DATA_VERSION.0);
        drop(controller.stream().await);
        controller.question().await.fail(ErrorCode::Unavailable);
        drop(controller.question().await);
        controller.question().await;
        assert_eq!(known(&controller), ControllerRelease::Current);
    }

    /// The controller that places can be another one than the one that was
    /// asked.
    #[tokio::test(start_paused = true)]
    async fn an_offer_without_a_data_version_is_refused_whole() {
        let Fixture {
            client,
            store,
            lifecycle,
            ..
        } = fixture(4);
        let mut controller = TestController::start(client);
        let mut stream = controller.stream().await;
        stream.place(&[3], &[]);
        stream.outcomes(1).await;
        assert_eq!(known(&controller), ControllerRelease::Current);

        // Also on a stream on which an earlier placement was obeyed.
        let mut waits = Vec::new();
        for _ in 0..3 {
            stream.place_as(0, &[1, 2], &[3]);
            let refused_at = Instant::now();
            settle().await;
            assert!(stream.left());
            assert_eq!(known(&controller), ControllerRelease::Older);
            assert_eq!(lifecycle.take_calls.load(Ordering::Acquire), 1);
            assert_eq!(leased(&store).await, [ShardId(3)].into());
            stream = controller.stream().await;
            waits.push((stream.opened_at - refused_at).as_secs());
            assert_eq!(known(&controller), ControllerRelease::Current);
            assert_eq!(stream.heartbeat().await.serving_bundles, [3]);
        }
        assert_eq!(waits, [1, 2, 4]);

        // A placement that is obeyed starts the wait over.
        stream.place(&[1], &[3]);
        stream.outcomes(1).await;
        assert_eq!(leased(&store).await, [ShardId(1)].into());
        let ended_at = Instant::now();
        drop(stream);
        let stream = controller.stream().await;
        assert_eq!(stream.opened_at - ended_at, StdDuration::from_secs(1));
    }

    /// An older controller answers a registration with one, also when it has no
    /// shard to give.
    #[tokio::test(start_paused = true)]
    async fn an_empty_directive_without_a_data_version_ends_the_stream() {
        let Fixture { client, .. } = fixture(4);
        let mut controller = TestController::start_asked(client);
        controller.question().await.answer(DATA_VERSION.0);
        let stream = controller.stream().await;

        stream.place_as(0, &[], &[]);
        settle().await;
        assert!(stream.left());
        assert_eq!(known(&controller), ControllerRelease::Older);
        // It asks again before it registers again.
        controller.question().await;
    }

    /// It only takes the node out of service, whoever sends it.
    #[tokio::test(start_paused = true)]
    async fn a_drain_without_a_data_version_is_obeyed() {
        let Fixture { client, store, .. } = fixture(4);
        let drain = Arc::clone(&client.drain);
        let mut controller = TestController::start(client);
        let mut stream = controller.stream().await;
        stream.place(&[1, 2], &[]);
        stream.outcomes(2).await;

        stream.drain();
        stream
            .drain_state(pb::NodeDrainState::NODE_DRAIN_STATE_SAFE_TO_TERMINATE)
            .await;
        assert_eq!(drain.state(), RuntimeDrainState::SafeToTerminate);
        assert!(leased(&store).await.is_empty());
        assert!(!stream.left());
        assert_eq!(known(&controller), ControllerRelease::Current);
    }

    #[tokio::test(start_paused = true)]
    async fn each_registration_carries_a_higher_stream_number() {
        let Fixture { client, .. } = fixture(4);
        let mut controller = TestController::start_asked(client);
        for (number, directive) in [(1, true), (2, false), (3, true), (4, true)] {
            // A question that leads to no registration takes no number.
            controller.question().await.fail(ErrorCode::Unavailable);
            controller.question().await.answer(DATA_VERSION.0);
            let (stream, registration) = registered(&mut controller).await;
            assert_eq!(registration.stream, number);
            if directive {
                stream.place(&[], &[]);
                settle().await;
            }
            stream.fail();
        }
    }

    /// The take of an earlier stream has nothing to do with the refusal.
    #[tokio::test(start_paused = true)]
    async fn takes_go_on_when_an_offer_is_refused() {
        let gate = Arc::new(Semaphore::new(0));
        let Fixture {
            client, lifecycle, ..
        } = fixture_with(4, |lifecycle| lifecycle.gate = Some(Arc::clone(&gate)));
        let mut controller = TestController::start(client);
        let stream = controller.stream().await;
        stream.place(&[1], &[]);
        settle().await;
        stream.fail();

        let mut stream = controller.stream().await;
        assert_eq!(stream.heartbeat().await.taking_bundles, [1]);
        stream.place_as(0, &[2], &[1]);
        settle().await;
        assert!(stream.left());

        gate.add_permits(1);
        let mut stream = controller.stream().await;
        let (outcomes, heartbeat) = stream.outcomes(1).await;
        assert_eq!(outcomes, all_serve([1]));
        assert_eq!(heartbeat.serving_bundles, [1]);
        assert_eq!(lifecycle.take_calls.load(Ordering::Acquire), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn desired_placement_acquires_and_relinquishes_with_identity_and_endpoint() {
        let Fixture { client, store, .. } = fixture(4);
        let node_id = client.config.node_id.to_string();
        let mut controller = TestController::start(client);
        let mut stream = controller.stream().await;

        stream.place(&[1], &[]);
        let (outcomes, heartbeat) = stream.outcomes(1).await;
        assert_eq!(outcomes, all_serve([1]));
        assert_eq!(heartbeat.owned_bundles, vec![1]);
        assert_eq!(heartbeat.serving_bundles, vec![1]);
        let leases = store.list_bundle_leases().await.unwrap();
        assert!(leases.iter().any(|lease| {
            lease.bundle_id == ShardId(1)
                && lease.owner_node_id.as_deref() == Some(node_id.as_str())
                && lease.node_endpoint.as_deref() == Some("127.0.0.1:7233")
        }));

        stream.place(&[], &[1]);
        settle().await;
        let leases = store.list_bundle_leases().await.unwrap();
        assert!(
            leases
                .iter()
                .any(|lease| { lease.bundle_id == ShardId(1) && lease.is_free() })
        );
    }

    #[tokio::test(start_paused = true)]
    async fn desired_placement_acquires_shards_up_to_the_bound_at_once() {
        let bound = crate::SHARDS_RECOVERED_AT_ONCE.get();
        let shard_count = u32::try_from(bound * 2 + 3).unwrap();
        let Fixture {
            client, lifecycle, ..
        } = fixture(shard_count);
        let mut controller = TestController::start(client);
        let mut stream = controller.stream().await;

        stream.place(&(0..shard_count).rev().collect::<Vec<_>>(), &[]);
        let (mut outcomes, _) = stream.outcomes(shard_count as usize).await;

        outcomes.sort_unstable_by_key(|(shard, _, _)| *shard);
        assert_eq!(outcomes, all_serve(0..shard_count));
        assert_eq!(lifecycle.most_taking.load(Ordering::Acquire), bound);
        let owner = lifecycle
            .shard_owner
            .read()
            .expect("shard_owner lock poisoned");
        for shard in 0..shard_count {
            assert!(owner.is_active(ShardId(shard)), "shard {shard} is active");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_shard_named_twice_in_one_directive_is_acquired_once() {
        let Fixture {
            client, lifecycle, ..
        } = fixture(4);
        let mut controller = TestController::start(client);
        let mut stream = controller.stream().await;

        stream.place(&[2, 1, 2], &[]);
        let (mut outcomes, heartbeat) = stream.outcomes(2).await;
        outcomes.sort_unstable_by_key(|(shard, _, _)| *shard);

        assert_eq!(outcomes, all_serve([1, 2]));
        assert_eq!(heartbeat.serving_bundles, vec![1, 2]);
        settle().await;
        assert_eq!(lifecycle.take_calls.load(Ordering::Acquire), 2);
    }

    /// Ends that happen together share a heartbeat, and the next one doesn't
    /// repeat them.
    #[tokio::test(start_paused = true)]
    async fn outcomes_are_reported_at_once_and_once() {
        let Fixture { client, .. } = fixture(4);
        let mut controller = TestController::start(client);
        let mut stream = controller.stream().await;
        stream.heartbeat().await;
        let asked = tokio::time::Instant::now();

        stream.place(&[0, 1, 2, 3], &[]);
        let (mut outcomes, heartbeat) = stream.outcomes(4).await;
        // Takes that go side by side end in any order.
        outcomes.sort_unstable_by_key(|(shard, _, _)| *shard);
        assert_eq!(outcomes, all_serve(0..4));
        assert_eq!(asked.elapsed(), StdDuration::ZERO);
        assert_eq!(
            heartbeat.last_take,
            EnumValue::Known(pb::LastTake::LAST_TAKE_SERVED)
        );

        let next = stream.heartbeat().await;
        assert!(outcomes_of(&next).is_empty());
        assert_eq!(next.serving_bundles, vec![0, 1, 2, 3]);
        assert_eq!(
            next.last_take,
            EnumValue::Known(pb::LastTake::LAST_TAKE_SERVED)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_take_that_panics_is_a_failed_take() {
        let Fixture { client, .. } = fixture_with(4, |lifecycle| {
            lifecycle.panics.insert(ShardId(1));
        });
        let mut controller = TestController::start(client);
        let mut stream = controller.stream().await;

        stream.place(&[1], &[]);
        let (outcomes, heartbeat) = stream.outcomes(1).await;
        assert_eq!(outcomes[0].0, 1);
        assert_eq!(outcomes[0].1, pb::TakeResult::TAKE_RESULT_FAILED);
        assert!(heartbeat.taking_bundles.is_empty());
        assert_eq!(
            heartbeat.last_take,
            EnumValue::Known(pb::LastTake::LAST_TAKE_FAILED)
        );

        stream.place(&[2], &[]);
        let (outcomes, _) = stream.outcomes(1).await;
        assert_eq!(outcomes, all_serve([2]));
    }

    /// The text is cut where a character begins: the byte at the limit is in
    /// the middle of one.
    #[tokio::test(start_paused = true)]
    async fn a_failed_takes_error_is_cut_at_a_character() {
        let Fixture { client, .. } = fixture_with(4, |lifecycle| {
            lifecycle.failure = Some(format!("x{}", "\u{e9}".repeat(1_000)));
        });
        let mut controller = TestController::start(client);
        let mut stream = controller.stream().await;

        stream.place(&[1], &[]);
        let (outcomes, _) = stream.outcomes(1).await;
        assert_eq!(outcomes[0].2, format!("x{}", "\u{e9}".repeat(511)));
        assert_eq!(outcomes[0].2.len(), 1_023);
    }

    #[tokio::test(start_paused = true)]
    async fn a_budget_directive_changes_nothing_and_a_drain_directive_drains() {
        let Fixture { client, .. } = fixture(4);
        let drain = Arc::clone(&client.drain);
        let mut controller = TestController::start(client);
        let mut stream = controller.stream().await;
        let before = stream.heartbeat().await;

        stream.direct(budget_directive(10.0, 20, 3, Some(60)));
        assert_eq!(stream.heartbeat().await, before);
        assert_eq!(drain.state(), RuntimeDrainState::Active);

        stream.drain();
        stream
            .drain_state(pb::NodeDrainState::NODE_DRAIN_STATE_SAFE_TO_TERMINATE)
            .await;
        assert_eq!(drain.state(), RuntimeDrainState::SafeToTerminate);
    }

    #[tokio::test(start_paused = true)]
    async fn drain_directive_relinquishes_owned_bundles_and_reports_safe() {
        let Fixture {
            client,
            store,
            lifecycle,
            ..
        } = fixture(4);
        let drain = Arc::clone(&client.drain);
        let mut controller = TestController::start(client);
        let mut stream = controller.stream().await;
        stream.place(&[1, 2], &[]);
        stream.outcomes(2).await;

        let asked = tokio::time::Instant::now();
        stream.drain();
        let begun = stream.heartbeat().await;
        assert_eq!(
            begun.drain_state,
            EnumValue::Known(pb::NodeDrainState::NODE_DRAIN_STATE_DRAINING)
        );
        let safe = stream.heartbeat().await;
        assert_eq!(
            safe.drain_state,
            EnumValue::Known(pb::NodeDrainState::NODE_DRAIN_STATE_SAFE_TO_TERMINATE)
        );
        assert_eq!(asked.elapsed(), StdDuration::ZERO);
        assert_eq!(safe.owned_bundle_count, 0);

        let leases = store.list_bundle_leases().await.unwrap();
        assert_eq!(leases.len(), 2);
        assert!(leases.iter().all(|lease| lease.is_free()));
        assert_eq!(
            lifecycle
                .shard_owner
                .read()
                .expect("shard_owner lock poisoned")
                .owned_shards()
                .count(),
            0
        );
        assert_eq!(drain.state(), RuntimeDrainState::SafeToTerminate);
    }

    /// Controllers repeat the directive until the node has gone.
    #[tokio::test(start_paused = true)]
    async fn a_repeated_drain_directive_leaves_a_safe_node_safe() {
        let Fixture {
            client, lifecycle, ..
        } = fixture(4);
        let drain = Arc::clone(&client.drain);
        let mut controller = TestController::start(client);
        let mut stream = controller.stream().await;
        stream.drain();
        stream
            .drain_state(pb::NodeDrainState::NODE_DRAIN_STATE_SAFE_TO_TERMINATE)
            .await;

        // Work that comes after the verdict doesn't count, and a drain that
        // began again would count it.
        lifecycle.inflight_transitions.store(1, Ordering::Release);
        stream.drain();
        settle().await;
        assert_eq!(drain.state(), RuntimeDrainState::SafeToTerminate);
        assert_eq!(
            stream.heartbeat().await.drain_state,
            EnumValue::Known(pb::NodeDrainState::NODE_DRAIN_STATE_SAFE_TO_TERMINATE)
        );
    }

    #[test]
    fn heartbeat_reports_owned_bundles_and_drain_state() {
        let Fixture { client, .. } = fixture(4);
        client
            .shard_owner
            .write()
            .expect("shard_owner lock poisoned")
            .record_acquired(ShardId(2), ShardEpoch(7));
        client.drain.mark_safe_to_terminate();

        let heartbeat = client.heartbeat_message(&no_takes(&client));

        assert_eq!(heartbeat.owned_bundle_count, 1);
        assert_eq!(heartbeat.owned_bundles, vec![2]);
        assert!(
            heartbeat.serving_bundles.is_empty(),
            "a shard that is recovering doesn't serve"
        );
        assert_eq!(
            heartbeat.last_take,
            EnumValue::Known(pb::LastTake::LAST_TAKE_NONE)
        );
        assert_eq!(
            heartbeat.drain_state,
            EnumValue::Known(pb::NodeDrainState::NODE_DRAIN_STATE_SAFE_TO_TERMINATE)
        );
    }

    #[test]
    fn heartbeat_inputs_preserve_connection_headroom_and_lane_pressure_fields() {
        let mut owner = ShardOwner::new(4);
        owner.record_acquired(ShardId(2), ShardEpoch(7));
        let inputs = HeartbeatInputs::from_runtime_components(
            &owner,
            RuntimeDrainState::Draining,
            &[],
            12,
            0.75,
            3,
        );

        assert_eq!(inputs.owned_bundles, vec![ShardId(2)]);
        assert!(inputs.serving_bundles.is_empty());
        assert_eq!(inputs.available_connections, 12);
        assert_eq!(inputs.connection_rate_headroom, 0.75);
        assert_eq!(inputs.drain_state, RuntimeDrainState::Draining);
        assert_eq!(inputs.pending_wft_replies, 3);
        assert!(inputs.lane_pressures.is_empty());
    }

    #[test]
    fn heartbeat_reports_the_reservoir_headroom() {
        let Fixture {
            client, headroom, ..
        } = fixture(4);
        headroom.available.store(12, Ordering::Release);

        let heartbeat = client.heartbeat_message(&no_takes(&client));

        assert_eq!(heartbeat.available_connections, 12);
        assert_eq!(heartbeat.connection_rate_headroom, 0.0);
    }

    #[tokio::test(start_paused = true)]
    async fn drain_stays_draining_until_in_flight_work_clears() {
        const DRAINING: EnumValue<pb::NodeDrainState> =
            EnumValue::Known(pb::NodeDrainState::NODE_DRAIN_STATE_DRAINING);
        let Fixture {
            client, lifecycle, ..
        } = fixture(4);
        let drain = Arc::clone(&client.drain);
        lifecycle.pending_wft_replies.store(1, Ordering::Release);
        let mut controller = TestController::start(client);
        let mut stream = controller.stream().await;
        stream.heartbeat().await;

        stream.drain();
        assert_eq!(stream.heartbeat().await.drain_state, DRAINING);
        assert_eq!(drain.state(), RuntimeDrainState::Draining);
        assert_eq!(stream.heartbeat().await.drain_state, DRAINING);

        lifecycle.pending_wft_replies.store(0, Ordering::Release);
        lifecycle.inflight_transitions.store(2, Ordering::Release);
        assert_eq!(stream.heartbeat().await.drain_state, DRAINING);

        lifecycle.inflight_transitions.store(0, Ordering::Release);
        assert_eq!(
            stream.heartbeat().await.drain_state,
            EnumValue::Known(pb::NodeDrainState::NODE_DRAIN_STATE_SAFE_TO_TERMINATE)
        );
        assert_eq!(drain.state(), RuntimeDrainState::SafeToTerminate);
    }

    #[tokio::test(start_paused = true)]
    async fn heartbeats_come_every_five_seconds_at_least() {
        for (setting, apart) in [(20, 5), (5, 5), (1, 1)] {
            let Fixture { mut client, .. } = fixture(4);
            client.config.heartbeat_interval = StdDuration::from_secs(setting);
            let mut controller = TestController::start(client);
            let mut stream = controller.stream().await;
            // The first follows the registration, not the clock.
            stream.heartbeat().await;
            stream.heartbeat().await;
            for _ in 0..3 {
                let last = tokio::time::Instant::now();
                stream.heartbeat().await;
                assert_eq!(
                    last.elapsed(),
                    StdDuration::from_secs(apart),
                    "with the setting at {setting} seconds"
                );
            }
        }
    }

    /// The wait before the next stream is the shortest after a stream on which
    /// a directive arrived, and doubles up to its limit while none works. An
    /// end without an error is an end like any other.
    #[tokio::test(start_paused = true)]
    async fn the_client_connects_again_after_every_end_of_a_stream() {
        let Fixture { client, .. } = fixture(4);
        let mut controller = TestController::start(client);
        let mut stream = controller.stream().await;
        // (whether a directive arrives, whether the end has an error, the wait
        // that follows in seconds)
        for (works, breaks, wait) in [
            (false, true, 1),
            (false, false, 2),
            (false, true, 4),
            (true, false, 1),
            (false, false, 2),
            (true, true, 1),
            (false, true, 2),
            (false, true, 4),
            (false, true, 8),
            (false, true, 16),
            (false, true, 30),
            (false, false, 30),
            (true, false, 1),
        ] {
            stream.heartbeat().await;
            if works {
                stream.place(&[], &[]);
                settle().await;
            }
            let ended_at = tokio::time::Instant::now();
            if breaks {
                stream.fail();
            } else {
                drop(stream);
            }
            stream = controller.stream().await;
            assert_eq!(
                stream.opened_at - ended_at,
                StdDuration::from_secs(wait),
                "the wait after a stream that worked: {works}"
            );
        }
        assert!(!controller.run.is_finished());
    }

    /// Where a node is with its controller when it is told to stop.
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Stopped {
        OnAStream,
        BetweenTwo,
        BeforeAnAnswer,
    }

    /// A node that is told to stop gives everything up, with or without a
    /// stream, and only then lets its process end.
    #[tokio::test(start_paused = true)]
    async fn a_stop_gives_up_every_shard_before_run_returns() {
        for stopped in [
            Stopped::OnAStream,
            Stopped::BetweenTwo,
            Stopped::BeforeAnAnswer,
        ] {
            let Fixture { client, store, .. } = fixture(4);
            let mut controller = TestController::start_asked(client);
            controller.question().await.answer(DATA_VERSION.0);
            let mut stream = controller.stream().await;
            stream.place(&[0, 1, 2], &[]);
            stream.outcomes(3).await;
            let mut unanswered = None;
            let asked = if stopped == Stopped::OnAStream {
                controller.stop.cancel();
                let last = stream
                    .drain_state(pb::NodeDrainState::NODE_DRAIN_STATE_SAFE_TO_TERMINATE)
                    .await;
                assert_eq!(last.owned_bundle_count, 0);
                Instant::now()
            } else {
                drop(stream);
                if stopped == Stopped::BeforeAnAnswer {
                    unanswered = Some(controller.question().await);
                }
                settle().await;
                controller.stop.cancel();
                Instant::now()
            };
            assert_eq!(controller.run.await.unwrap(), MembershipEnd::GaveUp);
            assert_eq!(asked.elapsed(), StdDuration::ZERO, "{stopped:?}");
            drop(unanswered);
            let leases = store.list_bundle_leases().await.unwrap();
            assert_eq!(leases.len(), 3);
            assert!(leases.iter().all(|lease| lease.is_free()));
        }
    }

    /// The hard way out doesn't wait, whatever the node holds.
    #[tokio::test(start_paused = true)]
    async fn a_shutdown_ends_the_client_at_once() {
        let Fixture { client, store, .. } = fixture(4);
        let mut controller = TestController::start(client);
        let mut stream = controller.stream().await;
        stream.place(&[0], &[]);
        stream.outcomes(1).await;
        let asked = tokio::time::Instant::now();
        controller.shutdown.cancel();
        assert_eq!(controller.run.await.unwrap(), MembershipEnd::CutOff);
        assert_eq!(asked.elapsed(), StdDuration::ZERO);
        // It gives up nothing first; that is what a stop is for.
        assert!(!store.list_bundle_leases().await.unwrap()[0].is_free());
    }

    /// The system calls that connect and accept succeed against a controller
    /// that does nothing more, so only the ping can tell that it is dead.
    #[tokio::test(start_paused = true)]
    async fn a_controller_that_answers_no_ping_is_dialed_again() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let Fixture { mut client, .. } = fixture(4);
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        client.config.reconnect_base_delay = StdDuration::from_millis(1);
        client.connector = Arc::new(Dialer {
            endpoint,
            connection: None,
        });
        let shutdown = CancellationToken::new();
        let run = tokio::spawn(client.run(shutdown.clone()));

        let (first, _) = listener.accept().await.unwrap();
        let second = tokio::time::timeout(StdDuration::from_secs(30), listener.accept()).await;
        assert!(second.is_ok(), "the client gave the first connection up");
        drop(first);
        shutdown.cancel();
        run.await.unwrap();
    }

    fn budget_directive(
        rate_per_second: f64,
        capacity: u64,
        max_reservoir_size: u32,
        valid_until: Option<i64>,
    ) -> pb::ControllerDirective {
        pb::ControllerDirective {
            directive: Some(controller_directive::Directive::ConnectionBudget(
                pb::ConnectionBudgetDirective {
                    rate_per_second,
                    capacity,
                    max_reservoir_size,
                    valid_until: valid_until
                        .map(|seconds| buffa_types::google::protobuf::Timestamp {
                            seconds,
                            nanos: 0,
                            ..Default::default()
                        })
                        .into(),
                    ..Default::default()
                }
                .into(),
            )),
            ..Default::default()
        }
    }

    #[derive(Clone, Debug)]
    struct Budget {
        rate_per_second: f64,
        capacity: u64,
        max_reservoir_size: u32,
        /// When the share expires, which may be long past.
        valid_until: Option<i64>,
    }

    fn budget() -> impl Strategy<Value = Budget> {
        (
            0.0f64..10_000.0,
            any::<u64>(),
            any::<u32>(),
            proptest::option::of(0i64..4_000_000_000),
        )
            .prop_map(
                |(rate_per_second, capacity, max_reservoir_size, valid_until)| Budget {
                    rate_per_second,
                    capacity,
                    max_reservoir_size,
                    valid_until,
                },
            )
    }

    /// One try of a node to join a controller. Each of its calls reaches one of
    /// several controllers behind the same address, whichever it is.
    #[derive(Clone, Debug)]
    struct Attempt {
        question: Asked,
        /// The controller that the stream reaches, if one is opened.
        stream: Index,
        sent: Vec<Sent>,
        /// Whether the stream ends with an error.
        breaks: bool,
    }

    #[derive(Clone, Debug)]
    enum Asked {
        Controller(Index),
        /// The connection breaks before the answer.
        Broken,
        /// The answer never comes.
        Silent,
    }

    #[derive(Clone, Debug)]
    enum Sent {
        Place {
            offer: Vec<u32>,
            relinquish: Vec<u32>,
        },
        /// Nothing, for this many seconds.
        Silence(u64),
    }

    fn sent() -> impl Strategy<Value = Sent> {
        // Each shard is offered, asked back or left out.
        let placement = proptest::collection::vec(0..3_u8, 6).prop_map(|shards| {
            let named = |wanted| {
                (0..)
                    .zip(&shards)
                    .filter(|(_, named)| **named == wanted)
                    .map(|(shard, _)| shard)
                    .collect()
            };
            Sent::Place {
                offer: named(1),
                relinquish: named(2),
            }
        });
        prop_oneof![
            4 => placement,
            1 => Just(Sent::Place { offer: Vec::new(), relinquish: Vec::new() }),
            1 => (0..20_u64).prop_map(Sent::Silence),
        ]
    }

    fn attempt() -> impl Strategy<Value = Attempt> {
        let asked = prop_oneof![
            8 => any::<Index>().prop_map(Asked::Controller),
            1 => Just(Asked::Broken),
            1 => Just(Asked::Silent),
        ];
        (
            asked,
            any::<Index>(),
            proptest::collection::vec(sent(), 0..5),
            any::<bool>(),
        )
            .prop_map(|(question, stream, sent, breaks)| Attempt {
                question,
                stream,
                sent,
                breaks,
            })
    }

    /// The data version that a controller gives, or `None` for one of 0.9.x.
    fn controller() -> impl Strategy<Value = Option<u32>> {
        let own = DATA_VERSION.0;
        prop_oneof![
            2 => Just(None),
            1 => (0..own).prop_map(Some),
            2 => Just(Some(own)),
            1 => (own + 1..own + 4).prop_map(Some),
        ]
    }

    async fn joins_only_what_can_read_its_data(controllers: &[Option<u32>], attempts: &[Attempt]) {
        let own = DATA_VERSION.0;
        let Fixture {
            client,
            store,
            lifecycle,
            ..
        } = fixture(6);
        let mut node = TestController::start_asked(client);
        let mut serves = BTreeSet::new();
        let mut release = ControllerRelease::Unknown;
        let mut registrations = 0;
        // Questions that are never answered. Dropping one would break it.
        let mut unanswered = Vec::new();
        for attempt in attempts {
            // Panics if the node registers after an answer that was too low.
            let question = node.question().await;
            assert_eq!(known(&node), release);
            let answer = match &attempt.question {
                Asked::Broken => {
                    question.fail(ErrorCode::Unavailable);
                    continue;
                }
                Asked::Silent => {
                    unanswered.push(question);
                    continue;
                }
                Asked::Controller(asked) => *asked.get(controllers),
            };
            match answer {
                Some(data_version) => question.answer(data_version),
                None => question.fail(ErrorCode::Unimplemented),
            }
            if answer.is_none_or(|data_version| data_version < own) {
                release = ControllerRelease::Older;
                continue;
            }
            release = ControllerRelease::Current;
            let (stream, registration) = registered(&mut node).await;
            registrations += 1;
            assert_eq!(registration.data_version, own);
            assert_eq!(registration.stream, registrations);

            let places_as = attempt.stream.get(controllers).unwrap_or_default();
            for sent in &attempt.sent {
                match sent {
                    Sent::Silence(seconds) => pass(StdDuration::from_secs(*seconds)).await,
                    Sent::Place { offer, relinquish } => {
                        stream.place_as(places_as, offer, relinquish);
                        settle().await;
                        if places_as < own {
                            release = ControllerRelease::Older;
                        } else {
                            serves.extend(offer.iter().copied().map(ShardId));
                            serves.retain(|shard| !relinquish.contains(&shard.0));
                        }
                    }
                }
                assert_eq!(stream.left(), release == ControllerRelease::Older);
                assert_eq!(known(&node), release);
                assert_eq!(leased(&store).await, serves);
                let active: BTreeSet<_> = lifecycle
                    .shard_owner
                    .read()
                    .unwrap()
                    .active_shards()
                    .collect();
                assert_eq!(active, serves);
                if stream.left() {
                    break;
                }
            }
            if attempt.breaks {
                stream.fail();
            }
        }
        node.question().await;
        assert_eq!(known(&node), release);
        assert!(!node.run.is_finished());
    }

    proptest::proptest! {
        #![proptest_config(ProptestConfig::with_cases(200))]

        // Feature: online-upgrades, Property 9: A new node takes nothing from an older controller
        #[test]
        fn a_new_node_takes_nothing_from_an_older_controller(
            controllers in proptest::collection::vec(controller(), 1..4),
            attempts in proptest::collection::vec(attempt(), 1..12),
        ) {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .start_paused(true)
                .build()
                .unwrap();
            runtime.block_on(joins_only_what_can_read_its_data(&controllers, &attempts));
        }
    }

    proptest::proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        // Feature: dsql-healthy-connections, Property 2: Directives have no effect
        #[test]
        fn directives_have_no_effect(
            available in 0usize..10_000,
            budgets in proptest::collection::vec(budget(), 1..40),
        ) {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .start_paused(true)
                .build()
                .unwrap();
            runtime.block_on(async {
                let Fixture { client, store, headroom, .. } = fixture(4);
                headroom.available.store(available, Ordering::Release);
                let drain = Arc::clone(&client.drain);
                let mut controller = TestController::start(client);
                let mut stream = controller.stream().await;
                let with_none = stream.heartbeat().await;
                for budget in budgets {
                    stream.direct(budget_directive(
                        budget.rate_per_second,
                        budget.capacity,
                        budget.max_reservoir_size,
                        budget.valid_until,
                    ));
                    settle().await;
                    // The heartbeat carries everything the node reports of its
                    // connections, shards and drain; none of it moves.
                    assert_eq!(stream.heartbeat().await, with_none);
                    assert_eq!(drain.state(), RuntimeDrainState::Active);
                }
                let leases = store.list_bundle_leases().await.unwrap();
                assert!(leases.iter().all(|lease| lease.is_free()));
                // The stream is still the first one.
                pass(StdDuration::from_secs(60)).await;
                assert!(!controller.run.is_finished());
            });
        }
    }
}
