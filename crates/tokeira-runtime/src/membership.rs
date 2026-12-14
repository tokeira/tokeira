//! Runtime side of the placement-controller membership stream.
//!
//! Owns the runtime node's relationship with the placement controller: it
//! registers the node, sends periodic heartbeats describing owned bundles and
//! lane pressure, and applies the directives the controller streams back
//! (desired placement, drain, routing). This is the runtime's
//! only voice in cluster membership — the controller decides placement, this
//! client enacts it locally.
//!
//! Uses connect-rust for the bidirectional streaming RPC. The stream is a single
//! handle (no split/clone), so registration, heartbeat ticks, and inbound
//! directives are all multiplexed through one `tokio::select!` loop in
//! `MembershipClient::run_once`.
//!
//! Invariants this client upholds:
//! - **The controller owns placement; bundle ownership is lease-gated.** Acquiring
//!   or relinquishing a bundle is delegated to one runtime lifecycle unit: local
//!   [`ShardOwner`] state is only made active after the lease store confirms the
//!   acquire and durable recovery completes.
//! - **A connection budget directive changes nothing.** How many DSQL
//!   connections a node holds is decided by the fleet's connection ledger and
//!   the node's process limits, not by the controller. A controller of an
//!   earlier version may still send the directive; it is logged at debug level
//!   and dropped, so mixed versions keep working.
//! - **Reconnect backs off exponentially** between `reconnect_base_delay` and
//!   `reconnect_max_delay` so a flapping controller does not amplify into a
//!   reconnect storm.

use std::{
    sync::{Arc, RwLock},
    time::Duration as StdDuration,
};

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokeira_proto::connect::tokeira::internal::controller::v1::{
    self as pb, LanePressure, PlacementControllerClient, RuntimeHeartbeat,
    RuntimeMembershipRequest, RuntimeRegistration, controller_directive,
    runtime_membership_request,
};
use tokeira_types::{IncarnationId, NodeEndpoint, ShardEpoch, ShardId};
use tokio_util::sync::CancellationToken;

use crate::{LaneHandle, RuntimeDrain, RuntimeDrainState, ShardOwner};

/// One HTTP/2 connection to the placement controller, opened through a
/// connector the caller supplies instead of a TCP dial.
///
/// Production never builds one: without it, the membership stream and the
/// edge's routing subscription each dial the controller endpoint with a fresh
/// pooled [`connectrpc::client::HttpClient`]. A harness that carries the
/// cluster's traffic over its own network, such as the turmoil simulator in
/// `tools/simulation/turmoil`, builds one with
/// `Http2Connection::lazy_with_connector(..).shared(..)` and hands it in. The
/// calls and messages are the same either way; only the connection underneath
/// differs, and a dialed connection redials through its connector when it
/// breaks rather than through a connection pool.
pub type ControllerConnection = connectrpc::client::SharedHttp2Connection;

/// Runtime-side placement-controller stream configuration.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MembershipConfig {
    /// Controller endpoint the membership stream dials.
    pub controller_endpoint: String,
    /// Interval between outbound heartbeats once the stream is up.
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
/// Implementations must not report acquisition success until the shard is
/// ready for admission. In production that means the durable lease is held,
/// lease renewal is running, recovery has swept durable history, and the local
/// owner state has transitioned from `Sweeping` to `Active`. The client
/// acquires several distinct shards at once, so acquisitions of different
/// shards must not depend on one another.
#[async_trait]
pub trait MembershipShardLifecycle: Send + Sync + std::fmt::Debug {
    /// Acquire and fully activate one controller-assigned shard.
    async fn acquire_shard(&self, shard_id: ShardId) -> Result<ShardEpoch>;

    /// Relinquish one controller-assigned shard and its durable lease.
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
    /// `None` in production: each stream dials the endpoint afresh.
    controller_connection: Option<ControllerConnection>,
}

impl Clone for MembershipClient {
    fn clone(&self) -> Self {
        Self {
            config: self.config.clone(),
            shard_lifecycle: Arc::clone(&self.shard_lifecycle),
            shard_owner: Arc::clone(&self.shard_owner),
            drain: Arc::clone(&self.drain),
            headroom: Arc::clone(&self.headroom),
            controller_connection: self.controller_connection.clone(),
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
        Self {
            config,
            shard_lifecycle,
            shard_owner,
            drain,
            headroom,
            controller_connection: None,
        }
    }

    /// Carry the membership stream over `connection` instead of dialing
    /// [`MembershipConfig::controller_endpoint`] over TCP. The endpoint still
    /// names the controller in each request; see [`ControllerConnection`].
    pub fn with_controller_connection(mut self, connection: ControllerConnection) -> Self {
        self.controller_connection = Some(connection);
        self
    }

    /// Run the membership stream until `shutdown` fires, reconnecting with
    /// exponential backoff on transient stream failures.
    pub async fn run(self, shutdown: CancellationToken) -> Result<()> {
        let mut backoff = self.config.reconnect_base_delay;
        loop {
            if shutdown.is_cancelled() {
                return Ok(());
            }
            match self.run_once(shutdown.clone()).await {
                Ok(()) => return Ok(()),
                Err(error) => {
                    tracing::warn!(%error, "membership stream disconnected; reconnecting");
                }
            }
            tokio::select! {
                _ = shutdown.cancelled() => return Ok(()),
                _ = tokio::time::sleep(backoff) => {}
            }
            backoff = (backoff * 2).min(self.config.reconnect_max_delay);
        }
    }

    async fn run_once(&self, shutdown: CancellationToken) -> Result<()> {
        let config = connectrpc::client::ClientConfig::new(
            self.config
                .controller_endpoint
                .parse()
                .map_err(|e| anyhow!("invalid controller endpoint: {e}"))?,
        );
        match &self.controller_connection {
            None => {
                let http = connectrpc::client::HttpClient::plaintext();
                self.run_stream(PlacementControllerClient::new(http, config), shutdown)
                    .await
            }
            Some(connection) => {
                self.run_stream(
                    PlacementControllerClient::new(connection.clone(), config),
                    shutdown,
                )
                .await
            }
        }
    }

    async fn run_stream<T>(
        &self,
        client: PlacementControllerClient<T>,
        shutdown: CancellationToken,
    ) -> Result<()>
    where
        T: connectrpc::client::ClientTransport,
        T::ResponseBody: Unpin,
        <T::ResponseBody as connectrpc::http_body::Body>::Error: std::fmt::Display,
    {
        let mut bidi = client
            .runtime_membership()
            .await
            .map_err(|e| anyhow!("runtime_membership stream failed: {e}"))?;

        // Send registration as the first message.
        bidi.send(RuntimeMembershipRequest {
            request: Some(runtime_membership_request::Request::Registration(
                self.registration_message().into(),
            )),
            ..Default::default()
        })
        .await
        .map_err(|e| anyhow!("failed to send registration: {e}"))?;

        // Heartbeat ticker — we send heartbeats inline in the select loop
        // because BidiStream is a single handle (no split/clone).
        let mut heartbeat_interval = tokio::time::interval(self.config.heartbeat_interval);
        heartbeat_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            tokio::select! {
                _ = shutdown.cancelled() => return Ok(()),
                _ = heartbeat_interval.tick() => {
                    let msg = RuntimeMembershipRequest {
                        request: Some(runtime_membership_request::Request::Heartbeat(
                            self.heartbeat_message().into(),
                        )),
                        ..Default::default()
                    };
                    bidi.send(msg).await.map_err(|e| anyhow!("heartbeat send failed: {e}"))?;
                }
                directive = bidi.message() => {
                    let Some(directive) = directive.map_err(|e| anyhow!("{e}"))? else {
                        return Ok(());
                    };
                    // Work directly with the zero-copy view — only allocate
                    // when storing data (lease operations need owned strings).
                    self.handle_directive_view(directive.view()).await?;
                }
            }
        }
    }

    /// Build the registration message sent as the first frame on a new stream,
    /// announcing this node's identity, endpoint, zone, and build to the
    /// controller.
    pub fn registration_message(&self) -> RuntimeRegistration {
        RuntimeRegistration {
            node_id: self.config.node_id.to_string(),
            host: self.config.node_endpoint.host.clone(),
            port: u32::from(self.config.node_endpoint.port),
            zone: self.config.zone.clone().unwrap_or_default(),
            version: self.config.version.clone(),
            build_id: self.config.build_id.clone(),
            ..Default::default()
        }
    }

    /// Build the next heartbeat from live runtime load and re-evaluate drain
    /// progress against it.
    ///
    /// Drain progress is re-checked on every heartbeat, not only when the
    /// drain directive arrives, so a node whose queued commands or outstanding
    /// workflow tasks finish after relinquishment still reaches
    /// `SafeToTerminate` on a later heartbeat instead of reporting `Draining`
    /// until it is killed.
    pub fn heartbeat_message(&self) -> RuntimeHeartbeat {
        let mut inputs = self.load_snapshot();
        self.record_drain_progress(&inputs);
        inputs.drain_state = self.drain.state();
        self.heartbeat_message_with_inputs(inputs)
    }

    fn load_snapshot(&self) -> HeartbeatInputs {
        self.shard_lifecycle.heartbeat_inputs(
            self.headroom.available_connections(),
            // There is no per-node creation-rate limiter to measure: the
            // distributed reservoir draws tokens from the cluster-shared
            // DynamoDB bucket, so a node cannot know its own share of the
            // rate. Reported as no headroom rather than a fabricated fraction.
            0.0,
        )
    }

    fn record_drain_progress(&self, inputs: &HeartbeatInputs) {
        self.drain.record_progress(
            inputs.owned_bundles.len(),
            usize::try_from(inputs.runnable_transitions).unwrap_or(usize::MAX),
            usize::try_from(inputs.pending_wft_replies).unwrap_or(usize::MAX),
        );
    }

    /// Build a heartbeat from explicitly supplied [`HeartbeatInputs`]. Separated
    /// from input collection so callers (and tests) can report richer pressure
    /// metrics without re-reading shared state.
    pub fn heartbeat_message_with_inputs(&self, inputs: HeartbeatInputs) -> RuntimeHeartbeat {
        use buffa::EnumValue;
        let drain_state = match inputs.drain_state {
            RuntimeDrainState::Active => {
                EnumValue::Known(pb::NodeDrainState::NODE_DRAIN_STATE_ACTIVE)
            }
            RuntimeDrainState::Draining => {
                EnumValue::Known(pb::NodeDrainState::NODE_DRAIN_STATE_DRAINING)
            }
            RuntimeDrainState::SafeToTerminate => {
                EnumValue::Known(pb::NodeDrainState::NODE_DRAIN_STATE_SAFE_TO_TERMINATE)
            }
        };
        RuntimeHeartbeat {
            owned_bundle_count: inputs.owned_bundles.len() as u32,
            owned_bundles: inputs.owned_bundles.into_iter().map(|id| id.0).collect(),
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
}

/// Snapshot of runtime load reported in a single heartbeat.
///
/// Decouples heartbeat *content* from how it is gathered, so the basic path
/// (owned bundles + drain state) and the rich path (lane pressure, connection
/// headroom) can both produce a heartbeat without the client re-reading shared
/// state inline.
#[derive(Clone, Debug, PartialEq)]
pub struct HeartbeatInputs {
    /// Bundles this node currently owns.
    pub owned_bundles: Vec<ShardId>,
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
        let owned_bundles = owner.owned_shards().collect::<Vec<_>>();
        Self {
            owned_bundles,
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
            owned_bundles: owner.owned_shards().collect(),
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

impl MembershipClient {
    /// Handle a controller directive from the zero-copy view.
    /// Only allocates when storing data (lease owner strings for DSQL operations).
    pub async fn handle_directive_view(
        &self,
        directive: &pb::ControllerDirectiveView<'_>,
    ) -> Result<()> {
        use tokeira_proto::connect::tokeira::internal::controller::v1::__buffa::view::oneof::controller_directive::Directive;

        match &directive.directive {
            Some(Directive::DesiredPlacement(desired)) => {
                self.apply_desired_placement(
                    desired.acquire_bundles.iter().copied(),
                    desired.relinquish_bundles.iter().copied(),
                )
                .await
            }
            Some(Directive::ConnectionBudget(_)) => {
                ignore_connection_budget();
                Ok(())
            }
            Some(Directive::Drain(_)) => self.apply_drain().await,
            Some(Directive::RoutingUpdate(_)) | None => Ok(()),
        }
    }

    /// Handle a controller directive (buffa-generated owned type).
    /// Used by tests that construct directives directly.
    pub async fn handle_directive(&self, directive: pb::ControllerDirective) -> Result<()> {
        match directive.directive {
            Some(controller_directive::Directive::DesiredPlacement(desired)) => {
                self.apply_desired_placement(
                    desired.acquire_bundles.iter().copied(),
                    desired.relinquish_bundles.iter().copied(),
                )
                .await
            }
            Some(controller_directive::Directive::ConnectionBudget(_)) => {
                ignore_connection_budget();
                Ok(())
            }
            Some(controller_directive::Directive::Drain(_)) => self.apply_drain().await,
            Some(controller_directive::Directive::RoutingUpdate(_)) | None => Ok(()),
        }
    }

    /// Acquire the directive's shards, up to
    /// [`SHARDS_RECOVERED_AT_ONCE`](crate::SHARDS_RECOVERED_AT_ONCE) at once,
    /// then relinquish its others one by one.
    ///
    /// Each acquisition's lease, writer barrier and recovery sweep are its own
    /// shard's, so distinct shards recover together safely, as they do at a
    /// boot without a controller. A shard named twice is acquired once: a
    /// second acquisition of a shard still recovering would cancel the first
    /// (`ShardOwner::record_acquired`), where one after the other the repeat
    /// found it active and only renewed the lease.
    ///
    /// If an acquisition fails, no further one starts, those going finish and
    /// keep the shards they recover, and the directive fails before
    /// relinquishing anything. The stream then reconnects, and the controller,
    /// whose placement is level-triggered, directs the shards still unowned
    /// again.
    async fn apply_desired_placement(
        &self,
        acquire: impl Iterator<Item = u32> + Send,
        relinquish: impl Iterator<Item = u32> + Send,
    ) -> Result<()> {
        let mut acquire = acquire.collect::<Vec<_>>();
        acquire.sort_unstable();
        acquire.dedup();
        let acquired =
            crate::bounded::run_bounded(acquire, crate::SHARDS_RECOVERED_AT_ONCE, |bundle| {
                self.shard_lifecycle.acquire_shard(ShardId(bundle))
            })
            .await;
        for result in acquired {
            result?;
        }
        for bundle in relinquish {
            self.shard_lifecycle
                .relinquish_shard(ShardId(bundle))
                .await?;
        }
        Ok(())
    }

    /// Enact a controller-initiated drain (Req 8.2): stop admitting new
    /// external work, relinquish every owned bundle through the epoch-checked
    /// lease path, then evaluate whether the node is already safe to terminate.
    ///
    /// Ownership moves before in-flight work finishes. That is safe because
    /// history is authority: a transition still executing for a relinquished
    /// shard is fenced at commit by the epoch check, and the new owner's
    /// recovery sweep rebuilds whatever was not committed. The in-flight
    /// counters therefore refine the report the controller sees (Req 8.2.8);
    /// they carry no safety weight, and the heartbeat keeps re-evaluating them
    /// until they clear.
    async fn apply_drain(&self) -> Result<()> {
        self.drain.begin();
        let mut bundles = self
            .shard_owner
            .read()
            .expect("shard_owner lock poisoned")
            .owned_shards()
            .collect::<Vec<_>>();
        bundles.sort_by_key(|bundle| bundle.0);
        for bundle in bundles {
            self.shard_lifecycle.relinquish_shard(bundle).await?;
        }
        self.record_drain_progress(&self.load_snapshot());
        Ok(())
    }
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
    use std::sync::atomic::{AtomicUsize, Ordering};

    use buffa::{Message, view::MessageView};
    use time::OffsetDateTime;
    use tokeira_storage::{InMemoryStore, LeaseOutcome, LeaseRepository};

    use super::*;

    #[derive(Debug, Default)]
    struct FixedHeadroom {
        available: AtomicUsize,
    }

    impl ConnectionHeadroom for FixedHeadroom {
        fn available_connections(&self) -> u32 {
            self.available.load(Ordering::Acquire) as u32
        }
    }

    #[derive(Debug)]
    struct TestShardLifecycle {
        store: Arc<InMemoryStore>,
        shard_owner: Arc<RwLock<ShardOwner>>,
        owner_identity: String,
        node_endpoint: String,
        inflight_transitions: AtomicUsize,
        pending_wft_replies: AtomicUsize,
        acquire_calls: AtomicUsize,
        acquiring: AtomicUsize,
        most_acquiring: AtomicUsize,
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

        async fn acquire_shard(&self, shard_id: ShardId) -> Result<ShardEpoch> {
            self.acquire_calls.fetch_add(1, Ordering::AcqRel);
            let going = self.acquiring.fetch_add(1, Ordering::AcqRel) + 1;
            self.most_acquiring.fetch_max(going, Ordering::AcqRel);
            tokio::task::yield_now().await;
            self.acquiring.fetch_sub(1, Ordering::AcqRel);
            let outcome = self
                .store
                .try_acquire_bundle(
                    shard_id,
                    self.owner_identity.clone(),
                    self.node_endpoint.clone(),
                )
                .await?;
            let epoch = match outcome {
                LeaseOutcome::Acquired { epoch } | LeaseOutcome::Renewed { epoch } => epoch,
                LeaseOutcome::Rejected { .. } => return Err(anyhow!("test lease rejected")),
            };
            let mut owner = self.shard_owner.write().expect("shard_owner lock poisoned");
            let _ = owner.record_acquired(shard_id, epoch);
            owner.mark_active(shard_id);
            Ok(epoch)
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
            let outcome = self
                .store
                .relinquish_bundle(shard_id, self.owner_identity.clone(), epoch)
                .await?;
            if matches!(outcome, LeaseOutcome::Acquired { .. }) {
                let mut owner = self.shard_owner.write().expect("shard_owner lock poisoned");
                owner.mark_draining(shard_id);
                owner.remove(shard_id);
            }
            Ok(())
        }
    }

    fn config() -> MembershipConfig {
        MembershipConfig {
            controller_endpoint: "http://127.0.0.1:7240".to_owned(),
            heartbeat_interval: StdDuration::from_millis(50),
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

    fn client(store: Arc<InMemoryStore>, headroom: Arc<FixedHeadroom>) -> MembershipClient {
        client_with_lifecycle(store, headroom).0
    }

    fn client_with_lifecycle(
        store: Arc<InMemoryStore>,
        headroom: Arc<FixedHeadroom>,
    ) -> (MembershipClient, Arc<TestShardLifecycle>) {
        client_with_shards(store, headroom, 4)
    }

    fn client_with_shards(
        store: Arc<InMemoryStore>,
        headroom: Arc<FixedHeadroom>,
        shard_count: u32,
    ) -> (MembershipClient, Arc<TestShardLifecycle>) {
        let config = config();
        let shard_owner = Arc::new(RwLock::new(ShardOwner::new(shard_count)));
        let shard_lifecycle = Arc::new(TestShardLifecycle {
            store,
            shard_owner: Arc::clone(&shard_owner),
            owner_identity: config.owner_identity(),
            node_endpoint: config.node_endpoint.as_authority(),
            inflight_transitions: AtomicUsize::new(0),
            pending_wft_replies: AtomicUsize::new(0),
            acquire_calls: AtomicUsize::new(0),
            acquiring: AtomicUsize::new(0),
            most_acquiring: AtomicUsize::new(0),
        });
        let client = MembershipClient::new(
            config,
            Arc::clone(&shard_lifecycle) as Arc<dyn MembershipShardLifecycle>,
            shard_owner,
            Arc::new(RuntimeDrain::default()),
            headroom,
        );
        (client, shard_lifecycle)
    }

    #[test]
    fn registration_message_includes_runtime_identity() {
        let store = Arc::new(InMemoryStore::default());
        let headroom = Arc::new(FixedHeadroom::default());
        let client = client(store, headroom);
        let registration = client.registration_message();

        assert_eq!(registration.node_id, client.config.node_id.to_string());
        assert_eq!(registration.host, "127.0.0.1");
        assert_eq!(registration.port, 7233);
        assert_eq!(registration.zone, "z1");
        assert_eq!(registration.version, "test-version");
        assert_eq!(registration.build_id, "test-build");
    }

    #[tokio::test]
    async fn desired_placement_acquires_and_relinquishes_with_identity_and_endpoint() {
        let store = Arc::new(InMemoryStore::default());
        let headroom = Arc::new(FixedHeadroom::default());
        let client = client(Arc::clone(&store), headroom);
        client
            .handle_directive(pb::ControllerDirective {
                directive: Some(controller_directive::Directive::DesiredPlacement(
                    pb::DesiredPlacementDirective {
                        acquire_bundles: vec![1],
                        relinquish_bundles: Vec::new(),
                        ..Default::default()
                    }
                    .into(),
                )),
                ..Default::default()
            })
            .await
            .unwrap();
        let leases = store.list_bundle_leases().await.unwrap();
        assert!(leases.iter().any(|lease| {
            lease.bundle_id == ShardId(1)
                && lease.owner_node_id.as_deref()
                    == Some(client.config.node_id.to_string().as_str())
                && lease.node_endpoint.as_deref() == Some("127.0.0.1:7233")
        }));

        client
            .handle_directive(pb::ControllerDirective {
                directive: Some(controller_directive::Directive::DesiredPlacement(
                    pb::DesiredPlacementDirective {
                        acquire_bundles: Vec::new(),
                        relinquish_bundles: vec![1],
                        ..Default::default()
                    }
                    .into(),
                )),
                ..Default::default()
            })
            .await
            .unwrap();
        let leases = store.list_bundle_leases().await.unwrap();
        assert!(
            leases
                .iter()
                .any(|lease| { lease.bundle_id == ShardId(1) && lease.owner_node_id.is_none() })
        );
    }

    fn acquire_directive(acquire_bundles: Vec<u32>) -> pb::ControllerDirective {
        pb::ControllerDirective {
            directive: Some(controller_directive::Directive::DesiredPlacement(
                pb::DesiredPlacementDirective {
                    acquire_bundles,
                    relinquish_bundles: Vec::new(),
                    ..Default::default()
                }
                .into(),
            )),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn desired_placement_acquires_shards_up_to_the_bound_at_once() {
        let store = Arc::new(InMemoryStore::default());
        let headroom = Arc::new(FixedHeadroom::default());
        let bound = crate::SHARDS_RECOVERED_AT_ONCE.get();
        let shard_count = u32::try_from(bound * 2 + 3).unwrap();
        let (client, lifecycle) = client_with_shards(Arc::clone(&store), headroom, shard_count);

        client
            .handle_directive(acquire_directive((0..shard_count).rev().collect()))
            .await
            .unwrap();

        assert_eq!(lifecycle.most_acquiring.load(Ordering::Acquire), bound);
        let owner = client
            .shard_owner
            .read()
            .expect("shard_owner lock poisoned");
        for shard in 0..shard_count {
            assert!(owner.is_active(ShardId(shard)), "shard {shard} is active");
        }
    }

    #[tokio::test]
    async fn a_shard_named_twice_in_one_directive_is_acquired_once() {
        let store = Arc::new(InMemoryStore::default());
        let headroom = Arc::new(FixedHeadroom::default());
        let (client, lifecycle) = client_with_lifecycle(Arc::clone(&store), headroom);

        client
            .handle_directive(acquire_directive(vec![2, 1, 2]))
            .await
            .unwrap();

        assert_eq!(lifecycle.acquire_calls.load(Ordering::Acquire), 2);
        let owner = client
            .shard_owner
            .read()
            .expect("shard_owner lock poisoned");
        assert!(owner.is_active(ShardId(1)));
        assert!(owner.is_active(ShardId(2)));
    }

    #[tokio::test]
    async fn a_budget_directive_changes_nothing_and_a_drain_directive_drains() {
        let store = Arc::new(InMemoryStore::default());
        let headroom = Arc::new(FixedHeadroom::default());
        let client = client(store, headroom);
        let before = client.heartbeat_message();

        let now = OffsetDateTime::now_utc().unix_timestamp();
        client
            .handle_directive(budget_directive(10.0, 20, 3, Some(now + 60)))
            .await
            .unwrap();
        assert_eq!(client.heartbeat_message(), before);
        assert_eq!(client.drain.state(), RuntimeDrainState::Active);

        client
            .handle_directive(pb::ControllerDirective {
                directive: Some(controller_directive::Directive::Drain(
                    pb::DrainDirective::default().into(),
                )),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(client.drain.state(), RuntimeDrainState::SafeToTerminate);
    }

    #[tokio::test]
    async fn drain_directive_relinquishes_owned_bundles_and_reports_safe() {
        let store = Arc::new(InMemoryStore::default());
        let headroom = Arc::new(FixedHeadroom::default());
        let client = client(Arc::clone(&store), headroom);
        client
            .handle_directive(pb::ControllerDirective {
                directive: Some(controller_directive::Directive::DesiredPlacement(
                    pb::DesiredPlacementDirective {
                        acquire_bundles: vec![1, 2],
                        relinquish_bundles: Vec::new(),
                        ..Default::default()
                    }
                    .into(),
                )),
                ..Default::default()
            })
            .await
            .unwrap();

        client
            .handle_directive(pb::ControllerDirective {
                directive: Some(controller_directive::Directive::Drain(
                    pb::DrainDirective::default().into(),
                )),
                ..Default::default()
            })
            .await
            .unwrap();

        let leases = store.list_bundle_leases().await.unwrap();
        assert!(
            leases
                .iter()
                .filter(|lease| lease.bundle_id == ShardId(1) || lease.bundle_id == ShardId(2))
                .all(|lease| lease.owner_node_id.is_none())
        );
        assert_eq!(
            client
                .shard_owner
                .read()
                .expect("shard_owner lock poisoned")
                .owned_shards()
                .count(),
            0
        );
        assert_eq!(client.drain.state(), RuntimeDrainState::SafeToTerminate);
    }

    #[test]
    fn heartbeat_reports_owned_bundles_and_drain_state() {
        let store = Arc::new(InMemoryStore::default());
        let headroom = Arc::new(FixedHeadroom::default());
        let client = client(store, headroom);
        client
            .shard_owner
            .write()
            .expect("shard_owner lock poisoned")
            .record_acquired(ShardId(2), ShardEpoch(7));
        client.drain.mark_safe_to_terminate();

        let heartbeat = client.heartbeat_message();

        assert_eq!(heartbeat.owned_bundle_count, 1);
        assert_eq!(heartbeat.owned_bundles, vec![2]);
        assert_eq!(
            heartbeat.drain_state,
            buffa::EnumValue::Known(pb::NodeDrainState::NODE_DRAIN_STATE_SAFE_TO_TERMINATE)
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
        assert_eq!(inputs.available_connections, 12);
        assert_eq!(inputs.connection_rate_headroom, 0.75);
        assert_eq!(inputs.drain_state, RuntimeDrainState::Draining);
        assert_eq!(inputs.pending_wft_replies, 3);
        assert!(inputs.lane_pressures.is_empty());
    }

    #[test]
    fn heartbeat_reports_the_reservoir_headroom() {
        let store = Arc::new(InMemoryStore::default());
        let headroom = Arc::new(FixedHeadroom::default());
        headroom.available.store(12, Ordering::Release);
        let client = client(store, headroom);

        let heartbeat = client.heartbeat_message();

        assert_eq!(heartbeat.available_connections, 12);
        assert_eq!(heartbeat.connection_rate_headroom, 0.0);
    }

    #[tokio::test]
    async fn drain_stays_draining_until_in_flight_work_clears() {
        let store = Arc::new(InMemoryStore::default());
        let headroom = Arc::new(FixedHeadroom::default());
        let (client, lifecycle) = client_with_lifecycle(store, headroom);
        lifecycle.pending_wft_replies.store(1, Ordering::Release);

        client
            .handle_directive(pb::ControllerDirective {
                directive: Some(controller_directive::Directive::Drain(
                    pb::DrainDirective::default().into(),
                )),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(client.drain.state(), RuntimeDrainState::Draining);
        assert_eq!(
            client.heartbeat_message().drain_state,
            buffa::EnumValue::Known(pb::NodeDrainState::NODE_DRAIN_STATE_DRAINING)
        );

        lifecycle.pending_wft_replies.store(0, Ordering::Release);
        lifecycle.inflight_transitions.store(2, Ordering::Release);
        assert_eq!(
            client.heartbeat_message().drain_state,
            buffa::EnumValue::Known(pb::NodeDrainState::NODE_DRAIN_STATE_DRAINING)
        );

        lifecycle.inflight_transitions.store(0, Ordering::Release);
        assert_eq!(
            client.heartbeat_message().drain_state,
            buffa::EnumValue::Known(pb::NodeDrainState::NODE_DRAIN_STATE_SAFE_TO_TERMINATE)
        );
        assert_eq!(client.drain.state(), RuntimeDrainState::SafeToTerminate);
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
    enum BudgetEvent {
        Directive {
            rate_per_second: f64,
            capacity: u64,
            max_reservoir_size: u32,
            /// Seconds from now; negative is a share already past its expiry.
            valid_for: Option<i64>,
        },
        /// The same directive, as the zero-copy view the stream decodes.
        Viewed {
            capacity: u64,
            max_reservoir_size: u32,
        },
    }

    fn budget_event() -> impl proptest::strategy::Strategy<Value = BudgetEvent> {
        use proptest::prelude::*;
        prop_oneof![
            (
                0.0f64..10_000.0,
                any::<u64>(),
                any::<u32>(),
                proptest::option::of(-3_600i64..3_600)
            )
                .prop_map(
                    |(rate_per_second, capacity, max_reservoir_size, valid_for)| {
                        BudgetEvent::Directive {
                            rate_per_second,
                            capacity,
                            max_reservoir_size,
                            valid_for,
                        }
                    }
                ),
            (any::<u64>(), any::<u32>()).prop_map(|(capacity, max_reservoir_size)| {
                BudgetEvent::Viewed {
                    capacity,
                    max_reservoir_size,
                }
            }),
        ]
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(100))]

        // Feature: dsql-healthy-connections, Property 2: Directives have no effect
        #[test]
        fn directives_have_no_effect(
            available in 0usize..10_000,
            events in proptest::collection::vec(budget_event(), 1..40),
        ) {
            let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
            let store = Arc::new(InMemoryStore::default());
            let headroom = Arc::new(FixedHeadroom::default());
            headroom.available.store(available, Ordering::Release);
            let (client, lifecycle) = client_with_lifecycle(Arc::clone(&store), headroom);
            let with_none = client.heartbeat_message();
            for event in events {
                match event {
                    BudgetEvent::Directive {
                        rate_per_second,
                        capacity,
                        max_reservoir_size,
                        valid_for,
                    } => {
                        let now = OffsetDateTime::now_utc().unix_timestamp();
                        runtime
                            .block_on(client.handle_directive(budget_directive(
                                rate_per_second,
                                capacity,
                                max_reservoir_size,
                                valid_for.map(|seconds| now + seconds),
                            )))
                            .unwrap();
                    }
                    BudgetEvent::Viewed {
                        capacity,
                        max_reservoir_size,
                    } => {
                        let encoded = budget_directive(1.0, capacity, max_reservoir_size, None)
                            .encode_to_vec();
                        let view = pb::ControllerDirectiveView::decode_view(&encoded).unwrap();
                        runtime.block_on(client.handle_directive_view(&view)).unwrap();
                    }
                }
                // The heartbeat carries everything the node reports of its
                // connections, shards and drain; none of it moves.
                proptest::prop_assert_eq!(client.heartbeat_message(), with_none.clone());
                proptest::prop_assert_eq!(client.drain.state(), RuntimeDrainState::Active);
                let owned = lifecycle
                    .shard_owner
                    .read()
                    .expect("shard_owner lock poisoned")
                    .owned_shards()
                    .count();
                proptest::prop_assert_eq!(owned, 0);
            }
            let leases = runtime.block_on(store.list_bundle_leases()).unwrap();
            proptest::prop_assert!(leases.iter().all(|lease| lease.owner_node_id.is_none()));
        }
    }
}
