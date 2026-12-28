//! The membership client of Tokeira 0.9.1, copied so that a test can run it
//! against this release's placement controller.
//!
//! The original is `crates/tokeira-runtime/src/membership.rs` at the tag
//! `v0.9.1`, without its tests:
//!
//! ```text
//! git show v0.9.1:crates/tokeira-runtime/src/membership.rs
//! ```
//!
//! It is a copy, not a model, because what counts is what those nodes do and not
//! what they were meant to do. Don't improve it. Changed are only these places,
//! each because the file wouldn't compile here otherwise:
//!
//! - `RuntimeDrain`, `RuntimeDrainState` and `ShardOwner` come from
//!   `tokeira_runtime` instead of `crate`. Between the two releases the client
//!   sees no difference in them.
//! - `HeartbeatInputs::from_runtime_components` is left out. It reads the
//!   runtime's lanes, which a test can't build.
//! - `heartbeat_message_with_inputs` converts the drain state with `into()`,
//!   which gives the same known value, because this crate doesn't depend on
//!   `buffa`.
//!
//! The messages are this release's. It only added fields to them.

// Copied whole, so parts of it have no caller here, and what was public in its
// crate still says so.
#![allow(dead_code, unreachable_pub)]

use std::{
    sync::{Arc, Mutex, RwLock},
    time::Duration as StdDuration,
};

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use tokeira_proto::connect::tokeira::internal::controller::v1::{
    self as pb, LanePressure, PlacementControllerClient, RuntimeHeartbeat,
    RuntimeMembershipRequest, RuntimeRegistration, controller_directive,
    runtime_membership_request,
};
use tokeira_runtime::{RuntimeDrain, RuntimeDrainState, ShardOwner};
use tokeira_types::{IncarnationId, NodeEndpoint, ShardEpoch, ShardId};
use tokio_util::sync::CancellationToken;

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
/// owner state has transitioned from `Sweeping` to `Active`.
#[async_trait]
pub trait MembershipShardLifecycle: Send + Sync + std::fmt::Debug {
    /// Acquire and fully activate one controller-assigned shard.
    async fn acquire_shard(&self, shard_id: ShardId) -> Result<ShardEpoch>;

    /// Relinquish one controller-assigned shard and its durable lease.
    async fn relinquish_shard(&self, shard_id: ShardId) -> Result<()>;

    /// Snapshot this node's load for one heartbeat. Connection headroom is
    /// supplied by the caller because the connection reservoir is owned
    /// outside the runtime (see [`ConnectionBudgetApplier`]).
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
    budget_applier: Arc<dyn ConnectionBudgetApplier>,
    last_budget_valid_until: Arc<Mutex<Option<BudgetExpiry>>>,
    /// `None` in production: each stream dials the endpoint afresh.
    controller_connection: Option<ControllerConnection>,
}

/// Tracks when the last connection budget directive expires.
#[derive(Clone, Debug)]
struct BudgetExpiry {
    seconds: i64,
    /// Set once the share has been reported stale, so a long outage warns
    /// once per share rather than on every reconnect attempt.
    stale_reported: bool,
}

impl Clone for MembershipClient {
    fn clone(&self) -> Self {
        Self {
            config: self.config.clone(),
            shard_lifecycle: Arc::clone(&self.shard_lifecycle),
            shard_owner: Arc::clone(&self.shard_owner),
            drain: Arc::clone(&self.drain),
            budget_applier: Arc::clone(&self.budget_applier),
            last_budget_valid_until: Arc::clone(&self.last_budget_valid_until),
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
        budget_applier: Arc<dyn ConnectionBudgetApplier>,
    ) -> Self {
        Self {
            config,
            shard_lifecycle,
            shard_owner,
            drain,
            budget_applier,
            last_budget_valid_until: Arc::new(Mutex::new(None)),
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
    ///
    /// A stream drop or a failed reconnect keeps the last applied connection
    /// budget, even past its `valid_until`, and warns once when it goes stale
    /// (see [`report_stale_budget`](Self::report_stale_budget)).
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
                    self.report_stale_budget();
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
            self.budget_applier.available_connections(),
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
        let drain_state = match inputs.drain_state {
            RuntimeDrainState::Active => pb::NodeDrainState::NODE_DRAIN_STATE_ACTIVE.into(),
            RuntimeDrainState::Draining => pb::NodeDrainState::NODE_DRAIN_STATE_DRAINING.into(),
            RuntimeDrainState::SafeToTerminate => {
                pb::NodeDrainState::NODE_DRAIN_STATE_SAFE_TO_TERMINATE.into()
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
            Some(Directive::ConnectionBudget(budget)) => {
                self.apply_connection_budget(
                    budget.rate_per_second,
                    budget.capacity,
                    budget.max_reservoir_size,
                    budget
                        .valid_until
                        .is_set()
                        .then_some(budget.valid_until.seconds),
                )
                .await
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
            Some(controller_directive::Directive::ConnectionBudget(budget)) => {
                self.apply_connection_budget(
                    budget.rate_per_second,
                    budget.capacity,
                    budget.max_reservoir_size,
                    budget
                        .valid_until
                        .is_set()
                        .then_some(budget.valid_until.seconds),
                )
                .await
            }
            Some(controller_directive::Directive::Drain(_)) => self.apply_drain().await,
            Some(controller_directive::Directive::RoutingUpdate(_)) | None => Ok(()),
        }
    }

    async fn apply_desired_placement(
        &self,
        acquire: impl Iterator<Item = u32> + Send,
        relinquish: impl Iterator<Item = u32> + Send,
    ) -> Result<()> {
        for bundle in acquire {
            self.shard_lifecycle.acquire_shard(ShardId(bundle)).await?;
        }
        for bundle in relinquish {
            self.shard_lifecycle
                .relinquish_shard(ShardId(bundle))
                .await?;
        }
        Ok(())
    }

    async fn apply_connection_budget(
        &self,
        rate_per_second: f64,
        capacity: u64,
        max_reservoir_size: u32,
        valid_until_seconds: Option<i64>,
    ) -> Result<()> {
        *self
            .last_budget_valid_until
            .lock()
            .expect("last_budget_valid_until lock poisoned") =
            valid_until_seconds.map(|seconds| BudgetExpiry {
                seconds,
                stale_reported: false,
            });
        self.budget_applier
            .apply_budget(rate_per_second, capacity, max_reservoir_size)
            .await
    }

    /// Warn, once per directive, that the last connection budget share has
    /// passed its `valid_until` without a new directive. Returns whether it
    /// warned.
    ///
    /// The share is kept, not replaced. The controller divided the cluster's
    /// connections among the nodes it budgeted, so shares kept through its
    /// outage sum to no more than that budget; capping each node at one
    /// connection instead would leave the fleet unable to serve until the
    /// controller returns. Nodes that start during the outage run at their
    /// configured target and can push the fleet past the budget, and DSQL
    /// refuses the excess.
    pub fn report_stale_budget(&self) -> bool {
        let mut guard = self
            .last_budget_valid_until
            .lock()
            .expect("last_budget_valid_until lock poisoned");
        let Some(expiry) = guard.as_mut() else {
            return false;
        };
        if expiry.stale_reported || !budget_valid_until_expired(Some(expiry.seconds)) {
            return false;
        }
        expiry.stale_reported = true;
        tracing::warn!(
            valid_until = expiry.seconds,
            "the connection budget share passed its valid_until without a new directive from \
             the placement controller; keeping it until the next directive"
        );
        true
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

    /// Whether the most recently applied connection budget has passed its
    /// `valid_until` deadline.
    ///
    /// Returns `false` when no budget carried an expiry (the budget is open-ended).
    /// An unparseable deadline is treated as expired (`true`) — failing safe by
    /// re-requesting a budget rather than honouring an unreadable one.
    pub fn last_budget_expired(&self) -> bool {
        let guard = self
            .last_budget_valid_until
            .lock()
            .expect("last_budget_valid_until lock poisoned");
        match &*guard {
            None => false,
            Some(expiry) => {
                let Ok(deadline) = OffsetDateTime::from_unix_timestamp(expiry.seconds) else {
                    return true;
                };
                deadline < OffsetDateTime::now_utc()
            }
        }
    }
}

/// Runtime boundary for controller-provided DSQL connection budgets.
///
/// Implemented by whatever component owns the connection reservoir/rate limiter.
/// Keeping it a trait lets `membership` apply budgets without depending on the
/// connection-management internals, and lets tests record applied budgets.
#[async_trait]
pub trait ConnectionBudgetApplier: Send + Sync + std::fmt::Debug {
    /// Apply a controller-issued budget: this node's share of the cluster's
    /// connection rate (`rate_per_second`) and of its connections
    /// (`capacity`), and an absolute ceiling on its reservoir
    /// (`max_reservoir_size`). Async because applying one recomputes the
    /// connection director's class budgets.
    async fn apply_budget(
        &self,
        rate_per_second: f64,
        capacity: u64,
        max_reservoir_size: u32,
    ) -> Result<()>;

    /// Warm connections this node could hand to new work right now, reported
    /// in heartbeats so the controller's aggregate headroom reflects the
    /// reservoirs rather than a placeholder zero.
    fn available_connections(&self) -> u32;
}

/// Whether a `valid_until` Unix-second deadline lies in the past.
///
/// `None` means no expiry was set, so the budget is not expired. A deadline that
/// cannot be represented as a timestamp is treated as expired — fail safe rather
/// than trust an unreadable value. Free-function form for callers that hold only
/// the raw seconds (e.g. directive parsing) rather than a [`MembershipClient`].
pub fn budget_valid_until_expired(valid_until_seconds: Option<i64>) -> bool {
    let Some(seconds) = valid_until_seconds else {
        return false;
    };
    let Ok(deadline) = OffsetDateTime::from_unix_timestamp(seconds) else {
        return true;
    };
    deadline < OffsetDateTime::now_utc()
}
