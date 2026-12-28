//! Live runtime membership state observed by one controller instance.
//!
//! Each runtime holds one membership stream to one controller and heartbeats on
//! it. The controller places bundles only on `Active` nodes. A node leaves
//! `Active` in two ways, and both lead to `Unavailable` through the same grace
//! period:
//! - its stream ends, and the controller starts its grace period at once;
//! - its stream stays open but its heartbeats stop, because its host lost
//!   power, hung or was partitioned without the connection closing. After
//!   [`MISSED_HEARTBEATS_BEFORE_SUSPECT`](crate::MISSED_HEARTBEATS_BEFORE_SUSPECT)
//!   heartbeat intervals of silence the controller suspects it, as if its
//!   stream had dropped.
//!
//! A suspect node is `Unavailable` once it has been silent for the grace
//! interval, and a heartbeat on its stream makes it `Active` again from either
//! state. Membership revokes nothing: a node's bundles stay its own until their
//! leases lapse or it relinquishes them, and the placement loop offers a lapsed
//! bundle to an active node (`crate::placement`).
//!
//! Silence is measured on tokio's clock, which a simulation drives and a test
//! can pause; the controller reads no wall clock for it.

use std::{
    collections::{BTreeSet, HashMap, HashSet},
    sync::Arc,
    time::Duration as StdDuration,
};

use serde::{Deserialize, Serialize};
use tokeira_storage::{LastTake, MoveStage, UpgradeRows};
use tokeira_types::{
    IncarnationId, NodeReachability, ShardId,
    data_version::{DataVersion, own_data_version},
};
use tokio::{sync::mpsc, time::Instant};

use crate::{placement::DesiredPlacementDirective, sightings::Stream};

/// Runtime registration sent as the first membership-stream message.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeRegistration {
    pub(crate) node_id: IncarnationId,
    pub(crate) host: String,
    pub(crate) port: u16,
    pub(crate) zone: Option<String>,
    pub(crate) version: String,
    pub(crate) build_id: String,
    /// What the node's release can read of the store; 0 for one that doesn't
    /// say.
    pub(crate) data_version: DataVersion,
    /// The number of this stream since the node started, from 1; 0 for a node
    /// that doesn't say.
    pub(crate) stream: u64,
}

/// Per-lane pressure metric reported by runtimes.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct LanePressure {
    pub(crate) lane_id: u32,
    pub(crate) runnable_depth: u64,
    pub(crate) active_actors: u64,
    pub(crate) utilization: f32,
}

/// Runtime drain state reported in heartbeats.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum NodeDrainState {
    Active,
    Draining,
    SafeToTerminate,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) enum TakeOutcome {
    Serves(ShardId),
    Refused(ShardId),
    Failed(ShardId, String),
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "LastTake")]
enum LastTakeDef {
    None,
    Served,
    Failed,
}

/// Periodic runtime pressure and ownership report.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RuntimeHeartbeat {
    pub(crate) serving_bundles: Vec<ShardId>,
    pub(crate) taking_bundles: Vec<ShardId>,
    pub(crate) take_outcomes: Vec<TakeOutcome>,
    #[serde(with = "LastTakeDef")]
    pub(crate) last_take: LastTake,
    pub(crate) owned_bundle_count: u32,
    pub(crate) owned_bundles: Vec<ShardId>,
    pub(crate) runnable_transitions: u64,
    pub(crate) active_actor_count: u64,
    pub(crate) backlog_depth: u64,
    pub(crate) available_connections: u32,
    pub(crate) connection_rate_headroom: f32,
    pub(crate) drain_state: NodeDrainState,
    pub(crate) lane_pressures: Vec<LanePressure>,
}

/// Transport-neutral directive queued for one runtime membership stream.
///
/// There is no connection-budget directive: the engine manages its DSQL
/// connections itself, so this controller never sends the wire's
/// `ConnectionBudgetDirective`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ControllerDirective {
    /// The bundles this runtime should acquire or relinquish.
    DesiredPlacement(DesiredPlacementDirective),
    /// Begin the two-phase drain: relinquish every owned bundle and report
    /// progress through heartbeats until `SafeToTerminate`.
    Drain,
}

/// Local stream state for one runtime node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NodeMembershipState {
    Active,
    Draining,
    GracePeriod,
    Unavailable,
}

/// Live node state tracked by a controller instance.
#[derive(Debug)]
pub struct LiveNode {
    pub(crate) node_id: IncarnationId,
    pub registration: RuntimeRegistration,
    pub(crate) stream: Arc<Stream>,
    pub(crate) last_heartbeat: Instant,
    pub(crate) heartbeat: RuntimeHeartbeat,
    pub(crate) membership_state: NodeMembershipState,
    pub(crate) reachability: NodeReachability,
    pub directive_tx: Option<mpsc::Sender<ControllerDirective>>,
    pending_drain: bool,
}

/// Controller-local membership map.
#[derive(Debug, Default)]
pub struct LiveMembership {
    nodes: HashMap<IncarnationId, LiveNode>,
    // A failed sighting lets forget_disconnected prune the node before
    // the two minutes of silence. Keep its contact through that removal.
    pub(crate) last_old_contact: Option<Instant>,
}

/// A node nominated for scale-in retirement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScaleInCandidate {
    pub(crate) node_id: IncarnationId,
    pub(crate) owned_bundle_count: u32,
    pub(crate) runnable_transitions: u64,
    pub(crate) active_actor_count: u64,
    pub(crate) backlog_depth: u64,
}

impl LiveMembership {
    pub(crate) fn register_node(
        &mut self,
        registration: RuntimeRegistration,
        heard: Instant,
        directive_tx: Option<mpsc::Sender<ControllerDirective>>,
    ) -> Arc<Stream> {
        let node_id = registration.node_id;
        if registration.data_version < own_data_version() {
            self.last_old_contact = self.last_old_contact.max(Some(heard));
        }
        let stream = Arc::new(Stream::new(registration.clone(), heard));
        if let Some(previous) = self.nodes.insert(
            node_id,
            LiveNode {
                node_id,
                registration,
                stream: stream.clone(),
                last_heartbeat: heard,
                heartbeat: RuntimeHeartbeat::empty(),
                membership_state: NodeMembershipState::Active,
                reachability: NodeReachability::Healthy,
                directive_tx,
                pending_drain: false,
            },
        ) {
            // Retirement must produce UNAVAILABLE. A clean end would stop
            // 0.9.1's reconnect loop (crates/tokeira-runtime/src/membership.rs:205-224,291-294 @ v0.9.1).
            previous.stream.end();
        }
        stream
    }

    /// Record a heartbeat. A suspect or lost node that heartbeats again is
    /// `Active`: silence can end on a stream that never closed, after a pause
    /// or a healed partition, and nothing else would bring that node back. A
    /// draining node stays draining.
    pub(crate) fn update_heartbeat(
        &mut self,
        node_id: IncarnationId,
        heartbeat: RuntimeHeartbeat,
        stage: MoveStage,
        failing: &BTreeSet<ShardId>,
    ) -> bool {
        if let Some(node) = self.nodes.get_mut(&node_id) {
            node.last_heartbeat = Instant::now();
            if node.registration.data_version < own_data_version() {
                self.last_old_contact = Some(node.last_heartbeat);
            }
            let available = node
                .stream
                .heartbeat(&heartbeat, node.last_heartbeat, stage, failing);
            if heartbeat.drain_state != NodeDrainState::Active {
                node.membership_state = NodeMembershipState::Draining;
            }
            node.heartbeat = heartbeat;
            if matches!(
                node.membership_state,
                NodeMembershipState::GracePeriod | NodeMembershipState::Unavailable
            ) {
                node.membership_state = NodeMembershipState::Active;
            }
            node.reachability = NodeReachability::Healthy;
            return available;
        }
        false
    }

    pub(crate) fn mark_grace_period(&mut self, node_id: IncarnationId) {
        if let Some(node) = self.nodes.get_mut(&node_id) {
            node.membership_state = NodeMembershipState::GracePeriod;
            node.reachability = NodeReachability::Suspect;
        }
    }

    /// Mark a disconnected stream suspect only if it is still the registered
    /// stream for this node incarnation.
    ///
    /// A reconnect replaces the channel in the membership map. Without this
    /// identity check, the old reader task can finish later and incorrectly
    /// demote the healthy replacement stream to `GracePeriod`.
    pub(crate) fn mark_grace_period_for_stream(
        &mut self,
        node_id: IncarnationId,
        directive_tx: &mpsc::Sender<ControllerDirective>,
    ) {
        if let Some(node) = self.nodes.get_mut(&node_id)
            && node
                .directive_tx
                .as_ref()
                .is_some_and(|current| current.same_channel(directive_tx))
        {
            // The response turns a dropped sender into UNAVAILABLE because
            // clean EOF stops 0.9.1 (crates/tokeira-runtime/src/membership.rs:205-224,291-294 @ v0.9.1).
            node.directive_tx = None;
            node.stream.end();
            self.mark_grace_period(node_id);
        }
    }

    pub fn mark_unavailable(&mut self, node_id: IncarnationId) {
        if let Some(node) = self.nodes.get_mut(&node_id) {
            node.membership_state = NodeMembershipState::Unavailable;
            node.reachability = NodeReachability::Unavailable;
        }
    }

    pub(crate) fn mark_draining(&mut self, node_id: IncarnationId) -> bool {
        if let Some(node) = self.nodes.get_mut(&node_id) {
            node.stream.drain();
            node.membership_state = NodeMembershipState::Draining;
            true
        } else {
            false
        }
    }

    pub(crate) fn send_drain(&mut self, id: IncarnationId) {
        if let Some(node) = self.nodes.get_mut(&id)
            && let Some(tx) = &node.directive_tx
        {
            node.pending_drain = tx.try_send(ControllerDirective::Drain).is_err();
        }
    }

    pub(crate) fn retry_drains(&mut self) {
        for node in self.nodes.values_mut().filter(|n| n.pending_drain) {
            if let Some(tx) = &node.directive_tx {
                node.pending_drain = tx.try_send(ControllerDirective::Drain).is_err();
            }
        }
    }

    /// Retire the stream with UNAVAILABLE so a live node reconnects.
    /// A clean end stops 0.9.1 (crates/tokeira-runtime/src/membership.rs:205-224,291-294 @ v0.9.1).
    pub fn remove_node(&mut self, node_id: IncarnationId) -> Option<LiveNode> {
        self.nodes
            .remove(&node_id)
            .inspect(|node| node.stream.end())
    }

    /// Keep the stream number through grace and while its sighting is
    /// visible to registrations. An open stream can still resume even
    /// after both bounds. Drain verdicts outlive membership separately.
    pub(crate) fn forget_disconnected(
        &mut self,
        now: Instant,
        lost_after: StdDuration,
        rows: &UpgradeRows,
    ) {
        let before = self.nodes.len();
        let mut recent = None;
        self.nodes.retain(|id, node| {
            node.directive_tx.is_some()
                || now.saturating_duration_since(node.last_heartbeat) < lost_after
                || recent
                    .get_or_insert_with(|| {
                        crate::plan::placement_sightings(rows)
                            .map(|row| row.node_id)
                            .collect::<HashSet<_>>()
                    })
                    .contains(id)
        });
        if self.nodes.len() != before {
            crate::metrics::set_membership_nodes_total(self.nodes.len());
        }
    }

    pub(crate) fn active_nodes(&self) -> impl Iterator<Item = &LiveNode> {
        self.nodes
            .values()
            .filter(|node| node.membership_state == NodeMembershipState::Active)
    }

    pub(crate) fn nodes(&self) -> impl Iterator<Item = &LiveNode> {
        self.nodes.values()
    }

    pub fn get(&self, node_id: IncarnationId) -> Option<&LiveNode> {
        self.nodes.get(&node_id)
    }

    /// Whether the controller has heard from the node, on whichever of its
    /// streams, within `span` of `now`.
    pub(crate) fn heard_within(
        &self,
        node_id: IncarnationId,
        now: Instant,
        span: StdDuration,
    ) -> bool {
        self.nodes
            .get(&node_id)
            .is_some_and(|node| now.saturating_duration_since(node.last_heartbeat) < span)
    }

    pub(crate) fn directive_sender(
        &self,
        node_id: IncarnationId,
    ) -> Option<mpsc::Sender<ControllerDirective>> {
        self.nodes
            .get(&node_id)
            .and_then(|node| node.directive_tx.clone())
    }

    pub(crate) fn active_node_ids_sorted(&self) -> Vec<IncarnationId> {
        let mut ids = self
            .active_nodes()
            .map(|node| node.node_id)
            .collect::<Vec<_>>();
        ids.sort_by_key(|id| id.0);
        ids
    }

    /// Bring every node's liveness up to `now`: an `Active` node silent for
    /// `suspect_after` enters its grace period, as a node whose stream dropped
    /// does, and a node in its grace period that has been silent for
    /// `lost_after` is `Unavailable`. Both are measured from the node's last
    /// heartbeat, or its registration if it never sent one, so a node whose
    /// grace is shorter than its suspicion passes through both in one call.
    ///
    /// A draining node is left as it is: it is already out of placement, and
    /// its bundles move through its relinquishes or their leases' lapse.
    pub fn expire_silent_nodes(
        &mut self,
        now: Instant,
        suspect_after: StdDuration,
        lost_after: StdDuration,
    ) {
        for node in self.nodes.values_mut() {
            let silent_for = now.saturating_duration_since(node.last_heartbeat);
            if node.membership_state == NodeMembershipState::Active && silent_for >= suspect_after {
                node.membership_state = NodeMembershipState::GracePeriod;
                node.reachability = NodeReachability::Suspect;
            }
            if node.membership_state == NodeMembershipState::GracePeriod && silent_for >= lost_after
            {
                node.membership_state = NodeMembershipState::Unavailable;
                node.reachability = NodeReachability::Unavailable;
            }
        }
    }

    /// Rank active nodes by bundle count and pressure for scale-in nomination.
    /// Excludes draining nodes. Returns up to `limit` candidates.
    pub(crate) fn nominate_scale_in(&self, limit: u32) -> Vec<ScaleInCandidate> {
        let mut candidates: Vec<_> = self
            .nodes
            .values()
            .filter(|n| n.membership_state == NodeMembershipState::Active)
            .map(|n| ScaleInCandidate {
                node_id: n.node_id,
                owned_bundle_count: n.heartbeat.owned_bundle_count,
                runnable_transitions: n.heartbeat.runnable_transitions,
                active_actor_count: n.heartbeat.active_actor_count,
                backlog_depth: n.heartbeat.backlog_depth,
            })
            .collect();
        // Prefer nodes with fewest bundles, then lowest pressure.
        candidates.sort_by_key(|c| (c.owned_bundle_count, c.runnable_transitions));
        candidates.truncate(limit as usize);
        candidates
    }

    /// Aggregate connection headroom across all active nodes.
    pub(crate) fn aggregate_headroom(&self) -> (u32, f32) {
        let mut total_connections: u32 = 0;
        let mut total_rate: f32 = 0.0;
        for node in self.active_nodes() {
            total_connections += node.heartbeat.available_connections;
            total_rate += node.heartbeat.connection_rate_headroom;
        }
        (total_connections, total_rate)
    }
}

impl RuntimeHeartbeat {
    pub(crate) fn empty() -> Self {
        Self {
            serving_bundles: Vec::new(),
            taking_bundles: Vec::new(),
            take_outcomes: Vec::new(),
            last_take: LastTake::None,
            owned_bundle_count: 0,
            owned_bundles: Vec::new(),
            runnable_transitions: 0,
            active_actor_count: 0,
            backlog_depth: 0,
            available_connections: 0,
            connection_rate_headroom: 0.0,
            drain_state: NodeDrainState::Active,
            lane_pressures: Vec::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use tokeira_types::data_version::DATA_VERSION;

    use super::*;

    #[derive(Clone, Copy, Debug)]
    enum Event {
        Heartbeat,
        Sweep,
    }

    fn event() -> impl Strategy<Value = Event> {
        prop_oneof![Just(Event::Heartbeat), Just(Event::Sweep)]
    }

    fn registration(node_id: IncarnationId) -> RuntimeRegistration {
        RuntimeRegistration {
            node_id,
            host: "127.0.0.1".to_owned(),
            port: 7233,
            zone: None,
            version: "test".to_owned(),
            build_id: "test".to_owned(),
            data_version: DATA_VERSION,
            stream: 1,
        }
    }

    fn paused_runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .expect("paused test runtime")
    }

    proptest! {
        // Feature: controller-silent-node, Property 1: a node's liveness follows its silence: active under the suspicion bound, lost once silent for both bounds, suspect between; a draining node keeps draining.
        #[test]
        fn liveness_follows_the_silence_since_the_last_heartbeat(
            suspect_secs in 1u64..=20,
            lost_secs in 1u64..=40,
            draining in any::<bool>(),
            events in proptest::collection::vec((0u64..=15, event()), 1..40),
        ) {
            paused_runtime().block_on(async {
                let node_id = IncarnationId::new();
                let mut membership = LiveMembership::default();
                membership.register_node(registration(node_id), Instant::now(), None);
                if draining {
                    membership.mark_draining(node_id);
                }
                let mut silent_since = Instant::now();
                for (advance, event) in events {
                    tokio::time::advance(StdDuration::from_secs(advance)).await;
                    let now = Instant::now();
                    match event {
                        Event::Heartbeat => {
                            membership.update_heartbeat(
                                node_id, RuntimeHeartbeat::empty(), MoveStage::Finished, &BTreeSet::new(),
                            );
                            silent_since = now;
                        }
                        Event::Sweep => membership.expire_silent_nodes(
                            now,
                            StdDuration::from_secs(suspect_secs),
                            StdDuration::from_secs(lost_secs),
                        ),
                    }
                    let silent_for = (now - silent_since).as_secs();
                    // Sweeps judge silence only when they run, so a heartbeat
                    // leaves the node active until the next sweep.
                    let judged = matches!(event, Event::Sweep);
                    let expected = if draining {
                        NodeMembershipState::Draining
                    } else if !judged || silent_for < suspect_secs {
                        NodeMembershipState::Active
                    } else if silent_for >= lost_secs {
                        NodeMembershipState::Unavailable
                    } else {
                        NodeMembershipState::GracePeriod
                    };
                    let node = membership.get(node_id).expect("registered node");
                    prop_assert_eq!(node.membership_state, expected);
                    if !draining {
                        let reachability = match expected {
                            NodeMembershipState::GracePeriod => NodeReachability::Suspect,
                            NodeMembershipState::Unavailable => NodeReachability::Unavailable,
                            _ => NodeReachability::Healthy,
                        };
                        prop_assert_eq!(node.reachability, reachability);
                    }
                }
                Ok(())
            })?;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_heartbeat_brings_a_lost_node_back() {
        let node_id = IncarnationId::new();
        let mut membership = LiveMembership::default();
        membership.register_node(registration(node_id), Instant::now(), None);
        tokio::time::advance(StdDuration::from_secs(60)).await;
        membership.expire_silent_nodes(
            Instant::now(),
            StdDuration::from_secs(15),
            StdDuration::from_secs(30),
        );
        assert_eq!(
            membership.get(node_id).map(|node| node.membership_state),
            Some(NodeMembershipState::Unavailable)
        );

        membership.update_heartbeat(
            node_id,
            RuntimeHeartbeat::empty(),
            MoveStage::Finished,
            &BTreeSet::new(),
        );

        assert_eq!(
            membership.active_node_ids_sorted(),
            vec![node_id],
            "a lost node that heartbeats again takes placements again"
        );
    }
}
