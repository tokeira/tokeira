//! One database snapshot supplies the leases, capacity and failures used to
//! place shards. Settling and continuous service need local memory. A controller
//! recovers progress from the recorded migrations and marked leases.

use std::collections::{BTreeMap, BTreeSet};

use time::{Duration, OffsetDateTime};
use tokeira_types::{
    IncarnationId, ShardId,
    data_version::{DataVersion, own_data_version},
};
use uuid::Uuid;

use crate::{BundleLease, lease::AUTOSCALER_LEASE_BUNDLE};

// Older nodes can heartbeat less often than controllers refresh capacity.
pub(crate) const LIVE_FOR: Duration = Duration::seconds(30);
// Giving up a shard needs a recent promise of space on the receiving node.
const CAPACITY_FOR: Duration = Duration::seconds(10);
// Allow load balancers to add the new nodes before the first handover.
const SETTLE_FOR: Duration = Duration::seconds(30);
// Keep ordinary contacts through the lifetime of a DSQL transaction.
pub(crate) const SIGHTING_WINDOW: Duration = Duration::minutes(5);
// A lost controller host may take about fifteen minutes to detect with TCP
// alone. Allow another five for detection jitter and a new registration.
pub(crate) const OPEN_WINDOW: Duration = Duration::minutes(20);
// DSQL fixes now() at BEGIN, but the controller measures heartbeat age
// after the reply, in whole milliseconds. Allow for that variation on
// repeat writes of one contact, staying below 0.9.1's shortest default
// reconnect wait of one second (crates/tokeira-config/src/lib.rs:1597-1599
// and crates/tokeira-runtime/src/membership.rs:205-224 @ v0.9.1).
pub(crate) const CONTACT_MARGIN_MS: i64 = 500;
// A cut and a departure look alike. With 0.9.1's persistent 30-second
// backoff, allow two failed reconnects before relying on the silence
// (crates/tokeira-runtime/src/membership.rs:205-224 @ v0.9.1).
const CLOSED_WINDOW: Duration = Duration::minutes(2);
// Bound the diagnostic stored for each failed pair without splitting UTF-8.
const ERROR_CHARACTERS: usize = 200;

/// The last outcome reported by a node controls how many more offers it can accept.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LastTake {
    /// A new node has yet to demonstrate recovery.
    #[default]
    None,
    /// The last offered shard reached service.
    Served,
    /// The next attempt must go alone.
    Failed,
}

/// A complete replacement, so repeating a reservation cannot consume another place.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeSighting {
    /// Stable across reconnects of this process.
    pub node_id: IncarnationId,
    /// Zero when the registration gave no version.
    pub data_version: DataVersion,
    /// Increases on reconnect, or stays zero for an older node.
    pub stream: u64,
    /// Only the node's departure clears this flag, or two minutes of observed
    /// silence of an older node. Losing the observing controller leaves it set.
    pub stream_open: bool,
    /// Supplies a route even before the node holds a lease.
    pub endpoint: String,
    /// Remaining capacity after all reservations.
    pub places_free: u32,
    /// Reserved shards for which the node has yet to name an outcome.
    pub offers: Vec<ShardId>,
    /// Determines whether a batch can be offered.
    pub last_take: LastTake,
    /// Age at entry to `record_sighting`. The store adds its own wait on each attempt.
    pub heartbeat_age: std::time::Duration,
}

impl NodeSighting {
    /// Each transaction dates contact relative to its own start. Count all
    /// waiting since entry, including any earlier attempts that lost a race.
    pub(crate) fn age_millis(&self, entered: tokio::time::Instant) -> anyhow::Result<i64> {
        Ok(i64::try_from(
            self.heartbeat_age
                .saturating_add(entered.elapsed())
                .as_millis(),
        )?)
    }
}

/// A report belongs to the node in the same sighting, even if its stream has ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FailedTake {
    /// Shard the node could not serve.
    pub shard: ShardId,
    /// Only the first 200 non-NUL characters are retained.
    pub error: String,
}

impl FailedTake {
    pub(crate) fn stored_error(&self) -> String {
        // DSQL rejects NUL in text. A single such failure would prevent
        // every retry of the sighting that returns this node's capacity.
        self.error
            .chars()
            .filter(|&c| c != '\0')
            .take(ERROR_CHARACTERS)
            .collect()
    }
}

/// Both outcomes commit every accompanying failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SightingWrite {
    /// The report was accepted. A stale refresh from an older node
    /// preserves the later contact's open or closed state.
    Written,
    /// A newer connection already owns this node's row.
    LaterStream,
}

/// A node's last report with contact times on the database clock.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SightingRow {
    /// Also the lease owner when rendered as canonical UUID text.
    pub node_id: IncarnationId,
    /// Zero identifies a registration from an older release.
    pub data_version: DataVersion,
    /// An older connection cannot replace this report.
    pub stream: u64,
    /// Only the node's departure clears this flag, or two minutes of observed
    /// silence of an older node. Losing the observing controller leaves it set.
    pub stream_open: bool,
    /// Address to advertise when the node receives its first shard.
    pub endpoint: String,
    /// Outstanding offers have already been charged.
    pub places_free: u32,
    /// A shard can still look free in the leases while its offer is outstanding.
    pub offers: Vec<ShardId>,
    /// Last recovery outcome, across reconnects.
    pub last_take: LastTake,
    /// Start of continuous contact, used to order old owners.
    pub heard_since: OffsetDateTime,
    /// Latest heartbeat, independent of when the controller wrote the row.
    pub heard_at: OffsetDateTime,
}

/// Most recent failure for one shard and one node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TakeFailure {
    /// A serving owner can clear every failure of this shard.
    pub shard: ShardId,
    /// The planner can try a different node first.
    pub node_id: IncarnationId,
    /// Database time used for retry eligibility.
    pub failed_at: OffsetDateTime,
    /// Bounded diagnostic for the operator.
    pub error: String,
}

/// A standalone writer whose transactions may still be in flight.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClaimHolder {
    /// Identifies which standalone ownership row blocks publication.
    pub claim_name: &'static str,
    /// The process that last held this claim.
    pub owner_id: String,
    /// Real expiry, including for marked claims.
    pub expires_at: OffsetDateTime,
    /// Expiry or the end of the outstanding transaction window.
    pub wait_until: OffsetDateTime,
}

/// All observations come from the same transaction, including the time.
#[derive(Clone, Debug, PartialEq)]
pub struct UpgradeRows {
    /// Sole clock for liveness, expiry and settling.
    pub now: OffsetDateTime,
    /// False while the schema is still being prepared.
    pub prepared: bool,
    /// This release's migrations are committed. Earlier data versions can no longer start.
    pub recorded: bool,
    /// Execution leases only. Leadership is independent of upgrades.
    pub leases: Vec<BundleLease>,
    /// Includes recently silent nodes for the last old contact time.
    pub sightings: Vec<SightingRow>,
    /// Includes failures temporarily hidden by a live old owner.
    pub failures: Vec<TakeFailure>,
    /// An owner that prevents offers, even on a finished store.
    pub claim: Option<ClaimHolder>,
    /// This or a higher data version has completed the upgrade.
    pub finished: bool,
}

impl UpgradeRows {
    /// Controllers can still route from leases before the last table exists.
    pub(crate) fn unprepared(now: OffsetDateTime, leases: Vec<BundleLease>) -> Self {
        Self {
            now,
            prepared: false,
            recorded: false,
            leases,
            sightings: vec![],
            failures: vec![],
            claim: None,
            finished: false,
        }
    }
}

/// An old owner can be asked to release a shard only through a live connection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WaitingShard {
    /// Still held at a lower data version.
    pub shard: ShardId,
    /// Preserve the lease text even for standalone owners without a registration.
    pub owner: String,
    /// A controller has heard this owner recently.
    pub heard: bool,
}

/// The planner needs every failed candidate to choose the next one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FailingShard {
    /// No live old owner is serving this shard.
    pub shard: ShardId,
    /// Ordered by node for deterministic ties.
    pub failures: Vec<TakeFailure>,
}

/// The placement and readiness decisions shared by controllers and nodes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UpgradeView {
    /// Configured execution shard count, including missing leases.
    pub shards: u32,
    /// Marked at this data version or higher, released leases included.
    pub moved: u32,
    /// Distinct live old registrations and owners holding leases at a lower version.
    pub old_nodes: u32,
    /// Live registrations able to read this version.
    pub new_nodes: u32,
    /// Recent capacity ordered by the UUID inside each incarnation ID.
    pub places_free: BTreeMap<Uuid, u32>,
    /// Heard owners first, in continuous contact order.
    pub waiting: Vec<WaitingShard>,
    /// Missing, released or expired leases, including moved shards.
    pub free: Vec<ShardId>,
    /// Failures requiring a retry or confirmation of service.
    pub failing: Vec<FailingShard>,
    /// A live node holds these leases but still lists the offers as outstanding.
    pub recovering: BTreeMap<ShardId, IncarnationId>,
    /// A standalone owner or its outstanding transactions block offers in every stage.
    pub claim: Option<ClaimHolder>,
    /// Most recent old contact in the ordinary five-minute sighting window.
    pub old_node_heard: Option<OffsetDateTime>,
    // An older open contact can outlast a newer closed one. Keep it
    // separately so the extended wait cannot affect counts or placement.
    open_old_node_heard: Option<OffsetDateTime>,
    /// Recording prevents withdrawal even before the first shard moves.
    pub recorded: bool,
    /// The shared data upgrade is complete.
    pub finished: bool,
}

impl UpgradeView {
    /// Only execution shards in the configured range contribute to progress.
    /// Ordering does not depend on either backend's scan order.
    pub fn new(rows: &UpgradeRows, shards: u32) -> Self {
        Self::for_version(rows, shards, own_data_version())
    }

    fn for_version(rows: &UpgradeRows, shards: u32, version: DataVersion) -> Self {
        let leases: BTreeMap<_, _> = rows
            .leases
            .iter()
            .filter(|l| l.bundle_id != AUTOSCALER_LEASE_BUNDLE && l.bundle_id.0 < shards)
            .map(|l| (l.bundle_id, l))
            .collect();
        let held = |lease: &BundleLease| !lease.is_free() && lease.lease_until > rows.now;
        // A lease marked by an earlier release still needs to move.
        let old_lease = |lease: &BundleLease| lease.data_version < version;
        let mut heard = BTreeMap::new();
        let mut old = BTreeSet::new();
        let mut recovering = BTreeMap::new();
        let mut places_free = BTreeMap::new();
        let mut new_nodes = 0;
        let mut old_node_heard = None;
        let mut open_old_node_heard = None;
        for row in &rows.sightings {
            let legacy = row.data_version < version;
            if legacy && row.stream_open {
                open_old_node_heard = open_old_node_heard.max(Some(row.heard_at));
            }
            if legacy && row.heard_at >= rows.now - SIGHTING_WINDOW {
                old_node_heard = old_node_heard.max(Some(row.heard_at));
            }
            if row.heard_at < rows.now - LIVE_FOR {
                continue;
            }
            let owner = row.node_id.to_string();
            heard.insert(owner.clone(), row.heard_since);
            if legacy {
                old.insert(owner);
            } else {
                new_nodes += 1;
                // A lease precedes recovery. Only the holder's outstanding
                // offer is evidence of an unfinished take. A competing offer
                // or one remembered after contact lapses proves nothing.
                for &shard in &row.offers {
                    if leases.get(&shard).is_some_and(|lease| {
                        held(lease) && lease.owner_node_id.as_ref() == Some(&owner)
                    }) {
                        recovering.insert(shard, row.node_id);
                    }
                }
                if row.heard_at >= rows.now - CAPACITY_FOR {
                    places_free.insert(row.node_id.0, row.places_free);
                }
            }
        }

        let mut waiting = Vec::new();
        let mut free = Vec::new();
        let mut moved = 0;
        for shard in (0..shards).map(ShardId) {
            let Some(lease) = leases.get(&shard) else {
                free.push(shard);
                continue;
            };
            moved += u32::from(!old_lease(lease));
            if !held(lease) {
                free.push(shard);
            } else if old_lease(lease) {
                let owner = lease
                    .owner_node_id
                    .as_ref()
                    .expect("held lease has an owner");
                old.insert(owner.clone());
                waiting.push(WaitingShard {
                    shard,
                    owner: owner.clone(),
                    heard: heard.contains_key(owner),
                });
            }
        }
        // A late registration with a smaller shard ID cannot displace a
        // release already requested against the last available place.
        waiting.sort_by(|a, b| {
            (!a.heard, heard.get(&a.owner), &a.owner, a.shard).cmp(&(
                !b.heard,
                heard.get(&b.owner),
                &b.owner,
                b.shard,
            ))
        });

        let mut failed = BTreeMap::<ShardId, Vec<TakeFailure>>::new();
        for failure in &rows.failures {
            // An older controller may already have placed the shard again.
            // Its node cannot report service through the new protocol.
            if failure.shard.0 < shards
                && !leases
                    .get(&failure.shard)
                    .is_some_and(|l| old_lease(l) && held(l))
            {
                failed
                    .entry(failure.shard)
                    .or_default()
                    .push(failure.clone());
            }
        }
        let failing = failed
            .into_iter()
            .map(|(shard, mut failures)| {
                failures.sort_by_key(|f| f.node_id.0);
                FailingShard { shard, failures }
            })
            .collect();
        Self {
            shards,
            moved,
            old_nodes: u32::try_from(old.len()).expect("live node count fits u32"),
            new_nodes,
            places_free,
            waiting,
            free,
            failing,
            recovering,
            claim: rows.claim.clone(),
            old_node_heard,
            open_old_node_heard,
            recorded: rows.recorded,
            finished: rows.finished,
        }
    }
}

/// Local settling is advisory. Durable marks override every local stage.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum MoveStage {
    /// Old nodes can receive free shards unless a claim blocks placement.
    #[default]
    Waiting,
    /// New nodes are joining the load balancer.
    Settling {
        /// Store time when enough new nodes first appeared.
        since: OffsetDateTime,
    },
    /// Controllers still place shards only on old nodes, as during settling.
    /// A new node can record the migrations before any old owner gives up a shard.
    Recording,
    /// Only new nodes should receive offers.
    Moving,
    /// Every shard has reached this data version or higher, even if some are free.
    AllMoved,
    /// Shared data has completed the upgrade.
    Finished,
}

/// A restart only needs to repeat settling until recording commits.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StageSeen {
    /// Last decision on this controller.
    pub stage: MoveStage,
    /// A drop during settling ends the delay early.
    pub old_nodes: u32,
}

/// What still holds the end of the upgrade back, as far as the store shows it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FinishWait {
    /// A shard is unmarked, free or failing.
    Shards,
    /// At least one owner is still recovering its shard.
    Recovering,
    /// A standalone writer can still have transactions in flight.
    Claim(ClaimHolder),
    /// An older reader is still within the reconnect window.
    OldNode {
        /// Last contact on the store clock, even for a node without shards.
        heard: OffsetDateTime,
    },
}

/// Use the store time from the same snapshot. A process running alone
/// cannot use this rule because its own claim would hold it back.
pub fn finish_wait(view: &UpgradeView, now: OffsetDateTime) -> Option<FinishWait> {
    // A mark fences older owners but says nothing about service. Reporting
    // completion while even one shard answers nothing would mislead operators.
    if view.moved != view.shards || !view.free.is_empty() || !view.failing.is_empty() {
        return Some(FinishWait::Shards);
    }
    if !view.recovering.is_empty() {
        return Some(FinishWait::Recovering);
    }
    // Standalone writers have no controller to report a sighting. The
    // store includes their outstanding transaction window in the claim.
    if let Some(holder) = &view.claim {
        return Some(FinishWait::Claim(holder.clone()));
    }
    view.open_old_node_heard
        .filter(|&heard| now - heard < OPEN_WINDOW)
        .or_else(|| {
            view.old_node_heard
                .filter(|&heard| now - heard < CLOSED_WINDOW)
        })
        .map(|heard| FinishWait::OldNode { heard })
}

/// Pass the same snapshot's `UpgradeRows::now` so controller skew cannot
/// shorten the settling interval. Unprepared stores have no sightings.
/// A claim blocks placement separately. Reverting to waiting after a
/// mark would allow offers to old nodes and hide the end of the upgrade.
pub fn stage(view: &UpgradeView, before: &StageSeen, now: OffsetDateTime) -> MoveStage {
    if view.finished {
        return MoveStage::Finished;
    }
    if view.moved == view.shards {
        return MoveStage::AllMoved;
    }
    if view.moved > 0 {
        return MoveStage::Moving;
    }
    // Even after recording, the old owners can keep serving everything
    // until the first mark. Recheck capacity and standalone ownership.
    if view.claim.is_some() || view.new_nodes == 0 || view.new_nodes < view.old_nodes {
        return MoveStage::Waiting;
    }
    // Recording survives a controller restart. With no old owners there
    // is nobody to serve during a delay, so the first take records itself.
    if view.recorded || view.old_nodes == 0 {
        return MoveStage::Moving;
    }
    match before.stage {
        MoveStage::Recording => MoveStage::Recording,
        MoveStage::Settling { since }
            if now - since >= SETTLE_FOR || view.old_nodes < before.old_nodes =>
        {
            MoveStage::Recording
        }
        MoveStage::Settling { .. } => before.stage,
        // An unrecorded move with no marks could only have skipped
        // settling because no old node was live. One has returned.
        _ => MoveStage::Settling { since: now },
    }
}

#[cfg(test)]
mod tests;
