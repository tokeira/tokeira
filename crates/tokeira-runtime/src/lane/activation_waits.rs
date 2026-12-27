//! How long ready runs wait for an activation slot, over all of a node's lanes.
//!
//! The node's lanes share its activation slots. When the node is asked for more
//! than it can finish, the extra runs wait for a slot, before their commits
//! begin and before they ask for a DSQL connection. No more runs can be
//! committing than there are slots, so on a node with about as many slots as
//! connections neither the time of a commit nor the wait for a connection grows
//! much with the load, while the line for a slot grows without end. Start
//! admission ([`crate::admission`]) reads that line here.
//!
//! The dispatcher records a run's wait as it gives the run its slot. A run
//! still waiting counts with its time so far, read from each lane's ready order
//! under that lane's own lock, so becoming ready costs a lane nothing extra. A
//! lane holds at most 1,024 commands, and so at most as many ready runs.

use std::{
    sync::{Arc, Mutex, PoisonError, Weak},
    time::Duration,
};

use tokeira_observability::LatencyHistogram;
use tokio::time::Instant;

use super::LaneShared;

/// How long ready runs wait for an activation slot, over all of a node's lanes.
///
/// One for each runtime; see
/// [`TokeiraRuntime::activation_waits`](crate::TokeiraRuntime::activation_waits).
#[derive(Default)]
pub struct ActivationWaits {
    ended: LatencyHistogram,
    /// The lanes whose ready orders hold the runs still waiting. Weak, because
    /// a lane holds this to record into it.
    lanes: Mutex<Vec<Weak<LaneShared>>>,
}

impl std::fmt::Debug for ActivationWaits {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ActivationWaits")
            .field("ended", &self.ended)
            .finish_non_exhaustive()
    }
}

impl ActivationWaits {
    /// Count the runs waiting in `lane` from now on.
    pub(super) fn watch(&self, lane: &Arc<LaneShared>) {
        self.lock().push(Arc::downgrade(lane));
    }

    /// Record the wait of a run that got its slot.
    pub(super) fn record(&self, waited: Duration) {
        self.ended.record(waited);
    }

    /// Move the waits that ended since the last call into `counts`,
    /// overwriting what it held.
    pub(crate) fn drain_into(&self, counts: &mut [u64; LatencyHistogram::BUCKETS]) {
        self.ended.drain_into(counts);
    }

    /// Add the time so far, at `now`, of every run still waiting to `counts`.
    pub(crate) fn add_under_way(
        &self,
        now: Instant,
        counts: &mut [u64; LatencyHistogram::BUCKETS],
    ) {
        self.lock().retain(|lane| {
            let Some(lane) = lane.upgrade() else {
                return false;
            };
            for since in lane.lock().queues.ready_since() {
                LatencyHistogram::count_into(counts, now.saturating_duration_since(since));
            }
            true
        });
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<Weak<LaneShared>>> {
        // A holder that panicked had at most dropped lanes that are gone.
        self.lanes.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// A run that waits for a slot in a lane of its own, for tests that feed waits
/// of any length and in any order through the lane's own recording.
#[cfg(test)]
pub(crate) struct WaitingRun(Arc<LaneShared>);

#[cfg(test)]
impl WaitingRun {
    /// A run that became ready now.
    pub(crate) fn new(waits: &Arc<ActivationWaits>) -> Self {
        let owner = Arc::new(std::sync::RwLock::new(crate::shard::ShardOwner::new(1)));
        let lane = LaneShared::new(
            &super::LaneConfig::default(),
            owner,
            Default::default(),
            Arc::clone(waits),
        );
        let run = tokeira_types::RunKey::new();
        let (reply, _) = tokio::sync::oneshot::channel();
        let command = tokeira_kernel::Command::Terminate(tokeira_kernel::TerminateRequest {
            reason: String::new(),
            details: None,
            identity: String::new(),
            links: Vec::new(),
            first_execution_run_id: None,
            request: tokeira_types::RequestContext {
                request_id: tokeira_types::RequestId(String::new()),
                caller_identity: None,
                principal: None,
                received_at: time::OffsetDateTime::UNIX_EPOCH,
            },
            now: time::OffsetDateTime::UNIX_EPOCH,
        });
        let item = super::LaneItem::Command(super::LaneMessage::new(0, run, command, reply));
        {
            let mut state = lane.lock();
            state.queues.try_reserve(run).expect("an empty lane");
            state.queues.enqueue(run, item, Instant::now());
        }
        Self(lane)
    }

    /// The run gets its slot now.
    pub(crate) fn gets_a_slot(self) {
        assert!(self.0.start_next().is_some(), "the run waits");
    }
}
