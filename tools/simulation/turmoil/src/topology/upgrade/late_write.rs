//! The commits of an old node that reach the store late.
//!
//! A node of this release has an engine, and commits only what its workflows
//! need. Whether the fence of a commit holds shows at the moment at which a shard
//! changes hands, and a commit of a workflow seldom comes just then. So something
//! beside the node writes to each of its shards all the time, with the node's
//! name and epoch, and goes on for a while after the node has lost the shard, as
//! a statement does that was on its way.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use tokeira_storage::{
    BundleLease, ExecutionHomeFence, InMemoryStore, LeaseRepository as _, RunRepository as _,
    WriteFence,
};
use tokeira_types::{IncarnationId, RunKey, ShardEpoch, ShardId, data_version::DataVersion};
use uuid::Uuid;

use crate::{Trace, elapsed, observe, oracle::upgrade::Journal};

const WRITE_EVERY: Duration = Duration::from_millis(250);
/// How long after the node was last seen to own a shard a write to it may come.
const LATE_BY: Duration = Duration::from_secs(30);

/// The writes in the name of one start of an old node.
#[derive(Debug)]
pub(super) struct LateWrites {
    pub(super) host: &'static str,
    pub(super) id: IncarnationId,
    pub(super) store: InMemoryStore,
    /// The data version that the shards move to.
    pub(super) new: DataVersion,
    pub(super) journal: Journal,
    pub(super) trace: Arc<Mutex<Trace>>,
}

impl LateWrites {
    /// Write for as long as the host is up, whether or not the node still runs.
    pub(super) async fn repeat(self) {
        // The epoch at which the node last had each shard, and when that was.
        let mut had: BTreeMap<ShardId, (ShardEpoch, Duration)> = BTreeMap::new();
        let mut wrote = false;
        loop {
            tokio::time::sleep(WRITE_EVERY).await;
            // Before the writes: a mark never goes away, so a write that is taken
            // after this look was taken on a marked shard.
            let leases = match self.store.list_bundle_leases().await {
                Ok(leases) => leases,
                Err(error) => {
                    self.journal
                        .wrong(format!("nobody can read the leases: {error:#}"));
                    return;
                }
            };
            for lease in &leases {
                if lease.owner_node_id == Some(self.id.to_string()) {
                    had.insert(lease.bundle_id, (lease.epoch, elapsed()));
                }
            }
            had.retain(|_, (_, seen)| elapsed() - *seen <= LATE_BY);
            for (shard, (epoch, _)) in &had {
                if !self.write(*shard, *epoch).await {
                    continue;
                }
                if !wrote {
                    wrote = true;
                    observe(&self.trace, format!("{} writes to its shards", self.host));
                }
                let moved = |lease: &BundleLease| {
                    lease.bundle_id == *shard && lease.data_version >= self.new
                };
                if leases.iter().any(moved) {
                    self.journal.wrong(format!(
                        "{}, a node of the release before, wrote to shard {}, which is marked",
                        self.host, shard.0
                    ));
                }
            }
        }
    }

    /// Commit something to `shard`, and say whether the store took it.
    ///
    /// The write is the repair of a run that nobody has, so it changes nothing.
    async fn write(&self, shard: ShardId, epoch: ShardEpoch) -> bool {
        let fence = WriteFence::Lease(ExecutionHomeFence {
            home: shard,
            owner: self.id.to_string(),
            epoch,
        });
        self.store
            .reconcile_outbound_run(shard, RunKey(Uuid::nil()), fence)
            .await
            .is_ok()
    }
}
