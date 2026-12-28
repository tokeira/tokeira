//! One membership stream's outstanding recoveries. A heartbeat can cross a
//! directive in flight, so even a complete list of current takes cannot
//! acknowledge an offer. Only a reported outcome can do that.

use std::collections::{BTreeMap, BTreeSet};

use tokeira_storage::{FailedTake, LastTake};
use tokeira_types::{SHARDS_RECOVERED_AT_ONCE, ShardId};

use crate::membership::{NodeDrainState, RuntimeHeartbeat, TakeOutcome};

#[derive(Debug, Default)]
pub(crate) struct Places {
    pub(crate) owed: BTreeSet<ShardId>,
    pub(crate) last_take: LastTake,
    pub(crate) failures: BTreeMap<ShardId, FailedTake>,
    heard: bool,
    draining: bool,
    pub(crate) ended: bool,
}

impl Places {
    pub(crate) fn closed(&self) -> bool {
        self.draining || self.ended
    }

    pub(crate) fn free(&self) -> usize {
        if !self.heard || self.closed() {
            return 0;
        }
        // Existing takes can outnumber the single retry allowed after a failure.
        let limit = if self.last_take == LastTake::Failed {
            1
        } else {
            SHARDS_RECOVERED_AT_ONCE.get()
        };
        limit.saturating_sub(self.owed.len())
    }

    pub(crate) fn offer(&mut self, shard: ShardId) -> bool {
        self.free() > 0 && self.owed.insert(shard)
    }

    pub(crate) fn drain(&mut self) {
        self.draining = true;
    }

    pub(crate) fn end(&mut self) {
        self.ended = true;
    }

    /// A replacement write is needed even when a new take and an outcome
    /// cancel in the count. Other controllers also need the set of offers.
    pub(crate) fn heartbeat(&mut self, heartbeat: &RuntimeHeartbeat) -> bool {
        let mut changed = !self.heard || self.last_take != heartbeat.last_take;
        self.heard = true;
        self.last_take = heartbeat.last_take;
        if heartbeat.drain_state != NodeDrainState::Active && !self.draining {
            self.drain();
            changed = true;
        }
        for outcome in &heartbeat.take_outcomes {
            let shard = match outcome {
                TakeOutcome::Failed(shard, error) => {
                    self.failures.insert(
                        *shard,
                        FailedTake {
                            shard: *shard,
                            error: error.clone(),
                        },
                    );
                    changed = true;
                    shard
                }
                TakeOutcome::Serves(shard) | TakeOutcome::Refused(shard) => shard,
            };
            changed |= self.owed.remove(shard);
        }
        // A reconnect can report an earlier outcome and a fresh attempt for
        // the same shard. The fresh attempt still occupies a place.
        for shard in &heartbeat.taking_bundles {
            changed |= self.owed.insert(*shard);
        }
        changed
    }
}

#[cfg(test)]
mod tests;
