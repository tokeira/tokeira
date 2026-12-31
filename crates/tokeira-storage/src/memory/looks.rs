//! When the background loops have looked for work, for a test that asks.
//!
//! A history shows when work was done. If a look was missed and a later one found the work,
//! or if the work was found in time and then lay still, the history can look the same. The
//! record tells these cases apart: it has every page that the timer scanner, the outbound
//! driver and the sticky sweep have read, with the workflows that were on it.
//!
//! A store records nothing before [`InMemoryStore::record_looks`]. A loop that never rests
//! reads tens of pages in each second, and most tests don't ask.

use std::sync::{Mutex, MutexGuard, OnceLock, PoisonError};

use time::OffsetDateTime;
use tokeira_kernel::OperationKind;
use tokeira_types::{RunKey, ShardId, WorkflowId};

use super::{InMemoryStore, StoreState};

/// What a loop looks for in one shard.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LookedFor {
    /// Timers that are due.
    DueTimers,
    /// Outgoing calls of one kind.
    Operations(OperationKind),
    /// What a closed run has to tell others.
    Intents,
    /// Runs that were prepared and published.
    Preparations,
    /// Tasks in sticky queues.
    StickyTasks,
}

/// One page that a loop has read.
#[derive(Clone, Debug)]
pub struct Look {
    /// When, by the store's clock.
    pub at: OffsetDateTime,
    /// The shard.
    pub shard: ShardId,
    /// What the loop looked for.
    pub what: LookedFor,
    /// The workflows of the page's rows.
    pub found: Vec<WorkflowId>,
}

/// The looks of all handles on a store, once somebody has asked for them.
#[derive(Debug, Default)]
pub(super) struct Looks(OnceLock<Mutex<Vec<Look>>>);

impl Looks {
    fn recorded(&self) -> Option<MutexGuard<'_, Vec<Look>>> {
        let looks = self.0.get()?;
        Some(looks.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

impl InMemoryStore {
    /// Record every look from now on, on this handle and all its clones.
    pub fn record_looks(&self) {
        self.looks.0.get_or_init(Mutex::default);
    }

    /// The looks since [`InMemoryStore::record_looks`], in their order.
    pub fn looks(&self) -> Vec<Look> {
        self.looks
            .recorded()
            .map_or_else(Vec::new, |looks| looks.clone())
    }

    /// A loop has read a page with rows of these runs. `store` is the state that it read, still
    /// under its lock, so the record has the order of the reads.
    pub(super) fn looked(
        &self,
        store: &StoreState,
        shard: ShardId,
        what: LookedFor,
        runs: impl IntoIterator<Item = RunKey>,
    ) {
        if let Some(mut looks) = self.looks.recorded() {
            let runs = runs.into_iter().filter_map(|run| store.runs.get(&run));
            looks.push(Look {
                at: self.clock.now(),
                shard,
                what,
                found: runs.map(|state| state.workflow_id.clone()).collect(),
            });
        }
    }
}
