//! Tells a schedule that waits for a run when the run's chain has closed on this node.
//!
//! This only prompts a read of the chain, which decides. A schedule that waits also reads
//! the chain once a second by itself, so a close that nothing here hears of, such as one on
//! another node, is found too.

use std::sync::Arc;

use dashmap::DashMap;
use tokeira_kernel::WorkflowState;
use tokeira_types::{NamespaceId, RunId};
use tokio::sync::Notify;

use super::{WorkflowExecution, chain_root};

type Chain = (NamespaceId, RunId);

/// The chains that schedules wait for.
///
/// All lanes share this index because a successor can run on another lane. Only the
/// schedule that started a chain can wait for it, and a new wait takes the place of the
/// one before.
#[derive(Clone, Debug, Default)]
pub(crate) struct ScheduleWatchers(Arc<DashMap<Chain, Arc<Notify>>>);

impl ScheduleWatchers {
    /// Called only after a terminal commit, on the task that made it, so it does nothing
    /// but wake the task that waits.
    pub(crate) fn closed(&self, state: &WorkflowState) {
        if let Some((_, closed)) = self.0.remove(&(state.namespace_id, chain_root(state))) {
            closed.notify_one();
        }
    }

    /// Listen for the end of the chain that `run` began. Read the chain after this and
    /// before waiting: a close before this one is told to nobody.
    pub(super) fn watch(&self, run: &WorkflowExecution) -> Watch {
        let watch = Watch {
            watchers: self.clone(),
            chain: (run.namespace_id, run.run_id),
            closed: Arc::default(),
        };
        self.0.insert(watch.chain, Arc::clone(&watch.closed));
        watch
    }
}

/// One wait for a chain. It ends when this is dropped.
#[derive(Debug)]
pub(super) struct Watch {
    watchers: ScheduleWatchers,
    chain: Chain,
    closed: Arc<Notify>,
}

impl Watch {
    /// Wait for the chain to close on this node.
    pub(super) async fn closed(&self) {
        self.closed.notified().await;
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        // A later wait for the same chain may have taken this one's place.
        self.watchers
            .0
            .remove_if(&self.chain, |_, closed| Arc::ptr_eq(closed, &self.closed));
    }
}
