//! Marks of the runs that tried to close but had events their worker hadn't seen.
//!
//! While the next workflow task of a marked run is started, the run takes no new
//! signals or updates. A steady stream of them would otherwise keep it from ever
//! closing (`service/history/api/signal_workflow_util.go:63` and
//! `service/history/api/updateworkflow/api.go:148 @ v1.32.0`).
//!
//! A mark is only true while this node owns the run: another owner may have ended
//! the task that set it. v1.32.0 keeps it in the run's memory
//! (`workflowCloseAttempted`, `service/history/workflow/mutable_state_impl.go:195
//! @ v1.32.0`), which goes with the shard. So each mark names its run's execution
//! home, and is cleared when the home leaves this node or is taken anew. Losing
//! a mark costs a run one more attempt: its next failed close marks it again.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, MutexGuard},
};

use tokeira_types::{RunKey, ShardId};

/// The marks of one node, shared by its lanes and its callers.
#[derive(Clone, Debug, Default)]
pub(crate) struct CloseAttempts {
    homes: Arc<Mutex<HashMap<RunKey, ShardId>>>,
}

impl CloseAttempts {
    /// Mark `run_key`, whose execution home is `home`. The caller holds the
    /// shard-owner lock and has seen that the home is still held as it was when
    /// the attempt was committed, so that [`Self::clear_shard`] can't come first.
    pub(crate) fn record(&self, run_key: RunKey, home: ShardId) {
        self.homes().insert(run_key, home);
    }

    pub(crate) fn remove(&self, run_key: RunKey) {
        self.homes().remove(&run_key);
    }

    pub(crate) fn contains(&self, run_key: RunKey) -> bool {
        self.homes().contains_key(&run_key)
    }

    /// Clear the marks of every run at `home`.
    pub(crate) fn clear_shard(&self, home: ShardId) {
        self.homes().retain(|_, marked| *marked != home);
    }

    fn homes(&self) -> MutexGuard<'_, HashMap<RunKey, ShardId>> {
        self.homes.lock().expect("close attempts lock poisoned")
    }
}
