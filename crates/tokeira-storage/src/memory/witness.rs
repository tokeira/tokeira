//! Version metadata for a read, collected without leaving its existing store lock.
//!
//! Derived rows can outlive a run. Absence is recorded explicitly and must not
//! be confused with sequence zero or with missing instrumentation.

use super::{InMemoryStore, StoreState};
use crate::test_hooks::RunWriteTarget;
use tokeira_types::RunKey;

impl StoreState {
    pub(super) fn observe_run(&self, run: RunKey) {
        crate::test_hooks::record_read(run, self.runs.get(&run).map(|state| state.transition_seq));
    }

    pub(super) fn observe_runs(&self, runs: impl IntoIterator<Item = RunKey>) {
        for run in runs {
            self.observe_run(run);
        }
    }
}

impl InMemoryStore {
    pub(super) async fn witness_write_participants(
        &self,
        target: &RunWriteTarget,
    ) -> Option<Vec<RunKey>> {
        let store = self.inner.lock().await;
        match target {
            RunWriteTarget::Publication(token) => {
                let record = store
                    .preparations
                    .get(&token.id)
                    .filter(|record| record.token == *token)?;
                let preparation = token.decode_manifest(&record.manifest).ok()?;
                Some(
                    preparation
                        .participants
                        .iter()
                        .map(|transition| transition.next_state.run_key)
                        .chain(std::iter::once(preparation.new_run.next_state.run_key))
                        .collect(),
                )
            }
            RunWriteTarget::Reset { base, successor } => {
                let state = store.runs.get(base)?;
                Some(vec![RunKey::derive(
                    state.namespace_id,
                    &state.workflow_id,
                    *successor,
                )])
            }
        }
    }
}
