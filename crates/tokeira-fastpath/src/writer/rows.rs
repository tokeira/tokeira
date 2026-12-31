//! What the writer does about copies of runs that the store hasn't taken.
//!
//! The row of a workflow ID can be there although memory took it that there is none. A server that
//! has just started knows only the IDs of the runs that it has read, and a new run of any other ID
//! begins as if the ID had no row. The first copy of such a run then meets a row that exists. The
//! writer looks it up and notes it in memory, and the next copy changes that row. It does so
//! between two appends, because only then nobody can change the row meanwhile.
//!
//! Everything else is for the source of the copies to decide.

use tokeira_storage::fast_path::{AppendError, IdHash, LastRunRow, StoreRun, is_unreadable};
use tokeira_types::RunKey;
use tokio::time::Instant;

use super::{FIRST_PAUSE, PATIENCE, Task, longer};
use crate::serving::StopReason;

/// Copies that were in an append which the store refused.
#[derive(Debug)]
pub(super) struct LeftOut {
    pub(super) runs: Vec<RunKey>,
    pub(super) stored: Vec<StoreRun>,
    pub(super) why: AppendError,
}

impl Task {
    /// The log goes on without `copies`. See that the next ones of their runs are better.
    pub(super) async fn without(&mut self, copies: LeftOut) -> Result<(), StopReason> {
        let LeftOut { runs, stored, why } = copies;
        if why == AppendError::RowExists && self.note_rows(&stored).await? {
            return Ok(());
        }
        let source = &self.writer.copies;
        source.refused(self.writer.log, &runs, &why);
        Ok(())
    }

    /// Look for the rows of workflow IDs that `stored` took for new, and note those that are
    /// there. Says whether memory has learned anything by that.
    async fn note_rows(&mut self, stored: &[StoreRun]) -> Result<bool, StopReason> {
        let rows = stored.iter().filter_map(|run| run.last_run.as_ref());
        let new = rows.filter(|row| !row.replaces);
        let ids: Vec<IdHash> = new.map(|row| row.id).collect();
        if ids.is_empty() {
            return Ok(false);
        }
        let found = self.last_runs(&ids).await?;
        let mut table = self.writer.residents.table(self.writer.log);
        let mut has_learned = false;
        for (id, row) in ids.iter().zip(found) {
            if let Some(row) = row {
                has_learned |= table.has_row(*id, row.run);
            }
        }
        Ok(has_learned)
    }

    /// The rows of `ids`. The store is asked until it says so. If it has one that this release
    /// can't read, there are none.
    async fn last_runs(&mut self, ids: &[IdHash]) -> Result<Vec<Option<LastRunRow>>, StopReason> {
        let (store, state) = (self.writer.store.clone(), self.writer.state.clone());
        let (mut pause, mut patience, mut attempt) = (FIRST_PAUSE, PATIENCE, 0);
        self.deadline = Instant::now() + PATIENCE;
        loop {
            attempt += 1;
            let error = match self.answer(patience, store.last_runs(ids)).await {
                Ok(Ok(rows)) => {
                    self.works();
                    return Ok(rows);
                }
                Ok(Err(error)) if is_unreadable(&error) => {
                    self.works();
                    return Ok(Vec::new());
                }
                Ok(Err(error)) => format!("{error:#}"),
                Err(why) => {
                    patience = longer(patience);
                    why
                }
            };
            self.failed("read", attempt, &error);
            self.rest(&mut pause).await;
            if let Some(reason) = state.stopped() {
                return Err(reason);
            }
        }
    }
}
