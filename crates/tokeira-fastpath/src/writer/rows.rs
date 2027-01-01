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

use super::{FIRST_PAUSE, PATIENCE, Task};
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

    /// The rows of `ids`. If the store has one that this release can't read, there are none, and
    /// also if it hasn't answered for [`PATIENCE`].
    ///
    /// Changes wait meanwhile, and the append that was to have the copies has worked without them.
    /// So nobody is refused for this, and it must come to an end. The copies are tried again later,
    /// as those are that the store refuses for another reason.
    async fn last_runs(&mut self, ids: &[IdHash]) -> Result<Vec<Option<LastRunRow>>, StopReason> {
        let (store, state) = (self.writer.store.clone(), self.writer.state.clone());
        let until = Instant::now() + PATIENCE;
        self.deadline = until + PATIENCE;
        let (mut pause, mut attempt) = (FIRST_PAUSE, 0);
        loop {
            attempt += 1;
            let left = until - Instant::now();
            let error = match self.answer(left, store.last_runs(ids)).await {
                Ok(Ok(rows)) => {
                    self.works();
                    return Ok(rows);
                }
                Ok(Err(error)) if is_unreadable(&error) => {
                    self.works();
                    return Ok(Vec::new());
                }
                Ok(Err(error)) => format!("{error:#}"),
                Err(why) => why,
            };
            self.failed("read", attempt, &error);
            if Instant::now() + pause >= until {
                // The next append hasn't failed yet.
                self.newest_error = None;
                return Ok(Vec::new());
            }
            self.rest(&mut pause).await;
            if let Some(reason) = state.stopped() {
                return Err(reason);
            }
        }
    }
}
