//! What the writer does if the store refuses an append for its content.
//!
//! First the changes go again, without the copies of runs beside them. If that works, one of the
//! copies was to blame, and their source hears of it. If not, it was one of the changes, and they go
//! one by one.
//!
//! The writer asks the store for no row. That the row of a workflow ID is there although memory took
//! the ID for new can't happen: whoever begins a run of an ID that memory doesn't know has asked for
//! the row before ([`Logs::last_run`]), and what the appends have done to it since then memory
//! knows. If it were so all the same, the copy would be refused like any other.
//!
//! [`Logs::last_run`]: crate::serving::Logs::last_run

use tokeira_storage::fast_path::AppendError;
use tokeira_types::RunKey;

use super::{Task, Waiting, WriteError};
use crate::serving::StopReason;

impl Task {
    /// The log goes on without the copies of `runs`, because the store has refused them.
    pub(super) fn without(&self, runs: &[RunKey], why: &AppendError) {
        let writer = &self.writer;
        writer.copies.refused(writer.log, runs, why);
    }

    /// Find out which of `changes` it is that the store won't take.
    pub(super) fn refused(
        &mut self,
        mut changes: Vec<Waiting>,
        why: AppendError,
    ) -> Result<(), StopReason> {
        let AppendError::Refused(why) = why else {
            let why = "the store has a row for an append that adds none".to_owned();
            let log = self.writer.log;
            let reason = StopReason::Diverged { log, why };
            for change in changes {
                change.answer(Err(reason.clone().into()));
            }
            return Err(reason);
        };
        if let [_] = changes.as_slice() {
            for change in changes {
                change.answer(Err(WriteError::ChangeRefused(why.clone())));
            }
            return Ok(());
        }
        self.one_by_one = changes.len();
        for change in changes.drain(..).rev() {
            self.waiting.push_front(change);
        }
        Ok(())
    }
}
