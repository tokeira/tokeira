//! What a start still has to hand out: the tasks and deadlines of the runs that it has found.
//!
//! The server answers as soon as its logs are read, and this goes out after that. Some of it is
//! overdue and has to go first. To find that out by a look at every run would take longer the more
//! there are, and nobody could use the table meanwhile. So the order is kept while the log is
//! read, and the next run is always at hand.
//!
//! **What an earlier server has left goes out once, and so does what this one changes.** Each run
//! remembers the version that it was found with ([`Resident::inherited`]). Up to that version the
//! start hands out what the run owes. A change makes a later one, and hands out what is its own.

use std::collections::BTreeSet;

use tokeira_chasm::ScheduledTask;
use tokeira_storage::fast_path::LogRow;
use tokeira_types::RunKey;

use super::{ROOT, Resident, Table, Tail};

/// The runs of a log with something to hand out. A run can be in both, and leaves each only when
/// it has its turn there. So once the start is through, both are empty.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Found {
    /// Those with tasks, by the segment in which the oldest of them begins.
    pub(super) tasks: BTreeSet<(u64, RunKey)>,
    /// Those with a deadline, by their earliest.
    pub(super) deadlines: BTreeSet<(i64, RunKey)>,
}

/// In which order the runs come that a start has found.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Order {
    /// Those with tasks that go out at once, the oldest first.
    Tasks,
    /// Those with a deadline, the earliest first.
    Deadlines,
}

/// The version of its run that `task` came with. A run's changes and its versions are counted in
/// the same way, from one on.
pub(crate) fn version_of(task: &ScheduledTask) -> u64 {
    u64::try_from(task.id.versioned_transition.transition_count).unwrap_or_default()
}

/// Where a run is in the orders of its table.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Places {
    /// From where on the log is needed for it.
    pub(super) needed: Option<u64>,
    /// In [`Found::tasks`]. Only while the log is read.
    pub(super) tasks: Option<u64>,
    /// In [`Found::deadlines`]. Only while the log is read.
    pub(super) deadline: Option<i64>,
    /// Whether its copy has to move to the finished runs.
    pub(super) moves: bool,
    /// The bytes of the log that say only that its visibility record is owed.
    pub(super) visibility_owed: usize,
}

impl Resident {
    /// Where it belongs. `reads` says whether its log is still being read.
    pub(super) fn places(&self, reads: bool) -> Places {
        let always = Places {
            needed: self.needed_from(),
            moves: self.has_to_move(),
            visibility_owed: self.visibility_owed.map_or(0, |(_, bytes)| bytes),
            ..Places::default()
        };
        let Some(root) = self.nodes.get(ROOT).filter(|_| reads) else {
            return always;
        };
        let outbox = &root.metadata.outbox;
        // The tasks are in the order of the changes that have brought them.
        let oldest = outbox.side_effect_tasks.first();
        Places {
            tasks: oldest.map(|task| self.place_of(version_of(task))),
            deadline: outbox.earliest_pure_deadline(),
            ..always
        }
    }

    /// Where in the log the change to `version` is. If a copy covers that one, it comes before all
    /// that the log is needed for.
    fn place_of(&self, version: u64) -> u64 {
        let later = usize::try_from(self.version.saturating_sub(version)).unwrap_or(usize::MAX);
        let change = self.uncovered.iter().rev().nth(later);
        change.map_or(0, |change| change.from)
    }
}

impl Table {
    /// A table for the log of `row`, which a start reads. Everything that it takes in is from
    /// earlier servers, until [`Self::serves`].
    pub(crate) fn that_reads(row: &LogRow) -> Self {
        Self {
            reads: true,
            tail: Tail::of(row),
            ..Self::default()
        }
    }

    /// Say that the log is read. All changes from here on are this server's own.
    pub(crate) fn serves(&mut self) {
        self.reads = false;
    }

    /// The next run in `order` that this server has found with something to hand out.
    pub(crate) fn next_found(&mut self, order: Order) -> Option<RunKey> {
        let found = &mut self.found;
        match order {
            Order::Tasks => found.tasks.pop_first().map(|(_, run)| run),
            Order::Deadlines => found.deadlines.pop_first().map(|(_, run)| run),
        }
    }

    /// Say that somebody hands out now what `run` owed when it was found. Gives the version that it
    /// had then, or `None` if somebody has said that before, or if it wasn't found.
    pub(crate) fn hand_out(&mut self, run: RunKey) -> Option<u64> {
        let resident = self.runs.get_mut(&run)?;
        std::mem::take(&mut resident.has_to_go_out)
            .then_some(resident.found)
            .flatten()
    }

    /// The store's row of a workflow ID says that `run`, which is in memory and has finished, is
    /// its last run. A start doesn't look at those rows, and no call does so yet. So a test that
    /// asks for a workflow after a start has to do it.
    #[cfg(test)]
    pub(crate) fn is_the_last(&mut self, run: RunKey) {
        let id = super::id_of(&self.runs[&run]).expect("a run in memory has its key");
        let row = Some(run);
        self.know(id, Some(super::LastRun { run, row }));
    }

    /// `run` was at `before` in the orders of this table, and is at `after` now.
    pub(super) fn move_places(&mut self, run: RunKey, before: Places, after: Places) {
        move_in(&mut self.needed, run, before.needed, after.needed);
        move_in(&mut self.found.tasks, run, before.tasks, after.tasks);
        let deadlines = &mut self.found.deadlines;
        move_in(deadlines, run, before.deadline, after.deadline);
        match (before.moves, after.moves) {
            (false, true) => {
                self.to_move.insert(run);
            }
            (true, false) => {
                self.to_move.remove(&run);
            }
            _ => {}
        }
        self.visibility_owed -= before.visibility_owed;
        self.visibility_owed += after.visibility_owed;
    }
}

fn move_in<P: Copy + Ord>(
    order: &mut BTreeSet<(P, RunKey)>,
    run: RunKey,
    before: Option<P>,
    after: Option<P>,
) {
    if before != after {
        if let Some(before) = before {
            order.remove(&(before, run));
        }
        order.extend(after.map(|after| (after, run)));
    }
}
