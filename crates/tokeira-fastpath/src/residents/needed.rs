//! What the log is needed for, and which copies have to be made or moved for that.

use std::{collections::HashMap, ops::Bound};

use tokeira_types::RunKey;

use super::{Resident, Stage, Table};
use crate::workflow::workflow_archetype;

impl Resident {
    /// From which segment on the log has to be kept for it. `None` if the log can do without.
    #[must_use]
    pub fn needed_from(&self) -> Option<u64> {
        let change = self.uncovered.front().map(|change| change.from);
        let owed = self.visibility_owed.map(|(from, _)| from);
        change.into_iter().chain(owed).min()
    }

    /// The same for its changes alone, once a copy of `version` is durable, and how many bytes the
    /// changes take that the log can do without then.
    pub(crate) fn covered_by(&self, version: u64) -> (Option<u64>, usize) {
        let newer = usize::try_from(self.version.saturating_sub(version)).unwrap_or(usize::MAX);
        let covered = self.uncovered.len().saturating_sub(newer);
        let next = self.uncovered.get(covered).map(|change| change.from);
        let bytes = self.uncovered.iter().take(covered);
        (next, bytes.map(|change| change.bytes).sum())
    }

    /// The bytes that its changes take in the log, those that no copy covers. A record of the whole
    /// run counts nothing, because the log is allowed to be longer by it.
    #[must_use]
    pub fn uncovered_bytes(&self) -> usize {
        self.uncovered.iter().map(|change| change.bytes).sum()
    }

    /// If all that the log still says of it is that its visibility record is owed, how many bytes
    /// that takes.
    pub(crate) fn owed_alone(&self) -> Option<usize> {
        let (_, bytes) = self.visibility_owed.filter(|_| self.uncovered.is_empty())?;
        Some(bytes)
    }

    /// Whether the store has refused its rows, and the log still has something of it from before
    /// that. The whole run goes to the end of the log then, and its rows are tried again once its
    /// turn comes there.
    pub(crate) fn is_refused(&self) -> bool {
        self.needed_from()
            .is_some_and(|from| from < self.refused_at)
    }

    /// How many bytes at the beginning of the root's data are the same as in the run's last copy.
    /// More than there are if nothing has changed since. The history is there, and only grows.
    pub(crate) fn unchanged(&self) -> usize {
        // The log can have such a run as a whole, and then its record doesn't say what it kept.
        if self
            .copy
            .as_ref()
            .is_some_and(|copy| copy.version == self.version)
        {
            return usize::MAX;
        }
        let kept = self.uncovered.iter().map(|change| change.keep as usize);
        kept.min().unwrap_or(usize::MAX)
    }

    /// Whether it has finished and nobody has said yet that its visibility record is written.
    #[must_use]
    pub fn owes_visibility(&self) -> bool {
        let has_ended = matches!(self.stage, Stage::Owing | Stage::Settled);
        // Only workflows have such a record. Callback deliveries don't.
        let has_record = || self.archetype() == Some(workflow_archetype());
        self.visibility_owed.is_some() || (has_ended && !self.visibility_written && has_record())
    }

    /// Whether the store still has it among the runs that have something to do, although it has
    /// nothing to do any more. If the log has changes of it that no copy covers, the copy that
    /// covers them goes to the right place by itself.
    pub(super) fn has_to_move(&self) -> bool {
        self.stage == Stage::Settled
            && self.uncovered.is_empty()
            && self.copy.as_ref().is_some_and(|copy| !copy.finished)
            && !self.owes_visibility()
    }
}

impl Table {
    /// The run that needs the log from furthest back, and from where. Everything before that
    /// can go. `None` if the log is needed for none.
    #[must_use]
    pub fn oldest_needed(&self) -> Option<(u64, RunKey)> {
        self.needed.first().copied()
    }

    /// The run that needs the log from furthest back of those that come after `last` in this order,
    /// and from where. Whoever goes through them needs the table only for a moment each time.
    ///
    /// This passes over runs of which memory has only the changes. Nobody can copy those, and how
    /// much of the log lies behind one of them says nothing about what the others have to do.
    pub(crate) fn next_needed(
        &self,
        last: Option<(u64, RunKey)>,
    ) -> Option<(u64, RunKey, &Resident)> {
        let after = last.map_or(Bound::Unbounded, Bound::Excluded);
        let mut needed = self.needed.range((after, Bound::Unbounded));
        needed.find_map(|(from, run)| {
            let resident = &self.runs[run];
            resident.key().map(|_| (*from, *run, resident))
        })
    }

    /// How many bytes the log has beside what goes to its end once more when its turn comes: what
    /// is owed for visibility records, and runs that are there as a whole. If that is all that
    /// there is, the log gets no shorter by it.
    pub(crate) fn passing_bytes(&self) -> u64 {
        let (bytes, whole) = self.tail.since(self.tail.first());
        bytes.saturating_sub(whole + self.visibility_owed as u64)
    }

    /// From which segment on the log is needed once an append is durable that begins at `first`.
    ///
    /// `relieved` has the runs that it stores or deletes, and for each from where on the log is
    /// still needed for the changes that it leaves uncovered. What the append itself says of a run
    /// is in it, so the log is never needed from later than `first`.
    pub(crate) fn needed_after(&self, relieved: &HashMap<RunKey, Option<u64>>, first: u64) -> u64 {
        let mut lowest = first;
        for (from, run) in &self.needed {
            if *from >= lowest {
                break;
            }
            match relieved.get(run) {
                Some(after) => lowest = after.map_or(lowest, |after| after.min(lowest)),
                None => return *from,
            }
        }
        lowest
    }

    /// The runs that the store still has among those that have something to do, although they have
    /// nothing to do any more.
    ///
    /// If it has refused to move some of these, they come again once the log has made a turn since
    /// the newest refusal. So whoever takes a few of them, and is refused again, has the others wait
    /// for another turn.
    pub(crate) fn to_move(&self) -> impl Iterator<Item = RunKey> {
        let newest = self.to_move.last().map_or(0, |(refused_at, _)| *refused_at);
        let last = if newest <= self.tail.first() {
            newest
        } else {
            0
        };
        let mut runs = self.to_move.iter();
        std::iter::from_fn(move || {
            let (refused_at, run) = runs.next()?;
            (*refused_at <= last).then_some(*run)
        })
    }

    /// The store has refused the rows of `run`, and of no other one with them.
    pub(crate) fn refused(&mut self, run: RunKey) {
        let next = self.tail.first() + self.tail.segments();
        self.tell(run, |resident| resident.refused_at = next);
    }

    /// How many bytes of the log say only that a visibility record is owed.
    pub(crate) fn visibility_owed(&self) -> usize {
        self.visibility_owed
    }
}
