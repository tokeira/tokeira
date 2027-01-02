//! The runs that memory keeps only in case somebody asks for them: how they go, and how one comes
//! back.
//!
//! A run is one of these once the store says everything of it that memory does. It has finished, it
//! owes nothing, and its copy among the finished runs is of its last version. They stay until they
//! take more than they may. Then those go first that nobody has used for the longest time.
//!
//! **What memory knows of the workflow ID goes with its last run.** So that one goes only while
//! nobody has the lock of its ID. A start or a deletion that is on its way to the log has decided
//! by it, and the writer looks at it once more. The ID's earlier runs take nothing along, and
//! somebody can have the lock for as long as the ID is in use. So they don't wait for it. Whoever
//! needs one of them for more than one look keeps it pinned, as a change does until all who wait
//! for it are told ([`Table::pin`]).
//!
//! **What comes back can be too old.** To read a run from the store takes a while. Meanwhile it can
//! be deleted, or it can begin, end, be stored and go. What the read brings then is of an earlier
//! time. So each read says here when it begins, and a run that leaves while one of it is under way
//! marks that one. There is one mark for each read, and it goes with it. So however many reads
//! overlap, nothing is left of those that have ended.
//!
//! **Deliveries of callbacks go after their workflow.** Nobody asks for them but on its behalf, so
//! it keeps them pinned ([`Table::has_deliveries`]).

use std::{collections::BTreeSet, mem, sync::Arc};

use tokeira_storage::fast_path::{IdHash, LOGS};
use tokeira_types::RunKey;
use tokio::task::yield_now;

use super::{LastRun, Pinned, Resident, Residents, Stage, Table, place};
use crate::writer::AT_ONCE;

/// The least that they may take in all logs together, in bytes.
const LEAST: u64 = 16 * 1024 * 1024;
/// They may take this part of the memory if that is more.
const OF_MEMORY: u64 = 32;

/// The runs of a log that memory can do without.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Idle {
    /// By when somebody has used them last, as a number that grows with each use.
    order: BTreeSet<(u64, RunKey)>,
    /// What all of them take in memory.
    bytes: usize,
}

impl Idle {
    /// The number of a use that comes after all others.
    fn next(&self) -> u64 {
        self.order.last().map_or(1, |(used, _)| used + 1)
    }
}

/// What whoever changes `deliveries`, the deliveries of the callbacks of one run, locks for that
/// ([`Residents::lock`]). Those of another run of the same workflow have another one.
pub(crate) fn lock_of_deliveries(deliveries: RunKey) -> IdHash {
    IdHash(deliveries.0)
}

impl Resident {
    /// Whether the store says everything of it that memory does, so that memory can do without it.
    pub(super) fn is_idle(&self) -> bool {
        self.stage == Stage::Settled
            && self.needed_from().is_none()
            && self.copy.as_ref().is_some_and(|copy| copy.finished)
    }

    fn is_pinned(&self) -> bool {
        Arc::strong_count(&self.pins) > 1
    }

    /// The deliveries of its callbacks, if it has such: `None` if nobody has looked for them since
    /// this run is in memory, and `Some(false)` if there are none.
    pub(crate) fn deliveries(&self) -> Option<bool> {
        self.deliveries.as_ref().map(Option::is_some)
    }
}

impl Residents {
    /// What memory knows if `memory` is how many bytes the process may use.
    #[must_use]
    pub fn new(memory: u64) -> Self {
        let bytes = (memory / OF_MEMORY).max(LEAST) / u64::from(LOGS);
        Self::with_bound(usize::try_from(bytes).unwrap_or(usize::MAX))
    }

    /// Let runs of `log` go that memory can do without, until the others of them take no more than
    /// they may. Each append and each read ends with this, and nothing else makes them more.
    ///
    /// One that somebody uses counts as used now, and so does the last run of a workflow ID that
    /// somebody has. So this looks at each of them once at most, and leaves the rest for the next
    /// time. Only the callers that are there at the moment can make it leave any.
    pub(crate) async fn let_go(&self, log: u8) {
        let mut left = self.table(log).idle.order.len();
        let mut looked = 0;
        while left > 0 && self.lets_one_go(log) {
            left -= 1;
            looked += 1;
            if looked % AT_ONCE == 0 {
                yield_now().await;
            }
        }
    }

    /// Whether they took more than they may, so that this has looked at the first of them.
    fn lets_one_go(&self, log: u8) -> bool {
        let mut table = self.table(log);
        if table.idle.bytes <= self.most_idle_bytes {
            return false;
        }
        let Some((_, run)) = table.idle.order.first().copied() else {
            return false;
        };
        // Nobody waits for a lock here, so the order of the locks doesn't matter.
        let lock = table.lock_of(run).map(|lock| {
            let lock = self.locks[usize::from(log)][lock].clone();
            lock.try_lock_owned()
        });
        let nobody_decides_by_it = lock.as_ref().is_none_or(Result::is_ok);
        let gone = if nobody_decides_by_it && table.can_leave(run) {
            table.leave(run)
        } else {
            table.used_now(run);
            None
        };
        // A run can be large, and others need the table.
        drop(table);
        drop(gone);
        true
    }
}

impl Table {
    /// Keep `run` in memory for as long as the answer lives. `None` if memory doesn't know it.
    pub(crate) fn pin(&mut self, run: RunKey) -> Option<Pinned> {
        let share = self.get(run)?.pins.clone();
        self.used_now(run);
        Some(Pinned { _share: share })
    }

    /// Somebody uses `run`. If memory can do without it, it goes after all others now.
    fn used_now(&mut self, run: RunKey) {
        let Some(resident) = self.runs.get_mut(&run) else {
            return;
        };
        if resident.used > 0 {
            let used = mem::replace(&mut resident.used, self.idle.next());
            self.idle.order.remove(&(used, run));
            self.idle.order.insert((resident.used, run));
        }
    }

    /// `run` was among those that memory can do without if `before` has its last use and its bytes,
    /// and is now if `after` has them.
    pub(super) fn moves_idle(
        &mut self,
        run: RunKey,
        before: Option<(u64, usize)>,
        after: Option<(u64, usize)>,
    ) {
        if before == after {
            return;
        }
        if let Some((used, bytes)) = before {
            self.idle.order.remove(&(used, run));
            self.idle.bytes -= bytes;
        }
        let used = after.map_or(0, |_| self.idle.next());
        if let Some((_, bytes)) = after {
            self.idle.order.insert((used, run));
            self.idle.bytes += bytes;
        }
        if let Some(resident) = self.runs.get_mut(&run) {
            resident.used = used;
        }
    }

    /// The number of the lock that nobody may have when `run` leaves. That is the one of its
    /// workflow ID if it is the ID's last run. `None` if it is an earlier one.
    fn lock_of(&self, run: RunKey) -> Option<usize> {
        match super::id_of(self.get(run)?) {
            Some(id) => self.is_last(id, run).map(|_| place(id)),
            // Deliveries of callbacks have one of their own. Whoever records the first attempt has
            // nothing that he could pin before that.
            None => Some(place(lock_of_deliveries(run))),
        }
    }

    /// What memory knows of the workflow ID `id`, if `run` is its last run.
    fn is_last(&self, id: IdHash, run: RunKey) -> Option<LastRun> {
        self.last_run(id).filter(|last| last.run == run)
    }

    /// Whether nobody uses `run`, and the store says as well that it is the last run of its
    /// workflow ID, if it is. Otherwise the ID would look as if it were free.
    fn can_leave(&self, run: RunKey) -> bool {
        let Some(resident) = self.get(run) else {
            return false;
        };
        let last = super::id_of(resident).and_then(|id| self.is_last(id, run));
        !resident.is_pinned() && last.is_none_or(|last| last.row == Some(run))
    }

    /// The store says that `run`, which is in memory, is the last run of the workflow ID `id`. The
    /// caller has the lock of the ID since before he asked.
    pub(crate) fn is_the_last(&mut self, id: IdHash, run: RunKey) {
        if self.last_run(id).is_none() {
            let row = Some(run);
            self.know(id, Some(LastRun { run, row }));
        }
    }

    /// Somebody has looked for the deliveries of the callbacks of `run`, which has finished, or has
    /// made the first one, and they stay as long as it does. `None` if there are none. That can be
    /// what the store has said before the first one was made, so it changes nothing about those
    /// that are known.
    pub(crate) fn has_deliveries(&mut self, run: RunKey, deliveries: Option<Pinned>) {
        if let Some(resident) = self.runs.get_mut(&run)
            && (deliveries.is_some() || resident.deliveries.is_none())
        {
            resident.deliveries = Some(deliveries);
        }
    }

    /// Somebody begins to read `run` from the store. Nobody else does at the moment.
    pub(crate) fn read_begins(&mut self, run: RunKey) {
        self.reading.insert(run, false);
    }

    /// Whoever has read `run` has the store's answer. Tells whether the run has left since he began,
    /// so that the answer can be too old.
    pub(crate) fn read_ends(&mut self, run: RunKey) -> bool {
        self.reading.remove(&run) == Some(true)
    }

    /// `run` isn't in memory any more, or was deleted and has never been.
    pub(super) fn has_left(&mut self, run: RunKey) {
        if let Some(is_old) = self.reading.get_mut(&run) {
            *is_old = true;
        }
    }

    /// How many reads of runs are under way.
    #[cfg(test)]
    pub(crate) fn reading(&self) -> usize {
        self.reading.len()
    }

    /// How many bytes the runs take that memory can do without.
    #[cfg(test)]
    pub(crate) fn idle_bytes(&self) -> usize {
        self.idle.bytes
    }

    /// Check that what memory can do without is what a look at every run says.
    #[cfg(test)]
    pub(crate) fn has_idle(&self) -> bool {
        let idle = self.runs.iter().filter(|(_, run)| run.is_idle());
        let order = idle.clone().map(|(run, resident)| (resident.used, *run));
        let bytes: usize = idle.map(|(_, resident)| resident.bytes()).sum();
        let others = self.runs.values().filter(|run| !run.is_idle());
        others.map(|run| run.used).all(|used| used == 0)
            && self.idle.order == BTreeSet::from_iter(order)
            && self.idle.bytes == bytes
    }
}
