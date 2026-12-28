//! The waiting workflow tasks of the in-memory store, in the orders they are
//! read in.
//!
//! DSQL answers these reads from indexes. Here every read runs under the
//! store's one lock, so a read that walks every waiting task holds up every
//! commit, for longer the more tasks wait. Work then finishes more slowly than
//! it arrives, and still more tasks wait. Each write and removal therefore
//! keeps the orders beside the rows, and a page costs what it returns.
//!
//! The rows change only through [`WorkflowDispatchRows::insert`] and
//! [`WorkflowDispatchRows::remove`], so no order can miss a row or keep one
//! that has gone. A snapshot holds none of this: a restart derives the rows
//! from the runs, and the orders with them. That adds three digests and up to
//! three inserts for each waiting task, a few microseconds, to a restart that
//! reads every run anyway.

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU32,
    ops::Bound,
    sync::Arc,
};

use tokeira_types::{NamespaceId, RunKey, ShardId};
use uuid::Uuid;

#[cfg(test)]
use super::growth_tests::Entries;
use crate::{
    STICKY_WORKFLOW_PAGE_LIMIT, StickyWorkflowDispatchPage, WorkflowDiscoveryRange,
    WorkflowDispatchPage, WorkflowDispatchPosition, WorkflowDispatchRouting, WorkflowDispatchRow,
};

/// A normal queue as DSQL's queue index names it: by digests.
///
/// Two queues whose digests collide share one entry, so a page can hold tasks
/// of the other queue. The caller checks each task's full name, as it must
/// with DSQL.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
struct DigestedQueue {
    namespace_id: NamespaceId,
    routing_mode: i16,
    lookup_keys: [String; 3],
}

impl DigestedQueue {
    fn new(
        namespace_id: NamespaceId,
        routing: &WorkflowDispatchRouting,
        lookup_keys: [String; 3],
    ) -> Self {
        let (routing_mode, _, _) = routing.coordinates();
        Self {
            namespace_id,
            routing_mode,
            lookup_keys,
        }
    }
}

#[derive(Debug, PartialEq)]
struct Waiting {
    row: WorkflowDispatchRow,
    /// Where `queues` holds the row, kept so that its removal computes no
    /// digest. A sticky row is in no normal queue.
    queue: Option<Arc<DigestedQueue>>,
}

/// The rows by run, with one order for each read that the runtime repeats.
#[derive(Debug, Default, PartialEq)]
pub(super) struct WorkflowDispatchRows {
    /// Sorted because a hash map that grows moves every row at once; see
    /// [`super::StoreState`].
    rows: BTreeMap<RunKey, Waiting>,
    /// The normal rows of each queue, in the order they are offered. A queue
    /// without rows has no entry.
    queues: BTreeMap<Arc<DigestedQueue>, BTreeSet<WorkflowDispatchPosition>>,
    /// Every row by execution home.
    homes: BTreeSet<(ShardId, RunKey)>,
    /// The sticky rows by execution home.
    sticky_homes: BTreeSet<(ShardId, RunKey)>,
}

impl WorkflowDispatchRows {
    /// Store a run's waiting task in place of the one the run had.
    pub(super) fn insert(&mut self, row: WorkflowDispatchRow) {
        self.insert_under(row, WorkflowDispatchRow::lookup_keys);
    }

    /// [`Self::insert`] with digests of the caller's choice, so that a test can
    /// make two queues collide.
    pub(super) fn insert_under(
        &mut self,
        row: WorkflowDispatchRow,
        lookup_keys: impl FnOnce(&WorkflowDispatchRow) -> [String; 3],
    ) {
        let run_key = row.incarnation.run_key;
        let previous = self.take(&run_key);
        let queue = (!row.sticky).then(|| {
            // A signal to a run whose task waits writes the task again, mostly
            // in the same queue, whose digests are then known.
            previous
                .filter(|previous| {
                    previous.row.namespace_id == row.namespace_id
                        && previous.row.queue_name == row.queue_name
                        && previous.row.routing == row.routing
                })
                .and_then(|previous| previous.queue)
                .unwrap_or_else(|| {
                    let queue =
                        DigestedQueue::new(row.namespace_id, &row.routing, lookup_keys(&row));
                    // The rows of a queue share its key. Three digests of 64
                    // characters in each row would add up with many waiting.
                    self.queues
                        .get_key_value(&queue)
                        .map(|(shared, _)| shared.clone())
                        .unwrap_or_else(|| Arc::new(queue))
                })
        });
        if let Some(queue) = &queue {
            self.queues
                .entry(queue.clone())
                .or_default()
                .insert(row.position());
        } else {
            self.sticky_homes.insert((row.execution_home, run_key));
        }
        self.homes.insert((row.execution_home, run_key));
        self.rows.insert(run_key, Waiting { row, queue });
    }

    /// Forget a run's waiting task, if it has one.
    pub(super) fn remove(&mut self, run_key: &RunKey) {
        self.take(run_key);
    }

    fn take(&mut self, run_key: &RunKey) -> Option<Waiting> {
        let waiting = self.rows.remove(run_key)?;
        let of_home = (waiting.row.execution_home, *run_key);
        self.homes.remove(&of_home);
        if let Some(queue) = &waiting.queue {
            let positions = self
                .queues
                .get_mut(queue)
                .expect("a normal row's queue has an entry");
            positions.remove(&waiting.row.position());
            if positions.is_empty() {
                self.queues.remove(queue);
            }
        } else {
            self.sticky_homes.remove(&of_home);
        }
        Some(waiting)
    }

    pub(super) fn get(&self, run_key: &RunKey) -> Option<&WorkflowDispatchRow> {
        self.rows.get(run_key).map(|waiting| &waiting.row)
    }

    pub(super) fn contains_key(&self, run_key: &RunKey) -> bool {
        self.rows.contains_key(run_key)
    }

    pub(super) fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// Every row, by run key.
    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn values(&self) -> impl Iterator<Item = &WorkflowDispatchRow> {
        self.rows.values().map(|waiting| &waiting.row)
    }

    /// The tasks of one normal queue strictly after `after`, those of a queue
    /// with the same digests included.
    pub(super) fn queue_page(
        &self,
        range: &WorkflowDiscoveryRange,
        after: Option<WorkflowDispatchPosition>,
        limit: NonZeroU32,
    ) -> WorkflowDispatchPage {
        let limit = limit.get() as usize;
        let queue = DigestedQueue::new(range.namespace_id, &range.routing, range.lookup_keys());
        let from = after.map_or(Bound::Unbounded, Bound::Excluded);
        let candidates: Vec<_> = self
            .queues
            .get(&queue)
            .into_iter()
            .flat_map(|positions| positions.range((from, Bound::Unbounded)))
            .inspect(|_| look_at_row())
            .take(limit)
            .map(|position| self.ordered(&position.run_key).clone())
            .collect();
        WorkflowDispatchPage {
            last_examined: candidates.last().map(WorkflowDispatchRow::position),
            exhausted: candidates.len() < limit,
            candidates,
        }
    }

    /// The runs of one execution home that have a waiting task, strictly after
    /// `after`.
    pub(super) fn home_page(
        &self,
        home: ShardId,
        after: Option<RunKey>,
        limit: NonZeroU32,
    ) -> Vec<RunKey> {
        of_home(&self.homes, home, after)
            .take(limit.get() as usize)
            .collect()
    }

    /// The sticky tasks of one execution home strictly after `after`, at most
    /// [`STICKY_WORKFLOW_PAGE_LIMIT`].
    pub(super) fn sticky_page(
        &self,
        home: ShardId,
        after: Option<RunKey>,
        limit: NonZeroU32,
    ) -> StickyWorkflowDispatchPage {
        let limit = limit.get().min(STICKY_WORKFLOW_PAGE_LIMIT) as usize;
        let candidates: Vec<_> = of_home(&self.sticky_homes, home, after)
            .take(limit)
            .map(|run_key| self.ordered(&run_key).clone())
            .collect();
        StickyWorkflowDispatchPage {
            last_examined: candidates.last().map(|row| row.incarnation.run_key),
            exhausted: candidates.len() < limit,
            candidates,
        }
    }

    fn ordered(&self, run_key: &RunKey) -> &WorkflowDispatchRow {
        self.get(run_key).expect("an order holds only stored rows")
    }
}

impl FromIterator<WorkflowDispatchRow> for WorkflowDispatchRows {
    fn from_iter<I: IntoIterator<Item = WorkflowDispatchRow>>(rows: I) -> Self {
        let mut all = Self::default();
        for row in rows {
            all.insert(row);
        }
        all
    }
}

fn of_home(
    order: &BTreeSet<(ShardId, RunKey)>,
    home: ShardId,
    after: Option<RunKey>,
) -> impl Iterator<Item = RunKey> {
    let from = after.map_or(Bound::Included((home, RunKey(Uuid::nil()))), |after| {
        Bound::Excluded((home, after))
    });
    order
        .range((from, Bound::Included((home, RunKey(Uuid::max())))))
        .inspect(|_| look_at_row())
        .map(|(_, run_key)| *run_key)
}

#[cfg(test)]
impl Entries for WorkflowDispatchRows {
    fn entries(&self) -> usize {
        self.rows.len() + self.queues.len() + self.homes.len() + self.sticky_homes.len()
    }

    fn moved_at_once(&self) -> usize {
        self.rows.moved_at_once()
    }
}

/// Lets a test count the rows that a page looks at.
pub(super) fn look_at_row() {
    #[cfg(test)]
    crate::read_work::row();
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{derive_workflow_dispatch, memory::projection_accumulator_tests::fresh_transition};

    #[test]
    fn the_rows_of_a_queue_share_one_key() {
        let state = fresh_transition(RunKey(Uuid::from_u128(1))).next_state;
        let first = derive_workflow_dispatch(&state, ShardId(0)).unwrap();
        let mut second = first.clone();
        second.incarnation.run_key = RunKey(Uuid::from_u128(2));
        let runs = [first.incarnation.run_key, second.incarnation.run_key];
        let rows = WorkflowDispatchRows::from_iter([first, second]);
        assert_eq!(rows.queues.len(), 1, "both wait in one queue");
        let key = |run: &RunKey| rows.rows[run].queue.as_ref().unwrap();
        assert!(Arc::ptr_eq(key(&runs[0]), key(&runs[1])));
    }
}
