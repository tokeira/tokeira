//! What memory knows: the runs, what the log still needs for each of them, and the locks.
//!
//! There is one [`Table`] for each log. A record gets into it in one way only, [`Table::apply`].
//! The writer calls it when an append is durable, and a start calls it for what it reads. So a
//! run is the same before and after a restart.
//!
//! **Unknown isn't absent.** Memory has the runs that still have something to do, those of the logs'
//! tails, and those that somebody has asked for not long ago. A run or a workflow ID that it doesn't
//! know may be in the store. So nobody takes "not here" for an answer: [`Logs`] finds a run and the
//! last run of an ID, wherever they are. How finished runs go is in `idle`.
//!
//! [`Logs`]: crate::serving::Logs
//!
//! # What the log is needed for
//!
//! The log has to keep each change of a run until a copy of the run covers it. A copy is taken
//! while the run goes on, so it can be older than the run's last change. Then the changes after
//! it are still needed, and no others. Memory therefore keeps for each of these where it begins
//! and how long it is. The run whose oldest one lies furthest back is the one that holds the
//! log's beginning ([`Table::oldest_needed`]).
//!
//! # What a finished run owes
//!
//! A workflow that has finished can still have to report to its parent, to end its children or to
//! make its callbacks. Its last change has left a task for each of these, and most workflows leave
//! none. The code that carries them out says when it is through ([`Table::settle`]). The record
//! that visibility gets is a debt of its own, because it is nearly always paid within a second or
//! two ([`Table::visibility_written`]). Both say so to memory only. A restart finds out by the
//! copy: one among the finished runs says that the first kind is paid. Until there is one, the
//! next server does the work again.
//!
//! # Runs that a tail has only in part
//!
//! A tail can begin after the start of a run. Then its first record of the run is a change, and
//! the rest is in a copy. Such a run is [`Stage::Cut`] and holds its changes as they are in the
//! log, until [`Table::load`] puts them on top of the copy. A server that has only just started
//! can answer for all other runs before that.
//!
//! # What the store has
//!
//! The log also says what the appends did to the other tables. So memory knows for each of its
//! runs the copy and its parts, those of a copy that isn't complete among them, and for each
//! workflow ID which run the ID's row names. Between two appends that is exactly what the store
//! has, and the writer decides by it what the next append does.
//!
//! # Locks
//!
//! They are always taken in this order:
//!
//! 1. **A workflow that calls others, or that closes** ([`Residents::calling`],
//!    [`Residents::closing`]). A run doesn't close while one of its calls to other runs is under
//!    way. Nobody has two of them, and nobody waits for one with a lock from below.
//! 2. **The locks of workflow IDs** ([`Residents::lock`]). A caller has one from before it looks
//!    at a run until its change is durable and applied, and so over many `await`s. What it
//!    decided by is then still true when the log takes the change. Who needs several takes them
//!    in one call, which goes by their numbers and takes none twice. So no two callers can wait
//!    for each other. All of them belong to one log, as a change does, and nobody asks for
//!    those of another one meanwhile. They travel with the change to the writer, which lets
//!    them go once it has applied it. A caller that is gone by then would let them go too
//!    early.
//! 3. **The table of one log** ([`Residents::table`]). It is held for a few steps, never over an
//!    `await`, and never together with that of another log.
//!
//! The writer waits for no lock of a workflow ID. So a caller that has one can wait for it. The
//! queue of [`LastRuns`] has a lock inside, which is like that of a table: held for a few steps,
//! with nothing else taken meanwhile. The list of the reads of runs has one as well, which comes
//! before that of a table.

use std::{
    collections::{BTreeSet, HashMap, VecDeque},
    fmt,
    sync::{Arc, Mutex, MutexGuard},
};

use bytes::Bytes;
use tokeira_chasm::ExecutionKey;
use tokeira_storage::fast_path::{DeleteRun, IdHash, LOGS, PartKey};
use tokeira_types::{RunKey, spread::dsql_spread_uuid};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

use crate::{
    callback::delivery_archetype,
    record::{
        Change, Create, NodeChange, Nodes, ROOT, Record, RecordError, StoredCopy, Whole, has_ended,
    },
    writer::WriteError,
};

mod calls;
mod found;
mod idle;
mod last_runs;
mod needed;
mod tail;
#[cfg(test)]
mod tests;

use calls::Calls;
pub use calls::Hold;
use found::{Found, Places};
pub(crate) use found::{Order, version_of};
use idle::Idle;
pub(crate) use idle::lock_of_deliveries;
pub use last_runs::{LastRuns, StoreUnavailable};
pub use tail::Tail;

/// How many locks the workflow IDs of one log share. At high rates some 1,800 are held at any
/// moment in all logs together, and two IDs that share one wait for each other.
const LOCKS: usize = 16_384;

/// What memory knows of all logs.
pub struct Residents {
    tables: [Mutex<Table>; LOGS as usize],
    /// Each log has its own. Whoever waits for one hears when that log takes no changes, and
    /// would hear nothing if the change that has the lock were in another log.
    locks: [Box<[Arc<AsyncMutex<()>>]>; LOGS as usize],
    calls: Calls,
    /// How many bytes the runs of one log may take that memory can do without.
    most_idle_bytes: usize,
}

impl fmt::Debug for Residents {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Residents").finish_non_exhaustive()
    }
}

/// As on a server with little memory ([`Residents::new`]).
impl Default for Residents {
    fn default() -> Self {
        Self::new(0)
    }
}

/// Some workflow IDs that nobody else can do anything with. They are let go when this and all its
/// clones are dropped. The writer has one of them with a change, until that is applied. If the
/// caller keeps another, the next change also waits until those who wait for this one are told.
#[derive(Clone, Debug)]
pub struct IdGuard {
    _locks: Arc<[OwnedMutexGuard<()>]>,
    _closing: Option<Arc<Hold>>,
}

impl IdGuard {
    /// This with the whole of its workflow, for a change that closes its run.
    #[must_use]
    pub fn closes_with(self, closing: Hold) -> Self {
        Self {
            _closing: Some(Arc::new(closing)),
            ..self
        }
    }
}

impl Residents {
    /// One in which the runs of a log that memory can do without take so many bytes at most.
    pub(crate) fn with_bound(most_idle_bytes: usize) -> Self {
        Self {
            tables: Default::default(),
            locks: std::array::from_fn(|_| (0..LOCKS).map(|_| Arc::default()).collect()),
            calls: Calls::default(),
            most_idle_bytes,
        }
    }

    /// The table of `log`.
    ///
    /// # Panics
    ///
    /// If a panic has left the table half changed.
    pub fn table(&self, log: u8) -> MutexGuard<'_, Table> {
        self.tables[usize::from(log)]
            .lock()
            .expect("no change of a table panics")
    }

    /// Wait until nobody else has any of `ids`, and take them. `log` is the one that their runs
    /// belong to. The module's documentation says for how long, and in which order with other
    /// locks.
    pub async fn lock(&self, log: u8, ids: &[IdHash]) -> IdGuard {
        let mut places: Vec<_> = ids.iter().copied().map(place).collect();
        places.sort_unstable();
        places.dedup();
        let mut locks = Vec::with_capacity(places.len());
        for place in places {
            let lock = self.locks[usize::from(log)][place].clone();
            locks.push(lock.lock_owned().await);
        }
        IdGuard {
            _locks: locks.into(),
            _closing: None,
        }
    }

    /// Wait until no close of the workflow `id` is under way, and hold off the next one. A run has
    /// this from before it decides to do something to another run until it has recorded how that
    /// went.
    pub async fn calling(&self, id: IdHash) -> Hold {
        self.calls.share(id).await
    }

    /// Wait until no call of the workflow `id` to other runs is under way, and hold off further
    /// ones. The lock of the ID comes after this ([`IdGuard::closes_with`]).
    ///
    /// # Errors
    ///
    /// If one of the calls can't go on, and why.
    pub async fn closing(&self, id: IdHash) -> Result<Hold, WriteError> {
        self.calls.whole(id).await
    }

    /// [`Self::closing`] for somebody who has other work if he would have to wait. `None` then.
    pub(crate) fn closing_now(&self, id: IdHash) -> Option<Hold> {
        self.calls.whole_now(id)
    }

    /// How many calls and closes of the workflow `id` there are, with those that wait for others
    /// of them.
    #[cfg(test)]
    pub(crate) fn under_way(&self, id: IdHash) -> usize {
        self.calls.holders(id)
    }
}

/// The lock that `id` has among those of its log.
pub(crate) fn place(id: IdHash) -> usize {
    let (_, low) = id.0.as_u64_pair();
    // The remainder is far below what a `usize` holds.
    (low % LOCKS as u64) as usize
}

/// The key of a workflow ID in memory and in the store's table of last runs. `archetype` is the
/// kind of its executions.
///
/// The store keeps it, so it must stay the same for ever.
#[must_use]
pub fn id_hash(namespace_id: &str, archetype: u32, workflow_id: &str) -> IdHash {
    IdHash(dsql_spread_uuid(&[
        b"fast path last run",
        namespace_id.as_bytes(),
        &archetype.to_be_bytes(),
        workflow_id.as_bytes(),
    ]))
}

/// A run that stays in memory while somebody uses it, unless it is deleted. Dropping this and its
/// clones takes no lock.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Pinned {
    /// A share in `Resident::pins` of the run that was pinned. It counts for no other one, not
    /// even for one with the same key that comes after a deletion.
    _share: Arc<()>,
}

/// What a durable record says doesn't fit what memory has. Memory and the log have parted, and
/// the server can't go on with either.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Mismatch {
    /// The record itself, or a node.
    #[error(transparent)]
    Record(#[from] RecordError),
    /// The record is about another version of the run.
    #[error("a record is about version {version} of run {}, which has {found} here", .run.0)]
    Version {
        /// The run.
        run: RunKey,
        /// The version that the record makes or names.
        version: u64,
        /// The run's version in memory.
        found: u64,
    },
    /// A run has no root, so nobody can say what it is.
    #[error("run {} has no root", .0.0)]
    NoRoot(RunKey),
    /// A change or a deletion is wrong about whether its run ends with it, or about what the run
    /// had then ([`Change::closes`], [`Record::Deleted`]). The count of what runs would be wrong
    /// from then on.
    #[error("a record says of run {} that it {}, but here it {}", .run.0, end(.says), end(.found))]
    End {
        /// The run.
        run: RunKey,
        /// What the record says.
        says: Option<u64>,
        /// The bytes that the run had, if it does end with this record.
        found: Option<u64>,
    },
}

/// What a record does to a run that had so many bytes of data if it ends it.
fn end(bytes: &Option<u64>) -> String {
    bytes.map_or_else(
        || "doesn't end".to_owned(),
        |bytes| format!("ends and had {bytes} bytes of data"),
    )
}

/// How far a run is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Stage {
    /// It runs.
    Running,
    /// It has finished and has left tasks. Only the code that carries them out can say that all of
    /// them are done ([`Table::settle`]).
    Owing,
    /// It has finished and owes nothing, but perhaps the record that visibility gets
    /// ([`Resident::owes_visibility`]).
    Settled,
    /// Memory has none of it but what the tail said, and its copy in the store isn't loaded yet.
    Cut {
        /// Its changes, as they are in the log.
        changes: Vec<Bytes>,
    },
    /// Its copy can't be read, for this reason.
    Aside(Arc<str>),
}

/// A change that the log still has to keep.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Uncovered {
    /// From which segment on the log has to be kept for it.
    from: u64,
    /// How many bytes it takes there. 0 for a record of the whole run
    /// ([`Resident::uncovered_bytes`]).
    bytes: usize,
    /// How many bytes of its data the root still begins with ([`NodeChange::keep`]).
    keep: u32,
}

/// How much of its data the root keeps with `changes`, each of which is a change of a run.
fn kept(changes: &[NodeChange<'_>]) -> u32 {
    let root = changes.iter().find(|change| change.path == ROOT);
    root.map_or(0, |root| root.keep)
}

/// What a run takes in memory beside the bytes of its data: its keys, its maps, its timers and
/// its waiting tasks. A bound on memory that counted only the data would let in several times as
/// many small runs as fit.
///
/// It was measured in a release build with 100,000 workflows, each with 0.6 to 2 KiB of data. One
/// that waits for a timer takes 4.7 KiB beside them, for a worker 5.4 KiB, and for an activity
/// 5.6 KiB. More of any of these in one run takes more, and that isn't counted.
pub const RUN_BYTES: usize = 6 * 1024;

/// What memory knows of one run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Resident {
    /// `None` for a run that is cut. Only the first change and the copy say it.
    key: Option<ExecutionKey>,
    version: u64,
    nodes: Nodes,
    /// The changes that no copy covers, one for each version up to the newest.
    uncovered: VecDeque<Uncovered>,
    /// The `Stored` record that says that the visibility record is still to be written: from
    /// which segment on the log has it, and how many bytes it takes.
    visibility_owed: Option<(u64, usize)>,
    /// Whether the visibility record of this run's end is written.
    visibility_written: bool,
    copy: Option<StoredCopy>,
    /// Parts of a copy that isn't complete, by version and number. All of them have one version.
    loose_parts: Vec<(u64, u16)>,
    /// The number after the last segment of the log when the store refused its rows. 0 if it
    /// hasn't.
    refused_at: u64,
    /// Whether a later run of its workflow ID has begun. That one can be gone again. A run that
    /// is cut is known to have this only from what the tail says, and its copy can be of a time
    /// when it was still the last one.
    followed: bool,
    stage: Stage,
    /// The version that this server has found it with. `None` if it began here.
    found: Option<u64>,
    /// Whether nobody has handed out yet what it owed then ([`Table::hand_out`]).
    has_to_go_out: bool,
    /// The bytes of its data.
    bytes: usize,
    /// Shared with everybody who has pinned the run. New shares are only made under the lock of
    /// the table, so whoever has that and finds no other share can let the run go.
    pins: Arc<()>,
    /// The number of its last use while it is among the runs that memory can do without, and
    /// otherwise 0.
    used: u64,
    /// The deliveries of its callbacks, once somebody has looked for them. `Some(None)` if there
    /// are none ([`Table::has_deliveries`]).
    deliveries: Option<Option<Pinned>>,
}

impl Resident {
    fn new(version: u64, stage: Stage) -> Self {
        Self {
            key: None,
            version,
            nodes: Nodes::new(),
            uncovered: VecDeque::new(),
            visibility_owed: None,
            visibility_written: false,
            copy: None,
            loose_parts: Vec::new(),
            refused_at: 0,
            followed: false,
            stage,
            found: None,
            has_to_go_out: false,
            bytes: 0,
            pins: Arc::default(),
            used: 0,
            deliveries: None,
        }
    }

    /// A run of which the tail has only a part.
    fn cut(version: u64) -> Self {
        let changes = Vec::new();
        Self::new(version, Stage::Cut { changes })
    }

    /// Whose run it is. `None` while its copy isn't loaded.
    #[must_use]
    pub fn key(&self) -> Option<&ExecutionKey> {
        self.key.as_ref()
    }

    /// The version that its last durable change gave it.
    #[must_use]
    pub fn version(&self) -> u64 {
        self.version
    }

    /// Its nodes as of that change. Empty while its copy isn't loaded.
    #[must_use]
    pub fn nodes(&self) -> &Nodes {
        &self.nodes
    }

    /// How far it is.
    #[must_use]
    pub fn stage(&self) -> &Stage {
        &self.stage
    }

    /// Whether nothing has changed it since this server has it, so that it is what an earlier one
    /// has left. Then its data can have what only that server's memory had the rest of.
    #[must_use]
    pub fn inherited(&self) -> bool {
        self.found == Some(self.version)
    }

    /// This server has found it as it is.
    fn is_found(&mut self) {
        self.found = Some(self.version);
        self.has_to_go_out = true;
    }

    /// Its newest copy in the store. Nobody knows of one that lies before the tail until it is
    /// loaded.
    #[must_use]
    pub fn copy(&self) -> Option<&StoredCopy> {
        self.copy.as_ref()
    }

    /// Parts in the store that no copy names, each with the version that wrote it. That is the
    /// same for all of them: the first parts of another version take these away.
    #[must_use]
    pub fn loose_parts(&self) -> &[(u64, u16)] {
        &self.loose_parts
    }

    /// All parts that the store is known to have of it, those of its copy and the loose ones.
    pub(crate) fn stored_parts(&self) -> impl Iterator<Item = PartKey> {
        let copy = self.copy.iter().flat_map(StoredCopy::part_keys);
        let loose = self.loose_parts.iter();
        copy.chain(loose.map(|(version, part)| PartKey {
            part: *part,
            version: *version,
        }))
    }

    /// The bytes of its data. The change that ends the run says how many there were before it.
    pub(crate) fn data_bytes(&self) -> usize {
        self.bytes
    }

    /// What it takes in memory: the bytes of its data, and [`RUN_BYTES`] for everything else.
    #[must_use]
    pub fn bytes(&self) -> usize {
        RUN_BYTES + self.bytes
    }

    /// Make the nodes what `changes` say, and the stage what the root says then.
    fn put(&mut self, run: RunKey, changes: Vec<NodeChange<'_>>) -> Result<(), Mismatch> {
        for change in changes {
            let (before, after) = (change.bytes_before(), change.bytes_after());
            change.apply(&mut self.nodes)?;
            self.bytes = self.bytes - before + after;
        }
        let root = &self.nodes.get(ROOT).ok_or(Mismatch::NoRoot(run))?.metadata;
        self.stage = if !has_ended(root) {
            Stage::Running
        } else if root.outbox.side_effect_tasks.is_empty() {
            Stage::Settled
        } else {
            Stage::Owing
        };
        Ok(())
    }

    /// Its copy as it is now is among the finished runs, so an earlier look has found that it owes
    /// nothing. The log would say so if its visibility record were still owed.
    fn is_settled(&mut self) {
        if matches!(self.stage, Stage::Owing | Stage::Settled) {
            self.stage = Stage::Settled;
            self.visibility_written |= self.visibility_owed.is_none();
        }
    }

    /// Take in a change. The run isn't cut.
    fn change(&mut self, change: Change<'_>) -> Result<(), Mismatch> {
        let (run, says) = (change.run, change.closes);
        let (ran, had) = (self.stage == Stage::Running, self.bytes);
        self.put(run, change.nodes)?;
        let ends = ran && self.stage != Stage::Running;
        let found = ends.then_some(had as u64);
        if says != found {
            return Err(Mismatch::End { run, says, found });
        }
        Ok(())
    }

    /// The kind of execution that it is. `None` if memory doesn't know that yet.
    pub(crate) fn archetype(&self) -> Option<u32> {
        Some(self.nodes.get(ROOT)?.metadata.component_type_id)
    }

    /// Whether the tail has said nothing yet of what the run is.
    fn is_bare(&self) -> bool {
        matches!(&self.stage, Stage::Cut { changes } if changes.is_empty())
    }

    /// The log says that the run once had `version`.
    fn had(&mut self, run: RunKey, version: u64) -> Result<(), Mismatch> {
        if self.is_bare() {
            // A tail can begin with the copy of one version and go on after a later one, if a
            // newer copy covers what is between. So this is no more than a lower bound.
            self.version = self.version.max(version);
        }
        if self.version < version {
            return Err(self.other_than(run, version));
        }
        Ok(())
    }

    fn other_than(&self, run: RunKey, version: u64) -> Mismatch {
        Mismatch::Version {
            run,
            version,
            found: self.version,
        }
    }

    /// The log can do without the changes up to `version`, which the run has had.
    fn cover(&mut self, version: u64) {
        let newer = usize::try_from(self.version - version).unwrap_or(usize::MAX);
        let covered = self.uncovered.len().saturating_sub(newer);
        self.uncovered.drain(..covered);
        if let Stage::Cut { changes } = &mut self.stage {
            for change in changes.drain(..covered) {
                self.bytes -= change.len();
            }
        }
    }
}

/// The last run of a workflow ID.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LastRun {
    /// The run.
    pub run: RunKey,
    /// The run that the ID's row in the store names, if there is one. That is this run once a
    /// copy of it is stored, and an earlier one until then.
    ///
    /// It is never a guess. Whoever begins a run of an ID that memory doesn't know has asked the
    /// store before.
    pub row: Option<RunKey>,
}

/// What memory knows of one log.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Table {
    runs: HashMap<RunKey, Resident>,
    ids: HashMap<IdHash, LastRun>,
    /// For each [`LastRun::row`] the workflow ID. A deletion says only the run, and that one can
    /// be in no memory.
    named: HashMap<RunKey, IdHash>,
    /// The runs that the log is still needed for, by where.
    needed: BTreeSet<(u64, RunKey)>,
    /// Those that have nothing to do any more, while their copies are still among those that do, by
    /// [`Resident::refused_at`].
    to_move: BTreeSet<(u64, RunKey)>,
    /// How many bytes the `Stored` records take that say that a visibility record is owed.
    visibility_owed: usize,
    /// Those that a start has found and that still have something to hand out. Only a start needs
    /// it, and it is empty afterwards.
    found: Found,
    /// Those that memory can do without.
    idle: Idle,
    /// Those that somebody reads from the store at the moment, each with whether it has left
    /// memory since then.
    reading: HashMap<RunKey, bool>,
    /// Whether a start is still reading the log.
    reads: bool,
    /// How much the log holds.
    pub tail: Tail,
}

impl Table {
    /// What is known of `run`. `None` doesn't say that there is no such run.
    #[must_use]
    pub fn get(&self, run: RunKey) -> Option<&Resident> {
        self.runs.get(&run)
    }

    /// Whether memory has all of `run`, and not only what the tail says of it.
    pub(crate) fn has_whole(&self, run: RunKey) -> bool {
        self.get(run).is_some_and(|run| run.key.is_some())
    }

    /// The runs whose copies aren't loaded yet, in no order.
    pub(crate) fn cut(&self) -> impl Iterator<Item = RunKey> {
        let runs = self.runs.iter();
        let cut = runs.filter(|(_, run)| matches!(run.stage, Stage::Cut { .. }));
        cut.map(|(run, _)| *run)
    }

    /// All runs that memory knows, in no order.
    pub fn runs(&self) -> impl Iterator<Item = (RunKey, &Resident)> {
        self.runs.iter().map(|(run, resident)| (*run, resident))
    }

    /// The last run of a workflow ID. `None` doesn't say that there is none.
    #[must_use]
    pub fn last_run(&self, id: IdHash) -> Option<LastRun> {
        self.ids.get(&id).copied()
    }

    /// What the store has of a run that is to be deleted. `read` is what the caller has read
    /// there. It counts as far as memory doesn't have the run. That is no older than the truth,
    /// because the store's rows of a run change only while memory has the run.
    ///
    /// The row of the workflow ID goes with the ID's last run whichever run it names, and with
    /// an earlier run only if it names that one. Memory knows which run the row of a last run
    /// names, so for the store both are the same question.
    pub(crate) fn rows_of(&self, read: &DeleteRun) -> DeleteRun {
        let (run, mut rows) = (read.run, read.clone());
        let Some(resident) = self.runs.get(&run) else {
            return rows;
        };
        // Of a run that is cut memory may not know the copy, and only the caller has seen it.
        if resident.copy.is_some() || resident.key.is_some() {
            rows.copy = resident.copy.as_ref().map(StoredCopy::table);
            rows.parts.clear();
        }
        for part in resident.stored_parts() {
            if !rows.parts.contains(&part) {
                rows.parts.push(part);
            }
        }
        if let Some(id) = id_of(resident) {
            let named = match self.last_run(id) {
                Some(last) if last.run == run => last.row,
                Some(last) => last.row.filter(|named| *named == run),
                None => Some(run),
            };
            rows.last_run = named.map(|named| (id, named));
        }
        rows
    }

    /// Take in a durable record. `from` says from which segment on the log has to be kept so
    /// that it still has it. The records of a log come one after the other, in its order.
    ///
    /// # Errors
    ///
    /// If the record doesn't fit what is here. The table is then of no use any more.
    pub fn apply(&mut self, from: u64, frame: &Bytes) -> Result<(), Mismatch> {
        let bytes = frame.len();
        let record = Record::read(frame)?;
        let is_whole = matches!(record, Record::Whole(_));
        let whole = if is_whole { bytes as u64 } else { 0 };
        self.tail.count(record.adds(), whole);
        match record {
            Record::Change(change) => self.change(from, bytes, frame, change),
            Record::Create(create) => self.create(from, bytes, create),
            Record::CloseAndStart { close, start } => {
                // Both runs need the frame. Each byte counts for one of them, so that all of
                // what is uncovered never adds up to more than the log has.
                let closing = close.nodes.iter().filter_map(|node| node.rest);
                let closing = closing.map(<[u8]>::len).sum();
                let closed = close.run;
                self.change(from, closing, frame, close)?;
                self.create(from, bytes - closing, start)?;
                // The new run may not know the one before by its workflow ID, if that one is cut.
                if let Some(closed) = self.runs.get_mut(&closed) {
                    closed.followed = true;
                }
                Ok(())
            }
            Record::StoredPart {
                run,
                version,
                parts,
            } => self.update(run, version, |resident| {
                // The append that brought these took away those of all other versions.
                resident.loose_parts.retain(|(of, _)| *of == version);
                let parts = parts.into_iter().map(|part| (version, part));
                resident.loose_parts.extend(parts);
            }),
            Record::Stored {
                run,
                copy,
                last_run,
                visibility_owed,
            } => {
                let owed = visibility_owed.then_some((from, bytes));
                self.stored(run, copy, last_run, owed)
            }
            Record::Whole(whole) => self.whole(from, whole),
            Record::Deleted { run, ran: says, .. } => {
                // Of a run that is cut, or not here at all, nobody can say it but the caller.
                if let Some(resident) = self.get(run).filter(|run| run.key.is_some()) {
                    let runs = resident.stage == Stage::Running;
                    let found = runs.then_some(resident.bytes as u64);
                    if says != found {
                        return Err(Mismatch::End { run, says, found });
                    }
                }
                // The row of its workflow ID went with it, if it named this run. That can be so
                // although a later run has the ID.
                if let Some(id) = self.named.get(&run).copied()
                    && let Some(last) = self.last_run(id)
                {
                    self.know(id, Some(LastRun { row: None, ..last }));
                }
                self.leave(run);
                Ok(())
            }
        }
    }

    /// Put the copy of a run into memory, and on top of it what the tail has said since.
    /// `nodes` are those of `copy`. Nothing changes if memory has the run already.
    ///
    /// A run that still ran when it was copied is known to be the last one of its workflow ID
    /// from then on, unless the tail has a later one. Of one that had finished by then nobody
    /// can say that without a look into the store.
    ///
    /// # Errors
    ///
    /// If the tail begins after a change that isn't in the copy, or doesn't fit it. The run
    /// stays as it was.
    pub fn load(
        &mut self,
        run: RunKey,
        key: ExecutionKey,
        copy: StoredCopy,
        nodes: Nodes,
    ) -> Result<(), Mismatch> {
        let mut resident = match self.runs.get(&run) {
            None => Resident::new(copy.version, Stage::Owing),
            Some(cut) if matches!(cut.stage, Stage::Cut { .. }) => cut.clone(),
            Some(_) => return Ok(()),
        };
        resident.had(run, copy.version)?;
        resident.cover(copy.version);
        let changes = match &mut resident.stage {
            Stage::Cut { changes } => std::mem::take(changes),
            _ => Vec::new(),
        };
        if resident.version - copy.version != changes.len() as u64 {
            return Err(resident.other_than(run, copy.version));
        }

        let data = nodes.values().filter_map(|node| node.data.as_ref());
        resident.bytes = data.map(Vec::len).sum();
        resident.key = Some(key);
        resident.nodes = nodes;
        let is_settled = copy.finished;
        resident.copy = Some(copy);
        resident.put(run, Vec::new())?;
        if is_settled {
            resident.is_settled();
        }
        // As long as a run runs, no other can have its workflow ID. So the ID's row was written
        // with this copy, and it names the run until a later one has come.
        let was_last = resident.stage == Stage::Running && !resident.followed;
        for frame in &changes {
            let (Record::Change(change) | Record::CloseAndStart { close: change, .. }) =
                Record::read(frame)?
            else {
                unreachable!("a run that is cut keeps only its changes");
            };
            resident.change(change)?;
        }
        resident.is_found();
        if was_last
            && let Some(id) = id_of(&resident)
            && !self.ids.contains_key(&id)
        {
            let row = Some(run);
            self.know(id, Some(LastRun { run, row }));
        }
        self.replace(run, resident);
        Ok(())
    }

    /// Say that everything is done that `run` has left tasks for. Nothing changes if it still runs.
    /// The caller knows that none of its changes is on the way.
    pub fn settle(&mut self, run: RunKey) {
        self.tell(run, |resident| {
            if resident.stage == Stage::Owing {
                resident.stage = Stage::Settled;
            }
        });
    }

    /// Say that the visibility record of a finished run is written. The log doesn't need the
    /// record any more that says it was owed.
    pub fn visibility_written(&mut self, run: RunKey) {
        self.tell(run, |resident| {
            resident.visibility_owed = None;
            resident.visibility_written = true;
        });
    }

    /// Say that the copy of `run` can't be read, and why. Memory may not know the run yet.
    pub fn set_aside(&mut self, run: RunKey, why: &str) {
        self.runs.entry(run).or_insert_with(|| Resident::cut(0));
        self.tell(run, |resident| resident.stage = Stage::Aside(why.into()));
    }

    /// Change what is known of a run beside what the log says.
    fn tell(&mut self, run: RunKey, change: impl FnOnce(&mut Resident)) {
        if let Some(resident) = self.runs.get_mut(&run) {
            let before = resident.places(self.reads);
            change(resident);
            let after = resident.places(self.reads);
            self.move_places(run, before, after);
        }
    }

    fn change(
        &mut self,
        from: u64,
        bytes: usize,
        frame: &Bytes,
        change: Change<'_>,
    ) -> Result<(), Mismatch> {
        let (run, version) = (change.run, change.version);
        let last = version.saturating_sub(1);
        // A tail that begins after the start of a run says no more than its changes.
        let resident = self.runs.entry(run).or_insert_with(|| Resident::cut(last));
        if resident.had(run, last).is_err() || resident.version >= version {
            return Err(resident.other_than(run, version));
        }
        let before = resident.places(self.reads);
        let keep = kept(&change.nodes);
        if let Stage::Cut { changes } = &mut resident.stage {
            changes.push(frame.clone());
            resident.bytes += frame.len();
        } else {
            resident.change(change)?;
        }
        resident.version = version;
        let change = Uncovered { from, bytes, keep };
        resident.uncovered.push_back(change);
        if self.reads {
            resident.is_found();
        }
        let after = resident.places(self.reads);
        self.move_places(run, before, after);
        Ok(())
    }

    fn create(&mut self, from: u64, bytes: usize, create: Create<'_>) -> Result<(), Mismatch> {
        let run = create.run;
        if let Some(known) = self.runs.get(&run) {
            return Err(known.other_than(run, 1));
        }
        let mut resident = Resident::new(1, Stage::Running);
        resident.put(run, create.nodes)?;
        let keep = 0;
        resident
            .uncovered
            .push_back(Uncovered { from, bytes, keep });
        resident.key = Some(create.key.into_owned());
        self.begin(run, &resident, create.last_run_row);
        self.replace(run, resident);
        Ok(())
    }

    fn whole(&mut self, from: u64, whole: Whole<'_>) -> Result<(), Mismatch> {
        let (run, version) = (whole.run, whole.version);
        let mut resident = Resident::new(version, Stage::Running);
        // A copy of it as it is now is among the finished runs. So everything was done by then, but
        // perhaps its visibility record. This record doesn't say that, and to write it twice does
        // no harm.
        let copy = whole.copy.as_ref();
        let mut was_settled = copy.is_some_and(|copy| copy.finished && copy.version == version);
        if let Some(known) = self.runs.get_mut(&run) {
            known.had(run, version)?;
            if known.version != version {
                return Err(known.other_than(run, version));
            }
            was_settled |= known.stage == Stage::Settled;
            resident.visibility_written = known.visibility_written;
            resident.pins = known.pins.clone();
            resident.deliveries = known.deliveries.clone();
            resident.followed = known.followed;
            resident.found = known.found;
            resident.has_to_go_out = known.has_to_go_out;
        }
        resident.put(run, whole.nodes)?;
        if was_settled {
            resident.stage = Stage::Settled;
        }
        // The changes since the copy are gone from the log, and nobody knows what they kept.
        let (bytes, keep) = (0, 0);
        resident
            .uncovered
            .push_back(Uncovered { from, bytes, keep });
        resident.key = Some(whole.key.into_owned());
        resident.copy = whole.copy;
        resident.loose_parts = whole.loose_parts;
        if let Some(row) = whole.last_run_row
            && let Some(id) = id_of(&resident)
        {
            self.know(id, Some(LastRun { run, row }));
        }
        self.replace(run, resident);
        Ok(())
    }

    /// `owed` says where the record is, if it says that the run's visibility record is owed.
    fn stored(
        &mut self,
        run: RunKey,
        copy: StoredCopy,
        last_run: bool,
        owed: Option<(u64, usize)>,
    ) -> Result<(), Mismatch> {
        self.update(run, copy.version, |resident| {
            resident.cover(copy.version);
            // Those that the copy doesn't name went when it came.
            resident.loose_parts.clear();
            // It can have been written between the making of this record and now.
            resident.visibility_owed = owed.filter(|_| !resident.visibility_written);
            let is_settled = copy.finished && resident.version == copy.version;
            resident.copy = Some(copy);
            if is_settled {
                resident.is_settled();
            }
            // The copy can be older than the end of the run, and the start of a later one lie
            // between. If that one is gone when this copy is loaded, nothing else says so.
            resident.followed |= !last_run;
        })?;
        let resident = &self.runs[&run];
        let bare = resident.is_bare();
        if last_run
            && let Some(id) = id_of(resident)
            && let Some(last) = self.last_run(id)
        {
            let row = Some(run);
            self.know(id, Some(LastRun { row, ..last }));
        }
        if bare && owed.is_none() {
            // Everything that the tail said of this run is in its copy, and nothing is left to
            // do. It is read from the store when somebody asks for it.
            self.leave(run);
        }
        Ok(())
    }

    /// `run` is the last one of its workflow ID from now on, and `row` is the run that the ID's
    /// row names.
    fn begin(&mut self, run: RunKey, resident: &Resident, row: Option<RunKey>) {
        let Some(id) = id_of(resident) else {
            return;
        };
        // Memory may have the run before only in part, and then not know that it had the ID. If
        // it was the last one when it was stored, the row names it. If it is stored later than
        // this, its `Stored` record says that it wasn't.
        let before = self.last_run(id).map(|last| last.run).or(row);
        if let Some(before) = before.and_then(|before| self.runs.get_mut(&before)) {
            before.followed = true;
        }
        self.know(id, Some(LastRun { run, row }));
    }

    /// `last` is what is known of a workflow ID from now on.
    fn know(&mut self, id: IdHash, last: Option<LastRun>) {
        let before = match last {
            Some(last) => self.ids.insert(id, last),
            None => self.ids.remove(&id),
        };
        if let Some(named) = before.and_then(|before| before.row) {
            self.named.remove(&named);
        }
        if let Some(named) = last.and_then(|last| last.row) {
            self.named.insert(named, id);
        }
    }

    /// Change what is known of a run that has had `version`, and keep the order of what is
    /// needed. A run that memory doesn't know is one that the tail has cut.
    fn update(
        &mut self,
        run: RunKey,
        version: u64,
        change: impl FnOnce(&mut Resident),
    ) -> Result<(), Mismatch> {
        let resident = self
            .runs
            .entry(run)
            .or_insert_with(|| Resident::cut(version));
        resident.had(run, version)?;
        let before = resident.places(self.reads);
        change(resident);
        let after = resident.places(self.reads);
        self.move_places(run, before, after);
        Ok(())
    }

    fn replace(&mut self, run: RunKey, mut resident: Resident) {
        if self.reads {
            resident.is_found();
        }
        let after = resident.places(self.reads);
        let before = self.runs.insert(run, resident);
        let before = before.map(|before| before.places(self.reads));
        self.move_places(run, before.unwrap_or_default(), after);
    }

    /// `run` isn't in memory any more. If it was the last one of its workflow ID, memory doesn't
    /// know the ID any more either. Gives what memory had of it.
    fn leave(&mut self, run: RunKey) -> Option<Resident> {
        self.has_left(run);
        let resident = self.runs.remove(&run)?;
        self.move_places(run, resident.places(self.reads), Places::default());
        if let Some(id) = id_of(&resident)
            && self.last_run(id).is_some_and(|last| last.run == run)
        {
            self.know(id, None);
        }
        Some(resident)
    }
}

/// The workflow ID of a run, if memory knows it. `None` for deliveries of callbacks.
pub(crate) fn id_of(resident: &Resident) -> Option<IdHash> {
    id_with_a_last_run(resident.key()?, resident.archetype()?)
}

/// The workflow ID of a run that begins. `None` if it has no root, which says of what kind it
/// is, and for deliveries of callbacks.
pub(crate) fn id_of_start(start: &Create<'_>) -> Option<IdHash> {
    let root = start.nodes.iter().find(|node| node.path == ROOT)?;
    id_with_a_last_run(&start.key, root.metadata.component_type_id)
}

/// The workflow ID of `key`, if anybody asks for the last run that it has. Deliveries of callbacks
/// have the ID of their workflow, but whoever wants them asks for the workflow and knows their run
/// ([`crate::callback`]). To keep a row for them would be for nobody.
fn id_with_a_last_run(key: &ExecutionKey, archetype: u32) -> Option<IdHash> {
    let id = || id_hash(&key.namespace_id, archetype, &key.business_id);
    (archetype != delivery_archetype()).then(id)
}
