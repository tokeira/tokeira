//! Puts together what goes into the store as one append.
//!
//! **What an append does to stored rows is decided here, and only here.** Whether a row is new,
//! what a deletion takes with it, and which run the row of a workflow ID names can all change
//! with every append. Only the writer brings appends into memory, and it does so before it puts
//! the next one together. So at this moment, and at no other, memory is exactly what the store
//! has. Whoever queues a change has looked earlier, and can be wrong by now.
//!
//! The copies of runs come first in an append, and the changes after them.
//!
//! # What an append takes away from the beginning of the log
//!
//! Each append trims what the log can do without once it is durable. The copies that it stores
//! itself count for that, and so do its deletions: all of them are in one transaction with the
//! trim. So nothing is trimmed on account of a copy that isn't there, and no append is needed only
//! to trim. What counts are the copies that are in the append in the end, and not those that the
//! source has given ([`Batch::trims`]). If the store takes the append without its copies, the
//! trim is found out anew.

use std::{
    borrow::Cow,
    collections::{BTreeSet, HashMap, HashSet},
    fmt::Debug,
};

use bytes::Bytes;
use tokeira_storage::fast_path::{
    APPEND_BYTES, AppendError, DeleteRun, IdHash, PartKey, Place, RunPart, StoreLastRun, StoreRun,
    TRIM_SEGMENTS, Trim,
};
use tokeira_types::{NamespaceId, RunKey};
use tokio::task::yield_now;

use super::{AT_ONCE, ROWS, Waiting, WriteError, line::Line};
use crate::{
    record::{Frame, Layout, NodeChange, Record, StoredCopy, Whole},
    residents::{Resident, Residents, Table, id_of, id_of_start},
};

/// Says which runs are to be copied into the store with the next append.
///
/// The writer asks when it puts an append together, also when no change waits: then the copies
/// are an append of their own, and the writer asks again after it until there are none
/// ([`Queue::wake`](super::Queue::wake)). It doesn't ask while it sends changes one by one, or
/// if they leave no room.
///
/// The source decides by what memory has then. So it finds out from memory, too, what became of
/// the copies that it gave before.
pub trait CopySource: Debug + Send + Sync {
    /// Whether the log holds so much that its changes have to wait for the copies.
    fn pressure(&self, _log: u8, _residents: &Residents) -> Pressure {
        Pressure::None
    }

    /// The copies for the next append of `log`. What doesn't fit into `room` is left out.
    ///
    /// A run is copied as of a change that is durable. Whether the store has rows for it by now
    /// is not the source's concern. The writer knows, and leaves out a copy of a run that is
    /// gone, is cut, or goes with the same append.
    fn copies(&self, log: u8, residents: &Residents, room: Room) -> Vec<RunCopy>;

    /// The store has refused an append for `why`, and took it without the copies of `runs`. At
    /// least one of these is to blame. If the source gives all of them again as they were, the
    /// next append fails in the same way.
    ///
    /// The writer says the same of a row that it doesn't send, because it is older than the copy
    /// that the store has, names a part which the store doesn't have, or brings one that it
    /// doesn't name ([`RunCopy::Row`]). In each case it asks again, so the source can give another
    /// copy at once.
    fn refused(&self, log: u8, runs: &[RunKey], why: &AppendError);
}

/// How far the copies are behind, and which changes wait for that.
///
/// While some do, the writer first asks for copies. If these cover nothing in the log, or if there
/// are none, waiting wouldn't help, and the changes go as usual.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pressure {
    /// None do.
    None,
    /// One that is larger than an append. It would add too much at once.
    Large,
    /// Each append takes no more bytes of changes than its copies cover.
    All,
}

/// What an append has room for beside its changes.
#[derive(Clone, Copy, Debug)]
pub struct Room {
    /// The bytes that the changes add to the log. Under [`Pressure::All`] this is what those have
    /// that would go if the copies cover enough.
    pub changes: usize,
    /// How many bytes the copies can have, in the log and in the other tables together. That is
    /// less than usual while the store is slow, because all of them have to get through in one
    /// transaction. If they don't, the log takes no more changes.
    pub bytes: usize,
    /// How many rows the copies can have, those that they delete among them.
    pub rows: usize,
}

/// What one append has of a run's copy.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RunCopy {
    /// Parts of a copy that is too large for one append. They count once the row of the same
    /// version comes.
    ///
    /// If parts of another version were left without a row, the writer deletes them with these.
    /// So what a run has in the store never grows with the number of copies that failed. It
    /// also means that a copy can only use parts of the last complete copy, and those that it
    /// has brought itself.
    Parts {
        /// The run.
        run: RunKey,
        /// The version that is being copied. If the store has a copy of that one already, the
        /// writer leaves the parts out.
        version: u64,
        /// The parts, each with its number. Those that memory has among the run's loose parts
        /// ([`Resident::loose_parts`]) with this version are in the store already, and it
        /// doesn't take them twice.
        parts: Vec<(u16, Vec<u8>)>,
    },
    /// The row, which makes the copy complete.
    Row {
        /// The run.
        run: RunKey,
        /// The version that is copied. It can be that of the copy that the store has. If it is
        /// a lower one, the writer refuses the copy ([`CopySource::refused`]).
        version: u64,
        /// The namespace.
        namespace: NamespaceId,
        /// Where the copy goes.
        place: Place,
        /// The run, or what of it isn't in the parts.
        body: Vec<u8>,
        /// Parts that the store doesn't have yet, as in [`Self::Parts`]. All of them are of this
        /// version, and `all_parts` names each at its number. If it doesn't, the writer refuses
        /// the copy ([`CopySource::refused`]): nobody would delete that part any more.
        parts: Vec<(u16, Vec<u8>)>,
        /// The version of each of the copy's parts, as in [`StoredCopy::parts`]: this one, or
        /// that of the same part of the last complete copy. The writer deletes all other parts
        /// of the run.
        ///
        /// A part of this version is in `parts`, or an earlier [`Self::Parts`] has brought it. If
        /// the store doesn't have a part that is named here, the writer refuses the copy
        /// ([`CopySource::refused`]).
        all_parts: Vec<u64>,
        /// What a start decides by, for the row of the run's workflow ID. The writer leaves it
        /// out if a later run has the ID.
        last_run: Vec<u8>,
        /// Whether the visibility record of a finished run still has to be written.
        visibility_owed: bool,
    },
    /// Nothing of the run itself. The record of its last copy goes to the end of the log, because
    /// that is all that the log is still needed for: it says that the visibility record is owed.
    Owed {
        /// The run.
        run: RunKey,
    },
    /// All of a run into the log, because the store refuses its rows. The writer takes it from
    /// memory. It can be larger than an append. Then it goes alone and before the changes that
    /// wait.
    Whole {
        /// The run.
        run: RunKey,
    },
}

impl RunCopy {
    /// The run that this is of.
    #[must_use]
    pub fn run(&self) -> RunKey {
        match self {
            Self::Parts { run, .. }
            | Self::Row { run, .. }
            | Self::Owed { run }
            | Self::Whole { run } => *run,
        }
    }
}

/// What one append makes durable. A single record that is larger than an append takes several.
#[derive(Debug, Default)]
pub(super) struct Batch {
    /// The records of the copies.
    records: Vec<Frame>,
    /// What they are of.
    pub(super) copied: Vec<RunKey>,
    /// The changes, with those who wait for them.
    pub(super) changes: Vec<Waiting>,
    pub(super) stored: Vec<StoreRun>,
    pub(super) parts: Vec<RunPart>,
    pub(super) deleted: Vec<DeleteRun>,
    /// What goes from the beginning of the log.
    pub(super) trim: Option<Trim>,
    /// Whether the source gave a copy that can't be stored, and was told so.
    pub(super) has_refused: bool,
    /// The workflow IDs whose rows are written, and the run that each names from then on.
    named: HashMap<IdHash, RunKey>,
    /// The runs that the log is needed less for once this is durable, and from where on it still
    /// is ([`Table::needed_after`]).
    relieved: HashMap<RunKey, Option<u64>>,
    /// How many bytes of changes the copies cover.
    covered: usize,
    /// How much of an append is used.
    bytes: usize,
    rows: usize,
}

/// What a copy adds.
struct Added {
    record: Frame,
    row: Option<StoreRun>,
    parts: Vec<RunPart>,
    old_parts: Vec<PartKey>,
    /// If the log is needed less for the run then: from where on it still is for changes that this
    /// doesn't cover, and how many bytes those have that it does.
    covers: Option<(Option<u64>, usize)>,
}

/// How many rows the copies of an append have with its changes. The rest is left for the segments
/// that it trims. Otherwise a long row of full appends would store and never trim.
const ROWS_WITH_COPIES: usize = ROWS - TRIM_SEGMENTS;

impl Batch {
    /// The first of the changes in `waiting`, at most `most` and as many as go together, in the
    /// order in which they came. One that is larger than an append goes alone. A deletion that
    /// would leave rows behind is refused.
    pub(super) fn take(waiting: &mut Line, most: usize, log: u8, residents: &Residents) -> Self {
        let mut batch = Self::default();
        batch.take_in(waiting, most, APPEND_BYTES, log, residents);
        batch
    }

    /// Add the first of the changes in `waiting` to the copies that are here, as many as these
    /// cover. None goes before one that has to wait.
    pub(super) fn take_covered(&mut self, waiting: &mut Line, log: u8, residents: &Residents) {
        let most = self.bytes + Layout::SEVERAL_BYTES + self.covered;
        self.take_in(waiting, usize::MAX, most.min(APPEND_BYTES), log, residents);
    }

    /// Add the first of the changes in `waiting` to the copies that are here, until this has `most`
    /// bytes. If the first one doesn't fit, there are none.
    pub(super) fn take_beside(
        &mut self,
        waiting: &mut Line,
        most: usize,
        log: u8,
        residents: &Residents,
    ) {
        self.take_in(waiting, usize::MAX, most, log, residents);
    }

    /// Add the first of the changes in `waiting`, at most `most`, until this has `most_bytes`. If
    /// it is empty, one change goes whatever its size.
    fn take_in(
        &mut self,
        waiting: &mut Line,
        most: usize,
        most_bytes: usize,
        log: u8,
        residents: &Residents,
    ) {
        while self.changes.len() < most
            && let Some(next) = waiting.front()
        {
            let entry = &next.entry;
            let bytes = entry.frame.len() + entry.frame.may_grow();
            let mut rows = 0;
            if let Some(read) = &entry.deletes {
                let table = residents.table(log);
                // Then the run has a copy, and nobody here knows of it.
                if read.copy.is_none() && !table.has_whole(read.run) {
                    let refused = WriteError::CopyUnread(read.run);
                    drop(table);
                    if let Some(deletion) = waiting.pop_front() {
                        deletion.answer(Err(refused));
                    }
                    continue;
                }
                // The copy, and the row of the workflow ID.
                rows = 2 + table.rows_of(read).parts.len();
            }
            if !self.fits(bytes, rows, most_bytes, ROWS) && !self.is_empty() {
                break;
            }
            self.bytes += bytes;
            self.rows += rows;
            self.changes.extend(waiting.pop_front());
        }
    }

    /// Whether so much more still goes into an append of at most `most` bytes and `most_rows` rows.
    fn fits(&self, bytes: usize, rows: usize, most: usize, most_rows: usize) -> bool {
        self.bytes + bytes + Layout::SEVERAL_BYTES <= most && self.rows + rows <= most_rows
    }

    /// The bytes of the rows that go into other tables.
    pub(super) fn row_bytes(&self) -> usize {
        let runs = self.stored.iter().map(row_bytes);
        let parts = self.parts.iter().map(|part| part.body.len());
        runs.chain(parts).sum()
    }

    /// Whether it writes or deletes rows of other tables. All of them go in one transaction. So
    /// does a trim, but that is the same work whatever the size of the append.
    pub(super) fn has_rows(&self) -> bool {
        !(self.stored.is_empty() && self.parts.is_empty() && self.deleted.is_empty())
    }

    /// Whether there is nothing to send.
    pub(super) fn is_empty(&self) -> bool {
        self.records.is_empty() && self.changes.is_empty()
    }

    /// The records in the order in which they go into the log.
    pub(super) fn frames(&self) -> impl Iterator<Item = &Bytes> {
        let changes = self.changes.iter().map(|waiting| &waiting.entry.frame);
        self.records.iter().chain(changes).map(|frame| &**frame)
    }

    /// Whether it has a copy.
    pub(super) fn has_copies(&self) -> bool {
        !self.copied.is_empty()
    }

    /// Whether its copies cover changes in the log, or are parts of one that will. If they don't,
    /// the log takes no more after them than before.
    pub(super) fn makes_room(&self) -> bool {
        self.covered > 0 || !self.parts.is_empty()
    }

    /// The records of the copies, which nobody waits for, and the changes.
    pub(super) fn into_parts(self) -> (Vec<Frame>, Vec<Waiting>) {
        (self.records, self.changes)
    }

    /// The same changes without any copy. What they do to stored rows has to be decided again.
    pub(super) fn without_copies(self) -> Self {
        Self {
            changes: self.changes,
            ..Self::default()
        }
    }

    /// Ask `source` for copies, and take in those with which the append has no more than `most`
    /// bytes. If one can only go alone, the changes go back to where they were, in front of all
    /// in `waiting`. `expected` is how many bytes of changes may still come.
    pub(super) fn add_copies(
        &mut self,
        source: &dyn CopySource,
        log: u8,
        residents: &Residents,
        (most, expected): (usize, usize),
        waiting: &mut Line,
    ) {
        let room = Room {
            changes: self.bytes + expected,
            bytes: most.saturating_sub(self.bytes + Layout::SEVERAL_BYTES),
            rows: ROWS_WITH_COPIES.saturating_sub(self.rows),
        };
        if room.bytes == 0 || room.rows == 0 {
            return;
        }
        let gone = self.changes.iter().filter_map(|change| {
            let read = change.entry.deletes.as_ref()?;
            Some(read.run)
        });
        // An append names each row once.
        let mut named: HashSet<RunKey> = gone.chain(self.copied.iter().copied()).collect();
        for copy in source.copies(log, residents, room) {
            let (run, is_whole) = (copy.run(), matches!(copy, RunCopy::Whole { .. }));
            // A copy that goes with the deletion of its run would stay in the store for ever. Some
            // of the changes that wait may still go with this.
            if named.contains(&run) || waiting.deletes(run) {
                continue;
            }
            let added = match added(copy, log, residents) {
                Ok(Some(added)) => added,
                Ok(None) => continue,
                Err(why) => {
                    source.refused(log, &[run], &why);
                    self.has_refused = true;
                    continue;
                }
            };
            let (bytes, rows) = added.size();
            if self.fits(bytes, rows, most, ROWS_WITH_COPIES) {
                self.bytes += bytes;
                self.rows += rows;
                self.add(run, added);
                named.insert(run);
            } else if is_whole || self.is_empty() {
                // Changes can come without a pause, and this would never find a place beside
                // them. Something that is too large for any append goes alone, too, so that the
                // store says so.
                for change in self.changes.drain(..).rev() {
                    waiting.push_front(change);
                }
                *self = Self {
                    bytes,
                    rows,
                    ..Self::default()
                };
                self.add(run, added);
                return;
            }
        }
    }

    fn add(&mut self, run: RunKey, added: Added) {
        self.copied.push(run);
        self.records.push(added.record);
        if let Some((needed, bytes)) = added.covers {
            self.relieved.insert(run, needed);
            self.covered += bytes;
        }
        if let Some(last_run) = added.row.as_ref().and_then(|row| row.last_run.as_ref()) {
            self.named.insert(last_run.id, run);
        }
        self.stored.extend(added.row);
        self.parts.extend(added.parts);
        if !added.old_parts.is_empty() {
            self.deleted.push(DeleteRun {
                run,
                copy: None,
                parts: added.old_parts,
                last_run: None,
            });
        }
    }

    /// Decide what the changes do to stored rows, and what they say of them.
    ///
    /// Each is held against memory as it is before all of them. That is right because a deletion
    /// and a start of the same workflow ID are never in one append
    /// ([`Entry`](super::Entry)).
    pub(super) async fn decide(&mut self, log: u8, residents: &Residents) {
        for (index, change) in self.changes.iter_mut().enumerate() {
            let entry = &mut change.entry;
            if let Some(read) = &entry.deletes {
                let mut rows = residents.table(log).rows_of(read);
                // If a copy writes the row of the ID, it is that of a later run, and the row
                // names that one when this append is durable.
                rows.last_run = rows.last_run.filter(|(id, _)| !self.named.contains_key(id));
                self.relieved.insert(rows.run, None);
                self.deleted.push(rows);
            } else if entry.frame.may_grow() > 0 {
                let named = |id| match self.named.get(&id) {
                    Some(run) => Some(Some(*run)),
                    None => residents.table(log).last_run(id).map(|last| last.row),
                };
                correct(&mut entry.frame, named);
            }
            if index % AT_ONCE == AT_ONCE - 1 {
                yield_now().await;
            }
        }
    }

    /// Have the append trim what the log can do without once it is durable. `first` is the number
    /// of its first segment. Everything else is decided by then.
    ///
    /// The log never begins after `first`. Whoever looks there for this append finds it.
    pub(super) fn trims(&mut self, log: u8, residents: &Residents, first: u64) {
        let table = residents.table(log);
        let needed = table.needed_after(&self.relieved, first);
        let rows = ROWS.saturating_sub(self.rows);
        self.trim = table.tail.trim(needed, rows.min(TRIM_SEGMENTS) as u64);
    }
}

/// Make the record of a run that begins say which run the row of its workflow ID names.
///
/// The caller has said what it saw when it decided to begin the run. A copy of the run before
/// can have written the row since. If the log had the older answer, the first copy of the new
/// run would take the row for new after a restart. `named` is `None` for an ID that memory
/// doesn't know. Nobody has written its row then, and what the caller has read still counts.
fn correct(frame: &mut Frame, named: impl FnOnce(IdHash) -> Option<Option<RunKey>>) {
    let bytes = Bytes::clone(frame);
    let Ok(mut record) = Record::read(&bytes) else {
        // Memory can't take it in either, and that ends the fast path with a reason.
        return;
    };
    let (Record::Create(start) | Record::CloseAndStart { start, .. }) = &mut record else {
        return;
    };
    let named = id_of_start(start).and_then(named);
    if let Some(named) = named
        && named != start.last_run_row
    {
        start.last_run_row = named;
        *frame = record
            .frame()
            .expect("a record that had a length has one with a key more");
    }
}

/// Why the store must not get `copy`, if its row is older than the one that the store has, names
/// a part that wouldn't be there, or brings one that it doesn't name.
///
/// The store would take each of them. With one of the first two the run would be lost. The log
/// needs no change any more that the newer copy covers. If the older one took its place, the
/// changes between the two would be nowhere. And without one of its parts nobody could read the
/// run once the log is trimmed. A part that the copy doesn't name would outlive the run, because
/// the names are all that a deletion goes by.
///
/// A source that has kept a copy for a while can be wrong in the first two ways: a later one can
/// be complete by now, or its parts can have taken the place of those that the copy counts on.
/// The same version may come once more, for example to say that no visibility record is owed.
fn refusal(copy: &RunCopy, resident: &Resident) -> Option<AppendError> {
    let RunCopy::Row {
        version,
        parts,
        all_parts,
        ..
    } = copy
    else {
        return None;
    };
    if let Some(last) = resident.copy().filter(|last| last.version > *version) {
        return Some(AppendError::Refused(format!(
            "a copy of version {version} is older than the store's, which has version {}",
            last.version
        )));
    }
    let is_named = |part: u16| all_parts.get(usize::from(part)) == Some(version);
    if let Some((part, _)) = parts.iter().find(|(part, _)| !is_named(*part)) {
        return Some(AppendError::Refused(format!(
            "a copy of version {version} brings part {part} of that version, but doesn't name it, \
             so it would never be deleted"
        )));
    }
    let last = resident.copy().map_or(&[][..], |copy| &copy.parts);
    let is_there = |part: usize, of: u64| {
        let number = |other: u16| usize::from(other) == part;
        let is_new = parts.iter().any(|(part, _)| number(*part));
        let mut loose = resident.loose_parts().iter();
        let was_brought = loose.any(|(version, part)| *version == of && number(*part));
        last.get(part) == Some(&of) || (of == *version && (is_new || was_brought))
    };
    let mut named = all_parts.iter().enumerate();
    let (part, of) = named.find(|(part, of)| !is_there(*part, **of))?;
    Some(AppendError::Refused(format!(
        "a copy of version {version} names part {part} of version {of}, which the store doesn't \
         have"
    )))
}

/// What `copy` adds to an append, as memory is now. `None` if it adds nothing, because memory
/// doesn't have the run as a whole (it is gone, or is cut, and then nobody can say what the store
/// has of it), or because its parts come too late.
///
/// All of it is decided under one lock. If the table were free between the look at the store's
/// copy and the making of the row, a load could complete a run that was cut at the first look.
/// Then the row would go unchecked, and could take the place of a newer copy.
///
/// # Errors
///
/// If the store must not get the copy ([`refusal`]). The table is free again by then, so the
/// source can look into it when it is told.
fn added(copy: RunCopy, log: u8, residents: &Residents) -> Result<Option<Added>, AppendError> {
    let table = residents.table(log);
    let whole = table.get(copy.run()).filter(|run| run.key().is_some());
    let Some(resident) = whole else {
        return Ok(None);
    };
    if let Some(why) = refusal(&copy, resident) {
        return Err(why);
    }
    let of = |run, version, parts: Vec<(u16, Vec<u8>)>| {
        let parts = parts.into_iter().map(move |(part, body)| RunPart {
            run,
            part,
            version,
            body,
        });
        parts.collect::<Vec<_>>()
    };
    let added = match copy {
        RunCopy::Parts {
            run,
            version,
            parts,
        } => {
            // The log keeps the record of these parts for as long as it needs the change that
            // made their version. Once a copy covers that one, a restart wouldn't know of them,
            // and their rows would stay for ever.
            if resident.copy().is_some_and(|copy| copy.version >= version) {
                return Ok(None);
            }
            // Each copy that stays without its row leaves some. If they stayed until the run
            // goes, there could be more of them by then than one transaction deletes.
            let others = resident.loose_parts().iter();
            let others = others.filter(|(of, _)| *of != version);
            let old_parts = others.map(|(version, part)| PartKey {
                part: *part,
                version: *version,
            });
            let old_parts = old_parts.collect();
            let record = Record::StoredPart {
                run,
                version,
                parts: parts.iter().map(|(part, _)| *part).collect(),
            };
            Added {
                record: small(&record),
                row: None,
                parts: of(run, version, parts),
                old_parts,
                // They count only with the row.
                covers: None,
            }
        }
        RunCopy::Row {
            run,
            version,
            namespace,
            place,
            body,
            parts,
            all_parts,
            last_run,
            visibility_owed,
        } => {
            let last_run = last_run_of(&table, run, resident).map(|(id, row)| StoreLastRun {
                id,
                body: last_run,
                replaces: row.is_some(),
            });
            let row = StoreRun {
                run,
                namespace,
                version,
                place,
                parts: u16::try_from(all_parts.len()).unwrap_or(u16::MAX),
                body,
                replaces: resident.copy().map(StoredCopy::table),
                last_run,
            };
            let copy = StoredCopy {
                version,
                finished: matches!(place, Place::Finished { .. }),
                parts: all_parts,
            };
            let mut old_parts: BTreeSet<_> = resident.stored_parts().collect();
            for part in copy.part_keys() {
                old_parts.remove(&part);
            }
            let record = Record::Stored {
                run,
                copy,
                last_run: row.last_run.is_some(),
                visibility_owed,
            };
            Added {
                record: small(&record),
                row: Some(row),
                parts: of(run, version, parts),
                old_parts: old_parts.into_iter().collect(),
                covers: Some(resident.covered_by(version)),
            }
        }
        RunCopy::Owed { run } => {
            // Somebody can have written the visibility record meanwhile.
            let owes = resident.owes_visibility();
            let Some(copy) = resident.copy().filter(|_| owes).cloned() else {
                return Ok(None);
            };
            // If this is the ID's last run, its row was written with the copy.
            let last_run = last_run_of(&table, run, resident).is_some();
            let covers = resident.covered_by(copy.version);
            // A reader of this record takes it that the store has no other parts than the copy's.
            let loose = resident.loose_parts().iter();
            let old_parts = loose.map(|(version, part)| PartKey {
                part: *part,
                version: *version,
            });
            let old_parts = old_parts.collect();
            let record = Record::Stored {
                run,
                copy,
                last_run,
                visibility_owed: true,
            };
            Added {
                record: small(&record),
                row: None,
                parts: Vec::new(),
                old_parts,
                covers: Some(covers),
            }
        }
        RunCopy::Whole { run } => {
            let last_run_row = last_run_of(&table, run, resident).map(|(_, row)| row);
            // Writing 50 MiB of history takes a while, and others need the table.
            let resident = resident.clone();
            drop(table);
            let Some(key) = resident.key() else {
                return Ok(None);
            };
            let nodes = resident.nodes().iter();
            let record = Record::Whole(Whole {
                run,
                key: Cow::Borrowed(key),
                version: resident.version(),
                last_run_row,
                copy: resident.copy().cloned(),
                loose_parts: resident.loose_parts().to_vec(),
                nodes: nodes
                    .map(|(path, node)| NodeChange::whole(path, node))
                    .collect(),
            });
            Added {
                record: record.frame().expect("a run has less than 4 GiB"),
                row: None,
                parts: Vec::new(),
                old_parts: Vec::new(),
                covers: Some(resident.covered_by(resident.version())),
            }
        }
    };
    Ok(Some(added))
}

/// The workflow ID of `run` and the run that the ID's row names, if `run` is the ID's last.
fn last_run_of(
    table: &Table,
    run: RunKey,
    resident: &Resident,
) -> Option<(IdHash, Option<RunKey>)> {
    let id = id_of(resident)?;
    let last = table.last_run(id).filter(|last| last.run == run)?;
    Some((id, last.row))
}

/// What the row of a copy has, together with that of its workflow ID.
fn row_bytes(row: &StoreRun) -> usize {
    let last_run = row.last_run.as_ref();
    row.body.len() + last_run.map_or(0, |last_run| last_run.body.len())
}

/// The frame of a record that has nothing of what is in a run.
fn small(record: &Record<'_>) -> Frame {
    record.frame().expect("a list of parts is small")
}

impl Added {
    /// How many bytes and how many rows it takes.
    fn size(&self) -> (usize, usize) {
        let last_run = self.row.as_ref().and_then(|row| row.last_run.as_ref());
        let parts = self.parts.iter().map(|part| part.body.len());
        let row = self.row.as_ref().map_or(0, row_bytes);
        let bytes = self.record.len() + row + parts.sum::<usize>();
        // The copy's row can move from one table to the other.
        let rows = 2 * usize::from(self.row.is_some()) + usize::from(last_run.is_some());
        (bytes, rows + self.parts.len() + self.old_parts.len())
    }
}
