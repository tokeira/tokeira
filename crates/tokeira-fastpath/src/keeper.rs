//! What the store gets beside the log, so that the log stays short.
//!
//! A log can lose its beginning once everything there is in copies of runs. The keeper says which
//! runs are to be copied. It has no clock and no task of its own. The writer asks it whenever it
//! puts an append together ([`CopySource`]), and as long as nothing is due, the answer is empty.
//! The trim itself is the writer's, which knows what an append really has in the end.
//!
//! **The normal case** is a workflow that is done within a few seconds. Its turn comes when the
//! rest of the tail has grown behind it. By then it has finished, and it is written once, as one
//! new row.
//!
//! # Which runs, and how many
//!
//! While an append would leave the tail over its bound, the run comes first that the log is needed
//! for from furthest back, and then the others in this order. The copies of one append cover one
//! and a quarter times as many bytes of changes as it adds, or bring the tail back within its
//! bound if that takes less. They are at least 16 runs or 64 KiB, because one append can be tiny.
//!
//! What counts is what the copies cover and not what they free. One run can hold the beginning of
//! the log for a while. If the keeper went on until something is freed, it would store everything
//! behind that run, down to workflows that have only just begun.
//!
//! # Where a copy goes
//!
//! | The run | Its copy |
//! |---|---|
//! | runs | among the active runs, by when it needs something next |
//! | has finished and owes something to another run or to a callback | among the active runs, overdue |
//! | owes only its visibility record | among the finished runs, and its `Stored` record says so |
//! | owes nothing | among the finished runs, by when its retention ends |
//!
//! The log is needed for the `Stored` record of the third kind until the visibility record is
//! written. If its turn comes before that, the record is written once more at the end of the log.
//! Together these get a quarter of the tail's bound. Beyond that, such a run goes among the
//! active ones, as one of the second kind does.
//!
//! When a debt is paid, the copy goes to its right place with one of the next appends that have
//! changes. A server that has nothing to do doesn't write for that.
//!
//! # When the store refuses a row
//!
//! Nobody knows a reason for which it would. But if one run could hold the log's beginning for
//! ever, a restart would take longer each day. So the keeper finds out which of the copies in an
//! append it was, by halves, and has all of that run written to the end of the log. Such a record
//! can be larger than a whole tail should be, and its bytes are added to the bound. The run's turn
//! comes again when the rest of the log has grown behind it, and then its rows are tried again.
//!
//! # Changes that wait
//!
//! Copies can fall behind, if many large runs each change once in every turn of the tail, or if
//! the changes leave no room. So from one and a half times the bound on, changes wait for copies
//! that cover as much ([`Pressure`]).

use std::{
    collections::HashMap,
    mem,
    sync::{Mutex, MutexGuard},
};

use time::OffsetDateTime;
use tokeira_storage::fast_path::{AppendError, LOGS, Place, VALUE_BYTES};
use tokeira_types::{NamespaceId, RunKey, Uuid};

use crate::{
    record::StoredCopy,
    residents::{Resident, Residents, Stage, Table, Tail},
    stored::{Facts, Stored},
    writer::{CopySource, Pressure, Room, RunCopy},
};

#[cfg(test)]
mod tests;

/// The least and the most bytes that a tail has room for. With twice as much in each log a start
/// still takes less than five seconds.
const BYTES: (u64, u64) = (16 * 1024 * 1024, 32 * 1024 * 1024);
/// How many segments a tail has room for. When little happens, each change is one of its own.
const SEGMENTS: u64 = 4_096;
/// Which part of the memory the tail of a log gets.
const OF_MEMORY: u64 = 256;
/// An append that has copies has at least so many, or so many bytes of them.
const LEAST: (usize, usize) = (16, 64 * 1024);
/// How many copies go to another place with one append.
const MOVES: usize = 16;

/// About how many bytes the record of a copy takes that names so many parts.
fn record_bytes(parts: usize) -> usize {
    128 + 16 * parts
}

/// Decides for each log which runs are copied into the store. The module's documentation says
/// how.
#[derive(Debug)]
pub struct Keeper {
    /// How many bytes and segments a tail has room for.
    bound: (u64, u64),
    notes: [Mutex<Notes>; LOGS as usize],
}

/// What the keeper has to remember of a log between two appends. Everything else is in memory
/// already, where the writer puts what an append has done.
#[derive(Debug, Default)]
struct Notes {
    /// Runs whose copies were refused together, in groups that are tried again one by one. In each
    /// append that was refused, at least one of them is to blame.
    suspects: Vec<Vec<RunKey>>,
    /// Runs whose copies were refused alone, since the last look.
    blamed: Vec<RunKey>,
    /// Those of an earlier look, and for each from where on the log was needed for it then. As
    /// long as that stays, the store gets no row of the run. It goes to the end of the log instead,
    /// and that changes the number.
    whole: HashMap<RunKey, Option<u64>>,
    /// A copy that takes several appends. The run can go on meanwhile.
    large: Option<Copy>,
}

/// A copy of a run as it was at one moment.
#[derive(Debug)]
struct Copy {
    run: RunKey,
    version: u64,
    namespace: NamespaceId,
    place: Place,
    stored: Stored,
    last_run: Vec<u8>,
    visibility_owed: bool,
    /// The run's copy in the store at that moment, whose parts this one uses.
    before: Option<StoredCopy>,
}

impl Keeper {
    /// For a server with so many bytes of memory.
    #[must_use]
    pub fn new(memory: u64) -> Self {
        let (least, most) = BYTES;
        Self::with_bound((memory / OF_MEMORY).clamp(least, most), SEGMENTS)
    }

    /// For tails with so many bytes and segments.
    pub(crate) fn with_bound(bytes: u64, segments: u64) -> Self {
        Self {
            bound: (bytes, segments),
            notes: Default::default(),
        }
    }

    fn notes(&self, log: u8) -> MutexGuard<'_, Notes> {
        self.notes[usize::from(log)]
            .lock()
            .expect("nothing panics with the notes of the keeper")
    }

    /// Whether `tail` is over its bound if everything before `from` goes and `adds` bytes come.
    fn is_over(&self, tail: &Tail, from: u64, adds: usize) -> bool {
        let (bytes, whole) = tail.since(from);
        let segments = tail.segments_since(from) + adds.div_ceil(VALUE_BYTES) as u64;
        let (most, most_segments) = self.bound;
        bytes + adds as u64 > most + whole || segments > most_segments
    }

    /// Whether the log takes one more record that says only that a visibility record is owed.
    fn has_room_for_owed(&self, table: &Table) -> bool {
        4 * (table.visibility_owed() as u64) < self.bound.0
    }

    /// Add the copy of `resident` to `given`, or as much of it as there is room for.
    fn give(&self, given: &mut Given, notes: &mut Notes, table: &Table, run: RunKey) {
        let Some(resident) = table.get(run) else {
            return;
        };
        let from = resident.needed_from();
        if notes.whole.get(&run) == Some(&from) {
            if from.is_some() {
                given.whole(run, resident);
            }
            return;
        }
        if let Some(bytes) = resident.owed_alone()
            && self.has_room_for_owed(table)
        {
            given.add(RunCopy::Owed { run }, (bytes, 0), bytes);
            return;
        }
        let begun = notes.large.take_if(|copy| copy.run == run);
        let Some(copy) = begun.or_else(|| self.copy(table, run, resident)) else {
            if resident.key().is_some() {
                given.whole(run, resident);
            } else {
                // Memory has only its changes, and they must stay where they are.
                given.holds(from);
            }
            return;
        };
        notes.large = given.copy(copy, resident);
    }

    /// The copy of `resident`. `None` if memory doesn't have all of it.
    fn copy(&self, table: &Table, run: RunKey, resident: &Resident) -> Option<Copy> {
        let namespace = Uuid::parse_str(&resident.key()?.namespace_id).ok()?;
        let stored = Stored::of(resident)?;
        let Facts { last_run, at } = Facts::of(resident)?;
        let overdue = Place::Active {
            due_at: OffsetDateTime::UNIX_EPOCH,
        };
        let (place, visibility_owed) = match resident.stage() {
            Stage::Running => (Place::Active { due_at: at }, false),
            Stage::Settled if !resident.owes_visibility() => {
                (Place::Finished { delete_at: at }, false)
            }
            Stage::Settled if self.has_room_for_owed(table) => {
                (Place::Finished { delete_at: at }, true)
            }
            _ => (overdue, false),
        };
        Some(Copy {
            run,
            version: resident.version(),
            namespace: NamespaceId(namespace),
            place,
            stored,
            last_run: last_run.bytes(),
            visibility_owed,
            before: resident.copy().cloned(),
        })
    }
}

impl CopySource for Keeper {
    fn pressure(&self, log: u8, residents: &Residents) -> Pressure {
        let table = residents.table(log);
        let Some((from, _)) = table.oldest_needed() else {
            return Pressure::None;
        };
        let (bytes, whole) = table.tail.since(from);
        let bound = self.bound.0 + whole;
        if 2 * bytes > 3 * bound {
            Pressure::All
        } else if 4 * bytes > 5 * bound {
            Pressure::Large
        } else {
            Pressure::None
        }
    }

    fn copies(&self, log: u8, residents: &Residents, room: Room) -> Vec<RunCopy> {
        let mut notes = self.notes(log);
        notes.look(&residents.table(log));
        let mut given = Given::new(room);
        while given.copies.is_empty()
            && let Some(group) = notes.suspects.pop()
        {
            for run in group {
                self.give(&mut given, &mut notes, &residents.table(log), run);
            }
        }
        if !given.copies.is_empty() {
            return given.copies;
        }

        let mut last = None;
        while !given.is_full && !given.is_enough() {
            // Others need the table as well, and to write a run takes a while.
            let table = residents.table(log);
            let next = table.next_needed(last).map(|(from, run, _)| (from, run));
            let from = given.held.into_iter().chain(next.map(|(from, _)| from));
            // The log gets the records of the copies as well. Without them it would be a little
            // too long afterwards, and an append that has only copies would follow.
            let adds = room.changes + given.logged;
            let is_over = from.min().map(|it| self.is_over(&table.tail, it, adds));
            let (Some(true), Some((_, run))) = (is_over, next) else {
                break;
            };
            self.give(&mut given, &mut notes, &table, run);
            last = next;
        }
        if room.changes > 0 {
            let table = residents.table(log);
            let moves = table.to_move().filter(|run| !notes.whole.contains_key(run));
            let moves: Vec<RunKey> = moves.take(MOVES).collect();
            drop(table);
            for run in moves {
                if !given.is_full {
                    self.give(&mut given, &mut notes, &residents.table(log), run);
                }
            }
        }
        given.copies
    }

    fn refused(&self, log: u8, runs: &[RunKey], why: &AppendError) {
        let mut notes = self.notes(log);
        if let [run] = runs {
            tracing::error!(
                log,
                run = %run.0,
                %why,
                "the store doesn't take the rows of a workflow of the fast path. The workflow goes \
                 on, and is kept in the log as a whole. Please report this, because it is a defect"
            );
            notes.blamed.push(*run);
        } else {
            let (first, second) = runs.split_at(runs.len() / 2);
            notes.suspects.extend([second.to_vec(), first.to_vec()]);
        }
    }
}

impl Notes {
    /// Bring this to what `table` says now.
    fn look(&mut self, table: &Table) {
        for run in mem::take(&mut self.blamed) {
            if let Some(resident) = table.get(run) {
                self.whole.insert(run, resident.needed_from());
            }
        }
        let needed = |run: RunKey| table.get(run).map(Resident::needed_from);
        self.whole.retain(|run, from| needed(*run) == Some(*from));
        self.large.take_if(|copy| {
            let now = table.get(copy.run);
            now.is_none_or(|resident| resident.copy() != copy.before.as_ref())
        });
    }
}

/// What one append gets.
#[derive(Debug)]
struct Given {
    room: Room,
    copies: Vec<RunCopy>,
    /// How many bytes these take.
    bytes: usize,
    rows: usize,
    /// How many of the bytes go to the log. Those of a run that goes there as a whole don't count,
    /// because the bound of the tail grows with it.
    logged: usize,
    /// How many bytes of the log they cover.
    covered: usize,
    /// From where on the log is still needed for the runs that have had their turn, if it is.
    held: Option<u64>,
    /// Whether no other copy has a place.
    is_full: bool,
}

impl Given {
    fn new(room: Room) -> Self {
        Self {
            room,
            copies: Vec::new(),
            bytes: 0,
            rows: 0,
            logged: 0,
            covered: 0,
            held: None,
            is_full: false,
        }
    }

    /// Whether the log gets shorter at the right pace.
    fn is_enough(&self) -> bool {
        let (runs, bytes) = LEAST;
        4 * self.covered >= 5 * self.room.changes
            && (self.copies.len() >= runs || self.bytes >= bytes)
    }

    fn holds(&mut self, from: Option<u64>) {
        self.held = self.held.into_iter().chain(from).min();
    }

    fn fits(&self, (bytes, rows): (usize, usize)) -> bool {
        self.bytes + bytes <= self.room.bytes && self.rows + rows <= self.room.rows
    }

    fn add(&mut self, copy: RunCopy, (bytes, rows): (usize, usize), covered: usize) {
        self.is_full |= !self.fits((bytes, rows));
        self.logged += match &copy {
            RunCopy::Parts { parts, .. } => record_bytes(parts.len()),
            RunCopy::Row { all_parts, .. } => record_bytes(all_parts.len()),
            RunCopy::Owed { .. } => bytes,
            RunCopy::Whole { .. } => 0,
        };
        self.copies.push(copy);
        self.bytes += bytes;
        self.rows += rows;
        self.covered += covered;
    }

    /// `resident` goes to the end of the log as a whole. The writer finds a place for it in any
    /// case.
    fn whole(&mut self, run: RunKey, resident: &Resident) {
        let size = (resident.data_bytes() + record_bytes(0), 0);
        self.add(RunCopy::Whole { run }, size, resident.uncovered_bytes());
    }

    /// Add `copy`, or some of its parts if the rest doesn't fit. Then this gives it back.
    fn copy(&mut self, copy: Copy, resident: &Resident) -> Option<Copy> {
        let (version, all_parts) = (copy.version, copy.stored.all_parts.len());
        let is_there = |part: u16| resident.loose_parts().contains(&(version, part));
        let missing = copy.stored.new_parts.iter();
        let missing = missing.filter(|(part, _)| !is_there(*part));
        let record = record_bytes(all_parts);
        let bytes: usize = missing.clone().map(|(_, body)| body.len()).sum();
        let row = copy.stored.body.len() + copy.last_run.len();
        // The row can go from one table to the other. That of the workflow ID is the third.
        let rows = 3 + missing.clone().count() + resident.stored_parts().count();
        let size = (record + row + bytes, rows);
        let is_first = self.copies.is_empty();
        if self.fits(size) || (is_first && bytes == 0) {
            let (next, covered) = resident.covered_by(version);
            let owed = resident.owed_alone().unwrap_or(0);
            self.holds(next);
            let Copy {
                run,
                namespace,
                place,
                stored,
                last_run,
                visibility_owed,
                ..
            } = copy;
            let mut parts = stored.new_parts;
            parts.retain(|(part, _)| !is_there(*part));
            let row = RunCopy::Row {
                run,
                version,
                namespace,
                place,
                body: stored.body,
                parts,
                all_parts: stored.all_parts,
                last_run,
                visibility_owed,
            };
            self.add(row, size, covered + owed);
            return None;
        }

        // The rest comes with the next append, and until then the log needs all that it has of
        // the run.
        self.is_full = true;
        self.holds(resident.needed_from());
        if bytes == 0 {
            return None;
        }
        let mut parts: Vec<(u16, Vec<u8>)> = Vec::new();
        let (mut bytes, mut rows) = (record, resident.loose_parts().len());
        for (part, body) in missing {
            let is_least = is_first && parts.is_empty();
            if !is_least && !self.fits((bytes + body.len(), rows + 1)) {
                break;
            }
            bytes += body.len();
            rows += 1;
            parts.push((*part, body.clone()));
        }
        if !parts.is_empty() {
            let run = copy.run;
            let parts = RunCopy::Parts {
                run,
                version,
                parts,
            };
            self.add(parts, (bytes, rows), 0);
        }
        Some(copy)
    }
}
