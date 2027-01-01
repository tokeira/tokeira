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
//! A run whose stored copy can't be read holds the beginning of the log until somebody repairs
//! that. The keeper passes over it, and counts the tail from the first run that it can copy.
//!
//! An append without changes is made only if its copies cover something, or if the log is shorter
//! afterwards. Otherwise the writer would go on writing the same records again, and nobody would
//! have anything of it.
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
//! Together these get a quarter of the tail's bound. Beyond that, a run of the third kind that isn't
//! among the finished ones yet goes among the active ones, as one of the second kind does.
//!
//! **A copy among the finished runs stays there.** Once it is durable, others forget what they
//! needed to know for the case that this run does something again. A child drops its note of the
//! parent's call, for example. A start does again what an active run has to do, so if the copy went
//! back there, the child would get the call twice.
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
//! A copy that only had to go to another place holds nothing in the log. It is tried again once the
//! log has made a turn, too, and at most 16 of those go with one append.
//!
//! # Changes that wait
//!
//! Copies can fall behind, if many large runs each change once in every turn of the tail, or if
//! the changes leave no room. So from one and a half times the bound on, changes wait for copies
//! that cover as much ([`Pressure`]). If the copies of an append cover nothing, no change waits for
//! them.

use std::sync::{Mutex, MutexGuard};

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

/// How many bytes the record of a copy takes at most that names so many parts.
fn record_bytes(parts: usize) -> usize {
    48 + 10 * parts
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
    /// Runs whose copies were refused alone, since the last look. Memory gets to know of them there,
    /// and has that for as long as it has the run ([`Table::refused`]).
    blamed: Vec<RunKey>,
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

    /// Whether the log takes one more run that says only that a visibility record is owed. `given`
    /// has those that come with the same append.
    fn has_room_for_owed(&self, table: &Table, given: &Given) -> bool {
        4 * ((table.visibility_owed() + given.newly_owed) as u64) < self.bound.0
    }

    /// Add the copy of `run` to `given`, or as much of it as there is room for.
    fn give(&self, given: &mut Given, notes: &mut Notes, table: &Table, run: RunKey) {
        // Of a run that memory has only the changes of, these have to stay where they are.
        let Some(resident) = table.get(run).filter(|run| run.key().is_some()) else {
            return;
        };
        if resident.is_refused() {
            given.whole(run, resident);
            return;
        }
        if let Some(bytes) = resident.owed_alone() {
            // Its copy is among the finished runs, and stays there also if there is no room for
            // this. By now others may have forgotten what it did to them, and if a start found it
            // among the active runs, it would do that again.
            given.add(RunCopy::Owed { run }, (bytes, 0), 0);
            return;
        }
        let begun = notes.large.take_if(|copy| copy.run == run);
        let copy = begun.or_else(|| self.copy(table, given, run, resident));
        let Some(copy) = copy else {
            given.whole(run, resident);
            return;
        };
        notes.large = given.copy(copy, resident);
    }

    /// The copy of `resident`. `None` if memory doesn't have all of it.
    fn copy(&self, table: &Table, given: &Given, run: RunKey, resident: &Resident) -> Option<Copy> {
        let namespace = Uuid::parse_str(&resident.key()?.namespace_id).ok()?;
        let stored = Stored::of(resident)?;
        let Facts { last_run, at } = Facts::of(resident)?;
        let overdue = Place::Active {
            due_at: OffsetDateTime::UNIX_EPOCH,
        };
        let is_finished = resident.copy().is_some_and(|copy| copy.finished);
        let (place, visibility_owed) = match resident.stage() {
            Stage::Running => (Place::Active { due_at: at }, false),
            Stage::Settled if !resident.owes_visibility() => {
                (Place::Finished { delete_at: at }, false)
            }
            // As above, a copy never leaves the finished runs again.
            Stage::Settled if is_finished || self.has_room_for_owed(table, given) => {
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
        // What lies before the first run that can be copied is there whether changes wait or not.
        let Some((from, ..)) = table.next_needed(None) else {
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
        notes.look(&mut residents.table(log));
        let mut given = Given::new(room);
        while given.copies.is_empty()
            && let Some(group) = notes.suspects.pop()
        {
            for run in group {
                self.give(&mut given, &mut notes, &residents.table(log), run);
            }
        }
        if !given.copies.is_empty() {
            // These go also if no change comes and they cover none. There are at most twice as many
            // groups as there were copies in the append that was refused, and each comes once.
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
            let moves: Vec<RunKey> = residents.table(log).to_move().take(MOVES).collect();
            for run in moves {
                if !given.is_full {
                    self.give(&mut given, &mut notes, &residents.table(log), run);
                }
            }
        } else if !given.covers && !given.shortens(&residents.table(log)) {
            // The log would only have the same once more, and the writer asks again after each
            // append. So this would never end.
            return Vec::new();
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
    /// Bring this and `table` to what each says now.
    fn look(&mut self, table: &mut Table) {
        for run in self.blamed.drain(..) {
            table.refused(run);
        }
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
    /// How many of these copy something. The others only say once more what is owed.
    real: usize,
    /// How many of the bytes go to the log. Those of a run that goes there as a whole don't count,
    /// because the bound of the tail grows with it.
    logged: usize,
    /// How many of those are records of copies that go to the store.
    records: usize,
    /// How many bytes of those are of runs that begin to owe only their visibility record.
    newly_owed: usize,
    /// How many bytes of changes in the log they cover.
    covered: usize,
    /// Whether the log can lose something of these runs by them, or by the next copies if these go
    /// first.
    covers: bool,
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
            real: 0,
            logged: 0,
            records: 0,
            newly_owed: 0,
            covered: 0,
            covers: false,
            held: None,
            is_full: false,
        }
    }

    /// Whether the log gets shorter at the right pace.
    ///
    /// The record of a copy counts on both sides: the log gets it now, and loses it a turn later.
    /// For a tiny run it is as large as a third of what the copy covers. What is only said once
    /// more counts on neither, because the log has as much of it afterwards as before.
    fn is_enough(&self) -> bool {
        let (runs, bytes) = LEAST;
        4 * (self.covered + self.records) >= 5 * (self.room.changes + self.records)
            && (self.real >= runs || self.bytes >= bytes)
    }

    /// Whether `table`'s log gets shorter by them, although they cover no change: it begins later,
    /// and has more to lose than it gets.
    fn shortens(&self, table: &Table) -> bool {
        let oldest = table.oldest_needed().map(|(_, run)| run);
        let is_oldest = |copy: &RunCopy| Some(copy.run()) == oldest;
        let once_more = (self.logged - self.records) as u64;
        table.passing_bytes() > once_more && self.copies.iter().any(is_oldest)
    }

    fn holds(&mut self, from: Option<u64>) {
        self.held = self.held.into_iter().chain(from).min();
    }

    fn fits(&self, (bytes, rows): (usize, usize)) -> bool {
        self.bytes + bytes <= self.room.bytes && self.rows + rows <= self.room.rows
    }

    fn add(&mut self, copy: RunCopy, (bytes, rows): (usize, usize), covered: usize) {
        self.is_full |= !self.fits((bytes, rows));
        let record = match &copy {
            RunCopy::Parts { parts, .. } => record_bytes(parts.len()),
            RunCopy::Row { all_parts, .. } => record_bytes(all_parts.len()),
            RunCopy::Owed { .. } | RunCopy::Whole { .. } => 0,
        };
        let is_owed = matches!(copy, RunCopy::Owed { .. });
        self.logged += record + if is_owed { bytes } else { 0 };
        self.records += record;
        if let RunCopy::Row {
            visibility_owed: true,
            ..
        } = copy
        {
            self.newly_owed += record;
        }
        self.real += usize::from(!is_owed);
        // The log can lose what it has of a run that gets a row. That can be only the record of the
        // whole run, which is as many bytes, but doesn't count as covered.
        self.covers |= covered > 0 || matches!(copy, RunCopy::Row { .. });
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
            self.add(row, size, covered);
            return None;
        }

        // The rest comes with the next append, and until then the log needs all that it has of
        // the run.
        self.is_full = true;
        self.holds(resident.needed_from());
        // Everything before it has had its turn, so it is the first then.
        self.covers = true;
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
