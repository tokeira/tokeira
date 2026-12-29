//! The fast path's store in memory, with DSQL's rules for who may write what.
//!
//! A write here is a transaction with two moments, as a statement on DSQL is. At the first it
//! has its snapshot: it reads who owns the log and which rows exist, and decides what it
//! writes. At the second it commits, and the store refuses it if another transaction has
//! written one of its rows in between. What it has only read is not compared. That is DSQL's
//! rule too, and it is why a log's row alone can't stop a server that was replaced while its
//! statement ran.
//!
//! In a server the two moments follow each other at once. A test can stop a call between them
//! ([`faults`]), and that is the point of having them: with a store that did the whole write in
//! one step, a test would never meet the race that the claim segment is there for.

use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    ops::Bound,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use anyhow::Result;
use async_trait::async_trait;
use time::{OffsetDateTime, PrimitiveDateTime};
use tokeira_types::{NamespaceId, RunKey};
use uuid::Uuid;

use super::{
    APPEND_ROWS, ActiveCursor, Append, AppendError, Begins, FORMAT, FastPathStore, FinishedRow,
    IdHash, LOGS, LastRunRow, LogRow, PAGE_BYTES, PartKey, Place, Row, RunPart, RunTable, Segment,
    StoreRun, StoredRunRow, TRIM_SEGMENTS, VALUE_BYTES,
};

#[cfg(any(test, feature = "test-support"))]
pub(super) mod faults;

/// Give the script of a test its turn, if there is one. In a server this is nothing.
macro_rules! turn {
    ($store:expr, $call:expr, $step:ident) => {
        #[cfg(any(test, feature = "test-support"))]
        $store.turn($call, faults::Step::$step).await?;
    };
}

/// The fast path's store in memory. Its clones are handles of one store.
#[derive(Clone, Debug, Default)]
pub struct InMemoryFastPathStore {
    tables: Arc<Mutex<Tables>>,
    #[cfg(any(test, feature = "test-support"))]
    faults: Option<Arc<dyn faults::Faults>>,
}

/// A copy without what belongs to it in other tables.
#[derive(Clone, Debug, PartialEq, Eq)]
struct StoredCopy {
    log: u8,
    namespace: NamespaceId,
    version: u64,
    place: Place,
    parts: u16,
    body: Vec<u8>,
}

/// The rows by their keys, and the indexes that DSQL has too.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Rows {
    logs: BTreeMap<u8, LogRow>,
    segments: BTreeMap<(u8, u64), Segment>,
    runs: BTreeMap<(RunTable, RunKey), StoredCopy>,
    parts: BTreeMap<(RunKey, PartKey), Vec<u8>>,
    last_runs: BTreeMap<IdHash, LastRunRow>,
    by_time: BTreeSet<(RunTable, u8, OffsetDateTime, RunKey)>,
    by_namespace: BTreeSet<(NamespaceId, RunTable, RunKey)>,
}

#[derive(Debug, Default)]
struct Tables {
    rows: Rows,
    /// The transactions that have their snapshot and aren't committed.
    open: BTreeMap<u64, Open>,
    /// The number of the next transaction.
    next: u64,
}

#[derive(Debug)]
struct Open {
    /// The rows that the transaction writes.
    keys: HashSet<Row>,
    /// Whether another transaction has written one of them since the snapshot.
    refused: bool,
}

/// One row that a transaction writes or deletes.
#[derive(Debug)]
enum Write {
    Log(LogRow),
    Segment(u8, Segment),
    Run(RunKey, StoredCopy),
    Part(RunPart),
    LastRun(IdHash, LastRunRow),
    Delete(Row),
}

impl Write {
    fn key(&self) -> Row {
        match self {
            Self::Log(row) => Row::Log(row.log),
            Self::Segment(log, segment) => Row::Segment(*log, segment.number),
            Self::Run(run, copy) => Row::Run(copy.place.table(), *run),
            Self::Part(part) => Row::Part(
                part.run,
                PartKey {
                    part: part.part,
                    version: part.version,
                },
            ),
            Self::LastRun(id, _) => Row::LastRun(*id),
            Self::Delete(row) => *row,
        }
    }
}

/// A transaction that has its snapshot. Dropping it rolls it back.
#[derive(Debug)]
struct Transaction {
    tables: Arc<Mutex<Tables>>,
    number: u64,
    writes: Vec<Write>,
}

impl Transaction {
    /// Make the writes durable, or none of them. `false` if another transaction wrote one of
    /// the rows first.
    fn commit(mut self) -> bool {
        let mut tables = lock(&self.tables);
        let open = tables
            .open
            .remove(&self.number)
            .expect("a transaction is open until it ends");
        if open.refused {
            return false;
        }
        for other in tables.open.values_mut() {
            other.refused |= !other.keys.is_disjoint(&open.keys);
        }
        for write in std::mem::take(&mut self.writes) {
            tables.rows.apply(write);
        }
        true
    }
}

impl Drop for Transaction {
    fn drop(&mut self) {
        lock(&self.tables).open.remove(&self.number);
    }
}

/// A panic can't leave the tables half written: a commit changes them without calling
/// anything that could fail.
fn lock(tables: &Mutex<Tables>) -> MutexGuard<'_, Tables> {
    tables.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A time as DSQL keeps it.
fn whole_microseconds(at: OffsetDateTime) -> OffsetDateTime {
    at - time::Duration::nanoseconds(i64::from(at.nanosecond() % 1_000))
}

/// A write that names a row wrongly. The caller has guessed what the store holds, or has
/// forgotten what it wrote, and on DSQL nobody would notice.
///
/// # Panics
///
/// In a build with debug assertions, so that a test fails where the guess was made. The caller
/// could otherwise take the refusal for one of the content, and go on without the copy.
fn wrong_guess(row: Row, what: &str) -> AppendError {
    let why = format!("{row:?} {what}");
    debug_assert!(false, "a write of the fast path is wrong: {why}");
    AppendError::Refused(why)
}

impl Rows {
    fn apply(&mut self, write: Write) {
        match write {
            Write::Log(row) => {
                self.logs.insert(row.log, row);
            }
            Write::Segment(log, segment) => {
                self.segments.insert((log, segment.number), segment);
            }
            Write::Run(run, copy) => {
                let table = copy.place.table();
                self.remove_run(table, run);
                self.by_time.insert((table, copy.log, copy.place.at(), run));
                self.by_namespace.insert((copy.namespace, table, run));
                self.runs.insert((table, run), copy);
            }
            Write::Part(part) => {
                let key = PartKey {
                    part: part.part,
                    version: part.version,
                };
                self.parts.insert((part.run, key), part.body);
            }
            Write::LastRun(id, row) => {
                self.last_runs.insert(id, row);
            }
            Write::Delete(Row::Log(log)) => {
                self.logs.remove(&log);
            }
            Write::Delete(Row::Segment(log, number)) => {
                self.segments.remove(&(log, number));
            }
            Write::Delete(Row::Run(table, run)) => self.remove_run(table, run),
            Write::Delete(Row::Part(run, key)) => {
                self.parts.remove(&(run, key));
            }
            Write::Delete(Row::LastRun(id)) => {
                self.last_runs.remove(&id);
            }
        }
    }

    fn remove_run(&mut self, table: RunTable, run: RunKey) {
        if let Some(copy) = self.runs.remove(&(table, run)) {
            self.by_time
                .remove(&(table, copy.log, copy.place.at(), run));
            self.by_namespace.remove(&(copy.namespace, table, run));
        }
    }

    fn has(&self, row: Row) -> bool {
        match row {
            Row::Log(log) => self.logs.contains_key(&log),
            Row::Segment(log, number) => self.segments.contains_key(&(log, number)),
            Row::Run(table, run) => self.runs.contains_key(&(table, run)),
            Row::Part(run, key) => self.parts.contains_key(&(run, key)),
            Row::LastRun(id) => self.last_runs.contains_key(&id),
        }
    }

    fn owned(&self, log: u8, owner: Uuid) -> Result<LogRow, AppendError> {
        let row = self.logs.get(&log).filter(|row| row.owner == owner);
        row.copied().ok_or(AppendError::NotOwner)
    }

    /// The number after the newest segment.
    fn next_segment(&self, row: &LogRow) -> u64 {
        let newest = self.segments.range((row.log, 0)..=(row.log, u64::MAX));
        newest
            .last()
            .map_or(row.first_segment, |((_, number), _)| number + 1)
    }

    /// What `append` writes, seen from here.
    ///
    /// The segments come first, as in DSQL's statement. An append that is durable already, and
    /// is sent again with its copies, is told that its number is taken.
    fn append(&self, append: &Append<'_>) -> Result<Vec<Write>, AppendError> {
        let log = self.owned(append.log, append.owner)?;
        let mut writes = Vec::new();
        for segment in append.segments {
            if self.has(Row::Segment(append.log, segment.number)) {
                return Err(AppendError::Taken);
            }
            writes.push(Write::Segment(append.log, segment.clone()));
        }
        for run in append.stored {
            self.store(append.log, run, &mut writes)?;
        }
        for part in append.parts {
            writes.push(self.new_row(Write::Part(part.clone()))?);
        }
        for gone in append.deleted {
            let copy = gone.copy.map(|table| Row::Run(table, gone.run));
            let parts = gone.parts.iter().map(|key| Row::Part(gone.run, *key));
            for row in copy.into_iter().chain(parts) {
                writes.push(self.old_row(Write::Delete(row))?);
            }
            if let Some(id) = gone.last_run {
                writes.push(self.old_row(Write::Delete(Row::LastRun(id)))?);
                if self.last_runs[&id].run != gone.run {
                    return Err(wrong_guess(Row::LastRun(id), "names another run"));
                }
            }
        }
        if let Some(trim) = append.trim {
            if trim.first_segment < log.first_segment {
                return Err(wrong_guess(
                    Row::Log(append.log),
                    "would begin before its first segment",
                ));
            }
            let trimmed = self
                .segments
                .range((append.log, 0)..(append.log, trim.first_segment))
                .map(|((log, number), _)| Write::Delete(Row::Segment(*log, *number)));
            let before = writes.len();
            writes.extend(trimmed);
            let trimmed = writes.len() - before;
            if trimmed > TRIM_SEGMENTS {
                return Err(AppendError::Refused(format!("it trims {trimmed} segments")));
            }
            writes.push(Write::Log(LogRow {
                first_segment: trim.first_segment,
                running: trim.running,
                running_bytes: trim.running_bytes,
                ..log
            }));
        }
        if writes.len() > APPEND_ROWS {
            let rows = writes.len();
            return Err(AppendError::Refused(format!(
                "the append touches {rows} rows"
            )));
        }
        Ok(writes)
    }

    fn store(&self, log: u8, run: &StoreRun, writes: &mut Vec<Write>) -> Result<(), AppendError> {
        let place = match run.place {
            Place::Active { due_at } => Place::Active {
                due_at: whole_microseconds(due_at),
            },
            Place::Finished { delete_at } => Place::Finished {
                delete_at: whole_microseconds(delete_at),
            },
        };
        let copy = Write::Run(
            run.run,
            StoredCopy {
                log,
                namespace: run.namespace,
                version: run.version,
                place,
                parts: run.parts,
                body: run.body.clone(),
            },
        );
        match run.replaces {
            Some(table) if table == place.table() => writes.push(self.old_row(copy)?),
            Some(table) => {
                writes.push(self.old_row(Write::Delete(Row::Run(table, run.run)))?);
                writes.push(self.new_row(copy)?);
            }
            None => writes.push(self.new_row(copy)?),
        }
        if let Some(last) = &run.last_run {
            let row = LastRunRow {
                run: run.run,
                body: last.body.clone(),
            };
            let write = Write::LastRun(last.id, row);
            writes.push(if last.replaces {
                self.old_row(write)?
            } else {
                self.new_row(write)?
            });
        }
        Ok(())
    }

    /// `write`, whose row must not exist. DSQL has a unique key to say so.
    fn new_row(&self, write: Write) -> Result<Write, AppendError> {
        if self.has(write.key()) {
            return Err(AppendError::RowExists);
        }
        Ok(write)
    }

    /// `write`, whose row has to exist. DSQL would do nothing, and say nothing.
    fn old_row(&self, write: Write) -> Result<Write, AppendError> {
        let row = write.key();
        if !self.has(row) {
            return Err(wrong_guess(row, "doesn't exist"));
        }
        Ok(write)
    }

    /// The keys of `run`'s parts and what they hold.
    fn parts_of(&self, run: RunKey) -> impl Iterator<Item = (PartKey, &Vec<u8>)> {
        let first = PartKey {
            part: 0,
            version: 0,
        };
        self.parts
            .range((run, first)..)
            .take_while(move |((of, _), _)| *of == run)
            .map(|((_, key), body)| (*key, body))
    }

    fn stored(&self, table: RunTable, run: RunKey) -> Option<StoredRunRow> {
        let copy = self.runs.get(&(table, run))?;
        let part = |(key, body): (PartKey, &Vec<u8>)| RunPart {
            run,
            part: key.part,
            version: key.version,
            body: body.clone(),
        };
        Some(StoredRunRow {
            run,
            log: copy.log,
            namespace: copy.namespace,
            version: copy.version,
            place: copy.place,
            parts: self
                .parts_of(run)
                .take_while(|(key, _)| key.part < copy.parts)
                .map(part)
                .collect(),
            body: copy.body.clone(),
        })
    }

    fn to_delete(&self, table: RunTable, run: RunKey) -> Option<FinishedRow> {
        let copy = self.runs.get(&(table, run))?;
        Some(FinishedRow {
            run,
            log: copy.log,
            namespace: copy.namespace,
            version: copy.version,
            place: copy.place,
            parts: self.parts_of(run).map(|(key, _)| key).collect(),
            body: copy.body.clone(),
        })
    }

    /// The runs of `table` and `log` in the order of their times, after `after`.
    fn in_time(
        &self,
        table: RunTable,
        log: u8,
        after: Option<ActiveCursor>,
    ) -> impl Iterator<Item = (OffsetDateTime, RunKey)> {
        let start = match after {
            Some(after) => Bound::Excluded((table, log, after.due_at, after.run)),
            None => {
                let first = PrimitiveDateTime::MIN.assume_utc();
                Bound::Included((table, log, first, RunKey(Uuid::nil())))
            }
        };
        self.by_time
            .range((start, Bound::Unbounded))
            .take_while(move |(of, on, ..)| (*of, *on) == (table, log))
            .map(|(_, _, at, run)| (*at, *run))
    }
}

/// At most `limit` rows and about [`PAGE_BYTES`], and at least one row if there is any.
fn page<R>(rows: impl Iterator<Item = R>, limit: usize, bytes: impl Fn(&R) -> usize) -> Vec<R> {
    let mut page = Vec::new();
    let mut taken = 0;
    for row in rows.take(limit) {
        taken += bytes(&row);
        if taken > PAGE_BYTES && !page.is_empty() {
            break;
        }
        page.push(row);
    }
    page
}

impl InMemoryFastPathStore {
    /// A handle of the same store whose calls go by `faults`. Other handles don't.
    #[cfg(any(test, feature = "test-support"))]
    #[must_use]
    pub fn with_faults(&self, faults: Arc<dyn faults::Faults>) -> Self {
        Self {
            tables: Arc::clone(&self.tables),
            faults: Some(faults),
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    async fn turn(&self, call: faults::Call<'_>, step: faults::Step) -> Result<(), faults::Fault> {
        let Some(faults) = &self.faults else {
            return Ok(());
        };
        let Some(fault) = faults.at(call, step).await else {
            return Ok(());
        };
        assert!(
            (fault, step) != (faults::Fault::Refused, faults::Step::Written),
            "what is durable can't be refused"
        );
        Err(fault)
    }

    /// Every row as it is now.
    #[cfg(test)]
    pub(super) fn rows(&self) -> Rows {
        lock(&self.tables).rows.clone()
    }

    fn read<T>(&self, read: impl FnOnce(&Rows) -> T) -> T {
        read(&lock(&self.tables).rows)
    }

    /// Give a transaction its snapshot. `decide` sees the rows as they are, and says what it
    /// writes, or why it writes nothing.
    fn begin<T>(
        &self,
        decide: impl FnOnce(&Rows) -> Result<(T, Vec<Write>), AppendError>,
    ) -> Result<(T, Transaction), AppendError> {
        let mut tables = lock(&self.tables);
        let (outcome, writes) = decide(&tables.rows)?;
        let number = tables.next;
        tables.next += 1;
        tables.open.insert(
            number,
            Open {
                keys: writes.iter().map(Write::key).collect(),
                refused: false,
            },
        );
        let transaction = Transaction {
            tables: Arc::clone(&self.tables),
            number,
            writes,
        };
        Ok((outcome, transaction))
    }
}

#[async_trait]
impl FastPathStore for InMemoryFastPathStore {
    async fn logs(&self) -> Result<Vec<LogRow>> {
        turn!(self, faults::Call::Logs, Sent);
        let logs = self.read(|rows| rows.logs.values().copied().collect());
        turn!(self, faults::Call::Logs, Read);
        Ok(logs)
    }

    async fn take_over(&self, log: u8, owner: Uuid) -> Result<LogRow> {
        turn!(self, faults::Call::TakeOver { log, owner }, Sent);
        loop {
            let (row, transaction) = self.begin(|rows| {
                let new = LogRow {
                    log,
                    logs: LOGS.into(),
                    format: FORMAT,
                    owner,
                    first_segment: 1,
                    running: 0,
                    running_bytes: 0,
                };
                let row = rows
                    .logs
                    .get(&log)
                    .map_or(new, |row| LogRow { owner, ..*row });
                Ok((row, vec![Write::Log(row)]))
            })?;
            turn!(self, faults::Call::TakeOver { log, owner }, Read);
            if transaction.commit() {
                turn!(self, faults::Call::TakeOver { log, owner }, Written);
                return Ok(row);
            }
        }
    }

    async fn claim(&self, log: u8, owner: Uuid, claim: &[u8]) -> Result<u64, AppendError> {
        if claim.len() > VALUE_BYTES {
            let bytes = claim.len();
            return Err(AppendError::Refused(format!("a claim has {bytes} bytes")));
        }
        turn!(self, faults::Call::Claim { log, owner }, Sent);
        loop {
            let (number, transaction) = self.begin(|rows| {
                let row = rows.owned(log, owner)?;
                let number = rows.next_segment(&row);
                let segment = Segment {
                    number,
                    begins: Begins::Claim,
                    body: claim.to_vec(),
                };
                let mut writes = vec![Write::Segment(log, segment)];
                if row.format < FORMAT {
                    writes.push(Write::Log(LogRow {
                        format: FORMAT,
                        ..row
                    }));
                }
                Ok((number, writes))
            })?;
            turn!(self, faults::Call::Claim { log, owner }, Read);
            if transaction.commit() {
                turn!(self, faults::Call::Claim { log, owner }, Written);
                return Ok(number);
            }
        }
    }

    async fn segments(&self, log: u8, from: u64, bytes: usize) -> Result<Vec<Segment>> {
        turn!(self, faults::Call::Segments { log, from }, Sent);
        let segments = self.read(|rows| {
            let mut segments = Vec::new();
            let mut taken = 0;
            for segment in rows.segments.range((log, from)..=(log, u64::MAX)) {
                taken += segment.1.body.len();
                if taken > bytes && !segments.is_empty() {
                    break;
                }
                segments.push(segment.1.clone());
            }
            segments
        });
        turn!(self, faults::Call::Segments { log, from }, Read);
        Ok(segments)
    }

    async fn append(&self, append: Append<'_>) -> Result<(), AppendError> {
        append.check()?;
        turn!(self, faults::Call::Append(append), Sent);
        let ((), transaction) = self.begin(|rows| Ok(((), rows.append(&append)?)))?;
        turn!(self, faults::Call::Append(append), Read);
        if !transaction.commit() {
            // DSQL gives a conflict here, which is no more than that: the caller can't tell
            // from it whether it was replaced.
            let why = "another transaction wrote one of the rows first";
            return Err(AppendError::Unknown(why.into()));
        }
        turn!(self, faults::Call::Append(append), Written);
        Ok(())
    }

    async fn last_runs(&self, ids: &[IdHash]) -> Result<Vec<Option<LastRunRow>>> {
        turn!(self, faults::Call::LastRuns(ids), Sent);
        let found = self.read(|rows| {
            ids.iter()
                .map(|id| rows.last_runs.get(id).cloned())
                .collect()
        });
        turn!(self, faults::Call::LastRuns(ids), Read);
        Ok(found)
    }

    async fn run(&self, run: RunKey) -> Result<Option<StoredRunRow>> {
        turn!(self, faults::Call::Run(run), Sent);
        let found = self.read(|rows| {
            rows.stored(RunTable::Active, run)
                .or_else(|| rows.stored(RunTable::Finished, run))
        });
        turn!(self, faults::Call::Run(run), Read);
        Ok(found)
    }

    async fn active_runs(
        &self,
        log: u8,
        after: Option<ActiveCursor>,
        limit: usize,
    ) -> Result<Vec<StoredRunRow>> {
        turn!(self, faults::Call::ActiveRuns { log }, Sent);
        let runs = self.read(|rows| {
            let runs = rows
                .in_time(RunTable::Active, log, after)
                .filter_map(|(_, run)| rows.stored(RunTable::Active, run));
            page(runs, limit, |run| {
                let parts = run.parts.iter().map(|part| part.body.len());
                run.body.len() + parts.sum::<usize>()
            })
        });
        turn!(self, faults::Call::ActiveRuns { log }, Read);
        Ok(runs)
    }

    async fn runs_to_delete(
        &self,
        log: u8,
        until: OffsetDateTime,
        limit: usize,
    ) -> Result<Vec<FinishedRow>> {
        turn!(self, faults::Call::RunsToDelete { log }, Sent);
        let runs = self.read(|rows| {
            let runs = rows
                .in_time(RunTable::Finished, log, None)
                .take_while(|(delete_at, _)| *delete_at <= until)
                .filter_map(|(_, run)| rows.to_delete(RunTable::Finished, run));
            page(runs, limit, |run| run.body.len())
        });
        turn!(self, faults::Call::RunsToDelete { log }, Read);
        Ok(runs)
    }

    async fn runs_of(&self, namespace: NamespaceId, limit: usize) -> Result<Vec<FinishedRow>> {
        turn!(self, faults::Call::RunsOf(namespace), Sent);
        let runs = self.read(|rows| {
            let of_table = |table| {
                let first = (namespace, table, RunKey(Uuid::nil()));
                let last = (namespace, table, RunKey(Uuid::max()));
                rows.by_namespace.range(first..=last)
            };
            let runs = of_table(RunTable::Finished)
                .chain(of_table(RunTable::Active))
                .filter_map(|(_, table, run)| rows.to_delete(*table, *run));
            page(runs, limit, |run| run.body.len())
        });
        turn!(self, faults::Call::RunsOf(namespace), Read);
        Ok(runs)
    }

    async fn next_deletion(&self) -> Result<Option<OffsetDateTime>> {
        turn!(self, faults::Call::NextDeletion, Sent);
        let next = self.read(|rows| {
            let first = |log| rows.in_time(RunTable::Finished, log, None).next();
            (0..LOGS).filter_map(first).map(|(at, _)| at).min()
        });
        turn!(self, faults::Call::NextDeletion, Read);
        Ok(next)
    }
}
