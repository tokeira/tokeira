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

use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use time::OffsetDateTime;
use tokeira_types::{NamespaceId, RunKey};
use uuid::Uuid;

use super::{
    ActiveCursor, Append, AppendError, BEFORE_ALL, Begins, FORMAT, FastPathStore, FinishedRow,
    IdHash, LOGS, LastRunRow, LogRow, PAGE_BYTES, PartKey, Place, Row, RunPart, RunTable, Segment,
    StoreRun, StoredRunRow, TAKE_OVER_RETRIES, check_claim,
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

/// Give a page, as much of it as the script of a test leaves. In a server that is all of it.
macro_rules! end_early {
    ($store:expr, $call:expr, $page:ident) => {{
        #[cfg(any(test, feature = "test-support"))]
        let $page = $store.end_early($call, $page);
        Ok($page)
    }};
}

/// Why a write that lost against another one isn't durable.
const CONFLICT: &str = "another transaction wrote one of the rows first";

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

    /// The row that `log` gets if `owner` takes it over from `previous`. `None` if that isn't
    /// possible.
    fn taken_over(&self, log: u8, owner: Uuid, previous: Option<Uuid>) -> Option<LogRow> {
        match (self.logs.get(&log), previous) {
            (None, None) => Some(LogRow {
                log,
                logs: LOGS.into(),
                format: FORMAT,
                owner,
                first_segment: 1,
                running: 0,
                running_bytes: 0,
            }),
            (Some(row), Some(previous)) if row.owner == previous && row.format <= FORMAT => {
                Some(LogRow { owner, ..*row })
            }
            _ => None,
        }
    }

    /// The row of `log`, if `owner` may write from the segment `first` on.
    fn owned(&self, log: u8, owner: Uuid, first: u64) -> Result<LogRow, AppendError> {
        let row = self.logs.get(&log).copied();
        let row = row.filter(|row| row.owner == owner && row.first_segment <= first);
        let row = row.ok_or(AppendError::NotOwner)?;
        if first > self.next_segment(&row) {
            return Err(wrong_guess(Row::Segment(log, first), "would leave a gap"));
        }
        Ok(row)
    }

    /// `segment`, whose number must be free.
    fn new_segment(&self, log: u8, segment: Segment) -> Result<Write, AppendError> {
        if self.has(Row::Segment(log, segment.number)) {
            return Err(AppendError::Taken);
        }
        Ok(Write::Segment(log, segment))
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
    /// The segments decide first, as on DSQL. An append that is durable already, and is sent
    /// again with its copies, is told that its number is taken.
    fn append(&self, append: &Append<'_>) -> Result<Vec<Write>, AppendError> {
        let log = self.owned(append.log, append.owner, append.first)?;
        let mut writes = Vec::new();
        for segment in append.segments {
            writes.push(self.new_segment(append.log, segment.clone())?);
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
            if let Some((id, named)) = gone.last_run
                && self.last_runs.get(&id).is_some_and(|row| row.run == named)
            {
                writes.push(Write::Delete(Row::LastRun(id)));
            }
        }
        if let Some(trim) = append.trim {
            if trim.from != log.first_segment {
                // The check of the append has counted the wrong segments.
                return Err(wrong_guess(Row::Log(append.log), "begins elsewhere"));
            }
            let trimmed = (append.log, trim.from)..(append.log, trim.first_segment);
            let trimmed = self.segments.range(trimmed);
            writes.extend(
                trimmed.map(|((log, number), _)| Write::Delete(Row::Segment(*log, *number))),
            );
            writes.push(Write::Log(LogRow {
                first_segment: trim.first_segment,
                running: trim.running,
                running_bytes: trim.running_bytes,
                ..log
            }));
        }
        Ok(writes)
    }

    fn store(&self, log: u8, run: &StoreRun, writes: &mut Vec<Write>) -> Result<(), AppendError> {
        if let Some(table) = run.replaces
            && let Some(old) = self.runs.get(&(table, run.run))
            && (old.log, old.namespace) != (log, run.namespace)
        {
            // An update on DSQL would leave both as they were.
            let row = Row::Run(table, run.run);
            return Err(wrong_guess(row, "belongs to another log or namespace"));
        }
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
            None => Bound::Excluded((table, log, BEFORE_ALL, RunKey(Uuid::nil()))),
        };
        self.by_time
            .range((start, Bound::Unbounded))
            .take_while(move |(of, on, ..)| (*of, *on) == (table, log))
            .map(|(_, _, at, run)| (*at, *run))
    }
}

/// The first of `rows` that take at most `most` bytes, and at least one row if there is any.
fn page<R>(rows: impl Iterator<Item = R>, most: usize, bytes: impl Fn(&R) -> usize) -> Vec<R> {
    let mut page = Vec::new();
    let mut taken = 0_usize;
    for row in rows {
        taken = taken.saturating_add(bytes(&row));
        if taken > most && !page.is_empty() {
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

    #[cfg(any(test, feature = "test-support"))]
    fn end_early<R>(&self, call: faults::Call<'_>, mut page: Vec<R>) -> Vec<R> {
        if let Some(faults) = &self.faults {
            page.truncate(faults.page(call, page.len()).max(1));
        }
        page
    }

    /// The keys of all parts, those that belong to no stored run among them. The trait has no
    /// call that shows these.
    #[cfg(any(test, feature = "test-support"))]
    #[must_use]
    pub fn part_keys(&self) -> Vec<(RunKey, PartKey)> {
        self.read(|rows| rows.parts.keys().copied().collect())
    }

    /// Every row as it is now.
    #[cfg(test)]
    pub(super) fn rows(&self) -> Rows {
        lock(&self.tables).rows.clone()
    }

    /// Give a log the row that it has only after years, or under a later release.
    #[cfg(test)]
    pub(super) fn set_log(&self, row: LogRow) {
        lock(&self.tables).rows.logs.insert(row.log, row);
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

    async fn take_over(&self, log: u8, owner: Uuid, previous: Option<Uuid>) -> Result<LogRow> {
        macro_rules! at {
            ($step:ident) => {
                turn!(
                    self,
                    faults::Call::TakeOver {
                        log,
                        owner,
                        previous
                    },
                    $step
                );
            };
        }

        at!(Sent);
        for tries_left in (0..=TAKE_OVER_RETRIES).rev() {
            let (writes, transaction) = self.begin(|rows| {
                let row = rows.taken_over(log, owner, previous);
                Ok((row.is_some(), row.map(Write::Log).into_iter().collect()))
            })?;
            at!(Read);
            if transaction.commit() {
                if writes {
                    at!(Written);
                }
                break;
            }
            ensure!(tries_left > 0, "{CONFLICT}");
        }
        // A statement of its own on DSQL too, so it sees what others have done since.
        self.read(|rows| {
            let row = rows.logs.get(&log).copied();
            row.with_context(|| format!("log {log} of the fast path has no row"))
        })
    }

    async fn claim(
        &self,
        log: u8,
        owner: Uuid,
        number: u64,
        claim: &[u8],
    ) -> Result<(), AppendError> {
        check_claim(number, claim)?;
        turn!(self, faults::Call::Claim { log, owner, number }, Sent);
        for _ in 0..=TAKE_OVER_RETRIES {
            let ((), transaction) = self.begin(|rows| {
                let row = rows.owned(log, owner, number)?;
                let segment = Segment {
                    number,
                    begins: Begins::Claim,
                    body: claim.to_vec(),
                };
                let mut writes = vec![rows.new_segment(log, segment)?];
                if row.format < FORMAT {
                    writes.push(Write::Log(LogRow {
                        format: FORMAT,
                        ..row
                    }));
                }
                Ok(((), writes))
            })?;
            turn!(self, faults::Call::Claim { log, owner, number }, Read);
            if transaction.commit() {
                turn!(self, faults::Call::Claim { log, owner, number }, Written);
                return Ok(());
            }
        }
        Err(AppendError::Unknown(CONFLICT.into()))
    }

    async fn segments(&self, log: u8, from: u64, bytes: usize) -> Result<Vec<Segment>> {
        turn!(self, faults::Call::Segments { log, from }, Sent);
        let segments = self.read(|rows| {
            let segments = rows.segments.range((log, from)..=(log, u64::MAX));
            page(segments, bytes, |(_, segment)| segment.body.len())
                .into_iter()
                .map(|(_, segment)| segment.clone())
                .collect()
        });
        turn!(self, faults::Call::Segments { log, from }, Read);
        end_early!(self, faults::Call::Segments { log, from }, segments)
    }

    async fn append(&self, append: Append<'_>) -> Result<(), AppendError> {
        append.check()?;
        turn!(self, faults::Call::Append(append), Sent);
        let ((), transaction) = self.begin(|rows| Ok(((), rows.append(&append)?)))?;
        turn!(self, faults::Call::Append(append), Read);
        if !transaction.commit() {
            // DSQL gives a conflict here, which is no more than that: the caller can't tell
            // from it whether it was replaced.
            return Err(AppendError::Unknown(CONFLICT.into()));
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
            page(runs.take(limit), PAGE_BYTES, |run| {
                let parts = run.parts.iter().map(|part| part.body.len());
                run.body.len() + parts.sum::<usize>()
            })
        });
        turn!(self, faults::Call::ActiveRuns { log }, Read);
        end_early!(self, faults::Call::ActiveRuns { log }, runs)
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
            page(runs.take(limit), PAGE_BYTES, |run| run.body.len())
        });
        turn!(self, faults::Call::RunsToDelete { log }, Read);
        end_early!(self, faults::Call::RunsToDelete { log }, runs)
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
            page(runs.take(limit), PAGE_BYTES, |run| run.body.len())
        });
        turn!(self, faults::Call::RunsOf(namespace), Read);
        end_early!(self, faults::Call::RunsOf(namespace), runs)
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
