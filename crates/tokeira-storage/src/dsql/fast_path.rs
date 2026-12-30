//! The fast path's store in Aurora DSQL.
//!
//! An append is one statement in a transaction of its own (`append.rs` says how it is written),
//! so it costs one round trip and holds a connection no longer than that. Everything else here
//! happens at a start, when a run or a workflow ID isn't in memory, or in a deletion pass.
//!
//! Rows are found by their keys. A list of runs is read in two steps: first the keys, from an
//! index that has everything the look needs, and then the rows by an array of keys. Asked for
//! both at once, DSQL would fetch each row by itself.
//!
//! Nobody knows how large the rows are before they are read. A page therefore asks for as many
//! as fit if each has the largest size there is, and then for more, going by the largest that it
//! has seen.

use std::{collections::HashMap, num::TryFromIntError, sync::Arc};

use anyhow::{Context, Result};
use async_trait::async_trait;
use sqlx::{FromRow, PgConnection, Row, postgres::PgRow};
use time::OffsetDateTime;
use tokeira_types::{NamespaceId, RunKey};
use uuid::Uuid;

use super::{
    DsqlConnectionAcquirer, DsqlConnectionDirector, in_operation,
    run_repository::{READ_RETRIES, repeat_read, retry_serialization},
};
use crate::{
    DbClass,
    codec::UnknownStoredForm,
    fast_path::{
        ActiveCursor, Append, AppendError, BEFORE_ALL, Begins, FORMAT, FastPathStore, FinishedRow,
        IdHash, LOGS, LastRunRow, LogRow, PAGE_BYTES, PartKey, Place, RunPart, RunTable,
        SEGMENT_NUMBER, Segment, StoredRunRow, TAKE_OVER_RETRIES, VALUE_BYTES, check_claim, large,
    },
};

mod append;
#[cfg(all(test, feature = "dsql-integration"))]
mod live_tests;
#[cfg(test)]
mod tests;

/// The most workflow IDs that one statement looks up.
const LOOKED_UP: usize = 500;

/// The most segments or stored runs that one statement reads. If small ones are followed by the
/// largest that there are, this is 60 MiB in memory.
const ROWS_READ: usize = 64;

/// The most part numbers that one statement reads. Each part can have 960 KiB.
const PARTS_READ: u16 = 8;

/// The columns of a [`LogRow`].
macro_rules! log_row {
    () => {
        "SELECT log, logs, format, owner, first_segment, running, running_bytes"
    };
}

const LOG_ROWS: &str = concat!(log_row!(), " FROM fast_path_log ORDER BY log");

/// Create a log, unless somebody has done so.
const CREATE_LOG: &str = "\
    INSERT INTO fast_path_log (log, logs, format, owner, first_segment, running, running_bytes)
    VALUES ($1, $3, $4, $2, 1, 0, 0)
    ON CONFLICT (log) DO NOTHING";

/// Give a log from the owner that the caller has seen to another one.
const TAKE_OVER: &str = "\
    UPDATE fast_path_log SET owner = $2 WHERE log = $1 AND owner = $3 AND format <= $4";

const LOG_ROW: &str = concat!(log_row!(), " FROM fast_path_log WHERE log = $1");

/// Write a claim, under the conditions of an append.
const CLAIM: &str = "\
    WITH own AS (
        SELECT 1 FROM fast_path_log WHERE log = $1 AND owner = $2 AND first_segment <= $3
    ),
    raised AS (
        UPDATE fast_path_log SET format = $4
        WHERE log = $1 AND owner = $2 AND first_segment <= $3 AND format < $4
    )
    INSERT INTO fast_path_segment (log, segment, begins, body)
    SELECT $1, $3, $5, $6 WHERE EXISTS (SELECT 1 FROM own)";

/// The segments of a range of numbers, both ends included. With a `LIMIT` in its place, DSQL
/// would read further than that, and charge for it.
const SEGMENTS: &str = "\
    SELECT segment, begins, body FROM fast_path_segment
    WHERE log = $1 AND segment >= $2 AND segment <= $3
    ORDER BY segment";

/// Whether a segment is there, and whether the log is one that it can still be appended to.
const SEGMENT_AND_OWNER: &str = "\
    SELECT EXISTS (SELECT 1 FROM fast_path_segment WHERE log = $1 AND segment = $2),
           EXISTS (SELECT 1 FROM fast_path_log
                   WHERE log = $1 AND owner = $3 AND first_segment <= $2)";

/// Where the log goes on, for a caller that asks from before its beginning.
const NEXT_SEGMENT: &str = "\
    SELECT min(segment) FROM fast_path_segment WHERE log = $1 AND segment >= $2";

const LAST_RUNS: &str = "\
    SELECT id_hash, run_key, body FROM fast_path_last_run WHERE id_hash = ANY($1)";

/// The keys of the active runs after a place, in two ranges. DSQL uses a comparison of two
/// columns at once as a filter only, and would read the log's index from its beginning.
const ACTIVE_KEYS: &str = "\
    SELECT run_key FROM (
        (SELECT due_at, run_key FROM fast_path_active_run
         WHERE log = $1 AND due_at = $2 AND run_key > $3 ORDER BY due_at, run_key LIMIT $4)
        UNION ALL
        (SELECT due_at, run_key FROM fast_path_active_run
         WHERE log = $1 AND due_at > $2 ORDER BY due_at, run_key LIMIT $4)
    ) AS later
    ORDER BY due_at, run_key LIMIT $4";

const KEYS_TO_DELETE: &str = "\
    SELECT run_key FROM fast_path_finished_run
    WHERE log = $1 AND delete_at <= $2 ORDER BY delete_at, run_key LIMIT $3";

const FINISHED_KEYS_OF: &str = "\
    SELECT run_key FROM fast_path_finished_run
    WHERE namespace_id = $1 ORDER BY run_key LIMIT $2";

const ACTIVE_KEYS_OF: &str = "\
    SELECT run_key FROM fast_path_active_run
    WHERE namespace_id = $1 ORDER BY run_key LIMIT $2";

const NEXT_DELETION: &str = "\
    SELECT delete_at FROM fast_path_finished_run
    WHERE log = $1 ORDER BY delete_at LIMIT 1";

/// The columns of a [`CopyRow`], from the table of active runs.
macro_rules! active_copy {
    () => {
        "SELECT run_key, log, namespace_id, due_at AS at, FALSE AS finished, version, parts, body
         FROM fast_path_active_run WHERE run_key = "
    };
}

/// The columns of a [`CopyRow`], from the table of finished runs.
macro_rules! finished_copy {
    () => {
        "SELECT run_key, log, namespace_id, delete_at AS at, TRUE AS finished, version, parts, body
         FROM fast_path_finished_run WHERE run_key = "
    };
}

const ACTIVE_COPIES: &str = concat!(active_copy!(), "ANY($1)");
const FINISHED_COPIES: &str = concat!(finished_copy!(), "ANY($1)");

/// One run, wherever it is. The caller of a look-up doesn't know.
const COPY: &str = concat!(active_copy!(), "$1 UNION ALL ", finished_copy!(), "$1");

const PARTS: &str = "\
    SELECT part, version, body FROM fast_path_run_part
    WHERE run_key = $1 AND part >= $2 AND part < $3
    ORDER BY part, version";

const PART_KEYS: &str = "\
    SELECT run_key, part, version FROM fast_path_run_part WHERE run_key = ANY($1)
    ORDER BY run_key, part, version";

/// The fast path's store over the node's own connection director.
#[derive(Debug)]
pub struct DsqlFastPathStore {
    director: Arc<dyn DsqlConnectionAcquirer>,
}

impl DsqlFastPathStore {
    /// Use the node's pool and connection budgets.
    #[must_use]
    pub fn new(director: Arc<DsqlConnectionDirector>) -> Self {
        Self { director }
    }
}

/// How `begins` is stored.
fn begins_code(begins: Begins) -> i16 {
    match begins {
        Begins::Frame => 0,
        Begins::Rest => 1,
        Begins::Claim => 2,
    }
}

fn begins_of(code: i16) -> Result<Begins> {
    Ok(match code {
        0 => Begins::Frame,
        1 => Begins::Rest,
        2 => Begins::Claim,
        _ => {
            return Err(UnknownStoredForm {
                kind: "the beginning of a fast-path segment",
                found: u32::from(code.cast_unsigned()),
            }
            .into());
        }
    })
}

/// How much more a page takes.
///
/// It goes by the largest row that it has seen. Later ones can be larger, so it asks for at most
/// four times as many rows as it has, and never for more than [`ROWS_READ`].
///
/// A page that could be filled by one row has only one. Whoever asks for so little has a
/// connection that is too slow for more, and small rows say nothing of how large the next are.
#[derive(Debug)]
struct Room {
    bytes: usize,
    rows: usize,
    largest: usize,
    is_least: bool,
}

impl Room {
    fn new(bytes: usize) -> Self {
        Self {
            bytes,
            rows: 0,
            largest: 1,
            is_least: bytes <= VALUE_BYTES,
        }
    }

    /// How many rows to ask for next. 0 once the page is full, and never before the first row.
    fn ask(&self) -> usize {
        match self.rows {
            0 => (self.bytes / VALUE_BYTES).clamp(1, ROWS_READ),
            _ if self.is_least => 0,
            rows => (self.bytes / self.largest).min(4 * rows).min(ROWS_READ),
        }
    }

    /// Whether a row of `bytes` still fits. The first one always does.
    fn take(&mut self, bytes: usize) -> bool {
        if self.rows > 0 && bytes > self.bytes {
            return false;
        }
        self.bytes = self.bytes.saturating_sub(bytes);
        self.rows += 1;
        self.largest = self.largest.max(bytes);
        true
    }
}

/// A stored run as its row has it.
#[derive(Debug)]
struct CopyRow {
    run: RunKey,
    log: u8,
    namespace: NamespaceId,
    version: u64,
    place: Place,
    parts: u16,
    body: Vec<u8>,
}

/// What a release wrote into `column`, if one can have written that. If not, the error is one of
/// those that [`is_unreadable`](crate::fast_path::is_unreadable) knows.
fn number<T>(value: impl Into<i64>, column: &str) -> Result<T>
where
    T: TryFrom<i64, Error = TryFromIntError>,
{
    let value = value.into();
    T::try_from(value).with_context(|| format!("{column} is {value} in a row of the fast path"))
}

fn small(row: &PgRow, column: &str) -> Result<u16> {
    number(row.try_get::<i16, _>(column)?, column)
}

fn log_number(row: &PgRow) -> Result<u8> {
    number(row.try_get::<i16, _>("log")?, "log")
}

fn count(row: &PgRow, column: &str) -> Result<u64> {
    number(row.try_get::<i64, _>(column)?, column)
}

fn log_row(row: &PgRow) -> Result<LogRow> {
    let log = log_number(row)?;
    let read = || {
        anyhow::Ok(LogRow {
            log,
            logs: small(row, "logs")?,
            format: small(row, "format")?,
            owner: row.try_get("owner")?,
            first_segment: count(row, "first_segment")?,
            running: count(row, "running")?,
            running_bytes: count(row, "running_bytes")?,
        })
    };
    read().with_context(|| format!("log {log}"))
}

fn segment(row: &PgRow) -> Result<Segment> {
    let number = count(row, "segment")?;
    let begins = begins_of(row.try_get("begins")?);
    Ok(Segment {
        number,
        begins: begins.with_context(|| format!("segment {number}"))?,
        body: row.try_get("body")?,
    })
}

fn copy(row: &PgRow) -> Result<CopyRow> {
    let at = row.try_get("at")?;
    Ok(CopyRow {
        run: RunKey(row.try_get("run_key")?),
        log: log_number(row)?,
        namespace: NamespaceId(row.try_get("namespace_id")?),
        version: count(row, "version")?,
        place: if row.try_get("finished")? {
            Place::Finished { delete_at: at }
        } else {
            Place::Active { due_at: at }
        },
        parts: small(row, "parts")?,
        body: row.try_get("body")?,
    })
}

impl CopyRow {
    fn with_parts(self, parts: Vec<RunPart>) -> StoredRunRow {
        StoredRunRow {
            run: self.run,
            log: self.log,
            namespace: self.namespace,
            version: self.version,
            place: self.place,
            parts,
            body: self.body,
        }
    }

    fn with_part_keys(self, parts: Vec<PartKey>) -> FinishedRow {
        FinishedRow {
            run: self.run,
            log: self.log,
            namespace: self.namespace,
            version: self.version,
            place: self.place,
            parts,
            body: self.body,
        }
    }
}

/// The parts of `run` with numbers below `parts`, a few MiB at a time.
async fn read_parts(tx: &mut PgConnection, run: RunKey, parts: u16) -> Result<Vec<RunPart>> {
    let mut found = Vec::with_capacity(parts.into());
    for from in (0..parts).step_by(PARTS_READ.into()) {
        let to = parts.min(from.saturating_add(PARTS_READ));
        let rows = sqlx::query(PARTS)
            .bind(run.0)
            .bind(i16::try_from(from).context("the number of a part")?)
            .bind(i16::try_from(to).context("the number of a part")?)
            .fetch_all(&mut *tx)
            .await?;
        for row in &rows {
            found.push(RunPart {
                run,
                part: small(row, "part")?,
                version: count(row, "version")?,
                body: row.try_get("body")?,
            });
        }
    }
    Ok(found)
}

/// Where the parts of runs are read. That is a connection, except in a test.
trait PartReads {
    /// The parts of `run` with numbers below `parts`, in every version.
    async fn parts(&mut self, run: RunKey, parts: u16) -> Result<Vec<RunPart>>;
}

impl PartReads for PgConnection {
    async fn parts(&mut self, run: RunKey, parts: u16) -> Result<Vec<RunPart>> {
        read_parts(self, run, parts).await
    }
}

/// `copies`, each with its parts, up to the one that fills the page.
///
/// The rows of the runs don't say how large their parts are, or how many have a second version.
/// So this counts what was read.
async fn with_parts(reads: &mut impl PartReads, copies: Vec<CopyRow>) -> Result<Vec<StoredRunRow>> {
    let mut runs = Vec::with_capacity(copies.len());
    let mut taken = 0;
    for copy in copies {
        let parts = reads.parts(copy.run, copy.parts).await?;
        taken += copy.body.len();
        taken += parts.iter().map(|part| part.body.len()).sum::<usize>();
        runs.push(copy.with_parts(parts));
        if taken >= PAGE_BYTES {
            break;
        }
    }
    Ok(runs)
}

/// The next rows of `table` in the order of `keys`, as many as `room` has room for, and none
/// once it is full. What they take is `bytes` of each.
async fn read_copies(
    tx: &mut PgConnection,
    table: RunTable,
    mut keys: &[Uuid],
    room: &mut Room,
    bytes: fn(&CopyRow) -> usize,
) -> Result<Vec<CopyRow>> {
    let mut page = Vec::new();
    loop {
        let (now, later) = keys.split_at(room.ask().min(keys.len()));
        if now.is_empty() {
            return Ok(page);
        }
        keys = later;
        let rows = sqlx::query(match table {
            RunTable::Active => ACTIVE_COPIES,
            RunTable::Finished => FINISHED_COPIES,
        })
        .bind(now)
        .fetch_all(&mut *tx)
        .await?;
        let mut found = HashMap::with_capacity(rows.len());
        for row in &rows {
            let copy = copy(row)?;
            found.insert(copy.run.0, copy);
        }
        for key in now {
            // The snapshot that has the key has the row.
            let copy = found.remove(key).context("a run of the index has no row")?;
            if !room.take(bytes(&copy)) {
                return Ok(page);
            }
            page.push(copy);
        }
    }
}

/// `copies`, each with the keys of its parts.
async fn with_part_keys(tx: &mut PgConnection, copies: Vec<CopyRow>) -> Result<Vec<FinishedRow>> {
    #[derive(FromRow)]
    struct Key {
        run_key: Uuid,
        part: i16,
        version: i64,
    }

    if copies.is_empty() {
        return Ok(Vec::new());
    }
    let runs: Vec<Uuid> = copies.iter().map(|copy| copy.run.0).collect();
    let keys: Vec<Key> = sqlx::query_as(PART_KEYS).bind(&runs).fetch_all(tx).await?;
    let mut parts: HashMap<Uuid, Vec<PartKey>> = HashMap::new();
    for key in keys {
        parts.entry(key.run_key).or_default().push(PartKey {
            part: u16::try_from(key.part).context("the number of a part is negative")?,
            version: number(key.version, "version")?,
        });
    }
    Ok(copies
        .into_iter()
        .map(|copy| {
            let parts = parts.remove(&copy.run.0).unwrap_or_default();
            copy.with_part_keys(parts)
        })
        .collect())
}

/// What the failure of a write says to the caller.
///
/// A refused commit is a conflict with another transaction, and says nothing about the log's
/// owner. So the caller has to look, as after an answer that never came.
///
/// [`AppendError::RowExists`] isn't the last word. It also stands for a violation whose
/// constraint isn't known, and the segment can be there as well ([`failed_append`]).
fn append_error(error: &anyhow::Error) -> AppendError {
    let said = || format!("{error:#}");
    match error.chain().find_map(|cause| cause.downcast_ref()) {
        Some(sqlx::Error::Database(database)) if database.is_unique_violation() => {
            if database.constraint() == Some("fast_path_segment_pkey") {
                AppendError::Taken
            } else {
                AppendError::RowExists
            }
        }
        // Data exceptions, and more than DSQL's limits allow. The same bytes would meet them
        // again.
        Some(sqlx::Error::Database(database))
            if database
                .code()
                .is_some_and(|code| code.starts_with("22") || code.starts_with("54")) =>
        {
            AppendError::Refused(said())
        }
        Some(sqlx::Error::Encode(_)) => AppendError::Refused(said()),
        _ => AppendError::Unknown(said()),
    }
}

/// What an append failed for.
///
/// PostgreSQL doesn't promise which of several violations it reports. If the append is durable
/// already, its copies are there as well as its segment. So a row that exists needs `look`, which
/// says whether the first segment is there, and whether the log would still take it. If the
/// segment is there, its number is taken, whoever owns the log by then. After any other error
/// `look` isn't asked.
async fn failed_append(
    error: &anyhow::Error,
    look: impl Future<Output = Result<(bool, bool)>>,
) -> AppendError {
    let error = append_error(error);
    if error != AppendError::RowExists {
        return error;
    }
    match look.await {
        Ok((true, _)) => AppendError::Taken,
        Ok((false, true)) => AppendError::RowExists,
        // The segment can have been there and be trimmed.
        Ok((false, false)) => AppendError::Unknown(
            "a row of it exists, and the log has another owner or begins after it by now".into(),
        ),
        Err(error) => AppendError::Unknown(format!("{error:#}")),
    }
}

/// The last number of a range of `ask` numbers from `from` on.
fn last_asked(from: i64, ask: usize) -> i64 {
    let further = ask.saturating_sub(1);
    from.saturating_add(i64::try_from(further).unwrap_or(i64::MAX))
}

/// Where the segments of a log are read. That is a connection, except in a test. Each read sees
/// the log as it is at that moment.
trait SegmentReads {
    /// The segments of `log` with these numbers, both ends included, in their order.
    async fn range(&mut self, log: i16, from: i64, to: i64) -> Result<Vec<Segment>>;

    /// The first number of `log` from `from` on that is written.
    async fn next(&mut self, log: i16, from: i64) -> Result<Option<i64>>;
}

impl SegmentReads for PgConnection {
    async fn range(&mut self, log: i16, from: i64, to: i64) -> Result<Vec<Segment>> {
        let rows = sqlx::query(SEGMENTS)
            .bind(log)
            .bind(from)
            .bind(to)
            .fetch_all(self)
            .await?;
        rows.iter().map(segment).collect()
    }

    async fn next(&mut self, log: i16, from: i64) -> Result<Option<i64>> {
        let next = sqlx::query_scalar(NEXT_SEGMENT)
            .bind(log)
            .bind(from)
            .fetch_one(self)
            .await?;
        Ok(next)
    }
}

/// A page of the segments of `log` from `from` on, of about `bytes`.
async fn read_segments(
    reads: &mut impl SegmentReads,
    log: i16,
    mut from: i64,
    bytes: usize,
) -> Result<Vec<Segment>> {
    let mut room = Room::new(bytes);
    let mut page = Vec::new();
    loop {
        let ask = room.ask();
        let to = last_asked(from, ask);
        let segments = reads.range(log, from, to).await?;
        // Another server can have taken the log over since the last range, and trimmed what was
        // to come next.
        let gap = |first: &Segment| first.number > from.cast_unsigned();
        if !page.is_empty() && segments.first().is_some_and(gap) {
            return Ok(page);
        }
        let found = segments.len();
        for segment in segments {
            if !room.take(segment.body.len()) {
                return Ok(page);
            }
            page.push(segment);
        }
        if page.is_empty() {
            // The range is looked at again. An append can have filled it meanwhile and gone on
            // behind it, and a page that began behind it would hide the append's beginning.
            let Some(next) = reads.next(log, from).await? else {
                return Ok(page);
            };
            from = next;
            continue;
        }
        // The numbers have no gap, so the log ends where one is missing.
        if found < ask || room.ask() == 0 {
            return Ok(page);
        }
        // After the largest number there is nothing.
        let Some(after) = to.checked_add(1) else {
            return Ok(page);
        };
        from = after;
    }
}

/// `limit` for a statement. No table has as many rows as the largest number.
fn at_most(limit: usize) -> i64 {
    i64::try_from(limit).unwrap_or(i64::MAX)
}

#[async_trait]
impl FastPathStore for DsqlFastPathStore {
    async fn logs(&self) -> Result<Vec<LogRow>> {
        in_operation(tracing::debug_span!("dsql.fast_path.logs"), async move {
            repeat_read!(self.director, DbClass::Maintenance, |permit| {
                sqlx::query(LOG_ROWS)
                    .fetch_all(permit.connection()?)
                    .await?
                    .iter()
                    .map(log_row)
                    .collect::<Result<Vec<_>>>()
            })
        })
        .await
    }

    async fn take_over(&self, log: u8, owner: Uuid, previous: Option<Uuid>) -> Result<LogRow> {
        in_operation(
            tracing::debug_span!("dsql.fast_path.take_over"),
            async move {
                let mut permit = self.director.acquire(DbClass::Maintenance).await?;
                // After a conflict the same condition is tested again, on what the other
                // transaction has left.
                retry_serialization!(TAKE_OVER_RETRIES, {
                    let format = i16::try_from(FORMAT)?;
                    let query = match previous {
                        None => sqlx::query(CREATE_LOG)
                            .bind(i16::from(log))
                            .bind(owner)
                            .bind(i16::from(LOGS))
                            .bind(format),
                        Some(previous) => sqlx::query(TAKE_OVER)
                            .bind(i16::from(log))
                            .bind(owner)
                            .bind(previous)
                            .bind(format),
                    };
                    query.execute(permit.connection()?).await?;
                    Ok(())
                })?;
                // Whether the row was written just now or by an earlier attempt, or belongs to
                // somebody else, only a look tells.
                retry_serialization!(READ_RETRIES, {
                    let found = sqlx::query(LOG_ROW)
                        .bind(i16::from(log))
                        .fetch_optional(permit.connection()?)
                        .await?;
                    let found =
                        found.with_context(|| format!("log {log} of the fast path has no row"))?;
                    log_row(&found)
                })
            },
        )
        .await
    }

    async fn claim(
        &self,
        log: u8,
        owner: Uuid,
        number: u64,
        claim: &[u8],
    ) -> Result<(), AppendError> {
        let number = check_claim(number, claim)?;
        let written = in_operation(tracing::debug_span!("dsql.fast_path.claim"), async move {
            let mut permit = self.director.acquire(DbClass::Maintenance).await?;
            retry_serialization!(TAKE_OVER_RETRIES, {
                let done = sqlx::query(CLAIM)
                    .bind(i16::from(log))
                    .bind(owner)
                    .bind(number)
                    .bind(i16::try_from(FORMAT)?)
                    .bind(begins_code(Begins::Claim))
                    .bind(claim)
                    .execute(permit.connection()?)
                    .await?;
                Ok(done.rows_affected())
            })
        })
        .await;
        match written {
            Ok(0) => Err(AppendError::NotOwner),
            Ok(_) => Ok(()),
            // The statement inserts nothing but the segment.
            Err(error) => Err(match append_error(&error) {
                AppendError::RowExists => AppendError::Taken,
                error => error,
            }),
        }
    }

    async fn segments(&self, log: u8, from: u64, bytes: usize) -> Result<Vec<Segment>> {
        let Ok(from) = i64::try_from(from) else {
            // No segment has such a number.
            return Ok(Vec::new());
        };
        in_operation(
            tracing::debug_span!("dsql.fast_path.segments"),
            async move {
                repeat_read!(self.director, DbClass::Maintenance, |permit| {
                    read_segments(permit.connection()?, log.into(), from, bytes).await
                })
            },
        )
        .await
    }

    async fn append(&self, append: Append<'_>) -> Result<(), AppendError> {
        append.check()?;
        let mut statement = append::statement(&append)?;
        // With rows of runs in it, hardly any two statements have the same text. Kept on the
        // connection, they would push out those that do.
        let lasting =
            append.stored.is_empty() && append.parts.is_empty() && append.deleted.is_empty();
        let written = in_operation(tracing::debug_span!("dsql.fast_path.append"), async move {
            let mut permit = self.director.acquire(DbClass::Commit).await?;
            let done = statement
                .build()
                .persistent(lasting)
                .execute(permit.connection()?)
                .await?;
            Ok(done.rows_affected())
        })
        .await;
        let error = match written {
            Ok(0) => return Err(AppendError::NotOwner),
            Ok(_) => return Ok(()),
            Err(error) => error,
        };
        let first = large(append.first, SEGMENT_NUMBER)?;
        // Most failures need no look, and then there is no operation either.
        let look = async {
            in_operation(
                tracing::debug_span!("dsql.fast_path.append_look"),
                async move {
                    repeat_read!(self.director, DbClass::Commit, |permit| {
                        let found: (bool, bool) = sqlx::query_as(SEGMENT_AND_OWNER)
                            .bind(i16::from(append.log))
                            .bind(first)
                            .bind(append.owner)
                            .fetch_one(permit.connection()?)
                            .await?;
                        Ok(found)
                    })
                },
            )
            .await
        };
        Err(failed_append(&error, look).await)
    }

    async fn last_runs(&self, ids: &[IdHash]) -> Result<Vec<Option<LastRunRow>>> {
        in_operation(
            tracing::debug_span!("dsql.fast_path.last_runs"),
            async move {
                repeat_read!(self.director, |permit| {
                    let mut found = HashMap::with_capacity(ids.len());
                    for ids in ids.chunks(LOOKED_UP) {
                        let ids: Vec<Uuid> = ids.iter().map(|id| id.0).collect();
                        let rows: Vec<(Uuid, Uuid, Vec<u8>)> = sqlx::query_as(LAST_RUNS)
                            .bind(ids)
                            .fetch_all(permit.connection()?)
                            .await?;
                        for (id, run, body) in rows {
                            let run = RunKey(run);
                            found.insert(IdHash(id), LastRunRow { run, body });
                        }
                    }
                    Ok(ids.iter().map(|id| found.get(id).cloned()).collect())
                })
            },
        )
        .await
    }

    async fn run(&self, run: RunKey) -> Result<Option<StoredRunRow>> {
        in_operation(tracing::debug_span!("dsql.fast_path.run"), async move {
            repeat_read!(self.director, |permit| {
                let row = sqlx::query(COPY)
                    .bind(run.0)
                    .fetch_optional(permit.connection()?)
                    .await?;
                let Some(found) = row.as_ref().map(copy).transpose()? else {
                    return Ok(None);
                };
                if found.parts == 0 {
                    return Ok(Some(found.with_parts(Vec::new())));
                }
                // Row and parts have to be of one moment. Few runs have parts, so only these
                // pay for a transaction.
                let mut tx = permit.begin_read_only().await?;
                let row = sqlx::query(COPY)
                    .bind(run.0)
                    .fetch_optional(&mut *tx)
                    .await?;
                let found = match row.as_ref().map(copy).transpose()? {
                    Some(found) => {
                        let parts = read_parts(&mut tx, run, found.parts).await?;
                        Some(found.with_parts(parts))
                    }
                    None => None,
                };
                tx.commit().await?;
                Ok(found)
            })
        })
        .await
    }

    async fn active_runs(
        &self,
        log: u8,
        after: Option<ActiveCursor>,
        limit: usize,
    ) -> Result<Vec<StoredRunRow>> {
        let after = after.unwrap_or(ActiveCursor {
            due_at: BEFORE_ALL,
            run: RunKey(Uuid::nil()),
        });
        in_operation(
            tracing::debug_span!("dsql.fast_path.active_runs"),
            async move {
                repeat_read!(self.director, DbClass::Maintenance, |permit| {
                    let mut tx = permit.begin_read_only().await?;
                    let keys: Vec<Uuid> = sqlx::query_scalar(ACTIVE_KEYS)
                        .bind(i16::from(log))
                        .bind(after.due_at)
                        .bind(after.run.0)
                        .bind(at_most(limit))
                        .fetch_all(&mut *tx)
                        .await?;
                    let mut room = Room::new(PAGE_BYTES);
                    let bytes =
                        |copy: &CopyRow| copy.body.len() + usize::from(copy.parts) * VALUE_BYTES;
                    let copies =
                        read_copies(&mut tx, RunTable::Active, &keys, &mut room, bytes).await?;
                    let runs = with_parts(&mut *tx, copies).await?;
                    tx.commit().await?;
                    Ok(runs)
                })
            },
        )
        .await
    }

    async fn runs_to_delete(
        &self,
        log: u8,
        until: OffsetDateTime,
        limit: usize,
    ) -> Result<Vec<FinishedRow>> {
        in_operation(
            tracing::debug_span!("dsql.fast_path.runs_to_delete"),
            async move {
                repeat_read!(self.director, DbClass::Maintenance, |permit| {
                    let mut tx = permit.begin_read_only().await?;
                    let keys: Vec<Uuid> = sqlx::query_scalar(KEYS_TO_DELETE)
                        .bind(i16::from(log))
                        .bind(until)
                        .bind(at_most(limit))
                        .fetch_all(&mut *tx)
                        .await?;
                    let mut room = Room::new(PAGE_BYTES);
                    let bytes = |copy: &CopyRow| copy.body.len();
                    let copies =
                        read_copies(&mut tx, RunTable::Finished, &keys, &mut room, bytes).await?;
                    let runs = with_part_keys(&mut tx, copies).await?;
                    tx.commit().await?;
                    Ok(runs)
                })
            },
        )
        .await
    }

    async fn runs_of(&self, namespace: NamespaceId, limit: usize) -> Result<Vec<FinishedRow>> {
        in_operation(tracing::debug_span!("dsql.fast_path.runs_of"), async move {
            repeat_read!(self.director, DbClass::Maintenance, |permit| {
                let mut tx = permit.begin_read_only().await?;
                let mut room = Room::new(PAGE_BYTES);
                let bytes = |copy: &CopyRow| copy.body.len();
                let mut copies = Vec::new();
                for (table, keys_of) in [
                    (RunTable::Finished, FINISHED_KEYS_OF),
                    (RunTable::Active, ACTIVE_KEYS_OF),
                ] {
                    let keys: Vec<Uuid> = sqlx::query_scalar(keys_of)
                        .bind(namespace.0)
                        .bind(at_most(limit - copies.len()))
                        .fetch_all(&mut *tx)
                        .await?;
                    let found = read_copies(&mut tx, table, &keys, &mut room, bytes).await?;
                    let full = found.len() < keys.len();
                    copies.extend(found);
                    if full {
                        break;
                    }
                }
                let runs = with_part_keys(&mut tx, copies).await?;
                tx.commit().await?;
                Ok(runs)
            })
        })
        .await
    }

    async fn next_deletion(&self) -> Result<Option<OffsetDateTime>> {
        in_operation(
            tracing::debug_span!("dsql.fast_path.next_deletion"),
            async move {
                repeat_read!(self.director, DbClass::Maintenance, |permit| {
                    let mut next: Option<OffsetDateTime> = None;
                    for log in 0..LOGS {
                        let first: Option<OffsetDateTime> = sqlx::query_scalar(NEXT_DELETION)
                            .bind(i16::from(log))
                            .fetch_optional(permit.connection()?)
                            .await?;
                        next = next.into_iter().chain(first).min();
                    }
                    Ok(next)
                })
            },
        )
        .await
    }
}
