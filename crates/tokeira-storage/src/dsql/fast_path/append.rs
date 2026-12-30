//! The one statement of an append.
//!
//! It has as many parts as there is something to do, and all of them see the store as it was
//! when the statement began. How each is written decides how long an append takes, because
//! DSQL otherwise fetches each row by itself. These rules come from measurements on DSQL, and
//! the tests here keep them:
//!
//! - **Every part checks the log's row itself.** The first part, `own`, has a row if the log
//!   names this server and doesn't begin after this append, and none otherwise. What a part
//!   writes depends on it.
//! - **New rows are plain inserts.** The caller knows what exists. `ON CONFLICT` takes about
//!   0.4 ms for each row.
//! - **Rows are changed and deleted by an array of keys, with the check inside the array.** If
//!   `own` has no row there is no array but `NULL`, and no key is one of that. With the check
//!   beside it, as an `EXISTS` of its own, or with `RETURNING`, a deletion of 55 rows takes four
//!   times as long.
//! - **The array is read out of `own` and cast once more.** PostgreSQL ignores a second pair of
//!   parentheses around a query. So `run_key = ANY((SELECT $1::uuid[] FROM own))` compares a
//!   key with each row of the query, which is a whole array, and is refused. With the cast
//!   behind the parentheses the query is a single value, and `ANY` looks into it.
//! - **Segments are trimmed by range.** By a list of numbers it costs five times as much.
//!
//! The segments are what the statement itself inserts, so the number of rows that it reports is
//! theirs: 0 if `own` has no row.

use std::{collections::BTreeSet, fmt::Display};

use sqlx::{Postgres, QueryBuilder};
use tokeira_types::RunKey;
use uuid::Uuid;

use super::begins_code;
use crate::fast_path::{
    Append, AppendError, PART, PARTS, PartKey, RUNNING, RUNNING_BYTES, RunTable, SEGMENT_NUMBER,
    StoreLastRun, StoreRun, VERSION_OF_A_RUN, large, small,
};

/// The statement of `append`, with everything that it binds. It names nothing twice, which
/// [`Append::check`] has seen to.
pub(super) fn statement(append: &Append<'_>) -> Result<QueryBuilder<Postgres>, AppendError> {
    let mut sql = Statement(QueryBuilder::new(
        "WITH own AS (SELECT 1 FROM fast_path_log WHERE log = ",
    ));
    // $1, $2 and $3, which later parts name again.
    sql.0
        .push_bind(i16::from(append.log))
        .push(" AND owner = ")
        .push_bind(append.owner)
        .push(" AND first_segment <= ")
        .push_bind(large(append.first, SEGMENT_NUMBER)?)
        .push(")");
    for table in [RunTable::Active, RunTable::Finished] {
        sql.runs(append, table)?;
    }
    sql.last_runs(append);
    sql.run_parts(append)?;
    sql.trim(append)?;
    sql.segments(append)?;
    Ok(sql.0)
}

struct Statement(QueryBuilder<Postgres>);

impl Statement {
    /// Begin a further part.
    fn part(&mut self, name: impl Display) -> &mut QueryBuilder<Postgres> {
        self.0.push(",\n").push(name).push(" AS (")
    }

    /// `column` is one of `keys`, if `own` has a row. `kind` is the type of one key.
    fn one_of<'a, K>(&mut self, column: &str, keys: Vec<K>, kind: &str)
    where
        Vec<K>: sqlx::Encode<'a, Postgres> + sqlx::Type<Postgres>,
    {
        self.0
            .push(column)
            .push(" = ANY((SELECT ")
            .push_bind(keys)
            .push(format_args!("::{kind}[] FROM own)::{kind}[])"));
    }

    /// What happens to one of the two tables of stored runs.
    fn runs(&mut self, append: &Append<'_>, table: RunTable) -> Result<(), AppendError> {
        let (place, name, time) = match table {
            RunTable::Active => ("active", "fast_path_active_run", "due_at"),
            RunTable::Finished => ("finished", "fast_path_finished_run", "delete_at"),
        };

        let moved = append
            .stored
            .iter()
            .filter(|run| run.replaces == Some(table) && run.place.table() != table);
        let deleted = append
            .deleted
            .iter()
            .filter(|gone| gone.copy == Some(table));
        let gone: Vec<Uuid> = moved
            .map(|run| run.run.0)
            .chain(deleted.map(|gone| gone.run.0))
            .collect();
        if !gone.is_empty() {
            self.part(format_args!("{place}_gone"))
                .push(format_args!("DELETE FROM {name} WHERE "));
            self.one_of("run_key", gone, "uuid");
            self.0.push(")");
        }

        let here = append
            .stored
            .iter()
            .filter(|run| run.place.table() == table);
        let (old, new): (Vec<_>, Vec<_>) = here.partition(|run| run.replaces == Some(table));
        if !old.is_empty() {
            self.part(format_args!("{place}_again")).push(format_args!(
                "UPDATE {name} AS t SET {time} = v.at, version = v.version, parts = v.parts, \
                 body = v.body FROM ("
            ));
            self.copies(append.log, &old)?;
            self.0.push(
                ") AS v(run_key, log, namespace_id, at, version, parts, body) \
                 WHERE t.run_key = v.run_key AND ",
            );
            let keys = old.iter().map(|run| run.run.0).collect();
            self.one_of("t.run_key", keys, "uuid");
            self.0.push(")");
        }
        if !new.is_empty() {
            self.part(format_args!("{place}_new")).push(format_args!(
                "INSERT INTO {name} (run_key, log, namespace_id, {time}, version, parts, body) \
                 SELECT v.* FROM ("
            ));
            self.copies(append.log, &new)?;
            self.0.push(") AS v WHERE EXISTS (SELECT 1 FROM own))");
        }
        Ok(())
    }

    /// The rows of stored runs, as values.
    fn copies(&mut self, log: u8, runs: &[&StoreRun]) -> Result<(), AppendError> {
        let mut rows = Vec::with_capacity(runs.len());
        for run in runs {
            rows.push((
                run,
                large(run.version, VERSION_OF_A_RUN)?,
                small(run.parts, PARTS)?,
            ));
        }
        self.0.push_values(rows, |mut row, (run, version, parts)| {
            row.push_bind(run.run.0)
                .push_unseparated("::uuid")
                .push_bind(i16::from(log))
                .push_unseparated("::smallint")
                .push_bind(run.namespace.0)
                .push_unseparated("::uuid")
                .push_bind(run.place.at())
                .push_unseparated("::timestamptz")
                .push_bind(version)
                .push_unseparated("::bigint")
                .push_bind(parts)
                .push_unseparated("::smallint")
                .push_bind(run.body.as_slice())
                .push_unseparated("::bytea");
        });
        Ok(())
    }

    /// The rows by which a start decides.
    fn last_runs(&mut self, append: &Append<'_>) {
        let gone = append.deleted.iter().filter_map(|gone| gone.last_run);
        let (ids, named): (Vec<Uuid>, Vec<Uuid>) = gone.map(|(id, run)| (id.0, run.0)).unzip();
        if !ids.is_empty() {
            self.part("ids_gone")
                .push("DELETE FROM fast_path_last_run WHERE ");
            self.one_of("id_hash", ids, "uuid");
            // The rows are found by their keys, and this only looks at what is found. A run
            // belongs to one workflow ID, so it needs no join to say which run goes with which.
            self.0
                .push(" AND run_key = ANY(")
                .push_bind(named)
                .push("::uuid[]))");
        }

        let rows = append
            .stored
            .iter()
            .filter_map(|run| Some((run.run, run.last_run.as_ref()?)));
        let (old, new): (Vec<_>, Vec<_>) = rows.partition(|(_, last)| last.replaces);
        let values = |sql: &mut QueryBuilder<Postgres>, rows: &[(RunKey, &StoreLastRun)]| {
            sql.push_values(rows, |mut row, (run, last)| {
                row.push_bind(last.id.0)
                    .push_unseparated("::uuid")
                    .push_bind(run.0)
                    .push_unseparated("::uuid")
                    .push_bind(last.body.as_slice())
                    .push_unseparated("::bytea");
            });
        };
        if !old.is_empty() {
            self.part("ids_again").push(
                "UPDATE fast_path_last_run AS t SET run_key = v.run_key, body = v.body FROM (",
            );
            values(&mut self.0, &old);
            self.0
                .push(") AS v(id_hash, run_key, body) WHERE t.id_hash = v.id_hash AND ");
            let keys = old.iter().map(|(_, last)| last.id.0).collect();
            self.one_of("t.id_hash", keys, "uuid");
            self.0.push(")");
        }
        if !new.is_empty() {
            self.part("ids_new")
                .push("INSERT INTO fast_path_last_run (id_hash, run_key, body) SELECT v.* FROM (");
            values(&mut self.0, &new);
            self.0.push(") AS v WHERE EXISTS (SELECT 1 FROM own))");
        }
    }

    /// The parts of runs that are too large for one row.
    fn run_parts(&mut self, append: &Append<'_>) -> Result<(), AppendError> {
        let mut gone = Vec::new();
        for run in append.deleted {
            for PartKey { part, version } in &run.parts {
                gone.push((
                    run.run.0,
                    small(*part, PART)?,
                    large(*version, VERSION_OF_A_RUN)?,
                ));
            }
        }
        if !gone.is_empty() {
            // A part has three columns in its key. The arrays name the runs and the numbers,
            // so that DSQL reads little besides these parts, and the join picks them out: a
            // newer version of a number has to stay.
            self.part("parts_gone")
                .push("DELETE FROM fast_path_run_part AS t USING (");
            let runs: BTreeSet<Uuid> = gone.iter().map(|(run, ..)| *run).collect();
            let numbers: BTreeSet<i16> = gone.iter().map(|(_, part, _)| *part).collect();
            self.0.push_values(gone, |mut row, (run, part, version)| {
                row.push_bind(run)
                    .push_unseparated("::uuid")
                    .push_bind(part)
                    .push_unseparated("::smallint")
                    .push_bind(version)
                    .push_unseparated("::bigint");
            });
            self.0.push(
                ") AS v(run_key, part, version) WHERE t.run_key = v.run_key \
                 AND t.part = v.part AND t.version = v.version AND ",
            );
            self.one_of("t.run_key", Vec::from_iter(runs), "uuid");
            self.0.push(" AND ");
            self.one_of("t.part", Vec::from_iter(numbers), "smallint");
            self.0.push(")");
        }

        let mut new = Vec::with_capacity(append.parts.len());
        for part in append.parts {
            new.push((
                part,
                small(part.part, PART)?,
                large(part.version, VERSION_OF_A_RUN)?,
            ));
        }
        if !new.is_empty() {
            self.part("parts_new").push(
                "INSERT INTO fast_path_run_part (run_key, part, version, body) \
                 SELECT v.* FROM (",
            );
            self.0.push_values(new, |mut row, (part, number, version)| {
                row.push_bind(part.run.0)
                    .push_unseparated("::uuid")
                    .push_bind(number)
                    .push_unseparated("::smallint")
                    .push_bind(version)
                    .push_unseparated("::bigint")
                    .push_bind(part.body.as_slice())
                    .push_unseparated("::bytea");
            });
            self.0.push(") AS v WHERE EXISTS (SELECT 1 FROM own))");
        }
        Ok(())
    }

    fn trim(&mut self, append: &Append<'_>) -> Result<(), AppendError> {
        let Some(trim) = append.trim else {
            return Ok(());
        };
        let first = large(trim.first_segment, SEGMENT_NUMBER)?;
        // The range has both ends, so that it is the one which the append was checked with.
        self.part("trimmed")
            .push("DELETE FROM fast_path_segment WHERE log = $1 AND segment >= ")
            .push_bind(large(trim.from, SEGMENT_NUMBER)?)
            .push(" AND segment < (SELECT ")
            .push_bind(first)
            .push("::bigint FROM own))");
        // The log's own row is found by its key, so it is tested where it is.
        self.part("begun")
            .push("UPDATE fast_path_log SET first_segment = ")
            .push_bind(first)
            .push(", running = ")
            .push_bind(large(trim.running, RUNNING)?)
            .push(", running_bytes = ")
            .push_bind(large(trim.running_bytes, RUNNING_BYTES)?)
            .push(" WHERE log = $1 AND owner = $2 AND first_segment <= $3)");
        Ok(())
    }

    fn segments(&mut self, append: &Append<'_>) -> Result<(), AppendError> {
        let mut rows = Vec::with_capacity(append.segments.len());
        for segment in append.segments {
            let number = large(segment.number, SEGMENT_NUMBER)?;
            rows.push((number, segment));
        }
        self.0.push(
            "\nINSERT INTO fast_path_segment (log, segment, begins, body) \
             SELECT $1, s.segment, s.begins, s.body FROM (",
        );
        self.0.push_values(rows, |mut row, (number, segment)| {
            row.push_bind(number)
                .push_unseparated("::bigint")
                .push_bind(begins_code(segment.begins))
                .push_unseparated("::smallint")
                .push_bind(segment.body.as_slice())
                .push_unseparated("::bytea");
        });
        self.0
            .push(") AS s(segment, begins, body) WHERE EXISTS (SELECT 1 FROM own)");
        Ok(())
    }
}
