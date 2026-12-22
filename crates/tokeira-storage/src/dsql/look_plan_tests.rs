//! What the looks for work read on a live cluster.
//!
//! Every node sends these statements once a second, so each must read a few rows however many
//! the table has. The planner is asked twice: with the statistics as they are after many rows
//! came at once, and with new ones. Its idea of a table's size can be far too low in both
//! cases. A look that passes only with a good one would read all of a table that has grown
//! quickly.

use std::{fmt::Write as _, fs::OpenOptions, io::Write as _};

use anyhow::Result;
use sqlx::{AssertSqlSafe, PgPool, Postgres, QueryBuilder, postgres::PgArguments};

/// A look, and what its plan may read.
pub(crate) struct Look<'a> {
    pub(crate) sql: &'a str,
    pub(crate) arguments: &'a dyn Fn() -> Result<PgArguments>,
    /// The index that it reads, and nothing else.
    pub(crate) index: &'a str,
    /// How many ranges of the index it reads.
    pub(crate) ranges: usize,
    /// The columns that bound each range.
    pub(crate) bounds: &'a [&'a str],
    /// The most rows that a step may read.
    pub(crate) limit: usize,
}

/// The rows that a line of a plan says its step returned.
fn actual_rows(line: &str) -> Option<usize> {
    let (_, rows) = line.split_once("(actual ")?.1.split_once("rows=")?;
    let digits = rows.split(|c: char| !c.is_ascii_digit()).next()?;
    digits.parse().ok()
}

impl Look<'_> {
    /// Why `plan` isn't what this look may do.
    fn fault(&self, plan: &[String]) -> Option<&'static str> {
        let lines = |text: &str| {
            let found = plan.iter().filter(|line| line.contains(text));
            found.collect::<Vec<_>>()
        };
        let scans = lines(" Scan using ");
        let own = format!("Index Only Scan using {} on ", self.index);
        if scans.len() != self.ranges || !scans.iter().all(|line| line.contains(&own)) {
            return Some("it doesn't read its ranges from the index alone");
        }
        // As a filter, a column would leave the range open.
        let conditions = lines("Index Cond:");
        let bounded = |line: &&String| self.bounds.iter().all(|column| line.contains(column));
        if conditions.len() < self.ranges || !conditions.iter().all(bounded) {
            return Some("a range is open");
        }
        if !lines("Filter").is_empty() {
            return Some("the index can't test every condition");
        }
        if !lines("Sort").is_empty() {
            return Some("a range isn't in the order of the look");
        }
        let steps = lines(self.index);
        let read: Vec<_> = steps.iter().filter_map(|line| actual_rows(line)).collect();
        if read.len() < self.ranges || read.iter().any(|rows| *rows > self.limit) {
            return Some("a step reads more rows than the limit");
        }
        None
    }
}

async fn explain(pool: &PgPool, sql: &str, arguments: PgArguments) -> Result<Vec<String>> {
    let mut explain = QueryBuilder::<Postgres>::with_arguments("EXPLAIN ANALYZE ", arguments);
    explain.push(sql);
    Ok(explain.build_query_scalar().fetch_all(pool).await?)
}

/// Check the plans of `looks` at `table`, before its statistics are renewed and after.
///
/// `other_forms` are statements that no node sends. Their plans say what else the planner
/// could be asked, should it ever turn away from an index. If `TOKEIRA_LOOK_PLAN_OUTPUT`
/// names a file, every plan is added to it.
pub(crate) async fn check_looks(
    pool: &PgPool,
    table: &str,
    looks: &[Look<'_>],
    other_forms: &[&str],
) -> Result<()> {
    let (mut report, mut faults) = (String::new(), Vec::new());
    for renewed in [false, true] {
        if renewed {
            let analyze = AssertSqlSafe(format!("ANALYZE {table}"));
            sqlx::query(analyze).execute(pool).await?;
        }
        let estimate: f32 = sqlx::query_scalar("SELECT reltuples FROM pg_class WHERE relname = $1")
            .bind(table)
            .fetch_one(pool)
            .await?;
        let state = format!("{table}, statistics renewed: {renewed}, estimated rows: {estimate}");
        writeln!(report, "\n{state}")?;
        for look in looks {
            let plan = explain(pool, look.sql, (look.arguments)()?).await?;
            if let Some(fault) = look.fault(&plan) {
                faults.push(format!("{state}, {}: {fault}", look.index));
            }
            writeln!(report, "\n{}\n{}", look.sql, plan.join("\n"))?;
        }
        for sql in other_forms {
            let plan = match explain(pool, sql, PgArguments::default()).await {
                Ok(plan) => plan.join("\n"),
                Err(error) => error.to_string(),
            };
            writeln!(report, "\nnot sent by any node: {sql}\n{plan}")?;
        }
    }
    if let Some(path) = std::env::var_os("TOKEIRA_LOOK_PLAN_OUTPUT") {
        let mut file = OpenOptions::new().create(true).append(true).open(path)?;
        file.write_all(report.as_bytes())?;
    }
    assert!(faults.is_empty(), "{faults:#?}\n{report}");
    Ok(())
}

// Lines of plans that a live cluster gave, with an index's name put in. They have to be
// refused for what they are, or a look that reads the whole table could pass.
#[test]
fn a_plan_that_reads_more_than_its_ranges_is_a_fault() {
    let look = Look {
        sql: "",
        arguments: &|| Ok(PgArguments::default()),
        index: "idx_schedule_wake",
        ranges: 1,
        bounds: &["wake_bucket", "wake_at"],
        limit: 16,
    };
    let fault = |plan: &[&str]| {
        let plan: Vec<_> = plan.iter().map(|line| (*line).to_owned()).collect();
        look.fault(&plan)
    };
    let scan = "->  Index Only Scan using idx_schedule_wake on tokeira_schedule  (cost=100.16..104.18 rows=1 width=59) (actual time=0.374..0.374 rows=16 loops=1)";
    let range = "Index Cond: ((wake_bucket = '2'::smallint) AND (wake_at <= now()))";
    let storage = "-> Storage Scan on idx_schedule_wake  (cost=100.16..104.18 rows=1 width=59 loops=1) (actual rows=16 loops=1)";
    assert_eq!(fault(&[scan, range, storage]), None);

    let alone = "it doesn't read its ranges from the index alone";
    let whole_table = "->  Index Only Scan using tokeira_schedule_pkey on tokeira_schedule  (cost=100.14..115.73 rows=1 width=59) (actual time=0.886..10.532 rows=157 loops=1)";
    let looked_up = "->  Index Scan using idx_schedule_wake on tokeira_schedule  (cost=228.15..234.07 rows=96 width=59) (actual time=2.415..2.445 rows=16 loops=1)";
    for path in [whole_table, looked_up] {
        assert_eq!(fault(&[path, range, storage]), Some(alone));
    }
    assert_eq!(fault(&[scan, scan, range, storage]), Some(alone));
    assert_eq!(fault(&[]), Some(alone));

    let open = "Index Cond: (wake_bucket = '2'::smallint)";
    assert_eq!(fault(&[scan, open, storage]), Some("a range is open"));
    assert_eq!(fault(&[scan, storage]), Some("a range is open"));
    assert_eq!(
        fault(&[scan, range, "Rows Removed by Filter: 468", storage]),
        Some("the index can't test every condition")
    );
    assert_eq!(
        fault(&["Sort Key: wake_at", scan, range, storage]),
        Some("a range isn't in the order of the look")
    );
    let past_the_limit = "-> B-Tree Scan on idx_schedule_wake  (cost=100.16..104.18 rows=1 width=59 loops=1) (actual rows=157 loops=1)";
    assert_eq!(
        fault(&[scan, range, storage, past_the_limit]),
        Some("a step reads more rows than the limit")
    );
}
