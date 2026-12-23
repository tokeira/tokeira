//! What the looks for work read on a live cluster, and what other statements cost there.
//!
//! Every node sends these statements once a second, so each must read a few rows however many
//! the table has. The planner is asked twice: with the statistics as they are after many rows
//! came at once, and with new ones. Its idea of a table's size can be far too low in both
//! cases. A look that passes only with a good one would read all of a table that has grown
//! quickly.

use std::{fmt::Write as _, fs::OpenOptions, io::Write as _};

use anyhow::Result;
use sqlx::{PgExecutor, PgPool, Postgres, QueryBuilder, postgres::PgArguments};

/// How many entries the lowest step of a plan, the B-tree scan, reads at least if the range
/// has them. It reads a page of so many and stops there. The step above it applies the limit,
/// and nothing beyond that leaves the storage. A live cluster read 100 of 157 entries for a
/// limit of 16, and 100 for one of 64.
const BTREE_PAGE_ENTRIES: usize = 100;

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
    /// The most rows that a step may return, at most [`BTREE_PAGE_ENTRIES`]. The B-tree scan
    /// may return a page of those.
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
        let (lowest, others): (Vec<_>, Vec<_>) = steps
            .into_iter()
            .filter_map(|line| Some((line.contains("B-Tree Scan "), actual_rows(line)?)))
            .partition(|(lowest, _)| *lowest);
        // Each range has one of the lowest, and above it the two that the limit holds for.
        if lowest.len() != self.ranges || others.len() != 2 * self.ranges {
            return Some("a range has other steps than expected");
        }
        if others.iter().any(|(_, rows)| *rows > self.limit) {
            return Some("a step returns more rows than the limit");
        }
        if lowest.iter().any(|(_, rows)| *rows > BTREE_PAGE_ENTRIES) {
            return Some("a range is read further than one page");
        }
        None
    }
}

async fn explain(
    executor: impl PgExecutor<'_>,
    how: &str,
    sql: &str,
    arguments: PgArguments,
) -> Result<Vec<String>> {
    let mut explain = QueryBuilder::<Postgres>::with_arguments(how, arguments);
    explain.push(sql);
    Ok(explain.build_query_scalar().fetch_all(executor).await?)
}

fn plan_or_error(plan: Result<Vec<String>>) -> String {
    match plan {
        Ok(plan) => plan.join("\n"),
        Err(error) => error.to_string(),
    }
}

/// Add `report` to the file that `TOKEIRA_LOOK_PLAN_OUTPUT` names, if it names one.
fn keep(report: &str) -> Result<()> {
    if let Some(path) = std::env::var_os("TOKEIRA_LOOK_PLAN_OUTPUT") {
        let mut file = OpenOptions::new().create(true).append(true).open(path)?;
        file.write_all(report.as_bytes())?;
    }
    Ok(())
}

/// Run `statements` in one transaction, and keep what DSQL says each of them costs. That is an
/// estimate in the units it bills, so it is there to be read, and no test depends on it: if
/// DSQL doesn't explain a statement, its answer is kept instead.
pub(crate) async fn keep_costs(
    pool: &PgPool,
    title: &str,
    statements: Vec<(&str, PgArguments)>,
) -> Result<()> {
    let mut report = format!("\n{title}\n");
    let mut tx = pool.begin().await?;
    for (sql, arguments) in statements {
        let plan = explain(&mut *tx, "EXPLAIN ANALYZE VERBOSE ", sql, arguments);
        let plan = plan_or_error(plan.await);
        writeln!(report, "\n{sql}\n{plan}")?;
    }
    tx.commit().await?;
    keep(&report)
}

/// Check the plans of `looks` at one table, before `analyze` renews its statistics and after.
/// `analyze` is `ANALYZE` and the table's name.
///
/// `other_forms` are statements that no node sends. Their plans say what else the planner
/// could be asked, should it ever turn away from an index. If `TOKEIRA_LOOK_PLAN_OUTPUT`
/// names a file, every plan is added to it.
pub(crate) async fn check_looks(
    pool: &PgPool,
    analyze: &'static str,
    looks: &[Look<'_>],
    other_forms: &[&str],
) -> Result<()> {
    let table = analyze.strip_prefix("ANALYZE ").expect("a table's name");
    let (mut report, mut faults) = (String::new(), Vec::new());
    for renewed in [false, true] {
        if renewed {
            sqlx::query(analyze).execute(pool).await?;
        }
        let estimate: f32 = sqlx::query_scalar("SELECT reltuples FROM pg_class WHERE relname = $1")
            .bind(table)
            .fetch_one(pool)
            .await?;
        let state = format!("{table}, statistics renewed: {renewed}, estimated rows: {estimate}");
        writeln!(report, "\n{state}")?;
        for look in looks {
            let plan = explain(pool, "EXPLAIN ANALYZE ", look.sql, (look.arguments)()?).await?;
            if let Some(fault) = look.fault(&plan) {
                faults.push(format!("{state}, {}: {fault}", look.index));
            }
            writeln!(report, "\n{}\n{}", look.sql, plan.join("\n"))?;
        }
        for sql in other_forms {
            let plan = explain(pool, "EXPLAIN ANALYZE ", sql, PgArguments::default());
            let plan = plan_or_error(plan.await);
            writeln!(report, "\nnot sent by any node: {sql}\n{plan}")?;
        }
    }
    keep(&report)?;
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
    let lowest = "-> B-Tree Scan on idx_schedule_wake  (cost=100.14..104.15 rows=1 width=83 loops=1) (actual rows=100 loops=1)";
    assert_eq!(fault(&[scan, range, storage, lowest]), None);

    let alone = "it doesn't read its ranges from the index alone";
    let whole_table = "->  Index Only Scan using tokeira_schedule_pkey on tokeira_schedule  (cost=100.14..115.73 rows=1 width=59) (actual time=0.886..10.532 rows=157 loops=1)";
    let looked_up = "->  Index Scan using idx_schedule_wake on tokeira_schedule  (cost=228.15..234.07 rows=96 width=59) (actual time=2.415..2.445 rows=16 loops=1)";
    for path in [whole_table, looked_up] {
        assert_eq!(fault(&[path, range, storage, lowest]), Some(alone));
    }
    assert_eq!(fault(&[scan, scan, range, storage, lowest]), Some(alone));
    assert_eq!(fault(&[]), Some(alone));

    let open = "Index Cond: (wake_bucket = '2'::smallint)";
    for conditions in [&[scan, open, storage, lowest][..], &[scan, storage, lowest]] {
        assert_eq!(fault(conditions), Some("a range is open"));
    }
    assert_eq!(
        fault(&[scan, range, "Rows Removed by Filter: 468", storage, lowest]),
        Some("the index can't test every condition")
    );
    assert_eq!(
        fault(&["Sort Key: wake_at", scan, range, storage, lowest]),
        Some("a range isn't in the order of the look")
    );
    let other_steps = Some("a range has other steps than expected");
    assert_eq!(fault(&[scan, range, lowest]), other_steps);
    assert_eq!(fault(&[scan, range, storage]), other_steps);

    // Only the lowest step may go past the limit, and not past its page.
    let more = |line: &str, rows: &str, now: &str| {
        let longer = line.replace(rows, now);
        assert_ne!(longer, line);
        longer
    };
    let returned = Some("a step returns more rows than the limit");
    let longer = more(scan, "rows=16", "rows=17");
    assert_eq!(fault(&[&longer, range, storage, lowest]), returned);
    let longer = more(storage, "rows=16", "rows=17");
    assert_eq!(fault(&[scan, range, &longer, lowest]), returned);
    let longer = more(lowest, "rows=100", "rows=157");
    assert_eq!(
        fault(&[scan, range, storage, &longer]),
        Some("a range is read further than one page")
    );
}
