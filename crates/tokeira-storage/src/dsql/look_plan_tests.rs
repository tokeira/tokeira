//! What the looks for work read on a live cluster, and what other statements cost there.
//!
//! Every node sends these statements once a second, so each must read a few rows however many
//! the table has. The planner is asked twice: with the statistics as they are after many rows
//! came at once, and with new ones. Its idea of a table's size can be far too low in both
//! cases. A look that passes only with a good one would read all of a table that has grown
//! quickly.

#[cfg(feature = "dsql-integration")]
use std::collections::BTreeMap;
use std::{fmt::Write as _, fs::OpenOptions, io::Write as _};

use anyhow::Result;
#[cfg(feature = "dsql-integration")]
use sqlx::Execute;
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
    /// Those of its ranges that ask only for the time of the next work.
    pub(crate) next: Option<NextTime<'a>>,
}

/// The parts of a look that find the time at which its next work is due. Each is a range of an
/// index from the present to a short while ahead, and ends after one entry.
#[derive(Clone, Copy)]
pub(crate) struct NextTime<'a> {
    /// The index that they read, and nothing else.
    pub(crate) index: &'a str,
    /// The column that has the time.
    pub(crate) column: &'a str,
    pub(crate) parts: usize,
    /// How many of the parts find a time. The others may not read a single entry.
    pub(crate) found: usize,
}

impl NextTime<'_> {
    /// Why `plan` finds the next time in another way, or sorts more than a page of `limit` rows
    /// and these times. The rows found may be put in order at the end, but no step may sort all
    /// that wait.
    fn fault(&self, plan: &[String], limit: usize) -> Option<&'static str> {
        // A scan has its condition and its lower steps on the lines after it.
        let starts = |line: &String| line.contains(" Scan using ");
        let scans = plan.chunk_by(|_, next| !starts(next));
        let begins = format!("({} > ", self.column);
        let ends = format!("({} <= ", self.column);
        let of_next = |line: &&String| line.contains("Index Cond:") && line.contains(&begins);
        let parts: Vec<_> = scans
            .filter(|scan| scan.iter().any(|line| of_next(&line)))
            .collect();
        if parts.len() != self.parts {
            return Some("the next time has other parts than expected");
        }
        let own = format!("Index Only Scan using {} on ", self.index);
        if !parts.iter().all(|scan| scan[0].contains(&own)) {
            return Some("the next time doesn't come from its index alone");
        }
        let mut conditions = parts.iter().copied().flatten().filter(of_next);
        if !conditions.all(|line| line.contains(&ends)) {
            return Some("a range for the next time has no end");
        }
        let mut found = 0;
        for scan in parts {
            let rows = actual_rows(&scan[0]);
            for step in scan.iter().filter(|line| line.contains(self.index)) {
                let most = match rows {
                    Some(0) => 0,
                    _ if step.contains("B-Tree Scan ") => BTREE_PAGE_ENTRIES,
                    _ => 1,
                };
                if actual_rows(step).is_none_or(|rows| rows > most) {
                    return Some("a part for the next time reads more than its row");
                }
            }
            found += rows.unwrap_or_default();
        }
        if found != self.found {
            return Some("the next time is found in other parts than expected");
        }
        // The step that a sort reads from is the first one below it.
        let sorts = |line: &String| line.contains("Sort  (cost=") && line.contains("(actual ");
        let below = plan.iter().enumerate().filter(|(_, line)| sorts(line));
        let mut inputs = below.map(|(at, _)| plan[at + 1..].iter().find_map(|line| all_rows(line)));
        inputs
            .any(|rows| rows.is_none_or(|rows| rows > limit + self.parts))
            .then_some("it sorts more than a page")
    }
}

/// The rows that a line of a plan says its step returned.
fn actual_rows(line: &str) -> Option<usize> {
    let (_, rows) = line.split_once("(actual ")?.1.split_once("rows=")?;
    let digits = rows.split(|c: char| !c.is_ascii_digit()).next()?;
    digits.parse().ok()
}

/// The rows that a line of a plan says its step returned or left out, all its loops together.
fn all_rows(line: &str) -> Option<usize> {
    let number = |text: &str| {
        let digits = text.split(|c: char| !c.is_ascii_digit()).next()?;
        digits.parse::<usize>().ok()
    };
    if let Some((_, removed)) = line.split_once("Rows Removed by Filter: ") {
        return number(removed);
    }
    let (_, loops) = line.split_once("(actual ")?.1.split_once("loops=")?;
    Some(actual_rows(line)? * number(loops)?)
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
        self.next.and_then(|next| next.fault(plan, self.limit))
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
pub(crate) fn keep(report: &str) -> Result<()> {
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

/// Why `plan` reads anything but one entry of each index in `points`, found by the column
/// that is named with the index.
fn point_fault(plan: &[String], points: &[(&str, &str)]) -> Option<&'static str> {
    // How many lines have `text`, if each has the `part` of a point and no point is without one.
    let of_points = |text: &str, part: &dyn Fn(&(&str, &str)) -> String| {
        let parts: Vec<_> = points.iter().map(part).collect();
        let lines: Vec<_> = plan.iter().filter(|line| line.contains(text)).collect();
        let known = lines
            .iter()
            .all(|line| parts.iter().any(|part| line.contains(part)));
        let complete = parts
            .iter()
            .all(|part| lines.iter().any(|line| line.contains(part)));
        (known && complete).then_some(lines.len())
    };
    // DSQL keeps a table's rows in its primary key, so a row read by the key is one as well.
    let own = |point: &(&str, &str)| format!("Index Only Scan using {} on ", point.0);
    if of_points(" Scan using ", &own) != Some(points.len()) {
        return Some("it reads other indexes than expected");
    }
    // DSQL names a condition at the scan of an index and again at the B-tree scan below it.
    if of_points("Index Cond:", &|point| format!("({} = ", point.1)).is_none() {
        return Some("a range is open");
    }
    if plan.iter().any(|line| line.contains("Filter")) {
        return Some("an index can't test every condition");
    }
    if plan
        .iter()
        .filter_map(|line| actual_rows(line))
        .any(|rows| rows > 1)
    {
        return Some("a step returns more than one row");
    }
    None
}

/// Check that `sql` reads one entry of each index in `points` and no more, before `analyze`
/// renews the table's statistics and after. `analyze` is `ANALYZE` and the table's name, and
/// the table has to have many rows.
pub(crate) async fn check_points(
    pool: &PgPool,
    analyze: &'static str,
    sql: &str,
    arguments: &dyn Fn() -> Result<PgArguments>,
    points: &[(&str, &str)],
) -> Result<()> {
    let (mut report, mut faults) = (String::new(), Vec::new());
    for renewed in [false, true] {
        if renewed {
            sqlx::query(analyze).execute(pool).await?;
        }
        let plan = explain(pool, "EXPLAIN ANALYZE ", sql, arguments()?).await?;
        if let Some(fault) = point_fault(&plan, points) {
            faults.push(format!("statistics renewed: {renewed}: {fault}"));
        }
        writeln!(report, "\nrenewed: {renewed}\n{sql}\n{}", plan.join("\n"))?;
    }
    keep(&report)?;
    assert!(faults.is_empty(), "{faults:#?}\n{report}");
    Ok(())
}

/// The most rows that a step of `plan` returned or left out, all its loops together.
fn most_rows(plan: &[String]) -> Option<usize> {
    plan.iter().filter_map(|line| all_rows(line)).max()
}

/// The pages of a scan: the place where each begins, its statement, and how it finds the time
/// of its next work, if it asks for that.
#[cfg(feature = "dsql-integration")]
pub(crate) type Pages = Vec<(
    &'static str,
    QueryBuilder<Postgres>,
    Option<NextTime<'static>>,
)>;

/// Check that no step of a page reads more than three times the `limit` of its rows, before
/// `analyze` renews the table's statistics and after. `analyze` is `ANALYZE` and the table's
/// name, and the table has to have many rows.
///
/// Three times leaves room for the [`BTREE_PAGE_ENTRIES`] that the lowest step reads at once.
#[cfg(feature = "dsql-integration")]
pub(crate) async fn check_pages(
    pool: &PgPool,
    analyze: &'static str,
    limit: usize,
    pages: &dyn Fn() -> Pages,
) -> Result<()> {
    let (mut report, mut faults) = (String::new(), Vec::new());
    for renewed in [false, true] {
        if renewed {
            sqlx::query(analyze).execute(pool).await?;
        }
        for (place, mut page, next) in pages() {
            let mut query = page.build();
            let arguments = query.take_arguments().map_err(anyhow::Error::from_boxed)?;
            let arguments = arguments.expect("a page binds its shard");
            let sql = query.sql().as_str().to_owned();
            let plan = explain(pool, "EXPLAIN ANALYZE ", &sql, arguments).await?;
            let most = most_rows(&plan);
            let state = format!("{analyze}, statistics renewed: {renewed}, a page {place}");
            if most.is_none_or(|rows| rows > 3 * limit) {
                faults.push(format!("{state}: a step reads {most:?} rows"));
            }
            if let Some(fault) = next.and_then(|next| next.fault(&plan, limit)) {
                faults.push(format!("{state}: {fault}"));
            }
            writeln!(report, "\n{state}\n{sql}\n{}", plan.join("\n"))?;
        }
    }
    keep(&report)?;
    assert!(faults.is_empty(), "{faults:#?}\n{report}");
    Ok(())
}

/// How often the step of `plan` ran that ran most often.
fn most_loops(plan: &[String]) -> Option<usize> {
    let loops = |line: &String| {
        let (_, loops) = line.split_once("(actual ")?.1.split_once("loops=")?;
        let digits = loops.split(|c: char| !c.is_ascii_digit()).next()?;
        digits.parse::<usize>().ok()
    };
    plan.iter().filter_map(loops).max()
}

/// What DSQL says that a statement costs, in the units that it bills. It ends a plan with the
/// parts of the cost and their total.
fn total_cost(plan: &[String]) -> Option<f64> {
    let (_, total) = plan
        .iter()
        .rev()
        .find_map(|line| line.split_once("Total:"))?;
    total.split_once("DPU")?.0.trim().parse().ok()
}

/// A statement that finds its rows by their keys.
#[cfg(feature = "dsql-integration")]
pub(crate) struct ByKeys {
    pub(crate) name: &'static str,
    pub(crate) statement: QueryBuilder<Postgres>,
    /// How many rows it needs of any one table.
    pub(crate) rows: usize,
}

/// Check that none of `statements` fetches its rows one by one, or has a step that reads more
/// than it may, and give what each costs: before the statistics are renewed, and after. Every
/// statement runs in a transaction that is rolled back, first with the statistics as they are
/// and then once more after `analyze`, which has one `ANALYZE` for each table. The tables have
/// to have many rows.
///
/// A step that runs once for each row is what makes a statement slow here, because each time
/// asks the storage again. Two such rounds are allowed for a table that is read in two ways.
///
/// A step may read three times the rows that the statement needs, and 300 if it needs fewer
/// than 100. The lowest step reads an index in pages of [`BTREE_PAGE_ENTRIES`], so this can't
/// tell a look for one row from one for 100. What the statement costs can.
#[cfg(feature = "dsql-integration")]
pub(crate) async fn check_by_keys(
    pool: &PgPool,
    analyze: &[&'static str],
    statements: &dyn Fn() -> Result<Vec<ByKeys>>,
) -> Result<[BTreeMap<&'static str, f64>; 2]> {
    let (mut report, mut faults) = (String::new(), Vec::new());
    let mut both = [BTreeMap::new(), BTreeMap::new()];
    for (renewed, costs) in [false, true].into_iter().zip(&mut both) {
        if renewed {
            for analyze in analyze {
                sqlx::query(*analyze).execute(pool).await?;
            }
        }
        for mut by_keys in statements()? {
            let mut query = by_keys.statement.build();
            let arguments = query.take_arguments().map_err(anyhow::Error::from_boxed)?;
            let sql = query.sql().as_str().to_owned();
            let mut tx = pool.begin().await?;
            let how = "EXPLAIN (ANALYZE, VERBOSE) ";
            let plan = explain(&mut *tx, how, &sql, arguments.unwrap_or_default()).await?;
            tx.rollback().await?;

            let state = format!("{}, statistics renewed: {renewed}", by_keys.name);
            let (loops, rows) = (most_loops(&plan), most_rows(&plan));
            if loops.is_none_or(|loops| loops > 2) {
                faults.push(format!("{state}: a step ran {loops:?} times"));
            }
            let enough = 3 * by_keys.rows.max(BTREE_PAGE_ENTRIES);
            if rows.is_none_or(|rows| rows > enough) {
                faults.push(format!("{state}: a step reads {rows:?} rows"));
            }
            match total_cost(&plan) {
                Some(cost) => {
                    costs.insert(by_keys.name, cost);
                }
                None => faults.push(format!("{state}: DSQL doesn't say what it costs")),
            }
            writeln!(report, "\n{state}\n{sql}\n{}", plan.join("\n"))?;
        }
    }
    keep(&report)?;
    assert!(faults.is_empty(), "{faults:#?}\n{report}");
    Ok(both)
}

#[test]
fn a_step_for_each_row_and_the_cost_are_read_from_a_plan() {
    let plan = |lines: &[&str]| -> Vec<String> {
        let lines = lines.iter().map(|line| (*line).to_owned());
        lines.collect()
    };
    // Both are from plans of a live cluster. The estimate of a step has loops as well.
    let once = "-> B-Tree Scan on idx_schedule_wake  (cost=100.14..104.15 rows=1 width=83 loops=1) (actual rows=157 loops=1)";
    let for_each = "-> B-Tree Scan on nexus_endpoint_pkey  (cost=204.35..208.35 rows=1 width=216 loops=1) (actual rows=1 loops=300)";
    assert_eq!(most_loops(&plan(&[once])), Some(1));
    assert_eq!(most_loops(&plan(&[once, for_each, once])), Some(300));
    assert_eq!(most_loops(&plan(&["Planning Time: 4.283 ms"])), None);

    // The form is the one in DSQL's documentation.
    let cost = plan(&[
        once,
        "Statement DPU Estimate:",
        "  Compute: 0.01607 DPU",
        "  Read: 0.04312 DPU",
        "  Write: 0.00000 DPU",
        "  Total: 0.05919 DPU",
    ]);
    assert_eq!(total_cost(&cost), Some(0.05919));
    assert_eq!(total_cost(&plan(&[once])), None);
}

// Lines of plans that a live cluster gave, one of them with more loops.
#[test]
fn rows_that_a_page_leaves_out_are_rows_that_it_reads() {
    let most = |plan: &[&str]| {
        let plan: Vec<_> = plan.iter().map(|line| (*line).to_owned()).collect();
        most_rows(&plan)
    };
    let scan = "->  Index Scan using idx_schedule_wake on tokeira_schedule  (cost=228.15..234.07 rows=960 width=59) (actual time=2.415..2.445 rows=16 loops=1)";
    let lowest = "-> B-Tree Scan on idx_schedule_wake  (cost=100.14..104.15 rows=1 width=83 loops=1) (actual rows=157 loops=1)";
    let probe = "-> B-Tree Scan on nexus_endpoint_pkey  (cost=204.35..208.35 rows=1 width=216 loops=1) (actual rows=1 loops=300)";
    let removed = "Rows Removed by Filter: 468";
    assert_eq!(most(&[scan]), Some(16));
    assert_eq!(most(&[scan, lowest]), Some(157));
    assert_eq!(most(&[scan, lowest, probe]), Some(300));
    assert_eq!(most(&[scan, removed, lowest, probe]), Some(468));
    assert_eq!(most(&["Planning Time: 4.283 ms"]), None);
}

// The plan is put together from lines that a live cluster gave for other looks. It has a page
// of 100 timers, and the time of the first one after them.
#[test]
fn a_next_time_that_costs_more_than_one_row_is_a_fault() {
    const PLAN: &str = "\
Sort  (cost=208.40..208.65 rows=101 width=40) (actual time=3.1..3.2 rows=101 loops=1)
  Sort Key: fire_at, run_key, timer_id
  ->  Append  (cost=100.14..205.03 rows=101 width=40) (actual time=0.4..2.9 rows=101 loops=1)
    ->  Limit  (cost=100.14..104.15 rows=100 width=40) (actual time=0.4..2.1 rows=100 loops=1)
      ->  Index Only Scan using timer_bucket_pkey on timer_bucket  (cost=100.14..104.15 rows=1 width=40) (actual time=0.4..2.0 rows=100 loops=1)
        Index Cond: ((shard_id = 'a'::uuid) AND (fire_at <= '1970-01-01'::timestamp with time zone))
        -> Storage Scan on timer_bucket_pkey  (cost=100.14..104.15 rows=1 width=40 loops=1) (actual rows=100 loops=1)
          -> B-Tree Scan on timer_bucket_pkey  (cost=100.14..104.15 rows=1 width=40 loops=1) (actual rows=100 loops=1)
    ->  Limit  (cost=100.14..104.15 rows=1 width=40) (actual time=0.4..0.4 rows=1 loops=1)
      ->  Index Only Scan using idx_timers on timer_bucket  (cost=100.14..104.15 rows=1 width=8) (actual time=0.4..0.4 rows=1 loops=1)
        Index Cond: ((shard_id = 'a'::uuid) AND (fire_at > '1970-01-01'::timestamp with time zone) AND (fire_at <= '1970-01-02'::timestamp with time zone))
        -> Storage Scan on idx_timers (cost=100.14..104.15 rows=1 width=8 loops=1) (actual rows=1 loops=1)
          -> B-Tree Scan on idx_timers  (cost=100.14..104.15 rows=1 width=8 loops=1) (actual rows=100 loops=1)
            Index Cond: ((shard_id = 'a'::uuid) AND (fire_at > '1970-01-01'::timestamp with time zone) AND (fire_at <= '1970-01-02'::timestamp with time zone))";
    let next = NextTime {
        index: "idx_timers",
        column: "fire_at",
        parts: 1,
        found: 1,
    };
    let live: Vec<_> = PLAN.lines().map(str::to_owned).collect();
    let fault = |plan: &[String]| next.fault(plan, 100);
    assert_eq!(fault(&live), None);

    // The plan with another text in the lines from `at` that have `text`.
    let with = |at: usize, text: &str, now: &str| {
        let mut plan = live.clone();
        for line in &mut plan[at..] {
            *line = line.replace(text, now);
        }
        assert_ne!(plan, live);
        plan
    };
    // None that is due needs an order.
    assert_eq!(fault(&live[2..]), None);

    let other_parts = Some("the next time has other parts than expected");
    assert_eq!(fault(&live[..8]), other_parts);
    assert_eq!(fault(&with(9, "fire_at > ", "fire_at >= ")), other_parts);
    let twice = [&live[..], &live[8..]].concat();
    assert_eq!(fault(&twice), other_parts);

    let elsewhere = Some("the next time doesn't come from its index alone");
    assert_eq!(
        fault(&with(9, "idx_timers", "timer_bucket_pkey")),
        elsewhere
    );
    assert_eq!(fault(&with(9, "Index Only Scan", "Index Scan")), elsewhere);

    let open = Some("a range for the next time has no end");
    assert_eq!(fault(&with(9, " AND (fire_at <= ", " OR (")), open);
    assert_eq!(fault(&with(12, " AND (fire_at <= ", " OR (")), open);

    let more = Some("a part for the next time reads more than its row");
    assert_eq!(fault(&with(9, "rows=1 loops=1)", "rows=2 loops=1)")), more);
    assert_eq!(fault(&with(11, "rows=1 loops=1)", "rows=2 loops=1)")), more);
    assert_eq!(fault(&with(12, "rows=100 loops", "rows=101 loops")), more);

    // Where nothing is due soon, not even the lowest step may read an entry.
    let nothing = with(8, "rows=1 loops=1)", "rows=0 loops=1)");
    let without = NextTime { found: 0, ..next };
    assert_eq!(without.fault(&nothing, 100), more);
    let last = nothing
        .iter()
        .map(|line| match line.contains("idx_timers") {
            true => line.replace("rows=100 loops", "rows=0 loops"),
            false => line.clone(),
        });
    let nothing: Vec<_> = last.collect();
    assert_eq!(without.fault(&nothing, 100), None);
    let elsewhere = Some("the next time is found in other parts than expected");
    assert_eq!(fault(&nothing), elsewhere);
    assert_eq!(without.fault(&live, 100), elsewhere);

    // The rows that a sort returns can be fewer than those that it reads.
    let mut all = live.clone();
    all[2] = all[2].replace("rows=101 loops", "rows=2000 loops");
    assert_eq!(fault(&all), Some("it sorts more than a page"));
}

/// The plan that a live cluster gave for a row found by its name among 500.
const TWO_POINTS: &str = "\
Index Only Scan using nexus_endpoint_pkey on nexus_endpoint  (cost=204.35..208.35 rows=1 width=216) (actual time=1.252..1.300 rows=1 loops=1)
  Index Cond: (endpoint_id = $0)
  -> Storage Scan on nexus_endpoint_pkey  (cost=204.35..208.35 rows=1 width=216 loops=1) (actual rows=1 loops=1)
      Projections: endpoint_id, name, version, description, target_url, target_namespace_id, target_namespace_name, target_task_queue, created_time_unix_nanos, last_modified_time_unix_nanos
      -> B-Tree Scan on nexus_endpoint_pkey  (cost=204.35..208.35 rows=1 width=216 loops=1) (actual rows=1 loops=1)
          Index Cond: (endpoint_id = $0)
  InitPlan 1 (returns $0)
    ->  Index Only Scan using nexus_endpoint_name_key on nexus_endpoint nexus_endpoint_1  (cost=100.18..104.18 rows=1 width=16) (actual time=0.534..0.565 rows=1 loops=1)
          Index Cond: (name = 'planned-250'::text)
          -> Storage Scan on nexus_endpoint_name_key  (cost=100.18..104.18 rows=1 width=16 loops=1) (actual rows=1 loops=1)
              Projections: endpoint_id
              -> B-Tree Scan on nexus_endpoint_name_key  (cost=100.18..104.18 rows=1 width=16 loops=1) (actual rows=1 loops=1)
                  Index Cond: (name = 'planned-250'::text)
Planning Time: 4.283 ms
Execution Time: 1.365 ms";

#[test]
fn a_plan_that_reads_more_than_its_points_is_a_fault() {
    const POINTS: [(&str, &str); 2] = [
        ("nexus_endpoint_name_key", "name"),
        ("nexus_endpoint_pkey", "endpoint_id"),
    ];
    let fault = |plan: &[String]| point_fault(plan, &POINTS);
    let live: Vec<_> = TWO_POINTS.lines().map(str::to_owned).collect();
    assert_eq!(fault(&live), None);

    // The plan with another text in line `at`.
    let with = |at: usize, text: &str, now: &str| {
        let mut plan = live.clone();
        plan[at] = plan[at].replace(text, now);
        assert_ne!(plan, live);
        plan
    };
    let others = Some("it reads other indexes than expected");
    assert_eq!(fault(&[]), others);
    assert_eq!(fault(&live[..7]), others);
    assert_eq!(fault(&with(7, "nexus_endpoint_name_key", "other")), others);
    assert_eq!(fault(&with(0, "Index Only Scan", "Index Scan")), others);
    let twice = [&live[..], &live[7..]].concat();
    assert_eq!(fault(&twice), others);

    let open = Some("a range is open");
    for at in [1, 5, 8, 12] {
        assert_eq!(fault(&with(at, " = ", " > ")), open);
    }
    let mut unbounded = live.clone();
    unbounded.retain(|line| !line.contains("(name = "));
    assert_eq!(fault(&unbounded), open);

    let mut filtered = live.clone();
    filtered.insert(9, "Rows Removed by Filter: 499".to_owned());
    assert_eq!(
        fault(&filtered),
        Some("an index can't test every condition")
    );
    for at in [0, 2, 4, 7, 9, 11] {
        assert_eq!(
            fault(&with(at, "rows=1 loops=1)", "rows=500 loops=1)")),
            Some("a step returns more than one row")
        );
    }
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
        next: None,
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
