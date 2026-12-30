//! What the looks for work read on a live cluster, and what other statements cost there.
//!
//! Every node sends these statements once a second, so each must read a few rows however many
//! the table has. The planner is asked twice: with the statistics as they are after many rows
//! came at once, and with new ones. Its idea of a table's size can be far too low in both
//! cases. A look that passes only with a good one would read all of a table that has grown
//! quickly.

#![allow(clippy::print_stderr)] // A live test reports which index was read.

#[cfg(feature = "dsql-integration")]
use std::collections::BTreeMap;
use std::{collections::BTreeSet, fmt::Write as _, fs::OpenOptions, io::Write as _};

use anyhow::Result;
#[cfg(feature = "dsql-integration")]
use sqlx::{Connection as _, Execute, PgConnection};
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
/// index from the present to a short while ahead, and ends after one entry. In the same place
/// the look has a range that ends at the present, for the work that is due.
pub(crate) struct NextTime<'a> {
    /// The indexes that both ranges may read. The one for the next time reads one of them, and
    /// nothing else.
    pub(crate) indexes: &'a [&'a str],
    /// The column that has the time.
    pub(crate) column: &'a str,
    pub(crate) parts: Vec<NextPart>,
}

/// The part of a look that finds the next time in one place.
pub(crate) struct NextPart {
    /// The conditions that bind it to its place, as a plan writes them.
    pub(crate) place: Vec<String>,
    /// Whether it finds a time. If it doesn't, it may not read a single entry.
    pub(crate) finds: bool,
}

impl NextTime<'_> {
    /// The scans of `plan` that look for the next time, and those that read one of the indexes
    /// for anything else, which can only be what is due.
    fn scans<'p>(&self, plan: &'p [String]) -> [Vec<&'p [String]>; 2] {
        let begins = format!("({} > ", self.column);
        let (next, others): (Vec<_>, Vec<_>) =
            scans(plan).partition(|scan| conditions(scan).any(|line| line.contains(&begins)));
        let known =
            |scan: &&[String]| source(scan).is_some_and(|name| self.indexes.contains(&name));
        [next, others.into_iter().filter(known).collect()]
    }

    /// The indexes by which `plan` finds the next time.
    fn sources<'p>(&self, plan: &'p [String]) -> BTreeSet<&'p str> {
        let [next, _] = self.scans(plan);
        next.into_iter().filter_map(source).collect()
    }

    /// Why `plan` finds the next time or what is due in another way, or sorts more than a page
    /// of `limit` rows and these times. The rows found may be put in order at the end, but no
    /// step may sort all that wait.
    fn fault(&self, plan: &[String], limit: usize) -> Option<String> {
        let [next, due] = self.scans(plan);
        if next.len() != self.parts.len() {
            return Some("the next time has other parts than expected".to_owned());
        }
        if due.len() != self.parts.len() {
            return Some("what is due has other ranges than expected".to_owned());
        }
        for part in &self.parts {
            let place = &part.place;
            let Some(scan) = only_scan(&next, place) else {
                return Some(format!("{place:?} hasn't one part for the next time"));
            };
            if let Some(fault) = self.part_fault(part, scan) {
                return Some(format!("the part for the next time in {place:?} {fault}"));
            }
            let Some(scan) = only_scan(&due, place) else {
                return Some(format!("{place:?} hasn't one range for what is due"));
            };
            if let Some(fault) = self.due_fault(part, scan) {
                return Some(format!("the range for what is due in {place:?} {fault}"));
            }
        }
        // The step that a sort reads from is the first one below it.
        let sorts = |line: &String| line.contains("Sort  (cost=") && line.contains("(actual ");
        let below = plan.iter().enumerate().filter(|(_, line)| sorts(line));
        let mut inputs = below.map(|(at, _)| plan[at + 1..].iter().find_map(|line| all_rows(line)));
        inputs
            .any(|rows| rows.is_none_or(|rows| rows > limit + self.parts.len()))
            .then(|| "it sorts more than a page".to_owned())
    }

    /// Whether `scan` stays in the place of `part` and within `ends` of its time. DSQL names the
    /// condition at the scan and again at the lowest step, and both must have all of it.
    fn is_bounded(&self, part: &NextPart, scan: &[String], ends: &[&str]) -> bool {
        let ends: Vec<_> = ends
            .iter()
            .map(|end| format!("({} {end} ", self.column))
            .collect();
        let bounded = |line: &String| {
            let mut bounds = part.place.iter().chain(&ends);
            bounds.all(|bound| line.contains(bound))
        };
        conditions(scan).count() == 2 && conditions(scan).all(bounded)
    }

    /// Why `scan` doesn't read what is due in the place of `part`, and nothing else. A step
    /// above it may still leave rows out, as the timers' look does for runs in preparation.
    fn due_fault(&self, part: &NextPart, scan: &[String]) -> Option<&'static str> {
        if !self.is_bounded(part, scan, &["<="]) {
            return Some("is an open range");
        }
        let filtered = scan.iter().any(|line| line.contains("Filter"));
        filtered.then_some("has a filter")
    }

    /// Why `scan` isn't what `part` may do. A live cluster gave all these lines for a range
    /// with entries and for one without any.
    fn part_fault(&self, part: &NextPart, scan: &[String]) -> Option<String> {
        if !self.is_bounded(part, scan, &[">", "<="]) {
            return Some("is an open range".to_owned());
        }
        let steps: Vec<_> = scan
            .iter()
            .filter(|line| {
                [" Scan ", " Lookup "]
                    .iter()
                    .any(|step| line.contains(step))
            })
            .collect();
        let read_by = |index: &&str| {
            let expected = [
                "Index Only Scan using ",
                "-> Storage Scan on ",
                "-> B-Tree Scan on ",
            ];
            let mut pairs = expected.iter().zip(&steps);
            steps.len() == expected.len()
                && pairs.all(|(step, line)| line.contains(&format!("{step}{index} ")))
        };
        if !self.indexes.iter().any(read_by) {
            return Some("has other steps than those of one index".to_owned());
        }
        for (step, most) in steps.iter().zip([1, 1, BTREE_PAGE_ENTRIES]) {
            // Two short reads look like one longer one, and two that find nothing like none.
            let loops = actual_loops(step);
            if loops != Some(1) {
                return Some(format!("runs a step {loops:?} times, not once"));
            }
            let right = if part.finds { 1..=most } else { 0..=0 };
            let rows = actual_rows(step);
            if !rows.is_some_and(|rows| right.contains(&rows)) {
                return Some(format!("reads {rows:?} rows in a step, not {right:?}"));
            }
        }
        None
    }
}

/// The scans of a plan, each with the lines below it.
fn scans(plan: &[String]) -> impl Iterator<Item = &[String]> {
    let indent = |line: &String| line.len() - line.trim_start().len();
    let starts = plan.iter().enumerate();
    let starts = starts.filter(|(_, line)| line.contains(" Scan using "));
    starts.map(move |(at, line)| {
        let below = plan[at + 1..].iter();
        let lines = below.take_while(|below| indent(below) > indent(line));
        &plan[at..=at + lines.count()]
    })
}

/// The index that a scan reads.
fn source(scan: &[String]) -> Option<&str> {
    scan[0].split_once(" using ")?.1.split(' ').next()
}

/// The one of `scans` that reads `place`, unless another does too.
fn only_scan<'p>(scans: &[&'p [String]], place: &[String]) -> Option<&'p [String]> {
    let here = |line: &String| place.iter().all(|bound| line.contains(bound));
    let mut own = scans.iter().filter(|scan| conditions(scan).any(here));
    let scan = own.next()?;
    own.next().is_none().then_some(*scan)
}

/// The lines of a plan that say which range of an index is read.
fn conditions(plan: &[String]) -> impl Iterator<Item = &String> {
    plan.iter().filter(|line| line.contains("Index Cond:"))
}

/// The number at the beginning of `text`.
fn number(text: &str) -> Option<usize> {
    let digits = text.split(|c: char| !c.is_ascii_digit()).next()?;
    digits.parse().ok()
}

/// The rows that a line of a plan says its step returned each time it ran.
fn actual_rows(line: &str) -> Option<usize> {
    number(line.split_once("(actual ")?.1.split_once("rows=")?.1)
}

/// How often a line of a plan says that its step ran.
fn actual_loops(line: &str) -> Option<usize> {
    number(line.split_once("(actual ")?.1.split_once("loops=")?.1)
}

/// The rows that a line of a plan says its step returned or left out, all its loops together.
fn all_rows(line: &str) -> Option<usize> {
    if let Some((_, removed)) = line.split_once("Rows Removed by Filter: ") {
        return number(removed);
    }
    Some(actual_rows(line)? * actual_loops(line)?)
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
            .filter_map(|line| Some((line.contains("B-Tree Scan "), all_rows(line)?)))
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
            let next = look.next.as_ref();
            if let Some(fault) = next.and_then(|next| next.fault(&plan, look.limit)) {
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
    most_rows(plan)
        .is_none_or(|rows| rows > 1)
        .then_some("a step returns more than one row")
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
    let mut sources = BTreeMap::new();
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
            if let Some(next) = next {
                if let Some(fault) = next.fault(&plan, limit) {
                    faults.push(format!("{state}: {fault}"));
                }
                for source in next.sources(&plan) {
                    *sources.entry(source.to_owned()).or_insert(0) += 1;
                }
            }
            writeln!(report, "\n{state}\n{sql}\n{}", plan.join("\n"))?;
        }
    }
    if !sources.is_empty() {
        let sources = format!("{analyze}: the plans find the next time by {sources:?}\n");
        eprint!("{sources}");
        report += &sources;
    }
    keep(&report)?;
    assert!(faults.is_empty(), "{faults:#?}\n{report}");
    Ok(())
}

/// How often the step of `plan` ran that ran most often.
fn most_loops(plan: &[String]) -> Option<usize> {
    plan.iter().filter_map(|line| actual_loops(line)).max()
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

/// What a statement costs, in the units that DSQL bills.
///
/// The first statement that a connection sends for a table can also have to read the table's
/// description and its statistics. That costs about 0.02 DPU, and more if the statistics hold
/// long values. A server pays it at most once for each connection and table: its pool gives out
/// the connection that was used last, and one lives for 50 minutes. So what is sent over and
/// over costs `again`, and what comes once in a long while can cost `first`. If each statement
/// were measured once, on any connection of a pool, this cost would fall on another one in each
/// run of a test.
///
/// `first` can be as low as `again`, because a new connection may meet a process of DSQL that
/// knows the table already. So a sum that counts a statement at `first` can differ between two
/// runs of a test, though nothing got dearer.
#[cfg(feature = "dsql-integration")]
#[derive(Clone, Copy, Debug)]
pub(crate) struct Price {
    /// As the first statement of its connection.
    pub(crate) first: f64,
    /// Right after that, on the same connection.
    pub(crate) again: f64,
}

/// Check that none of `statements` fetches its rows one by one, or has a step that reads more
/// than it may, and give what each costs: before the statistics are renewed, and after. The
/// statements run with the statistics as they are, and once more after `analyze`, which has one
/// `ANALYZE` for each table. The tables have to have many rows.
///
/// Each statement gets a connection of its own and runs on it twice, for its two prices. Both
/// times it is in a transaction that is rolled back, and both plans are checked.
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
) -> Result<[BTreeMap<&'static str, Price>; 2]> {
    let (mut report, mut faults) = (String::new(), Vec::new());
    let mut both = [BTreeMap::new(), BTreeMap::new()];
    for (renewed, prices) in [false, true].into_iter().zip(&mut both) {
        if renewed {
            for analyze in analyze {
                sqlx::query(*analyze).execute(pool).await?;
            }
        }
        for mut by_keys in statements()? {
            let mut query = by_keys.statement.build();
            let arguments = query.take_arguments().map_err(anyhow::Error::from_boxed)?;
            let arguments = arguments.unwrap_or_default();
            let sql = query.sql().as_str().to_owned();
            let mut connection = PgConnection::connect_with(&pool.connect_options()).await?;
            let mut costs = [None; 2];
            for (cost, time) in costs.iter_mut().zip(["first", "again"]) {
                #[allow(clippy::disallowed_methods)] // The connection isn't one of the reservoir's.
                let mut tx = connection.begin().await?;
                let how = "EXPLAIN (ANALYZE, VERBOSE) ";
                let plan = explain(&mut *tx, how, &sql, arguments.clone()).await?;
                tx.rollback().await?;

                let name = by_keys.name;
                let state = format!("{name}, statistics renewed: {renewed}, {time}");
                let (loops, rows) = (most_loops(&plan), most_rows(&plan));
                if loops.is_none_or(|loops| loops > 2) {
                    faults.push(format!("{state}: a step ran {loops:?} times"));
                }
                let enough = 3 * by_keys.rows.max(BTREE_PAGE_ENTRIES);
                if rows.is_none_or(|rows| rows > enough) {
                    faults.push(format!("{state}: a step reads {rows:?} rows"));
                }
                *cost = total_cost(&plan);
                if cost.is_none() {
                    faults.push(format!("{state}: DSQL doesn't say what it costs"));
                }
                writeln!(report, "\n{state}\n{sql}\n{}", plan.join("\n"))?;
            }
            connection.close().await?;
            if let [Some(first), Some(again)] = costs {
                prices.insert(by_keys.name, Price { first, again });
            }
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

// The next four plans are from a live cluster, whose tables had the columns and indexes of ours
// that matter here, under other names.

/// A look at timers with 1,000 due, of which it takes 100. The next one comes a second later.
const TIMERS_AND_THE_NEXT: &str = "\
Merge Append  (cost=691.76..101170.82 rows=101 width=29) (actual time=1.857..35.838 rows=101 loops=1)
  Sort Key: bucket_a.due, bucket_a.owner, bucket_a.name
  ->  Limit  (cost=591.41..101069.46 rows=100 width=29) (actual time=1.302..35.226 rows=100 loops=1)
        ->  Nested Loop Anti Join  (cost=591.41..502981.65 rows=500 width=29) (actual time=1.301..35.204 rows=100 loops=1)
              ->  Index Only Scan using bucket_a_pkey on bucket_a  (cost=100.16..264.03 rows=1000 width=29) (actual time=0.754..1.442 rows=100 loops=1)
                    Index Cond: ((part = '00000000-0000-0000-0000-000000000001'::uuid) AND (due <= '2020-01-01 00:16:39+00'::timestamp with time zone))
                    -> Storage Scan on bucket_a_pkey  (cost=100.16..264.03 rows=1000 width=29 loops=1) (actual rows=100 loops=1)
                        Projections: due, owner, name
                        -> B-Tree Scan on bucket_a_pkey  (cost=100.16..264.03 rows=1000 width=29 loops=1) (actual rows=100 loops=1)
                            Index Cond: ((part = '00000000-0000-0000-0000-000000000001'::uuid) AND (due <= '2020-01-01 00:16:39+00'::timestamp with time zone))
              ->  Index Scan using idx_prep_a_target on prep_a  (cost=491.25..2306.05 rows=1667 width=16) (actual time=0.334..0.334 rows=0 loops=100)
                    Index Cond: (target = bucket_a.owner)
                    Filter: (phase < 4)
                    -> Storage Scan on idx_prep_a_target  (cost=491.25..2306.05 rows=5000 width=16 loops=1) (actual rows=0 loops=1)
                        -> B-Tree Scan on idx_prep_a_target  (cost=491.25..2306.05 rows=5000 width=16 loops=1) (actual rows=0 loops=1)
                            Index Cond: (target = bucket_a.owner)
                    -> Storage Lookup on prep_a  (cost=491.25..2306.05 rows=1000 width=16 loops=5) (never executed)
                        Projections: target, phase
                        -> B-Tree Lookup on prep_a  (cost=491.25..2306.05 rows=1000 width=16 loops=1) (never executed)
  ->  Sort  (cost=100.34..100.34 rows=1 width=56) (actual time=0.553..0.554 rows=1 loops=1)
        Sort Key: bucket_a_1.due, (NULL::uuid), (NULL::text)
        Sort Method: quicksort  Memory: 25kB
        ->  Limit  (cost=100.16..100.33 rows=1 width=56) (actual time=0.542..0.542 rows=1 loops=1)
              ->  Index Only Scan using idx_bucket_a_part_due on bucket_a bucket_a_1  (cost=100.16..120.95 rows=120 width=56) (actual time=0.541..0.541 rows=1 loops=1)
                    Index Cond: ((part = '00000000-0000-0000-0000-000000000001'::uuid) AND (due > '2020-01-01 00:16:39+00'::timestamp with time zone) AND (due <= ('2020-01-01 00:16:39+00'::timestamp with time zone + '00:02:00'::interval)))
                    -> Storage Scan on idx_bucket_a_part_due  (cost=100.16..120.95 rows=120 width=56 loops=1) (actual rows=1 loops=1)
                        Projections: due
                        Limit: 1
                        -> B-Tree Scan on idx_bucket_a_part_due  (cost=100.16..120.95 rows=120 width=56 loops=1) (actual rows=100 loops=1)
                            Index Cond: ((part = '00000000-0000-0000-0000-000000000001'::uuid) AND (due > '2020-01-01 00:16:39+00'::timestamp with time zone) AND (due <= ('2020-01-01 00:16:39+00'::timestamp with time zone + '00:02:00'::interval)))
Planning Time: 0.302 ms
Execution Time: 35.930 ms";

/// The same look with none due, and the first timer four hours ahead.
const NO_TIMER_NEAR: &str = "\
Merge Append  (cost=695.60..722.37 rows=2 width=42) (actual time=1.331..1.332 rows=0 loops=1)
  Sort Key: bucket_a.due, bucket_a.owner, bucket_a.name
  ->  Limit  (cost=591.41..618.15 rows=1 width=29) (actual time=0.870..0.870 rows=0 loops=1)
        ->  Nested Loop Anti Join  (cost=591.41..618.15 rows=1 width=29) (actual time=0.869..0.869 rows=0 loops=1)
              ->  Index Only Scan using bucket_a_pkey on bucket_a  (cost=100.16..104.17 rows=1 width=29) (actual time=0.868..0.868 rows=0 loops=1)
                    Index Cond: ((part = '00000000-0000-0000-0000-000000000001'::uuid) AND (due <= '2019-12-31 20:00:00+00'::timestamp with time zone))
                    -> Storage Scan on bucket_a_pkey  (cost=100.16..104.17 rows=1 width=29 loops=1) (actual rows=0 loops=1)
                        Projections: due, owner, name
                        -> B-Tree Scan on bucket_a_pkey  (cost=100.16..104.17 rows=1 width=29 loops=1) (actual rows=0 loops=1)
                            Index Cond: ((part = '00000000-0000-0000-0000-000000000001'::uuid) AND (due <= '2019-12-31 20:00:00+00'::timestamp with time zone))
              ->  Index Scan using idx_prep_a_target on prep_a  (cost=491.25..2306.05 rows=1667 width=16) (never executed)
                    Index Cond: (target = bucket_a.owner)
                    Filter: (phase < 4)
                    -> Storage Scan on idx_prep_a_target  (cost=491.25..2306.05 rows=5000 width=16 loops=1) (never executed)
                        -> B-Tree Scan on idx_prep_a_target  (cost=491.25..2306.05 rows=5000 width=16 loops=1) (never executed)
                            Index Cond: (target = bucket_a.owner)
                    -> Storage Lookup on prep_a  (cost=491.25..2306.05 rows=1000 width=16 loops=5) (never executed)
                        Projections: target, phase
                        -> B-Tree Lookup on prep_a  (cost=491.25..2306.05 rows=1000 width=16 loops=1) (never executed)
  ->  Sort  (cost=104.18..104.19 rows=1 width=56) (actual time=0.460..0.460 rows=0 loops=1)
        Sort Key: bucket_a_1.due, (NULL::uuid), (NULL::text)
        Sort Method: quicksort  Memory: 25kB
        ->  Limit  (cost=100.16..104.17 rows=1 width=56) (actual time=0.449..0.450 rows=0 loops=1)
              ->  Index Only Scan using idx_bucket_a_part_due on bucket_a bucket_a_1  (cost=100.16..104.17 rows=1 width=56) (actual time=0.449..0.449 rows=0 loops=1)
                    Index Cond: ((part = '00000000-0000-0000-0000-000000000001'::uuid) AND (due > '2019-12-31 20:00:00+00'::timestamp with time zone) AND (due <= ('2019-12-31 20:00:00+00'::timestamp with time zone + '00:02:00'::interval)))
                    -> Storage Scan on idx_bucket_a_part_due  (cost=100.16..104.17 rows=1 width=56 loops=1) (actual rows=0 loops=1)
                        Projections: due
                        Limit: 1
                        -> B-Tree Scan on idx_bucket_a_part_due  (cost=100.16..104.17 rows=1 width=56 loops=1) (actual rows=0 loops=1)
                            Index Cond: ((part = '00000000-0000-0000-0000-000000000001'::uuid) AND (due > '2019-12-31 20:00:00+00'::timestamp with time zone) AND (due <= ('2019-12-31 20:00:00+00'::timestamp with time zone + '00:02:00'::interval)))
Planning Time: 0.304 ms
Execution Time: 1.410 ms";

/// A look at activities, with 4,000 due and none later. It takes 64.
const ACTIVITIES_AND_NONE_LATER: &str = "\
Incremental Sort  (cost=404.36..412.03 rows=65 width=144) (actual time=2.934..2.939 rows=64 loops=1)
  Sort Key: d.due, d.key
  Presorted Key: d.due
  Full-sort Groups: 1  Sort Method: quicksort  Average Memory: 36kB  Peak Memory: 36kB
  ->  Merge Append  (cost=404.28..409.11 rows=65 width=145) (actual time=2.887..2.900 rows=64 loops=1)
        Sort Key: d.due
        ->  Sort  (cost=304.11..304.27 rows=64 width=145) (actual time=2.399..2.405 rows=64 loops=1)
              Sort Key: d.due
              Sort Method: quicksort  Memory: 36kB
              ->  Nested Loop (Batched Join)  (cost=271.25..302.19 rows=64 width=145) (actual time=2.031..2.374 rows=64 loops=1)
                    Recheck Cond: (key = queue_a.key)
                    ->  Limit  (cost=100.16..109.59 rows=64 width=24) (actual time=0.850..0.964 rows=64 loops=1)
                          ->  Index Only Scan using idx_queue_a_due on queue_a  (cost=100.16..690.03 rows=4000 width=24) (actual time=0.849..0.957 rows=64 loops=1)
                                Index Cond: ((space = '00000000-0000-0000-0000-000000000001'::uuid) AND (qkey = '00000000-0000-0000-0000-000000000002'::uuid) AND (due <= '2020-01-01 02:00:00+00'::timestamp with time zone))
                                -> Storage Scan on idx_queue_a_due  (cost=100.16..690.03 rows=4000 width=24 loops=1) (actual rows=64 loops=1)
                                    Projections: due, key
                                    Limit: 64
                                    -> B-Tree Scan on idx_queue_a_due  (cost=100.16..690.03 rows=4000 width=24 loops=1) (actual rows=100 loops=1)
                                        Index Cond: ((space = '00000000-0000-0000-0000-000000000001'::uuid) AND (qkey = '00000000-0000-0000-0000-000000000002'::uuid) AND (due <= '2020-01-01 02:00:00+00'::timestamp with time zone))
                    ->  Index Only Scan using queue_a_pkey on queue_a d  (cost=171.09..176.98 rows=64 width=145) (actual time=1.040..1.216 rows=64 loops=1)
                          Index Cond: (key = queue_a.key)
                          -> Storage Scan on queue_a_pkey  (cost=171.09..176.98 rows=64 width=145 loops=1) (actual rows=64 loops=1)
                              Projections: key, owner, name, space, qkey, body, due
                              -> B-Tree Scan on queue_a_pkey  (cost=171.09..176.98 rows=64 width=145 loops=1) (actual rows=64 loops=1)
                                  Index Cond: (key = queue_a.key)
        ->  Limit  (cost=100.16..104.17 rows=1 width=136) (actual time=0.487..0.487 rows=0 loops=1)
              ->  Index Only Scan using idx_queue_a_due on queue_a queue_a_1  (cost=100.16..104.17 rows=1 width=136) (actual time=0.486..0.486 rows=0 loops=1)
                    Index Cond: ((space = '00000000-0000-0000-0000-000000000001'::uuid) AND (qkey = '00000000-0000-0000-0000-000000000002'::uuid) AND (due > '2020-01-01 02:00:00+00'::timestamp with time zone) AND (due <= ('2020-01-01 02:00:00+00'::timestamp with time zone + '00:02:00'::interval)))
                    -> Storage Scan on idx_queue_a_due  (cost=100.16..104.17 rows=1 width=136 loops=1) (actual rows=0 loops=1)
                        Projections: due
                        Limit: 1
                        -> B-Tree Scan on idx_queue_a_due  (cost=100.16..104.17 rows=1 width=136 loops=1) (actual rows=0 loops=1)
                            Index Cond: ((space = '00000000-0000-0000-0000-000000000001'::uuid) AND (qkey = '00000000-0000-0000-0000-000000000002'::uuid) AND (due > '2020-01-01 02:00:00+00'::timestamp with time zone) AND (due <= ('2020-01-01 02:00:00+00'::timestamp with time zone + '00:02:00'::interval)))
Planning Time: 0.317 ms
Execution Time: 3.042 ms";

/// Two of the four buckets that a look at schedules read. The first has schedules that are due
/// and a next one. The other has one a day ahead.
const SCHEDULES_NEAR_AND_FAR: &str = "\
Append  (cost=100.15..828.28 rows=56 width=60) (actual time=0.858..4.134 rows=52 loops=1)
  ->  Limit  (cost=100.15..104.06 rows=25 width=58) (actual time=0.857..0.911 rows=25 loops=1)
        ->  Index Only Scan using idx_plan_a_wake on plan_a  (cost=100.15..139.70 rows=253 width=58) (actual time=0.857..0.907 rows=25 loops=1)
              Index Cond: ((bucket = '0'::smallint) AND (wake <= now()))
              -> Storage Scan on idx_plan_a_wake  (cost=100.15..139.70 rows=253 width=58 loops=1) (actual rows=25 loops=1)
                  Projections: bucket, wake, space, name, pkey
                  Limit: 25
                  -> B-Tree Scan on idx_plan_a_wake  (cost=100.15..139.70 rows=253 width=58 loops=1) (actual rows=100 loops=1)
                      Index Cond: ((bucket = '0'::smallint) AND (wake <= now()))
  ->  Limit  (cost=100.15..101.59 rows=1 width=82) (actual time=0.555..0.556 rows=1 loops=1)
        ->  Index Only Scan using idx_plan_a_wake on plan_a plan_a_1  (cost=100.15..104.47 rows=3 width=82) (actual time=0.554..0.555 rows=1 loops=1)
              Index Cond: ((bucket = '0'::smallint) AND (wake > now()) AND (wake <= (now() + '00:02:00'::interval)))
              -> Storage Scan on idx_plan_a_wake  (cost=100.15..104.47 rows=3 width=82 loops=1) (actual rows=1 loops=1)
                  Projections: bucket, wake
                  Limit: 1
                  -> B-Tree Scan on idx_plan_a_wake  (cost=100.15..104.47 rows=3 width=82 loops=1) (actual rows=3 loops=1)
                      Index Cond: ((bucket = '0'::smallint) AND (wake > now()) AND (wake <= (now() + '00:02:00'::interval)))
  ->  Limit  (cost=100.15..104.17 rows=1 width=58) (actual time=0.445..0.445 rows=0 loops=1)
        ->  Index Only Scan using idx_plan_a_wake on plan_a plan_a_4  (cost=100.15..104.17 rows=1 width=58) (actual time=0.444..0.444 rows=0 loops=1)
              Index Cond: ((bucket = '9'::smallint) AND (wake <= now()))
              -> Storage Scan on idx_plan_a_wake  (cost=100.15..104.17 rows=1 width=58 loops=1) (actual rows=0 loops=1)
                  Projections: bucket, wake, space, name, pkey
                  Limit: 25
                  -> B-Tree Scan on idx_plan_a_wake  (cost=100.15..104.17 rows=1 width=58 loops=1) (actual rows=0 loops=1)
                      Index Cond: ((bucket = '9'::smallint) AND (wake <= now()))
  ->  Limit  (cost=100.15..104.18 rows=1 width=82) (actual time=0.410..0.410 rows=0 loops=1)
        ->  Index Only Scan using idx_plan_a_wake on plan_a plan_a_5  (cost=100.15..104.18 rows=1 width=82) (actual time=0.409..0.409 rows=0 loops=1)
              Index Cond: ((bucket = '9'::smallint) AND (wake > now()) AND (wake <= (now() + '00:02:00'::interval)))
              -> Storage Scan on idx_plan_a_wake  (cost=100.15..104.18 rows=1 width=82 loops=1) (actual rows=0 loops=1)
                  Projections: bucket, wake
                  Limit: 1
                  -> B-Tree Scan on idx_plan_a_wake  (cost=100.15..104.18 rows=1 width=82 loops=1) (actual rows=0 loops=1)
                      Index Cond: ((bucket = '9'::smallint) AND (wake > now()) AND (wake <= (now() + '00:02:00'::interval)))
Planning Time: 0.549 ms
Execution Time: 4.277 ms";

fn plan_lines(plan: &str) -> Vec<String> {
    plan.lines().map(str::to_owned).collect()
}

/// `plan` with `now` for `text` in the lines from `at`.
fn changed(plan: &[String], at: usize, text: &str, now: &str) -> Vec<String> {
    let mut changed = plan.to_vec();
    for line in &mut changed[at..] {
        *line = line.replace(text, now);
    }
    assert_ne!(changed, plan);
    changed
}

/// What finds the next time in [`TIMERS_AND_THE_NEXT`] and [`NO_TIMER_NEAR`].
fn next_timer(finds: bool) -> NextTime<'static> {
    NextTime {
        indexes: &["idx_bucket_a_part_due", "bucket_a_pkey"],
        column: "due",
        parts: vec![NextPart {
            place: vec!["part = ".to_owned()],
            finds,
        }],
    }
}

/// A look at the buckets of [`SCHEDULES_NEAR_AND_FAR`], each with whether it has a next time.
fn schedule_look(buckets: [(i16, bool); 2]) -> Look<'static> {
    let part = |(bucket, finds)| NextPart {
        place: vec![format!("bucket = '{bucket}'::smallint")],
        finds,
    };
    Look {
        sql: "",
        arguments: &|| Ok(PgArguments::default()),
        index: "idx_plan_a_wake",
        ranges: 4,
        bounds: &["bucket", "wake"],
        limit: 25,
        next: Some(NextTime {
            indexes: &["idx_plan_a_wake"],
            column: "wake",
            parts: buckets.map(part).into(),
        }),
    }
}

#[test]
fn a_look_that_finds_its_next_time_by_one_entry_is_right() {
    let timers = plan_lines(TIMERS_AND_THE_NEXT);
    let found = next_timer(true);
    assert_eq!(found.fault(&timers, 100), None);
    assert_eq!(found.sources(&timers), ["idx_bucket_a_part_due"].into());
    // The primary key begins with the same columns, so it does as well.
    let by_key = changed(&timers, 19, "idx_bucket_a_part_due", "bucket_a_pkey");
    assert_eq!(found.fault(&by_key, 100), None);
    assert_eq!(found.sources(&by_key), ["bucket_a_pkey"].into());

    let nothing = plan_lines(NO_TIMER_NEAR);
    assert_eq!(next_timer(false).fault(&nothing, 100), None);

    let activities = NextTime {
        indexes: &["idx_queue_a_due"],
        column: "due",
        parts: vec![NextPart {
            place: ["space = ", "qkey = "].map(str::to_owned).into(),
            finds: false,
        }],
    };
    let plan = plan_lines(ACTIVITIES_AND_NONE_LATER);
    assert_eq!(activities.fault(&plan, 64), None);
    // The rows that a sort returns can be fewer than those that it reads.
    for input in ["Merge Append", "Nested Loop"] {
        let at = plan.iter().position(|line| line.contains(input)).unwrap();
        let mut all = plan.clone();
        all[at] = all[at].replace("rows=64 loops", "rows=2000 loops");
        let fault = activities.fault(&all, 64);
        assert_eq!(fault.as_deref(), Some("it sorts more than a page"));
    }

    let look = schedule_look([(0, true), (9, false)]);
    let plan = plan_lines(SCHEDULES_NEAR_AND_FAR);
    assert_eq!(look.fault(&plan), None);
    assert_eq!(look.next.unwrap().fault(&plan, look.limit), None);
}

#[test]
fn a_next_time_that_costs_more_than_one_entry_is_a_fault() {
    let live = plan_lines(TIMERS_AND_THE_NEXT);
    let nothing = plan_lines(NO_TIMER_NEAR);
    let refused = |finds: bool, plan: &[String], why: &str| {
        let fault = next_timer(finds).fault(plan, 100);
        assert!(
            fault.as_ref().is_some_and(|fault| fault.contains(why)),
            "{fault:?} instead of {why:?}"
        );
    };
    // The part for the next time begins at the first of these lines. The others are its steps.
    let (part, scan, storage, lowest) = (19, 23, 25, 28);

    let other_parts = "other parts than expected";
    refused(true, &live[..part], other_parts);
    refused(
        true,
        &changed(&live, part, "(due > ", "(due >= "),
        other_parts,
    );
    refused(true, &[&live[..], &live[part..]].concat(), other_parts);
    refused(
        true,
        &changed(&live, part, "(part = ", "(owner = "),
        "hasn't one part",
    );

    let elsewhere = "other steps than those of one index";
    let index = "idx_bucket_a_part_due";
    refused(true, &changed(&live, part, index, "other"), elsewhere);
    refused(
        true,
        &changed(&live, storage, index, "bucket_a_pkey"),
        elsewhere,
    );
    refused(
        true,
        &changed(&live, part, "Index Only Scan", "Index Scan"),
        elsewhere,
    );

    let open = "is an open range";
    for at in [scan, lowest] {
        refused(true, &changed(&live, at, " AND (due <= ", " OR ("), open);
    }
    refused(true, &changed(&live, lowest, "(part = ", "(part > "), open);

    let two = |at| changed(&live, at, "rows=1 loops=1)", "rows=2 loops=1)");
    refused(true, &two(scan), "reads Some(2) rows");
    refused(true, &two(storage), "reads Some(2) rows");
    let further = |now| changed(&live, lowest, "rows=100 loops=1)", now);
    refused(true, &further("rows=101 loops=1)"), "reads Some(101) rows");
    // Fewer than a page in two runs are two reads as well.
    let twice = "runs a step Some(2) times";
    refused(true, &further("rows=100 loops=2)"), twice);
    refused(true, &further("rows=3 loops=2)"), twice);
    let again = changed(&nothing, scan, "rows=0 loops=1)", "rows=0 loops=2)");
    refused(false, &again, twice);
    let never = changed(
        &live,
        lowest,
        "(actual rows=100 loops=1)",
        "(never executed)",
    );
    refused(true, &never, "runs a step None times");

    // Where nothing is due soon, every step has to say that it read nothing.
    refused(false, &live, "reads Some(1) rows");
    refused(true, &nothing, "reads Some(0) rows");
    let entries = changed(&nothing, lowest, "rows=0 loops=1)", "rows=100 loops=1)");
    refused(false, &entries, "reads Some(100) rows");
    let mut without_steps = nothing.clone();
    without_steps.retain(|line| {
        let steps = ["-> Storage Scan on ", "-> B-Tree Scan on "];
        !steps
            .iter()
            .any(|step| line.contains(&format!("{step}{index} ")))
    });
    assert_eq!(without_steps.len(), nothing.len() - 2);
    refused(false, &without_steps, elsewhere);
    refused(false, &nothing[..storage], open);

    let mut all = live.clone();
    all[22] = all[22].replace("rows=1 loops", "rows=2000 loops");
    refused(true, &all, "sorts more than a page");
}

// A look that passes over what is due can still find the next time, and return as many rows as
// it should.
#[test]
fn what_is_due_has_to_come_from_one_range_in_each_place() {
    let live = plan_lines(TIMERS_AND_THE_NEXT);
    let nothing = plan_lines(NO_TIMER_NEAR);
    let fault = |finds: bool, plan: &[String]| next_timer(finds).fault(plan, 100).unwrap();
    // The scan of what is due, its condition, that of its lowest step, and what comes next.
    let (scan, condition, lowest, behind) = (4, 5, 9, 10);

    // The whole part is missing where there is nothing to find.
    let missing = [&nothing[..2], &nothing[19..]].concat();
    let other_ranges = "what is due has other ranges than expected";
    assert_eq!(fault(false, &missing), other_ranges);
    let twice = [&live[..behind], &live[scan..]].concat();
    assert_eq!(fault(true, &twice), other_ranges);
    let elsewhere = changed(&live[..behind], scan, "bucket_a_pkey", "other");
    let elsewhere = [&elsewhere[..], &live[behind..]].concat();
    assert_eq!(fault(true, &elsewhere), other_ranges);

    // The end is only tested on the rows that were read.
    let end = " AND (due <= '2020-01-01 00:16:39+00'::timestamp with time zone)";
    let mut filtered = live.clone();
    for line in [condition, lowest] {
        filtered[line] = filtered[line].replace(end, "");
    }
    assert_ne!(filtered, live);
    filtered.insert(
        condition + 1,
        live[condition].replace("Index Cond", "Filter"),
    );
    assert!(fault(true, &filtered).ends_with("is an open range"));
    let mut open_below = live.clone();
    open_below[lowest] = open_below[lowest].replace(end, "");
    assert!(fault(true, &open_below).ends_with("is an open range"));
    let mut filtered = live.clone();
    filtered.insert(
        condition + 1,
        "                    Filter: (name <> ''::text)".to_owned(),
    );
    assert!(fault(true, &filtered).ends_with("has a filter"));

    // Either index of the timers may have it.
    let by_index = changed(
        &live[..behind],
        scan,
        "bucket_a_pkey",
        "idx_bucket_a_part_due",
    );
    let by_index = [&by_index[..], &live[behind..]].concat();
    assert_eq!(next_timer(true).fault(&by_index, 100), None);

    // One bucket is read twice, and the other not at all.
    let plan = plan_lines(SCHEDULES_NEAR_AND_FAR);
    let look = schedule_look([(0, true), (9, false)]);
    let next_of_the_other = 25;
    let wrong = changed(&plan[..next_of_the_other], 17, "'9'", "'0'");
    let wrong = [&wrong[..], &plan[next_of_the_other..]].concat();
    assert_eq!(look.fault(&wrong), None);
    let fault = look.next.unwrap().fault(&wrong, look.limit).unwrap();
    let expected = "hasn't one range for what is due";
    assert!(fault.ends_with(expected), "{fault}");
}

// Among 16 buckets a sum would hide that one has a next time in place of another.
#[test]
fn each_bucket_has_to_find_its_own_next_time() {
    let plan = plan_lines(SCHEDULES_NEAR_AND_FAR);
    let fault = |buckets| {
        let next = schedule_look(buckets).next.unwrap();
        next.fault(&plan, 25).unwrap()
    };
    for (buckets, wrong) in [
        ([(9, true), (0, false)], "'9'"),
        ([(0, false), (9, true)], "'0'"),
        ([(0, true), (7, false)], "'7'"),
    ] {
        let fault = fault(buckets);
        assert!(fault.contains(wrong), "{fault}");
    }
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
    let longer = more(storage, "loops=1)", "loops=2)");
    assert_eq!(fault(&[scan, range, &longer, lowest]), returned);
    let further = Some("a range is read further than one page");
    for (text, now) in [("rows=100", "rows=157"), ("loops=1)", "loops=2)")] {
        let longer = more(lowest, text, now);
        assert_eq!(fault(&[scan, range, storage, &longer]), further);
    }
}
