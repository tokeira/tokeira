//! What the statements cost on a live cluster, and whether one fetches its rows one by one.
//!
//! The store's answers are checked in `crate::fast_path::tests`. Here each statement runs under
//! `EXPLAIN (ANALYZE, VERBOSE)`, with rows of the size and number that the measurements had on
//! which the statements' forms rest. The bytes are random, as they would be if payloads were
//! encrypted.

use std::{collections::BTreeMap, fmt::Write as _, iter, time::Instant};

use sqlx::{Arguments as _, PgPool, QueryBuilder, postgres::PgArguments};

use super::*;
use crate::{
    dsql::{
        DsqlPoolConfig, DsqlStore, MigrationRunner,
        convert::{i64_from_u64, i64_from_usize},
        look_plan_tests::{ByKeys, Price, check_by_keys, keep},
    },
    fast_path::{DeleteRun, StoreLastRun, StoreRun, Trim},
};

/// How many rows each table of runs has before anything is measured. A plan that reads a whole
/// table looks different from one that finds its rows by their keys only if there are many.
const THERE: usize = 2_000;

/// The runs of one append.
const RUNS: usize = 55;

/// The small segments of the log, which one append trims.
const SMALL: usize = 100;

/// One change of a workflow that runs one activity: 7 of them take 6.3 KB.
const CHANGE: usize = 900;

/// Such a workflow once it has finished.
const RUN: usize = 2_048;

/// What an append of a busy log carries besides its runs.
const BUSY: usize = 230 * 1024;

/// The least that a transaction costs if it writes.
const LEAST_WRITE: f64 = 0.05;

/// The visibility record of a one-activity workflow. That store isn't in this crate, so this is
/// what the prototype measured. It is without the record's removal, which nobody has measured.
const VISIBILITY: f64 = 0.12;

/// How many changes such a workflow makes.
const CHANGES: usize = 7;

const LOG: u8 = 0;

/// The statements that read the copies of [`RUNS`] due runs, in their order.
const COPIES_DUE: [&str; 3] = [
    "the first copies due",
    "more copies due",
    "the last copies due",
];

const ANALYZE: [&str; 6] = [
    "ANALYZE fast_path_log",
    "ANALYZE fast_path_segment",
    "ANALYZE fast_path_active_run",
    "ANALYZE fast_path_finished_run",
    "ANALYZE fast_path_run_part",
    "ANALYZE fast_path_last_run",
];

/// `$sql` with a value for each of its places.
macro_rules! bound {
    ($sql:expr $(, $value:expr)* $(,)?) => {{
        let mut arguments = PgArguments::default();
        $(arguments.add($value).map_err(anyhow::Error::from_boxed)?;)*
        QueryBuilder::with_arguments($sql, arguments)
    }};
}

fn random(bytes: usize) -> Vec<u8> {
    iter::repeat_with(Uuid::new_v4)
        .flat_map(Uuid::into_bytes)
        .take(bytes)
        .collect()
}

fn segments(first: u64, count: usize, bytes: usize) -> Vec<Segment> {
    let segment = |number| Segment {
        number,
        begins: Begins::Frame,
        body: random(bytes),
    };
    (first..).take(count).map(segment).collect()
}

fn small_time(seconds: usize) -> Result<OffsetDateTime> {
    let seconds = i64_from_usize(seconds, "seconds")?;
    Ok(OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(seconds))
}

fn new_run(namespace: NamespaceId, place: Place) -> StoreRun {
    StoreRun {
        run: RunKey(Uuid::new_v4()),
        namespace,
        version: 7,
        place,
        parts: 0,
        body: random(RUN),
        replaces: None,
        last_run: Some(StoreLastRun {
            id: IdHash(Uuid::new_v4()),
            body: random(100),
            replaces: false,
        }),
    }
}

/// How many copies of `runs` due runs the store reads in each of its statements.
fn batches(runs: usize) -> Vec<usize> {
    let mut room = Room::new(PAGE_BYTES);
    let mut batches = Vec::new();
    let mut left = runs;
    while left > 0 {
        let now = room.ask().min(left);
        let fit = now > 0 && (0..now).all(|_| room.take(RUN));
        assert!(fit, "{runs} runs take more than one page");
        batches.push(now);
        left -= now;
    }
    batches
}

/// `run` once it has finished.
fn moved(run: &StoreRun, delete_at: OffsetDateTime) -> StoreRun {
    StoreRun {
        version: run.version + 1,
        place: Place::Finished { delete_at },
        replaces: Some(run.place.table()),
        last_run: run.last_run.as_ref().map(|last| StoreLastRun {
            replaces: true,
            ..last.clone()
        }),
        ..run.clone()
    }
}

/// A log with an owner, and the rows that this test has put into the store.
struct Fixture {
    store: DsqlFastPathStore,
    owner: Uuid,
    namespace: NamespaceId,
    /// Where the log begins.
    begins: u64,
    next: u64,
    /// Where the small segments begin.
    small: u64,
    active: Vec<StoreRun>,
    /// None of them has parts. The first [`RUNS`] are the first ones that are due, one second
    /// after the other from the first moment on, and one deletion pass deletes them.
    finished: Vec<StoreRun>,
    /// Each run has the parts 0 and 1.
    in_parts: Vec<StoreRun>,
}

impl Fixture {
    async fn new(store: DsqlFastPathStore) -> Result<Self> {
        let owner = Uuid::new_v4();
        let logs = store.logs().await?;
        let before = logs.iter().find(|row| row.log == LOG).map(|row| row.owner);
        let row = store.take_over(LOG, owner, before).await?;
        anyhow::ensure!(row.owner == owner, "another server uses this cluster");
        let mut number = row.first_segment;
        while let Some(last) = store.segments(LOG, number, PAGE_BYTES).await?.last() {
            number = last.number + 1;
        }
        store.claim(LOG, owner, number, b"claim").await?;
        let mut fixture = Self {
            store,
            owner,
            namespace: NamespaceId(Uuid::new_v4()),
            begins: row.first_segment,
            next: number + 1,
            small: 0,
            active: Vec::new(),
            finished: Vec::new(),
            in_parts: Vec::new(),
        };
        for number in 0..THERE {
            let due_at = small_time(number)?;
            let place = Place::Active { due_at };
            let run = new_run(fixture.namespace, place);
            fixture.active.push(run);
            let delete_at = small_time(number)?;
            let place = Place::Finished { delete_at };
            let run = new_run(fixture.namespace, place);
            if number >= RUNS && number % 4 == 0 {
                let run = StoreRun { parts: 2, ..run };
                fixture.in_parts.push(run);
            } else {
                fixture.finished.push(run);
            }
        }
        let runs = [&fixture.active, &fixture.finished, &fixture.in_parts];
        let runs: Vec<_> = runs.into_iter().flatten().cloned().collect();
        for runs in runs.chunks(500) {
            let parts: Vec<_> = runs
                .iter()
                .flat_map(|run| (0..run.parts).map(move |part| (run, part)))
                .map(|(run, part)| RunPart {
                    run: run.run,
                    part,
                    version: run.version,
                    body: random(CHANGE),
                })
                .collect();
            let first = segments(fixture.next, 1, CHANGE);
            let append = Append {
                stored: runs,
                parts: &parts,
                ..fixture.append(&first)
            };
            fixture.store.append(append).await?;
            fixture.next += 1;
        }
        fixture.small = fixture.next;
        let small = segments(fixture.next, SMALL, CHANGE);
        fixture.store.append(fixture.append(&small)).await?;
        fixture.next += small.len() as u64;
        Ok(fixture)
    }

    fn append<'a>(&self, segments: &'a [Segment]) -> Append<'a> {
        Append {
            log: LOG,
            owner: self.owner,
            first: self.next,
            segments,
            stored: &[],
            parts: &[],
            deleted: &[],
            trim: None,
        }
    }

    fn trim(from: u64, first_segment: u64) -> Option<Trim> {
        Some(Trim {
            from,
            first_segment,
            running: 1_000,
            running_bytes: 1_000_000,
        })
    }

    /// Every statement of the store, as a server sends it.
    fn statements(&self) -> Result<Vec<ByKeys>> {
        let mut all = Vec::new();
        self.appends(&mut all)?;
        self.reads(&mut all)?;
        Ok(all)
    }

    fn appends(&self, all: &mut Vec<ByKeys>) -> Result<()> {
        let mut add = |name, append: Append<'_>| -> Result<()> {
            append.check()?;
            let statement = append::statement(&append)?;
            let rows = RUNS.max(SMALL);
            all.push(ByKeys {
                name,
                statement,
                rows,
            });
            Ok(())
        };
        let change = segments(self.next, 1, CHANGE);
        let busy = segments(self.next, 1, BUSY);
        let at = small_time(THERE)?;
        let new: Vec<_> =
            iter::repeat_with(|| new_run(self.namespace, Place::Active { due_at: at }))
                .take(RUNS)
                .collect();
        let moved: Vec<_> = self.active[..RUNS]
            .iter()
            .map(|run| moved(run, at))
            .collect();
        let again: Vec<_> = self.active[..RUNS]
            .iter()
            .map(|run| StoreRun {
                place: run.place,
                last_run: None,
                ..run.clone()
            })
            .map(|run| StoreRun {
                replaces: Some(RunTable::Active),
                ..run
            })
            .collect();
        let gone = |run: &StoreRun| DeleteRun {
            run: run.run,
            copy: Some(RunTable::Finished),
            parts: (0..run.parts)
                .map(|part| PartKey {
                    part,
                    version: run.version,
                })
                .collect(),
            last_run: run.last_run.as_ref().map(|last| (last.id, run.run)),
        };
        let deleted: Vec<_> = self.finished[..RUNS].iter().map(gone).collect();
        let deleted_parts: Vec<_> = self.in_parts[..RUNS].iter().map(gone).collect();
        let parts: Vec<_> = self.active[..RUNS]
            .iter()
            .map(|run| RunPart {
                run: run.run,
                part: 0,
                version: run.version,
                body: random(CHANGE),
            })
            .collect();

        add("a change", self.append(&change))?;
        add("a busy segment", self.append(&busy))?;
        add(
            "with new copies",
            Append {
                stored: &new,
                ..self.append(&change)
            },
        )?;
        add(
            "with copies again",
            Append {
                stored: &again,
                ..self.append(&change)
            },
        )?;
        add(
            "with copies moved",
            Append {
                stored: &moved,
                ..self.append(&change)
            },
        )?;
        add(
            "with runs deleted",
            Append {
                deleted: &deleted,
                ..self.append(&change)
            },
        )?;
        add(
            "with runs and parts deleted",
            Append {
                deleted: &deleted_parts,
                ..self.append(&change)
            },
        )?;
        add(
            "with one run deleted",
            Append {
                deleted: &deleted[..1],
                ..self.append(&change)
            },
        )?;
        add(
            "with new parts",
            Append {
                parts: &parts,
                ..self.append(&change)
            },
        )?;
        // Both begin with the small segments, so that nothing else is in what they cost.
        let trim = |count: usize| Self::trim(self.small, self.small + count as u64);
        add(
            "with a trim",
            Append {
                trim: trim(SMALL),
                ..self.append(&change)
            },
        )?;
        add(
            "with one workflow trimmed",
            Append {
                trim: trim(CHANGES + 1),
                ..self.append(&change)
            },
        )?;
        add(
            "all of the keeper's",
            Append {
                stored: &moved,
                trim: trim(SMALL),
                ..self.append(&busy)
            },
        )
    }

    fn reads(&self, all: &mut Vec<ByKeys>) -> Result<()> {
        let mut add = |name, rows, statement| {
            all.push(ByKeys {
                name,
                statement,
                rows,
            });
        };
        let log = i16::from(LOG);
        let namespace = self.namespace.0;
        let key = |run: &StoreRun| run.run.0;
        let active: Vec<_> = self.active[..RUNS].iter().map(key).collect();
        let finished: Vec<_> = self.finished[..RUNS].iter().map(key).collect();
        let in_parts: Vec<_> = self.in_parts[..RUNS].iter().map(key).collect();
        let id = |run: &StoreRun| run.last_run.as_ref().map(|last| last.id.0);
        let known = self.active[..50].iter().filter_map(id);
        let ids: Vec<_> = known
            .chain(iter::repeat_with(Uuid::new_v4).take(50))
            .collect();
        let middle = &self.active[THERE / 2];
        let small = i64_from_u64(self.small, "a segment")?;
        let page = 200_i64;
        let due = |runs: usize| small_time(runs - 1);
        let none = OffsetDateTime::UNIX_EPOCH - time::Duration::SECOND;
        let format = i16::try_from(FORMAT)?;

        add("no last run", 1, bound!(LAST_RUNS, vec![Uuid::new_v4()]));
        add("last runs", 100, bound!(LAST_RUNS, ids));
        add("one run", 1, bound!(COPY, active[0]));
        add("no run", 1, bound!(COPY, Uuid::new_v4()));
        add(
            "keys of active runs",
            200,
            bound!(ACTIVE_KEYS, log, middle.place.at(), key(middle), page),
        );
        add("active runs", RUNS, bound!(ACTIVE_COPIES, active));
        add(
            "keys to delete",
            200,
            bound!(KEYS_TO_DELETE, log, small_time(THERE)?, page),
        );
        add(
            "runs due",
            RUNS,
            bound!(KEYS_TO_DELETE, log, due(RUNS)?, page),
        );
        add("one run due", 1, bound!(KEYS_TO_DELETE, log, due(1)?, page));
        add("no run due", 1, bound!(KEYS_TO_DELETE, log, none, page));
        let one = vec![finished[0]];
        let mut left = &finished[..];
        for (name, runs) in iter::zip(COPIES_DUE, batches(RUNS)) {
            let (now, later) = left.split_at(runs);
            left = later;
            add(name, runs, bound!(FINISHED_COPIES, now.to_vec()));
        }
        anyhow::ensure!(left.is_empty(), "the pass reads its copies in more batches");
        add("one finished run", 1, bound!(FINISHED_COPIES, one.clone()));
        add("no parts", RUNS, bound!(PART_KEYS, finished));
        add("no part of one run", 1, bound!(PART_KEYS, one));
        add(
            "keys of parts",
            2 * RUNS,
            bound!(PART_KEYS, in_parts.clone()),
        );
        add("parts", 2, bound!(PARTS, in_parts[0], 0_i16, 8_i16));
        add(
            "keys of a namespace",
            200,
            bound!(FINISHED_KEYS_OF, namespace, page),
        );
        add(
            "active keys of a namespace",
            200,
            bound!(ACTIVE_KEYS_OF, namespace, page),
        );
        add("the next deletion", 1, bound!(NEXT_DELETION, log));
        add("segments", 8, bound!(SEGMENTS, log, small, small + 7));
        add(
            "no segment",
            1,
            bound!(SEGMENTS, log, 1_i64 << 60, i64::MAX),
        );
        add("the next segment", 1, bound!(NEXT_SEGMENT, log, small));
        add("no next segment", 1, bound!(NEXT_SEGMENT, log, i64::MAX));
        // What an append asks that met a row which exists.
        add(
            "a segment and its owner",
            2,
            bound!(SEGMENT_AND_OWNER, log, small, self.owner),
        );

        // A start.
        add("the logs", LOGS.into(), QueryBuilder::new(LOG_ROWS));
        let next = Uuid::new_v4();
        let logs = i16::from(LOGS);
        // This log is none of the store's, so the row is new on every cluster.
        add("a new log", 1, bound!(CREATE_LOG, logs, next, logs, format));
        add(
            "a log taken over",
            1,
            bound!(TAKE_OVER, log, next, self.owner, format),
        );
        add(
            "a log not taken over",
            1,
            bound!(TAKE_OVER, log, next, Uuid::new_v4(), format),
        );
        add("a log", 1, bound!(LOG_ROW, log));
        add(
            "a claim",
            1,
            bound!(
                CLAIM,
                log,
                self.owner,
                i64_from_u64(self.next, "a segment")?,
                format,
                begins_code(Begins::Claim),
                random(50),
            ),
        );
        Ok(())
    }

    /// How long appends take with their commits, in milliseconds, each a few times. Every one
    /// moves runs that no earlier one has moved, and trims what the one before has written.
    async fn times(&mut self) -> Result<String> {
        let mut report = String::new();
        let mut left = self.active.len();
        for (name, bytes, runs) in [
            ("a change", CHANGE, 0),
            ("a busy segment", BUSY, 0),
            ("a busy segment and 55 copies moved", BUSY, RUNS),
        ] {
            let mut times = Vec::new();
            for _ in 0..5 {
                let at = small_time(THERE)?;
                let last = left;
                left -= runs;
                let stored: Vec<_> = self.active[left..last]
                    .iter()
                    .map(|run| moved(run, at))
                    .collect();
                let segments = segments(self.next, 1, bytes);
                let trims = runs > 0;
                let trim = Self::trim(self.begins, self.next).filter(|_| trims);
                let append = Append {
                    stored: &stored,
                    trim,
                    ..self.append(&segments)
                };
                let started = Instant::now();
                self.store.append(append).await?;
                times.push(format!("{:.1}", started.elapsed().as_secs_f64() * 1e3));
                if trims {
                    self.begins = self.next;
                }
                self.next += 1;
            }
            writeln!(report, "{name}: {} ms with the commit", times.join(", "))?;
        }
        Ok(report)
    }

    /// Take the test's rows out of the store again.
    async fn clean_up(&mut self) -> Result<()> {
        let ids: HashMap<_, _> = [&self.active, &self.finished, &self.in_parts]
            .into_iter()
            .flatten()
            .filter_map(|run| Some((run.run, run.last_run.as_ref()?.id)))
            .collect();
        loop {
            let rows = self.store.runs_of(self.namespace, 400).await?;
            if rows.is_empty() {
                return Ok(());
            }
            let deleted: Vec<_> = rows
                .into_iter()
                .map(|row| DeleteRun {
                    run: row.run,
                    copy: Some(row.place.table()),
                    parts: row.parts,
                    last_run: ids.get(&row.run).map(|id| (*id, row.run)),
                })
                .collect();
            let segments = segments(self.next, 1, CHANGE);
            let append = Append {
                deleted: &deleted,
                trim: Self::trim(self.begins, self.next),
                ..self.append(&segments)
            };
            self.store.append(append).await?;
            self.begins = self.next;
            self.next += 1;
        }
    }
}

/// How many runs a deletion pass finds. There is at most one pass in 50 minutes, so it finds
/// many as soon as one workflow a minute has finished.
#[derive(Clone, Copy, Debug)]
enum Pass {
    Many,
    /// The pass writes nothing else, so this run bears all of it.
    One,
}

impl Pass {
    /// The most that a one-activity workflow may cost in all, in DPU. It's more for a run that
    /// is deleted alone: no other shares the looks of the pass, nor what a table can cost once
    /// on each connection ([`Price`]).
    const fn limit(self) -> f64 {
        match self {
            Self::Many => 0.8,
            Self::One => 1.5,
        }
    }
}

/// What a one-activity workflow costs at a low rate, where each of its changes is an append of
/// its own. A part is added to an append that is there anyway, except for the deletion.
///
/// If many workflows run, their changes and their looks for the workflow ID find connections that
/// were just used, so these cost `again`. A pass comes once in 50 minutes, and that is how long a
/// connection lives. So what it sends once is charged at `first`, and the workflows share it.
///
/// If there is one workflow, it and its pass are an hour apart at least. So they have two
/// connections, and both can pay for the tables. What each of them sends is at `first` the first
/// time, which is the most that it can be, and `again` after that: a pass asks one log after the
/// other, and that is why it finds the connection that it has just used.
fn one_activity(prices: &BTreeMap<&'static str, Price>, pass: Pass) -> (f64, String) {
    let first = |name: &str| prices[name].first;
    let again = |name: &str| prices[name].again;
    // Both are prices of the same kind, or the difference would have the cost of a first
    // statement in it, or lack it.
    let more = |name: &str| first(name) - first("a change");
    let change = |price: f64| price.max(LEAST_WRITE);
    let (logs, changes, many) = (f64::from(LOGS), CHANGES as f64, RUNS as f64);
    // The store asks all logs over one connection.
    let all_logs = first("the next deletion") + (logs - 1.0) * again("the next deletion");
    let (looked_up, changed, due, row, parts, deleted, next, trimmed) = match pass {
        Pass::Many => {
            // The batches are read in one transaction.
            let [batch, later @ ..] = COPIES_DUE;
            let later: f64 = later.into_iter().map(again).sum();
            // The deletion is a change itself, whose segment is trimmed like the others.
            let segments = changes + 1.0 / many;
            (
                again("no last run"),
                changes * change(again("a change")),
                (first("runs due") + (logs - 1.0) * first("no run due")) / many,
                (first(batch) + later) / many,
                first("no parts") / many,
                change(first("with runs deleted")) / many,
                all_logs / many,
                segments * more("with a trim") / SMALL as f64,
            )
        }
        Pass::One => (
            first("no last run"),
            change(first("a change")) + (changes - 1.0) * change(again("a change")),
            first("one run due") + first("no run due") + (logs - 2.0) * again("no run due"),
            first("one finished run"),
            first("no part of one run"),
            change(first("with one run deleted")),
            all_logs,
            // The trim may be the first that reads the table's statistics, though a change was
            // sent before. So this is the most that it can add.
            first("with one workflow trimmed") - again("a change"),
        ),
    };
    let parts = [
        ("its workflow ID, looked up", looked_up),
        ("7 changes", changed),
        ("its visibility record", VISIBILITY),
        ("its stored run", more("with new copies") / many),
        ("the looks for due runs in all logs", due),
        ("its row, read once more", row),
        ("the look for its parts", parts),
        ("its deletion, and the append for it", deleted),
        ("the looks for the next deletion", next),
        ("the trimming of its segments", trimmed),
    ];
    let lines = parts.map(|(name, cost)| format!("{cost:.4} DPU for {name}\n"));
    (parts.iter().map(|(_, cost)| cost).sum(), lines.concat())
}

#[tokio::test]
#[ignore = "requires an ephemeral DSQL cluster selected by TOKEIRA_DSQL_TEST_DATABASE_URL"]
async fn dsql_fast_path_costs() -> Result<()> {
    let url = std::env::var("TOKEIRA_DSQL_TEST_DATABASE_URL")?;
    let config = DsqlPoolConfig::default();
    let pool = PgPool::connect(&url).await?;
    MigrationRunner::embedded()
        .apply(&pool, config.shard_count)
        .await?;
    let node = DsqlStore::from_database_url_for_tests(&url, config).await?;
    let store = DsqlFastPathStore::new(node.connection_director_arc());
    let mut fixture = Fixture::new(store).await?;
    // The sum for many runs is that of one pass only if the store finds the runs whose copies,
    // parts and deletion are measured.
    let until = small_time(RUNS - 1)?;
    let due = fixture.store.runs_to_delete(LOG, until, 200).await?;
    let found: Vec<_> = due.iter().map(|row| (row.run, row.parts.len())).collect();
    let measured = fixture.finished[..RUNS].iter().map(|run| (run.run, 0));
    assert_eq!(found, measured.collect::<Vec<_>>());

    let both = check_by_keys(&pool, &ANALYZE, &|| fixture.statements()).await?;
    let mut report = String::new();
    let mut within = true;
    for (prices, statistics) in both.iter().zip(["as they were", "renewed"]) {
        writeln!(report, "\nWith the statistics {statistics}:")?;
        for (name, Price { first, again }) in prices {
            writeln!(report, "{first:.4} DPU at first, {again:.4} again: {name}")?;
        }
        for pass in [Pass::Many, Pass::One] {
            let (sum, parts) = one_activity(prices, pass);
            let title = format!("One activity, with a deletion pass of {pass:?}");
            let limit = pass.limit();
            writeln!(
                report,
                "\n{title}:\n{parts}{sum:.3} DPU in all, of {limit} at most"
            )?;
            within &= sum <= limit;
        }
    }
    let times = fixture.times().await?;
    fixture.clean_up().await?;
    write!(report, "\n{times}")?;
    keep(&report)?;
    assert!(within, "{report}");
    Ok(())
}

/// What the statements cost on a live cluster after its statistics were renewed: the first time
/// on a connection, and again. Some were lucky the first time and cost no more than again. Their
/// first price is the one from before the statistics were renewed, if it's higher.
fn known_prices() -> BTreeMap<&'static str, Price> {
    let prices = [
        ("a change", 0.063, 0.049),
        ("no last run", 0.010, 0.001),
        ("with new copies", 6.925, 6.891),
        ("runs due", 0.013, 0.011),
        ("one run due", 0.001, 0.001),
        ("no run due", 0.003, 0.001),
        (COPIES_DUE[0], 0.055, 0.032),
        (COPIES_DUE[1], 0.126, 0.126),
        (COPIES_DUE[2], 0.062, 0.059),
        ("one finished run", 0.005, 0.005),
        ("no parts", 0.010, 0.002),
        ("no part of one run", 0.184, 0.001),
        ("with runs deleted", 1.942, 1.885),
        ("with one run deleted", 0.110, 0.082),
        ("the next deletion", 0.035, 0.019),
        ("with a trim", 1.196, 1.023),
        ("with one workflow trimmed", 0.308, 0.133),
    ];
    let prices = prices.map(|(name, first, again)| (name, Price { first, again }));
    prices.into()
}

#[test]
fn each_batch_of_copies_has_a_price_of_its_own() {
    assert_eq!(batches(RUNS), [8, 32, 15]);
    assert_eq!(batches(RUNS).len(), COPIES_DUE.len());
    assert_eq!(batches(1), [1]);
}

#[test]
fn a_workflow_costs_its_share_of_what_it_shares() {
    let prices = known_prices();
    // The visibility record, and the copy of the run.
    let alike = 0.12 + (6.925 - 0.063) / 55.0;
    // A change that costs less than the least is charged as the least.
    let sent = 0.001 + 7.0 * 0.05;
    let next = 0.035 + 3.0 * 0.019;
    let looks = (0.013 + 3.0 * 0.003 + 0.010 + next) / 55.0;
    let deletion = (0.055 + 0.126 + 0.059 + 1.942) / 55.0;
    let trimmed = (7.0 + 1.0 / 55.0) * (1.196 - 0.063) / 100.0;
    let many = alike + sent + looks + deletion + trimmed;
    let sent = 0.010 + 0.063 + 6.0 * 0.05;
    let looks = 0.001 + 0.003 + 2.0 * 0.001 + 0.184 + next;
    let one = alike + sent + looks + 0.005 + 0.110 + (0.308 - 0.049);
    for (pass, expected) in [(Pass::Many, many), (Pass::One, one)] {
        let (sum, parts) = one_activity(&prices, pass);
        assert!((sum - expected).abs() < 1e-9, "{sum}, not {expected}");
        assert_eq!(parts.lines().count(), 10);
    }
}

// Seven changes make what one costs more count seven times, but a connection pays for a table at
// most once.
#[test]
fn a_workflow_costs_too_much_if_its_changes_do() {
    let sum = |first, again| {
        let mut prices = known_prices();
        let change = prices.get_mut("a change").unwrap();
        change.first += first;
        change.again += again;
        one_activity(&prices, Pass::Many).0
    };
    let limit = Pass::Many.limit();
    assert!(sum(0.0, 0.0) <= limit);
    assert!(sum(0.02, 0.0) <= limit);
    assert!(sum(0.0, 0.02) > limit);
}

// A look that reads what it doesn't need costs as much as one that stores, and does so each time.
#[test]
fn a_workflow_costs_too_much_if_a_look_of_its_deletion_does() {
    let sum = |prices: &_, pass| one_activity(prices, pass).0;
    let looks = [
        (Pass::Many, "runs due"),
        (Pass::Many, "no run due"),
        (Pass::Many, COPIES_DUE[0]),
        (Pass::Many, COPIES_DUE[1]),
        (Pass::Many, COPIES_DUE[2]),
        (Pass::Many, "no parts"),
        (Pass::Many, "the next deletion"),
        (Pass::One, "one run due"),
        (Pass::One, "no run due"),
        (Pass::One, "one finished run"),
        (Pass::One, "no part of one run"),
        (Pass::One, "the next deletion"),
    ];
    for (pass, look) in looks {
        let mut prices = known_prices();
        assert!(sum(&prices, pass) <= pass.limit(), "{pass:?}");
        let (first, again) = (10.0, 10.0);
        prices.insert(look, Price { first, again });
        assert!(sum(&prices, pass) > pass.limit(), "{look}");
    }
}
