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
        look_plan_tests::{ByKeys, check_by_keys, keep},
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
/// what the prototype measured.
const VISIBILITY: f64 = 0.12;

/// The most that a one-activity workflow may cost in all.
const LIMIT: f64 = 0.8;

const LOG: u8 = 0;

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
    next: u64,
    /// Where the small segments begin.
    small: u64,
    active: Vec<StoreRun>,
    finished: Vec<StoreRun>,
    /// Each run has the parts 0 and 1.
    in_parts: Vec<StoreRun>,
}

impl Fixture {
    async fn new(store: DsqlFastPathStore) -> Result<Self> {
        let owner = Uuid::new_v4();
        store.take_over(LOG, owner).await?;
        let next = store.claim(LOG, owner, b"claim").await? + 1;
        let mut fixture = Self {
            store,
            owner,
            namespace: NamespaceId(Uuid::new_v4()),
            next,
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
            if number % 4 == 0 {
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

    fn trim(&self, first_segment: u64) -> Option<Trim> {
        Some(Trim {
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
            last_run: run.last_run.as_ref().map(|last| last.id),
        };
        let deleted: Vec<_> = self.finished[..RUNS].iter().map(gone).collect();
        let deleted_parts: Vec<_> = self.in_parts[..RUNS].iter().map(gone).collect();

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
        // The segments before the small ones carried this test's rows. They go first.
        let small = self.small + SMALL as u64;
        add(
            "with a trim",
            Append {
                trim: self.trim(small),
                ..self.append(&change)
            },
        )?;
        add(
            "all of the keeper's",
            Append {
                stored: &moved,
                trim: self.trim(small),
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
        add("finished runs", RUNS, bound!(FINISHED_COPIES, finished));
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
        add("segments", 8, bound!(SEGMENTS, log, small, small + 8));
        add(
            "no segment",
            1,
            bound!(SEGMENTS, log, 1_i64 << 60, i64::MAX),
        );
        add(
            "a claim",
            1,
            bound!(
                CLAIM,
                log,
                self.owner,
                i16::try_from(FORMAT)?,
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
                let append = Append {
                    stored: &stored,
                    trim: if runs > 0 { self.trim(self.next) } else { None },
                    ..self.append(&segments)
                };
                let started = Instant::now();
                self.store.append(append).await?;
                times.push(format!("{:.1}", started.elapsed().as_secs_f64() * 1e3));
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
                    last_run: ids.get(&row.run).copied(),
                })
                .collect();
            let segments = segments(self.next, 1, CHANGE);
            let append = Append {
                deleted: &deleted,
                trim: self.trim(self.next),
                ..self.append(&segments)
            };
            self.store.append(append).await?;
            self.next += 1;
        }
    }
}

/// What a one-activity workflow costs at a low rate, where each of its changes is an append of
/// its own and a deletion pass takes many runs at once.
fn one_activity(costs: &BTreeMap<&'static str, f64>) -> (f64, String) {
    let share = |name: &str, of: usize| (costs[name] - costs["a change"]) / of as f64;
    let parts = [
        ("its workflow ID, looked up", costs["no last run"]),
        ("7 changes", 7.0 * costs["a change"].max(LEAST_WRITE)),
        ("its visibility record", VISIBILITY),
        ("its stored run", share("with new copies", RUNS)),
        (
            "the trimming of 7 segments",
            7.0 * share("with a trim", SMALL),
        ),
        ("its deletion", share("with runs deleted", RUNS)),
        (
            "its row, read by the deletion",
            costs["finished runs"] / RUNS as f64,
        ),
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

    let costs = check_by_keys(&pool, &ANALYZE, &|| fixture.statements()).await?;
    let mut report = String::new();
    for (name, cost) in &costs {
        writeln!(report, "{cost:.4} DPU for {name}")?;
    }
    let times = fixture.times().await?;
    let (sum, parts) = one_activity(&costs);
    fixture.clean_up().await?;
    write!(
        report,
        "\n{times}\n{parts}{sum:.3} DPU in all, for one activity\n"
    )?;
    keep(&report)?;
    assert!(sum <= LIMIT, "{report}");
    Ok(())
}

#[test]
fn a_workflow_costs_its_share_of_what_it_shares() {
    let costs = BTreeMap::from([
        ("a change", 0.047),
        ("no last run", 0.001),
        ("with new copies", 0.047 + 0.11 * 55.0),
        ("with a trim", 0.047 + 0.0033 * 100.0),
        ("with runs deleted", 0.047 + 0.03 * 55.0),
        ("finished runs", 0.02 * 55.0),
    ]);
    let (sum, parts) = one_activity(&costs);
    // A change that costs less than the least is charged as the least.
    let expected = 0.001 + 7.0 * 0.05 + 0.12 + 0.11 + 7.0 * 0.0033 + 0.03 + 0.02;
    assert!((sum - expected).abs() < 1e-9, "{sum}, not {expected}");
    assert_eq!(parts.lines().count(), 7);
}
