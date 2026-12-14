//! The reservoir against a live cluster: the checkout ping and the settler on
//! real DSQL connections, and two processes sharing one ledger table through a
//! `53400` storm.
//!
//! Every test needs `TOKEIRA_DSQL_TEST_ENDPOINT` and `TOKEIRA_DSQL_TEST_REGION`;
//! the storm also needs `TOKEIRA_DSQL_TEST_RATE_LIMITER_TABLE`, a scratch
//! DynamoDB table in that Region keyed by a string `pk`. An unset gate returns
//! without connecting. The ping and settle tests open a few connections and
//! create one scratch table, `tokeira_live_settle`, on the cluster. The storm
//! spends the cluster's connection burst on purpose: run it alone, on a
//! throwaway cluster.
//!
//! The storm's second process is this test binary again, running only
//! [`connection_live_storm_node`], which does nothing unless the storm started
//! it. The two talk over the child's standard input and output, and every time
//! the analysis compares comes from the system clock both processes share.

#![allow(clippy::print_stdout)] // The storm's second node reports to the first over its stdout.
#![allow(clippy::print_stderr)] // A live test reports what it measured.

use std::{
    collections::{BTreeMap, HashSet},
    process::Stdio,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{SystemTime, UNIX_EPOCH},
};

use anyhow::{Context as _, Result, anyhow, bail, ensure};
use async_trait::async_trait;
use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};
use sqlx::PgConnection;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines},
    process::{ChildStdout, Command},
    sync::Semaphore,
    task::JoinSet,
};
use tracing::debug_span;
use uuid::Uuid;

use super::*;
use crate::{
    ConnectionDirector, DbClass,
    dsql::{
        ConnectionFactory, ConnectionFactoryError, DsqlConnectionDirector,
        SQLSTATE_CONNECTION_RATE_EXCEEDED, in_operation,
        ledger::{
            policy::rate::{FIRST_STEP, PAUSE_FIRST_US, RateField},
            store::{DynamoDbLedgerStore, LedgerStore},
        },
    },
    metrics::{DSQL_CONNECTION_PAUSES_TOTAL, DSQL_CONNECTION_PROBES_TOTAL},
};

fn live_cluster() -> Option<(String, String)> {
    Some((
        std::env::var("TOKEIRA_DSQL_TEST_ENDPOINT").ok()?,
        std::env::var("TOKEIRA_DSQL_TEST_REGION").ok()?,
    ))
}

/// Microseconds since the Unix epoch on the system clock, which the storm's
/// two processes share.
fn wall_us() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| {
            i64::try_from(elapsed.as_micros()).unwrap_or(i64::MAX)
        })
}

fn system_time_us(time: SystemTime) -> i64 {
    time.duration_since(UNIX_EPOCH).map_or(0, |elapsed| {
        i64::try_from(elapsed.as_micros()).unwrap_or(i64::MAX)
    })
}

// ---------------------------------------------------------------------------
// The checkout ping and the settler
// ---------------------------------------------------------------------------

/// How long a caller in the settle tests waits before giving up: well after
/// its earlier statements have been answered, and well before the slow one.
const GIVE_UP_AFTER: StdDuration = StdDuration::from_secs(1);

/// How long the slow statement runs. Under [`SETTLE_TIMEOUT`] after the
/// caller gives up, so the settler waits for its reply rather than closing
/// the connection.
const SLOW_FOR: StdDuration = StdDuration::from_secs(3);

/// A live cluster for the ping and settle tests: the production factory, the
/// scratch table, and a statement DSQL takes [`SLOW_FOR`] to answer.
#[derive(Debug)]
struct Settling {
    factory: ConnectionFactory,
    slow: Slow,
}

impl Settling {
    async fn open() -> Result<Option<Self>> {
        let Some((endpoint, region)) = live_cluster() else {
            return Ok(None);
        };
        let factory = ConnectionFactory::new(&endpoint, &region)?;
        let mut setup = factory.create_connection().await?;
        create_scratch_table(&mut setup).await?;
        let slow = slow_statement(&mut setup).await?;
        setup.close().await?;
        Ok(Some(Self { factory, slow }))
    }

    /// A director over a reservoir holding one new connection and nothing
    /// else: no refiller, so the connection held at the end is the one held
    /// at the start, or none. Returns the connection's id.
    async fn director_holding_one(&self) -> Result<(Arc<DsqlConnectionDirector>, u64)> {
        let reservoir = Reservoir::idle_for_tests(ReservoirConfig::default());
        reservoir.add_ready_for_tests(self.factory.create_connection().await?);
        let id = reservoir.shared.next_id.load(Ordering::Relaxed) - 1;
        Ok((Arc::new(DsqlConnectionDirector::start(reservoir)?), id))
    }
}

/// Create the scratch table, retrying the optimistic-concurrency conflicts
/// (SQLSTATE `40001`) a new cluster can answer DDL with.
async fn create_scratch_table(connection: &mut PgConnection) -> Result<()> {
    let mut attempts = 0;
    loop {
        match sqlx::raw_sql("CREATE TABLE IF NOT EXISTS tokeira_live_settle (id UUID PRIMARY KEY)")
            .execute(&mut *connection)
            .await
        {
            Ok(_) => return Ok(()),
            Err(error)
                if attempts < 10
                    && error
                        .as_database_error()
                        .and_then(|error| error.code())
                        .as_deref()
                        == Some("40001") =>
            {
                attempts += 1;
            }
            Err(error) => return Err(error).context("creating the scratch table"),
        }
    }
}

/// A statement DSQL takes a while to answer. Its text is static and its
/// length a bound value, so the tests need no dynamic SQL, and it goes as a
/// prepared statement, as the engine's own statements do.
#[derive(Debug, Clone, Copy)]
enum Slow {
    /// `pg_sleep` for this many seconds.
    Sleep(f64),
    /// A count over a series of this many rows.
    Count(i64),
}

impl Slow {
    async fn run(self, connection: &mut PgConnection) -> sqlx::Result<()> {
        match self {
            Self::Sleep(seconds) => {
                sqlx::query("SELECT pg_sleep($1)")
                    .bind(seconds)
                    .execute(connection)
                    .await?
            }
            Self::Count(rows) => {
                sqlx::query("SELECT count(*) FROM generate_series(1, $1)")
                    .bind(rows)
                    .execute(connection)
                    .await?
            }
        };
        Ok(())
    }
}

/// A statement DSQL answers after about [`SLOW_FOR`]: `pg_sleep` where DSQL
/// has it, and otherwise a count over a series sized from a timed one.
async fn slow_statement(connection: &mut PgConnection) -> Result<Slow> {
    if Slow::Sleep(0.0).run(&mut *connection).await.is_ok() {
        eprintln!("settle: the slow statement is pg_sleep");
        return Ok(Slow::Sleep(SLOW_FOR.as_secs_f64()));
    }
    const TIMED_ROWS: i64 = 1_000_000;
    let began = Instant::now();
    Slow::Count(TIMED_ROWS)
        .run(&mut *connection)
        .await
        .context("DSQL has neither pg_sleep nor generate_series for a slow statement")?;
    let per_row = began.elapsed().as_secs_f64() / TIMED_ROWS as f64;
    let rows = (SLOW_FOR.as_secs_f64() / per_row) as i64;
    eprintln!("settle: the slow statement counts {rows} rows of a series");
    Ok(Slow::Count(rows))
}

/// Check out the reservoir's connection once it is settled, give it back, and
/// return when it was handed out.
///
/// A caller that gives up drops its permit before its operation marks the
/// connection unsettled, so the connection may be back in the ready stack,
/// marked, before anything settles it. Checkout sends a marked connection to
/// the settler and waits up to [`CHECKOUT_WAIT`] for it; a settle that takes
/// longer leaves that checkout empty-handed, and the next one waits on.
async fn settled_within(reservoir: &Reservoir, within: StdDuration) -> Result<Instant> {
    let settled = async {
        loop {
            match reservoir.checkout().await {
                Ok(entry) => {
                    let at = Instant::now();
                    reservoir.return_path().give_back(entry, None);
                    return Ok(at);
                }
                Err(ReservoirError::Empty) => {}
                Err(ReservoirError::Closed) => bail!("the reservoir closed"),
            }
        }
    };
    tokio::time::timeout(within, settled)
        .await
        .map_err(|_| anyhow!("no settled connection within {within:?}"))?
}

fn ready_ids(reservoir: &Reservoir) -> HashSet<u64> {
    reservoir
        .shared
        .ready
        .idle_times(Instant::now())
        .into_iter()
        .map(|(_, id)| id)
        .collect()
}

/// Whether the scratch row is visible to a new operation's connection. The
/// abandoned transaction wrote it; were that transaction still open on the
/// connection, the row would be visible there.
async fn row_visible(director: &DsqlConnectionDirector, row: Uuid) -> Result<bool> {
    in_operation(debug_span!("dsql.live_settle_check"), async {
        let mut permit = ConnectionDirector::acquire(director, DbClass::Control).await?;
        let (count,): (i64,) =
            sqlx::query_as("SELECT count(*) FROM tokeira_live_settle WHERE id = $1")
                .bind(row)
                .fetch_one(permit.connection()?)
                .await?;
        anyhow::Ok(count > 0)
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn connection_live_an_idle_connection_is_pinged_at_checkout() -> Result<()> {
    let Some((endpoint, region)) = live_cluster() else {
        return Ok(());
    };
    let factory = ConnectionFactory::new(&endpoint, &region)?;
    let reservoir = Reservoir::idle_for_tests(ReservoirConfig::default());

    // Idle for less than the ping threshold: handed out without a ping.
    reservoir.add_ready_for_tests(factory.create_connection().await?);
    let began = Instant::now();
    let fresh = reservoir.checkout().await?;
    assert!(
        fresh.last_used <= began,
        "a connection idle under a second was pinged"
    );
    let handed_fresh = began.elapsed();
    reservoir.return_path().give_back(fresh, None);

    // Idle past it: pinged first. Only an answered ping moves `last_used` to
    // the checkout.
    reservoir.add_aged_for_tests(
        factory.create_connection().await?,
        StdDuration::ZERO,
        CHECKOUT_PING_IDLE * 3,
    );
    let began = Instant::now();
    let mut idle = reservoir.checkout().await?;
    let pinged = began.elapsed();
    assert!(
        idle.last_used > began,
        "a connection idle past the threshold was not pinged"
    );
    sqlx::raw_sql("SELECT 1")
        .execute(&mut idle.connection)
        .await?;
    reservoir.return_path().give_back(idle, None);
    assert_eq!(reservoir.live_count(), 2);

    // A connection the cluster has ended: the ping finds it, and checkout
    // hands out the next one instead. DSQL may not let one session end
    // another; then the closed case rests on the fake server's tests.
    let mut killer = factory.create_connection().await?;
    let mut doomed = factory.create_connection().await?;
    let pid: Result<(i32,), _> = sqlx::query_as("SELECT pg_backend_pid()")
        .fetch_one(&mut doomed)
        .await;
    reservoir.add_aged_for_tests(doomed, StdDuration::ZERO, CHECKOUT_PING_IDLE * 3);
    // The two-argument form waits up to five seconds for the session to end,
    // so the checkout below cannot race the termination.
    let ended = match pid {
        Ok((pid,)) => sqlx::query_as::<_, (bool,)>("SELECT pg_terminate_backend($1, 5000)")
            .bind(pid)
            .fetch_one(&mut killer)
            .await
            .map(|(ended,)| ended)
            .map_err(|error| error.to_string()),
        Err(error) => Err(error.to_string()),
    };
    match ended {
        Ok(true) => {
            let next = reservoir.checkout().await?;
            assert_eq!(
                reservoir.live_count(),
                2,
                "the ended connection was not retired at checkout"
            );
            reservoir.return_path().give_back(next, None);
            eprintln!("ping: a connection the cluster ended was retired at checkout");
        }
        Ok(false) | Err(_) => {
            eprintln!(
                "ping: DSQL did not end the session on request, so the closed case rests on the \
                 fake server ({ended:?})"
            );
        }
    }
    killer.close().await?;
    eprintln!("ping: handed out fresh in {handed_fresh:?}; pinged and handed out in {pinged:?}");
    reservoir.begin_shutdown();
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn connection_live_a_caller_dropped_mid_statement_costs_no_connection() -> Result<()> {
    let Some(live) = Settling::open().await? else {
        return Ok(());
    };
    let (director, id) = live.director_holding_one().await?;
    let row = Uuid::new_v4();
    let began = Instant::now();
    let operation = in_operation(debug_span!("dsql.live_settle"), {
        let director = Arc::clone(&director);
        let slow = live.slow;
        async move {
            let mut permit = ConnectionDirector::acquire(&*director, DbClass::Control).await?;
            let mut transaction = permit.begin().await?;
            sqlx::query("INSERT INTO tokeira_live_settle (id) VALUES ($1)")
                .bind(row)
                .execute(&mut *transaction)
                .await?;
            slow.run(&mut transaction).await?;
            transaction.commit().await?;
            anyhow::Ok(())
        }
    });
    // The caller gives up while DSQL is still running the slow statement.
    ensure!(
        tokio::time::timeout(GIVE_UP_AFTER, operation)
            .await
            .is_err(),
        "the slow statement finished before the caller gave up"
    );

    // The settler reads the reply still owed, rolls back, and returns the
    // connection: the same one, after the slow statement's answer.
    let reservoir = director.reservoir_for_tests();
    let returned = settled_within(reservoir, SLOW_FOR + SETTLE_TIMEOUT).await?;
    let settled_after = returned.duration_since(began);
    assert!(
        settled_after >= SLOW_FOR - StdDuration::from_millis(500),
        "the connection came back after {settled_after:?}, before the slow statement could \
         have answered"
    );
    assert_eq!(ready_ids(reservoir), HashSet::from([id]));
    assert_eq!(reservoir.live_count(), 1);
    assert!(
        !row_visible(&director, row).await?,
        "the transaction was left open"
    );
    assert_eq!(ready_ids(reservoir), HashSet::from([id]));
    eprintln!("settle mid-statement: back in service {settled_after:?} after the caller began");
    reservoir.begin_shutdown();
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn connection_live_a_caller_dropped_mid_transaction_costs_no_connection() -> Result<()> {
    let Some(live) = Settling::open().await? else {
        return Ok(());
    };
    let (director, id) = live.director_holding_one().await?;
    let row = Uuid::new_v4();
    let operation = in_operation(debug_span!("dsql.live_settle"), {
        let director = Arc::clone(&director);
        async move {
            let mut permit = ConnectionDirector::acquire(&*director, DbClass::Control).await?;
            let mut transaction = permit.begin().await?;
            sqlx::query("INSERT INTO tokeira_live_settle (id) VALUES ($1)")
                .bind(row)
                .execute(&mut *transaction)
                .await?;
            // Every reply is in; the transaction is open on the server.
            std::future::pending::<()>().await;
            transaction.commit().await?;
            anyhow::Ok(())
        }
    });
    ensure!(
        tokio::time::timeout(GIVE_UP_AFTER, operation)
            .await
            .is_err(),
        "an operation that never finishes finished"
    );
    let gave_up = Instant::now();

    let reservoir = director.reservoir_for_tests();
    let returned = settled_within(reservoir, SETTLE_TIMEOUT + CHECKOUT_WAIT).await?;
    assert_eq!(ready_ids(reservoir), HashSet::from([id]));
    assert_eq!(reservoir.live_count(), 1);
    assert!(
        !row_visible(&director, row).await?,
        "the transaction was left open"
    );
    eprintln!(
        "settle mid-transaction: back in service {:?} after the caller gave up",
        returned.duration_since(gave_up)
    );
    reservoir.begin_shutdown();
    Ok(())
}

// ---------------------------------------------------------------------------
// Two processes through a storm
// ---------------------------------------------------------------------------

/// Marks the storm's second process.
const STORM_NODE: &str = "TOKEIRA_LIVE_STORM_NODE";
/// Each node's most connections: together a refill DSQL's rate takes
/// seconds to pay for.
const NODE_MOST: usize = 100;
/// The unbooked connects in flight at once: enough to spend DSQL's burst in
/// about a second.
const STORM_IN_FLIGHT: usize = 400;
/// How long the storm goes on once the nodes begin to refill, so their
/// connects meet an empty bucket.
const STORM_AFTER_REFILL: StdDuration = StdDuration::from_secs(3);
/// How long the storm goes on without a refusal before the test gives up on
/// spending the burst.
const STORM_LONGEST: StdDuration = StdDuration::from_secs(60);
const FILL_WITHIN: StdDuration = StdDuration::from_secs(120);
/// Long enough for a pause doubled to its longest and a refill after it.
const EPISODE_WITHIN: StdDuration = StdDuration::from_secs(240);
/// A connect booked before the pause began may start this long after it: a
/// refill books at most 100 ms ahead, and the rest is scheduling.
const BOOKED_BEFORE_US: i64 = 300_000;
/// Slack on the pauses, for the two processes' scheduling.
const SLACK_US: i64 = 50_000;

fn storm_gates() -> Option<(String, String, String)> {
    let (endpoint, region) = live_cluster()?;
    Some((
        endpoint,
        region,
        std::env::var("TOKEIRA_DSQL_TEST_RATE_LIMITER_TABLE").ok()?,
    ))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Outcome {
    Connected,
    /// Refused for the cluster's connection rate.
    Rate,
    /// Any other failure.
    Failed,
}

impl Outcome {
    fn of(result: &Result<PgConnection, ConnectionFactoryError>) -> Self {
        match result {
            Ok(_) => Self::Connected,
            Err(ConnectionFactoryError::Refused {
                sqlstate: SQLSTATE_CONNECTION_RATE_EXCEEDED,
                ..
            }) => Self::Rate,
            Err(_) => Self::Failed,
        }
    }

    fn word(self) -> &'static str {
        match self {
            Self::Connected => "connected",
            Self::Rate => "rate",
            Self::Failed => "failed",
        }
    }

    fn parse(word: &str) -> Result<Self> {
        match word {
            "connected" => Ok(Self::Connected),
            "rate" => Ok(Self::Rate),
            "failed" => Ok(Self::Failed),
            other => bail!("unknown connect outcome {other}"),
        }
    }
}

/// One connect a node's reservoir made.
#[derive(Clone, Copy, Debug)]
struct Connect {
    node: u8,
    started_us: i64,
    ended_us: i64,
    outcome: Outcome,
}

/// The production factory, logging every connect with its wall-clock times.
#[derive(Debug)]
struct Logged {
    inner: ConnectionFactory,
    node: u8,
    connects: Mutex<Vec<Connect>>,
}

#[async_trait]
impl PhysicalConnectionFactory for Logged {
    async fn create_connection(&self) -> Result<PgConnection, ConnectionFactoryError> {
        let started_us = wall_us();
        let result = self.inner.create_connection().await;
        let connect = Connect {
            node: self.node,
            started_us,
            ended_us: wall_us(),
            outcome: Outcome::of(&result),
        };
        self.connects
            .lock()
            .expect("the log is never poisoned")
            .push(connect);
        result
    }
}

/// What one node saw of the storm.
#[derive(Debug, Default)]
struct NodeReport {
    connects: Vec<Connect>,
    /// Each distinct pause end its view showed.
    pauses_seen: Vec<i64>,
    /// Probes by outcome, and pauses begun, from the node's own metrics.
    probes: BTreeMap<String, u64>,
    pauses_begun: u64,
    /// The connections held once the episode ended.
    held_after: usize,
}

/// One storm node: a reservoir booking from the shared table, its logged
/// connects, and the pauses its ledger view showed.
struct Node {
    reservoir: Reservoir,
    factory: Arc<Logged>,
    pauses_seen: Arc<Mutex<Vec<i64>>>,
    snapshotter: Snapshotter,
}

impl Node {
    async fn start(node: u8, endpoint: &str, region: &str, table: &str) -> Result<Self> {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        recorder
            .install()
            .map_err(|error| anyhow!("installing the metrics recorder: {error}"))?;
        let factory = Arc::new(Logged {
            inner: ConnectionFactory::new(endpoint, region)?,
            node,
            connects: Mutex::new(Vec::new()),
        });
        let config = aws_config::defaults(aws_config::BehaviorVersion::latest())
            .region(aws_config::Region::new(region.to_owned()))
            .load()
            .await;
        let reservoir = Reservoir::start_in_fleet_for_tests(
            ReservoirConfig::default(),
            Arc::clone(&factory) as Arc<dyn PhysicalConnectionFactory>,
            NODE_MOST,
            aws_sdk_dynamodb::Client::new(&config),
            table,
            endpoint,
            region,
        )
        .await?;
        let mut view = reservoir
            .ledger
            .as_ref()
            .expect("a fleet reservoir books from a ledger")
            .view();
        let pauses_seen = Arc::new(Mutex::new(Vec::new()));
        tokio::spawn({
            let pauses_seen = Arc::clone(&pauses_seen);
            async move {
                loop {
                    let paused = view.borrow_and_update().paused_until;
                    if let Some(until) = paused {
                        let until = system_time_us(until);
                        let mut seen = pauses_seen.lock().expect("never poisoned");
                        if seen.last() != Some(&until) {
                            seen.push(until);
                        }
                    }
                    if view.changed().await.is_err() {
                        return;
                    }
                }
            }
        });
        Ok(Self {
            reservoir,
            factory,
            pauses_seen,
            snapshotter,
        })
    }

    fn report(&self, held_after: usize) -> NodeReport {
        let mut probes = BTreeMap::new();
        let mut pauses_begun = 0;
        for (key, _, _, value) in self.snapshotter.snapshot().into_vec() {
            let DebugValue::Counter(count) = value else {
                continue;
            };
            let key = key.key();
            if key.name() == DSQL_CONNECTION_PROBES_TOTAL {
                let outcome = key
                    .labels()
                    .find(|label| label.key() == "outcome")
                    .map_or("unlabelled", |label| label.value());
                *probes.entry(outcome.to_owned()).or_default() += count;
            } else if key.name() == DSQL_CONNECTION_PAUSES_TOTAL {
                pauses_begun += count;
            }
        }
        NodeReport {
            connects: self
                .factory
                .connects
                .lock()
                .expect("never poisoned")
                .clone(),
            pauses_seen: self.pauses_seen.lock().expect("never poisoned").clone(),
            probes,
            pauses_begun,
            held_after,
        }
    }
}

/// The report as lines on standard output, for the first node to read.
fn print_report(report: &NodeReport) {
    for connect in &report.connects {
        println!(
            "storm-node connect {} {} {}",
            connect.started_us,
            connect.ended_us,
            connect.outcome.word()
        );
    }
    for until in &report.pauses_seen {
        println!("storm-node paused {until}");
    }
    for (outcome, count) in &report.probes {
        println!("storm-node probes {outcome} {count}");
    }
    println!("storm-node pauses-begun {}", report.pauses_begun);
    println!("storm-node held {}", report.held_after);
    println!("storm-node end");
}

async fn read_report(lines: &mut Lines<BufReader<ChildStdout>>, node: u8) -> Result<NodeReport> {
    let mut report = NodeReport::default();
    loop {
        let line = lines
            .next_line()
            .await?
            .context("the second node ended before its report")?;
        let Some(fields) = line.strip_prefix("storm-node ") else {
            continue;
        };
        let fields: Vec<&str> = fields.split_whitespace().collect();
        match fields.as_slice() {
            ["connect", started, ended, outcome] => report.connects.push(Connect {
                node,
                started_us: started.parse()?,
                ended_us: ended.parse()?,
                outcome: Outcome::parse(outcome)?,
            }),
            ["paused", until] => report.pauses_seen.push(until.parse()?),
            ["probes", outcome, count] => {
                report.probes.insert((*outcome).to_owned(), count.parse()?);
            }
            ["pauses-begun", count] => report.pauses_begun = count.parse()?,
            ["held", held] => report.held_after = held.parse()?,
            ["end"] => return Ok(report),
            _ => {}
        }
    }
}

/// Read lines until one from the second node says `word`.
async fn expect_line(lines: &mut Lines<BufReader<ChildStdout>>, word: &str) -> Result<String> {
    loop {
        let line = lines
            .next_line()
            .await?
            .with_context(|| format!("the second node ended before saying {word}"))?;
        if let Some(rest) = line.strip_prefix("storm-node ")
            && let Some(rest) = rest.strip_prefix(word)
        {
            return Ok(rest.trim().to_owned());
        }
    }
}

/// The storm's second node. Started only by the storm test, as this test
/// binary run again with [`STORM_NODE`] set; in any other run it returns at
/// once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn connection_live_storm_node() -> Result<()> {
    if std::env::var(STORM_NODE).is_err() {
        return Ok(());
    }
    let (endpoint, region, table) =
        storm_gates().context("the storm node needs the storm test's gates")?;
    let node = Node::start(2, &endpoint, &region, &table).await?;
    let held = node
        .reservoir
        .filled_for_tests(FILL_WITHIN)
        .await
        .map_err(|held| anyhow!("the second node held only {held} connections"))?;
    println!("storm-node filled {held}");
    let mut commands = BufReader::new(tokio::io::stdin()).lines();
    while let Some(command) = commands.next_line().await? {
        match command.as_str() {
            "refill" => {
                let retired = node.reservoir.retire_ready_for_tests(0);
                println!("storm-node refilling {retired}");
            }
            "report" => {
                let held = match node.reservoir.filled_for_tests(EPISODE_WITHIN).await {
                    Ok(held) | Err(held) => held,
                };
                print_report(&node.report(held));
                break;
            }
            _ => {}
        }
    }
    node.reservoir.shutdown().await
}

/// What the rate item held at one read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Sample {
    read_us: i64,
    pause_until: i64,
    probe_node: i64,
    step: i64,
    arrival: i64,
    level: i64,
}

/// Read the rate item back to back until `stop`, keeping each read that
/// differs from the one before in a field the analysis looks at.
async fn sample_rate_item(store: DynamoDbLedgerStore, stop: Arc<AtomicBool>) -> Vec<Sample> {
    let mut samples: Vec<Sample> = Vec::new();
    while !stop.load(Ordering::Acquire) {
        let Ok(item) = store.read_rate().await else {
            continue;
        };
        let sample = Sample {
            read_us: wall_us(),
            pause_until: item.get(RateField::PauseUntil),
            probe_node: item.get(RateField::ProbeNode),
            step: item.get(RateField::Step),
            arrival: item.get(RateField::Arrival),
            level: item.get(RateField::Level),
        };
        let changed = samples.last().is_none_or(|last| {
            (last.pause_until, last.probe_node, last.step, last.level)
                != (
                    sample.pause_until,
                    sample.probe_node,
                    sample.step,
                    sample.level,
                )
        });
        if changed {
            samples.push(sample);
        }
    }
    samples
}

/// Connect and close as fast as the cluster answers, with `in_flight`
/// outstanding, outside every ledger: another client spending the cluster's
/// rate. Sends on `first_refusal` at the first `53400`, and stops `after` that,
/// or after [`STORM_LONGEST`] without one.
async fn storm(
    factory: Arc<ConnectionFactory>,
    in_flight: usize,
    after: StdDuration,
    first_refusal: tokio::sync::oneshot::Sender<()>,
) -> BTreeMap<&'static str, usize> {
    let permits = Arc::new(Semaphore::new(in_flight));
    let refused_at = Arc::new(Mutex::new(None::<Instant>));
    let mut first_refusal = Some(first_refusal);
    let mut connects = JoinSet::new();
    let mut tally = BTreeMap::new();
    let began = Instant::now();
    loop {
        let ended = match *refused_at.lock().expect("never poisoned") {
            Some(at) => at.elapsed() >= after,
            None => began.elapsed() >= STORM_LONGEST,
        };
        if ended {
            break;
        }
        while let Some(done) = connects.try_join_next() {
            let outcome: Outcome = done.expect("a connect task never panics");
            *tally.entry(outcome.word()).or_default() += 1;
            if outcome == Outcome::Rate
                && let Some(sender) = first_refusal.take()
            {
                *refused_at.lock().expect("never poisoned") = Some(Instant::now());
                let _ = sender.send(());
            }
        }
        let permit = Arc::clone(&permits)
            .acquire_owned()
            .await
            .expect("the semaphore is never closed");
        let factory = Arc::clone(&factory);
        connects.spawn(async move {
            let result = factory.create_connection().await;
            drop(permit);
            Outcome::of(&result)
        });
    }
    while let Some(done) = connects.join_next().await {
        *tally
            .entry(done.expect("a connect task never panics").word())
            .or_default() += 1;
    }
    tally
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn connection_live_two_nodes_pause_on_a_rate_refusal_and_one_probe_reopens_the_burst()
-> Result<()> {
    let Some((endpoint, region, table)) = storm_gates() else {
        return Ok(());
    };
    let node = Node::start(1, &endpoint, &region, &table).await?;
    node.reservoir
        .filled_for_tests(FILL_WITHIN)
        .await
        .map_err(|held| anyhow!("the first node held only {held} connections"))?;

    // The second node: this binary again, running only its node test.
    let name = format!(
        "{}::connection_live_storm_node",
        module_path!()
            .split_once("::")
            .map_or(module_path!(), |(_, path)| path)
    );
    let mut child = Command::new(std::env::current_exe()?)
        .args([name.as_str(), "--exact", "--nocapture"])
        .env(STORM_NODE, "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()?;
    let mut to_child = child.stdin.take().context("the child's stdin")?;
    let mut from_child = BufReader::new(child.stdout.take().context("the child's stdout")?).lines();
    expect_line(&mut from_child, "filled").await?;

    let config = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .region(aws_config::Region::new(region.clone()))
        .load()
        .await;
    let stop = Arc::new(AtomicBool::new(false));
    let sampler = tokio::spawn(sample_rate_item(
        DynamoDbLedgerStore::new(aws_sdk_dynamodb::Client::new(&config), &table, &endpoint),
        Arc::clone(&stop),
    ));

    // Another client spends the cluster's burst. Once DSQL refuses it, both
    // nodes lose every ready connection and refill into the empty bucket.
    let (refused, first_refusal) = tokio::sync::oneshot::channel();
    let storm = tokio::spawn(storm(
        Arc::new(ConnectionFactory::new(&endpoint, &region)?),
        STORM_IN_FLIGHT,
        STORM_AFTER_REFILL,
        refused,
    ));
    first_refusal
        .await
        .context("the storm ended without a 53400")?;
    to_child.write_all(b"refill\n").await?;
    to_child.flush().await?;
    node.reservoir.retire_ready_for_tests(0);
    expect_line(&mut from_child, "refilling").await?;
    let storm = storm.await?;

    // Both refill through the pause.
    let held = match node.reservoir.filled_for_tests(EPISODE_WITHIN).await {
        Ok(held) | Err(held) => held,
    };
    let first = node.report(held);
    to_child.write_all(b"report\n").await?;
    to_child.flush().await?;
    let second = read_report(&mut from_child, 2).await?;
    ensure!(child.wait().await?.success(), "the second node failed");
    stop.store(true, Ordering::Release);
    let samples = sampler.await?;
    node.reservoir.shutdown().await?;

    eprintln!("storm: the other client's connects {storm:?}");
    for report in [&first, &second] {
        let mut outcomes = BTreeMap::<&str, usize>::new();
        for connect in &report.connects {
            *outcomes.entry(connect.outcome.word()).or_default() += 1;
        }
        eprintln!(
            "storm: a node connected {outcomes:?}, saw {} pauses, began {}, probed {:?}, \
             holds {} after",
            report.pauses_seen.len(),
            report.pauses_begun,
            report.probes,
            report.held_after
        );
    }
    for sample in &samples {
        eprintln!(
            "storm: rate item at +{} ms: pause until +{} ms, probe node {}, step {}, \
             level {}",
            (sample.read_us - samples[0].read_us) / 1_000,
            if sample.pause_until == 0 {
                0
            } else {
                (sample.pause_until - samples[0].read_us) / 1_000
            },
            if sample.probe_node == 0 { 0 } else { 1 },
            sample.step,
            sample.level
        );
    }

    // A refusal reached the ledger, and both nodes paused.
    ensure!(
        first.pauses_begun + second.pauses_begun >= 1,
        "no node recorded a refusal"
    );
    ensure!(!first.pauses_seen.is_empty(), "the first node never paused");
    ensure!(
        !second.pauses_seen.is_empty(),
        "the second node never paused"
    );

    // The first pause began at its end less the first pause's length.
    let paused = samples
        .iter()
        .find(|sample| sample.pause_until != 0)
        .context("the rate item never held a pause")?;
    let pause_began_us = paused.pause_until - PAUSE_FIRST_US;

    // After the connects booked before the pause, only probes connect, one
    // at a time, until one connects.
    let mut connects: Vec<Connect> = first
        .connects
        .iter()
        .chain(&second.connects)
        .copied()
        .filter(|connect| connect.started_us >= pause_began_us + BOOKED_BEFORE_US)
        .collect();
    connects.sort_by_key(|connect| connect.started_us);
    let probes: Vec<Connect> = connects
        .iter()
        .scan(false, |connected, connect| {
            if *connected {
                return None;
            }
            *connected = connect.outcome == Outcome::Connected;
            Some(*connect)
        })
        .collect();
    let probe = *probes.last().context("no connect after the pause")?;
    ensure!(
        probe.outcome == Outcome::Connected,
        "no probe connected: {probes:?}"
    );
    ensure!(
        probes[0].started_us >= pause_began_us + PAUSE_FIRST_US - SLACK_US,
        "the first probe started {} ms into a {} ms pause",
        (probes[0].started_us - pause_began_us) / 1_000,
        PAUSE_FIRST_US / 1_000
    );
    for (index, pair) in probes.windows(2).enumerate() {
        let (before, after) = (pair[0], pair[1]);
        ensure!(
            after.started_us >= before.ended_us,
            "probes {index} and {} overlapped: {before:?} {after:?}",
            index + 1
        );
        if before.outcome == Outcome::Rate {
            // A refused probe doubles the next pause.
            let pause_us = PAUSE_FIRST_US << (index + 1).min(5);
            ensure!(
                after.started_us - before.ended_us >= pause_us.min(30_000_000) - SLACK_US,
                "probe {} came {} ms after a refused probe, not after a {} ms pause",
                index + 1,
                (after.started_us - before.ended_us) / 1_000,
                pause_us / 1_000
            );
        }
    }
    let connected_probes = first.probes.get("connected").copied().unwrap_or(0)
        + second.probes.get("connected").copied().unwrap_or(0);
    ensure!(connected_probes >= 1, "no probe was counted as connected");

    // The probe that connected emptied the bucket and opened the first step;
    // the burst then grows a step at a time until the next pause, if any.
    let after_probe: Vec<&Sample> = samples
        .iter()
        .skip_while(|sample| sample.read_us < probe.ended_us || sample.pause_until != 0)
        .take_while(|sample| sample.pause_until == 0)
        .collect();
    let reopened = after_probe
        .first()
        .context("no read of the rate item after the probe connected")?;
    ensure!(
        reopened.step == 0,
        "the burst reopened at step {}, not at {FIRST_STEP} connections",
        reopened.step
    );
    ensure!(
        reopened.arrival >= probe.ended_us,
        "the bucket did not start empty after the probe"
    );
    let steps: Vec<i64> = after_probe.iter().map(|sample| sample.step).collect();
    for pair in steps.windows(2) {
        ensure!(
            pair[1] == pair[0] + 1 || pair[1] == 0 || pair[1] == pair[0],
            "the burst jumped from step {} to step {}: {steps:?}",
            pair[0],
            pair[1]
        );
    }
    ensure!(
        steps.iter().any(|step| *step > 0),
        "the burst never grew past its first step: {steps:?}"
    );
    eprintln!(
        "storm: {} probes, taken by nodes {:?}, the last connected; the burst then opened \
         through steps {steps:?}",
        probes.len(),
        probes.iter().map(|probe| probe.node).collect::<Vec<_>>()
    );
    Ok(())
}
