#![cfg(feature = "dsql-integration")]

//! Measurements of a live cluster that the connection ledger's design rests on.
//!
//! Each test answers one question and prints what it measured:
//!
//! - how large a burst of connects a cluster accepts after being idle;
//! - whether connecting through `53400` refusals costs the cluster's rate, so
//!   that a client which keeps connecting while refused prolongs its refusal;
//! - whether a connect refused with `53300` costs the cluster's rate;
//! - how soon a client sees a connection the cluster has closed, idle and at
//!   the 60-minute connection lifetime;
//! - whether a protocol `Sync`, which is what sqlx's `ping` sends, costs
//!   compute;
//! - how long a conditional DynamoDB update takes, and at what write rate one
//!   item throttles;
//! - the client's memory per open connection, with sqlx's statement cache at
//!   its default of 100 and at a size that holds every statement.
//!
//! The DSQL measurements need `TOKEIRA_DSQL_TEST_ENDPOINT` and
//! `TOKEIRA_DSQL_TEST_REGION`; the DynamoDB one needs
//! `TOKEIRA_DSQL_TEST_RATE_LIMITER_TABLE` and the Region. An unset gate
//! returns without connecting. Every test is ignored by default: each spends
//! the cluster's connection burst or runs for many minutes, so run each one on
//! its own (`--ignored --exact`) against a throwaway cluster, and never two on
//! one cluster at once. They wait on the wall clock on purpose: the time a
//! cluster takes to refill, close or bill is the quantity measured, and there
//! is nothing in the process to synchronize with instead.

#![allow(clippy::print_stderr)] // A live probe reports its measurements.

use std::{
    collections::BTreeMap,
    process::Command,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result};
use aurora_dsql_sqlx_connector::{DsqlConnectOptionsBuilder, Region};
use aws_sdk_dynamodb::{
    config::retry::RetryConfig, error::ProvideErrorMetadata, types::AttributeValue,
};
use sqlx::{
    AssertSqlSafe, Connection, PgConnection,
    postgres::{PgConnectOptions, PgSslMode},
};
use tokeira_storage::dsql::{
    ConnectionFactory, ConnectionFactoryError, SQLSTATE_CONNECTION_RATE_EXCEEDED,
    SQLSTATE_TOO_MANY_CONNECTIONS,
};
use tokio::{sync::Semaphore, task::JoinSet, time::sleep};

fn live_cluster() -> Option<(String, String)> {
    Some((
        std::env::var("TOKEIRA_DSQL_TEST_ENDPOINT").ok()?,
        std::env::var("TOKEIRA_DSQL_TEST_REGION").ok()?,
    ))
}

fn unix_seconds() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0.0, |elapsed| elapsed.as_secs_f64())
}

/// How one connect ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Outcome {
    Connected,
    /// Refused for the cluster's connection rate.
    Rate,
    /// Refused at the cluster's connection limit.
    Count,
    /// Any failure before the cluster answered, or another answer.
    Other,
}

fn classify(result: &Result<PgConnection, ConnectionFactoryError>) -> Outcome {
    match result {
        Ok(_) => Outcome::Connected,
        Err(ConnectionFactoryError::Refused {
            sqlstate: SQLSTATE_CONNECTION_RATE_EXCEEDED,
            ..
        }) => Outcome::Rate,
        Err(ConnectionFactoryError::Refused {
            sqlstate: SQLSTATE_TOO_MANY_CONNECTIONS,
            ..
        }) => Outcome::Count,
        Err(_) => Outcome::Other,
    }
}

/// Connect attempts, each with the time it finished since the tally began.
#[derive(Debug)]
struct Tally {
    began: Instant,
    outcomes: Vec<(Duration, Outcome)>,
    /// The connections kept open, when the caller asked to keep them.
    kept: Vec<PgConnection>,
}

impl Tally {
    fn new() -> Self {
        Self {
            began: Instant::now(),
            outcomes: Vec::new(),
            kept: Vec::new(),
        }
    }

    fn count(&self, outcome: Outcome) -> usize {
        self.outcomes
            .iter()
            .filter(|(_, seen)| *seen == outcome)
            .count()
    }

    fn elapsed(&self) -> Duration {
        self.outcomes
            .iter()
            .map(|(at, _)| *at)
            .max()
            .unwrap_or_default()
    }

    /// Connects made before the first rate refusal, in finishing order.
    fn connected_before_first_refusal(&self) -> usize {
        let mut sorted = self.outcomes.clone();
        sorted.sort();
        sorted
            .iter()
            .take_while(|(_, outcome)| *outcome != Outcome::Rate)
            .filter(|(_, outcome)| *outcome == Outcome::Connected)
            .count()
    }

    /// Connects made in each whole second since the tally began.
    fn connected_per_second(&self) -> Vec<usize> {
        let mut seconds = BTreeMap::<u64, usize>::new();
        for (at, outcome) in &self.outcomes {
            if *outcome == Outcome::Connected {
                *seconds.entry(at.as_secs()).or_default() += 1;
            }
        }
        let last = seconds.keys().next_back().copied().unwrap_or(0);
        (0..=last)
            .map(|second| seconds.get(&second).copied().unwrap_or(0))
            .collect()
    }

    fn summary(&self) -> String {
        format!(
            "{} attempts in {:?}: {} connected, {} refused for the rate, {} refused at the limit, \
             {} other",
            self.outcomes.len(),
            self.elapsed(),
            self.count(Outcome::Connected),
            self.count(Outcome::Rate),
            self.count(Outcome::Count),
            self.count(Outcome::Other),
        )
    }
}

/// Fire `attempts` connects with at most `in_flight` outstanding, as fast as
/// the cluster answers. Each connection made is closed at once unless `keep`.
async fn storm(
    factory: &Arc<ConnectionFactory>,
    attempts: usize,
    in_flight: usize,
    keep: bool,
) -> Tally {
    let mut tally = Tally::new();
    let permits = Arc::new(Semaphore::new(in_flight));
    let mut connects = JoinSet::new();
    for _ in 0..attempts {
        let permit = Arc::clone(&permits)
            .acquire_owned()
            .await
            .expect("the semaphore is never closed");
        let factory = Arc::clone(factory);
        let began = tally.began;
        connects.spawn(async move {
            let result = factory.create_connection().await;
            drop(permit);
            (began.elapsed(), classify(&result), result.ok())
        });
    }
    while let Some(connect) = connects.join_next().await {
        let (at, outcome, connection) = connect.expect("a connect task never panics");
        tally.outcomes.push((at, outcome));
        if keep && let Some(connection) = connection {
            tally.kept.push(connection);
        }
    }
    tally
}

/// Fire connects at `per_second` for `length`, without waiting for answers
/// beyond `in_flight` outstanding. Each connection made is closed at once.
async fn paced(
    factory: &Arc<ConnectionFactory>,
    per_second: f64,
    length: Duration,
    in_flight: usize,
) -> Tally {
    let mut tally = Tally::new();
    let permits = Arc::new(Semaphore::new(in_flight));
    let mut ticks = tokio::time::interval(Duration::from_secs_f64(1.0 / per_second));
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Burst);
    let mut connects = JoinSet::new();
    while tally.began.elapsed() < length {
        ticks.tick().await;
        let Ok(permit) = Arc::clone(&permits).try_acquire_owned() else {
            continue;
        };
        let factory = Arc::clone(factory);
        let began = tally.began;
        connects.spawn(async move {
            let result = factory.create_connection().await;
            drop(permit);
            (began.elapsed(), classify(&result))
        });
    }
    while let Some(connect) = connects.join_next().await {
        tally
            .outcomes
            .push(connect.expect("a connect task never panics"));
    }
    tally
}

/// One connect, closed, so the shared credential cache is warm before timing.
async fn warm(factory: &ConnectionFactory) -> Result<()> {
    let connection = factory.create_connection().await?;
    connection.close().await?;
    Ok(())
}

/// A ping with a deadline: how long it took, and whether it succeeded.
async fn timed_ping(connection: &mut PgConnection) -> (Duration, Result<(), String>) {
    let began = Instant::now();
    let result = match tokio::time::timeout(Duration::from_secs(10), connection.ping()).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => Err(error.to_string()),
        Err(_) => Err("no answer within 10 s".to_owned()),
    };
    (began.elapsed(), result)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "spends a throwaway cluster's connection burst"]
async fn measure_the_burst_an_idle_cluster_accepts() -> Result<()> {
    let Some((endpoint, region)) = live_cluster() else {
        return Ok(());
    };
    let factory = Arc::new(ConnectionFactory::new(&endpoint, &region)?);
    warm(&factory).await?;

    let burst = storm(&factory, 1_500, 400, false).await;
    eprintln!(
        "idle burst: {}; {} connected before the first rate refusal, first refusal after {:?}; \
         connected per second {:?}",
        burst.summary(),
        burst.connected_before_first_refusal(),
        burst
            .outcomes
            .iter()
            .filter(|(_, outcome)| *outcome == Outcome::Rate)
            .map(|(at, _)| *at)
            .min(),
        burst.connected_per_second(),
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "spends a throwaway cluster's connection burst three times"]
async fn measure_whether_connecting_through_rate_refusals_prolongs_them() -> Result<()> {
    let Some((endpoint, region)) = live_cluster() else {
        return Ok(());
    };
    let factory = Arc::new(ConnectionFactory::new(&endpoint, &region)?);
    warm(&factory).await?;

    // Control: empty the bucket, stay quiet for five seconds, then storm. The
    // storm finds what five seconds refilled.
    let drained = storm(&factory, 1_500, 400, false).await;
    eprintln!("rate cost, control drain: {}", drained.summary());
    sleep(Duration::from_secs(5)).await;
    let control = storm(&factory, 1_000, 400, false).await;
    eprintln!("rate cost, control after 5 s quiet: {}", control.summary());

    // Treatment: empty the bucket, then keep connecting at three times the
    // rate for five seconds. If refused connects cost the rate, almost none
    // connect during it, and the storm after the same quiet finds less.
    let drained = storm(&factory, 1_500, 400, false).await;
    eprintln!("rate cost, treatment drain: {}", drained.summary());
    let hammer = paced(&factory, 300.0, Duration::from_secs(5), 400).await;
    eprintln!(
        "rate cost, 5 s at 300 a second while refused: {}; connected per second {:?}",
        hammer.summary(),
        hammer.connected_per_second()
    );
    sleep(Duration::from_secs(5)).await;
    let after = storm(&factory, 1_000, 400, false).await;
    eprintln!(
        "rate cost, treatment after 5 s quiet: {}; the control connected {}",
        after.summary(),
        control.count(Outcome::Connected)
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 16)]
#[ignore = "holds a throwaway cluster's whole connection limit; needs an open-file limit above \
            10,500 and a network that carries 10,000 connections"]
async fn measure_whether_a_count_refusal_costs_the_rate() -> Result<()> {
    let Some((endpoint, region)) = live_cluster() else {
        return Ok(());
    };
    let factory = Arc::new(ConnectionFactory::new(&endpoint, &region)?);
    warm(&factory).await?;

    // Fill the cluster at ninety a second, under its rate, until it refuses
    // a connect for its limit.
    let mut held = Vec::new();
    let mut refused_at_limit = false;
    while !refused_at_limit {
        let mut second = storm(&factory, 90, 90, true).await;
        refused_at_limit = second.count(Outcome::Count) > 0;
        held.append(&mut second.kept);
        sleep(Duration::from_secs(1)).await;
    }
    eprintln!(
        "count cost: holding {} connections at the limit",
        held.len()
    );

    // Let the rate's bucket refill, then connect 1,500 times at the limit.
    sleep(Duration::from_secs(12)).await;
    let at_limit = storm(&factory, 1_500, 400, false).await;
    eprintln!(
        "count cost, 1,500 connects at the limit: {}",
        at_limit.summary()
    );

    // Close 400 connections and connect 400 times at once. If the refusals at
    // the limit spent the rate, these are refused for the rate.
    for connection in held.drain(..400) {
        connection.close().await?;
    }
    let after = storm(&factory, 400, 400, true).await;
    eprintln!(
        "count cost, 400 connects after closing 400: {}",
        after.summary()
    );
    for connection in held.into_iter().chain(after.kept) {
        connection.close().await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "runs for 62 minutes"]
async fn measure_how_soon_a_closed_connection_shows() -> Result<()> {
    let Some((endpoint, region)) = live_cluster() else {
        return Ok(());
    };
    let factory = ConnectionFactory::new(&endpoint, &region)?;
    let mut idle = factory.create_connection().await?;
    let mut half = factory.create_connection().await?;
    let mut active = factory.create_connection().await?;
    let opened = Instant::now();
    let opened_unix = unix_seconds();

    // The active connection is pinged every second until a ping fails; the
    // half-hour one once at 30 minutes; the idle one once at 62 minutes.
    let mut active_failed = None;
    let mut half_result = None;
    let mut ticks = tokio::time::interval(Duration::from_secs(1));
    while opened.elapsed() < Duration::from_secs(62 * 60) {
        ticks.tick().await;
        if active_failed.is_none() {
            let (took, result) = timed_ping(&mut active).await;
            if let Err(error) = result {
                active_failed = Some((opened.elapsed(), took, error));
            }
        }
        if half_result.is_none() && opened.elapsed() >= Duration::from_secs(30 * 60) {
            half_result = Some(timed_ping(&mut half).await);
        }
    }
    let idle_result = timed_ping(&mut idle).await;
    eprintln!(
        "closure: opened at unix {opened_unix:.0}; the active connection's first failed ping \
         came {:?}; the half-hour ping {half_result:?}; the 62-minute idle ping {idle_result:?}",
        active_failed
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "holds 1,000 connections on a throwaway cluster for 20 minutes"]
async fn measure_what_a_sync_costs() -> Result<()> {
    let Some((endpoint, region)) = live_cluster() else {
        return Ok(());
    };
    let factory = Arc::new(ConnectionFactory::new(&endpoint, &region)?);
    const CONNECTIONS: usize = 1_000;
    const PHASE: Duration = Duration::from_secs(6 * 60);

    // Open them at eighty a second, under the cluster's rate.
    let mut connections = Vec::with_capacity(CONNECTIONS);
    while connections.len() < CONNECTIONS {
        let want = (CONNECTIONS - connections.len()).min(80);
        let mut second = storm(&factory, want, want, true).await;
        connections.append(&mut second.kept);
        sleep(Duration::from_secs(1)).await;
    }

    // Each connection's task pings once a second, offset so the pings spread
    // evenly, while its index is below the phase's active count.
    let active = Arc::new(AtomicUsize::new(0));
    let mut pingers = JoinSet::new();
    let failures = Arc::new(AtomicUsize::new(0));
    for (index, mut connection) in connections.into_iter().enumerate() {
        let active = Arc::clone(&active);
        let failures = Arc::clone(&failures);
        pingers.spawn(async move {
            sleep(Duration::from_secs(1).mul_f64(index as f64 / CONNECTIONS as f64)).await;
            let mut ticks = tokio::time::interval(Duration::from_secs(1));
            loop {
                ticks.tick().await;
                match active.load(Ordering::Acquire) {
                    usize::MAX => return connection,
                    count if index < count && connection.ping().await.is_err() => {
                        failures.fetch_add(1, Ordering::AcqRel);
                    }
                    _ => {}
                }
            }
        });
    }

    for (label, count) in [("idle", 0), ("ping 100", 100), ("ping 1000", CONNECTIONS)] {
        active.store(count, Ordering::Release);
        let began = unix_seconds();
        sleep(PHASE).await;
        eprintln!(
            "sync cost: phase {label} from unix {began:.0} to {:.0}",
            unix_seconds()
        );
    }
    active.store(usize::MAX, Ordering::Release);
    while let Some(connection) = pingers.join_next().await {
        connection
            .expect("a pinger never panics")
            .close()
            .await
            .ok();
    }
    eprintln!(
        "sync cost: {} pings failed",
        failures.load(Ordering::Acquire)
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "writes a scratch DynamoDB table past its per-item throughput"]
async fn measure_dynamodb_update_latency_and_item_throughput() -> Result<()> {
    let (Ok(table), Ok(region)) = (
        std::env::var("TOKEIRA_DSQL_TEST_RATE_LIMITER_TABLE"),
        std::env::var("TOKEIRA_DSQL_TEST_REGION"),
    ) else {
        return Ok(());
    };
    let aws = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .region(aws_config::Region::new(region))
        .load()
        .await;
    // No retries, so a throttle is seen rather than absorbed.
    let client = aws_sdk_dynamodb::Client::from_conf(
        aws_sdk_dynamodb::config::Builder::from(&aws)
            .retry_config(RetryConfig::disabled())
            .build(),
    );

    // Latency: conditional updates one at a time, as a busy admission makes.
    let mut latencies = Vec::new();
    for attempt in 0..300_i64 {
        let began = Instant::now();
        client
            .update_item()
            .table_name(&table)
            .key("pk", AttributeValue::S("probe#latency".to_owned()))
            .update_expression("SET v = :v")
            .condition_expression("attribute_not_exists(v) OR v < :v")
            .expression_attribute_values(":v", AttributeValue::N(attempt.to_string()))
            .send()
            .await
            .context("a conditional update failed")?;
        latencies.push(began.elapsed());
    }
    latencies.sort();
    eprintln!(
        "dynamodb latency over 300 conditional updates: p50 {:?}, p90 {:?}, p99 {:?}, max {:?}",
        latencies[150], latencies[270], latencies[297], latencies[299]
    );

    // Throughput: concurrent conditional updates on one item, ten seconds at
    // each concurrency.
    for in_flight in [16, 64, 256, 512] {
        let began = Instant::now();
        let mut writers = JoinSet::new();
        for _ in 0..in_flight {
            let client = client.clone();
            let table = table.clone();
            writers.spawn(async move {
                let mut tally = BTreeMap::<String, usize>::new();
                while began.elapsed() < Duration::from_secs(10) {
                    let result = client
                        .update_item()
                        .table_name(&table)
                        .key("pk", AttributeValue::S("probe#hot".to_owned()))
                        .update_expression("ADD n :one")
                        .condition_expression("attribute_not_exists(n) OR n >= :zero")
                        .expression_attribute_values(":one", AttributeValue::N("1".to_owned()))
                        .expression_attribute_values(":zero", AttributeValue::N("0".to_owned()))
                        .send()
                        .await;
                    let key = match &result {
                        Ok(_) => "ok".to_owned(),
                        Err(error) => error.code().unwrap_or("no code").to_owned(),
                    };
                    *tally.entry(key).or_default() += 1;
                }
                tally
            });
        }
        let mut tally = BTreeMap::<String, usize>::new();
        while let Some(writer) = writers.join_next().await {
            for (key, count) in writer.expect("a writer never panics") {
                *tally.entry(key).or_default() += count;
            }
        }
        let seconds = began.elapsed().as_secs_f64();
        let per_second: BTreeMap<_, _> = tally
            .iter()
            .map(|(key, count)| (key.clone(), (*count as f64 / seconds).round()))
            .collect();
        eprintln!("dynamodb one item at {in_flight} in flight, per second: {per_second:?}");
    }
    Ok(())
}

/// The process's resident set, in KiB, as `ps` reports it.
fn resident_kib() -> Result<u64> {
    let output = Command::new("ps")
        .args(["-o", "rss=", "-p", &std::process::id().to_string()])
        .output()
        .context("ps could not be run")?;
    String::from_utf8(output.stdout)?
        .trim()
        .parse()
        .context("ps printed no resident set size")
}

/// Distinct statements shaped like the engine's: a few parameters, eight
/// columns. The engine runs about 320.
fn statements() -> Vec<String> {
    (0..320)
        .map(|k| {
            format!(
                "SELECT $1::bigint + {k} AS a, $2::text AS b, $3::bytea AS c, \
                 $4::timestamptz AS d, $1::bigint * 2 AS e, length($2::text) AS f, \
                 $4::timestamptz AS g, ($1::bigint % 7)::int AS h"
            )
        })
        .collect()
}

async fn run_statements(connection: &mut PgConnection, statements: &[String]) -> Result<()> {
    for statement in statements {
        sqlx::query(AssertSqlSafe(statement.clone()))
            .bind(7_i64)
            .bind("tokeira")
            .bind(vec![1_u8; 32])
            .bind(time::OffsetDateTime::UNIX_EPOCH)
            .fetch_one(&mut *connection)
            .await?;
    }
    Ok(())
}

async fn memory_per_connection(cache: usize) -> Result<()> {
    let Some((endpoint, region)) = live_cluster() else {
        return Ok(());
    };
    const CONNECTIONS: usize = 100;
    let options = DsqlConnectOptionsBuilder::default()
        .pg_connect_options(
            PgConnectOptions::new()
                .host(&endpoint)
                .port(5432)
                .username("admin")
                .database("postgres")
                .ssl_mode(PgSslMode::VerifyFull)
                .statement_cache_capacity(cache),
        )
        .region(Region::new(region))
        .build()
        .context("the connector refused the options")?;
    let statements = Arc::new(statements());

    // One connection through every statement first, so the allocator and
    // the TLS stack have grown to their working size before measuring.
    let mut warm = aurora_dsql_sqlx_connector::connection::connect_with(&options).await?;
    run_statements(&mut warm, &statements).await?;
    warm.close().await?;
    let before = resident_kib()?;

    let mut connections = Vec::with_capacity(CONNECTIONS);
    while connections.len() < CONNECTIONS {
        connections.push(aurora_dsql_sqlx_connector::connection::connect_with(&options).await?);
    }
    let open = resident_kib()?;

    let mut runners = JoinSet::new();
    for mut connection in connections {
        let statements = Arc::clone(&statements);
        runners.spawn(async move {
            run_statements(&mut connection, &statements).await?;
            anyhow::Ok(connection)
        });
    }
    let mut connections = Vec::with_capacity(CONNECTIONS);
    while let Some(runner) = runners.join_next().await {
        connections.push(runner??);
    }
    let prepared = resident_kib()?;
    eprintln!(
        "memory, statement cache {cache}: {before} KiB before; {:.1} KiB a connection open; \
         {:.1} KiB a connection after {} statements",
        (open.saturating_sub(before)) as f64 / CONNECTIONS as f64,
        (prepared.saturating_sub(before)) as f64 / CONNECTIONS as f64,
        statements.len()
    );
    for connection in connections {
        connection.close().await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "opens 100 connections and runs 32,000 statements"]
async fn measure_memory_per_connection_with_the_default_statement_cache() -> Result<()> {
    memory_per_connection(100).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "opens 100 connections and runs 32,000 statements"]
async fn measure_memory_per_connection_with_every_statement_cached() -> Result<()> {
    memory_per_connection(512).await
}
