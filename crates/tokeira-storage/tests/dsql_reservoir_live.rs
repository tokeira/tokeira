#![cfg(feature = "dsql-integration")]

//! Opt-in load on a live cluster through the production connection factory:
//! a burst of operations through a small reservoir, a connection storm from
//! several reservoirs refilling at once, and several reservoirs starting
//! together through one shared connection ledger.
//!
//! All need `TOKEIRA_DSQL_TEST_ENDPOINT` and `TOKEIRA_DSQL_TEST_REGION`, and
//! the shared start also `TOKEIRA_DSQL_TEST_RATE_LIMITER_TABLE`, the ledger's
//! DynamoDB table in that Region; an unset gate returns without connecting.
//! Nothing here creates schema. In the burst and the storm each reservoir
//! books from a ledger of its own, so together the storm's reservoirs spend
//! past the cluster's connection rate on purpose. Point these only at a
//! throwaway cluster, and run them one at a time: each spends the cluster's
//! connection burst. Each test prints what it measured.

#![allow(clippy::print_stderr)] // A live probe reports its measurements.

use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::{Result, anyhow, ensure};
use async_trait::async_trait;
use sqlx::PgConnection;
use tokeira_storage::{
    ConnectionDirector, DbClass, PersistenceCapacityExhausted,
    dsql::{
        ConnectionFactory, ConnectionFactoryError, DsqlConnectionDirector,
        PhysicalConnectionFactory, Reservoir, ReservoirConfig, in_operation,
    },
};
use tokio::task::JoinSet;

const CLASSES: [DbClass; 5] = [
    DbClass::Control,
    DbClass::Commit,
    DbClass::Read,
    DbClass::Projection,
    DbClass::Maintenance,
];

fn live_cluster() -> Option<(String, String)> {
    Some((
        std::env::var("TOKEIRA_DSQL_TEST_ENDPOINT").ok()?,
        std::env::var("TOKEIRA_DSQL_TEST_REGION").ok()?,
    ))
}

/// The production factory, counting how each connect ended.
#[derive(Debug)]
struct Counted {
    inner: ConnectionFactory,
    created: AtomicUsize,
    failures: Mutex<BTreeMap<String, usize>>,
}

impl Counted {
    fn new(endpoint: &str, region: &str) -> Result<Arc<Self>> {
        Ok(Arc::new(Self {
            inner: ConnectionFactory::new(endpoint, region)?,
            created: AtomicUsize::new(0),
            failures: Mutex::new(BTreeMap::new()),
        }))
    }

    fn failures(&self) -> BTreeMap<String, usize> {
        self.failures
            .lock()
            .expect("the tally is never poisoned")
            .clone()
    }

    /// Connects the cluster refused for its connection rate.
    fn refused_for_rate(&self) -> usize {
        self.failures()
            .iter()
            .filter(|(key, _)| key.starts_with("SQLSTATE 53400"))
            .map(|(_, count)| count)
            .sum()
    }
}

#[async_trait]
impl PhysicalConnectionFactory for Counted {
    async fn create_connection(&self) -> Result<PgConnection, ConnectionFactoryError> {
        let created = self.inner.create_connection().await;
        match &created {
            Ok(_) => {
                self.created.fetch_add(1, Ordering::AcqRel);
            }
            Err(error) => {
                // Keep the SQLSTATE and the server's words; drop the rest.
                let message = error.to_string();
                let key = message
                    .find("SQLSTATE")
                    .map_or_else(|| message.clone(), |at| message[at..].to_owned());
                *self
                    .failures
                    .lock()
                    .expect("the tally is never poisoned")
                    .entry(key)
                    .or_default() += 1;
            }
        }
        created
    }
}

/// How long a reservoir may take to fill, its connects paced by its ledger.
const FILL_WITHIN: Duration = Duration::from_secs(120);

/// A reservoir over `factory` that books from a ledger of its own, as the
/// only node of its cluster, holding at most `most` connections.
async fn reservoir(factory: &Arc<Counted>, most: usize) -> Result<Reservoir> {
    Reservoir::start_alone_for_tests(
        ReservoirConfig::default(),
        Arc::clone(factory) as Arc<dyn PhysicalConnectionFactory>,
        most,
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_burst_through_a_small_reservoir_never_finds_it_empty() -> Result<()> {
    let Some((endpoint, region)) = live_cluster() else {
        return Ok(());
    };
    let factory = Counted::new(&endpoint, &region)?;
    let reservoir = reservoir(&factory, 10).await?;
    let director = Arc::new(DsqlConnectionDirector::start(reservoir)?);

    let started = Instant::now();
    let mut workers: JoinSet<Result<usize>> = JoinSet::new();
    for worker in 0..64 {
        let director = Arc::clone(&director);
        let class = CLASSES[worker % CLASSES.len()];
        workers.spawn(async move {
            let mut empty = 0usize;
            for _ in 0..50 {
                let operation: Result<()> =
                    in_operation(tracing::debug_span!("dsql.live_burst"), async {
                        let mut permit = director.acquire(class).await?;
                        sqlx::query("SELECT 1")
                            .execute(permit.connection()?)
                            .await?;
                        Ok(())
                    })
                    .await;
                match operation {
                    Ok(()) => {}
                    Err(error) if error.is::<PersistenceCapacityExhausted>() => empty += 1,
                    Err(error) => return Err(error),
                }
            }
            Ok(empty)
        });
    }
    let mut empty = 0;
    while let Some(worker) = workers.join_next().await {
        empty += worker??;
    }
    let elapsed = started.elapsed();
    eprintln!(
        "burst: 3200 operations in {elapsed:?}, {empty} refused for an empty reservoir, {} \
         connections made, failed connects {:?}",
        factory.created.load(Ordering::Acquire),
        factory.failures()
    );
    assert_eq!(
        empty, 0,
        "class admission admitted work the reservoir could not serve"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_connection_storm_refills_every_reservoir_without_losing_a_place() -> Result<()> {
    let Some((endpoint, region)) = live_cluster() else {
        return Ok(());
    };

    // Eight reservoirs, each booking from a ledger of its own, retiring all
    // but one of the forty-odd connections a test ledger allows and refilling
    // them five times over: over seventeen hundred connects, past the
    // cluster's connection burst. A place in a live count that a retirement,
    // a refused connect or a timed-out connect failed to give back would hold
    // the count up with no connection behind it, and the refill would stop
    // with fewer connections ready than it first filled to.
    let factory = Counted::new(&endpoint, &region)?;
    let mut storm: JoinSet<Result<Vec<Duration>>> = JoinSet::new();
    for _ in 0..8 {
        let factory = Arc::clone(&factory);
        storm.spawn(async move {
            let reservoir = reservoir(&factory, 50).await?;
            let level = reservoir
                .filled_for_tests(FILL_WITHIN)
                .await
                .map_err(|held| anyhow!("the first fill stopped at {held}"))?;
            let mut refills = Vec::new();
            for _ in 0..5 {
                reservoir.retire_ready_for_tests(1);
                let started = Instant::now();
                let held = reservoir
                    .filled_for_tests(FILL_WITHIN)
                    .await
                    .map_err(|held| anyhow!("a refill stopped at {held} of {level}"))?;
                refills.push(started.elapsed());
                ensure!(held == level, "a refill reached {held}, not {level}");
                // A rotation turn may hold one more for a moment.
                ensure!(reservoir.ready_count() >= level, "a place was lost");
            }
            reservoir.shutdown().await?;
            Ok(refills)
        });
    }
    let started = Instant::now();
    let mut refills = Vec::new();
    while let Some(reservoir) = storm.join_next().await {
        refills.extend(reservoir??);
    }
    let elapsed = started.elapsed();
    refills.sort();
    eprintln!(
        "storm: 8 reservoirs x 5 refills in {elapsed:?}, {} connections made; refill \
         median {:?}, max {:?}; failed connects {:?}",
        factory.created.load(Ordering::Acquire),
        refills[refills.len() / 2],
        refills[refills.len() - 1],
        factory.failures()
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn reservoirs_sharing_a_ledger_start_together_past_the_burst() -> Result<()> {
    let Some((endpoint, region)) = live_cluster() else {
        return Ok(());
    };
    let Ok(table) = std::env::var("TOKEIRA_DSQL_TEST_RATE_LIMITER_TABLE") else {
        return Ok(());
    };
    let aws = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .region(aws_config::Region::new(region.clone()))
        .load()
        .await;
    let client = aws_sdk_dynamodb::Client::new(&aws);

    // Twenty-four reservoirs of at most fifty, each keeping one place for
    // rotation: 1,176 connects, past the ledger's learned burst of 900, so
    // the last few hundred wait for its rate.
    let factory = Counted::new(&endpoint, &region)?;
    let started = Instant::now();
    let mut nodes: JoinSet<Result<(Duration, Reservoir)>> = JoinSet::new();
    for _ in 0..24 {
        let factory = Arc::clone(&factory);
        let (client, table, endpoint, region) = (
            client.clone(),
            table.clone(),
            endpoint.clone(),
            region.clone(),
        );
        nodes.spawn(async move {
            let reservoir = Reservoir::start_in_fleet_for_tests(
                ReservoirConfig::default(),
                factory as Arc<dyn PhysicalConnectionFactory>,
                50,
                client,
                &table,
                &endpoint,
                &region,
            )
            .await?;
            Ok((started.elapsed(), reservoir))
        });
    }
    let mut starts = Vec::new();
    let mut reservoirs = Vec::new();
    while let Some(node) = nodes.join_next().await {
        let (start, reservoir) = node??;
        starts.push(start);
        reservoirs.push(reservoir);
    }
    let mut full = 0;
    for reservoir in &reservoirs {
        if reservoir.filled_for_tests(FILL_WITHIN).await.is_ok() {
            full += 1;
        }
    }
    let filled = started.elapsed();
    starts.sort();
    eprintln!(
        "shared start: 24 reservoirs of 50 started in at most {:?} (median {:?}), {full} full          after {filled:?}; {} connections made, {} refused for the rate; failed connects {:?}",
        starts[starts.len() - 1],
        starts[starts.len() / 2],
        factory.created.load(Ordering::Acquire),
        factory.refused_for_rate(),
        factory.failures()
    );
    assert_eq!(full, 24, "every reservoir fills");
    Ok(())
}
