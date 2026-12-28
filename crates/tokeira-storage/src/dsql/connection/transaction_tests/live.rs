//! Real SQLx startup cancellation against a live database. The reservoir
//! holds five connections and the test holds four of them, so every checkout
//! it makes can only take the one connection under test: a cancelled start
//! must come back settled on that same connection, and only a connection
//! marked bad is replaced.

use std::{
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Waker},
};

use anyhow::{Context as _, Result, ensure};
use async_trait::async_trait;
use sqlx::{PgConnection, postgres::PgPoolOptions};
use uuid::Uuid;

use crate::{
    ConnectionDirector, DbClass,
    contract_tests::required_url,
    dsql::{
        DatabaseUrlConnectionFactory, DsqlConnectionDirector, DsqlPermit, MIN_TARGET,
        MigrationRunner, Reservoir, ReservoirConfig,
        connection_factory::{ConnectionFactoryError, PhysicalConnectionFactory},
    },
};

#[derive(Debug)]
struct CountedFactory {
    inner: DatabaseUrlConnectionFactory,
    creations: Arc<AtomicUsize>,
}

#[async_trait]
impl PhysicalConnectionFactory for CountedFactory {
    async fn create_connection(&self) -> Result<PgConnection, ConnectionFactoryError> {
        self.creations.fetch_add(1, Ordering::SeqCst);
        self.inner.create_connection().await
    }
}

fn connection_id(permit: &DsqlPermit) -> u64 {
    permit
        .entry
        .as_ref()
        .expect("a permit holds its connection until it is dropped")
        .id
}

fn cancel_pending(start: impl Future) -> Result<()> {
    let mut start = Box::pin(start);
    ensure!(
        start
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending(),
        "BEGIN completed on its first poll; cancellation window was not exercised"
    );
    Ok(())
}

async fn insert_owned(connection: &mut PgConnection, key: Uuid) -> Result<()> {
    sqlx::query(
        "INSERT INTO request_dedupe
         (key, namespace_id, workflow_id, request_id, run_key, run_id, first_seen_transition_seq)
         VALUES ($1, $1, 'transaction-start-contract', $2, $1, $1, 1)",
    )
    .bind(key)
    .bind(key.to_string())
    .execute(connection)
    .await?;
    Ok(())
}

async fn count_owned(connection: &mut PgConnection, key: Uuid) -> Result<i64> {
    Ok(
        sqlx::query_scalar("SELECT COUNT(*) FROM request_dedupe WHERE key = $1")
            .bind(key)
            .fetch_one(connection)
            .await?,
    )
}

async fn preserve_transactions(permit: &mut DsqlPermit, key: Uuid) -> Result<()> {
    let mut dropped = permit.begin().await?;
    insert_owned(&mut dropped, key).await?;
    drop(dropped);
    let mut read = permit.begin_read_only().await?;
    ensure!(
        count_owned(&mut read, key).await? == 0,
        "dropped write was not rolled back"
    );
    read.commit().await?;
    let mut write = permit.begin().await?;
    insert_owned(&mut write, key).await?;
    write.commit().await?;
    let mut read = permit.begin_read_only().await?;
    ensure!(
        count_owned(&mut read, key).await? == 1,
        "committed write was not visible"
    );
    read.commit().await?;
    let mut write = permit.begin().await?;
    sqlx::query("DELETE FROM request_dedupe WHERE key = $1")
        .bind(key)
        .execute(&mut *write)
        .await?;
    write.commit().await?;
    Ok(())
}

// Feature: storage-contract-tests, Property 10: A cancelled BEGIN cannot contaminate the next borrower.
#[tokio::test]
#[ignore = "requires an explicitly configured ephemeral DSQL database"]
async fn dsql_transaction_start_cancellation_and_preservation() -> Result<()> {
    let url = required_url(std::env::var("TOKEIRA_DSQL_TEST_DATABASE_URL").ok())?;
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .idle_timeout(None)
        .connect(&url)
        .await?;
    MigrationRunner::embedded()
        .apply(&pool, crate::dsql::DsqlPoolConfig::default().shard_count)
        .await?;
    let creations = Arc::new(AtomicUsize::new(0));
    // At its starting size the reservoir keeps no place for rotation, so it
    // opens exactly its five connections and nothing more until one leaves.
    let reservoir = Reservoir::start_alone_for_tests(
        ReservoirConfig::default(),
        Arc::new(CountedFactory {
            inner: DatabaseUrlConnectionFactory::new(url),
            creations: Arc::clone(&creations),
        }),
        MIN_TARGET,
    )
    .await?;
    let director = DsqlConnectionDirector::start(reservoir)?;
    let key = Uuid::new_v4();
    let result = async {
        let mut others = Vec::new();
        for class in [
            DbClass::Control,
            DbClass::Commit,
            DbClass::Projection,
            DbClass::Maintenance,
        ] {
            others.push(director.acquire(class).await?);
        }
        let opened = creations.load(Ordering::SeqCst);
        ensure!(
            opened == MIN_TARGET,
            "the reservoir opened {opened} connections"
        );
        let mut permit = director.acquire(DbClass::Read).await?;
        let under_test = connection_id(&permit);
        drop(permit.begin_read_only());
        ensure!(
            !permit.unsettled && !permit.marked_bad,
            "an unpolled BEGIN changed the permit's state"
        );
        for read_only in [true, false] {
            // A manual first poll reaches SQLx's real socket wait. Cancellation
            // is driven by Pending, not a timer racing network latency.
            if read_only {
                cancel_pending(permit.begin_read_only())?;
            } else {
                cancel_pending(permit.begin())?;
            }
            ensure!(
                permit.unsettled,
                "a cancelled start left the connection marked settled"
            );
            ensure!(
                !permit.marked_bad,
                "a cancelled start marked the connection broken"
            );
            drop(permit);
            // The only free connection is the one just returned, and its
            // admission comes back only once the settler has settled it.
            permit = director
                .acquire(DbClass::Commit)
                .await
                .context("the cancelled start's connection did not come back")?;
            ensure!(connection_id(&permit) == under_test);
            ensure!(
                creations.load(Ordering::SeqCst) == MIN_TARGET,
                "a cancelled start cost its connection"
            );
            let mut write = permit.begin().await?;
            sqlx::query("SELECT 1 FROM workflow_hot WHERE false FOR UPDATE")
                .fetch_all(&mut *write)
                .await?;
            write.rollback().await?;
        }
        preserve_transactions(&mut permit, key).await?;
        ensure!(
            !permit.unsettled && !permit.marked_bad,
            "successful transactions left the connection unsettled or broken"
        );
        drop(permit);
        let mut permit = director.acquire(DbClass::Read).await?;
        ensure!(connection_id(&permit) == under_test);
        ensure!(
            creations.load(Ordering::SeqCst) == MIN_TARGET,
            "a healthy return replaced its connection"
        );
        permit.mark_bad();
        permit.begin_read_only().await?.commit().await?;
        permit.begin().await?.rollback().await?;
        ensure!(
            permit.marked_bad,
            "a successful start cleared a prior bad mark"
        );
        drop(permit);
        // The broken connection is retired, and the read waits for the
        // replacement the refiller opens in its place.
        let permit = director.acquire(DbClass::Read).await?;
        ensure!(connection_id(&permit) != under_test);
        ensure!(creations.load(Ordering::SeqCst) == MIN_TARGET + 1);
        drop(permit);
        drop(others);
        Ok::<(), anyhow::Error>(())
    }
    .await;
    let shutdown = director.shutdown().await;
    let cleanup = async {
        sqlx::query("DELETE FROM request_dedupe WHERE key = $1")
            .bind(key)
            .execute(&pool)
            .await?;
        let remaining: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM request_dedupe WHERE key = $1")
                .bind(key)
                .fetch_one(&pool)
                .await?;
        ensure!(remaining == 0, "owned transaction fixture was not cleaned");
        Ok::<(), anyhow::Error>(())
    }
    .await;
    pool.close().await;
    [
        ("connection shutdown", shutdown),
        ("fixture cleanup", cleanup),
    ]
    .into_iter()
    .fold(result, |result, (step, cleanup)| match (result, cleanup) {
        (Err(error), Err(cleanup)) => {
            Err(error.context(format!("{step} also failed: {cleanup:#}")))
        }
        (Err(error), _) | (_, Err(error)) => Err(error),
        _ => Ok(()),
    })
}
