//! Each case owns a private schema, including its claim names and schema
//! history. Two writers evaluate their predicates before either commits.

use std::sync::Arc;

use super::*;
use crate::{
    UpgradeView,
    contract_tests::{
        required_url,
        upgrade::{
            Contacts, concurrent_finish, finish_once, old_report, recording, repeat_finish, report,
            statements,
        },
    },
    dsql::{
        DsqlConnectionAcquirer, DsqlPermit, DsqlPoolConfig, DsqlStore, MINIMUM_SERVED_VERSION,
        control_lease::tests::Conflict,
    },
};
use anyhow::ensure;
use sqlx::{ConnectOptions, PgPool, Postgres, QueryBuilder, postgres::PgConnectOptions};
use time::Duration;

/// Marks a failure of the test's own SQL, so that a conflict without it points
/// at the code under test, which must repeat its statements itself.
const OWN: &str = "a statement of the test itself";

/// Run a statement of the test itself by the named method of sqlx, and repeat
/// it after a conflict.
///
/// DSQL can refuse a session's first statement after another session changed
/// the schema (OC001), having done nothing. The repeat keeps the session, which
/// knows the change by then. Another one of the pool may not.
macro_rules! own {
    ($pool:expr, $method:ident, $statement:expr) => {{
        let mut db = $pool.acquire().await?;
        let result = retry_serialization!(CONFLICT_RETRIES, {
            Ok($statement.$method(&mut *db).await?)
        });
        result.context(OWN)?
    }};
}

struct Fixture {
    store: DsqlStore,
    admin: PgPool,
    pool: PgPool,
    schema: String,
}

impl Fixture {
    async fn open(previous: bool) -> Result<Self> {
        let url = required_url(std::env::var("TOKEIRA_DSQL_TEST_DATABASE_URL").ok())?;
        let schema = format!("upgrade_{}", Uuid::new_v4().simple());
        let admin = PgPool::connect(&url).await?;
        own!(
            admin,
            execute,
            QueryBuilder::<Postgres>::new("CREATE SCHEMA ")
                .push(&schema)
                .build()
        );
        let options = url
            .parse::<PgConnectOptions>()?
            .options([("search_path", schema.as_str())]);
        let mut scoped = options.to_url_lossy();
        scoped
            .query_pairs_mut()
            .append_pair("options", &format!("-c search_path={schema}"));
        let pool = PgPool::connect_with(options).await?;
        let store =
            DsqlStore::from_database_url_for_tests(scoped.to_string(), DsqlPoolConfig::default())
                .await?;
        let mut permit = store
            .run_repository()
            .director
            .acquire(DbClass::Control)
            .await?;
        let actual: String = sqlx::query_scalar("SELECT current_schema()")
            .fetch_one(permit.connection()?)
            .await?;
        ensure!(actual == schema, "repository outside private schema");
        drop(permit);
        let actual: String = own!(
            pool,
            fetch_one,
            sqlx::query_scalar("SELECT current_schema()")
        );
        ensure!(actual == schema, "test pool outside private schema");

        // Reproduce the served prefix with the actual checksums and all
        // tables touched by preparation. No workflow data is needed.
        for sql in [
            include_str!("../../../../../migrations/V001__schema_version.sql"),
            include_str!("../../../../../migrations/V002__shard_lease.sql"),
            include_str!("../../../../../migrations/V066__schema_compatibility.sql"),
            include_str!("../../../../../migrations/V067__tokeira_control_lease.sql"),
        ] {
            own!(pool, execute, sqlx::query(sql));
        }
        retry(|| Self::seed(&pool)).await.context(OWN)?;
        let fixture = Self {
            store,
            pool,
            admin,
            schema,
        };
        if !previous {
            fixture.prepare().await?;
            fixture.repo().prepare_to_take().await?;
        }
        Ok(fixture)
    }

    /// What a store of 0.9.1 that has served holds in these tables.
    async fn seed(pool: &PgPool) -> Result<()> {
        let mut tx = pool.begin().await?;
        for migration in MigrationRunner::embedded()
            .dry_run()?
            .into_iter()
            .take_while(|m| m.version <= MINIMUM_SERVED_VERSION)
        {
            sqlx::query("INSERT INTO schema_version (version,name,checksum) VALUES ($1,$2,$3)")
                .bind(i32::try_from(migration.version)?)
                .bind(migration.name)
                .bind(migration.checksum)
                .execute(&mut *tx)
                .await?;
        }
        // The compatibility record is the one a 0.9.1 restart checks
        // (crates/tokeira-storage/schema-contract.toml @ v0.9.1).
        sqlx::query(
            "INSERT INTO schema_compatibility (schema_version, tokeira_release, migration_set_digest)
             VALUES ($1, '0.9.1', $2)",
        )
        .bind(i32::try_from(MINIMUM_SERVED_VERSION)?)
        .bind("sha256:d5fa66846856307eea974e78e28100d5b4e5b038a59923a69bfd85a227bc5a18")
        .execute(&mut *tx).await?;
        // Preparation distinguishes an empty database from a served one
        // by the presence of a lease.
        sqlx::query("INSERT INTO shard_lease (shard_id,epoch,lease_expiry) VALUES ($1,1,now())")
            .bind(DsqlRunRepository::shard_id_to_uuid(ShardId(0)))
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn prepare(&self) -> Result<()> {
        let mut db = self.pool.acquire().await?;
        MigrationRunner::embedded().prepare(&mut db).await?;
        Ok(())
    }

    fn another_repository(&self) -> Result<DsqlRunRepository> {
        let repo = self.repo();
        DsqlRunRepository::new_with_acquirer(
            repo.director.clone(),
            repo.shard_count,
            repo.projection_partition_count,
            repo.conflict_policy,
            repo.lease_duration,
        )
    }

    async fn close(self) -> Result<()> {
        self.store.shutdown().await?;
        self.pool.close().await;
        // Preparation makes the tables of every later migration too, so only
        // the catalog knows them all.
        let tables: Vec<String> = own!(
            self.admin,
            fetch_all,
            sqlx::query_scalar(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = $1",
            )
            .bind(&self.schema)
        );
        // Qualify every drop with the generated name even on an admin connection.
        for table in tables {
            own!(
                self.admin,
                execute,
                QueryBuilder::<Postgres>::new("DROP TABLE ")
                    .push(&self.schema)
                    .push(".")
                    .push(&table)
                    .build()
            );
        }
        own!(
            self.admin,
            execute,
            QueryBuilder::<Postgres>::new("DROP SCHEMA ")
                .push(&self.schema)
                .build()
        );
        self.admin.close().await;
        Ok(())
    }
}

#[async_trait]
impl Contacts for Fixture {
    type Repo = DsqlRunRepository;
    fn repo(&self) -> &Self::Repo {
        self.store.run_repository()
    }

    async fn gap(&self, node: IncarnationId, seconds: u64) -> Result<()> {
        own!(
            self.pool,
            execute,
            sqlx::query(
                "UPDATE node_sighting SET heard_at = now() - ($1::BIGINT * INTERVAL '1 second')
                 WHERE node_id = $2",
            )
            .bind(i64::try_from(seconds)?)
            .bind(node.0)
        );
        Ok(())
    }
}

#[tokio::test]
#[ignore = "requires a disposable DSQL database with private schemas"]
async fn dsql_upgrade_statements() -> Result<()> {
    let fixture = Fixture::open(false).await?;
    statements(&fixture, ShardId(1)).await?;
    for _ in 0..20 {
        let mut contact = old_report(IncarnationId::new());
        let heard = Instant::now();
        for open in [true, false] {
            contact.stream_open = open;
            contact.heartbeat_age = heard.elapsed();
            assert_eq!(
                fixture.repo().record_sighting(&contact, &[]).await?,
                SightingWrite::Written
            );
        }
    }
    fixture.close().await
}

#[tokio::test]
#[ignore = "requires a disposable DSQL database with private schemas"]
async fn dsql_concurrent_recording_is_visible_to_a_third_repository() -> Result<()> {
    let fixture = Fixture::open(true).await?;
    fixture.prepare().await?;
    let first = fixture.another_repository()?;
    let second = fixture.another_repository()?;
    let reader = fixture.repo();
    assert!(!reader.upgrade_rows().await?.recorded);
    tokio::try_join!(first.prepare_to_take(), second.prepare_to_take())?;
    let rows = reader.upgrade_rows().await?;
    assert!(rows.recorded && !rows.finished);
    assert!(rows.leases.iter().all(|lease| !lease.is_marked()));
    assert!(reader.upgrade.complete.load(Ordering::Acquire));
    let target = i32::try_from(MigrationRunner::compatibility_contract().target_version)?;
    let versions: Vec<i32> = own!(
        fixture.pool,
        fetch_all,
        sqlx::query_scalar("SELECT version FROM schema_version ORDER BY version")
    );
    assert_eq!(versions, (1..=target).collect::<Vec<_>>());
    let count: i64 = own!(
        fixture.pool,
        fetch_one,
        sqlx::query_scalar("SELECT count(*) FROM schema_compatibility WHERE schema_version = $1")
            .bind(target)
    );
    assert_eq!(count, 1);
    let (claims, _) =
        ownership::read_for_upgrade(&mut *fixture.pool.acquire().await?, true).await?;
    assert!(claims.iter().all(|claim| {
        claim
            .as_ref()
            .is_some_and(|row| row.version == Some(sql_version()))
    }));
    fixture.close().await
}

#[tokio::test]
#[ignore = "requires a disposable DSQL database with private schemas"]
async fn dsql_a_held_claim_leaves_the_store_unrecorded() -> Result<()> {
    let fixture = Fixture::open(true).await?;
    fixture.prepare().await?;
    own!(
        fixture.pool,
        execute,
        sqlx::query(
            "INSERT INTO tokeira_control_lease
            (claim_name, cluster_id, cluster_arn, owner_id, fence_token, expires_at)
            VALUES ($1, '', '', 'writer', 1, now() + INTERVAL '1 hour')",
        )
        .bind(ownership::EMBEDDED_OWNER)
    );
    let repo = fixture.repo();
    let error = repo.prepare_to_take().await.unwrap_err();
    assert!(
        matches!(
            error.downcast_ref::<SchemaCompatibilityError>(),
            Some(SchemaCompatibilityError::ClaimHeld { .. })
        ),
        "{error}"
    );
    let rows = repo.upgrade_rows().await?;
    assert!(!rows.recorded);
    assert_eq!(rows.claim.unwrap().owner_id, "writer");
    fixture.close().await
}

#[tokio::test]
#[ignore = "requires a disposable DSQL database with private schemas"]
async fn dsql_nullable_reports_keep_the_view_readable() -> Result<()> {
    let fixture = Fixture::open(false).await?;
    let id = Uuid::new_v4();
    own!(
        fixture.pool,
        execute,
        sqlx::query("INSERT INTO node_sighting (node_id) VALUES ($1)").bind(Uuid::new_v4())
    );
    own!(
        fixture.pool,
        execute,
        sqlx::query("INSERT INTO node_sighting (node_id, heard_at) VALUES ($1, now())").bind(id)
    );
    own!(
        fixture.pool,
        execute,
        sqlx::query("INSERT INTO take_failure (shard_id, node_id) VALUES (0, $1)").bind(id)
    );
    let rows = fixture.repo().upgrade_rows().await?;
    assert_eq!(rows.sightings.len(), 1);
    let row = &rows.sightings[0];
    assert_eq!(row.node_id.0, id);
    assert_eq!(row.data_version, DataVersion(0));
    assert_eq!((row.stream, row.places_free), (0, 0));
    assert!(row.stream_open);
    assert!(row.endpoint.is_empty() && row.offers.is_empty());
    assert_eq!(row.last_take, LastTake::None);
    assert_eq!(row.heard_since, row.heard_at);
    assert_eq!(rows.failures[0].failed_at, OffsetDateTime::UNIX_EPOCH);
    assert_eq!(rows.failures[0].error, "no readable reason");
    fixture.close().await
}

#[tokio::test]
#[ignore = "requires a disposable DSQL database with private schemas"]
async fn dsql_stream_commits_in_both_orders() -> Result<()> {
    let fixture = Fixture::open(false).await?;
    let repo = fixture.repo();
    for first in [1, 2] {
        let id = IncarnationId::new();
        let mut a = fixture.pool.begin().await?;
        let mut b = fixture.pool.begin().await?;
        let second = report(id, 3 - first);
        assert_eq!(
            record(&mut a, &report(id, first), &[], Instant::now()).await?,
            SightingWrite::Written
        );
        assert_eq!(
            record(&mut b, &second, &[], Instant::now()).await?,
            SightingWrite::Written
        );
        a.commit().await?;
        let err = b.commit().await.unwrap_err();
        ensure!(DsqlRunRepository::is_serialization_failure(&err), "{err}");
        assert_eq!(
            repo.record_sighting(&second, &[]).await?,
            if first == 2 {
                SightingWrite::LaterStream
            } else {
                SightingWrite::Written
            }
        );
        assert_eq!(
            repo.upgrade_rows()
                .await?
                .sightings
                .iter()
                .find(|r| r.node_id == id)
                .unwrap()
                .stream,
            2
        );
    }
    fixture.close().await
}

#[tokio::test]
#[ignore = "requires a disposable DSQL database with private schemas"]
async fn dsql_failure_and_clear_commit_in_both_orders() -> Result<()> {
    let fixture = Fixture::open(false).await?;
    let repo = fixture.repo();
    let owner = IncarnationId::new();
    for (shard, write_first) in [(ShardId(1), true), (ShardId(2), false)] {
        repo.try_acquire_bundle(shard, owner.to_string(), "ep".into())
            .await?;
        let node = report(IncarnationId::new(), 1);
        let failures = [FailedTake {
            shard,
            error: "failed".into(),
        }];
        // Both operations write the pair if it already exists. Otherwise
        // a delete can miss a concurrent insert and both commits succeed.
        for seeded in [true, false] {
            if seeded {
                repo.record_sighting(&node, &failures).await?;
            }
            let mut insert = fixture.pool.begin().await?;
            let mut delete = fixture.pool.begin().await?;
            record(&mut insert, &node, &failures, Instant::now()).await?;
            clear(&mut delete, shard, owner).await?;
            let (first, second) = if write_first {
                (insert, delete)
            } else {
                (delete, insert)
            };
            first.commit().await?;
            if seeded {
                let err = second.commit().await.unwrap_err();
                ensure!(DsqlRunRepository::is_serialization_failure(&err), "{err}");
                if !write_first {
                    repo.record_sighting(&node, &failures).await?;
                }
            } else {
                second.commit().await?;
            }
            assert!(
                repo.upgrade_rows()
                    .await?
                    .failures
                    .iter()
                    .any(|f| f.shard == shard)
            );
            repo.clear_take_failures(shard, owner).await?;
            assert!(repo.upgrade_rows().await?.failures.is_empty());
        }
    }
    fixture.close().await
}

#[tokio::test]
#[ignore = "requires a disposable DSQL database with private schemas"]
async fn dsql_view_keeps_lease_and_capacity_before_take() -> Result<()> {
    let fixture = Fixture::open(false).await?;
    let repo = fixture.repo();
    let mut node = report(IncarnationId::new(), 1);
    node.places_free = 1;
    repo.record_sighting(&node, &[]).await?;
    let before = {
        let (reached, resume) = pause_point::arm(PauseKey::UpgradeLeases);
        let snapshot = repo.upgrade_rows();
        tokio::pin!(snapshot);
        tokio::select! {
            result = &mut snapshot => panic!("snapshot ended before the take: {result:?}"),
            ready = reached => ready?,
        }
        node.places_free = 0;
        repo.record_sighting(&node, &[]).await?;
        let outcome = repo
            .try_acquire_bundle(ShardId(0), node.node_id.to_string(), "ep".into())
            .await?;
        assert!(matches!(outcome, LeaseOutcome::Acquired { .. }));
        resume.send(()).unwrap();
        snapshot.await?
    };
    assert!(before.leases[0].is_free());
    assert_eq!(before.sightings[0].places_free, 1);
    let after = repo.upgrade_rows().await?;
    assert!(after.leases[0].is_marked());
    assert_eq!(
        after.leases[0].owner_node_id,
        Some(node.node_id.to_string())
    );
    assert_eq!(after.sightings[0].places_free, 0);
    fixture.close().await
}

#[tokio::test]
#[ignore = "requires a disposable DSQL database with private schemas"]
async fn dsql_view_reads_held_claims_even_after_the_finish() -> Result<()> {
    let fixture = Fixture::open(false).await?;
    let repo = fixture.repo();
    own!(
        fixture.pool,
        execute,
        sqlx::query("INSERT INTO store_upgrade (data_version) VALUES ($1)").bind(sql_version())
    );
    own!(
        fixture.pool,
        execute,
        sqlx::query(
            "UPDATE tokeira_control_lease
             SET owner_id = 'writer', held_until = now() + INTERVAL '1 hour'
             WHERE claim_name = $1",
        )
        .bind(ownership::EMBEDDED_OWNER)
    );
    let before = repo.upgrade_rows().await?;
    assert!(!before.finished);
    let claim = before.claim.unwrap();
    assert_eq!(claim.claim_name, ownership::EMBEDDED_OWNER);
    assert_eq!(claim.owner_id, "writer");
    assert!(claim.expires_at > before.now && claim.expires_at < FAR_EXPIRY);
    assert_eq!(claim.wait_until, claim.expires_at);

    own!(
        fixture.pool,
        execute,
        sqlx::query("UPDATE store_upgrade SET finished_at = now() WHERE data_version = $1")
            .bind(sql_version())
    );
    let after = repo.upgrade_rows().await?;
    assert!(after.finished);
    assert_eq!(after.claim.as_ref(), Some(&claim));
    assert_eq!(repo.placement_claim().await?, after.claim);

    own!(
        fixture.pool,
        execute,
        sqlx::query(
            "UPDATE shard_lease SET owner = 'writer', lease_expiry = $1, held_until = $2,
             data_version = $3 WHERE shard_id = $4",
        )
        .bind(FAR_EXPIRY)
        .bind(FREE_SINCE)
        .bind(sql_version())
        .bind(DsqlRunRepository::shard_id_to_uuid(ShardId(0)))
    );
    let outcome = repo
        .try_acquire_bundle(ShardId(0), IncarnationId::new().to_string(), "ep".into())
        .await?;
    assert!(matches!(outcome, LeaseOutcome::Rejected { .. }));
    fixture.close().await
}

#[tokio::test]
#[ignore = "requires a disposable DSQL database with private schemas"]
async fn dsql_view_and_listing_survive_newer_claims_leases_and_reports() -> Result<()> {
    let fixture = Fixture::open(false).await?;
    let repo = fixture.repo();
    let mut node = report(IncarnationId::new(), 1);
    node.data_version = DataVersion(DATA_VERSION.0 + 1);
    repo.record_sighting(&node, &[]).await?;
    own!(
        fixture.pool,
        execute,
        sqlx::query(
            "UPDATE shard_lease SET owner = $1, data_version = $2, lease_expiry = $3,
             held_until = now() + INTERVAL '1 hour' WHERE shard_id = $4",
        )
        .bind(node.node_id.to_string())
        .bind(sql_version() + 1)
        .bind(FAR_EXPIRY)
        .bind(DsqlRunRepository::shard_id_to_uuid(ShardId(0)))
    );
    for finished in [false, true] {
        if finished {
            own!(
                fixture.pool,
                execute,
                sqlx::query(
                    "INSERT INTO store_upgrade (data_version, finished_at) VALUES ($1, now())"
                )
                .bind(sql_version() + 1)
            );
        }
        for expiry in [FREE_SINCE, FAR_EXPIRY] {
            let owner = if expiry == FREE_SINCE {
                "released"
            } else {
                "newer"
            };
            let changed = own!(
                fixture.pool,
                execute,
                sqlx::query(
                    "UPDATE tokeira_control_lease
                     SET data_version = $1, held_until = $2, owner_id = $3
                     WHERE claim_name IN ($4, $5)",
                )
                .bind(sql_version() + 1)
                .bind(expiry)
                .bind(owner)
                .bind(ownership::NAMES[0])
                .bind(ownership::NAMES[1])
            );
            assert_eq!(changed.rows_affected(), 2);
            let rows = repo.upgrade_rows().await?;
            assert_eq!(rows.finished, finished);
            assert!(rows.claim.is_none());
            assert_eq!(rows.sightings[0].data_version, node.data_version);
            assert_eq!(rows.leases[0].data_version, node.data_version);
            assert_eq!(repo.list_bundle_leases().await?, rows.leases);
            assert_eq!(UpgradeView::new(&rows, 1).moved, 1);
        }
    }
    fixture.close().await
}

#[tokio::test]
#[ignore = "requires a disposable DSQL database with private schemas"]
async fn dsql_sweep_retires_only_day_old_streams() -> Result<()> {
    let fixture = Fixture::open(false).await?;
    let repo = fixture.repo();
    let old = IncarnationId::new();
    let recent = IncarnationId::new();
    for (node, age) in [(old, 86_401), (recent, 3_600)] {
        repo.record_sighting(&report(node, 2), &[]).await?;
        fixture.gap(node, age).await?;
    }
    // Both are outside the snapshot window. An earlier stream can write
    // only where the sweep actually removed the row.
    repo.forget_old_sightings().await?;
    assert_eq!(
        repo.record_sighting(&report(old, 1), &[]).await?,
        SightingWrite::Written
    );
    assert_eq!(
        repo.record_sighting(&report(recent, 1), &[]).await?,
        SightingWrite::LaterStream
    );
    fixture.close().await
}

#[derive(Debug)]
struct DelayedControl {
    director: Arc<dyn DsqlConnectionAcquirer>,
    first: AtomicBool,
}

#[async_trait]
impl DsqlConnectionAcquirer for DelayedControl {
    async fn acquire(&self, class: DbClass) -> Result<DsqlPermit> {
        assert_eq!(class, DbClass::Control);
        let first = self.first.swap(false, Ordering::Relaxed);
        // Only advance the local clock while waiting for admission. The
        // database supplies both timestamps in the eventual transaction.
        tokio::time::pause();
        tokio::time::advance(std::time::Duration::from_secs(if first { 3 } else { 8 })).await;
        tokio::time::resume();
        if first {
            return Err(sqlx::Error::Database(Box::new(Conflict)).into());
        }
        self.director.acquire(class).await
    }
}

#[tokio::test]
#[ignore = "requires a disposable DSQL database with private schemas"]
async fn dsql_heartbeat_ages_across_a_retry_and_a_late_permit() -> Result<()> {
    let fixture = Fixture::open(false).await?;
    let repo = fixture.repo();
    let delayed = DsqlRunRepository::new_with_acquirer(
        Arc::new(DelayedControl {
            director: repo.director.clone(),
            first: AtomicBool::new(true),
        }),
        repo.shard_count,
        repo.projection_partition_count,
        repo.conflict_policy,
        repo.lease_duration,
    )?;
    let node = report(IncarnationId::new(), 1);
    delayed.record_sighting(&node, &[]).await?;
    let rows = repo.upgrade_rows().await?;
    let row = &rows.sightings[0];
    assert!(row.heard_since - row.heard_at >= Duration::seconds(11));
    assert!(UpgradeView::new(&rows, 1).places_free.is_empty());
    fixture.close().await
}

#[tokio::test]
#[ignore = "requires a disposable DSQL database with private schemas"]
async fn dsql_view_during_online_preparation() -> Result<()> {
    let fixture = Fixture::open(true).await?;
    let repo = fixture.repo();
    let before = repo.upgrade_rows().await?;
    assert!(!before.prepared && !before.recorded && !before.finished);
    assert_eq!(before.leases.len(), 1);
    {
        let preparing = fixture.prepare();
        tokio::pin!(preparing);
        loop {
            tokio::select! {
                result = &mut preparing => {
                    result?;
                    break;
                }
                snapshot = repo.upgrade_rows() => {
                    let rows = snapshot?;
                    assert_eq!(rows.leases, before.leases);
                    assert!(rows.sightings.is_empty() && !rows.recorded && !rows.finished);
                }
            }
        }
    }
    let after = repo.upgrade_rows().await?;
    assert!(after.prepared && !after.recorded && !after.finished);
    assert_eq!(after.leases, before.leases);
    recording(repo).await?;
    fixture.close().await
}

#[tokio::test]
#[ignore = "requires a disposable DSQL database with private schemas"]
async fn dsql_contact_uses_database_time_and_resets_after_silence() -> Result<()> {
    let fixture = Fixture::open(false).await?;
    let mut node = report(IncarnationId::new(), 1);
    node.heartbeat_age = std::time::Duration::from_secs(7);
    let repo = fixture.repo();
    let started = Instant::now();
    repo.record_sighting(&node, &[]).await?;
    let elapsed = started.elapsed();
    let first = repo.upgrade_rows().await?.sightings.remove(0);
    let age = first.heard_since - first.heard_at;
    assert!(age >= node.heartbeat_age && age <= node.heartbeat_age + elapsed);
    node.heartbeat_age = std::time::Duration::from_secs(60);
    repo.record_sighting(&node, &[]).await?;
    assert_eq!(repo.upgrade_rows().await?.sightings[0], first);
    fixture.gap(node.node_id, 31).await?;
    node.heartbeat_age = std::time::Duration::from_secs(7);
    let started = Instant::now();
    repo.record_sighting(&node, &[]).await?;
    let elapsed = started.elapsed();
    let latest = repo.upgrade_rows().await?.sightings.remove(0);
    assert!(latest.heard_since > first.heard_since);
    let age = latest.heard_since - latest.heard_at;
    assert!(age >= node.heartbeat_age && age <= node.heartbeat_age + elapsed);
    fixture.close().await
}

#[tokio::test]
#[ignore = "requires a disposable DSQL database with private schemas"]
async fn the_finish_is_recorded_once_and_keeps_its_time() -> Result<()> {
    let fixture = Fixture::open(false).await?;
    let time = async || -> Result<OffsetDateTime> {
        Ok(own!(
            fixture.pool,
            fetch_one,
            sqlx::query_scalar("SELECT finished_at FROM store_upgrade WHERE data_version = $1")
                .bind(sql_version())
        ))
    };
    finish_once(fixture.repo()).await?;
    let first = time().await?;
    repeat_finish(fixture.repo()).await?;
    assert_eq!(time().await?, first);
    fixture.close().await
}

#[tokio::test]
#[ignore = "requires a disposable DSQL database with private schemas"]
async fn an_open_row_is_closed() -> Result<()> {
    let fixture = Fixture::open(false).await?;
    own!(
        fixture.pool,
        execute,
        sqlx::query("INSERT INTO store_upgrade (data_version) VALUES ($1)").bind(sql_version())
    );
    finish_once(fixture.repo()).await?;
    fixture.close().await
}

#[tokio::test]
#[ignore = "requires a disposable DSQL database with private schemas"]
async fn two_callers_at_once_record_it_once() -> Result<()> {
    let fixture = Fixture::open(false).await?;
    concurrent_finish(fixture.repo()).await?;
    fixture.close().await
}

#[tokio::test]
#[ignore = "requires a disposable DSQL database with private schemas"]
async fn a_later_releases_open_row_stays_open() -> Result<()> {
    let fixture = Fixture::open(false).await?;
    own!(
        fixture.pool,
        execute,
        sqlx::query("INSERT INTO store_upgrade (data_version) VALUES ($1)").bind(sql_version() + 1)
    );
    finish_once(fixture.repo()).await?;
    let later: Option<OffsetDateTime> = own!(
        fixture.pool,
        fetch_one,
        sqlx::query_scalar("SELECT finished_at FROM store_upgrade WHERE data_version = $1")
            .bind(sql_version() + 1)
    );
    assert_eq!(later, None);
    fixture.close().await
}

#[tokio::test]
#[ignore = "requires a disposable DSQL database with private schemas"]
async fn a_recording_on_the_same_repository_does_not_change_an_open_snapshot() -> Result<()> {
    let fixture = Fixture::open(true).await?;
    fixture.prepare().await?;
    {
        let repo = fixture.repo();
        let (reached, resume) = pause_point::arm(PauseKey::UpgradeLeases);
        let snapshot = repo.upgrade_rows();
        tokio::pin!(snapshot);
        tokio::select! {
            result = &mut snapshot => panic!("snapshot ended before recording: {result:?}"),
            ready = reached => ready?,
        }
        repo.prepare_to_take().await?;
        assert!(repo.upgrade.complete.load(Ordering::Acquire));
        resume.send(()).unwrap();
        assert!(!snapshot.await?.recorded);
        assert!(repo.upgrade_rows().await?.recorded);
    }
    fixture.close().await
}
