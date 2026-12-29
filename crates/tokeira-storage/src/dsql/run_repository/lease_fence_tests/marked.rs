//! Run both releases' statements against one disposable home. A pair of
//! transactions evaluates both predicates before either transaction commits.

use anyhow::{Result, ensure};
use proptest::prelude::TestCaseError;
use sqlx::{
    ConnectOptions, PgConnection, PgPool, Postgres, QueryBuilder, postgres::PgConnectOptions,
};
use time::OffsetDateTime;
use tokeira_types::data_version::DATA_VERSION;
use uuid::Uuid;

use super::{
    super::leases, DsqlRunRepository, DsqlStore, Fixture, HOME, LeaseRepository, live_property,
};
use crate::{
    LeaseOutcome,
    dsql::{
        DsqlPoolConfig, previous_release as previous, schema_state_for_tests::fixture_statement,
    },
    lease::{AUTOSCALER_LEASE_BUNDLE, FAR_EXPIRY, FREE_SINCE, RELEASED_OWNER},
    lease_model::{OPS, Op, Row, Scenario, Step, TERM, initial_rows, scenarios},
};

fn key() -> Uuid {
    DsqlRunRepository::shard_id_to_uuid(HOME)
}

async fn seed(fixture: &Fixture, input: &Option<Row>) -> Result<()> {
    fixture.clear_lease().await?;
    if let Some(row) = input {
        sqlx::query("INSERT INTO shard_lease (shard_id, owner, epoch, lease_expiry, held_until, data_version, node_endpoint)
                     VALUES ($1, $2, $3, $4, $5, $6, $7)")
            .bind(key()).bind(&row.owner).bind(row.epoch).bind(row.expiry).bind(row.held)
            .bind(row.version).bind(&row.endpoint).execute(&fixture.pool).await?;
    }
    Ok(())
}

async fn read(pool: &PgPool) -> Result<Option<Row>> {
    let row = sqlx::query_as::<_, (Option<String>, i64, OffsetDateTime, Option<OffsetDateTime>, Option<i32>, Option<String>)>(
        "SELECT owner, epoch, lease_expiry, held_until, data_version, node_endpoint FROM shard_lease WHERE shard_id = $1")
        .bind(key()).fetch_optional(pool).await?;
    Ok(
        row.map(|(owner, epoch, expiry, held, version, endpoint)| Row {
            owner,
            epoch,
            expiry,
            held,
            version,
            endpoint,
        }),
    )
}

async fn execute(connection: &mut PgConnection, step: Step) -> Result<bool> {
    let sql = match (step.old, step.op) {
        (true, Op::Insert) => previous::INSERT_LEASE,
        (true, Op::Refresh) => previous::REFRESH_LEASE,
        (true, Op::Take) => previous::TAKE_OVER_LEASE,
        (true, Op::Renew) => previous::RENEW_LEASE,
        (true, Op::Release) => previous::RELEASE_LEASE,
        (false, Op::Insert) => leases::INSERT_LEASE,
        (false, Op::Refresh) => leases::REFRESH_LEASE,
        (false, Op::Take) => leases::TAKE_OVER_LEASE,
        (false, Op::Renew) => leases::RENEW_LEASE,
        (false, Op::Release) => leases::RELEASE_LEASE,
    };
    let version = i32::try_from(DATA_VERSION.0)?;
    let mut query = sqlx::query(sql).bind(key()).bind(step.owner);
    match step.op {
        Op::Release => {
            query = query.bind(step.epoch);
            if !step.old {
                query = query
                    .bind(version)
                    .bind(RELEASED_OWNER)
                    .bind(FAR_EXPIRY)
                    .bind(FREE_SINCE);
            }
        }
        Op::Renew => {
            let result = query
                .bind(step.now + TERM)
                .bind(step.endpoint())
                .bind(step.epoch)
                .execute(connection)
                .await?;
            return Ok(result.rows_affected() == 1);
        }
        Op::Insert | Op::Refresh | Op::Take => {
            query = query.bind(step.now + TERM);
            if !step.old {
                query = query.bind(version);
            }
            query = query.bind(step.endpoint());
            if step.op != Op::Insert {
                query = query.bind(step.now);
            }
            if !step.old {
                query = query.bind(FAR_EXPIRY);
            }
        }
    }
    Ok(query.fetch_optional(connection).await?.is_some())
}

async fn sequence(fixture: &Fixture, case: Scenario) -> Result<()> {
    let mut row = case.initial;
    seed(fixture, &row).await?;
    let mut connection = fixture.pool.acquire().await?;
    for step in case.steps {
        let next = step.write(&row);
        let written = execute(&mut connection, step).await?;
        ensure!(
            written == next.is_some(),
            "unexpected match for {step:?} on {row:?}"
        );
        if next.is_some() {
            row = next;
        }
        let actual = read(&fixture.pool).await?;
        ensure!(actual == row, "{step:?} left {actual:?}, expected {row:?}");
    }
    Ok(())
}

// Feature: online-upgrades, Property 1: No statement of 0.9.1 takes a marked lease or a marked claim
#[test]
fn dsql_mixed_lease_statements_match_the_model() {
    live_property(scenarios(), 100, |runtime, fixture, case| {
        runtime
            .block_on(sequence(fixture, case))
            .map_err(|err| TestCaseError::fail(format!("{err:#}")))
    });
}

async fn race(fixture: &Fixture, input: &Option<Row>, first: Step, second: Step) -> Result<()> {
    seed(fixture, input).await?;
    let mut a = fixture.pool.begin().await?;
    let mut b = fixture.pool.begin().await?;
    let left = first.write(input);
    let right = second.write(input);
    assert_eq!(execute(&mut a, first).await?, left.is_some());
    assert_eq!(execute(&mut b, second).await?, right.is_some());
    a.commit().await?;
    // With no first write the second is the only possible writer. A predicate
    // that missed on its snapshot cannot start matching at commit.
    let expected = match b.commit().await {
        Ok(()) => {
            ensure!(
                left.is_none() || right.is_none(),
                "both transactions wrote the lease"
            );
            left.or(right).or_else(|| input.clone())
        }
        Err(err) if DsqlRunRepository::is_serialization_failure(&err) && left.is_some() => left,
        Err(err) => return Err(err.into()),
    };
    assert_eq!(
        read(&fixture.pool).await?,
        expected,
        "{first:?} then {second:?} on {input:?}"
    );
    Ok(())
}

#[tokio::test]
async fn dsql_all_statement_pairs_in_both_commit_orders() -> Result<()> {
    let Some(fixture) = Fixture::connect().await? else {
        return Ok(());
    };
    for row in initial_rows() {
        for old in OPS {
            for new in OPS {
                let earlier = Step::at_base(old, true);
                let current = Step::at_base(new, false);
                race(&fixture, &row, earlier, current).await?;
                race(&fixture, &row, current, earlier).await?;
            }
        }
    }
    // Standalone retirement names the old holder it read. Both writes
    // match on this snapshot, so the second must fail with 40001.
    let old = Step::at_base(Op::Insert, true);
    let mut live = old.write(&None).unwrap();
    live.epoch = old.epoch;
    let input = Some(live);
    let retire = Step {
        old: false,
        op: Op::Release,
        ..old
    };
    for op in [Op::Refresh, Op::Renew] {
        let writer = Step { op, ..old };
        race(&fixture, &input, retire, writer).await?;
        race(&fixture, &input, writer, retire).await?;
    }
    fixture.clear_lease().await
}

#[tokio::test]
async fn dsql_controller_lists_leases_through_preparation() -> Result<()> {
    let Ok(url) = std::env::var("TOKEIRA_DSQL_TEST_DATABASE_URL") else {
        return Ok(());
    };
    // Only a UUID-derived schema name enters the DDL. No other suite's
    // shard_lease table can be changed by this test.
    let schema = format!("lease_list_{}", Uuid::new_v4().simple());
    let admin = PgPool::connect(&url).await?;
    fixture_statement(&admin, async |db| {
        QueryBuilder::<Postgres>::new("CREATE SCHEMA ")
            .push(&schema)
            .build()
            .execute(db)
            .await
    })
    .await?;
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
    let repo = store.run_repository();
    let mut permit = repo.director.acquire(crate::DbClass::Control).await?;
    let actual: String = sqlx::query_scalar("SELECT current_schema()")
        .fetch_one(permit.connection()?)
        .await?;
    drop(permit);
    ensure!(
        actual == schema,
        "lease test repository is outside its schema"
    );
    let actual: String = fixture_statement(&pool, async |db| {
        sqlx::query_scalar("SELECT current_schema()")
            .fetch_one(db)
            .await
    })
    .await?;
    ensure!(
        actual == schema,
        "lease test connection is outside its schema"
    );
    fixture_statement(&pool, async |db| {
        sqlx::query(include_str!("../../../../migrations/V002__shard_lease.sql"))
            .execute(db)
            .await
    })
    .await?;
    let id = AUTOSCALER_LEASE_BUNDLE;
    let LeaseOutcome::Acquired { epoch } = retry_serialization!(3, {
        repo.try_acquire_bundle(id, "leader".into(), "ep".into())
            .await
    })?
    else {
        anyhow::bail!("expected autoscaler leadership")
    };
    assert!(matches!(
        repo.renew_bundle(id, "leader".into(), epoch, "ep".into(), None)
            .await?,
        LeaseOutcome::Renewed { .. }
    ));
    repo.relinquish_bundle(id, "leader".into(), epoch).await?;
    let expiry = Step::at_base(Op::Insert, true).now;
    fixture_statement(&pool, async |db| {
        sqlx::query(previous::INSERT_LEASE)
            .bind(key())
            .bind("earlier")
            .bind(expiry)
            .bind("ep")
            .execute(db)
            .await
    })
    .await?;
    for ddl in [
        include_str!("../../../../migrations/V145__shard_lease_held_until.sql"),
        include_str!("../../../../migrations/V146__shard_lease_data_version.sql"),
    ] {
        let rows = repo.list_bundle_leases().await?;
        assert!(
            rows.iter()
                .any(|r| r.bundle_id == HOME && !r.is_marked() && r.lease_until == expiry)
        );
        assert!(
            rows.iter()
                .any(|r| r.bundle_id == id && !r.is_marked() && r.owner_node_id.is_none())
        );
        fixture_statement(&pool, async |db| sqlx::query(ddl).execute(db).await).await?;
    }
    fixture_statement(&pool, async |db| {
        sqlx::query(include_str!(
            "../../../../migrations/V001__schema_version.sql"
        ))
        .execute(db)
        .await
    })
    .await?;
    // Different pooled sessions can each need a catalog refresh after DDL.
    for mark in [None, Some(i32::try_from(DATA_VERSION.0)? - 1)] {
        fixture_statement(&pool, async |db| {
            sqlx::query("UPDATE shard_lease SET data_version = $2 WHERE shard_id = $1")
                .bind(key())
                .bind(mark)
                .execute(db)
                .await
        })
        .await?;
        for failure in [
            retry_serialization!(3, {
                repo.try_acquire_bundle(HOME, "next".into(), "ep".into())
                    .await
            })
            .unwrap_err(),
            retry_serialization!(3, {
                repo.relinquish_bundle(HOME, "earlier".into(), tokeira_types::ShardEpoch(1))
                    .await
            })
            .unwrap_err(),
        ] {
            assert!(
                matches!(
                    failure.downcast_ref::<crate::dsql::SchemaCompatibilityError>(),
                    Some(crate::dsql::SchemaCompatibilityError::MigrationRequired { .. })
                ),
                "marked {mark:?}: {failure}"
            );
        }
    }
    let version =
        i32::try_from(crate::dsql::MigrationRunner::compatibility_contract().target_version)?;
    fixture_statement(&pool, async |db| {
        sqlx::query(
        "INSERT INTO schema_version (version, name, checksum) VALUES ($1, 'fixture', 'fixture')",
    )
    .bind(version)
    .execute(db).await
    })
    .await?;
    repo.relinquish_bundle(HOME, "earlier".into(), tokeira_types::ShardEpoch(1))
        .await?;
    for _ in 0..2 {
        let rows = repo.list_bundle_leases().await?;
        assert!(rows.iter().any(|r| r.bundle_id == HOME
            && r.data_version == DATA_VERSION
            && r.is_free()
            && r.lease_until == FREE_SINCE));
    }
    store.shutdown().await?;
    fixture_statement(&pool, async |db| {
        sqlx::query("DROP TABLE schema_version").execute(db).await
    })
    .await?;
    pool.close().await;
    fixture_statement(&admin, async |db| {
        QueryBuilder::<Postgres>::new("DROP TABLE ")
            .push(&schema)
            .push(".shard_lease")
            .build()
            .execute(db)
            .await
    })
    .await?;
    fixture_statement(&admin, async |db| {
        QueryBuilder::<Postgres>::new("DROP SCHEMA ")
            .push(&schema)
            .build()
            .execute(db)
            .await
    })
    .await?;
    Ok(())
}
