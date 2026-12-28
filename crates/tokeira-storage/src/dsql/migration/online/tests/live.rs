//! Both transactions write before either commits. Only a
//! disposable database may be rewound to the prepared prefix between cases.

use std::sync::Once;

use anyhow::{Context as _, Result, ensure};
use uuid::Uuid;

use super::*;
use crate::dsql::{
    EMBEDDED_OWNER, OWNER_ADMISSION_MARGIN, OWNER_LEASE_DURATION, TOKEIRAD_IDENTITY,
    TOKEIRAD_OWNER,
    control_lease::{
        ClaimSession,
        ownership::{ClaimsLook, request_handover, take, version_number},
    },
    previous_release as old,
};

#[derive(Clone, Copy, Debug)]
enum Contender {
    Missing,
    Free,
    Expired,
    Renew,
    Release,
    Recorder,
    Embedded,
}

#[allow(clippy::disallowed_methods)] // This disposable database has no reservoir or director.
async fn setup(db: &mut PgConnection) -> Result<()> {
    let empty: bool = sqlx::query_scalar(
        "SELECT count(*) = 0 FROM information_schema.tables WHERE table_schema = current_schema()",
    )
    .fetch_one(&mut *db)
    .await?;
    ensure!(empty, "refusing to change a nonempty database");
    // Only the schema and claim tables participate in this concurrency
    // probe. The full migration path has its own disposable database test.
    for ddl in [
        include_str!("../../../../../migrations/V001__schema_version.sql"),
        include_str!("../../../../../migrations/V002__shard_lease.sql"),
        include_str!("../../../../../migrations/V066__schema_compatibility.sql"),
        include_str!("../../../../../migrations/V067__tokeira_control_lease.sql"),
        include_str!("../../../../../migrations/V147__tokeira_control_lease_held_until.sql"),
        include_str!("../../../../../migrations/V148__tokeira_control_lease_data_version.sql"),
        include_str!("../../../../../migrations/V152__tokeira_control_lease_holder_release.sql"),
        include_str!(
            "../../../../../migrations/V153__tokeira_control_lease_handover_requested_by.sql"
        ),
        include_str!(
            "../../../../../migrations/V154__tokeira_control_lease_handover_requested_at.sql"
        ),
        PREPARED_MIGRATION_SQL,
    ] {
        sqlx::query(ddl).execute(&mut *db).await?;
    }
    sqlx::query("INSERT INTO shard_lease (shard_id, epoch, lease_expiry) VALUES ($1, 1, now())")
        .bind(Uuid::new_v4())
        .execute(&mut *db)
        .await?;
    let mut tx = db.begin().await?;
    for migration in MigrationRunner::embedded().discover()? {
        let sql = if migration.version <= MINIMUM_SERVED_VERSION {
            "INSERT INTO schema_version (version, name, checksum) VALUES ($1,$2,$3)"
        } else {
            "INSERT INTO prepared_migration (version, name, checksum, prepared_at) VALUES ($1,$2,$3,now())"
        };
        sqlx::query(sql)
            .bind(i32::try_from(migration.version)?)
            .bind(migration.name)
            .bind(migration.checksum)
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    Ok(())
}

async fn insert_old(db: &mut PgConnection, name: &str, identity: &str) -> Result<()> {
    sqlx::query(old::INSERT_CLAIM_SQL)
        .bind(name)
        .bind(identity)
        .bind(identity)
        .execute(db)
        .await?;
    Ok(())
}

async fn acquire_old(db: &mut PgConnection) -> Result<()> {
    let (id, arn, owner, fence, expires_at, now) = sqlx::query_as::<
        _,
        (
            String,
            String,
            Option<String>,
            i64,
            OffsetDateTime,
            OffsetDateTime,
        ),
    >(old::LOCK_CLAIM_SQL)
    .bind(TOKEIRAD_OWNER)
    .fetch_one(&mut *db)
    .await?;
    ensure!(
        id == TOKEIRAD_IDENTITY
            && arn == TOKEIRAD_IDENTITY
            && (owner.is_none() || expires_at <= now)
    );
    sqlx::query(old::ACQUIRE_CLAIM_SQL)
        .bind(TOKEIRAD_OWNER)
        .bind("previous")
        .bind(fence + 1)
        .bind(60_000_i64)
        .bind(fence)
        .fetch_one(db)
        .await?;
    Ok(())
}

#[allow(clippy::disallowed_methods)] // The two test connections belong to the fixture, outside the reservoir.
async fn race(
    a: &mut PgConnection,
    b: &mut PgConnection,
    contender: Contender,
    record_first: bool,
) -> Result<()> {
    sqlx::query("DELETE FROM schema_compatibility")
        .execute(&mut *a)
        .await?;
    sqlx::query("DELETE FROM schema_version WHERE version > $1")
        .bind(i32::try_from(MINIMUM_SERVED_VERSION)?)
        .execute(&mut *a)
        .await?;
    sqlx::query("DELETE FROM tokeira_control_lease")
        .execute(&mut *a)
        .await?;
    if !matches!(contender, Contender::Missing) {
        insert_old(a, TOKEIRAD_OWNER, TOKEIRAD_IDENTITY).await?;
    }
    let held = matches!(contender, Contender::Renew | Contender::Release);
    if held || matches!(contender, Contender::Expired) {
        let mut tx = a.begin().await?;
        acquire_old(&mut tx).await?;
        tx.commit().await?;
        if !held {
            sqlx::query("UPDATE tokeira_control_lease SET expires_at = now() - INTERVAL '6 minutes' WHERE claim_name = $1")
                .bind(TOKEIRAD_OWNER).execute(&mut *a).await?;
        }
    }
    if matches!(contender, Contender::Embedded) {
        insert_old(a, EMBEDDED_OWNER, "cluster").await?;
    }

    let runner = MigrationRunner::embedded();
    let mut record = a.begin().await?;
    let mut other = b.begin().await?;
    let result = runner.record_in(&mut record, None, &Once::new()).await;
    match contender {
        Contender::Missing => insert_old(&mut other, TOKEIRAD_OWNER, TOKEIRAD_IDENTITY).await?,
        Contender::Free | Contender::Expired => acquire_old(&mut other).await?,
        Contender::Renew => {
            sqlx::query(old::RENEW_CLAIM_SQL)
                .bind(TOKEIRAD_OWNER)
                .bind("previous")
                .bind(1_i64)
                .bind(60_000_i64)
                .fetch_one(&mut *other)
                .await?;
        }
        Contender::Release => {
            let changed = sqlx::query(old::RELEASE_CLAIM_SQL)
                .bind(TOKEIRAD_OWNER)
                .bind("previous")
                .bind(1_i64)
                .execute(&mut *other)
                .await?;
            ensure!(changed.rows_affected() == 1);
        }
        Contender::Recorder => {
            runner.record_in(&mut other, None, &Once::new()).await?;
        }
        Contender::Embedded => {
            let request = ControlLeaseAcquireRequest {
                claim_name: EMBEDDED_OWNER.into(),
                holder_release: Some("1.0.0"),
                cluster: ControlLeaseClusterIdentity {
                    cluster_id: "cluster".into(),
                    cluster_arn: "cluster".into(),
                },
                owner_id: "engine".into(),
                lease_duration: OWNER_LEASE_DURATION,
                admission_margin: OWNER_ADMISSION_MARGIN,
                acquire_deadline: Instant::now() + Duration::from_secs(30),
            };
            take(&mut other, &request, 60_000, &Default::default()).await?;
        }
    }
    if held {
        ensure!(matches!(result, Err(Error::ClaimHeld { .. })));
        if record_first {
            record.rollback().await?;
            other.commit().await?;
        } else {
            other.commit().await?;
            record.rollback().await?;
        }
    } else {
        ensure!(result?.added > 0);
        let (winner, loser) = if record_first {
            (record, other)
        } else {
            (other, record)
        };
        winner.commit().await?;
        let error = loser.commit().await.expect_err(
            "Both transactions committed despite the shared claim lock. Recording must exclude a competing claim or recording.",
        );
        ensure!(
            crate::dsql::DsqlRunRepository::is_serialization_failure(&error),
            "Expected a serialization failure from the losing commit, got {error:?}"
        );
    }
    let complete = !held && (record_first || matches!(contender, Contender::Recorder));
    let marks: i64 = sqlx::query_scalar("SELECT count(*) FROM tokeira_control_lease WHERE data_version IS NOT NULL AND expires_at = $1")
        .bind(crate::lease::FAR_EXPIRY).fetch_one(&mut *a).await?;
    let head: i32 = sqlx::query_scalar("SELECT max(version) FROM schema_version")
        .fetch_one(&mut *a)
        .await?;
    assert_eq!(marks, if complete { 2 } else { 0 });
    assert_eq!(
        head as u32,
        if complete {
            MigrationRunner::compatibility_contract().target_version
        } else {
            MINIMUM_SERVED_VERSION
        }
    );
    Ok(())
}

async fn prepared_store() -> Result<(PgConnection, PgConnection)> {
    let url = std::env::var("TOKEIRA_DSQL_PREPARE_TEST_DATABASE_URL")
        .context("set the disposable database URL")?;
    ensure!(
        std::env::var("TOKEIRA_DSQL_PREPARE_TEST_ACK").as_deref()
            == Ok("MIGRATE_DISPOSABLE_EMPTY_DATABASE")
    );
    let mut a = PgConnection::connect(&url).await?;
    setup(&mut a).await?;
    let b = PgConnection::connect(&url).await?;
    Ok((a, b))
}

fn request(name: &str, id: &str, owner: &str) -> ControlLeaseAcquireRequest {
    ControlLeaseAcquireRequest {
        claim_name: name.into(),
        holder_release: Some("1.0.0"),
        cluster: ControlLeaseClusterIdentity {
            cluster_id: id.into(),
            cluster_arn: id.into(),
        },
        owner_id: owner.into(),
        lease_duration: OWNER_LEASE_DURATION,
        admission_margin: OWNER_ADMISSION_MARGIN,
        acquire_deadline: Instant::now() + Duration::from_secs(30),
    }
}

#[tokio::test]
#[ignore = "needs an acknowledged disposable empty DSQL database"]
#[allow(clippy::disallowed_methods)] // Two private sessions hold overlapping snapshots outside the reservoir.
async fn dsql_different_kinds_of_take_conflict_in_both_commit_orders() -> Result<()> {
    let (mut a, mut b) = prepared_store().await?;
    for listener_first in [false, true] {
        for early_commits_first in [false, true] {
            sqlx::query("DELETE FROM tokeira_control_lease")
                .execute(&mut a)
                .await?;
            let mut requests = [
                request(TOKEIRAD_OWNER, TOKEIRAD_IDENTITY, "node"),
                request(EMBEDDED_OWNER, "cluster", "engine"),
            ];
            if !listener_first {
                requests.reverse();
            }
            let [first, second] = requests;
            // Commit each initial insert separately, exactly as acquire does.
            // Only the later transaction can see both rows.
            a.insert(&first).await?;
            let mut early = a.begin().await?;
            take(&mut early, &first, 60_000, &Default::default()).await?;
            b.insert(&second).await?;
            let mut later = b.begin().await?;
            take(&mut later, &second, 60_000, &Default::default()).await?;
            let (winner, loser, owner, retry) = if early_commits_first {
                (early, later, first.owner_id, second)
            } else {
                (later, early, second.owner_id, first)
            };
            winner.commit().await?;
            let error = loser
                .commit()
                .await
                .expect_err("DSQL let two standalone owners in. Both takes committed despite the shared claim lock");
            ensure!(
                crate::dsql::DsqlRunRepository::is_serialization_failure(&error),
                "expected a serialization failure on the losing take, got {error}"
            );
            let result = ConnectionControlLeaseRepository::new()
                .acquire(&mut a, &retry)
                .await;
            ensure!(
                matches!(result, Err(crate::dsql::ControlLeaseError::Busy { owner_id, .. }) if owner_id == owner)
            );
        }
    }
    Ok(())
}

#[tokio::test]
#[ignore = "needs an acknowledged disposable empty DSQL database"]
async fn dsql_recording_races_claim_writers_in_both_orders() -> Result<()> {
    let (mut a, mut b) = prepared_store().await?;
    let leases = ConnectionControlLeaseRepository::new();
    let mut guard = leases
        .acquire(&mut a, &request(TOKEIRAD_OWNER, TOKEIRAD_IDENTITY, "node"))
        .await?;
    let gate = OwnershipAdmissionGate::for_guard(&guard);
    let peer_exists: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM tokeira_control_lease WHERE claim_name = $1)",
    )
    .bind(EMBEDDED_OWNER)
    .fetch_one(&mut a)
    .await?;
    ensure!(!peer_exists);
    let runner = MigrationRunner::embedded();
    let own = OwnershipClaim::from(&guard);
    ensure!(runner.record_prepared(&mut b, Some(&own)).await?.added > 0);
    leases
        .renew(
            &mut a,
            &mut guard,
            OWNER_LEASE_DURATION,
            OWNER_ADMISSION_MARGIN,
            &gate,
        )
        .await?;
    let (legacy, real): (OffsetDateTime, OffsetDateTime) = sqlx::query_as(
        "SELECT expires_at, held_until FROM tokeira_control_lease WHERE claim_name = $1",
    )
    .bind(TOKEIRAD_OWNER)
    .fetch_one(&mut a)
    .await?;
    ensure!(
        legacy == crate::lease::FAR_EXPIRY && real == guard.database_expires_at() && real < legacy
    );
    leases.release(&mut a, &guard, &gate).await?;
    // As the release before this one would have marked it. A take must leave that.
    let earlier = version_number() - 1;
    let marked =
        sqlx::query("UPDATE tokeira_control_lease SET data_version = $2 WHERE claim_name = $1")
            .bind(EMBEDDED_OWNER)
            .bind(earlier)
            .execute(&mut b)
            .await?;
    ensure!(marked.rows_affected() == 1);
    let embedded = leases
        .acquire(&mut b, &request(EMBEDDED_OWNER, "cluster", "engine"))
        .await?;
    ensure!(embedded.outcome() == crate::dsql::ControlLeaseAcquireOutcome::Clean);
    let taken: (String, String, i32) = sqlx::query_as(
        "SELECT cluster_id, cluster_arn, data_version FROM tokeira_control_lease
         WHERE claim_name = $1",
    )
    .bind(EMBEDDED_OWNER)
    .fetch_one(&mut b)
    .await?;
    ensure!(taken == ("cluster".into(), "cluster".into(), earlier));
    for contender in [
        Contender::Missing,
        Contender::Free,
        Contender::Expired,
        Contender::Renew,
        Contender::Release,
        Contender::Recorder,
        Contender::Embedded,
    ] {
        for first in [false, true] {
            race(&mut a, &mut b, contender, first)
                .await
                .with_context(|| format!("{contender:?}, record first = {first}"))?;
        }
    }
    Ok(())
}

type Handover = (Option<String>, Option<String>, Option<OffsetDateTime>);

async fn handover(db: &mut PgConnection, name: &str) -> Result<Handover> {
    Ok(sqlx::query_as(
        "SELECT holder_release, handover_requested_by, handover_requested_at
         FROM tokeira_control_lease WHERE claim_name = $1",
    )
    .bind(name)
    .fetch_one(db)
    .await?)
}

#[allow(clippy::disallowed_methods)] // The disposable test connection owns this transaction.
async fn previous_holder_keeps_the_request(db: &mut PgConnection) -> Result<()> {
    let before = handover(db, TOKEIRAD_OWNER).await?;
    ensure!(matches!(before, (Some(_), Some(_), Some(_))));
    sqlx::query("UPDATE tokeira_control_lease SET expires_at = now() WHERE claim_name = $1")
        .bind(TOKEIRAD_OWNER)
        .execute(&mut *db)
        .await?;
    // The frozen insert, lock, take, renewal and release are from
    // crates/tokeira-storage/src/dsql/control_lease.rs:39-53 @ v0.9.1.
    insert_old(db, TOKEIRAD_OWNER, TOKEIRAD_IDENTITY).await?;
    let mut tx = db.begin().await?;
    acquire_old(&mut tx).await?;
    tx.commit().await?;
    ensure!(handover(db, TOKEIRAD_OWNER).await? == before);
    let fence: i64 =
        sqlx::query_scalar("SELECT fence_token FROM tokeira_control_lease WHERE claim_name = $1")
            .bind(TOKEIRAD_OWNER)
            .fetch_one(&mut *db)
            .await?;
    sqlx::query(old::RENEW_CLAIM_SQL)
        .bind(TOKEIRAD_OWNER)
        .bind("previous")
        .bind(fence)
        .bind(60_000_i64)
        .fetch_one(&mut *db)
        .await?;
    ensure!(handover(db, TOKEIRAD_OWNER).await? == before);
    let released = sqlx::query(old::RELEASE_CLAIM_SQL)
        .bind(TOKEIRAD_OWNER)
        .bind("previous")
        .bind(fence)
        .execute(&mut *db)
        .await?;
    ensure!(released.rows_affected() == 1);
    ensure!(handover(db, TOKEIRAD_OWNER).await? == before);
    Ok(())
}

#[tokio::test]
#[ignore = "needs an acknowledged disposable empty DSQL database"]
async fn dsql_handover_requests_follow_the_holder() -> Result<()> {
    let (mut a, mut b) = prepared_store().await?;
    let leases = ConnectionControlLeaseRepository::new();
    let claim = request(TOKEIRAD_OWNER, TOKEIRAD_IDENTITY, "node");
    let ask = async |db: &mut PgConnection, owner: &str| {
        request_handover(db, TOKEIRAD_OWNER, owner, "successor").await
    };
    let lease = OWNER_LEASE_DURATION;
    let margin = OWNER_ADMISSION_MARGIN;
    let mut guard = leases.acquire(&mut a, &claim).await?;
    let gate = OwnershipAdmissionGate::for_guard(&guard);
    let seen = leases.look(&mut b, TOKEIRAD_OWNER, &claim.cluster).await?;
    ensure!(
        matches!(seen, ClaimsLook::Held { holder_release: Some(release), .. } if release == "1.0.0")
    );
    ensure!(ask(&mut b, "node").await?);
    let fresh = leases
        .renew(&mut a, &mut guard, lease, margin, &gate)
        .await?;
    ensure!(fresh.as_deref() == Some("successor"));
    sqlx::query(
        "UPDATE tokeira_control_lease SET handover_requested_at = now() - INTERVAL '16 seconds'
         WHERE claim_name = $1",
    )
    .bind(TOKEIRAD_OWNER)
    .execute(&mut b)
    .await?;
    ensure!(
        leases
            .renew(&mut a, &mut guard, lease, margin, &gate)
            .await?
            .is_none()
    );
    previous_holder_keeps_the_request(&mut a).await?;

    for name in [TOKEIRAD_OWNER, EMBEDDED_OWNER] {
        let id = if name == TOKEIRAD_OWNER {
            TOKEIRAD_IDENTITY
        } else {
            "cluster"
        };
        let owner = || request(name, id, "holder");
        let guard = leases.acquire(&mut a, &owner()).await?;
        let gate = OwnershipAdmissionGate::for_guard(&guard);
        let cleared = (Some("1.0.0".to_owned()), None, None);
        ensure!(handover(&mut b, name).await? == cleared);
        ensure!(request_handover(&mut b, name, "holder", "next").await?);
        let (_, by, at) = handover(&mut b, name).await?;
        ensure!(by.as_deref() == Some("next") && at.is_some());
        leases.release(&mut a, &guard, &gate).await?;
        ensure!(!request_handover(&mut b, name, "holder", "gone").await?);
        ensure!(handover(&mut b, name).await? == (None, by, at));
        let guard = leases.acquire(&mut a, &owner()).await?;
        ensure!(!request_handover(&mut b, name, "previous", "gone").await?);
        ensure!(handover(&mut b, name).await? == cleared);
        leases
            .release(&mut a, &guard, &OwnershipAdmissionGate::for_guard(&guard))
            .await?;
    }

    let mut guard = leases
        .acquire(&mut a, &request(TOKEIRAD_OWNER, TOKEIRAD_IDENTITY, "node"))
        .await?;
    let gate = OwnershipAdmissionGate::for_guard(&guard);
    MigrationRunner::embedded()
        .record_prepared(&mut a, Some(&OwnershipClaim::from(&guard)))
        .await?;
    for _ in 0..10 {
        let (asked, renewed) = tokio::join!(
            ask(&mut b, "node"),
            leases.renew(&mut a, &mut guard, lease, margin, &gate),
        );
        ensure!(
            asked.as_ref().is_ok_and(|changed| *changed)
                || asked
                    .as_ref()
                    .is_err_and(ControlLeaseError::is_occ_conflict),
            "{asked:?}"
        );
        renewed?;
    }
    leases.release(&mut a, &guard, &gate).await?;
    ensure!(!ask(&mut b, "released").await?);
    Ok(())
}
