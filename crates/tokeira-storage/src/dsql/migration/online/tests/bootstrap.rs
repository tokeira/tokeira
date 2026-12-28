//! Inject a catalog change on one SQLx session. The statement trace must
//! show the retry before any later DDL or fence check on that session.

use super::*;
use crate::dsql::{
    OwnershipAdmissionState,
    control_lease::tests::guard,
    run_repository::control_permit_tests::{Fault, HANG, session},
};

fn lease(name: &str) -> Lease {
    let guard = guard(name, Instant::now());
    Lease {
        repository: ConnectionControlLeaseRepository::new(),
        gate: OwnershipAdmissionGate::for_guard(&guard),
        guard,
    }
}

fn initialize() -> SchemaDecision {
    SchemaDecision::Initialize {
        target: MigrationRunner::compatibility_contract().target_version,
    }
}

#[tokio::test]
async fn coordination_retries_only_the_conflicted_table() {
    let (mut db, script) = session(Fault::Catalog("tokeira_control_lease")).await;
    MigrationRunner::embedded()
        .bootstrap_migration_coordination(&mut db, &initialize())
        .await
        .unwrap();
    script.check(&[
        "schema_version",
        "tokeira_control_lease",
        "tokeira_control_lease",
    ]);
}

#[tokio::test]
async fn owner_bootstrap_retries_the_lease_table() {
    let (mut db, script) = session(Fault::Catalog("tokeira_control_lease")).await;
    ConnectionControlLeaseRepository::new()
        .bootstrap(&mut db)
        .await
        .unwrap();
    script.check(&["tokeira_control_lease", "tokeira_control_lease"]);
}

#[tokio::test]
async fn plain_runners_retry_the_version_table() {
    let (mut db, script) = session(Fault::Catalog("schema_version")).await;
    MigrationRunner::embedded()
        .ensure_schema_version_connection(&mut db)
        .await
        .unwrap();
    script.check(&["schema_version", "schema_version"]);
}

#[tokio::test]
async fn preparation_retries_the_prepared_table() {
    let (mut db, script) = session(Fault::Catalog("prepared_migration")).await;
    db.bootstrap().await.unwrap();
    script.check(&["prepared_migration", "prepared_migration"]);
}

/// The lease is as a call left it that lost its connection.
#[tokio::test]
async fn a_live_preparation_lease_goes_back_to_its_own_start_only() {
    let start = IncarnationId::new();
    let holder = format!("schema-prepare-{start}");
    let prepare = async |owner| {
        let (mut db, script) = session(Fault::HeldPreparation(holder.clone())).await;
        let runner = MigrationRunner::embedded();
        let prepared = runner.prepare_until(&mut db, owner, || true).await;
        (prepared, script)
    };

    let (prepared, script) = prepare(start).await;
    assert!(prepared.expect("its own lease").added.is_empty());
    script.check(&[
        "prefix",
        "BEGIN",
        "lock",
        "take",
        "COMMIT",
        "prefix",
        "renew",
        "fence",
        "prepared_migration",
        "release",
    ]);

    let (refused, script) = prepare(IncarnationId::new()).await;
    let Err(Error::ControlLease(ControlLeaseError::Busy { owner_id, .. })) = refused else {
        panic!("{refused:?}");
    };
    assert_eq!(owner_id, holder);
    script.check(&["prefix", "BEGIN", "lock", "ROLLBACK"]);
}

async fn check_compatibility_bootstrap(decision: SchemaDecision, expected: &[&str]) {
    let (mut db, script) = session(Fault::Catalog("schema_compatibility")).await;
    let mut lease = lease("schema-migration");
    let result = MigrationRunner::embedded()
        .apply_decision(
            &mut db,
            &decision,
            8,
            &lease.repository,
            &mut lease.guard,
            &lease.gate,
        )
        .await;
    assert!(matches!(result, Err(Error::Fenced)), "{result:?}");
    script.check(expected);
}

#[tokio::test]
async fn post_claim_retries_before_checking_the_fence() {
    check_compatibility_bootstrap(
        initialize(),
        &[
            "renew",
            "schema_version",
            "renew",
            "tokeira_control_lease",
            "renew",
            "schema_compatibility",
            "schema_compatibility",
            "fence",
        ],
    )
    .await;
}

#[tokio::test]
async fn legacy_backfill_retries_before_checking_the_fence() {
    check_compatibility_bootstrap(
        SchemaDecision::Compatible {
            current: MINIMUM_SERVED_VERSION,
            legacy_backfill: true,
        },
        &[
            "renew",
            "fence",
            "prefix",
            "schema_compatibility",
            "schema_compatibility",
            "fence",
        ],
    )
    .await;
}

#[tokio::test]
async fn renewal_retries_before_checking_the_fence() {
    let (mut db, script) = session(Fault::Catalog("renew")).await;
    let mut lease = lease(PREPARE_IDENTITY);
    let previous = lease.guard.database_expires_at();
    db.renew(&mut lease).await.unwrap();
    assert!(lease.guard.database_expires_at() > previous);
    script.check(&["renew", "renew", "fence"]);
}

#[tokio::test]
async fn renewal_stops_when_the_retry_finds_no_row() {
    let (mut db, script) = session(Fault::Takeover).await;
    let mut lease = lease(PREPARE_IDENTITY);
    assert!(matches!(db.renew(&mut lease).await, Err(Error::Fenced)));
    assert_eq!(lease.gate.state(), OwnershipAdmissionState::Fenced);
    script.check(&["renew", "renew"]);
}

#[tokio::test]
async fn release_retries_with_the_same_schema_claim() {
    let (mut db, script) = session(Fault::Catalog("release")).await;
    let lease = lease("schema-migration");
    lease
        .repository
        .release(&mut db, &lease.guard, &lease.gate)
        .await
        .unwrap();
    assert_eq!(lease.gate.state(), OwnershipAdmissionState::Closing);
    script.check(&["release", "release"]);
}

#[tokio::test]
async fn release_accepts_takeover_between_attempts() {
    let (mut db, script) = session(Fault::Takeover).await;
    let lease = lease("schema-migration");
    lease
        .repository
        .release(&mut db, &lease.guard, &lease.gate)
        .await
        .unwrap();
    assert_eq!(lease.gate.state(), OwnershipAdmissionState::Fenced);
    script.check(&["release", "release"]);
}

#[tokio::test]
async fn a_release_without_an_answer_ends_as_a_lost_connection() {
    for name in ["schema-migration", PREPARE_IDENTITY] {
        let (mut db, _script) = session(Fault::Silent("release")).await;
        let lease = lease(name);
        // Paused, the clock moves on by itself once only a time limit is left.
        tokio::time::pause();
        let released = tokio::time::timeout(
            HANG,
            lease.repository.release(&mut db, &lease.guard, &lease.gate),
        )
        .await
        .expect("the release must have a limit of its own");
        tokio::time::resume();
        let error = Error::ControlLease(released.unwrap_err());
        assert!(error.lost_connection(), "{error:?}");
        assert!(!error.is_schema_conflict());
        let told = error.with_causes();
        assert!(
            told.contains(&format!("the release of {name} got no answer")),
            "{told}"
        );
    }
}
