//! Hand-polled processes share a store and clock. Only transaction commit
//! publishes a recorder's private snapshot.

use std::{
    cell::RefCell,
    collections::BTreeSet,
    future::poll_fn,
    pin::Pin,
    rc::Rc,
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
};

use crate::{
    dsql::{
        EXPIRED_TAKEOVER_QUIESCENCE,
        control_lease::ownership::{NAMES, Rows, decide_marks},
    },
    lease::FREE_SINCE,
};
use proptest::prelude::*;
use time::{Duration as DbDuration, OffsetDateTime};
use tracing::field::{Field, Visit};
use tracing_subscriber::{Layer, prelude::*};

mod bootstrap;
mod builds;
mod claims;
mod creation;

use super::*;
use crate::dsql::{
    AppliedMigration, ControlLeaseError, DdlValidator, MINIMUM_SERVED_VERSION,
    SchemaCompatibilityRecord, SchemaIncompatibility, SchemaIncompatibilityCategory,
    control_lease::tests::Conflict,
};

// A spawned engine startup owns the connection across preparation and
// creation. Check the futures here even when only storage is built.
#[test]
fn startup_can_move_between_executor_threads() {
    fn require_send(_: impl Send + 'static) {}
    let _check = |mut connection: PgConnection| {
        require_send(async move {
            let runner = MigrationRunner::embedded();
            runner.prepare(&mut connection).await?;
            runner.apply_connection(&mut connection, 1).await
        });
    };
}

#[test]
fn bootstrap_ddl_is_supported() {
    assert!(DdlValidator::validate(PREPARED_MIGRATION_SQL, "prepared_migration").is_empty());
}

fn row(file: &MigrationFile) -> AppliedMigration {
    AppliedMigration {
        version: file.version,
        name: file.name.clone(),
        checksum: file.checksum.clone(),
    }
}

fn previous() -> SchemaCompatibilityContract {
    SchemaCompatibilityContract {
        tokeira_release: "0.9.1".into(),
        minimum_supported_version: 1,
        target_version: MINIMUM_SERVED_VERSION,
        maximum_readable_version: MINIMUM_SERVED_VERSION,
        // crates/tokeira-storage/schema-contract.toml @ v0.9.1
        migration_set_digest:
            "sha256:d5fa66846856307eea974e78e28100d5b4e5b038a59923a69bfd85a227bc5a18".into(),
    }
}

fn v0_10_0() -> SchemaCompatibilityContract {
    SchemaCompatibilityContract {
        tokeira_release: "0.10.0".into(),
        minimum_supported_version: 1,
        target_version: 155,
        maximum_readable_version: 155,
        // crates/tokeira-storage/schema-contract.toml @ v0.10.0
        migration_set_digest:
            "sha256:05f21cfbf63a3d7eb062e23ae6be808e43ec5e34494d173d7fef5a2779f54cf2".into(),
    }
}

#[derive(Default)]
struct Store {
    observed: SchemaObservation,
    claims: Rows,
    publications: usize,
    marked_lease: bool,
    executed: BTreeSet<u32>,
    catalog: Option<builds::Catalog>,
    clock: u64,
    fence: u64,
    expires: u64,
    /// Whose the hold is until it expires.
    owner: Option<IncarnationId>,
    notes: BTreeSet<u32>,
    bootstrapped: bool,
    fail_ddl: bool,
    lose_release: bool,
    conflicts: usize,
    begin_conflicts: u32,
    note_renewals: u32,
    note_conflicts: u32,
    renewal_conflicts: u32,
    catalog_changed: bool,
}

type Model = Rc<RefCell<Store>>;

fn catalog_conflict() -> sqlx::Error {
    sqlx::Error::Database(Box::new(
        crate::dsql::run_repository::tests::TestDatabaseError {
            code: Some("XX000"),
            message: "system setting has changed (OC002)",
        },
    ))
}

fn served() -> Model {
    served_by(previous())
}

fn served_by(old: SchemaCompatibilityContract) -> Model {
    let files = MigrationRunner::embedded().discover().unwrap();
    Rc::new(RefCell::new(Store {
        observed: SchemaObservation {
            applied_migrations: files
                .iter()
                .take(old.target_version as usize)
                .map(row)
                .collect(),
            compatibility: Some(SchemaCompatibilityRecord {
                schema_version: old.target_version,
                tokeira_release: old.tokeira_release,
                migration_set_digest: old.migration_set_digest,
            }),
            served: true,
            ..Default::default()
        },
        ..Default::default()
    }))
}

fn old_decision(model: &Model) -> SchemaDecision {
    decision_of(&previous(), model)
}

/// What a process of the release with `contract`, which knows only its own migrations,
/// decides at its start.
fn decision_of(contract: &SchemaCompatibilityContract, model: &Model) -> SchemaDecision {
    decision_on(contract, &model.borrow().observed)
}

fn decision_on(
    contract: &SchemaCompatibilityContract,
    observed: &SchemaObservation,
) -> SchemaDecision {
    let mut identities = MigrationRunner::embedded().recognized_identities().unwrap();
    identities.truncate(contract.maximum_readable_version as usize);
    assess_schema_compatibility(
        contract,
        &identities,
        observed,
        SchemaMigrationPolicy::ValidateOnly,
    )
}

async fn step() {
    let mut pending = true;
    poll_fn(|cx| {
        if std::mem::take(&mut pending) {
            cx.waker().wake_by_ref();
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    })
    .await
}

fn poll<F: Future + ?Sized>(job: Pin<&mut F>) -> Poll<F::Output> {
    job.poll(&mut Context::from_waker(Waker::noop()))
}

fn finish<F: Future>(job: F) -> F::Output {
    let mut job = std::pin::pin!(job);
    loop {
        if let Poll::Ready(output) = poll(job.as_mut()) {
            return output;
        }
    }
}

impl Store {
    fn renew(&mut self, token: u64) -> Result<(), Error> {
        if self.fence != token || self.clock >= self.expires {
            return Err(Error::Fenced);
        }
        self.expires = self.clock + SCHEMA_MIGRATION_LEASE_DURATION.unsigned_abs().as_secs();
        Ok(())
    }
}

struct CatalogLease<'a> {
    model: &'a mut Model,
    lease: &'a mut u64,
}

impl BuildLease<builds::Catalog> for CatalogLease<'_> {
    async fn renew_for_build(&mut self, catalog: &mut builds::Catalog) -> Result<(), Error> {
        self.model.borrow_mut().clock += std::mem::take(&mut catalog.elapsed);
        self.model.renew(self.lease).await
    }
}

impl PreparationSession for Model {
    type Lease = u64;
    type Note<'a> = Note<'a>;

    async fn observe(&mut self, _: u32) -> Result<SchemaObservation, Error> {
        step().await;
        Ok(self.borrow().observed.clone())
    }

    async fn acquire(&mut self, owner: IncarnationId) -> Result<u64, Error> {
        step().await;
        let mut store = self.borrow_mut();
        if store.clock < store.expires && store.owner != Some(owner) {
            return Err(Error::ControlLease(ControlLeaseError::Busy {
                owner_id: format!("owner-{}", store.fence),
                expires_at: time::OffsetDateTime::UNIX_EPOCH,
            }));
        }
        store.owner = Some(owner);
        store.fence += 1;
        store.expires = store.clock + SCHEMA_MIGRATION_LEASE_DURATION.unsigned_abs().as_secs();
        Ok(store.fence)
    }

    async fn renew(&mut self, lease: &mut u64) -> Result<(), Error> {
        step().await;
        self.borrow_mut().renew(*lease)
    }

    async fn bootstrap(&mut self) -> Result<(), Error> {
        step().await;
        self.borrow_mut().bootstrapped = true;
        Ok(())
    }

    async fn execute(
        &mut self,
        migration: &MigrationFile,
        builds: &mut IndexBuilds,
        lease: &mut Self::Lease,
    ) -> Result<(), Error> {
        step().await;
        let catalog = self.borrow_mut().catalog.take();
        if let Some(mut catalog) = catalog {
            let result = builds
                .submit(
                    &mut catalog,
                    migration,
                    &mut CatalogLease { model: self, lease },
                )
                .await;
            self.borrow_mut().clock += std::mem::take(&mut catalog.elapsed);
            self.borrow_mut().catalog = Some(catalog);
            result?;
        }
        let mut store = self.borrow_mut();
        assert!(store.bootstrapped);
        if store.fail_ddl {
            return Err(Error::InvalidMetadata("injected".into()));
        }
        store.executed.insert(migration.version);
        Ok(())
    }

    async fn finish_indexes(&mut self, builds: &mut IndexBuilds) -> Result<(), Error> {
        let catalog = self.borrow_mut().catalog.take();
        if let Some(mut catalog) = catalog {
            let result = builds.finish(&mut catalog).await;
            self.borrow_mut().clock += std::mem::take(&mut catalog.elapsed);
            self.borrow_mut().catalog = Some(catalog);
            result?;
        }
        Ok(())
    }

    async fn begin_note(&mut self) -> Result<Self::Note<'_>, Error> {
        step().await;
        if self.borrow().begin_conflicts > 0 {
            self.borrow_mut().begin_conflicts -= 1;
            return Err(Error::Database(sqlx::Error::Database(Box::new(Conflict))));
        }
        Ok(Note {
            model: self,
            expires: 0,
        })
    }

    async fn release(&mut self, lease: &u64) -> Result<(), Error> {
        step().await;
        let mut store = self.borrow_mut();
        if store.fence != *lease {
            return Err(Error::Fenced);
        }
        if store.lose_release {
            return Err(Error::ControlLease(ControlLeaseError::Database(
                sqlx::Error::Io(std::io::ErrorKind::ConnectionReset.into()),
            )));
        }
        store.expires = store.clock;
        Ok(())
    }
}

struct Note<'a> {
    model: &'a Model,
    expires: u64,
}

impl NoteTransaction<u64> for Note<'_> {
    async fn renew_and_check(&mut self, lease: &mut u64) -> Result<(), Error> {
        let mut store = self.model.borrow_mut();
        store.note_renewals += 1;
        let previous = store.expires;
        store.renew(*lease)?;
        self.expires = std::mem::replace(&mut store.expires, previous);
        if std::mem::take(&mut store.catalog_changed) {
            return Err(Error::ControlLease(ControlLeaseError::Database(
                catalog_conflict(),
            )));
        }
        if store.renewal_conflicts > 0 {
            store.renewal_conflicts -= 1;
            return Err(Error::ControlLease(ControlLeaseError::Database(
                sqlx::Error::Database(Box::new(Conflict)),
            )));
        }
        Ok(())
    }

    async fn commit_note(self, migration: &MigrationFile) -> Result<(), Error> {
        let mut store = self.model.borrow_mut();
        if store.note_conflicts > 0 {
            store.note_conflicts -= 1;
            return Err(Error::Database(sqlx::Error::Database(Box::new(Conflict))));
        }
        store.expires = self.expires;
        assert!(store.executed.contains(&migration.version));
        if let Some(catalog) = &store.catalog {
            assert!(catalog.active.is_empty());
        }
        assert!(store.notes.insert(migration.version));
        store.observed.prepared_migrations.push(row(migration));
        Ok(())
    }
}

fn before_note() -> (Model, u64, MigrationFile) {
    let mut model = served();
    let lease = finish(model.acquire(IncarnationId::new())).unwrap();
    let file = MigrationRunner::embedded()
        .discover()
        .unwrap()
        .remove(MINIMUM_SERVED_VERSION as usize);
    model.borrow_mut().executed.insert(file.version);
    (model, lease, file)
}

#[test]
fn catalog_change_during_renewal_restarts_the_entire_note() {
    let (mut model, mut lease, file) = before_note();
    model.borrow_mut().catalog_changed = true;
    finish(model.note(&mut lease, &file)).unwrap();
    assert_eq!(model.borrow().note_renewals, 2);
    assert_eq!(model.borrow().observed.prepared_migrations, [row(&file)]);
}

#[test]
fn note_retries_a_conflict_at_begin_before_renewing() {
    let (mut model, mut lease, file) = before_note();
    model.borrow_mut().begin_conflicts = 1;
    finish(model.note(&mut lease, &file)).unwrap();
    let store = model.borrow();
    assert_eq!(store.note_renewals, 1);
    assert_eq!(store.observed.prepared_migrations, [row(&file)]);
}

#[test]
fn note_renews_on_every_attempt_and_commits_once() {
    let (mut model, mut lease, file) = before_note();
    model.borrow_mut().renewal_conflicts = 1;
    model.borrow_mut().note_conflicts = 2;
    finish(model.note(&mut lease, &file)).unwrap();
    let store = model.borrow();
    assert_eq!(store.note_renewals, 4);
    assert_eq!(store.observed.prepared_migrations, [row(&file)]);
}

#[test]
fn note_returns_the_last_conflict_at_the_migration_limit() {
    let (mut model, mut lease, file) = before_note();
    model.borrow_mut().note_conflicts = DEFAULT_MIGRATION_OCC_RETRIES + 1;
    assert!(
        matches!(finish(model.note(&mut lease, &file)), Err(error) if error.is_schema_conflict())
    );
    let store = model.borrow();
    assert_eq!(store.note_renewals, DEFAULT_MIGRATION_OCC_RETRIES + 1);
    assert!(store.observed.prepared_migrations.is_empty());
}

#[test]
fn note_stops_after_losing_the_lease_between_attempts() {
    let (mut model, mut lease, file) = before_note();
    let store = model.clone();
    store.borrow_mut().note_conflicts = 1;
    let mut job = std::pin::pin!(model.note(&mut lease, &file));
    while store.borrow().note_renewals == 0 {
        assert!(poll(job.as_mut()).is_pending());
    }
    store.borrow_mut().fence += 1;
    assert!(matches!(finish(job), Err(Error::Fenced)));
    assert_eq!(store.borrow().note_renewals, 2);
    assert!(store.borrow().observed.prepared_migrations.is_empty());
}

async fn process(model: Model) -> Result<Prepared, Error> {
    process_until(model, IncarnationId::new(), || false).await
}

async fn process_until(
    mut model: Model,
    owner: IncarnationId,
    stopping: impl Fn() -> bool,
) -> Result<Prepared, Error> {
    MigrationRunner::embedded()
        .prepare_with(&mut model, owner, stopping)
        .await
}

fn steps_to_prepare() -> Vec<u32> {
    MigrationRunner::embedded()
        .discover()
        .unwrap()
        .iter()
        .map(|file| file.version)
        .filter(|version| *version > MINIMUM_SERVED_VERSION)
        .collect()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    // Feature: online-upgrades, Property 4: Preparing the schema carries on where it stopped
    // Each noted step has completed under a valid fence and remains invisible to 0.9.1.
    #[test]
    fn preparation_recovers(schedule in prop::collection::vec((0usize..4, 0u8..16), 1..65)) {
        let model = served();
        let before = model.borrow().observed.clone();
        let mut jobs: Vec<_> = (0..4).map(|_| Box::pin(process(model.clone()))).collect();
        for (index, event) in schedule {
            match event {
                0 => jobs[index] = Box::pin(process(model.clone())),
                1..=3 => model.borrow_mut().clock += SCHEMA_MIGRATION_LEASE_DURATION.unsigned_abs().as_secs(),
                _ => if let Poll::Ready(result) = poll(jobs[index].as_mut()) {
                    assert!(matches!(result, Ok(_) | Err(Error::Fenced | Error::ControlLease(ControlLeaseError::Busy { .. }))));
                    jobs[index] = Box::pin(process(model.clone()));
                }
            }
            assert!(matches!(old_decision(&model), SchemaDecision::Compatible { .. }));
        }
        drop(jobs);
        model.borrow_mut().clock += SCHEMA_MIGRATION_LEASE_DURATION.unsigned_abs().as_secs();
        finish(process(model.clone())).unwrap();
        let expected: Vec<_> = MigrationRunner::embedded().discover().unwrap().iter()
            .filter(|file| file.version > MINIMUM_SERVED_VERSION).map(row).collect();
        let store = model.borrow();
        prop_assert_eq!(&store.observed.prepared_migrations, &expected);
        prop_assert_eq!(&store.observed.applied_migrations, &before.applied_migrations);
        prop_assert_eq!(&store.observed.compatibility, &before.compatibility);
        prop_assert_eq!(&store.executed, &store.notes);
        prop_assert_eq!(store.notes.len(), expected.len());
    }
}

#[test]
fn a_stopped_holder_cannot_note_after_takeover_and_errors_release_promptly() {
    let model = served();
    model.borrow_mut().fail_ddl = true;
    assert!(finish(process(model.clone())).is_err());
    assert_eq!(model.borrow().expires, 0);
    model.borrow_mut().fail_ddl = false;
    let mut stopped = Box::pin(process(model.clone()));
    while model.borrow().executed.is_empty() {
        assert!(poll(stopped.as_mut()).is_pending());
    }
    model.borrow_mut().clock = SCHEMA_MIGRATION_LEASE_DURATION.unsigned_abs().as_secs();
    let mut successor = Box::pin(process(model.clone()));
    let fence = model.borrow().fence;
    while model.borrow().fence == fence {
        assert!(poll(successor.as_mut()).is_pending());
    }
    assert!(matches!(finish(stopped), Err(Error::Fenced)));
    assert!(model.borrow().notes.is_empty());
    assert!(!finish(successor).unwrap().added.is_empty());
    assert!(finish(process(model.clone())).unwrap().added.is_empty());
}

/// The `statements` of every event that has one.
#[derive(Clone, Default)]
struct Statements(Arc<Mutex<Vec<u64>>>);

impl Visit for Statements {
    fn record_u64(&mut self, field: &Field, value: u64) {
        if field.name() == "statements" {
            self.0.lock().unwrap().push(value);
        }
    }

    fn record_debug(&mut self, _: &Field, _: &dyn std::fmt::Debug) {}
}

impl<S: tracing::Subscriber> Layer<S> for Statements {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        event.record(&mut self.clone());
    }
}

#[test]
fn only_a_process_that_prepared_something_says_so() {
    // The late process finds the work done at its first look, or under the
    // lease, or it holds the lease and does the work itself.
    for turns in 0..4 {
        let told = Statements::default();
        let _logging =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(told.clone()));
        let model = served();
        let mut late = Box::pin(process(model.clone()));
        for _ in 0..turns {
            assert!(poll(late.as_mut()).is_pending());
        }
        let first = finish(process(model));
        let added: u64 = [first, finish(late)]
            .into_iter()
            .flatten()
            .map(|prepared| prepared.added.len() as u64)
            .sum();
        assert!(added > 0);
        assert_eq!(*told.0.lock().unwrap(), [added], "after {turns} turns");
    }
}

#[test]
fn a_stop_finishes_the_step_under_way_and_frees_the_lease_at_once() {
    let steps = steps_to_prepare();
    for (index, step) in steps.iter().enumerate() {
        let told = Statements::default();
        let _logging =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(told.clone()));
        let model = served();
        // It comes while the step's statement runs, before the note.
        let stopping = || model.borrow().executed.contains(step);
        let prepared = finish(process_until(model.clone(), IncarnationId::new(), stopping))
            .expect("a stop is no error");
        let done = &steps[..=index];
        let added: Vec<_> = prepared.added.iter().map(|step| step.version).collect();
        assert_eq!(added, done);
        assert!(model.borrow().executed.iter().eq(done));
        assert!(model.borrow().notes.iter().eq(done));
        // Only a stop that came with the last step finds the schema prepared.
        assert_eq!(told.0.lock().unwrap().is_empty(), done.len() < steps.len());

        // No time passes, so only a released lease lets the next one in.
        let next = finish(process(model.clone())).expect("nobody holds the lease");
        assert_eq!(next.added.len(), steps.len() - done.len());
    }
}

#[test]
fn a_stop_before_the_first_step_changes_nothing_and_frees_the_lease() {
    let model = served();
    let stopped = process_until(model.clone(), IncarnationId::new(), || true);
    assert!(finish(stopped).unwrap().added.is_empty());
    assert!(model.borrow().executed.is_empty());
    assert!(!finish(process(model)).unwrap().added.is_empty());
}

#[test]
fn a_start_goes_on_under_its_own_lease_after_losing_its_connection() {
    let model = served();
    let steps = steps_to_prepare();
    let start = IncarnationId::new();
    model.borrow_mut().lose_release = true;
    let after_one_step = || model.borrow().executed.contains(&steps[0]);
    let lost = finish(process_until(model.clone(), start, after_one_step)).unwrap_err();
    assert!(lost.lost_connection(), "{lost:?}");
    model.borrow_mut().lose_release = false;

    // No time passes, so the lease is still held.
    let other = finish(process(model.clone()));
    assert!(
        matches!(
            other,
            Err(Error::ControlLease(ControlLeaseError::Busy { .. }))
        ),
        "{other:?}"
    );
    let rest = finish(process_until(model.clone(), start, || false)).expect("it is its own lease");
    assert_eq!(rest.added.len(), steps.len() - 1);
}

/// The `error` of every warning.
#[derive(Clone, Default)]
struct Warnings(Arc<Mutex<Vec<String>>>);

impl Visit for Warnings {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        if field.name() == "error" {
            self.0.lock().unwrap().push(format!("{value:?}"));
        }
    }
}

impl<S: tracing::Subscriber> Layer<S> for Warnings {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        if *event.metadata().level() == tracing::Level::WARN {
            event.record(&mut self.clone());
        }
    }
}

#[test]
fn a_failed_release_is_told_whether_or_not_the_work_failed() {
    for fail_ddl in [false, true] {
        let told = Warnings::default();
        let _logging =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(told.clone()));
        let model = served();
        model.borrow_mut().fail_ddl = fail_ddl;
        model.borrow_mut().lose_release = true;
        let error = finish(process(model.clone())).unwrap_err();
        if fail_ddl {
            // The caller learns why the work failed, not how the release did.
            assert!(matches!(error, Error::InvalidMetadata(_)), "{error:?}");
        } else {
            // Everything is prepared, and only the connection is gone.
            assert!(error.lost_connection(), "{error:?}");
            assert!(model.borrow().notes.iter().eq(&steps_to_prepare()));
        }
        let told = told.0.lock().unwrap();
        assert_eq!(told.len(), 1, "{told:?}");
        assert!(told[0].contains("connection reset"), "{told:?}");
    }
}

struct Snapshot {
    observed: SchemaObservation,
    claims: Rows,
    now: OffsetDateTime,
}

impl Store {
    fn now(&self) -> OffsetDateTime {
        OffsetDateTime::UNIX_EPOCH
            + DbDuration::days(20000)
            + DbDuration::seconds(self.clock as i64)
    }
}

impl RecordingSession for Model {
    async fn attempt_record(
        &mut self,
        runner: &MigrationRunner,
        own: Option<&OwnershipClaim>,
        warning: &std::sync::Once,
    ) -> Result<Recorded, Error> {
        let base_claims = self.borrow().claims.clone();
        let mut tx = Snapshot {
            observed: self.borrow().observed.clone(),
            claims: base_claims.clone(),
            now: self.borrow().now(),
        };
        let base = tx.observed.applied_migrations.len();
        let result = runner.record_in(&mut tx, own, warning).await?;
        step().await;
        let mut store = self.borrow_mut();
        if std::mem::take(&mut store.catalog_changed) {
            store.conflicts += 1;
            return Err(Error::Database(catalog_conflict()));
        }
        if store.observed.applied_migrations.len() != base || store.claims != base_claims {
            store.conflicts += 1;
            return Err(Error::Database(sqlx::Error::Database(Box::new(Conflict))));
        }
        if result.added > 0 {
            for (name, row) in NAMES.iter().zip(&base_claims) {
                if let Some(row) = row
                    && row.owner.is_some()
                    && row.expiry() != FREE_SINCE
                {
                    if own.is_some_and(|c| c.name == *name) {
                        assert!(row.expiry() > tx.now);
                        assert_eq!(row.owner.as_deref(), own.map(|c| c.owner.as_str()));
                    } else {
                        assert!(row.expiry() + EXPIRED_TAKEOVER_QUIESCENCE <= tx.now);
                    }
                }
            }
            store.observed = tx.observed;
            store.claims = tx.claims;
            store.publications += 1;
        }
        Ok(result)
    }
}

impl RecordingTransaction for Snapshot {
    async fn mark_claims(&mut self, own: Option<&OwnershipClaim>) -> Result<(), Error> {
        for _ in NAMES {
            step().await;
        }
        let marks = decide_marks(&self.claims, own, self.now)?;
        for (slot, mark) in self.claims.iter_mut().zip(marks) {
            step().await;
            *slot = Some(mark);
        }
        Ok(())
    }
    async fn observe(&mut self, _: u32) -> Result<SchemaObservation, Error> {
        step().await;
        Ok(self.observed.clone())
    }
    async fn record(&mut self, migration: &MigrationFile) -> Result<(), Error> {
        step().await;
        self.observed.applied_migrations.push(row(migration));
        Ok(())
    }
    async fn compatibility(
        &mut self,
        contract: &SchemaCompatibilityContract,
        digest: &str,
    ) -> Result<(), Error> {
        step().await;
        self.observed.compatibility = Some(SchemaCompatibilityRecord {
            schema_version: contract.target_version,
            tokeira_release: contract.tokeira_release.clone(),
            migration_set_digest: digest.to_owned(),
        });
        Ok(())
    }
}

// 0.10.0 serves while the tables that came after it are added, and one of its processes may
// have to start again meanwhile. Only the recording ends that.
#[test]
fn a_store_of_0_10_0_gets_the_later_tables_beside_0_10_0() {
    let before = v0_10_0();
    let mut model = served_by(before.clone());
    let files = MigrationRunner::embedded().discover().unwrap();
    let later: Vec<_> = files[before.target_version as usize..]
        .iter()
        .map(row)
        .collect();
    assert!(!later.is_empty());

    let mut new_process = std::pin::pin!(process(model.clone()));
    let prepared = loop {
        assert!(matches!(
            decision_of(&before, &model),
            SchemaDecision::Compatible { .. }
        ));
        if let Poll::Ready(prepared) = poll(new_process.as_mut()) {
            break prepared.unwrap();
        }
    };
    assert_eq!(prepared.added.len(), later.len());
    assert_eq!(model.borrow().observed.prepared_migrations, later);
    assert!(matches!(
        decision_of(&before, &model),
        SchemaDecision::Compatible { .. }
    ));

    let recorded = finish(MigrationRunner::embedded().record_with(&mut model, None)).unwrap();
    assert_eq!(recorded.added, later.len());
    let target = MigrationRunner::compatibility_contract().target_version;
    assert_eq!(
        model.borrow().observed.applied_migrations.len(),
        target as usize
    );
    assert!(matches!(
        decision_of(&before, &model),
        SchemaDecision::Reject(SchemaIncompatibility {
            category: SchemaIncompatibilityCategory::FutureSchema,
            ..
        })
    ));
}

#[test]
fn catalog_change_at_recording_commit_retries_from_a_fresh_snapshot() {
    let mut model = served();
    let expected = finish(process(model.clone())).unwrap().added.len();
    model.borrow_mut().catalog_changed = true;
    let result = finish(MigrationRunner::embedded().record_with(&mut model, None)).unwrap();
    assert_eq!(result.added, expected);
    assert_eq!(model.borrow().conflicts, 1);
    assert_eq!(model.borrow().publications, 1);
}

#[test]
fn recording_is_atomic_retries_the_loser_and_closes_the_previous_release() {
    let mut model = served();
    let runner = MigrationRunner::embedded();
    let before = model.borrow().observed.clone();
    assert!(matches!(
        finish(runner.record_with(&mut model, None)),
        Err(Error::MigrationRequired { .. })
    ));
    assert_eq!(model.borrow().observed, before);
    let count = finish(process(model.clone())).unwrap().added.len();
    let prepared = model.borrow().observed.clone();
    model.borrow_mut().observed.prepared_migrations[0]
        .checksum
        .clear();
    assert!(matches!(
        finish(runner.record_with(&mut model, None)),
        Err(Error::Incompatible(SchemaIncompatibility {
            category: SchemaIncompatibilityCategory::ChecksumMismatch { .. },
            ..
        }))
    ));
    assert_eq!(
        model.borrow().observed.applied_migrations,
        before.applied_migrations
    );
    model.borrow_mut().observed = prepared.clone();
    {
        let mut other = model.clone();
        let mut interrupted = std::pin::pin!(runner.record_with(&mut other, None));
        for _ in 0..count + 3 {
            assert!(poll(interrupted.as_mut()).is_pending());
        }
    }
    assert_eq!(model.borrow().observed, prepared);
    assert!(matches!(
        old_decision(&model),
        SchemaDecision::Compatible { .. }
    ));
    let mut other = model.clone();
    let mut loser = Box::pin(runner.record_with(&mut other, None));
    assert!(poll(loser.as_mut()).is_pending());
    assert_eq!(
        finish(runner.record_with(&mut model, None)).unwrap().added,
        count
    );
    let published = model.borrow().observed.clone();
    assert_eq!(finish(loser).unwrap().added, 0);
    assert_eq!(model.borrow().conflicts, 1);
    assert_eq!(
        finish(runner.record_with(&mut model, None)).unwrap().added,
        0
    );
    assert_eq!(model.borrow().observed, published);
    assert_eq!(
        published.compatibility.unwrap().migration_set_digest,
        MigrationRunner::compatibility_contract().migration_set_digest
    );
    assert!(matches!(
        old_decision(&model),
        SchemaDecision::Reject(SchemaIncompatibility {
            category: SchemaIncompatibilityCategory::FutureSchema,
            ..
        })
    ));
    let mut future = published.applied_migrations.last().unwrap().clone();
    future.version += 1;
    model.borrow_mut().observed.applied_migrations.push(future);
    assert!(matches!(
        finish(runner.record_with(&mut model, None)),
        Err(Error::Incompatible(SchemaIncompatibility {
            category: SchemaIncompatibilityCategory::FutureSchema,
            ..
        }))
    ));
}

#[cfg(feature = "dsql-integration")]
mod live;
