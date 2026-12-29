//! Offline regressions for the production embedded DSQL startup wiring.
//!
//! Only AWS observations, lifecycle time, and the database connection boundary are
//! substituted. Canonical validation, readiness, pool configuration, wake refresh,
//! and report construction use the same functions as a real engine generation.

use std::{
    collections::{BTreeMap, VecDeque},
    io::{self, Write},
    sync::{Arc, Mutex},
};
use tokio::io::{AsyncWriteExt as _, DuplexStream, duplex};
use tracing::instrument::WithSubscriber as _;

use proptest::prelude::*;
use tokeira_config::{
    EmbeddedDsqlLimits, ExistingEmbeddedDsqlConfig, ManagedClusterIntent, ManagedEmbeddedDsqlConfig,
};
use tokeira_managed_dsql::{
    ClusterDescriptorState, ClusterDescriptorStore, ClusterDescriptorV1, ClusterObservation,
    ClusterStatus, CreateClusterRequest, DeleteClusterRequest, DescriptorError, DsqlClientToken,
    DsqlControlError, SetDeletionProtectionRequest,
};

use super::*;
use crate::node_claim::deadline_tests::schema_check;
use tokeira_storage::test_hooks::{StoreFault, repository::backend_fault};

#[derive(Clone, Default)]
struct StartupLog(Arc<Mutex<Vec<u8>>>);

impl Write for StartupLog {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// What a host awaits of an engine stays small. It would otherwise lie in the
/// host's own frame, on a stack that often has no more than 2 MiB.
#[test]
fn a_host_holds_little_of_a_start() {
    fn future<A, F: Future>(_: impl FnOnce(A) -> F) -> usize {
        size_of::<F>()
    }
    let config = size_of::<EmbeddedEngineConfig>();
    let held = [
        ("start_with_config", future(Engine::start_with_config)),
        (
            "start_with_embedded_config",
            future(Engine::start_with_embedded_config),
        ),
        ("prepare_successor", future(Engine::prepare_successor)),
        ("take_over", future(PreparedEngine::take_over)),
        ("close", future(PreparedEngine::close)),
        ("shutdown", future(Engine::shutdown)),
    ];
    for (call, size) in held {
        assert!(
            size <= 4 * 1024,
            "{call} is too large, with a configuration of {config} bytes: {held:?}"
        );
    }
}

async fn phase_error<E: Into<anyhow::Error>>(
    phase: EmbeddedStartupPhase,
    error: E,
) -> EmbeddedEngineStartError {
    startup_phase(Instant::now() + StdDuration::from_secs(30), phase, async {
        Err::<(), _>(error)
    })
    .await
    .unwrap_err()
}

fn incompatible_schema() -> SchemaIncompatibility {
    SchemaIncompatibility {
        observed_version: Some(12),
        minimum_supported_version: 2,
        target_version: 9,
        maximum_readable_version: 10,
        category: SchemaIncompatibilityCategory::FutureSchema,
    }
}

fn conflict() -> SchemaCompatibilityError {
    let error = backend_fault::<()>(StoreFault::SerializationConflict).unwrap_err();
    SchemaCompatibilityError::Database(error.downcast().unwrap())
}

fn busy(owner: &str) -> SchemaCompatibilityError {
    SchemaCompatibilityError::ControlLease(ControlLeaseError::Busy {
        owner_id: owner.to_owned(),
        expires_at: time::OffsetDateTime::UNIX_EPOCH,
    })
}

struct PollPermit(tokio::time::Instant, u32);

impl Drop for PollPermit {
    fn drop(&mut self) {
        assert_eq!(
            self.0,
            tokio::time::Instant::now(),
            "held a connection while waiting"
        );
    }
}

struct Polls<F>(F);

impl<F: FnMut(u32) -> Result<Option<u32>>> ListenerSchemaStore for Polls<F> {
    type Permit = PollPermit;

    async fn acquire(&mut self) -> Result<PollPermit> {
        Ok(PollPermit(tokio::time::Instant::now(), 0))
    }

    async fn assess(&mut self, permit: &mut PollPermit) -> Result<ListenerSchemaAction> {
        permit.1 += 1;
        Ok(match (self.0)(permit.1)? {
            Some(version) => ListenerSchemaAction::Admit(version),
            None => ListenerSchemaAction::Prepare,
        })
    }

    async fn prepare(&mut self, _: &mut PollPermit, _: &CancellationToken) -> Result<()> {
        Ok(())
    }

    fn discard(&mut self, _: PollPermit) {
        unreachable!("no connection was lost");
    }
}

/// The connection is gone, as the release of a lease finds it.
fn lost() -> SchemaCompatibilityError {
    let gone = io::Error::from(io::ErrorKind::ConnectionReset);
    SchemaCompatibilityError::ControlLease(ControlLeaseError::Database(sqlx::Error::Io(gone)))
}

fn no_connection() -> anyhow::Error {
    anyhow!("the pool is empty").context(PersistenceCapacityExhausted)
}

/// A store that gives each round what `rounds` says next: no connection, or one
/// with the result of its check.
struct Rounds<'a> {
    rounds: VecDeque<Result<Result<Option<u32>>>>,
    discarded: &'a std::cell::Cell<u32>,
}

impl ListenerSchemaStore for Rounds<'_> {
    type Permit = Option<Result<Option<u32>>>;

    async fn acquire(&mut self) -> Result<Self::Permit> {
        self.rounds.pop_front().expect("another round").map(Some)
    }

    async fn assess(&mut self, permit: &mut Self::Permit) -> Result<ListenerSchemaAction> {
        Ok(match permit.take().expect("one check")? {
            Some(version) => ListenerSchemaAction::Admit(version),
            None => ListenerSchemaAction::Prepare,
        })
    }

    async fn prepare(&mut self, _: &mut Self::Permit, _: &CancellationToken) -> Result<()> {
        // Everything is prepared, and the release loses the connection.
        Err(lost().into())
    }

    fn discard(&mut self, _: Self::Permit) {
        self.discarded.set(self.discarded.get() + 1);
    }
}

#[tokio::test(start_paused = true)]
async fn listener_looks_again_on_another_connection_after_losing_one() {
    let discarded = &std::cell::Cell::new(0);
    let store = Rounds {
        rounds: VecDeque::from([
            Ok(Err(anyhow::Error::new(lost()).context("reading the ledger"))),
            Ok(Ok(None)),
            Ok(Ok(Some(136))),
        ]),
        discarded,
    };
    let start = tokio::time::Instant::now();
    let version = poll_listener_schema(store, &CancellationToken::new()).await;
    assert_eq!(version.unwrap(), 136);
    assert_eq!(discarded.get(), 2, "lost during a read and a preparation");
    assert_eq!(start.elapsed(), 2 * SCHEMA_PREPARE_POLL_INTERVAL);
}

#[tokio::test(start_paused = true)]
async fn listener_gives_up_after_losing_ten_connections_in_a_row() {
    let discarded = &std::cell::Cell::new(0);
    let store = Rounds {
        rounds: (0..10).map(|_| Ok(Err(lost().into()))).collect(),
        discarded,
    };
    let start = tokio::time::Instant::now();
    let error = poll_listener_schema(store, &CancellationToken::new())
        .await
        .unwrap_err();
    let message = error.to_string();
    for part in ["ten times in a row", "Start the node again", "network"] {
        assert!(message.contains(part), "{message}");
    }
    let cause = error.downcast_ref::<SchemaCompatibilityError>();
    let keeps_it = cause.is_some_and(SchemaCompatibilityError::lost_connection);
    assert!(keeps_it, "{error:#}");
    assert_eq!(start.elapsed(), 9 * SCHEMA_PREPARE_POLL_INTERVAL);
}

/// Each such wait is as long as the one for the claim, so it isn't repeated.
#[tokio::test(start_paused = true)]
async fn listener_gives_up_once_no_connection_came() {
    let discarded = &std::cell::Cell::new(0);
    let store = Rounds {
        rounds: VecDeque::from([Ok(Err(lost().into())), Err(no_connection())]),
        discarded,
    };
    let error = poll_listener_schema(store, &CancellationToken::new())
        .await
        .unwrap_err();
    let message = error.to_string();
    for part in ["no connection", "80 seconds", "Start the node again"] {
        assert!(message.contains(part), "{message}");
    }
    assert!(no_connection_free(&error), "it keeps the cause: {error:#}");
}

/// How long the step under way and the release take.
const GIVING_BACK: StdDuration = StdDuration::from_secs(3);

/// Holds the preparation's lease until a stop ends the preparation.
struct Preparing<'a>(&'a std::cell::Cell<bool>);

impl ListenerSchemaStore for Preparing<'_> {
    type Permit = ();

    async fn acquire(&mut self) -> Result<()> {
        Ok(())
    }

    async fn assess(&mut self, (): &mut ()) -> Result<ListenerSchemaAction> {
        Ok(ListenerSchemaAction::Prepare)
    }

    async fn prepare(&mut self, (): &mut (), stop: &CancellationToken) -> Result<()> {
        self.0.set(true);
        stop.cancelled().await;
        tokio::time::sleep(GIVING_BACK).await;
        self.0.set(false);
        Ok(())
    }

    fn discard(&mut self, (): ()) {
        unreachable!("no connection was lost");
    }
}

/// Poll until a stop that comes after `later`. Returns the step it ended, and
/// how long the poll took.
async fn stop_polling(
    store: impl ListenerSchemaStore,
    later: StdDuration,
) -> (&'static str, StdDuration) {
    let stop = CancellationToken::new();
    let start = tokio::time::Instant::now();
    let polling = async {
        let error = poll_listener_schema(store, &stop).await.unwrap_err();
        let stopped = error.downcast_ref::<StoppedDuringStart>();
        (
            stopped.expect("the stop ends the poll").step,
            start.elapsed(),
        )
    };
    let stopping = async {
        tokio::time::sleep(later).await;
        stop.cancel();
    };
    tokio::join!(polling, stopping).0
}

#[tokio::test(start_paused = true)]
async fn a_stopped_listener_gives_back_the_lease_on_its_preparation() {
    let held = &std::cell::Cell::new(false);
    let later = StdDuration::from_secs(60);
    let ended = stop_polling(Preparing(held), later).await;
    assert_eq!(ended, (PREPARING_SCHEMA, later + GIVING_BACK));
    assert!(!held.get(), "the next start would wait for the lease");
}

#[tokio::test(start_paused = true)]
async fn a_stop_ends_the_wait_for_another_preparation() {
    // Between two polls, so it doesn't wait for the next one.
    let later = SCHEMA_PREPARE_POLL_INTERVAL * 5 / 2;
    let store = Polls(|_: u32| -> Result<Option<u32>> { Err(busy("another").into()) });
    let ended = stop_polling(store, later).await;
    assert_eq!(ended, (CHECKING_SCHEMA, later));
}

#[tokio::test(start_paused = true)]
async fn a_stop_ends_the_wait_for_a_connection_which_the_log_tells() {
    let log = StartupLog::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(move || writer.clone())
        .finish();
    let director = DsqlConnectionDirector::unconnected_for_tests();
    let store = DsqlStore::over_for_tests(Arc::clone(&director))
        .await
        .expect("a store without a connection");
    let contract = MigrationRunner::compatibility_contract();
    let later = StdDuration::from_secs(60);
    let ended = stop_polling(schema_check(&store, &contract), later)
        .with_subscriber(subscriber)
        .await;
    assert_eq!(ended, (CHECKING_SCHEMA, later));
    assert_eq!(director.waiting_for_tests(DbClass::Control), 0);
    let output = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
    let told = output.matches("waiting for a DSQL connection to check the schema");
    assert_eq!(told.count(), 1, "{output}");
}

#[tokio::test(start_paused = true)]
async fn listener_poll_returns_connections_and_logs_each_holder_once() {
    let log = StartupLog::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .json()
        .without_time()
        .with_writer(move || writer.clone())
        .finish();
    let mut replies = [
        Err(busy("one").into()),
        Err(busy("one").into()),
        Err(anyhow::Error::new(conflict()).context("reading the ledger")),
        Err(conflict().into()),
        Err(busy("one").into()),
        Err(busy("two").into()),
        Err(SchemaCompatibilityError::Fenced.into()),
        Err(SchemaCompatibilityError::ControlLease(ControlLeaseError::Fenced).into()),
        Ok(None),
        Ok(Some(136)),
    ]
    .into_iter();
    let start = tokio::time::Instant::now();
    let polls = Polls(|_| replies.next().expect("already admitted"));
    let version = poll_listener_schema(polls, &CancellationToken::new())
        .with_subscriber(subscriber)
        .await
        .unwrap();
    assert_eq!(version, 136);
    assert_eq!(replies.len(), 0);
    assert_eq!(start.elapsed(), 7 * SCHEMA_PREPARE_POLL_INTERVAL);
    let output = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
    assert_eq!(
        output
            .matches("waiting for DSQL schema preparation")
            .count(),
        2
    );
    assert_eq!(
        output
            .matches("waiting after a DSQL schema conflict")
            .count(),
        1
    );
    assert_eq!(output.matches("lost the DSQL preparation lease").count(), 2);
    for owner in ["one", "two"] {
        assert_eq!(output.matches(&format!(r#""holder":"{owner}""#)).count(), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn listener_poll_only_counts_consecutive_conflicts() {
    let mut polls = 0;
    let start = tokio::time::Instant::now();
    let store = Polls(|_: u32| -> Result<Option<u32>> {
        polls += 1;
        assert!(polls <= 39);
        if polls == 19 {
            return Err(busy("other").into());
        }
        Err(conflict().into())
    });
    let error = poll_listener_schema(store, &CancellationToken::new())
        .await
        .unwrap_err();
    assert!(
        error
            .downcast_ref::<SchemaCompatibilityError>()
            .is_some_and(SchemaCompatibilityError::is_schema_conflict)
    );
    assert_eq!(polls, 39);
    let message = error.to_string();
    for part in [
        "ten times in a row",
        "Start the node again",
        "another process",
    ] {
        assert!(message.contains(part), "{message}");
    }
    assert_eq!(start.elapsed(), 19 * SCHEMA_PREPARE_POLL_INTERVAL);
}

#[tokio::test(start_paused = true)]
async fn listener_rechecks_on_the_same_permit_before_waiting() {
    let mut calls = 0;
    let start = tokio::time::Instant::now();
    let store = Polls(|check: u32| -> Result<Option<u32>> {
        assert_eq!(check, calls % 2 + 1);
        calls += 1;
        if check == 1 {
            Err(conflict().into())
        } else if calls == 22 {
            Ok(Some(154))
        } else {
            Ok(None)
        }
    });
    let version = poll_listener_schema(store, &CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(version, 154);
    assert_eq!(start.elapsed(), StdDuration::ZERO);
}

#[tokio::test(start_paused = true)]
async fn listener_poll_stops_immediately_on_admission_or_other_errors() {
    for result in [
        Ok(Some(154)),
        Err(SchemaCompatibilityError::WrongStoreKind.into()),
    ] {
        let admit = result.is_ok();
        let start = tokio::time::Instant::now();
        let mut reply = Some(result);
        let store = Polls(|_| reply.take().expect("unexpected retry"));
        let actual = poll_listener_schema(store, &CancellationToken::new()).await;
        if admit {
            assert_eq!(actual.unwrap(), 154);
        } else {
            assert!(matches!(
                actual
                    .unwrap_err()
                    .downcast_ref::<SchemaCompatibilityError>(),
                Some(SchemaCompatibilityError::WrongStoreKind)
            ));
        }
        assert_eq!(start.elapsed(), StdDuration::ZERO);
    }
}

#[tokio::test]
async fn embedded_confirmation_preserves_completed_work() {
    for outcome in [
        SchemaStartupOutcome::Initialized,
        SchemaStartupOutcome::Migrated,
        SchemaStartupOutcome::MetadataBackfilled,
    ] {
        let result = confirm_embedded_schema(Ok(outcome), async {
            Ok(SchemaDecision::Compatible {
                current: 154,
                legacy_backfill: false,
            })
        })
        .await
        .unwrap();
        assert_eq!(result, (154, outcome));
    }
}

#[derive(Clone, Copy)]
enum FirstCheck {
    Ready,
    Disconnect,
    Conflict,
    Refuse(StoreUpgradeRefusal),
}

#[derive(Clone)]
struct MigrationScript {
    fail_apply: bool,
    first_check: FirstCheck,
    refusal_on_confirmation: Option<StoreUpgradeRefusal>,
    /// The store is served, and its preparation loses the connection.
    lose_preparation: bool,
    /// The pool has one connection, and gets no other before the deadline.
    no_other: bool,
    /// When the start's time is over, which is how long it waits for either.
    deadline: Instant,
    final_read: SchemaDecision,
    events: Arc<Mutex<Vec<&'static str>>>,
}

struct MigrationConnection {
    script: MigrationScript,
    client: DuplexStream,
    peer: Option<DuplexStream>,
}

impl EmbeddedSchemaConnections for MigrationScript {
    type Permit = MigrationConnection;

    async fn connection(&self, deadline: Instant) -> Result<Self::Permit> {
        assert_eq!(deadline, self.deadline);
        let mut events = self.events.lock().unwrap();
        assert!(
            events.is_empty() || matches!(events.last(), Some(&"drop")),
            "only one control permit"
        );
        if self.no_other && !events.is_empty() {
            events.push("empty");
            let phase = EmbeddedStartupPhase::Schema;
            return Err(EmbeddedEngineStartError::DeadlineExceeded { phase }.into());
        }
        events.push("acquire");
        let (client, peer) = duplex(64);
        Ok(MigrationConnection {
            script: self.clone(),
            client,
            peer: Some(peer),
        })
    }
}

impl Drop for MigrationConnection {
    fn drop(&mut self) {
        self.script.events.lock().unwrap().push("drop");
    }
}

impl EmbeddedSchemaPermit for MigrationConnection {
    type Claim = ();

    async fn attempt(
        &mut self,
        _: &MigrationRunner,
        _: &SchemaCompatibilityContract,
        _: &ResolvedCluster,
        policy: SchemaMigrationPolicy,
        shard_count: u32,
        _: Instant,
    ) -> Result<EmbeddedSchemaAttempt<()>> {
        assert_eq!(policy, SchemaMigrationPolicy::Automatic);
        assert_eq!(shard_count, 8);
        self.script.events.lock().unwrap().push("check");
        let result = match self.script.first_check {
            FirstCheck::Ready => Ok(Ok(())),
            FirstCheck::Refuse(reason) => Ok(Err(reason)),
            FirstCheck::Conflict => Err(conflict()),
            FirstCheck::Disconnect => {
                drop(self.peer.take());
                Err(SchemaCompatibilityError::Database(sqlx::Error::Io(
                    io::ErrorKind::ConnectionReset.into(),
                )))
            }
        };
        let decision = SchemaDecision::Migrate { from: 0, to: 1 };
        let step = embedded_schema_step(&decision, async { result }).await?;
        if let ControlFlow::Break(attempt) = step {
            return Ok(attempt);
        }
        if matches!(self.script.final_read, SchemaDecision::Prepared { .. })
            && !self.script.lose_preparation
        {
            self.script.events.lock().unwrap().push("prepare");
            return Ok(EmbeddedSchemaAttempt::Confirm(Ok(
                SchemaStartupOutcome::Prepared,
            )));
        }
        self.client.write_all(b"migrate").await?;
        self.script.events.lock().unwrap().push("apply");
        if self.script.lose_preparation {
            drop(self.peer.take());
            return Ok(EmbeddedSchemaAttempt::Confirm(Err(lost())));
        }
        let applied = if self.script.fail_apply {
            Err(SchemaCompatibilityError::Fenced)
        } else {
            Ok(SchemaStartupOutcome::Migrated)
        };
        Ok(EmbeddedSchemaAttempt::Claimed { claim: (), applied })
    }

    async fn release(&mut self, (): ()) -> Result<()> {
        self.script.events.lock().unwrap().push("release");
        drop(self.peer.take());
        self.client
            .write_all(b"release")
            .await
            .map_err(sqlx::Error::Io)
            .map_err(ControlLeaseError::from)?;
        Ok(())
    }

    fn mark_bad(&mut self) {
        self.script.events.lock().unwrap().push("mark_bad");
    }

    async fn validate(
        &mut self,
        _: &MigrationRunner,
        _: &SchemaCompatibilityContract,
    ) -> Result<SchemaDecision> {
        self.client.write_all(b"validate").await?;
        self.script.events.lock().unwrap().push("validate");
        Ok(self.script.final_read.clone())
    }

    async fn recheck(&mut self, version: u32, count: u32) -> Result<()> {
        assert_eq!(version, assessed_version(&self.script.final_read));
        assert_eq!(count, 8);
        self.client.write_all(b"check").await?;
        self.script.events.lock().unwrap().push("recheck");
        if let Some(reason) = self.script.refusal_on_confirmation {
            return Err(EmbeddedEngineStartError::StoreUpgrade(reason).into());
        }
        Ok(())
    }
}

#[tokio::test]
async fn embedded_upgrade_check_confirms_database_errors_but_never_a_refusal() {
    let reason = StoreUpgradeRefusal::Conversion("placement");
    for (first_check, refusal_on_confirmation) in [
        (FirstCheck::Disconnect, None),
        (FirstCheck::Conflict, None),
        (FirstCheck::Disconnect, Some(reason)),
        (FirstCheck::Refuse(reason), None),
    ] {
        let script = MigrationScript {
            fail_apply: false,
            first_check,
            refusal_on_confirmation,
            lose_preparation: false,
            no_other: false,
            deadline: Instant::now() + StdDuration::from_secs(30),
            final_read: SchemaDecision::Compatible {
                current: MigrationRunner::compatibility_contract().target_version,
                legacy_backfill: false,
            },
            events: Arc::default(),
        };
        let result = apply_embedded_schema(
            script.clone(),
            &existing_cluster(),
            SchemaMigrationPolicy::Automatic,
            8,
            script.deadline,
        )
        .await;
        let mut expected = vec!["acquire", "check"];
        if matches!(first_check, FirstCheck::Disconnect) {
            expected.extend(["mark_bad", "drop", "acquire"]);
        }
        if matches!(first_check, FirstCheck::Disconnect | FirstCheck::Conflict) {
            expected.extend(["validate", "recheck"]);
        }
        expected.push("drop");
        assert_eq!(*script.events.lock().unwrap(), expected, "{result:?}");
        if matches!(first_check, FirstCheck::Refuse(_)) || refusal_on_confirmation.is_some() {
            assert!(
                matches!(result.unwrap_err().downcast_ref::<EmbeddedEngineStartError>(),
                Some(EmbeddedEngineStartError::StoreUpgrade(actual)) if *actual == reason)
            );
        } else {
            assert_eq!(result.unwrap().outcome, SchemaStartupOutcome::Compatible);
        }
    }
}

fn existing_cluster() -> ResolvedCluster {
    ResolvedCluster {
        identity: CanonicalClusterIdentity::new("eu-west-2", ID, ARN).unwrap(),
        endpoint: PUBLIC.to_owned(),
        status: ClusterStatus::Active,
        deletion_protection_enabled: true,
        action: ClusterAction::Existing,
    }
}

async fn disconnect_on_release(
    fail_apply: bool,
    final_read: SchemaDecision,
) -> Result<SchemaStartupReport> {
    let script = MigrationScript {
        fail_apply,
        first_check: FirstCheck::Ready,
        refusal_on_confirmation: None,
        lose_preparation: false,
        no_other: false,
        deadline: Instant::now() + StdDuration::from_secs(30),
        final_read,
        events: Arc::default(),
    };
    let cluster = existing_cluster();
    let log = StartupLog::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .json()
        .without_time()
        .with_writer(move || writer.clone())
        .finish();
    let result = apply_embedded_schema(
        script.clone(),
        &cluster,
        SchemaMigrationPolicy::Automatic,
        8,
        script.deadline,
    )
    .with_subscriber(subscriber)
    .await;
    let event: serde_json::Value = serde_json::from_slice(&log.0.lock().unwrap())
        .expect("expected one warning for the failed release");
    assert_eq!(event["level"], "WARN");
    assert_eq!(event["fields"]["claim"], "schema-migration");
    assert_eq!(event["fields"]["max_hold_seconds"], 360);
    let error = event["fields"]["error"].as_str().unwrap();
    assert!(
        error.starts_with("control lease database operation failed (SQLSTATE unknown): ")
            && error.contains("broken pipe"),
        "{error}"
    );
    let mut expected = vec!["acquire", "check", "apply", "release", "mark_bad", "drop"];
    if !fail_apply {
        expected.extend(["acquire", "validate", "drop"]);
    }
    assert_eq!(*script.events.lock().unwrap(), expected, "{result:?}");
    result
}

#[tokio::test]
async fn embedded_migration_confirms_on_a_new_connection_after_release_disconnects() {
    let current = MigrationRunner::compatibility_contract().target_version;
    let confirmed = disconnect_on_release(
        false,
        SchemaDecision::Compatible {
            current,
            legacy_backfill: false,
        },
    )
    .await
    .unwrap();
    assert_eq!(confirmed.observed_version, current);
    assert_eq!(confirmed.outcome, SchemaStartupOutcome::Migrated);

    let failed = disconnect_on_release(false, SchemaDecision::Reject(incompatible_schema()))
        .await
        .unwrap_err();
    assert!(matches!(
        failed.downcast_ref::<EmbeddedEngineStartError>(),
        Some(EmbeddedEngineStartError::SchemaIncompatible(_))
    ));
}

#[tokio::test]
async fn embedded_migration_reports_release_disconnect_before_returning_apply_error() {
    let error = disconnect_on_release(true, SchemaDecision::Reject(incompatible_schema()))
        .await
        .unwrap_err();
    assert!(matches!(
        error.downcast_ref::<SchemaCompatibilityError>(),
        Some(SchemaCompatibilityError::Fenced)
    ));
}

/// Lose the connection during a preparation, with no other one before the
/// deadline if `no_other`. Returns what the start did after its first connection.
async fn lose_a_preparation(no_other: bool) -> (Result<SchemaStartupReport>, Vec<&'static str>) {
    let script = MigrationScript {
        fail_apply: false,
        first_check: FirstCheck::Ready,
        refusal_on_confirmation: None,
        lose_preparation: true,
        no_other,
        deadline: Instant::now() + StdDuration::from_secs(30),
        final_read: SchemaDecision::Prepared { current: 136 },
        events: Arc::default(),
    };
    let result = apply_embedded_schema(
        script.clone(),
        &existing_cluster(),
        SchemaMigrationPolicy::Automatic,
        8,
        script.deadline,
    )
    .await;
    let mut events = script.events.lock().unwrap().clone();
    let after = events.split_off(5);
    assert_eq!(events, ["acquire", "check", "apply", "mark_bad", "drop"]);
    (result, after)
}

#[tokio::test]
async fn embedded_preparation_is_confirmed_on_another_connection_after_losing_its_own() {
    let (report, after) = lose_a_preparation(false).await;
    let report = report.unwrap();
    assert_eq!(report.observed_version, 136);
    assert_eq!(report.outcome, SchemaStartupOutcome::Prepared);
    assert_eq!(after, ["acquire", "validate", "recheck", "drop"]);
}

/// The host hears that its time was over, not that a pool it never sees was empty.
#[tokio::test]
async fn embedded_confirmation_waits_for_a_connection_only_until_the_deadline() {
    let (result, after) = lose_a_preparation(true).await;
    let error = result.unwrap_err();
    assert!(
        matches!(
            error.downcast_ref::<EmbeddedEngineStartError>(),
            Some(EmbeddedEngineStartError::DeadlineExceeded {
                phase: EmbeddedStartupPhase::Schema
            })
        ),
        "{error:#}"
    );
    assert_eq!(after, ["empty"]);
}

#[tokio::test]
async fn embedded_preparation_defers_contention_until_the_last_read() {
    for error in [
        conflict(),
        SchemaCompatibilityError::Fenced,
        SchemaCompatibilityError::ControlLease(ControlLeaseError::Fenced),
        busy("another"),
        lost(),
    ] {
        let result = confirm_embedded_schema(Err(error), async {
            Ok(SchemaDecision::Prepared { current: 136 })
        })
        .await
        .unwrap();
        assert_eq!(result, (136, SchemaStartupOutcome::Prepared));
    }
    for error in [
        conflict(),
        SchemaCompatibilityError::Fenced,
        busy("another"),
        lost(),
    ] {
        let held = matches!(
            error,
            SchemaCompatibilityError::ControlLease(ControlLeaseError::Busy { .. })
        );
        let deferred = confirm_embedded_schema(Err(error), async {
            Ok(SchemaDecision::MigrationRequired {
                current: 136,
                target: 154,
            })
        })
        .await
        .unwrap_err();
        if held {
            assert!(matches!(
                deferred.downcast_ref::<EmbeddedEngineStartError>(),
                Some(EmbeddedEngineStartError::SchemaMigrationLeaseHeld { .. })
            ));
        } else {
            assert!(deferred.is::<SchemaCompatibilityError>());
        }
    }
    let error = confirm_embedded_schema(Err(SchemaCompatibilityError::WrongStoreKind), async {
        panic!("unrelated errors must stop the start")
    })
    .await
    .unwrap_err();
    assert!(error.is::<SchemaCompatibilityError>());
}

#[tokio::test]
async fn acquire_busy_errors_preserve_owner_and_expiry_through_phase() {
    let expires_at = time::OffsetDateTime::from_unix_timestamp(1_800_000_000).unwrap();
    let busy = || ControlLeaseError::Busy {
        owner_id: "fake-owner-incarnation".to_owned(),
        expires_at,
    };
    let schema = phase_error(
        EmbeddedStartupPhase::Schema,
        schema_migration_acquire_error(busy()),
    )
    .await;
    assert!(matches!(schema,
        EmbeddedEngineStartError::SchemaMigrationLeaseHeld { owner_id, expires_at: actual }
        if owner_id == "fake-owner-incarnation" && actual == SystemTime::from(expires_at)));
    let owner = phase_error(EmbeddedStartupPhase::Ownership, owner_acquire_error(busy())).await;
    assert!(matches!(owner,
        EmbeddedEngineStartError::OwnerLeaseHeld { owner_id, expires_at: actual }
        if owner_id == "fake-owner-incarnation" && actual == SystemTime::from(expires_at)));
}

#[tokio::test]
async fn schema_decisions_preserve_versions_and_incompatibility_through_phase() {
    let required = embedded_schema_outcome(&SchemaDecision::MigrationRequired {
        current: 3,
        target: 9,
    })
    .unwrap_err();
    assert!(matches!(
        phase_error(EmbeddedStartupPhase::Schema, required).await,
        EmbeddedEngineStartError::SchemaMigrationRequired {
            current_version: 3,
            target_version: 9
        }
    ));
    let incompatible = incompatible_schema();
    let rejected =
        embedded_schema_outcome(&SchemaDecision::Reject(incompatible.clone())).unwrap_err();
    assert!(
        matches!(phase_error(EmbeddedStartupPhase::Schema, rejected).await,
        EmbeddedEngineStartError::SchemaIncompatible(actual) if actual == incompatible)
    );
}

#[tokio::test]
async fn store_upgrade_refusals_reach_the_host_without_database_details() {
    let private = "connection details from the probe";
    for reason in [
        StoreUpgradeRefusal::Conversion("CHASM backfill"),
        StoreUpgradeRefusal::Unfinished(1),
        StoreUpgradeRefusal::ShardCount {
            recorded: 8,
            configured: 32,
        },
    ] {
        let error = phase_error(
            EmbeddedStartupPhase::Schema,
            anyhow!(EmbeddedEngineStartError::StoreUpgrade(reason)).context(private),
        )
        .await;
        assert!(
            matches!(&error, EmbeddedEngineStartError::StoreUpgrade(actual) if *actual == reason)
        );
        assert_eq!(error.to_string(), reason.to_string());
        assert!(!format!("{error:?}").contains(private));
        assert!(std::error::Error::source(&error).is_none());
    }

    let snapshot = phase_error(
        EmbeddedStartupPhase::RuntimeRestore,
        anyhow!(SnapshotError::UnfinishedConversion).context(private),
    )
    .await;
    assert_eq!(
        snapshot.to_string(),
        SnapshotError::UnfinishedConversion.to_string()
    );

    let probe = phase_error(EmbeddedStartupPhase::Schema, anyhow!(private)).await;
    assert!(matches!(
        probe,
        EmbeddedEngineStartError::Phase {
            phase: EmbeddedStartupPhase::Schema
        }
    ));
}

#[tokio::test]
async fn maintenance_never_creates_a_missing_managed_cluster() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("cluster.json");
    let config = EmbeddedEngineConfig {
        storage: EmbeddedStorageConfig::ManagedDsql(ManagedEmbeddedDsqlConfig {
            intent: ManagedClusterIntent::CreateOrRecover,
            descriptor_path: path.clone(),
            region: "eu-west-2".into(),
            migration_policy: None,
            limits: EmbeddedDsqlLimits::default(),
            tags: BTreeMap::new(),
        }),
        ..Default::default()
    };
    let error = embedded_maintenance_store(&config).await.unwrap_err();
    assert!(error.to_string().contains("existing cluster descriptor"));
    assert!(!path.exists());
    let descriptors = LocalClusterDescriptorStore::new(path);
    let pending =
        ClusterDescriptorV1::pending("eu-west-2", FakeTime::new().new_client_token().unwrap());
    descriptors.compare_and_swap(None, &pending).await.unwrap();
    let error = embedded_maintenance_store(&config).await.unwrap_err();
    assert!(error.to_string().contains("ready cluster descriptor"));
}

#[tokio::test]
async fn owner_quiescence_distinguishes_remaining_wait_from_elapsed_deadline() {
    let now = Instant::now();
    let wait = StdDuration::from_secs(60);
    let error = check_owner_quiescence(now + wait, now + StdDuration::from_secs(30)).unwrap_err();
    let error = phase_error(EmbeddedStartupPhase::Ownership, error).await;
    let EmbeddedEngineStartError::OwnerQuiescenceExceedsDeadline { remaining } = error else {
        panic!("expected the remaining quiescence wait");
    };
    assert!(remaining <= wait);
    assert!(wait - remaining < StdDuration::from_millis(100));

    let elapsed = check_owner_quiescence(now + wait, now - StdDuration::from_secs(1)).unwrap_err();
    assert!(matches!(
        phase_error(EmbeddedStartupPhase::Ownership, elapsed).await,
        EmbeddedEngineStartError::DeadlineExceeded {
            phase: EmbeddedStartupPhase::Ownership
        }
    ));
    assert!(check_owner_quiescence(now + wait, now + wait).is_ok());
}

#[tokio::test]
async fn deadline_causes_retain_the_active_phase() {
    for phase in [
        EmbeddedStartupPhase::Schema,
        EmbeddedStartupPhase::Ownership,
    ] {
        let error = if phase == EmbeddedStartupPhase::Schema {
            schema_migration_acquire_error(ControlLeaseError::DeadlineElapsed)
        } else {
            owner_acquire_error(ControlLeaseError::DeadlineElapsed)
        };
        assert!(matches!(phase_error(phase, error).await,
            EmbeddedEngineStartError::DeadlineExceeded { phase: actual } if actual == phase));
    }
    for phase in [
        EmbeddedStartupPhase::ClusterResolution,
        EmbeddedStartupPhase::ConnectionWarmup,
    ] {
        assert!(
            matches!(phase_error(phase, ManagedDsqlError::DeadlineExceeded).await,
            EmbeddedEngineStartError::DeadlineExceeded { phase: actual } if actual == phase)
        );
    }
}

#[tokio::test]
async fn phase_failures_log_once_and_redact_outer_messages() {
    let canaries = [
        "password=fake-password-canary",
        "token=fake-token-canary",
        "postgres://user:pass@host/db",
    ];
    for (error, expected) in [
        (anyhow!("index build failed"), "index build failed"),
        (anyhow!(canaries[0]), "[redacted]"),
        (anyhow!(canaries[1]), "[redacted]"),
        (anyhow!(canaries[2]), "[redacted]"),
        (
            anyhow!(canaries.join(" ")).context("outer operation failed"),
            "outer operation failed",
        ),
    ] {
        let log = StartupLog::default();
        let writer = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .json()
            .without_time()
            .with_writer(move || writer.clone())
            .finish();
        let error = phase_error(EmbeddedStartupPhase::Schema, error)
            .with_subscriber(subscriber)
            .await;
        assert!(matches!(
            error,
            EmbeddedEngineStartError::Phase {
                phase: EmbeddedStartupPhase::Schema
            }
        ));
        let output = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
        let events = output
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["level"], "ERROR");
        assert_eq!(events[0]["fields"]["phase"], "schema compatibility");
        assert_eq!(events[0]["fields"]["cause"], expected);
        for canary in canaries {
            assert!(!output.contains(canary));
            assert!(!error.to_string().contains(canary));
            assert!(!format!("{error:?}").contains(canary));
        }
        assert!(std::error::Error::source(&error).is_none());
    }
}

#[tokio::test]
async fn stack_and_fixed_reason_failures_log_once_across_phase_wrapping() {
    for fixed_reason in [false, true] {
        let log = StartupLog::default();
        let writer = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .json()
            .without_time()
            .with_writer(move || writer.clone())
            .finish();
        async {
            let error = if fixed_reason {
                startup_phase_failure(EmbeddedStartupPhase::RuntimeRestore, "ownership lost")
            } else {
                embedded_stack_error(anyhow!("stack construction failed"))
            };
            let error = phase_error(EmbeddedStartupPhase::RuntimeRestore, error).await;
            assert!(matches!(
                error,
                EmbeddedEngineStartError::Phase {
                    phase: EmbeddedStartupPhase::RuntimeRestore
                }
            ));
        }
        .with_subscriber(subscriber)
        .await;
        let output = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
        let events = output
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["level"], "ERROR");
        assert_eq!(events[0]["fields"]["phase"], "runtime restoration");
        assert_eq!(
            events[0]["fields"]["cause"],
            if fixed_reason {
                "ownership lost"
            } else {
                "stack construction failed"
            }
        );
    }
}

#[test]
fn startup_error_display_names_conditions_and_remedies() {
    let expires_at = SystemTime::UNIX_EPOCH + StdDuration::from_secs(1_800_000_000);
    for (error, condition) in [
        (
            EmbeddedEngineStartError::OwnerLeaseHeld {
                owner_id: "fake-owner".to_owned(),
                expires_at,
            },
            "embedded owner lease",
        ),
        (
            EmbeddedEngineStartError::SchemaMigrationLeaseHeld {
                owner_id: "fake-owner".to_owned(),
                expires_at,
            },
            "schema migration lease",
        ),
    ] {
        let message = error.to_string();
        for expected in [
            condition,
            "held by fake-owner",
            "2027-01-15T08:00:00Z",
            "retry after",
        ] {
            assert!(message.contains(expected), "missing {expected}");
        }
    }
    let required = EmbeddedEngineStartError::SchemaMigrationRequired {
        current_version: 3,
        target_version: 9,
    }
    .to_string();
    for expected in [
        "migration required",
        "V3",
        "V9",
        "The check left the schema unchanged",
        "Start the engine once with automatic migration",
        "default for managed DSQL",
        r#"migration_policy = "automatic" for existing DSQL"#,
        "tkr schema setup",
        "this release",
    ] {
        assert!(required.contains(expected), "missing {expected}");
    }
    let incompatible =
        EmbeddedEngineStartError::SchemaIncompatible(incompatible_schema()).to_string();
    for expected in [
        "schema incompatible",
        "observed V12",
        "allowed V2..=V10",
        "target V9",
        "FutureSchema",
        "compatible release",
    ] {
        assert!(incompatible.contains(expected), "missing {expected}");
    }
    let older = EmbeddedEngineStartError::SchemaIncompatible(SchemaIncompatibility {
        category: SchemaIncompatibilityCategory::BelowMinimum,
        ..incompatible_schema()
    })
    .to_string();
    assert!(
        older.ends_with(
            "Serve the store once with Tokeira 0.9.1 first, then serve it with Tokeira 0.10.0 \
             until that upgrade is finished, and only then start this release"
        ),
        "{older}"
    );
    let quiescence = EmbeddedEngineStartError::OwnerQuiescenceExceedsDeadline {
        remaining: StdDuration::from_millis(1250),
    }
    .to_string();
    for expected in [
        "quiescence exceeds",
        "1.250 seconds remaining",
        "left to expire",
        "full 300-second quiescence again",
        "startup budget",
    ] {
        assert!(quiescence.contains(expected), "missing {expected}");
    }
}

const ID: &str = "abcdefghijklmnopqrstuv1234";
const ARN: &str = "arn:aws:dsql:eu-west-2:123456789012:cluster/abcdefghijklmnopqrstuv1234";
const PRIVATE: &str = "abcdefghijklmnopqrstuv1234.dsql-test.eu-west-2.on.aws";
const PUBLIC: &str = "abcdefghijklmnopqrstuv1234.dsql.eu-west-2.on.aws";

#[derive(Clone, Debug)]
struct FakeControl {
    observations: Arc<Mutex<VecDeque<ClusterObservation>>>,
    allow_create: bool,
}

impl FakeControl {
    fn new(observations: impl IntoIterator<Item = ClusterObservation>) -> Self {
        Self {
            observations: Arc::new(Mutex::new(observations.into_iter().collect())),
            allow_create: false,
        }
    }

    fn next(&self) -> ClusterObservation {
        self.observations.lock().unwrap().pop_front().unwrap()
    }

    fn assert_consumed(&self) {
        assert!(self.observations.lock().unwrap().is_empty());
    }
}

#[async_trait]
impl DsqlControlPlane for FakeControl {
    async fn create_cluster(
        &self,
        request: CreateClusterRequest,
    ) -> Result<ClusterObservation, DsqlControlError> {
        assert!(
            self.allow_create,
            "existing startup cannot create a cluster"
        );
        assert_eq!(request.region, "eu-west-2");
        assert!(request.deletion_protection_enabled);
        Ok(self.next())
    }

    async fn get_cluster(
        &self,
        region: &str,
        cluster_id: &str,
    ) -> Result<ClusterObservation, DsqlControlError> {
        assert_eq!(region, "eu-west-2");
        assert_eq!(cluster_id, ID);
        Ok(self.next())
    }

    async fn set_deletion_protection(
        &self,
        _: SetDeletionProtectionRequest,
    ) -> Result<ClusterObservation, DsqlControlError> {
        panic!("startup cannot change deletion protection")
    }

    async fn delete_cluster(
        &self,
        _: DeleteClusterRequest,
    ) -> Result<ClusterStatus, DsqlControlError> {
        panic!("startup cannot delete a cluster")
    }
}

#[derive(Clone, Debug)]
struct FakeTime(Arc<Mutex<Instant>>);

impl FakeTime {
    fn new() -> Self {
        Self(Arc::new(Mutex::new(Instant::now())))
    }
}

#[async_trait]
impl LifecycleEnvironment for FakeTime {
    fn now(&self) -> Instant {
        *self.0.lock().unwrap()
    }

    fn new_client_token(&self) -> Result<DsqlClientToken, DescriptorError> {
        DsqlClientToken::new("offline-endpoint-regression")
    }

    async fn sleep(&self, duration: StdDuration) {
        *self.0.lock().unwrap() += duration;
    }
}

fn observation(status: ClusterStatus, endpoint: &str) -> ClusterObservation {
    ClusterObservation {
        region: "eu-west-2".to_owned(),
        identifier: ID.to_owned(),
        arn: ARN.to_owned(),
        endpoint: endpoint.to_owned(),
        status,
        deletion_protection_enabled: true,
        multi_region: false,
    }
}

fn existing_config(endpoint: &str) -> EmbeddedEngineConfig {
    let mut config = EmbeddedEngineConfig {
        storage: EmbeddedStorageConfig::ExistingDsql(ExistingEmbeddedDsqlConfig {
            region: "eu-west-2".to_owned(),
            cluster_id: ID.to_owned(),
            cluster_arn: ARN.to_owned(),
            endpoint: endpoint.to_owned(),
            migration_policy: DsqlMigrationPolicy::ValidateOnly,
            limits: EmbeddedDsqlLimits::default(),
        }),
        ..EmbeddedEngineConfig::default()
    };
    config.server.infrastructure.dsql.endpoint = Some("ignored-server-locator".to_owned());
    config
}

async fn capture_connection(
    auth: DsqlAuthConfig,
    pool: EmbeddedDsqlPoolConfig,
    _: WarmupDeadline,
) -> Result<DsqlAuthConfig> {
    assert_eq!(auth.region.as_deref(), Some("eu-west-2"));
    assert_eq!(pool.shard_count, 1);
    Ok(auth)
}

async fn verify_existing_locator(endpoint: &str, ready_status: ClusterStatus) {
    let config = existing_config(endpoint);
    config.validate().unwrap();
    let wake_required = matches!(ready_status, ClusterStatus::Idle | ClusterStatus::Inactive);
    let mut observations = vec![
        observation(ClusterStatus::Updating, "resolution.dsql.eu-west-2.on.aws"),
        observation(ready_status, PUBLIC),
    ];
    if wake_required {
        observations.push(observation(
            ClusterStatus::Updating,
            "waking.dsql.eu-west-2.on.aws",
        ));
        observations.push(observation(
            ClusterStatus::Active,
            "awake.dsql.eu-west-2.on.aws",
        ));
    }
    let control = FakeControl::new(observations);
    let time = FakeTime::new();
    let deadline = time.now() + StdDuration::from_secs(60);
    let connected = connect_embedded_dsql(
        config.clone(),
        control.clone(),
        time.clone(),
        true,
        deadline,
        capture_connection,
    )
    .await
    .unwrap();
    assert_eq!(
        connected.store.endpoint, endpoint,
        "database/authentication boundary"
    );
    assert_eq!(connected.connection_endpoint, endpoint);
    assert_eq!(
        connected.server.infrastructure.dsql.endpoint.as_deref(),
        Some(endpoint)
    );
    assert_eq!(
        connected.cluster.endpoint, PUBLIC,
        "AWS observation remains separate"
    );
    assert_eq!(connected.wake_required, wake_required);
    let cluster = if wake_required {
        refresh_cluster_after_wake(
            &config.storage,
            control.clone(),
            time,
            connected.cluster,
            StartupDeadline::at(deadline),
            deadline,
        )
        .await
        .unwrap()
    } else {
        connected.cluster
    };
    let report = cluster_startup_report(&cluster, &connected.connection_endpoint);
    assert_eq!(report.endpoint, connected.store.endpoint);
    assert_eq!(report.endpoint, endpoint);
    assert_eq!(report.cluster_id, ID);
    assert_eq!(report.cluster_arn, ARN);
    assert_eq!(report.action, ClusterAction::Existing);
    control.assert_consumed();
}

#[tokio::test]
async fn existing_private_and_public_locators_survive_readiness_and_wake() {
    for endpoint in [PRIVATE, PUBLIC] {
        for status in [
            ClusterStatus::Active,
            ClusterStatus::Idle,
            ClusterStatus::Inactive,
        ] {
            verify_existing_locator(endpoint, status).await;
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    // Feature: managed-embedded-dsql, Property 5: AWS refresh cannot retarget an explicit locator.
    #[test]
    fn existing_locator_is_independent_of_aws_refresh(suffix in "[a-z0-9]{1,12}", status in 0u8..3) {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let endpoint = format!("{ID}.dsql-{suffix}.eu-west-2.on.aws");
        let status = match status {
            0 => ClusterStatus::Active,
            1 => ClusterStatus::Idle,
            _ => ClusterStatus::Inactive,
        };
        runtime.block_on(verify_existing_locator(&endpoint, status));
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    // Feature: queue-home-delivery, Property 10
    // Both durable bootstrap paths retain exclusive mode; the common embedded
    // router stays offer-free with a listener. Database/ownership integration
    // remains covered by the existing durable suite, not this offline adapter.
    #[test]
    fn generated_durable_peer_exemption(managed in any::<bool>(), listener in any::<bool>()) {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        runtime.block_on(async {
            let temporary = tempfile::tempdir().unwrap();
            let mut config = existing_config(PUBLIC);
            if managed {
                config.storage = EmbeddedStorageConfig::ManagedDsql(ManagedEmbeddedDsqlConfig {
                    intent: ManagedClusterIntent::CreateOrRecover,
                    descriptor_path: temporary.path().join("cluster.json"),
                    region: config.server.infrastructure.dsql.region.clone().unwrap_or_else(|| "eu-west-2".into()),
                    migration_policy: None, limits: EmbeddedDsqlLimits::default(), tags: BTreeMap::new(),
                });
            }
            let mut control = FakeControl::new([observation(ClusterStatus::Active, PUBLIC), observation(ClusterStatus::Active, PUBLIC)]);
            control.allow_create = managed;
            let time = FakeTime::new();
            let connected = connect_embedded_dsql(config, control, time.clone(), true, time.now() + StdDuration::from_secs(60), capture_connection).await.unwrap();
            assert!(connected.server.infrastructure.placement.controller_endpoint.is_none());
            assert!(connected.server.infrastructure.peer.is_none());
            let engine = Engine::start_with_config(connected.server).await.unwrap();
            let error = engine.endpoint().call(InProcessGrpcRequest {
                service: "tokeira.internal.runtime.v1.WorkflowTaskDispatch".into(), rpc: "OfferWorkflowTask".into(), headers: Default::default(), proto: bytes::Bytes::new(),
            }).await.unwrap_err();
            assert_eq!(error.code(), tonic::Code::Unimplemented);
            if listener {
                let public = engine.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
                let mut client = tokeira_proto::internal::runtime::workflow_task_dispatch_client::WorkflowTaskDispatchClient::connect(format!("http://{}", public.bound_addr())).await.unwrap();
                assert_eq!(client.offer_workflow_task(tokeira_proto::internal::runtime::OfferWorkflowTaskRequest::default()).await.unwrap_err().code(), tonic::Code::Unimplemented);
                public.shutdown().await.unwrap();
            }
            engine.shutdown().await.unwrap();
        });
    }
}

#[tokio::test]
async fn identity_disagreement_is_rejected_at_resolution_readiness_and_wake() {
    for stage in 0..3 {
        for field in 0..3 {
            let mut invalid = observation(ClusterStatus::Active, PUBLIC);
            match field {
                0 => invalid.identifier = "1234abcdefghijklmnopqrstuv".to_owned(),
                1 => invalid.arn = ARN.replace("123456789012", "000000000000"),
                _ => invalid.region = "eu-west-1".to_owned(),
            }
            let mut observations = Vec::new();
            if stage > 0 {
                observations.push(observation(
                    if stage == 1 {
                        ClusterStatus::Updating
                    } else {
                        ClusterStatus::Idle
                    },
                    PUBLIC,
                ));
            }
            observations.push(invalid);
            let control = FakeControl::new(observations);
            let time = FakeTime::new();
            let deadline = time.now() + StdDuration::from_secs(60);
            let config = existing_config(PRIVATE);
            let result = connect_embedded_dsql(
                config.clone(),
                control.clone(),
                time.clone(),
                true,
                deadline,
                |auth, pool, warmup| async move {
                    assert_eq!(
                        stage, 2,
                        "identity failure must precede any database connection"
                    );
                    capture_connection(auth, pool, warmup).await
                },
            )
            .await;
            let error = if stage == 2 {
                let connected = result.unwrap();
                refresh_cluster_after_wake(
                    &config.storage,
                    control.clone(),
                    time,
                    connected.cluster,
                    StartupDeadline::at(deadline),
                    deadline,
                )
                .await
                .unwrap_err()
            } else {
                result.unwrap_err()
            };
            assert!(matches!(error, EmbeddedEngineStartError::Phase { phase }
                if phase == if stage == 2 { EmbeddedStartupPhase::ConnectionWarmup }
                    else { EmbeddedStartupPhase::ClusterResolution }));
            control.assert_consumed();
        }
    }
}

#[tokio::test]
async fn invalid_existing_configuration_never_falls_back_to_memory() {
    for field in 0..4 {
        let mut config = existing_config(PRIVATE);
        let EmbeddedStorageConfig::ExistingDsql(existing) = &mut config.storage else {
            unreachable!()
        };
        match field {
            0 => existing.endpoint.clear(),
            1 => existing.endpoint = " \t".to_owned(),
            2 => existing.cluster_id.clear(),
            _ => existing.region.clear(),
        }
        assert!(Engine::start_with_embedded_config(config).await.is_err());
    }
}

#[tokio::test]
async fn managed_create_and_recover_keep_aws_endpoint_refresh() {
    for recover in [false, true] {
        let path = std::env::temp_dir().join(format!(
            "tokeira-endpoint-{}-{recover}.json",
            std::process::id()
        ));
        let descriptors = LocalClusterDescriptorStore::new(&path);
        if recover {
            let mut descriptor = ClusterDescriptorV1::pending(
                "eu-west-2",
                DsqlClientToken::new("offline-recovery").unwrap(),
            );
            descriptor.state = ClusterDescriptorState::Ready {
                cluster_id: ID.to_owned(),
                cluster_arn: ARN.to_owned(),
                endpoint: "old.dsql.eu-west-2.on.aws".to_owned(),
            };
            descriptors
                .compare_and_swap(None, &descriptor)
                .await
                .unwrap();
        }
        let config = EmbeddedEngineConfig {
            storage: EmbeddedStorageConfig::ManagedDsql(ManagedEmbeddedDsqlConfig {
                intent: ManagedClusterIntent::CreateOrRecover,
                descriptor_path: path.clone(),
                region: "eu-west-2".to_owned(),
                migration_policy: None,
                limits: EmbeddedDsqlLimits::default(),
                tags: BTreeMap::new(),
            }),
            ..EmbeddedEngineConfig::default()
        };
        let mut control = FakeControl::new([
            observation(ClusterStatus::Updating, "resolved.dsql.eu-west-2.on.aws"),
            observation(ClusterStatus::Idle, PUBLIC),
            observation(ClusterStatus::Active, "awake.dsql.eu-west-2.on.aws"),
        ]);
        control.allow_create = !recover;
        let time = FakeTime::new();
        let deadline = time.now() + StdDuration::from_secs(60);
        let connected = connect_embedded_dsql(
            config.clone(),
            control.clone(),
            time.clone(),
            true,
            deadline,
            capture_connection,
        )
        .await
        .unwrap();
        assert_eq!(connected.store.endpoint, PUBLIC);
        assert_eq!(connected.cluster.endpoint, PUBLIC);
        assert!(connected.wake_required);
        assert!(
            matches!(descriptors.load().await.unwrap().unwrap().into_v1().state,
            ClusterDescriptorState::Ready { endpoint, .. } if endpoint == "resolved.dsql.eu-west-2.on.aws")
        );
        let cluster = refresh_cluster_after_wake(
            &config.storage,
            control.clone(),
            time,
            connected.cluster,
            StartupDeadline::at(deadline),
            deadline,
        )
        .await
        .unwrap();
        assert_eq!(cluster.endpoint, "awake.dsql.eu-west-2.on.aws");
        let report = cluster_startup_report(&cluster, &connected.connection_endpoint);
        assert_eq!(report.endpoint, connected.store.endpoint);
        assert_eq!(
            report.action,
            if recover {
                ClusterAction::Recovered
            } else {
                ClusterAction::Created
            }
        );
        control.assert_consumed();
        std::fs::remove_file(path).unwrap();
    }
}

/// That a preparation takes no claim and no shard needs a real store
/// (`tests/live_embedded_successor.rs`).
#[tokio::test]
async fn a_preparation_connects_and_prepares_the_schema() {
    let deadline = Instant::now() + StdDuration::from_secs(60);
    let script = MigrationScript {
        fail_apply: false,
        first_check: FirstCheck::Ready,
        refusal_on_confirmation: None,
        lose_preparation: false,
        no_other: false,
        deadline,
        final_read: SchemaDecision::Prepared { current: 136 },
        events: Arc::default(),
    };
    let connected = connect_embedded_dsql(
        existing_config(PUBLIC),
        FakeControl::new([
            observation(ClusterStatus::Active, PUBLIC),
            observation(ClusterStatus::Active, PUBLIC),
        ]),
        FakeTime::new(),
        false,
        deadline,
        |auth, pool, limit| {
            let script = script.clone();
            async move { capture_connection(auth, pool, limit).await.map(|_| script) }
        },
    )
    .await
    .unwrap();
    let prepared = apply_embedded_schema(
        connected.store,
        &connected.cluster,
        SchemaMigrationPolicy::Automatic,
        8,
        deadline,
    )
    .await
    .unwrap();
    assert_eq!(prepared.outcome, SchemaStartupOutcome::Prepared);
    assert_eq!(
        *script.events.lock().unwrap(),
        ["acquire", "check", "prepare", "validate", "drop"]
    );
}

/// A mistyped path must not make the host replace its engine by one on a new
/// and empty cluster, nor leave a descriptor there for a later start to obey.
#[tokio::test]
async fn a_successor_never_creates_the_cluster_that_its_descriptor_lacks() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("missing").join("mistyped.json");
    let mut config = existing_config(PUBLIC);
    config.storage = EmbeddedStorageConfig::ManagedDsql(ManagedEmbeddedDsqlConfig {
        intent: ManagedClusterIntent::CreateOrRecover,
        descriptor_path: path.clone(),
        region: "eu-west-2".to_owned(),
        migration_policy: None,
        limits: EmbeddedDsqlLimits::default(),
        tags: BTreeMap::new(),
    });
    let descriptors = LocalClusterDescriptorStore::new(&path);
    for unfinished in [false, true] {
        if unfinished {
            let token = FakeTime::new().new_client_token().unwrap();
            let pending = ClusterDescriptorV1::pending("eu-west-2", token);
            descriptors.compare_and_swap(None, &pending).await.unwrap();
        }
        let before = descriptors.load().await.unwrap();
        let time = FakeTime::new();
        let error = connect_embedded_dsql(
            config.clone(),
            FakeControl::new([]),
            time.clone(),
            false,
            time.now() + StdDuration::from_secs(60),
            capture_connection,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&error, EmbeddedEngineStartError::ManagedClusterMissing { descriptor_path } if *descriptor_path == path),
            "{error}"
        );
        let told = error.to_string();
        assert!(told.contains("mistyped.json"), "{told}");
        assert!(told.contains("start_with_embedded_config"), "{told}");
        assert_eq!(descriptors.load().await.unwrap(), before);
        // Not even the directory, or a lock file in it.
        assert_eq!(path.parent().unwrap().exists(), unfinished);
    }
}

/// Run `failing` and return its error, with what it logged.
async fn logged(
    failing: impl Future<Output = EmbeddedEngineStartError>,
) -> (EmbeddedEngineStartError, String) {
    let log = StartupLog::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .json()
        .without_time()
        .with_writer(move || writer.clone())
        .finish();
    let error = failing.with_subscriber(subscriber).await;
    let text = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
    (error, text)
}

/// The host needs the reason if waiting can't help, and the log has it otherwise.
/// Neither repeats the database's own words, which can hold a secret.
#[tokio::test]
async fn a_failed_look_or_take_gives_its_reason() {
    let owner = EmbeddedStartupPhase::Ownership;
    let step = "failed to take the claim";
    let newer = ControlLeaseError::NewerDataVersion {
        claim_name: EMBEDDED_OWNER,
        version: 7,
    };
    let error = phase_error(owner, anyhow::Error::new(newer).context(step)).await;
    assert!(matches!(
        error,
        EmbeddedEngineStartError::NewerDataVersion { version: 7 }
    ));
    assert!(error.to_string().contains("a later release"), "{error}");

    let other = ControlLeaseError::ClusterIdentityMismatch;
    let text = other.to_string();
    let error = phase_error(owner, anyhow::Error::new(other).context(step)).await;
    assert!(matches!(
        error,
        EmbeddedEngineStartError::ClusterIdentityMismatch
    ));
    assert!(error.to_string().contains(&text), "{error}");

    let secret = "password=fake-password-canary";
    let lost = || ControlLeaseError::Database(sqlx::Error::Protocol(secret.to_owned()));
    for (failure, step) in [
        (anyhow::Error::new(lost()).context(step), Some(step)),
        (anyhow::Error::new(lost()), None),
    ] {
        let (error, log) = logged(phase_error(owner, failure)).await;
        assert!(
            matches!(error, EmbeddedEngineStartError::Phase { phase } if phase == owner),
            "{error}"
        );
        let event: serde_json::Value = serde_json::from_str(&log).expect("one line");
        let reason = "control lease database operation failed (SQLSTATE unknown)";
        let cause = step.map_or(reason.to_owned(), |step| format!("{step}: {reason}"));
        assert_eq!(event["fields"]["cause"], cause);
        assert!(!log.contains("canary"), "{log}");
    }
}

/// The host stopped waiting, which is no failure of the engine.
#[tokio::test]
async fn a_host_that_withdraws_finds_no_error_in_its_log() {
    let stopped = StoppedDuringStart {
        step: "taking the embedded owner claim",
    };
    let owner = EmbeddedStartupPhase::Ownership;
    let taking = logged(phase_error(owner, stopped)).await;
    let building = logged(async { embedded_stack_error(stopped.into()) }).await;
    for (_, log) in [taking, building] {
        let event: serde_json::Value = serde_json::from_str(&log).expect("one line");
        assert_eq!(event["level"], "INFO", "{log}");
        assert!(log.contains(stopped.step), "{log}");
    }
}

/// A preparation as if AWS and the store had answered, over a pool that has no
/// connection. The pool is a listener's, which closes in the same way.
async fn prepared() -> (PreparedEngine, Arc<DsqlConnectionDirector>) {
    let director = DsqlConnectionDirector::unconnected_for_tests();
    let store = DsqlStore::over_for_tests(Arc::clone(&director))
        .await
        .unwrap();
    let contract = MigrationRunner::compatibility_contract();
    let ready = PreparedDsql {
        server: Arc::default(),
        store,
        cluster: existing_cluster(),
        connection_endpoint: PUBLIC.to_owned(),
        storage_mode: EmbeddedStorageMode::ExistingDsql,
        schema: SchemaStartupReport {
            observed_version: contract.target_version,
            minimum_supported_version: contract.minimum_supported_version,
            target_version: contract.target_version,
            maximum_readable_version: contract.maximum_readable_version,
            migration_set_digest: String::new(),
            outcome: SchemaStartupOutcome::Compatible,
        },
        extensions: ChasmExtensions::default(),
        budget: StdDuration::from_secs(60),
        prepared_in: StdDuration::ZERO,
    };
    let prepared = PreparedEngine {
        ready: Some(Box::new(ready)),
        runtime: tokio::runtime::Handle::current(),
    };
    (prepared, director)
}

/// Whoever waits for a connection of a closed pool is told so at once. An open
/// one without connections would let them wait until this limit.
async fn assert_closes(director: &DsqlConnectionDirector, way: &str) {
    let limit = tokio::time::Instant::now() + StdDuration::from_secs(600);
    let refused = director.acquire_shutdown_control(limit).await.unwrap_err();
    assert!(
        refused.is::<tokeira_storage::StorageClosed>(),
        "{way}: {refused:#}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_preparation_closes_its_pool_however_it_is_given_up() {
    for way in [
        "drop",
        "drop outside the runtime",
        "close that isn't awaited",
        "takeover that isn't awaited",
        "takeover dropped while it waits",
    ] {
        let (prepared, director) = prepared().await;
        match way {
            "drop" => drop(prepared),
            "drop outside the runtime" => {
                std::thread::spawn(move || drop(prepared)).join().unwrap();
            }
            "close that isn't awaited" => drop(prepared.close()),
            "takeover that isn't awaited" => drop(prepared.take_over()),
            _ => {
                let waiting = tokio::time::timeout(
                    StdDuration::from_secs(1),
                    // On the heap: the whole construction of an engine is inside it.
                    Box::pin(prepared.take_over()),
                );
                assert!(waiting.await.is_err(), "nobody released the store");
            }
        }
        assert_closes(&director, way).await;
    }
}

#[tokio::test(start_paused = true)]
async fn closing_a_preparation_waits_for_its_pool() {
    let (prepared, director) = prepared().await;
    prepared.close().await.unwrap();
    tokio::select! {
        biased;
        () = assert_closes(&director, "close") => {}
        () = std::future::ready(()) => panic!("the pool is still open"),
    }
}

/// Without an answer, nobody may take the store for free. The preparation
/// remains, so the host can ask again or take over.
#[tokio::test(start_paused = true)]
async fn a_holder_that_cant_be_read_is_an_error() {
    let (prepared, director) = prepared().await;
    let began = tokio::time::Instant::now();
    let error = prepared.holder().await.unwrap_err();
    assert!(
        matches!(
            error,
            EmbeddedEngineStartError::Phase { phase }
                | EmbeddedEngineStartError::DeadlineExceeded { phase }
            if phase == EmbeddedStartupPhase::Ownership
        ),
        "{error}"
    );
    assert!(began.elapsed() < successor::LOOK_LIMIT + StdDuration::from_secs(1));
    prepared.close().await.unwrap();
    assert_closes(&director, "close after a failed look").await;
}
