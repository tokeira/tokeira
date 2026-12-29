//! The control operations that state a deadline, on a node that holds no
//! connection: the owner claim's acquisition, renewal and release, the schema
//! check of a server's start, and the steps of an embedded engine's start.
//!
//! Each waits until its deadline, which a node without a connection would
//! otherwise refuse within a second, and each takes a connection that opens
//! before then. The waits are virtual: a clock of its own starts with each
//! operation, since the deadlines are read from the process's clock.

use sqlx::{
    Connection as _, PgConnection,
    postgres::{PgConnectOptions, PgSslMode},
};
use tokeira_managed_dsql::{
    CanonicalClusterIdentity, ClusterAction, ClusterStatus, ResolvedCluster,
};
use tokeira_storage::{
    DbClass,
    dsql::{DsqlStore, MigrationRunner, SchemaCompatibilityContract, SchemaMigrationPolicy},
};
use tokeira_types::IncarnationId;
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::TcpListener,
    task::JoinHandle,
};

use super::*;
use crate::{
    EmbeddedEngineStartError, EmbeddedStartupPhase, ListenerSchema, acquire_embedded_ownership,
    apply_embedded_schema, look_at_listener_schema,
};

/// The startup deadline an embedded engine's host gives.
const HOST_DEADLINE: StdDuration = StdDuration::from_secs(20);
/// For the schema's step, which gets no connection to use it with.
const SHARDS: u32 = 4;

#[derive(Clone, Copy, Debug)]
enum Operation {
    AcquireClaim,
    RenewClaim,
    ReleaseClaim,
    ServerSchema,
    EmbeddedSchema,
    EmbeddedOwnership,
}

impl Operation {
    /// How long it may wait for a connection.
    const fn patience(self) -> StdDuration {
        match self {
            Self::AcquireClaim => ATTEMPT_DEADLINE,
            Self::RenewClaim | Self::ReleaseClaim => REQUEST_TIMEOUT,
            // As long as the next step of the same start goes on trying.
            Self::ServerSchema => ACQUIRE_WINDOW,
            Self::EmbeddedSchema | Self::EmbeddedOwnership => HOST_DEADLINE,
        }
    }

    /// Run it once on `director`. No server in these tests answers a
    /// statement, so it always fails.
    async fn failure(self, director: Arc<DsqlConnectionDirector>) -> anyhow::Error {
        let deadline = Instant::now() + HOST_DEADLINE;
        match self {
            Self::AcquireClaim => acquire(&director, false, &AloneStart::default())
                .await
                .unwrap_err(),
            Self::RenewClaim => match claim(director).renew().await.unwrap_err() {
                RequestFailure::Fenced => anyhow!("the claim has another owner"),
                RequestFailure::Conflict(error) | RequestFailure::Other(error) => error,
            },
            Self::ReleaseClaim => {
                let mut claim = claim(director);
                assert_eq!(claim.hold.stop(now()), StopStep::Drain);
                assert_eq!(claim.hold.drained(now(), true), ReleaseStep::Release);
                let give_up_at = claim.hold.release_deadline().expect("the release is due");
                claim.release(give_up_at).await;
                assert_eq!(claim.hold.phase(), Phase::Draining, "nothing settled it");
                anyhow!("the release wasn't answered")
            }
            Self::ServerSchema => {
                let store = DsqlStore::over_for_tests(director)
                    .await
                    .expect("a store without a connection");
                let contract = MigrationRunner::compatibility_contract();
                let mut check = schema_check(&store, &contract);
                look_at_listener_schema(&mut check, &CancellationToken::new())
                    .await
                    .unwrap_err()
            }
            Self::EmbeddedSchema => apply_embedded_schema(
                director,
                &cluster(),
                SchemaMigrationPolicy::ValidateOnly,
                SHARDS,
                deadline,
            )
            .await
            .unwrap_err(),
            Self::EmbeddedOwnership => acquire_embedded_ownership(director, &cluster(), deadline)
                .await
                .map(drop)
                .unwrap_err(),
        }
    }
}

/// The schema check of a server that starts over `store`.
pub(crate) fn schema_check<'a>(
    store: &'a DsqlStore,
    contract: &'a SchemaCompatibilityContract,
) -> ListenerSchema<'a> {
    ListenerSchema {
        store,
        runner: MigrationRunner::embedded(),
        contract,
        policy: None,
        shard_count: SHARDS,
        owner: IncarnationId::new(),
    }
}

/// The task of a claim this node holds, with its admission deadline as far
/// away as a renewal just confirmed leaves it.
fn claim(director: Arc<DsqlConnectionDirector>) -> ClaimTask<StoredClaim> {
    let margin = StdDuration::try_from(OWNER_LEASE_DURATION - OWNER_ADMISSION_MARGIN)
        .expect("a claim outlasts its margin");
    let guard = ControlLeaseGuard::for_tests(cluster_identity(), Instant::now() + margin);
    let repository = ConnectionControlLeaseRepository::new();
    let acquired = AcquiredClaim::for_guard(repository, guard, BootInstant::now());
    let (phase, _) = watch::channel(acquired.hold.phase());
    ClaimTask {
        row: StoredClaim {
            director,
            repository: acquired.repository,
            guard: acquired.guard,
        },
        gate: acquired.gate,
        hold: acquired.hold,
        confirmed: acquired.confirmed,
        stop: CancellationToken::new(),
        phase,
        handover: watch::channel(None).0,
        drain_on_loss: Arc::default(),
    }
}

fn cluster() -> ResolvedCluster {
    ResolvedCluster {
        identity: CanonicalClusterIdentity {
            region: "eu-west-1".to_owned(),
            cluster_id: "test-cluster".to_owned(),
            cluster_arn: "arn:aws:dsql:eu-west-1:000000000000:cluster/test-cluster".to_owned(),
        },
        endpoint: "test-cluster.dsql.eu-west-1.on.aws".to_owned(),
        status: ClusterStatus::Active,
        deletion_protection_enabled: false,
        action: ClusterAction::Existing,
    }
}

/// Run `test` on a runtime, and so a clock, of its own.
fn on_its_own_clock(test: impl Future<Output = ()>) {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(test);
}

/// A connection whose server runs `asked` at the first request on it, and then
/// hangs up. The task ends with whether a request came.
pub(crate) async fn connection(
    asked: impl Future<Output = ()> + Send + 'static,
) -> (PgConnection, JoinHandle<bool>) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let options = PgConnectOptions::new()
        .host("127.0.0.1")
        .port(listener.local_addr().unwrap().port())
        .username("tokeira")
        .database("postgres")
        .ssl_mode(PgSslMode::Disable);
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let length = socket.read_i32().await.unwrap();
        let mut startup = vec![0; usize::try_from(length - 4).unwrap()];
        socket.read_exact(&mut startup).await.unwrap();
        // AuthenticationOk, then ReadyForQuery outside a transaction.
        let ready = [b'R', 0, 0, 0, 8, 0, 0, 0, 0, b'Z', 0, 0, 0, 5, b'I'];
        socket.write_all(&ready).await.unwrap();
        let came = socket.read_u8().await.is_ok();
        if came {
            asked.await;
        }
        came
    });
    let connection = PgConnection::connect_with(&options).await.unwrap();
    (connection, server)
}

/// With no connection at all, `operation` ends at its deadline.
async fn waits_until_its_deadline(operation: Operation) {
    tokio::time::pause();
    let started = tokio::time::Instant::now();
    let director = DsqlConnectionDirector::unconnected_for_tests();
    let error = operation.failure(director).await;
    let waited = started.elapsed();
    let patience = operation.patience();
    // The deadline is read a moment after this test's clock stopped.
    assert!(
        (patience..patience + StdDuration::from_secs(1)).contains(&waited),
        "waited {waited:?}: {error:#}"
    );
    let phase = match operation {
        Operation::EmbeddedSchema => EmbeddedStartupPhase::Schema,
        Operation::EmbeddedOwnership => EmbeddedStartupPhase::Ownership,
        _ => return,
    };
    // The host hears that its deadline passed, not that a pool of
    // connections it never sees was empty.
    assert!(
        matches!(
            error.downcast_ref::<EmbeddedEngineStartError>(),
            Some(EmbeddedEngineStartError::DeadlineExceeded { phase: told }) if *told == phase
        ),
        "{error:#}"
    );
}

/// `operation` waits half its time without a connection, then takes the one
/// that opens.
async fn takes_a_connection_that_opens(operation: Operation) {
    let (connection, server) = connection(async {}).await;
    tokio::time::pause();
    let director = DsqlConnectionDirector::unconnected_for_tests();
    let running = tokio::spawn(operation.failure(Arc::clone(&director)));
    tokio::time::sleep(operation.patience() / 2).await;
    assert_eq!(director.waiting_for_tests(DbClass::Control), 1);
    // The exchange with the server takes real time.
    tokio::time::resume();
    director.lend_for_tests(connection);
    assert!(server.await.unwrap(), "it sent no request");
    running.await.unwrap();
}

fn check(operation: Operation) {
    on_its_own_clock(waits_until_its_deadline(operation));
    on_its_own_clock(takes_a_connection_that_opens(operation));
}

#[test]
fn the_claims_acquisition_waits_for_a_connection_until_its_deadline() {
    check(Operation::AcquireClaim);
}

#[test]
fn the_claims_renewal_waits_for_a_connection_until_its_deadline() {
    check(Operation::RenewClaim);
}

#[test]
fn the_claims_release_waits_for_a_connection_until_its_deadline() {
    check(Operation::ReleaseClaim);
}

#[test]
fn a_servers_schema_check_waits_for_a_connection_as_long_as_for_the_claim() {
    check(Operation::ServerSchema);
}

#[test]
fn an_embedded_starts_schema_step_waits_for_a_connection_until_its_deadline() {
    check(Operation::EmbeddedSchema);
}

#[test]
fn an_embedded_starts_ownership_step_waits_for_a_connection_until_its_deadline() {
    check(Operation::EmbeddedOwnership);
}
