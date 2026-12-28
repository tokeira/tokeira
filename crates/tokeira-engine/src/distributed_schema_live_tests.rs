//! Live checks of a listener-backed distributed node's schema check, on an
//! operator-supplied Aurora DSQL cluster and the DynamoDB rate limiter table
//! its nodes share (`docs/testing/dsql-live-suites.md`).
//!
//! Each test first removes what another has left and brings the schema to this
//! release's target ([`unclaimed`]). So the tests run in any order and again on
//! the same cluster, also after one that failed half way. They are ignored by
//! default and fail when their environment is unset.

use std::net::TcpListener as StdTcpListener;

use sqlx::PgConnection;
use tokeira_projection::HOME_CHECK_PERIOD;
use tokeira_proto::{
    common,
    enums::IndexedValueType,
    operatorservice::{AddSearchAttributesRequest, operator_service_client::OperatorServiceClient},
    taskqueue::TaskQueue,
    workflowservice::{
        CountWorkflowExecutionsRequest, GetSystemInfoRequest, StartWorkflowExecutionRequest,
        workflow_service_client::WorkflowServiceClient,
    },
};
use tokeira_storage::dsql::{
    ConnectionFactory, TOKEIRAD_OWNER, VISIBILITY_ORDERED_WORDS, control_lease_state_for_tests,
    schema_state_for_tests,
};
use tokeira_types::data_version::DATA_VERSION;
use tonic::transport::Channel;
use uuid::Uuid;

use super::{start_order_tests::until_answering, *};

/// The cluster and table the tests run against, from the environment.
pub(super) struct Live {
    pub(super) endpoint: String,
    pub(super) region: String,
    rate_limiter_table: String,
}

impl Live {
    pub(super) fn from_env() -> Self {
        // A server tells only its log why a shard doesn't answer yet. A test that
        // fails shows it. Nothing is lost if the process has a subscriber already.
        let _ = tracing_subscriber::fmt()
            .with_env_filter("info")
            .with_test_writer()
            .try_init();
        let var = |name: &str| {
            std::env::var(name)
                .unwrap_or_else(|_| panic!("set {name} to run the live schema check"))
        };
        Self {
            endpoint: var("TOKEIRA_DSQL_DISTRIBUTED_ENDPOINT"),
            region: var("TOKEIRA_DSQL_DISTRIBUTED_REGION"),
            rate_limiter_table: var("TOKEIRA_DSQL_DISTRIBUTED_RATE_LIMITER_TABLE"),
        }
    }

    /// A distributed node's configuration, its Nexus completion listener on
    /// `nexus`.
    pub(super) fn config(&self, nexus: u16) -> TokeiraConfig {
        let mut config = TokeiraConfig::default();
        config.infrastructure.storage = ConfigStorageKind::Dsql;
        config.infrastructure.dsql.endpoint = Some(self.endpoint.clone());
        config.infrastructure.dsql.region = Some(self.region.clone());
        config.infrastructure.dsql.rate_limiter_table = Some(self.rate_limiter_table.clone());
        config.policy.nexus_completion.http_addr = format!("127.0.0.1:{nexus}");
        config.policy.nexus_completion.system_callback_url = format!("http://127.0.0.1:{nexus}");
        // As when `tokeirad` loads its configuration. That gives it 32 shards.
        config.apply_storage_defaults();
        config
            .validate()
            .expect("a valid distributed configuration");
        config
    }

    /// The count every node here routes by. The store keeps the one it is created with.
    pub(super) fn shard_count(&self) -> u32 {
        self.config(free_port())
            .infrastructure
            .placement
            .shard_count
    }

    /// Start a distributed node, its gRPC listener on `grpc`, and wait until each
    /// of its shards answers. After that it changes no lease until it stops.
    pub(super) async fn start(&self, grpc: u16, nexus: u16) -> Result<Started> {
        self.start_with(grpc, nexus, self.shard_count()).await
    }

    /// [`Self::start`], for a node that can get only so many of its shards.
    async fn start_with(&self, grpc: u16, nexus: u16, shards: u32) -> Result<Started> {
        let start = AloneStart::default();
        let started = self.start_as(&start, grpc, self.config(nexus)).await?;
        soon_answering(&start, shards).await;
        Ok(started)
    }

    /// Start a node with `config`, and return as soon as it accepts calls. `start`
    /// tells how far it has got, and can stop it.
    pub(super) fn start_as<'a>(
        &self,
        start: &'a AloneStart,
        grpc: u16,
        config: TokeiraConfig,
    ) -> Step<'a, Result<Started>> {
        Box::pin(build_and_serve(
            SocketAddr::from(([127, 0, 0, 1], grpc)),
            Arc::new(config),
            ChasmExtensions::default(),
            start,
        ))
    }
}

/// The start or the stop of a node, in an allocation of its own.
///
/// An unoptimized build keeps room in a test's own frame for each future that the
/// test awaits, one beside the other. Those of a start and of a stop are large, and
/// a test's thread has a stack of 2 MiB, of which a start alone takes more than
/// half. So a function that isn't `async` makes these and returns the box: an
/// `async` one would only move that room into its own frame.
pub(super) type Step<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Stop a started node as `tokeirad` does on SIGTERM. Without its `storage` it gives
/// nothing back.
pub(super) fn stop_node(
    stack: ServerStack,
    storage: Option<NodeStorage>,
) -> Step<'static, Stopped> {
    async fn stop(stack: ServerStack, storage: Option<NodeStorage>) -> Stopped {
        let (server_task, _, stop, background, _, _, membership, _) = stack;
        stop.run(server_task, membership, storage, &background)
            .await
    }
    Box::pin(stop(stack, storage))
}

/// Wait until so many shards of the node answer.
///
/// Each may have been tried without success before that: a node tries one again
/// after 5 seconds. So this is what a test needs that calls a shard or compares
/// leases. That each has been tried says neither.
pub(super) async fn soon_answering(start: &AloneStart, shards: u32) {
    let answering = until_answering(start, shards);
    let answering = tokio::time::timeout(StdDuration::from_secs(60), answering).await;
    answering.unwrap_or_else(|_| {
        panic!(
            "{shards} shards should answer within a minute: {:?}",
            *start.watch().borrow()
        )
    });
}

/// An admin connection to a cluster on this release's schema, on which nobody
/// holds anything.
///
/// A test that failed half way or was killed can have left claims that last for
/// minutes, a lease that seems to belong to a later release and shards that its
/// node held. All of that goes first, since the preparation of the schema or the
/// test's first node would wait for it. The tests run one after another, so
/// nobody is using any of it.
pub(super) async fn unclaimed(live: &Live) -> PgConnection {
    let mut connection = ConnectionFactory::new(&live.endpoint, &live.region)
        .expect("a connection factory")
        .create_connection()
        .await
        .expect("an admin connection");
    let own_version = i32::try_from(DATA_VERSION.0).expect("a small number");
    for claim in [
        TOKEIRAD_OWNER,
        EMBEDDED_OWNER,
        "schema-prepare",
        "schema-migration",
    ] {
        match control_lease_state_for_tests::remove(&mut connection, claim).await {
            Err(SchemaCompatibilityError::Database(error)) if is_unbuilt(&error) => {}
            removed => removed.expect("the claim is removed"),
        }
    }
    let freed = sqlx::query(
        "UPDATE shard_lease SET held_until = now() - INTERVAL '1 second', data_version = $1 \
         WHERE held_until > now() OR data_version > $1",
    )
    .bind(own_version)
    .execute(&mut connection)
    .await;
    match freed {
        Err(error) if is_unbuilt(&error) => {}
        freed => drop(freed.expect("the leases are freed")),
    }
    schema_state_for_tests::bring_to_target(&mut connection, live.shard_count())
        .await
        .expect("the schema reaches the target");
    // The preparation can have marked them for this release.
    remove_claims(&mut connection).await;
    connection
}

/// Whether a statement failed because the database is empty, or still has the
/// schema of an earlier release: a table or a column is missing.
fn is_unbuilt(error: &sqlx::Error) -> bool {
    let code = error.as_database_error().and_then(|error| error.code());
    matches!(code.as_deref(), Some("42P01" | "42703"))
}

/// Leave the store without a claim of any process.
pub(super) async fn remove_claims(connection: &mut PgConnection) {
    for claim in [TOKEIRAD_OWNER, EMBEDDED_OWNER] {
        control_lease_state_for_tests::remove(connection, claim)
            .await
            .expect("the claim is removed");
    }
}

/// What a started node consists of.
pub(super) type Started = (
    ServerStack,
    Option<EngineSnapshotPolicy>,
    Option<NodeStorage>,
);

/// A loopback port nothing is bound to.
pub(super) fn free_port() -> u16 {
    StdTcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .expect("a free loopback port")
        .port()
}

pub(super) fn bindable(port: u16) -> bool {
    StdTcpListener::bind(("127.0.0.1", port)).is_ok()
}

/// Say that the lease in `row` belongs to a release with this data version.
///
/// DSQL has no lock on a row for which another statement waits. A lease that a later
/// release seems to own refuses every take instead, until this takes that back.
pub(super) async fn set_lease_version(connection: &mut PgConnection, row: Uuid, version: u32) {
    let version = i32::try_from(version).expect("a small number");
    sqlx::query("UPDATE shard_lease SET data_version = $2 WHERE shard_id = $1")
        .bind(row)
        .bind(version)
        .execute(connection)
        .await
        .expect("the lease's version is changed");
}

/// Start a node against the schema as the test left it, expect a refusal
/// whose error passes `$check`, and show that the refusal left nothing
/// started.
macro_rules! assert_refused_and_nothing_started {
    ($live:expr, $connection:expr, $check:expr) => {{
        let before = schema_state_for_tests::state($connection)
            .await
            .expect("the schema state reads");
        let (grpc, nexus) = (free_port(), free_port());
        let error = $live
            .start(grpc, nexus)
            .await
            .expect_err("the node refuses to start");
        let message = format!("{error:#}");
        assert!(($check)(&message), "unexpected refusal: {message}");
        assert_eq!(
            schema_state_for_tests::state($connection)
                .await
                .expect("the schema state reads"),
            before,
            "a refused start changes no ledger row, compatibility record or shard lease"
        );
        assert!(
            bindable(grpc) && bindable(nexus),
            "a refused start binds no listener"
        );
    }};
}

/// A listener cannot finish an interrupted creation on an empty store.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a live Aurora DSQL cluster and one DynamoDB rate limiter table; see docs/testing/dsql-live-suites.md"]
async fn a_schema_behind_the_target_is_refused_and_nothing_starts() {
    let live = Live::from_env();
    let mut connection = unclaimed(&live).await;
    let target = MigrationRunner::compatibility_contract().target_version;
    schema_state_for_tests::make_empty(&mut connection)
        .await
        .expect("no shard has served");
    schema_state_for_tests::forget_versions_from(&mut connection, target)
        .await
        .expect("the target is forgotten");

    assert_refused_and_nothing_started!(live, &mut connection, |message: &str| {
        message.contains(&format!("V{}", target - 1))
            && message.contains(&format!("V{target}"))
            && message.contains("tkr schema setup")
    });

    schema_state_for_tests::bring_to_target(&mut connection, live.shard_count())
        .await
        .expect("the schema returns to the target");
}

/// The schema at the release's target starts a node that serves (3.4).
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a live Aurora DSQL cluster and one DynamoDB rate limiter table; see docs/testing/dsql-live-suites.md"]
async fn a_schema_at_the_target_starts_and_serves() {
    let live = Live::from_env();
    unclaimed(&live).await;

    start_serve_and_stop(&live).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a live Aurora DSQL cluster and DynamoDB rate limiter"]
async fn a_served_store_needs_every_conversion_before_a_listener_claims_it() -> Result<()> {
    let live = Live::from_env();
    let mut connection = unclaimed(&live).await;
    let count = live.shard_count();
    start_serve_and_stop(&live).await;
    for name in schema_state_for_tests::CONVERSIONS {
        schema_state_for_tests::interrupt_conversion(&mut connection, name).await?;
        let markers = schema_state_for_tests::markers(&mut connection).await?;
        let claim = tokeira_storage::dsql::control_lease_state_for_tests::claim(
            &mut connection,
            "tokeirad-owner",
        )
        .await?;
        assert_refused_and_nothing_started!(live, &mut connection, |message: &str| message
            .contains(name)
            && message.contains("0.9.1"));
        assert_eq!(
            schema_state_for_tests::markers(&mut connection).await?,
            markers
        );
        assert_eq!(
            tokeira_storage::dsql::control_lease_state_for_tests::claim(
                &mut connection,
                "tokeirad-owner"
            )
            .await?,
            claim
        );
        schema_state_for_tests::reset_markers(&mut connection, count).await?;
    }
    Ok(())
}

/// A store that an earlier release has published to serves at once. The node finishes the
/// upgrade by itself once it has every shard. Its visibility pass begins only then, and
/// ends by itself while the node serves.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a live Aurora DSQL cluster and one DynamoDB rate limiter table; see docs/testing/dsql-live-suites.md"]
async fn live_visibility_pass_starts_after_the_finish() {
    let live = Live::from_env();
    let mut connection = unclaimed(&live).await;
    let shards = live.shard_count();
    // Each run of this test has names of its own, so nothing has to be removed.
    let id = format!("Notes{}", Uuid::new_v4().simple());
    let grpc = free_port();
    // It also leaves a lease of each shard, which the next node can take at once.
    serve_until(&live, grpc, shards, publish_a_note(grpc, &id))
        .await
        .expect("a run whose words are in order");
    let (namespace, run): (Uuid, Uuid) = sqlx::query_as(
        "SELECT namespace_id, run_key FROM execution_visibility_current WHERE business_id = $1",
    )
    .bind(&id)
    .fetch_one(&mut connection)
    .await
    .expect("the run is published");
    // 0.9.1 stored the value and each of its words, but not the words in order.
    let removed = sqlx::query(
        "DELETE FROM execution_visibility_attr_cell \
         WHERE namespace_id = $1 AND run_key = $2 AND value_discriminator = '~u1'",
    )
    .bind(namespace)
    .bind(run)
    .execute(&mut connection)
    .await
    .expect("the words in order are gone")
    .rows_affected();
    assert_eq!(removed, 1);
    schema_state_for_tests::leave_visibility_pass_unfinished(&mut connection)
        .await
        .expect("the pass has not run");
    schema_state_for_tests::record_upgrade_finished(&mut connection, false)
        .await
        .expect("the upgrade is open");
    let before = schema_state_for_tests::markers(&mut connection)
        .await
        .expect("the markers read");
    let leases = schema_state_for_tests::shard_leases(&mut connection)
        .await
        .expect("the leases read");
    let (last, ..) = *leases.last().expect("a lease of each shard");
    set_lease_version(&mut connection, last, DATA_VERSION.0 + 1).await;
    let grpc = free_port();
    let served = serve_until(&live, grpc, shards - 1, async {
        let mut client = WorkflowServiceClient::connect(node(grpc)).await?;
        let early = async {
            // The node has every shard but the last, so it has shard 0. Whoever has that
            // may run the pass, and looks once in each period whether it does.
            let mut looks = tokio::time::interval(HOME_CHECK_PERIOD);
            for _ in 0..5 {
                looks.tick().await;
                let written = written_by_the_pass(&mut connection, namespace, run).await?;
                ensure!(
                    written == (false, false),
                    "the pass began before the finish: {written:?}"
                );
            }
            let markers = schema_state_for_tests::markers(&mut connection).await?;
            ensure!(markers == before, "{markers:?} instead of {before:?}");
            // Until the end of the pass a node answers as 0.9.1 does.
            ensure!(found(&mut client, &id, "big").await? == 1);
            ensure!(found(&mut client, &id, "big cat").await? == 0);
            anyhow::Ok(())
        }
        .await;
        // Whatever came of that, the next test needs the lease.
        set_lease_version(&mut connection, last, DATA_VERSION.0).await;
        early?;

        let mut looks = tokio::time::interval(StdDuration::from_millis(500));
        while schema_state_for_tests::markers(&mut connection).await? == before {
            looks.tick().await;
        }
        let complete = tokio::time::Instant::now();
        while found(&mut client, &id, "big cat").await? == 0 {
            ensure!(
                complete.elapsed() < StdDuration::from_secs(5),
                "the node still matches one word at a time"
            );
            looks.tick().await;
        }
        let written = written_by_the_pass(&mut connection, namespace, run).await?;
        ensure!(written == (true, true), "{written:?}");
        anyhow::Ok(())
    })
    .await;
    schema_state_for_tests::finish_visibility_pass(&mut connection)
        .await
        .expect("the marker returns");
    served.expect("the pass runs after the finish");
}

/// Start a workflow whose ID and Text attribute are both named `id`, and wait until the
/// node at `grpc` finds it by two words in order.
async fn publish_a_note(grpc: u16, id: &str) -> Result<()> {
    OperatorServiceClient::connect(node(grpc))
        .await?
        .add_search_attributes(AddSearchAttributesRequest {
            namespace: "default".into(),
            search_attributes: [(id.into(), IndexedValueType::Text as i32)].into(),
        })
        .await?;
    let note = common::Payload {
        metadata: [("encoding".into(), b"json/plain".to_vec())].into(),
        data: br#""a big cat""#.to_vec(),
        ..Default::default()
    };
    let mut client = WorkflowServiceClient::connect(node(grpc)).await?;
    client
        .start_workflow_execution(StartWorkflowExecutionRequest {
            namespace: "default".into(),
            workflow_id: id.into(),
            workflow_type: Some(common::WorkflowType {
                name: "type".into(),
            }),
            task_queue: Some(TaskQueue {
                name: "queue".into(),
                ..Default::default()
            }),
            request_id: id.into(),
            search_attributes: Some(common::SearchAttributes {
                indexed_fields: [(id.into(), note)].into(),
            }),
            ..Default::default()
        })
        .await?;
    let mut looks = tokio::time::interval(StdDuration::from_millis(500));
    while found(&mut client, id, "big cat").await? == 0 {
        looks.tick().await;
    }
    Ok(())
}

/// How many workflows the node finds by `words` in the Text attribute.
async fn found(
    client: &mut WorkflowServiceClient<Channel>,
    attribute: &str,
    words: &str,
) -> Result<i64> {
    let request = CountWorkflowExecutionsRequest {
        namespace: "default".into(),
        query: format!("{attribute} = '{words}'"),
    };
    let counted = client.count_workflow_executions(request).await?;
    Ok(counted.into_inner().count)
}

/// Whether the store has the visibility pass's marker, complete or not, and whether the
/// run has its words in order.
async fn written_by_the_pass(
    connection: &mut PgConnection,
    namespace: Uuid,
    run: Uuid,
) -> Result<(bool, bool)> {
    Ok(sqlx::query_as(
        "SELECT EXISTS(SELECT 1 FROM execution_visibility_attr_copy WHERE name = $1), \
                EXISTS(SELECT 1 FROM execution_visibility_attr_cell \
                       WHERE namespace_id = $2 AND run_key = $3 AND value_discriminator = '~u1')",
    )
    .bind(VISIBILITY_ORDERED_WORDS)
    .bind(namespace)
    .bind(run)
    .fetch_one(connection)
    .await?)
}

/// Where clients of the node on this port connect.
fn node(grpc: u16) -> String {
    format!("http://127.0.0.1:{grpc}")
}

async fn start_serve_and_stop(live: &Live) {
    let shards = live.shard_count();
    serve_until(live, free_port(), shards, std::future::ready(())).await;
}

/// Start a node on `grpc`, call it once so many of its shards answer, and stop it once
/// `done` is, for which it has a minute from then on.
async fn serve_until<T>(live: &Live, grpc: u16, shards: u32, done: impl Future<Output = T>) -> T {
    let (stack, _snapshot, storage) = live
        .start_with(grpc, free_port(), shards)
        .await
        .expect("the node starts on the target schema");
    let mut client = WorkflowServiceClient::connect(format!("http://{}", stack.1))
        .await
        .expect("the node's listener accepts");
    client
        .get_system_info(GetSystemInfoRequest::default())
        .await
        .expect("the node serves");
    let done = tokio::time::timeout(StdDuration::from_secs(60), done).await;
    let stopped = stop_node(stack, storage).await;
    stopped.server.expect("the node shuts down cleanly");
    stopped
        .claim
        .expect("the node releases its single-node claim");
    done.expect("it takes less than a minute")
}

/// A schema one version past what the release reads is refused with the
/// assessment's report of a future schema (2.4, 2.5).
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a live Aurora DSQL cluster and one DynamoDB rate limiter table; see docs/testing/dsql-live-suites.md"]
async fn a_schema_past_what_the_release_reads_is_refused_and_nothing_starts() {
    let live = Live::from_env();
    let mut connection = unclaimed(&live).await;
    let later = MigrationRunner::compatibility_contract().maximum_readable_version + 1;
    schema_state_for_tests::record_unknown_version(&mut connection, later)
        .await
        .expect("a later version is recorded");

    assert_refused_and_nothing_started!(live, &mut connection, |message: &str| {
        message.contains("FutureSchema") && message.contains("a later release")
    });

    schema_state_for_tests::bring_to_target(&mut connection, live.shard_count())
        .await
        .expect("the schema returns to the target");
}
