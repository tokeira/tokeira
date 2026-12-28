//! Opt-in contracts on an ephemeral Aurora DSQL cluster. SQLx statement events
//! observe executed queries; per-run channels coordinate snapshot races without
//! delays, production switches, or changes to the connection director.

use std::{
    collections::BTreeMap,
    path::Path,
    sync::{LazyLock, Mutex},
};

use proptest::{
    prelude::*,
    test_runner::{TestCaseResult, TestRunner},
};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokeira_kernel::{
    RequestDedupeOp,
    limits::{RunLimit, RunLimitExceeded},
};
use tokeira_types::{ExecutionStatus, SearchAttrValue};
use tokio::{runtime::Runtime, sync::oneshot};
use tracing::{
    Event, Subscriber,
    field::{Field, Visit},
};
use tracing_subscriber::{Layer, layer::Context as LayerContext, prelude::*};

use super::*;
use crate::{
    api::ProjectionContext,
    dsql::{DsqlPoolConfig, DsqlStore, MigrationConfig, ReservoirConfig},
    memory::projection_accumulator_tests::{
        Observation, PreviousReleaseWrite, applied, commit as commit_once, complete, converted_run,
        following, fresh_transition, image_versions, observations, observe, previous_release_step,
        remember, reset_history, state_limit,
    },
    projection_accumulator_oracle::{
        legacy_workflow_projection_context_with_previous as legacy_image,
        workflow_projection_context as expected_image,
    },
};

/// Test-only points bracketing the repeatable-read snapshot's first read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum LoadStage {
    BeforeSnapshot,
    AfterHotRead,
}

struct Pause {
    stage: LoadStage,
    reached: oneshot::Sender<()>,
    resume: oneshot::Receiver<()>,
}

static PAUSES: LazyLock<Mutex<BTreeMap<RunKey, Pause>>> =
    LazyLock::new(|| Mutex::new(BTreeMap::new()));

async fn commit(
    repo: &dyn RunRepository,
    transition: Transition,
    bundle: bool,
    fence: WriteFence,
) -> Result<CommitResult> {
    // DSQL can abort even serial test writes during asynchronous catalog work.
    // Exercise the existing caller retry contract only for the repository's
    // normalized transaction abort; stale sequence/fence outcomes remain visible.
    for attempt in 0..10 {
        let result = commit_once(repo, transition.clone(), bundle, fence.clone()).await?;
        if attempt < 9
            && matches!(&result, CommitResult::Conflict { reason } if reason == "DSQL serialization conflict")
        {
            continue;
        }
        return Ok(result);
    }
    unreachable!("the final attempt always returns its outcome")
}

/// Suspend only the selected test-owned run, releasing the map before awaiting.
pub(super) async fn pause(key: RunKey, stage: LoadStage) {
    let pause = {
        let mut pauses = PAUSES.lock().unwrap();
        if pauses.get(&key).is_some_and(|pause| pause.stage == stage) {
            pauses.remove(&key)
        } else {
            None
        }
    };
    if let Some(pause) = pause {
        pause.reached.send(()).unwrap();
        pause.resume.await.unwrap();
    }
}

fn pause_at(key: RunKey, stage: LoadStage) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
    let (reached, wait) = oneshot::channel();
    let (resume, release) = oneshot::channel();
    assert!(
        PAUSES
            .lock()
            .unwrap()
            .insert(
                key,
                Pause {
                    stage,
                    reached,
                    resume: release
                }
            )
            .is_none()
    );
    (wait, resume)
}

#[derive(Clone, Default)]
struct Statements(Arc<Mutex<Vec<String>>>);

#[derive(Default)]
struct Statement {
    sql: String,
    summary: String,
}

impl Visit for Statement {
    fn record_str(&mut self, field: &Field, value: &str) {
        match field.name() {
            "db.statement" => self.sql = value.to_owned(),
            "summary" => self.summary = value.to_owned(),
            _ => {}
        }
    }
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.record_str(field, &format!("{value:?}"));
    }
}

impl<S: Subscriber> Layer<S> for Statements {
    fn on_event(&self, event: &Event<'_>, _: LayerContext<'_, S>) {
        if event.metadata().target() == "sqlx::query" {
            let mut statement = Statement::default();
            event.record(&mut statement);
            self.0.lock().unwrap().push(if statement.sql.is_empty() {
                statement.summary
            } else {
                statement.sql
            });
        }
    }
}

impl Statements {
    fn take(&self) -> Vec<String> {
        std::mem::take(&mut *self.0.lock().unwrap())
    }

    fn assert_no_projection_reads(&self) {
        let statements = self.take();
        assert!(
            statements.iter().any(|sql| sql.contains("workflow_hot")),
            "statement capture must observe actual SQL"
        );
        assert!(
            !statements
                .iter()
                .any(|sql| sql.to_ascii_uppercase().contains("SELECT")
                    && sql.contains("projection_log")),
            "projection SELECT: {statements:?}"
        );
    }
}

struct Fixture {
    pool: PgPool,
    store: DsqlStore,
    statements: Statements,
    owned: Mutex<BTreeMap<RunKey, (NamespaceId, WorkflowId)>>,
}

impl Fixture {
    async fn connect() -> Result<Self> {
        let url = std::env::var("TOKEIRA_DSQL_TEST_DATABASE_URL")
            .context("set the ephemeral Aurora DSQL test URL")?;
        let statements = Statements::default();
        tracing::subscriber::set_global_default(
            tracing_subscriber::registry().with(statements.clone()),
        )?;
        let pool = PgPoolOptions::new()
            .max_connections(8)
            .min_connections(8)
            .idle_timeout(None)
            .connect(&url)
            .await?;
        let store = DsqlStore::from_database_url_for_tests(
            url,
            DsqlPoolConfig {
                migration: MigrationConfig {
                    migrations_dir: Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations"),
                },
                reservoir: ReservoirConfig::default(),
                shard_count: 1,
                conflict_policy: CurrentExecutionConflictPolicy::Reject,
                ..DsqlPoolConfig::default()
            },
        )
        .await?;
        // ASYNC index completion can change the catalog between migration
        // transactions on a fresh DSQL cluster. Resume the idempotent runner
        // only for its explicit schema/serialization conflict, never DDL errors.
        for attempt in 0..20 {
            match store.migration_runner().apply(&pool, 1).await {
                Ok(_) => break,
                Err(error)
                    if attempt < 19
                        && error
                            .downcast_ref::<sqlx::Error>()
                            .and_then(|error| error.as_database_error())
                            .and_then(|error| error.code())
                            .is_some_and(|code| matches!(code.as_ref(), "OC001" | "40001")) => {}
                Err(error) => return Err(error),
            }
        }
        // The pool-based fixture migrator submits ASYNC indexes without the
        // production guarded migrator's completion barrier. Wait for those jobs
        // before properties begin, so catalog churn cannot abort fixture writes.
        let jobs = crate::dsql::schema_state_for_tests::fixture_statement(&pool, async |db| {
            sqlx::query_as::<_, (String, String)>(
                "SELECT job_id, status FROM sys.jobs WHERE job_type = 'INDEX_BUILD'",
            )
            .fetch_all(db)
            .await
        })
        .await?;
        for (job_id, status) in jobs {
            if status == "submitted" || status == "processing" {
                let completed =
                    crate::dsql::schema_state_for_tests::fixture_statement(&pool, async |db| {
                        sqlx::query_scalar::<_, bool>("CALL sys.wait_for_job($1)")
                            .bind(&job_id)
                            .fetch_one(db)
                            .await
                    })
                    .await?;
                anyhow::ensure!(completed, "fixture index build did not complete");
            } else {
                anyhow::ensure!(
                    status == "completed",
                    "fixture index build failed: {status}"
                );
            }
        }
        crate::dsql::schema_state_for_tests::refresh_fixture_sessions(&pool).await?;
        Ok(Self {
            pool,
            store,
            statements,
            owned: Mutex::new(BTreeMap::new()),
        })
    }

    fn repo(&self) -> &DsqlRunRepository {
        self.store.run_repository()
    }

    fn fresh(&self) -> Transition {
        let transition = fresh_transition(RunKey::new());
        self.track(&transition.next_state);
        transition
    }

    fn track(&self, state: &WorkflowState) {
        self.owned.lock().unwrap().insert(
            state.run_key,
            (state.namespace_id, state.workflow_id.clone()),
        );
    }

    fn recreated(&self) -> DsqlRunRepository {
        DsqlRunRepository::new_with_acquirer(
            self.repo().director.clone(),
            1,
            self.repo().projection_partition_count,
            CurrentExecutionConflictPolicy::Reject,
            Duration::seconds(30),
        )
        .unwrap()
    }

    async fn hot(&self, key: RunKey) -> (Vec<u8>, i64) {
        sqlx::query_as("SELECT state_data, history_size_bytes FROM workflow_hot WHERE run_key = $1")
            .bind(key.0)
            .fetch_one(&self.pool)
            .await
            .unwrap()
    }

    async fn image(&self, key: RunKey) -> Option<ProjectionContext> {
        sqlx::query_scalar::<_, Vec<u8>>("SELECT context_data FROM projection_log WHERE run_key = $1 ORDER BY transition_seq DESC LIMIT 1").bind(key.0).fetch_optional(&self.pool).await.unwrap().map(|bytes| codec::decode_projection_context(&bytes).unwrap())
    }

    async fn replace(&self, state: &WorkflowState, stats: i64, image: Option<(i32, i64, Vec<u8>)>) {
        let bytes = codec::encode_workflow_state(state).unwrap();
        self.replace_bytes(state.run_key, state.transition_seq, bytes, stats, image)
            .await;
    }

    async fn replace_bytes(
        &self,
        key: RunKey,
        seq: TransitionSeq,
        state: Vec<u8>,
        stats: i64,
        image: Option<(i32, i64, Vec<u8>)>,
    ) {
        let mut tx = self.pool.begin().await.unwrap();
        sqlx::query("UPDATE workflow_hot SET state_data = $2, transition_seq = $3, history_size_bytes = $4 WHERE run_key = $1")
            .bind(key.0).bind(state).bind(seq.0 as i64).bind(stats).execute(&mut *tx).await.unwrap();
        if let Some((partition, seq, bytes)) = image {
            sqlx::query("INSERT INTO projection_log (partition_id, fanout, run_key, transition_seq, context_data, ops_data) VALUES ($1, 1, $2, $3, $4, $5)")
                .bind(partition).bind(key.0).bind(seq).bind(bytes).bind(codec::LEGACY_EMPTY_PROJECTION_OPS_DATA).execute(&mut *tx).await.unwrap();
        }
        tx.commit().await.unwrap();
    }

    async fn prune(&self, key: RunKey) {
        sqlx::query("DELETE FROM projection_log WHERE run_key = $1")
            .bind(key.0)
            .execute(&self.pool)
            .await
            .unwrap();
    }

    async fn stored(&self, key: RunKey) -> WorkflowState {
        codec::decode_workflow_state(key, &self.hot(key).await.0).unwrap()
    }

    /// Give the run the past that [`converted_run`] describes.
    ///
    /// The conversion put the state's bytes in a table of their own. Here they are
    /// in the run's row, for which the load takes the same steps from there on.
    async fn convert(&self, key: RunKey, past: &[Observation]) {
        let stats = self.hot(key).await.1;
        let image = self.image(key).await.unwrap();
        let write = converted_run(&self.stored(key).await, image, past, stats);
        self.install(key, stats, write).await;
    }

    /// Let 0.9.1 record the run's next completion.
    async fn previous_release_write(&self, key: RunKey, observation: &Observation) {
        let (stored, stats) = self.hot(key).await;
        let newest = self.image(key).await;
        let write = previous_release_step(key, &stored, newest.as_ref(), observation, stats);
        self.install(key, stats, write).await;
    }

    async fn install(&self, key: RunKey, stats: i64, write: PreviousReleaseWrite) {
        let seq = codec::decode_workflow_state(key, &write.state)
            .unwrap()
            .transition_seq;
        let image = (0, write.image_seq.0 as i64, write.image);
        self.replace_bytes(key, seq, write.state, stats, Some(image))
            .await;
    }

    async fn cleanup(&self) {
        let owned = self.owned.lock().unwrap().clone();
        for (key, (namespace, workflow)) in owned {
            for statement in [
                "DELETE FROM projection_log WHERE run_key = $1",
                "DELETE FROM history_batch WHERE run_key = $1",
                "DELETE FROM request_dedupe WHERE run_key = $1",
                "DELETE FROM activity_dispatch WHERE run_key = $1",
                "DELETE FROM timer_bucket WHERE run_key = $1",
                "DELETE FROM workflow_hot WHERE run_key = $1",
            ] {
                sqlx::query(statement)
                    .bind(key.0)
                    .execute(&self.pool)
                    .await
                    .unwrap();
            }
            sqlx::query("DELETE FROM current_execution WHERE key = $1")
                .bind(DsqlRunRepository::current_execution_key(
                    namespace, &workflow,
                ))
                .execute(&self.pool)
                .await
                .unwrap();
        }
    }

    async fn durable(&self, key: RunKey) -> ((Vec<u8>, i64), Vec<(i64, Vec<u8>)>, Vec<i64>) {
        let hot = self.hot(key).await;
        let images = sqlx::query_as("SELECT transition_seq, context_data FROM projection_log WHERE run_key = $1 ORDER BY transition_seq, partition_id").bind(key.0).fetch_all(&self.pool).await.unwrap();
        let mut counts = Vec::new();
        for statement in [
            "SELECT count(*) FROM history_batch WHERE run_key = $1",
            "SELECT count(*) FROM request_dedupe WHERE run_key = $1",
            "SELECT count(*) FROM activity_dispatch WHERE run_key = $1",
            "SELECT count(*) FROM timer_bucket WHERE run_key = $1",
        ] {
            counts.push(
                sqlx::query_scalar(statement)
                    .bind(key.0)
                    .fetch_one(&self.pool)
                    .await
                    .unwrap(),
            );
        }
        (hot, images, counts)
    }
}

fn contract<S: Strategy>(
    strategy: S,
    case: impl Fn(&Runtime, &Fixture, S::Value) -> TestCaseResult,
) {
    let runtime = Runtime::new().unwrap();
    let fixture = runtime.block_on(Fixture::connect()).unwrap();
    let result = TestRunner::new(ProptestConfig {
        source_file: Some(file!()),
        ..ProptestConfig::with_cases(100)
    })
    .run(&strategy, |value| case(&runtime, &fixture, value));
    runtime.block_on(fixture.cleanup());
    result.unwrap();
}

// Feature: projection-accumulator, Property 1: no projection reads in commits
// Feature: projection-accumulator, Property 2: complete baseline image equivalence
// Feature: used-deployment-versions, Property 4: Images carry the list
// SQL commits write complete images, with each transition's list, without reading a
// preceding projection.
#[test]
#[ignore = "requires an ephemeral Aurora DSQL cluster"]
fn dsql_projection_accumulator_commit_images() {
    contract(observations(), |runtime, fixture, steps| {
        runtime.block_on(async {
            for bundle in [false, true] {
                let mut transition = fixture.fresh();
                let key = transition.next_state.run_key;
                for observation in &steps {
                    observe(&mut transition.next_state, observation);
                    // As the kernel's completion would add the reported version.
                    let reported = transition
                        .next_state
                        .versioning_info
                        .as_ref()
                        .and_then(|info| info.deployment_version.clone());
                    transition
                        .next_state
                        .add_used_deployment_version(reported.as_ref(), None);
                    let expected = expected_image(&transition.next_state, 0).unwrap();
                    let carried = transition
                        .next_state
                        .used_worker_deployment_versions
                        .clone();
                    fixture.statements.take();
                    let state = applied(
                        commit(fixture.repo(), transition, bundle, WriteFence::Unfenced)
                            .await
                            .unwrap(),
                    );
                    fixture.statements.assert_no_projection_reads();
                    fixture.statements.take();
                    prop_assert_eq!(
                        fixture.repo().load_run(key).await.unwrap(),
                        LoadedRun::Existing(state.clone())
                    );
                    fixture.statements.assert_no_projection_reads();
                    // Storage persists and returns the list the transition carried.
                    prop_assert_eq!(&state.used_worker_deployment_versions, &carried);
                    prop_assert_eq!(
                        codec::decode_workflow_state(key, &fixture.hot(key).await.0).unwrap(),
                        state.clone()
                    );
                    prop_assert_eq!(fixture.image(key).await, Some(expected));
                    transition = following(&state);
                }
                sqlx::query("UPDATE projection_log SET context_data = $2 WHERE run_key = $1")
                    .bind(key.0)
                    .bind(vec![255u8])
                    .execute(&fixture.pool)
                    .await
                    .unwrap();
                fixture.statements.take();
                let LoadedRun::Existing(state) = fixture.repo().load_run(key).await.unwrap() else {
                    panic!("ready")
                };
                applied(
                    commit(
                        fixture.repo(),
                        following(&state),
                        bundle,
                        WriteFence::Unfenced,
                    )
                    .await
                    .unwrap(),
                );
                fixture.statements.assert_no_projection_reads();
            }
            Ok(())
        })
    });
}

// Feature: projection-accumulator, Property 4: legacy loads validate one non-durable snapshot across historical partitions.
#[test]
#[ignore = "requires an ephemeral Aurora DSQL cluster"]
fn dsql_projection_accumulator_legacy_seeds() {
    contract(
        (
            prop::collection::vec("[ab]{0,8}", 0..16),
            64i32..128,
            0u8..9,
        ),
        |runtime, fixture, (values, partition, defect)| {
            runtime.block_on(async {
                let mut state = applied(
                    commit(fixture.repo(), fixture.fresh(), false, WriteFence::Unfenced)
                        .await
                        .unwrap(),
                );
                let key = state.run_key;
                fixture.prune(key).await;
                state.transition_seq = TransitionSeq(5);
                state.used_worker_deployment_versions = None;
                let mut image = legacy_image(&state, None, 37).unwrap();
                image.search_attributes.0.insert(
                    "TemporalUsedWorkerDeploymentVersions".into(),
                    SearchAttrValue::KeywordList(values.clone()),
                );
                match defect {
                    2 => image.namespace_id = NamespaceId::new(),
                    3 => image.workflow_id.0.push_str("-wrong"),
                    4 => image.run_id = RunId::new(),
                    6 => {
                        image
                            .search_attributes
                            .0
                            .remove("TemporalUsedWorkerDeploymentVersions");
                    }
                    7 => {
                        image.search_attributes.0.insert(
                            "TemporalUsedWorkerDeploymentVersions".into(),
                            SearchAttrValue::Keyword("wrong type".into()),
                        );
                    }
                    _ => {}
                }
                let bytes = if defect == 5 {
                    vec![255]
                } else {
                    codec::encode_projection_context(&image).unwrap()
                };
                fixture
                    .replace(
                        &state,
                        37,
                        (defect != 8).then_some((
                            partition,
                            if defect == 1 { 6 } else { 3 },
                            bytes,
                        )),
                    )
                    .await;
                let before = fixture.hot(key).await;
                fixture.statements.take();
                let loaded = fixture.repo().load_run_with_stats(key).await;
                let statements = fixture.statements.take();
                prop_assert!(
                    statements
                        .iter()
                        .any(|sql| sql.contains("projection_log") && sql.contains("SELECT"))
                );
                prop_assert!(
                    !statements
                        .iter()
                        .any(|sql| sql.to_ascii_uppercase().contains("UPDATE"))
                );
                prop_assert_eq!(fixture.hot(key).await, before);
                if (1..=5).contains(&defect) {
                    prop_assert!(loaded.is_err());
                } else {
                    let (LoadedRun::Existing(loaded), stats) = loaded.unwrap() else {
                        panic!("legacy")
                    };
                    prop_assert_eq!(stats.history_size_bytes, 37);
                    prop_assert_eq!(
                        loaded.used_worker_deployment_versions,
                        Some(if defect >= 6 { Vec::new() } else { values })
                    );
                }
                Ok(())
            })
        },
    );
}

// Feature: projection-accumulator, Property 4: rereads and images observe one real SQLx snapshot.
#[tokio::test]
#[ignore = "requires an ephemeral Aurora DSQL cluster"]
async fn dsql_projection_accumulator_snapshot_races() {
    let fixture = Fixture::connect().await.unwrap();
    for stage in [LoadStage::BeforeSnapshot, LoadStage::AfterHotRead] {
        for change in 0..3 {
            let mut original = applied(
                commit(fixture.repo(), fixture.fresh(), false, WriteFence::Unfenced)
                    .await
                    .unwrap(),
            );
            let key = original.run_key;
            fixture.prune(key).await;
            original.used_worker_deployment_versions = None;
            original.transition_seq = TransitionSeq(5);
            let mut image = legacy_image(&original, None, 50).unwrap();
            image.search_attributes.0.insert(
                "TemporalUsedWorkerDeploymentVersions".into(),
                SearchAttrValue::KeywordList(vec!["before".into()]),
            );
            fixture
                .replace(
                    &original,
                    50,
                    Some((65, 5, codec::encode_projection_context(&image).unwrap())),
                )
                .await;
            let (reached, resume) = pause_at(key, stage);
            let reader = fixture.recreated();
            let read = tokio::spawn(async move { reader.load_run_with_stats(key).await });
            reached.await.unwrap();
            let mut updated = original.clone();
            updated.transition_seq = TransitionSeq(6);
            image.search_attributes.0.insert(
                "TemporalUsedWorkerDeploymentVersions".into(),
                SearchAttrValue::KeywordList(vec!["after".into()]),
            );
            if change == 2 {
                sqlx::query("DELETE FROM workflow_hot WHERE run_key = $1")
                    .bind(key.0)
                    .execute(&fixture.pool)
                    .await
                    .unwrap();
            } else {
                if change == 1 {
                    updated.used_worker_deployment_versions = Some(vec!["durably-ready".into()]);
                }
                fixture
                    .replace(
                        &updated,
                        60,
                        Some((66, 6, codec::encode_projection_context(&image).unwrap())),
                    )
                    .await;
            }
            resume.send(()).unwrap();
            let (loaded, stats) = read.await.unwrap().unwrap();
            if stage == LoadStage::BeforeSnapshot && change == 2 {
                assert_eq!(loaded, LoadedRun::Absent);
                assert_eq!(stats.history_size_bytes, 0);
            } else {
                let LoadedRun::Existing(state) = loaded else {
                    panic!("snapshot")
                };
                if stage == LoadStage::AfterHotRead {
                    assert_eq!(state.transition_seq, TransitionSeq(5));
                    assert_eq!(stats.history_size_bytes, 50);
                    assert_eq!(
                        state.used_worker_deployment_versions,
                        Some(vec!["before".into()])
                    );
                    assert!(matches!(
                        commit(
                            fixture.repo(),
                            following(&state),
                            false,
                            WriteFence::Unfenced
                        )
                        .await
                        .unwrap(),
                        CommitResult::Conflict { .. }
                    ));
                } else {
                    assert_eq!(state.transition_seq, TransitionSeq(6));
                    assert_eq!(stats.history_size_bytes, 60);
                    assert_eq!(
                        state.used_worker_deployment_versions,
                        Some(vec![
                            if change == 1 {
                                "durably-ready"
                            } else {
                                "after"
                            }
                            .into()
                        ])
                    );
                }
            }
        }
    }
    fixture.cleanup().await;
}

// The same whole-log read finds an image that waits under another partition count.
#[tokio::test]
#[ignore = "requires an ephemeral Aurora DSQL cluster"]
async fn dsql_a_waiting_image_is_found_in_another_partition_only_when_asked() {
    let fixture = Fixture::connect().await.unwrap();
    let committed = commit(fixture.repo(), fixture.fresh(), false, WriteFence::Unfenced).await;
    let mut state = applied(committed.unwrap());
    let key = state.run_key;
    fixture.prune(key).await;
    state.transition_seq = TransitionSeq(5);
    let image = legacy_image(&state, None, 50).unwrap();
    // Beyond the partitions that this repository writes.
    let partition = fixture.repo().projection_partition_count + 1;
    let bytes = codec::encode_projection_context(&image).unwrap();
    let waiting = (i32::try_from(partition).unwrap(), 5, bytes);
    fixture.replace(&state, 50, Some(waiting)).await;
    let pending = |anywhere| {
        fixture
            .repo()
            .pending_visibility_image(key, DbClass::Projection, anywhere)
    };
    let (own, any) = (pending(false).await, pending(true).await);
    fixture.cleanup().await;
    assert_eq!(own.unwrap(), None);
    let any = any.unwrap().unwrap();
    assert_eq!((any.partition_id, any.transition_seq.0), (partition, 5));
}

// Feature: projection-accumulator, Property 7: every rejected commit preserves its entire write set.
#[test]
#[ignore = "requires an ephemeral Aurora DSQL cluster"]
fn dsql_projection_accumulator_failure_isolation() {
    contract(
        prop::collection::vec("[ab]{0,8}", 0..16),
        |runtime, fixture, values| {
            runtime.block_on(async {
                for bundle in [false, true] {
                    let mut start = fixture.fresh();
                    start.next_state.used_worker_deployment_versions = Some(values.clone());
                    start.request_dedupe_ops.push(RequestDedupeOp {
                        request_id: RequestId("duplicate".into()),
                    });
                    let winner = applied(
                        commit(fixture.repo(), start, bundle, WriteFence::Unfenced)
                            .await
                            .unwrap(),
                    );
                    let key = winner.run_key;
                    for failure in 0..6 {
                        let before = fixture.durable(key).await;
                        let mut transition = following(&winner);
                        transition.next_state.used_worker_deployment_versions = None;
                        let mut fence = WriteFence::Unfenced;
                        match failure {
                            // A fence no lease matches.
                            0 => {
                                fence = WriteFence::Lease(crate::ExecutionHomeFence {
                                    home: ShardId(0),
                                    owner: "owner".into(),
                                    epoch: ShardEpoch(999_999),
                                })
                            }
                            1 => transition.expected_seq = TransitionSeq::ZERO,
                            2 => transition.request_dedupe_ops.push(RequestDedupeOp {
                                request_id: RequestId("duplicate".into()),
                            }),
                            3 => {}
                            4 => {
                                transition.next_state.used_worker_deployment_versions =
                                    Some(values.clone());
                                transition.next_state.transition_seq = TransitionSeq(u64::MAX);
                            }
                            _ => {
                                transition.expected_seq = TransitionSeq::ZERO;
                                transition.next_state.run_key = RunKey::new();
                                transition.next_state.run_id = RunId::new();
                                fixture.track(&transition.next_state);
                            }
                        }
                        let result = commit(fixture.repo(), transition, bundle, fence).await;
                        match failure {
                            0 => prop_assert!(
                                result.as_ref().is_err_and(|error| error
                                    .downcast_ref::<crate::LeaseFenceLost>()
                                    .is_some()),
                                "the fence must win"
                            ),
                            1 => {
                                prop_assert!(
                                    matches!(result, Ok(CommitResult::Conflict { .. })),
                                    "OCC must win"
                                )
                            }
                            2 => prop_assert!(matches!(result, Ok(CommitResult::Duplicate))),
                            3 | 4 => prop_assert!(result.is_err()),
                            _ => prop_assert!(
                                matches!(result, Ok(CommitResult::CurrentExecutionConflict { .. })),
                                "current execution must win"
                            ),
                        }
                        prop_assert_eq!(fixture.durable(key).await, before);
                    }
                    let mut collision = expected_image(&winner, 0).unwrap();
                    collision.transition_count += 1;
                    let seq = winner.transition_seq.next();
                    let partition =
                        super::partition_for(key, fixture.repo().projection_partition_count) as i32;
                    fixture
                        .replace(
                            &winner,
                            0,
                            Some((
                                partition,
                                seq.0 as i64,
                                codec::encode_projection_context(&collision).unwrap(),
                            )),
                        )
                        .await;
                    let before = fixture.durable(key).await;
                    let mut transition = following(&winner);
                    transition.request_dedupe_ops.push(RequestDedupeOp {
                        request_id: RequestId("rolled-back".into()),
                    });
                    let result =
                        commit(fixture.repo(), transition, bundle, WriteFence::Unfenced).await;
                    prop_assert!(
                        result.is_err() || matches!(result, Ok(CommitResult::Conflict { .. })),
                        "collision must roll back"
                    );
                    prop_assert_eq!(fixture.durable(key).await, before);
                    fixture.prune(key).await;
                    let mut close = following(&winner);
                    close.next_state.status = ExecutionStatus::Completed;
                    close.next_state.closed_at = Some(winner.started_at);
                    let closed = applied(
                        commit(fixture.repo(), close, bundle, WriteFence::Unfenced)
                            .await
                            .unwrap(),
                    );
                    let deleted = fixture
                        .repo()
                        .delete_run_for_bundle(
                            key,
                            ShardId(0),
                            DeleteRunRequest {
                                expected_seq: closed.transition_seq,
                                deleted_at: closed.started_at,
                            },
                            WriteFence::Unfenced,
                        )
                        .await
                        .unwrap();
                    let DeleteRunResult::Deleted { tombstone } = deleted else {
                        panic!("delete")
                    };
                    prop_assert!(tombstone.context.search_attributes.0.is_empty());
                    prop_assert!(tombstone.context.memo.0.is_empty());
                }
                Ok(())
            })
        },
    );
}

// Feature: projection-accumulator, Property 8: SQL persists exactly the bytes used by growth admission.
#[test]
#[ignore = "requires an ephemeral Aurora DSQL cluster"]
fn dsql_projection_accumulator_growth_accounting() {
    contract(
        (prop::collection::vec("[ab]{0,80}", 0..140), any::<bool>()),
        |runtime, fixture, (values, observe_new)| {
            runtime.block_on(async {
                for bundle in [false, true] {
                    let mut start = fixture.fresh();
                    start.growth_limits = Some(state_limit(0));
                    let state = applied(
                        commit(fixture.repo(), start, bundle, WriteFence::Unfenced)
                            .await
                            .unwrap(),
                    );
                    let key = state.run_key;
                    let mut transition = following(&state);
                    transition.next_state.used_worker_deployment_versions = Some(values.clone());
                    observe(
                        &mut transition.next_state,
                        &(observe_new.then(|| "new".into()), 0, false),
                    );
                    let activity = crate::memory::projection_accumulator_tests::activity_fixture();
                    transition
                        .next_state
                        .activities
                        .insert(activity.activity_id.clone(), activity);
                    // The activity's empty input and absent header, one byte each.
                    let excluded = 2 * transition.next_state.activities.len();
                    // Storage keeps the list the transition carries: only a recorded
                    // completion adds its version (`used-deployment-versions` criterion 2.2).
                    let expected_state = transition.next_state.clone();
                    let expected = codec::encode_workflow_state(&expected_state).unwrap();
                    let measured = expected.len() - excluded;
                    transition.growth_limits = Some(state_limit(measured - 1));
                    let before = fixture.durable(key).await;
                    let error = commit(
                        fixture.repo(),
                        transition.clone(),
                        bundle,
                        WriteFence::Unfenced,
                    )
                    .await
                    .unwrap_err();
                    prop_assert_eq!(
                        error.downcast_ref::<RunLimitExceeded>().unwrap().limit,
                        RunLimit::StateSize
                    );
                    prop_assert_eq!(fixture.durable(key).await, before);
                    transition.growth_limits = Some(state_limit(measured));
                    let state = applied(
                        commit(fixture.repo(), transition, bundle, WriteFence::Unfenced)
                            .await
                            .unwrap(),
                    );
                    prop_assert_eq!(fixture.hot(key).await.0, expected);
                    prop_assert_eq!(
                        &state.used_worker_deployment_versions,
                        &expected_state.used_worker_deployment_versions
                    );
                    let mut close = following(&state);
                    close.next_state.status = ExecutionStatus::Completed;
                    close.growth_limits = Some(state_limit(0));
                    applied(
                        commit(fixture.repo(), close, bundle, WriteFence::Unfenced)
                            .await
                            .unwrap(),
                    );
                }
                Ok(())
            })
        },
    );
}

// Feature: projection-accumulator, Property 3: reset materialization creates no image, and the run lists
// the versions of the completions it copies (`used-deployment-versions` criterion 2.4).
#[test]
#[ignore = "requires an ephemeral Aurora DSQL cluster"]
fn dsql_projection_accumulator_reset_boundaries() {
    contract(
        prop::collection::vec("[ab]{0,8}", 0..16),
        |runtime, fixture, values| {
            runtime.block_on(async {
                for bundle in [false, true] {
                    let mut start = fixture.fresh();
                    start.next_state.used_worker_deployment_versions = Some(values.clone());
                    start.history_events = reset_history(&start.next_state).into();
                    start.event_principals = vec![None; start.history_events.len()].into();
                    start.next_state.last_event_id = 10;
                    start.next_state.status = ExecutionStatus::Completed;
                    let base = applied(
                        commit(fixture.repo(), start, bundle, WriteFence::Unfenced)
                            .await
                            .unwrap(),
                    );
                    let mut predecessor = base.run_key;
                    for (generation, changed) in [(0, false), (1, true)] {
                        let id = RunId::new();
                        let key = RunKey::derive(base.namespace_id, &base.workflow_id, id);
                        let expected = fixture
                            .repo()
                            .find_latest_run(base.namespace_id, &base.workflow_id)
                            .await
                            .unwrap();
                        fixture
                            .repo()
                            .materialize_reset_successor(
                                predecessor,
                                if generation == 0 { 10 } else { 7 },
                                id,
                                expected,
                                WriteFence::Unfenced,
                            )
                            .await
                            .unwrap();
                        let (blob, stats) = fixture.hot(key).await;
                        let mut state = codec::decode_workflow_state(key, &blob).unwrap();
                        fixture.track(&state);
                        // Event 10 copies the completions on v1 and v2; event 7, of the
                        // first reset's copy, only the one on v1.
                        let copied: Vec<String> = if generation == 0 {
                            vec!["deployment:v1".into(), "deployment:v2".into()]
                        } else {
                            vec!["deployment:v1".into()]
                        };
                        prop_assert_eq!(
                            &state.used_worker_deployment_versions,
                            &Some(copied.clone())
                        );
                        prop_assert!(fixture.image(key).await.is_none());
                        if generation == 1 {
                            state.used_worker_deployment_versions = None;
                            fixture.replace(&state, stats, None).await;
                            let result = commit(
                                fixture.repo(),
                                following(&state),
                                bundle,
                                WriteFence::Unfenced,
                            )
                            .await;
                            prop_assert!(result.is_err());
                        }
                        let LoadedRun::Existing(state) =
                            fixture.repo().load_run(key).await.unwrap()
                        else {
                            panic!("reset")
                        };
                        let mut transition = following(&state);
                        if changed {
                            observe(&mut transition.next_state, &(Some("v3".into()), 0, false));
                        }
                        let expected = expected_image(&transition.next_state, stats).unwrap();
                        let committed = applied(
                            commit(fixture.repo(), transition, bundle, WriteFence::Unfenced)
                                .await
                                .unwrap(),
                        );
                        // An older writer's reset, with no tag or image, is seeded empty.
                        prop_assert_eq!(
                            committed.used_worker_deployment_versions,
                            Some(if generation == 0 { copied } else { Vec::new() })
                        );
                        prop_assert_eq!(fixture.image(key).await, Some(expected));
                        predecessor = key;
                    }
                }
                Ok(())
            })
        },
    );
}

// Feature: projection-accumulator, Property 6: restart legacy writers and pruning
// The run's list survives completions that 0.9.1 records between this release's, and
// the loss of every image. Only a run that an older release wrote last depends on its
// image, until the first write after 0.9.1's conversion.
#[test]
#[ignore = "requires an ephemeral Aurora DSQL cluster"]
fn dsql_projection_accumulator_mixed_writers_and_pruning() {
    contract(
        (observations(), any::<bool>(), 0u8..4),
        |runtime, fixture, (steps, old_on_even, boundary)| {
            runtime.block_on(async {
                for bundle in [false, true] {
                    let mut start = fixture.fresh();
                    if boundary == 1 {
                        observe(&mut start.next_state, &(Some("inherited".into()), 0, false));
                    }
                    if boundary == 2 {
                        start.history_events = reset_history(&start.next_state).into();
                        start.event_principals = vec![None; start.history_events.len()].into();
                        start.next_state.last_event_id = 10;
                        start.next_state.status = ExecutionStatus::Completed;
                    }
                    let initial = applied(
                        commit(fixture.repo(), start, bundle, WriteFence::Unfenced)
                            .await
                            .unwrap(),
                    );
                    let mut key = initial.run_key;
                    if boundary == 2 {
                        let id = RunId::new();
                        let expected = fixture
                            .repo()
                            .find_latest_run(initial.namespace_id, &initial.workflow_id)
                            .await
                            .unwrap();
                        fixture
                            .repo()
                            .materialize_reset_successor(
                                key,
                                10,
                                id,
                                expected,
                                WriteFence::Unfenced,
                            )
                            .await
                            .unwrap();
                        key = RunKey::derive(initial.namespace_id, &initial.workflow_id, id);
                        let LoadedRun::Existing(state) =
                            fixture.repo().load_run(key).await.unwrap()
                        else {
                            panic!("reset")
                        };
                        fixture.track(&state);
                    }
                    let history_size = fixture.hot(key).await.1;
                    let (past, steps) = steps.split_at(if boundary == 3 {
                        steps.len().div_ceil(2)
                    } else {
                        0
                    });
                    let mut listed = if boundary == 3 {
                        fixture.convert(key, past).await;
                        let converted = fixture.stored(key).await;
                        prop_assert!(converted.used_worker_deployment_versions.is_none());
                        image_versions(&fixture.image(key).await.unwrap())
                    } else {
                        let stored = fixture.stored(key).await;
                        stored.used_worker_deployment_versions.unwrap()
                    };
                    for (index, observation) in steps.iter().enumerate() {
                        let before = fixture.hot(key).await;
                        let repo = fixture.recreated();
                        let LoadedRun::Existing(state) = repo.load_run(key).await.unwrap() else {
                            panic!("recreated")
                        };
                        prop_assert_eq!(
                            state.used_worker_deployment_versions.as_ref(),
                            Some(&listed)
                        );
                        prop_assert_eq!(fixture.hot(key).await, before);
                        let mut transition = following(&state);
                        complete(&mut transition.next_state, observation);
                        remember(&mut listed, observation);
                        let next = transition.next_state.clone();
                        if (index % 2 == 0) == old_on_even {
                            fixture.previous_release_write(key, observation).await;
                        } else {
                            applied(
                                commit(&repo, transition, bundle, WriteFence::Unfenced)
                                    .await
                                    .unwrap(),
                            );
                        }
                        // Whoever wrote, the state has the list and the image is complete.
                        prop_assert_eq!(&fixture.stored(key).await, &next);
                        prop_assert_eq!(
                            fixture.image(key).await,
                            Some(expected_image(&next, history_size).unwrap())
                        );
                        let LoadedRun::Existing(loaded) =
                            fixture.recreated().load_run(key).await.unwrap()
                        else {
                            panic!("load")
                        };
                        prop_assert_eq!(
                            loaded.used_worker_deployment_versions.as_ref(),
                            Some(&listed)
                        );
                    }
                    let LoadedRun::Existing(state) = fixture.repo().load_run(key).await.unwrap()
                    else {
                        panic!("final")
                    };
                    let mut persist = following(&state);
                    observe(&mut persist.next_state, &(None, 0, false));
                    persist
                        .next_state
                        .used_worker_deployment_versions
                        .as_mut()
                        .unwrap()
                        .push("retained-only".into());
                    let ready = applied(
                        commit(fixture.repo(), persist, bundle, WriteFence::Unfenced)
                            .await
                            .unwrap(),
                    );
                    prop_assert_eq!(
                        Some(image_versions(&fixture.image(key).await.unwrap())),
                        ready.used_worker_deployment_versions.clone()
                    );
                    fixture.prune(key).await;
                    let repo = fixture.recreated();
                    let LoadedRun::Existing(reloaded) = repo.load_run(key).await.unwrap() else {
                        panic!("ready after prune")
                    };
                    prop_assert_eq!(&reloaded, &ready);
                    let transition = following(&reloaded);
                    let expected = expected_image(&transition.next_state, history_size).unwrap();
                    let persisted = applied(
                        commit(&repo, transition, bundle, WriteFence::Unfenced)
                            .await
                            .unwrap(),
                    );
                    prop_assert_eq!(fixture.image(key).await, Some(expected.clone()));
                    prop_assert_eq!(
                        &persisted.used_worker_deployment_versions,
                        &Some(image_versions(&expected))
                    );

                    // 0.9.1 doesn't need the image of a run whose state has the list either.
                    fixture.prune(key).await;
                    fixture.previous_release_write(key, &(None, 0, false)).await;
                    let LoadedRun::Existing(kept) =
                        fixture.recreated().load_run(key).await.unwrap()
                    else {
                        panic!("old writer after prune")
                    };
                    prop_assert_eq!(
                        &kept.used_worker_deployment_versions,
                        &persisted.used_worker_deployment_versions
                    );
                    prop_assert_eq!(
                        fixture.image(key).await,
                        Some(expected_image(&kept, history_size).unwrap())
                    );

                    // Without a list in the state the image is the only copy here: no
                    // projector has given the run a visibility row.
                    let mut unseeded = kept;
                    unseeded.used_worker_deployment_versions = None;
                    fixture.replace(&unseeded, history_size, None).await;
                    fixture.prune(key).await;
                    let LoadedRun::Existing(lost) =
                        fixture.recreated().load_run(key).await.unwrap()
                    else {
                        panic!("unseeded control")
                    };
                    prop_assert_eq!(&lost.used_worker_deployment_versions, &Some(Vec::new()));
                    prop_assert_ne!(
                        lost.used_worker_deployment_versions,
                        ready.used_worker_deployment_versions
                    );
                }
                Ok(())
            })
        },
    );
}

impl Fixture {
    // The load reads the applied value once per image and never joins index cells.
    // Only None omits the value. Some(&[]) stores a present empty list.
    async fn applied_row(
        &self,
        state: &WorkflowState,
        run_id: RunId,
        seq: i64,
        versions: Option<&[&str]>,
    ) {
        let attr = "TemporalUsedWorkerDeploymentVersions";
        let registered = sqlx::query_scalar::<_, i64>(
            "SELECT attr_id FROM sa_registry WHERE namespace_id = $1 AND attr_name = $2",
        )
        .bind(state.namespace_id.0)
        .bind(attr)
        .fetch_optional(&self.pool)
        .await
        .unwrap();
        let attr_id = match registered {
            Some(attr_id) => attr_id,
            None => {
                let attr_id = ((uuid::Uuid::new_v4().as_u128() as i64) & i64::MAX).max(1);
                sqlx::query(
                    "INSERT INTO sa_registry (attr_id, namespace_id, attr_name, attr_type) \
                     VALUES ($1, $2, $3, 1)",
                )
                .bind(attr_id)
                .bind(state.namespace_id.0)
                .bind(attr)
                .execute(&self.pool)
                .await
                .unwrap();
                attr_id
            }
        };
        self.forget_applied_row(state).await;
        sqlx::query(
            "INSERT INTO execution_visibility_current (namespace_id, archetype_id, run_key, \
             business_id, run_id, authority_epoch, source_transition_seq, status_keyword, \
             lifecycle_state, start_time, update_time) \
             VALUES ($1, 0, $2, $3, $4, 0, $5, 'Running', 0, now(), now())",
        )
        .bind(state.namespace_id.0)
        .bind(state.run_key.0)
        .bind(&state.workflow_id.0)
        .bind(run_id.0)
        .bind(seq)
        .execute(&self.pool)
        .await
        .unwrap();
        let Some(versions) = versions else {
            return;
        };
        let value = codec::encode(&SearchAttrValue::KeywordList(
            versions.iter().map(|&version| version.to_owned()).collect(),
        ))
        .unwrap();
        sqlx::query(
            "INSERT INTO execution_visibility_attr_value (namespace_id, run_key, \
             authority_epoch, source_transition_seq, attr_id, attr_type, value_data) \
             VALUES ($1, $2, 0, $3, $4, 1, $5)",
        )
        .bind(state.namespace_id.0)
        .bind(state.run_key.0)
        .bind(seq)
        .bind(attr_id)
        .bind(&value)
        .execute(&self.pool)
        .await
        .unwrap();
    }

    async fn forget_applied_row(&self, state: &WorkflowState) {
        for statement in [
            "DELETE FROM execution_visibility_attr_value WHERE namespace_id = $1 AND run_key = $2",
            "DELETE FROM execution_visibility_current \
             WHERE namespace_id = $1 AND archetype_id = 0 AND run_key = $2",
        ] {
            sqlx::query(statement)
                .bind(state.namespace_id.0)
                .bind(state.run_key.0)
                .execute(&self.pool)
                .await
                .unwrap();
        }
    }

    /// A run left unseeded at sequence 5, as an earlier release wrote it, with its
    /// latest image at `image`'s sequence and versions, if any.
    async fn unseeded(&self, image: Option<(i64, &[&str])>) -> WorkflowState {
        let mut state = applied(
            commit(self.repo(), self.fresh(), false, WriteFence::Unfenced)
                .await
                .unwrap(),
        );
        self.prune(state.run_key).await;
        state.used_worker_deployment_versions = None;
        state.transition_seq = TransitionSeq(5);
        let image = image.map(|(seq, versions)| {
            let mut context = legacy_image(&state, None, 50).unwrap();
            context.search_attributes.0.insert(
                "TemporalUsedWorkerDeploymentVersions".into(),
                SearchAttrValue::KeywordList(versions.iter().map(|&v| v.to_owned()).collect()),
            );
            (65, seq, codec::encode_projection_context(&context).unwrap())
        });
        self.replace(&state, 50, image).await;
        state
    }

    async fn seed(&self, state: &WorkflowState) -> Result<Vec<String>> {
        let LoadedRun::Existing(loaded) = self.recreated().load_run(state.run_key).await? else {
            panic!("the run exists")
        };
        Ok(loaded
            .used_worker_deployment_versions
            .expect("the load seeds the run"))
    }
}

// Feature: projection-passes, criterion 2.4: once the projector deletes a run's
// applied images, its load seeds from the newer of its latest image and its applied
// value, both read in the load's own snapshot.
#[tokio::test]
#[ignore = "requires an ephemeral Aurora DSQL cluster"]
async fn dsql_projection_accumulator_seeds_from_the_newer_of_image_and_applied_value() {
    let fixture = Fixture::connect().await.unwrap();
    let mut states = Vec::new();

    // The image was applied, then deleted: the applied value seeds.
    let state = fixture.unseeded(None).await;
    fixture
        .applied_row(&state, state.run_id, 5, Some(&["a", "b", "a"]))
        .await;
    assert_eq!(fixture.seed(&state).await.unwrap(), ["a", "b", "a"]);
    states.push(state);

    // An older image is left behind, as under an earlier partition count.
    let state = fixture.unseeded(Some((3, &["a"]))).await;
    fixture
        .applied_row(&state, state.run_id, 5, Some(&["a", "b"]))
        .await;
    assert_eq!(fixture.seed(&state).await.unwrap(), ["a", "b"]);
    states.push(state);

    // The image is newer than the row: it seeds, as before.
    let state = fixture.unseeded(Some((5, &["x"]))).await;
    fixture
        .applied_row(&state, state.run_id, 4, Some(&["a"]))
        .await;
    assert_eq!(fixture.seed(&state).await.unwrap(), ["x"]);
    states.push(state);

    // An explicitly empty value supersedes an older image with versions.
    let state = fixture.unseeded(Some((3, &["a"]))).await;
    fixture
        .applied_row(&state, state.run_id, 5, Some(&[]))
        .await;
    assert_eq!(fixture.seed(&state).await.unwrap(), Vec::<String>::new());
    states.push(state);

    // A row without the value seeds an empty list.
    let state = fixture.unseeded(None).await;
    fixture.applied_row(&state, state.run_id, 5, None).await;
    assert_eq!(fixture.seed(&state).await.unwrap(), Vec::<String>::new());
    states.push(state);

    // A row newer than the state, or of another run, fails the load.
    let state = fixture.unseeded(Some((5, &["x"]))).await;
    fixture
        .applied_row(&state, state.run_id, 6, Some(&["a"]))
        .await;
    let error = format!("{:#}", fixture.seed(&state).await.unwrap_err());
    assert!(
        error.contains("visibility row sequence is newer than the loaded state"),
        "{error}"
    );
    states.push(state);
    let state = fixture.unseeded(None).await;
    fixture
        .applied_row(&state, RunId::new(), 5, Some(&["a"]))
        .await;
    let error = format!("{:#}", fixture.seed(&state).await.unwrap_err());
    assert!(
        error.contains("visibility row belongs to another run"),
        "{error}"
    );
    states.push(state);

    // The row is read in the load's snapshot: a row written after its first read,
    // newer than the state it read, stays out of the seed instead of failing it.
    let state = fixture.unseeded(Some((5, &["before"]))).await;
    let key = state.run_key;
    let (reached, resume) = pause_at(key, LoadStage::AfterHotRead);
    let reader = fixture.recreated();
    let read = tokio::spawn(async move { reader.load_run(key).await });
    reached.await.unwrap();
    fixture
        .applied_row(&state, state.run_id, 6, Some(&["after"]))
        .await;
    resume.send(()).unwrap();
    let LoadedRun::Existing(loaded) = read.await.unwrap().unwrap() else {
        panic!("the run exists")
    };
    assert_eq!(
        loaded.used_worker_deployment_versions,
        Some(vec!["before".to_owned()])
    );
    states.push(state);

    for state in &states {
        fixture.forget_applied_row(state).await;
    }
    fixture.cleanup().await;
}
