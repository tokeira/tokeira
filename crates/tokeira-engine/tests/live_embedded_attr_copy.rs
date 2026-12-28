#![cfg(feature = "dsql-integration")]

//! The background visibility pass over what each earlier release left, on a dedicated,
//! empty Aurora DSQL cluster: the engine starts before it, a projector runs beside it,
//! and both ways of matching Text are checked against the values. Uses the same calls
//! as the engine and the operator's command.

use std::{collections::BTreeMap, path::Path, sync::Arc};

use anyhow::{Context as _, Result, ensure};
use prost::Message;
use time::{Duration, OffsetDateTime};
use tokeira_chasm::{
    ChasmNode, Component, ExecutionKey, LifecycleState, NodeMetadata, VersionedTransition,
    archetype_id_for_fqn,
};
use tokeira_chasm_activity::{ActivityExecution, ActivityState};
use tokeira_config::{
    DsqlMigrationPolicy, EmbeddedDsqlLimits, EmbeddedEngineConfig, EmbeddedStorageConfig,
    ExistingEmbeddedDsqlConfig,
};
use tokeira_engine::{
    Engine, TokeiraConfig, UnresolvedRun, VisibilityRepairAction, visibility_pass,
    visibility_repair, visibility_status,
};
use tokeira_kernel::{BasicKernel, Command, Kernel, LoadedRun, StartRequest, WorkflowState};
use tokeira_projection::{
    ComponentQuery, ComponentVisibility, DsqlVisibilityStore, ProjectionSink, Projector,
    SearchAttrType, VisibilityPassOutcome, VisibilityStore,
};
use tokeira_proto::conversions::common::search_attributes_from_domain;
use tokeira_storage::{
    ChasmNodeRepository, DbClass, ExpectedVersion, NodeWrite, ProjectionRecord,
    codec::{
        PRE_OUTBOUND_WORKFLOW_STATE_ENVELOPE_VERSION, PREVIOUS_WORKFLOW_STATE_ENVELOPE_VERSION,
        WORKFLOW_STATE_ENVELOPE_VERSION,
    },
    dsql::{
        DsqlPoolConfig, DsqlStore, MigrationConfig, VISIBILITY_ATTR_COPY, codec,
        schema_state_for_tests::{self, fixture_statement},
    },
};
use tokeira_types::{
    ArchetypeId, NamespaceId, RequestContext, RunId, RunKey, SearchAttrValue, SearchAttributes,
    TaskQueueName, TransitionSeq, VisibilityLifecycleState, WorkflowId, WorkflowType,
};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

struct LiveCluster {
    url: String,
    cluster_id: String,
    cluster_arn: String,
    endpoint: String,
    region: String,
}

impl LiveCluster {
    fn from_env() -> Option<Self> {
        let var = |name: &str| std::env::var(name).ok();
        Some(Self {
            url: var("TOKEIRA_DSQL_TEST_DATABASE_URL")?,
            cluster_id: var("TOKEIRA_DSQL_TEST_CLUSTER_ID")?,
            cluster_arn: var("TOKEIRA_DSQL_TEST_CLUSTER_ARN")?,
            endpoint: var("TOKEIRA_DSQL_TEST_ENDPOINT")?,
            region: var("TOKEIRA_DSQL_TEST_REGION")?,
        })
    }
}

#[tokio::test]
async fn the_visibility_pass_completes_what_earlier_releases_left_while_the_store_serves()
-> Result<()> {
    let Some(cluster) = LiveCluster::from_env() else {
        return Ok(());
    };
    // Bring the schema to this release's target, as an operator's upgrade would.
    let pool = sqlx::PgPool::connect(&cluster.url).await?;
    let pool_config = DsqlPoolConfig {
        // nextest starts this test in its crate directory, not the workspace root.
        migration: MigrationConfig {
            migrations_dir: Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../tokeira-storage/migrations"),
        },
        ..DsqlPoolConfig::default()
    };
    let partitions = pool_config.projection_partition_count;
    let store = DsqlStore::from_database_url_for_tests(cluster.url.clone(), pool_config).await?;
    let server = TokeiraConfig::default();
    let shard_count = server.infrastructure.placement.shard_count;
    store.migration_runner().apply(&pool, shard_count).await?;
    for sql in [
        "SELECT 1 FROM execution_visibility_current LIMIT 1",
        "SELECT 1 FROM workflow_hot LIMIT 1",
        "SELECT 1 FROM chasm_node LIMIT 1",
        "SELECT 1 FROM projection_log LIMIT 1",
    ] {
        ensure!(
            fixture_statement(&pool, async |db| sqlx::query(sql).fetch_optional(db).await)
                .await?
                .is_none(),
            "the visibility pass's test needs an empty, dedicated database"
        );
    }
    // Creation finished every step. A store that 0.9.1 served has only the copy of the
    // attributes behind it.
    let mut connection = pool.acquire().await?;
    schema_state_for_tests::leave_visibility_pass_unfinished(&mut connection).await?;
    let namespace_id = Uuid::new_v4();
    fixture_statement(&pool, async |db| {
        sqlx::query(
            "INSERT INTO execution_visibility_current (namespace_id, archetype_id, run_key, \
         business_id, run_id, authority_epoch, source_transition_seq, status_keyword, \
         lifecycle_state, start_time, update_time) \
         VALUES ($1, 0, $2, 'embedded', $2, 4, 9, 'Running', 0, now(), now())",
        )
        .bind(namespace_id)
        .bind(Uuid::new_v4())
        .execute(db)
        .await
    })
    .await?;
    let config = EmbeddedEngineConfig {
        server,
        storage: EmbeddedStorageConfig::ExistingDsql(ExistingEmbeddedDsqlConfig {
            region: cluster.region,
            cluster_id: cluster.cluster_id,
            cluster_arn: cluster.cluster_arn,
            endpoint: cluster.endpoint,
            migration_policy: DsqlMigrationPolicy::ValidateOnly,
            limits: EmbeddedDsqlLimits::default(),
        }),
        startup_timeout_ms: 600_000,
    };
    Engine::start_with_embedded_config(config.clone())
        .await
        .context("a store whose pass hasn't run starts")?
        .shutdown()
        .await
        .context("the first engine shuts down")?;
    // The pass of that engine may have begun.
    schema_state_for_tests::leave_visibility_pass_unfinished(&mut connection).await?;
    drop(connection);

    let mut sound = Fixtures::new(&pool, &store, partitions).await?;
    let mut unsound = Fixtures::new(&pool, &store, partitions).await?;
    let exercised = exercise(&mut sound, &mut unsound).await;
    sound.clear().await?;
    unsound.clear().await?;
    clear_namespace(&pool, namespace_id).await?;
    store.shutdown().await?;
    let restarted = async {
        Engine::start_with_embedded_config(config)
            .await
            .context("the engine starts after the pass")?
            .shutdown()
            .await
            .context("the second engine shuts down")
    }
    .await;
    pool.close().await;
    exercised?;
    restarted
}

const OLDER: u32 = PREVIOUS_WORKFLOW_STATE_ENVELOPE_VERSION;
const CURRENT: u32 = WORKFLOW_STATE_ENVELOPE_VERSION;

async fn exercise(sound: &mut Fixtures<'_>, unsound: &mut Fixtures<'_>) -> Result<()> {
    let (pool, store) = (sound.pool, sound.store);
    for envelope in [OLDER, PRE_OUTBOUND_WORKFLOW_STATE_ENVELOPE_VERSION, CURRENT] {
        for value in [
            Some("東京"),
            Some("!!!"),
            Some(""),
            Some("hello"),
            Some("hello world"),
            None,
        ] {
            sound.workflow(envelope, 1, value).await?;
        }
    }
    let extension = sound.extension().await?;
    let activity = archetype_id_for_fqn(ActivityExecution::FQN);
    let expected = unsound.unresolvable(activity).await?;

    let visibility = || DsqlVisibilityStore::new(store.connection_director_arc());
    let (cancel, pages) = (CancellationToken::new(), watch::Sender::new(0));
    // No release from 0.7.0 on has served the store, so the rows that the pass completes
    // may be missing.
    sqlx::query("UPDATE execution_visibility_attr_copy SET completed_at = NULL WHERE name = $1")
        .bind(VISIBILITY_ATTR_COPY)
        .execute(pool)
        .await?;
    let refused = visibility_pass(store).run(&cancel, &pages).await;
    ensure!(refused.outcome == VisibilityPassOutcome::AttributeCopyUnfinished);
    let markers: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM execution_visibility_attr_copy")
        .fetch_one(pool)
        .await?;
    ensure!(markers == 1, "a pass that can't start wrote its marker");
    sqlx::query("UPDATE execution_visibility_attr_copy SET completed_at = now() WHERE name = $1")
        .bind(VISIBILITY_ATTR_COPY)
        .execute(pool)
        .await?;
    // Until the pass has restored a value without an ASCII word, it reads as absent.
    sound.answers(false, false).await?;

    let ahead = sound.workflow(CURRENT, 2, Some("東京")).await?;
    let waiting = sound.workflow(CURRENT, 2, Some("東京")).await?;
    let image = sound.image(&waiting).await?;
    sound.enqueue(&image).await?;
    let deleted = sound.workflow(CURRENT, 2, Some("東京")).await?;
    let mut image = sound.image(&deleted).await?;
    image.context.lifecycle_state = VisibilityLifecycleState::Deleted;
    image.context.search_attributes = SearchAttributes::default();
    image.context.memo = Default::default();
    sqlx::query("DELETE FROM workflow_hot WHERE run_key = $1")
        .bind(deleted.run_key.0)
        .execute(pool)
        .await?;
    sound.enqueue(&image).await?;
    sound.values.pop();
    sound.activity("activity", 1).await?;
    let ahead_root = sound.activity("ahead", 2).await?;

    let pass = visibility_pass(store);
    let project = async {
        for image in &sound.waiting {
            Projector {
                log: store.projection_log().clone(),
                sink: visibility(),
                partition_id: image.partition_id,
                fanout: 1,
                page_size: 256,
            }
            .pass(&cancel)
            .await;
        }
    };
    let (report, ()) = tokio::join!(pass.run(&cancel, &pages), project);
    ensure!(
        report.outcome == VisibilityPassOutcome::Completed,
        "{report:?}"
    );
    ensure!(
        report.counts.unresolved == u64::try_from(expected.len())?,
        "{report:?}"
    );
    ensure!(report.counts.restored > 0 && report.counts.given_words > 0);
    let status = visibility_status(store).await?;
    ensure!(status.complete);
    let found: BTreeMap<Uuid, &str> = status
        .unresolved
        .iter()
        .map(|run| (run.run_key, run.reason.as_str()))
        .collect();
    ensure!(found == expected, "{found:#?} instead of {expected:#?}");

    // The values are the same under both ways of matching, and each way answers its own.
    sound.answers(true, true).await?;
    let mut connection = pool.acquire().await?;
    schema_state_for_tests::leave_visibility_pass_unfinished(&mut connection).await?;
    sound.answers(false, true).await?;
    // Starting over from the head finds every run complete.
    let again = visibility_pass(store).run(&cancel, &pages).await;
    ensure!(again.outcome == VisibilityPassOutcome::Completed);
    ensure!(
        again.counts.restored + again.counts.given_words + again.counts.moved == 0,
        "{again:?}"
    );
    sound.answers(true, true).await?;
    let at_once = visibility_pass(store).run(&cancel, &pages).await;
    ensure!(at_once.outcome == VisibilityPassOutcome::Completed);
    ensure!(at_once.counts.reached == 0, "{at_once:?}");

    let published: (i64, i64) = sqlx::query_as(
        "SELECT source_transition_seq, history_size_bytes
         FROM execution_visibility_current WHERE run_key = $1",
    )
    .bind(ahead.run_key.0)
    .fetch_one(pool)
    .await?;
    ensure!(published == (2, 123), "{published:?}");
    let lifecycle: i16 = sqlx::query_scalar(
        "SELECT lifecycle_state FROM execution_visibility_current WHERE run_key = $1",
    )
    .bind(deleted.run_key.0)
    .fetch_one(pool)
    .await?;
    ensure!(lifecycle == VisibilityLifecycleState::Deleted.to_db_smallint());
    let published: (i64, i64) = sqlx::query_as(
        "SELECT authority_epoch, source_transition_seq
         FROM execution_visibility_current WHERE run_key = $1",
    )
    .bind(ahead_root.0)
    .fetch_one(pool)
    .await?;
    ensure!(published == (0, 2), "{published:?}");
    for (archetype, count) in [(activity, 2), (extension, 1)] {
        let handle = ComponentVisibility::new(
            Arc::new(visibility()),
            sound.namespace,
            ArchetypeId(archetype),
        );
        ensure!(handle.count(Some("Notes = '東京'")).await? == count);
    }
    unsound.repairs(&status.unresolved).await
}

fn state(namespace_id: NamespaceId) -> WorkflowState {
    let now = OffsetDateTime::UNIX_EPOCH;
    let run_id = RunId::new();
    let workflow_id = WorkflowId(run_id.0.to_string());
    let start = StartRequest {
        advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
        initiator: None,
        run_key: RunKey::derive(namespace_id, &workflow_id, run_id),
        namespace_id,
        workflow_id,
        run_id,
        workflow_type: WorkflowType("workflow".into()),
        task_queue: TaskQueueName("queue".into()),
        deployment: None,
        build_id: None,
        versioning_override: None,
        workflow_start_delay: None,
        client_cron_schedule: None,
        completion_callbacks: Vec::new(),
        user_metadata: None,
        links: Vec::new(),
        on_conflict_options: None,
        priority: None,
        input: Default::default(),
        header: None,
        memo: Default::default(),
        search_attributes: Default::default(),
        workflow_execution_timeout: None,
        workflow_run_timeout: None,
        workflow_task_timeout: Duration::seconds(10),
        retry_policy: None,
        conflict_policy: tokeira_kernel::WorkflowIdConflictPolicy::Fail,
        reuse_policy: tokeira_kernel::WorkflowIdReusePolicy::AllowDuplicate,
        attempt: 1,
        continued_execution_run_id: None,
        first_execution_run_id: None,
        parent_run_key: None,
        parent_workflow_id: None,
        parent_run_id: None,
        parent_namespace_id: None,
        parent_namespace_name: None,
        parent_initiated_event_id: 0,
        root_workflow_id: None,
        root_run_id: None,
        original_execution_run_id: None,
        continued_failure: None,
        last_completion_result: None,
        first_run_started_at: None,
        request: RequestContext::unattributed(now),
        now,
        cron_schedule: None,
        eager_execution_accepted: false,
        reserved_poller_identity: None,
        inherited_versioning_info: None,
    };
    BasicKernel
        .apply(LoadedRun::Absent, Command::Start(start))
        .expect("valid workflow fixture")
        .next_state
}

struct Fixtures<'a> {
    pool: &'a sqlx::PgPool,
    store: &'a DsqlStore,
    partitions: u32,
    namespace: NamespaceId,
    attr: i64,
    /// The value of each workflow run.
    values: Vec<Option<&'static str>>,
    /// What waits in the projection log.
    waiting: Vec<ProjectionRecord>,
}

impl<'a> Fixtures<'a> {
    async fn new(pool: &'a sqlx::PgPool, store: &'a DsqlStore, partitions: u32) -> Result<Self> {
        let namespace = NamespaceId::new();
        let attr = DsqlVisibilityStore::new(store.connection_director_arc())
            .register_attr(namespace, "Notes".into(), SearchAttrType::Text)
            .await?;
        Ok(Self {
            pool,
            store,
            partitions,
            namespace,
            attr: i64::try_from(attr.0)?,
            values: Vec::new(),
            waiting: Vec::new(),
        })
    }

    async fn publish(&self, key: RunKey, business: &str, id: Uuid, archetype: u32) -> Result<()> {
        sqlx::query(
            "INSERT INTO execution_visibility_current(namespace_id,archetype_id,run_key,
                 business_id,run_id,authority_epoch,source_transition_seq,status_keyword,
                 lifecycle_state,start_time,update_time,task_queue,history_size_bytes)
             VALUES($1,$2,$3,$4,$5,0,1,'Running',0,now(),now(),'queue',0)",
        )
        .bind(self.namespace.0)
        .bind(i64::from(archetype))
        .bind(key.0)
        .bind(business)
        .bind(id)
        .execute(self.pool)
        .await?;
        Ok(())
    }

    fn encoded(envelope: u32, state: &WorkflowState) -> Result<Vec<u8>> {
        match envelope {
            CURRENT => codec::encode_workflow_state(state),
            0 => codec::encode(state),
            older => codec::encode(&(older, state)),
        }
    }

    /// A run that a release before this one published at 1 and whose state is at `seq`.
    /// Those releases stored nothing for a value without an ASCII word, and no value's
    /// words in order.
    async fn workflow(
        &mut self,
        envelope: u32,
        seq: u64,
        value: Option<&'static str>,
    ) -> Result<WorkflowState> {
        let mut state = state(self.namespace);
        if let Some(value) = value {
            state
                .search_attributes
                .0
                .insert("Notes".into(), SearchAttrValue::Text(value.into()));
        }
        state.transition_seq = TransitionSeq(seq);
        self.publish(state.run_key, &state.workflow_id.0, state.run_id.0, 0)
            .await?;
        sqlx::query(
            "INSERT INTO workflow_hot(run_key,namespace_id,workflow_id,shard_id,transition_seq,
                 state_data,history_size_bytes) VALUES($1,$2,$3,$4,$5,$6,123)",
        )
        .bind(state.run_key.0)
        .bind(self.namespace.0)
        .bind(&state.workflow_id.0)
        .bind(Uuid::new_v4())
        .bind(i64::try_from(seq)?)
        .bind(Self::encoded(envelope, &state)?)
        .execute(self.pool)
        .await?;
        if let Some(value) = value.filter(|value| value.contains("hello")) {
            self.index(state.run_key, value).await?;
        }
        self.values.push(value);
        Ok(state)
    }

    /// The rows for the ASCII words of a run's value.
    async fn index(&self, key: RunKey, value: &str) -> Result<()> {
        self.store_value(key, value).await?;
        for word in value.split(' ') {
            self.store_cell(key, word, Some(word)).await?;
        }
        Ok(())
    }

    async fn store_value(&self, key: RunKey, value: &str) -> Result<()> {
        sqlx::query(
            "INSERT INTO execution_visibility_attr_value(namespace_id,run_key,
                 authority_epoch,source_transition_seq,attr_id,attr_type,value_data)
             VALUES($1,$2,0,1,$3,6,$4)",
        )
        .bind(self.namespace.0)
        .bind(key.0)
        .bind(self.attr)
        .bind(codec::encode(&SearchAttrValue::Text(value.into()))?)
        .execute(self.pool)
        .await?;
        Ok(())
    }

    async fn store_cell(&self, key: RunKey, name: &str, word: Option<&str>) -> Result<()> {
        sqlx::query(
            "INSERT INTO execution_visibility_attr_cell(namespace_id,run_key,
                 authority_epoch,source_transition_seq,attr_id,attr_type,
                 value_discriminator,text_token) VALUES($1,$2,0,1,$3,6,$4,$5)",
        )
        .bind(self.namespace.0)
        .bind(key.0)
        .bind(self.attr)
        .bind(name)
        .bind(word)
        .execute(self.pool)
        .await?;
        Ok(())
    }

    async fn image(&self, state: &WorkflowState) -> Result<ProjectionRecord> {
        self.store
            .run_repository()
            .workflow_visibility_image(state.run_key, DbClass::Read)
            .await?
            .context("missing fixture")
    }

    /// Put an image in the log where a node that commits it would.
    async fn enqueue(&mut self, image: &ProjectionRecord) -> Result<()> {
        ensure!(image.partition_id == image.run_key.0.as_u128() as u32 % self.partitions);
        sqlx::query(
            "INSERT INTO projection_log(partition_id,fanout,run_key,transition_seq,
                 context_data,ops_data) VALUES($1,1,$2,$3,$4,$5)",
        )
        .bind(i32::try_from(image.partition_id)?)
        .bind(image.run_key.0)
        .bind(i64::try_from(image.transition_seq.0)?)
        .bind(codec::encode_projection_context(&image.context)?)
        .bind(codec::LEGACY_EMPTY_PROJECTION_OPS_DATA)
        .execute(self.pool)
        .await?;
        self.waiting.push(image.clone());
        Ok(())
    }

    async fn activity(&self, business: &str, seq: i64) -> Result<RunKey> {
        let archetype = archetype_id_for_fqn(ActivityExecution::FQN);
        let run = RunKey(Uuid::new_v4());
        let key = ExecutionKey::new(self.namespace.0.to_string(), business, run.0.to_string());
        self.publish(run, business, run.0, archetype).await?;
        let attributes =
            SearchAttributes([("Notes".into(), SearchAttrValue::Text("東京".into()))].into());
        let data = ActivityState {
            activity_id: business.into(),
            search_attributes: search_attributes_from_domain(&attributes).encode_to_vec(),
            ..Default::default()
        }
        .encode_to_vec();
        let node = ChasmNode {
            data: Some(data),
            metadata: NodeMetadata::new(
                archetype,
                Some(LifecycleState::Running),
                VersionedTransition::new(0, seq),
            ),
        };
        self.store
            .chasm_node_repository()
            .persist_dirty(
                &key,
                vec![NodeWrite {
                    encoded_path: vec![],
                    node,
                    expected: ExpectedVersion::Absent,
                }],
            )
            .await?;
        Ok(run)
    }

    /// A component of an embedding host. Nothing in this process can read its state,
    /// and its releases stored every value.
    async fn extension(&self) -> Result<u32> {
        let archetype = archetype_id_for_fqn("example.Extension");
        let run = RunKey(Uuid::new_v4());
        self.publish(run, "extension", run.0, archetype).await?;
        self.store_value(run, "東京").await?;
        self.store_cell(run, "", None).await?;
        Ok(archetype)
    }

    /// Check list and count over the workflow runs. A value without an ASCII word counts
    /// as absent until it is `restored`.
    async fn answers(&self, ordered: bool, restored: bool) -> Result<()> {
        // A store that has just read the marker may answer the earlier way for a while.
        let visibility = DsqlVisibilityStore::new(self.store.connection_director_arc());
        let handle =
            ComponentVisibility::new(Arc::new(visibility), self.namespace, ArchetypeId::WORKFLOW);
        let count = |matches: &dyn Fn(Option<&str>) -> bool| {
            self.values
                .iter()
                .map(|value| value.filter(|value| restored || value.contains("hello")))
                .filter(|value| matches(*value))
                .count()
        };
        for (query, expected) in [
            (
                "Notes = '東京'",
                count(&|value| ordered && value == Some("東京")),
            ),
            (
                "Notes = 'hello'",
                count(&|value| value.is_some_and(|value| value.contains("hello"))),
            ),
            (
                "Notes = 'hello world'",
                count(&|value| ordered && value == Some("hello world")),
            ),
            ("Notes != 'x'", count(&|value| !ordered || value.is_some())),
            ("Notes IS NULL", count(&|value| value.is_none())),
        ] {
            let context = format!("{query}, ordered {ordered}, restored {restored}");
            let counted = handle.count(Some(query)).await?;
            ensure!(
                counted == i64::try_from(expected)?,
                "{context}: counted {counted} instead of {expected}"
            );
            let listed = handle
                .list(ComponentQuery {
                    query: Some(query.to_string()),
                    page_size: 100,
                    ..Default::default()
                })
                .await?
                .executions
                .len();
            ensure!(
                listed == expected,
                "{context}: listed {listed} instead of {expected}"
            );
        }
        Ok(())
    }

    async fn set(&self, sql: &'static str, key: RunKey) -> Result<()> {
        sqlx::query(sql).bind(key.0).execute(self.pool).await?;
        Ok(())
    }

    /// Runs that nothing can complete, with the reason that the pass gives for each.
    async fn unresolvable(&mut self, activity: u32) -> Result<BTreeMap<Uuid, &'static str>> {
        const PUBLISH_AT_2: &str =
            "UPDATE execution_visibility_current SET source_transition_seq = 2 WHERE run_key = $1";
        let without_envelope = self.workflow(0, 1, None).await?.run_key;
        let older = self.workflow(CURRENT, 1, Some("東京")).await?.run_key;
        self.set(PUBLISH_AT_2, older).await?;
        let of_another = self.workflow(CURRENT, 1, None).await?.run_key;
        self.set(
            "UPDATE execution_visibility_current SET business_id = 'other' WHERE run_key = $1",
            of_another,
        )
        .await?;
        let gone = self.workflow(CURRENT, 1, Some("東京")).await?.run_key;
        self.set("DELETE FROM workflow_hot WHERE run_key = $1", gone)
            .await?;
        let damaged = self.workflow(CURRENT, 1, Some("hello")).await?.run_key;
        self.set(
            "UPDATE execution_visibility_attr_value SET value_data = '\\xff' WHERE run_key = $1",
            damaged,
        )
        .await?;
        let word = self.workflow(CURRENT, 1, Some("hello")).await?.run_key;
        self.set(
            "UPDATE execution_visibility_attr_cell SET text_token = 'other' WHERE run_key = $1",
            word,
        )
        .await?;
        let older_root = self.activity("older", 1).await?;
        self.set(PUBLISH_AT_2, older_root).await?;
        let without_root = RunKey(Uuid::new_v4());
        self.publish(without_root, "missing-root", without_root.0, activity)
            .await?;
        Ok([
            (without_envelope, "undecodable_state"),
            (older, "state_older_than_publication"),
            (of_another, "identity_mismatch"),
            (gone, "absent_without_newer_deletion"),
            (damaged, "invalid_text_data"),
            (word, "invalid_text_data"),
            (older_root, "activity_version_mismatch"),
            (without_root, "missing_activity"),
        ]
        .map(|(key, reason)| (key.0, reason))
        .into())
    }

    /// Repair the run whose state is brought back, leave one that isn't, and let a
    /// publication remove the record of a third.
    async fn repairs(&self, records: &[UnresolvedRun]) -> Result<()> {
        let with = |reason: &str| {
            records
                .iter()
                .find(|run| run.reason == reason)
                .cloned()
                .context("missing record")
        };
        let older = with("state_older_than_publication")?;
        let gone = with("absent_without_newer_deletion")?;
        let runs = [older.clone(), gone.clone()];
        let before = visibility_repair(self.store, &runs, None).await?;
        ensure!(
            before
                .runs
                .iter()
                .all(|run| run.action == VisibilityRepairAction::None)
        );

        let data: Vec<u8> =
            sqlx::query_scalar("SELECT state_data FROM workflow_hot WHERE run_key = $1")
                .bind(older.run_key)
                .fetch_one(self.pool)
                .await?;
        let mut state = codec::decode_workflow_state(RunKey(older.run_key), &data)?;
        state.transition_seq = TransitionSeq(2);
        sqlx::query(
            "UPDATE workflow_hot SET state_data = $2, transition_seq = 2 WHERE run_key = $1",
        )
        .bind(older.run_key)
        .bind(codec::encode_workflow_state(&state)?)
        .execute(self.pool)
        .await?;
        ensure!(
            visibility_repair(self.store, &runs, Some(&before.plan_digest))
                .await
                .is_err(),
            "the data changed after the review"
        );
        let plan = visibility_repair(self.store, &runs, None).await?;
        let done = visibility_repair(self.store, &runs, Some(&plan.plan_digest)).await?;
        for run in &done.runs {
            let expected = if run.run == older {
                "repaired"
            } else {
                gone.reason.as_str()
            };
            ensure!(run.result == Some(expected), "{run:?}");
        }

        let word = records
            .iter()
            .find(|run| run.reason == "invalid_text_data")
            .context("missing record")?;
        let state = self
            .store
            .run_repository()
            .workflow_visibility_image(RunKey(word.run_key), DbClass::Read)
            .await?
            .context("missing fixture")?;
        let next = ProjectionRecord {
            transition_seq: TransitionSeq(2),
            ..state
        };
        DsqlVisibilityStore::new(self.store.connection_director_arc())
            .apply(&next, next.partition_id)
            .await?;

        let left = visibility_status(self.store).await?;
        ensure!(left.unresolved_count == records.len() - 2);
        ensure!(
            left.unresolved
                .iter()
                .all(|run| run != &older && run != word)
        );
        ensure!(left.unresolved.contains(&gone));
        Ok(())
    }

    async fn clear(&self) -> Result<()> {
        for image in &self.waiting {
            self.set(
                "DELETE FROM projection_log WHERE run_key = $1",
                image.run_key,
            )
            .await?;
        }
        clear_namespace(self.pool, self.namespace.0).await
    }
}

async fn clear_namespace(pool: &sqlx::PgPool, namespace: Uuid) -> Result<()> {
    for sql in [
        "DELETE FROM chasm_node WHERE namespace_id = $1",
        "DELETE FROM workflow_hot WHERE namespace_id = $1",
        "DELETE FROM execution_visibility_current WHERE namespace_id = $1",
        "DELETE FROM execution_visibility_attr_cell WHERE namespace_id = $1",
        "DELETE FROM execution_visibility_attr_value WHERE namespace_id = $1",
        "DELETE FROM execution_visibility_rollup WHERE namespace_id = $1",
        "DELETE FROM visibility_unresolved WHERE namespace_id = $1",
        "DELETE FROM sa_registry WHERE namespace_id = $1",
    ] {
        sqlx::query(sql).bind(namespace).execute(pool).await?;
    }
    Ok(())
}
