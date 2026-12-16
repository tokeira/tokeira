#![cfg(feature = "dsql-integration")]

//! Stopped-cluster visibility cutover on a dedicated, empty Aurora DSQL
//! cluster. Uses the same connection and command path as the operator.

use prost::Message;
use std::{path::Path, sync::Arc};
use time::{Duration, OffsetDateTime};
use tokeira_chasm::{
    ChasmNode, Component, ExecutionKey, LifecycleState, NodeMetadata, VersionedTransition,
    archetype_id_for_fqn,
};
use tokeira_chasm_activity::{ActivityExecution, ActivityState};
use tokeira_kernel::{BasicKernel, Command, Kernel, LoadedRun, StartRequest, WorkflowState};
use tokeira_proto::conversions::common::search_attributes_from_domain;
use tokeira_storage::{
    ChasmNodeRepository, ExpectedVersion, NodeWrite,
    codec::{
        PRE_OUTBOUND_WORKFLOW_STATE_ENVELOPE_VERSION, PREVIOUS_WORKFLOW_STATE_ENVELOPE_VERSION,
        WORKFLOW_STATE_ENVELOPE_VERSION,
    },
};
use tokeira_types::{
    ArchetypeId, NamespaceId, RequestContext, RunId, RunKey, SearchAttributes, TaskQueueName,
    TransitionSeq, VisibilityLifecycleState, WorkflowId, WorkflowType,
};

use anyhow::{Context as _, Result, ensure};
use tokeira_config::{
    DsqlMigrationPolicy, EmbeddedDsqlLimits, EmbeddedEngineConfig, EmbeddedStorageConfig,
    ExistingEmbeddedDsqlConfig,
};
use tokeira_engine::{EmbeddedEngineStartError, Engine, TokeiraConfig};
use tokeira_projection::{
    ComponentQuery, ComponentVisibility, DsqlVisibilityStore, SearchAttrType, VisibilityStore,
};
use tokeira_storage::dsql::{DsqlPoolConfig, DsqlStore, MigrationConfig, codec};
use tokeira_types::SearchAttrValue;
use uuid::Uuid;

/// The production copy's progress row.
const COPY_NAME: &str = "visibility_attr_cell_copy";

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
async fn the_embedded_engine_requires_a_reviewed_visibility_upgrade() -> Result<()> {
    let Some(cluster) = LiveCluster::from_env() else {
        return Ok(());
    };
    // Bring the schema to this release's target, as an operator's upgrade would.
    let pool = sqlx::PgPool::connect(&cluster.url).await?;
    let store = DsqlStore::from_database_url_for_tests(
        cluster.url.clone(),
        DsqlPoolConfig {
            // nextest starts this test in its crate directory, not the workspace root.
            migration: MigrationConfig {
                migrations_dir: Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("../tokeira-storage/migrations"),
            },
            ..DsqlPoolConfig::default()
        },
    )
    .await?;
    store.migration_runner().apply(&pool).await?;
    let visibility = Arc::new(DsqlVisibilityStore::new(store.connection_director_arc()));
    for sql in [
        "SELECT 1 FROM execution_visibility_current LIMIT 1",
        "SELECT 1 FROM workflow_hot LIMIT 1",
        "SELECT 1 FROM chasm_node LIMIT 1",
        "SELECT 1 FROM projection_log LIMIT 1",
    ] {
        ensure!(
            sqlx::query(sql).fetch_optional(&pool).await?.is_none(),
            "the visibility cutover test needs an empty, dedicated database"
        );
    }
    visibility.ensure_visibility_upgraded().await?;
    for name in [
        COPY_NAME,
        "visibility_text_original_repair_v1",
        "visibility_text_unicode61_d2_v1",
    ] {
        sqlx::query("DELETE FROM execution_visibility_attr_copy WHERE name=$1")
            .bind(name)
            .execute(&pool)
            .await?;
    }

    // A run indexed the earlier way: its visibility row, and one old index row
    // carrying the attribute's whole value. The cluster's copy starts again.
    let namespace_id = Uuid::new_v4();
    let run_key = Uuid::new_v4();
    let attr_type = SearchAttrType::Keyword.to_db_smallint();
    let value = codec::encode(&SearchAttrValue::Keyword("embedded".to_owned()))?;
    sqlx::query(
        "INSERT INTO execution_visibility_current (namespace_id, archetype_id, run_key, \
         business_id, run_id, authority_epoch, source_transition_seq, status_keyword, \
         lifecycle_state, start_time, update_time) \
         VALUES ($1, 0, $2, 'embedded-copy', $3, 4, 9, 'Running', 0, now(), now())",
    )
    .bind(namespace_id)
    .bind(run_key)
    .bind(Uuid::new_v4())
    .execute(&pool)
    .await?;
    sqlx::query(
        "INSERT INTO execution_visibility_attr_index (namespace_id, run_key, attr_id, \
         attr_type, value_discriminator, keyword_value, value_data) \
         VALUES ($1, $2, 42, $3, 'embedded', 'embedded', $4)",
    )
    .bind(namespace_id)
    .bind(run_key)
    .bind(attr_type)
    .bind(&value)
    .execute(&pool)
    .await?;
    let config = EmbeddedEngineConfig {
        server: TokeiraConfig::default(),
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
    let error = Engine::start_with_embedded_config(config.clone())
        .await
        .err()
        .context("unprepared store started")?;
    ensure!(
        matches!(error, EmbeddedEngineStartError::VisibilityUpgradeRequired),
        "{error:#}"
    );
    let mut fixtures = Fixtures::new(&pool, &store, visibility.clone()).await?;
    fixtures.exercise().await?;
    fixtures.clear().await?;
    drop(fixtures);
    drop(visibility);
    store.shutdown().await?;
    let engine = Engine::start_with_embedded_config(config)
        .await
        .context("the embedded engine starts")?;
    let shutdown = engine.shutdown().await;

    let completed: Option<Option<time::OffsetDateTime>> = sqlx::query_scalar(
        "SELECT completed_at FROM execution_visibility_attr_copy WHERE name = $1",
    )
    .bind(COPY_NAME)
    .fetch_optional(&pool)
    .await?;
    let cells: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM execution_visibility_attr_cell WHERE namespace_id = $1 \
         AND run_key = $2 AND authority_epoch = 4 AND source_transition_seq = 9 \
         AND attr_id = 42 AND keyword_value = 'embedded'",
    )
    .bind(namespace_id)
    .bind(run_key)
    .fetch_one(&pool)
    .await?;
    let values: Vec<Vec<u8>> = sqlx::query_scalar(
        "SELECT value_data FROM execution_visibility_attr_value WHERE namespace_id = $1 \
         AND run_key = $2 AND authority_epoch = 4 AND source_transition_seq = 9 AND attr_id = 42",
    )
    .bind(namespace_id)
    .bind(run_key)
    .fetch_all(&pool)
    .await?;
    for statement in [
        "DELETE FROM execution_visibility_attr_cell WHERE namespace_id = $1",
        "DELETE FROM execution_visibility_attr_value WHERE namespace_id = $1",
        "DELETE FROM execution_visibility_attr_index WHERE namespace_id = $1",
        "DELETE FROM execution_visibility_current WHERE namespace_id = $1",
    ] {
        sqlx::query(statement)
            .bind(namespace_id)
            .execute(&pool)
            .await?;
    }
    pool.close().await;

    shutdown.context("the embedded engine shuts down")?;
    ensure!(
        completed.flatten().is_some(),
        "offline maintenance completed the copy"
    );
    ensure!(
        cells == 1,
        "the old row is a cell at the run's version, not {cells}"
    );
    ensure!(
        values == vec![value],
        "the attribute's value is stored once at the run's version"
    );
    Ok(())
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
    visibility: Arc<DsqlVisibilityStore>,
    namespace: NamespaceId,
    attr: i64,
    pending: Vec<Uuid>,
}

impl<'a> Fixtures<'a> {
    async fn new(
        pool: &'a sqlx::PgPool,
        store: &'a DsqlStore,
        visibility: Arc<DsqlVisibilityStore>,
    ) -> Result<Self> {
        let namespace = NamespaceId::new();
        let attr = i64::try_from(
            visibility
                .register_attr(namespace, "Notes".into(), SearchAttrType::Text)
                .await?
                .0,
        )?;
        Ok(Self {
            pool,
            store,
            visibility,
            namespace,
            attr,
            pending: Vec::new(),
        })
    }

    async fn publish(&self, key: RunKey, business: &str, id: Uuid, archetype: u32) -> Result<()> {
        sqlx::query("INSERT INTO execution_visibility_current(namespace_id,archetype_id,run_key,business_id,run_id,authority_epoch,source_transition_seq,status_keyword,lifecycle_state,start_time,update_time,task_queue,history_size_bytes) VALUES($1,$2,$3,$4,$5,0,1,'Running',0,now(),now(),'queue',0)")
            .bind(self.namespace.0).bind(i64::from(archetype)).bind(key.0).bind(business).bind(id).execute(self.pool).await?;
        Ok(())
    }

    async fn seed(&self, version: u32, index: usize, value: Option<&str>) -> Result<WorkflowState> {
        let mut s = state(self.namespace);
        if index == 5 {
            s.search_attributes
                .0
                .insert("Notes".into(), SearchAttrValue::Text("東京".into()));
            s.search_attributes.0.remove("Notes");
        }
        if let Some(v) = value {
            s.search_attributes
                .0
                .insert("Notes".into(), SearchAttrValue::Text(v.into()));
        }
        if index >= 6 {
            s.transition_seq = TransitionSeq(2);
        }
        self.publish(s.run_key, &s.workflow_id.0, s.run_id.0, 0)
            .await?;
        let bytes = if version == WORKFLOW_STATE_ENVELOPE_VERSION {
            codec::encode_workflow_state(&s)?
        } else if version == 0 {
            codec::encode(&s)?
        } else {
            codec::encode(&(version, &s))?
        };
        sqlx::query("INSERT INTO workflow_hot(run_key,namespace_id,workflow_id,shard_id,transition_seq,state_data,history_size_bytes) VALUES($1,$2,$3,$4,$5,$6,123)")
            .bind(s.run_key.0).bind(self.namespace.0).bind(&s.workflow_id.0).bind(Uuid::new_v4()).bind(i64::try_from(s.transition_seq.0)?).bind(bytes).execute(self.pool).await?;
        if index == 3 {
            let bytes = codec::encode(&s.search_attributes.0["Notes"])?;
            if version == WORKFLOW_STATE_ENVELOPE_VERSION {
                sqlx::query("INSERT INTO execution_visibility_attr_value(namespace_id,run_key,authority_epoch,source_transition_seq,attr_id,attr_type,value_data) VALUES($1,$2,0,1,$3,6,$4)")
                    .bind(self.namespace.0).bind(s.run_key.0).bind(self.attr).bind(&bytes).execute(self.pool).await?;
                sqlx::query("INSERT INTO execution_visibility_attr_cell(namespace_id,run_key,authority_epoch,source_transition_seq,attr_id,attr_type,value_discriminator,text_token) VALUES($1,$2,0,1,$3,6,'hello','hello')")
                    .bind(self.namespace.0).bind(s.run_key.0).bind(self.attr).execute(self.pool).await?;
            } else {
                sqlx::query("INSERT INTO execution_visibility_attr_index(namespace_id,run_key,attr_id,attr_type,value_discriminator,text_token,value_data) VALUES($1,$2,$3,6,'hello','hello',$4)")
                    .bind(self.namespace.0).bind(s.run_key.0).bind(self.attr).bind(&bytes).execute(self.pool).await?;
            }
        }
        Ok(s)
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

    async fn extension(&self) -> Result<u32> {
        let archetype = archetype_id_for_fqn("example.Extension");
        let mut insert = sqlx::QueryBuilder::<sqlx::Postgres>::new(
            "INSERT INTO execution_visibility_current(namespace_id,archetype_id,run_key,business_id,run_id,authority_epoch,source_transition_seq,status_keyword,lifecycle_state,start_time,update_time) ",
        );
        insert.push_values(1..=101u128, |mut row, i| {
            let id = Uuid::from_u128(i);
            row.push_bind(self.namespace.0)
                .push_bind(i64::from(archetype))
                .push_bind(id)
                .push_bind(id.to_string())
                .push_bind(id)
                .push("0")
                .push("1")
                .push("'Running'")
                .push("0")
                .push("now()")
                .push("now()");
        });
        insert.build().execute(self.pool).await?;
        let first = tokeira_engine::visibility_maintenance(self.store, None).await?;
        let json = serde_json::to_value(&first)?;
        assert_eq!(json["case_counts"]["rebuild_component"], 101);
        let samples = json["cases"].as_array().context("missing plan samples")?;
        assert_eq!(
            samples
                .iter()
                .filter(|e| e["case"] == "rebuild_component")
                .count(),
            100
        );
        let last = Uuid::from_u128(101);
        assert!(samples.iter().all(|e| e["run_key"] != last.to_string()));
        sqlx::query("UPDATE execution_visibility_current SET source_transition_seq=2 WHERE namespace_id=$1 AND run_key=$2")
            .bind(self.namespace.0).bind(last).execute(self.pool).await?;
        let second = tokeira_engine::visibility_maintenance(self.store, None).await?;
        assert_ne!(first.digest, second.digest);
        assert_eq!(json["cases"], serde_json::to_value(&second)?["cases"]);
        sqlx::query("DELETE FROM execution_visibility_current WHERE namespace_id=$1 AND archetype_id=$2 AND run_key<>$3")
            .bind(self.namespace.0).bind(i64::from(archetype)).bind(last).execute(self.pool).await?;
        sqlx::query("INSERT INTO execution_visibility_attr_index(namespace_id,run_key,attr_id,attr_type,value_discriminator,text_token,value_data) VALUES($1,$2,$3,6,'',NULL,$4)")
            .bind(self.namespace.0).bind(last).bind(self.attr)
            .bind(codec::encode(&SearchAttrValue::Text("東京".into()))?).execute(self.pool).await?;
        Ok(archetype)
    }

    async fn answers(&self, expected: [i64; 3]) -> Result<()> {
        let handle = ComponentVisibility::new(
            self.visibility.clone(),
            self.namespace,
            ArchetypeId::WORKFLOW,
        );
        for (q, n) in ["Notes = '東京'", "Notes != 'x'", "Notes IS NULL"]
            .into_iter()
            .zip(expected)
        {
            assert_eq!(handle.count(Some(q)).await?, n, "{q}");
            assert_eq!(
                handle
                    .list(ComponentQuery {
                        query: Some(q.to_string()),
                        page_size: 100,
                        ..Default::default()
                    })
                    .await?
                    .executions
                    .len() as i64,
                n,
                "{q}"
            );
        }
        Ok(())
    }

    async fn verify_unresolved(&self, activity: u32) -> Result<()> {
        let raw = self.seed(0, 0, None).await?.run_key;
        let older = self
            .seed(WORKFLOW_STATE_ENVELOPE_VERSION, 0, None)
            .await?
            .run_key;
        let wrong = self
            .seed(WORKFLOW_STATE_ENVELOPE_VERSION, 0, None)
            .await?
            .run_key;
        let broken = self
            .seed(WORKFLOW_STATE_ENVELOPE_VERSION, 0, Some("東京"))
            .await?
            .run_key;
        let old_root = self.activity("older", 1).await?;
        sqlx::query(
            "UPDATE execution_visibility_current SET source_transition_seq=2 WHERE run_key=$1",
        )
        .bind(old_root.0)
        .execute(self.pool)
        .await?;
        let wrong_token = self
            .seed(WORKFLOW_STATE_ENVELOPE_VERSION, 3, Some("hello"))
            .await?
            .run_key;
        sqlx::query(
            "UPDATE execution_visibility_attr_cell SET text_token='other' WHERE run_key=$1",
        )
        .bind(wrong_token.0)
        .execute(self.pool)
        .await?;
        let wrong_legacy = self
            .seed(PREVIOUS_WORKFLOW_STATE_ENVELOPE_VERSION, 3, Some("hello"))
            .await?
            .run_key;
        sqlx::query(
            "UPDATE execution_visibility_attr_index SET text_token='other' WHERE run_key=$1",
        )
        .bind(wrong_legacy.0)
        .execute(self.pool)
        .await?;
        let missing = RunKey(Uuid::new_v4());
        self.publish(missing, "missing-root", missing.0, activity)
            .await?;
        sqlx::query(
            "UPDATE execution_visibility_current SET source_transition_seq=2 WHERE run_key=$1",
        )
        .bind(older.0)
        .execute(self.pool)
        .await?;
        sqlx::query(
            "UPDATE execution_visibility_current SET business_id='mismatch' WHERE run_key=$1",
        )
        .bind(wrong.0)
        .execute(self.pool)
        .await?;
        sqlx::query("INSERT INTO execution_visibility_attr_value
            (namespace_id,run_key,authority_epoch,source_transition_seq,attr_id,attr_type,value_data)
            VALUES($1,$2,0,1,$3,6,$4)")
            .bind(self.namespace.0).bind(broken.0).bind(self.attr).bind(vec![255u8]).execute(self.pool).await?;
        let review = tokeira_engine::visibility_maintenance(self.store, None).await?;
        let json = serde_json::to_value(&review)?;
        let keys = [
            raw,
            older,
            wrong,
            broken,
            missing,
            old_root,
            wrong_token,
            wrong_legacy,
        ];
        assert_eq!(json["case_counts"]["activity_version_mismatch"], 1);
        for key in [wrong_token, wrong_legacy] {
            assert!(
                json["unresolved"]
                    .as_array()
                    .context("missing unresolved")?
                    .iter()
                    .any(|entry| entry["run_key"] == key.0.to_string()
                        && entry["published"] == serde_json::json!([0, 1])
                        && entry["source"] == entry["published"]
                        && entry["case"] == "invalid_text_data")
            );
        }
        assert_eq!(json["unresolved_count"], keys.len(), "{json}");
        let refusal =
            tokeira_engine::visibility_maintenance(self.store, Some((&review.digest, true)))
                .await
                .expect_err("unresolved evidence prevents all writes");
        let message = refusal.to_string();
        for key in keys {
            ensure!(
                message.contains(&key.0.to_string()),
                "unreported key {} in {message}",
                key.0
            );
            for sql in [
                "DELETE FROM execution_visibility_attr_cell WHERE run_key=$1",
                "DELETE FROM execution_visibility_attr_index WHERE run_key=$1",
                "DELETE FROM execution_visibility_attr_value WHERE run_key=$1",
                "DELETE FROM workflow_hot WHERE run_key=$1",
                "DELETE FROM execution_visibility_current WHERE run_key=$1",
            ] {
                sqlx::query(sql).bind(key.0).execute(self.pool).await?;
            }
        }
        Ok(())
    }

    async fn exercise(&mut self) -> Result<()> {
        for version in [
            PREVIOUS_WORKFLOW_STATE_ENVELOPE_VERSION,
            PRE_OUTBOUND_WORKFLOW_STATE_ENVELOPE_VERSION,
            WORKFLOW_STATE_ENVELOPE_VERSION,
        ] {
            for (index, value) in [
                Some("東京"),
                Some("!!!"),
                Some(""),
                Some("hello"),
                None,
                None,
            ]
            .into_iter()
            .enumerate()
            {
                self.seed(version, index, value).await?;
            }
        }
        self.answers([0, 0, 17]).await?;
        let ahead = self
            .seed(WORKFLOW_STATE_ENVELOPE_VERSION, 6, Some("東京"))
            .await?;
        let activity = archetype_id_for_fqn(ActivityExecution::FQN);
        self.activity("activity", 1).await?;
        let ahead_root = self.activity("ahead", 2).await?;
        let before_pending = tokeira_engine::visibility_maintenance(self.store, None).await?;
        self.verify_unresolved(activity).await?;
        for deleted in [true, false] {
            let s = self
                .seed(WORKFLOW_STATE_ENVELOPE_VERSION, 7, Some("東京"))
                .await?;
            let mut image = self
                .store
                .run_repository()
                .workflow_visibility_image(s.run_key)
                .await?
                .context("missing fixture")?;
            if deleted {
                sqlx::query("DELETE FROM workflow_hot WHERE run_key=$1")
                    .bind(s.run_key.0)
                    .execute(self.pool)
                    .await?;
                image.context.lifecycle_state = VisibilityLifecycleState::Deleted;
                image.context.search_attributes = Default::default();
                let blocked = tokeira_engine::visibility_maintenance(self.store, None).await?;
                assert_eq!(serde_json::to_value(&blocked)?["unresolved_count"], 1);
            }
            sqlx::query("INSERT INTO projection_log(partition_id,fanout,run_key,transition_seq,context_data,ops_data) VALUES(0,1,$1,2,$2,$3)")
                .bind(s.run_key.0).bind(codec::encode_projection_context(&image.context)?).bind(vec![0u8]).execute(self.pool).await?;
            self.pending.push(s.run_key.0);
        }
        let extension = self.extension().await?;
        let review = tokeira_engine::visibility_maintenance(self.store, None).await?;
        let json = serde_json::to_value(&review)?;
        assert_eq!(json["unresolved_count"], 0, "{json}");
        assert_eq!(json["originals_missing"], 10);
        assert_eq!(json["ordered_missing"], 4);
        assert!(!json.to_string().contains("東京"));
        for case in [
            "publish_pending",
            "publish_state",
            "publish_deletion",
            "restore_activity",
            "publish_activity",
            "rebuild_component",
        ] {
            assert_eq!(json["case_counts"][case], 1);
        }
        assert!(
            tokeira_engine::visibility_maintenance(
                self.store,
                Some((&before_pending.digest, true))
            )
            .await
            .is_err()
        );
        assert!(
            tokeira_engine::visibility_maintenance(self.store, Some((&review.digest, false)))
                .await
                .is_err()
        );
        let markers: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM execution_visibility_attr_copy WHERE name IN
             ('visibility_attr_cell_copy','visibility_text_original_repair_v1',
              'visibility_text_unicode61_d2_v1')",
        )
        .fetch_one(self.pool)
        .await?;
        assert_eq!(markers, 0);
        for step in [
            COPY_NAME,
            "visibility_text_original_repair_v1",
            "visibility_text_unicode61_d2_v1",
        ] {
            let failure = DsqlVisibilityStore::interrupt_upgrade_for_test(
                step,
                tokeira_engine::visibility_maintenance(self.store, Some((&review.digest, true))),
            )
            .await
            .expect_err("the selected upgrade step is interrupted");
            ensure!(
                failure.to_string().contains(&format!("interrupted {step}")),
                "{failure:#}"
            );
            let resume = tokeira_engine::visibility_maintenance(self.store, None).await?;
            assert_eq!(resume.digest, review.digest);
            assert_eq!(serde_json::to_value(&resume)?["unresolved_count"], 0);
        }
        for _ in 0..2 {
            let result =
                tokeira_engine::visibility_maintenance(self.store, Some((&review.digest, true)))
                    .await?;
            assert_eq!(serde_json::to_value(&result)?["completed"], true);
            self.answers([5, 14, 6]).await?;
        }
        let published: (i64, i64) = sqlx::query_as(
            "SELECT source_transition_seq,history_size_bytes
             FROM execution_visibility_current WHERE run_key=$1",
        )
        .bind(ahead.run_key.0)
        .fetch_one(self.pool)
        .await?;
        assert_eq!(published, (2, 123));
        let fence: i16 = sqlx::query_scalar(
            "SELECT lifecycle_state FROM execution_visibility_current WHERE run_key=$1",
        )
        .bind(self.pending[0])
        .fetch_one(self.pool)
        .await?;
        assert_eq!(fence, 2);
        let activities = ComponentVisibility::new(
            self.visibility.clone(),
            self.namespace,
            ArchetypeId(activity),
        );
        assert_eq!(activities.count(Some("Notes = '東京'")).await?, 2);
        let published: (i64, i64) = sqlx::query_as(
            "SELECT authority_epoch,source_transition_seq FROM execution_visibility_current WHERE run_key=$1",
        ).bind(ahead_root.0).fetch_one(self.pool).await?;
        assert_eq!(published, (0, 2));
        let components = ComponentVisibility::new(
            self.visibility.clone(),
            self.namespace,
            ArchetypeId(extension),
        );
        assert_eq!(components.count(Some("Notes = '東京'")).await?, 1);

        let shard = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO shard_lease(shard_id,owner,epoch,lease_expiry) VALUES($1,'test',1,$2)",
        )
        .bind(shard)
        .bind(OffsetDateTime::now_utc() + Duration::hours(1))
        .execute(self.pool)
        .await?;
        let completed =
            tokeira_engine::visibility_maintenance(self.store, Some((&review.digest, true))).await;
        sqlx::query("DELETE FROM shard_lease WHERE shard_id=$1")
            .bind(shard)
            .execute(self.pool)
            .await?;
        let json = serde_json::to_value(completed?)?;
        assert_eq!(json["completed"], true);
        assert_eq!(json["live_leases"], 1);
        assert_eq!(json["examined"], 0);
        Ok(())
    }

    async fn clear(&self) -> Result<()> {
        for key in &self.pending {
            sqlx::query("DELETE FROM projection_log WHERE run_key=$1")
                .bind(*key)
                .execute(self.pool)
                .await?;
        }
        for sql in [
            "DELETE FROM chasm_node WHERE namespace_id=$1",
            "DELETE FROM workflow_hot WHERE namespace_id=$1",
            "DELETE FROM execution_visibility_current WHERE namespace_id=$1",
            "DELETE FROM execution_visibility_attr_cell WHERE namespace_id=$1",
            "DELETE FROM execution_visibility_attr_index WHERE namespace_id=$1",
            "DELETE FROM execution_visibility_attr_value WHERE namespace_id=$1",
            "DELETE FROM execution_visibility_rollup WHERE namespace_id=$1",
            "DELETE FROM sa_registry WHERE namespace_id=$1",
        ] {
            sqlx::query(sql)
                .bind(self.namespace.0)
                .execute(self.pool)
                .await?;
        }
        Ok(())
    }
}
