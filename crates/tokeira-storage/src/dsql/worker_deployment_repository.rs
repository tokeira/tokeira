//! DSQL-backed Worker Deployment registry repository.
//!
//! The registry is stored as one document per `(namespace_id, deployment_name)`
//! so routing-config changes and version-state changes commit under one CAS
//! token. Secondary projections can be derived later; correctness is fenced on
//! this single row.

use crate::dsql::{in_operation, run_repository::repeat_read};
use std::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;
use sqlx::Row;
use tokeira_types::NamespaceId;

use crate::{
    ConflictToken, DbClass, DeploymentCasResult, DeploymentKey, DeploymentName,
    StoredWorkerDeployment, WorkerDeploymentRepository,
};

use super::{DsqlConnectionAcquirer, DsqlConnectionDirector, codec, run_repository::conflict_of};

/// Production Worker Deployment registry backed by Aurora DSQL.
#[derive(Debug)]
pub struct DsqlWorkerDeploymentRepository {
    director: Arc<dyn DsqlConnectionAcquirer>,
}

impl DsqlWorkerDeploymentRepository {
    /// Build a repository using the production DSQL connection director.
    pub fn new(director: Arc<DsqlConnectionDirector>) -> Self {
        Self {
            director: director as Arc<dyn DsqlConnectionAcquirer>,
        }
    }

    /// Advance and read the persistent conflict-token generation for `key`.
    ///
    /// The generation lives in `worker_deployment_token_seq`, which is never
    /// deleted, so it survives delete-then-recreate of the deployment row. This
    /// is what guarantees a recreated deployment never reuses a prior token —
    /// mirroring v1.31.0's strictly-increasing timestamp token
    /// (`service/worker/workerdeployment/workflow.go:248,502 @ v1.31.0`).
    async fn advance_token_generation(
        tx: &mut sqlx::PgConnection,
        namespace_id: NamespaceId,
        deployment_name: &str,
    ) -> Result<ConflictToken> {
        let row = sqlx::query(
            "INSERT INTO worker_deployment_token_seq (namespace_id, deployment_name, generation)
             VALUES ($1, $2, 1)
             ON CONFLICT (namespace_id, deployment_name) DO UPDATE SET
                 generation = worker_deployment_token_seq.generation + 1
             RETURNING generation",
        )
        .bind(namespace_id.0)
        .bind(deployment_name)
        .fetch_one(&mut *tx)
        .await?;
        let generation: i64 = row.try_get("generation")?;
        Ok(ConflictToken::from_generation(generation as u64))
    }

    fn token_from_bytes(bytes: Vec<u8>) -> Result<ConflictToken> {
        let bytes: [u8; crate::CONFLICT_TOKEN_BYTES] =
            bytes.try_into().map_err(|bytes: Vec<u8>| {
                anyhow::anyhow!(
                    "worker_deployments.conflict_token length {} is invalid",
                    bytes.len()
                )
            })?;
        Ok(ConflictToken(bytes))
    }
}

// Every method runs in a DEBUG span named `dsql.<store>.<method>`, the
// operation the process's statement accounting charges its round trips to
// (`tokeira_observability::statement_accounting`).
#[async_trait]
impl WorkerDeploymentRepository for DsqlWorkerDeploymentRepository {
    async fn load_deployment(&self, key: &DeploymentKey) -> Result<Option<StoredWorkerDeployment>> {
        in_operation(
            tracing::debug_span!("dsql.worker_deployment.load_deployment"),
            async move {
                let row = repeat_read!(self.director, |permit| {
                    Ok(sqlx::query(
                        "SELECT record_data
                 FROM worker_deployments
                 WHERE namespace_id = $1 AND deployment_name = $2",
                    )
                    .bind(key.namespace_id.0)
                    .bind(&key.deployment_name.0)
                    .fetch_optional(permit.connection()?)
                    .await?)
                })?;

                row.map(|row| {
                    codec::decode_worker_deployment(
                        row.try_get::<Vec<u8>, _>("record_data")?.as_slice(),
                    )
                })
                .transpose()
            },
        )
        .await
    }

    async fn put_deployment(
        &self,
        mut record: StoredWorkerDeployment,
        expected: Option<ConflictToken>,
    ) -> Result<DeploymentCasResult> {
        in_operation(
            tracing::debug_span!("dsql.worker_deployment.put_deployment"),
            async move {
                // Aurora DSQL can refuse any statement of a transaction with SQLSTATE
                // 40001. The registry's load -> validate -> CAS loop already knows how
                // to reload and retry `Conflict`, so normalize it here (matching
                // `run_repository::commit` and `leases`).
                let result = async {
                    let mut permit = self.director.acquire(DbClass::Commit).await?;
                    let mut tx = permit.begin().await?;
                    let row = sqlx::query(
                        "SELECT conflict_token, record_data
                 FROM worker_deployments
                 WHERE namespace_id = $1 AND deployment_name = $2",
                    )
                    .bind(record.namespace_id.0)
                    .bind(&record.name.0)
                    .fetch_optional(&mut *tx)
                    .await?;

                    let current_token = row
                        .as_ref()
                        .map(|row| row.try_get::<Vec<u8>, _>("conflict_token"))
                        .transpose()?
                        .map(Self::token_from_bytes)
                        .transpose()?;

                    match (current_token, expected) {
                        (Some(_), None) => {
                            tx.rollback().await?;
                            Ok(DeploymentCasResult::AlreadyExists)
                        }
                        (None, Some(_)) => {
                            tx.rollback().await?;
                            Ok(DeploymentCasResult::NotFound)
                        }
                        (Some(current), Some(expected)) if current != expected => {
                            tx.rollback().await?;
                            Ok(DeploymentCasResult::Conflict)
                        }
                        _ => {
                            // Even a direct repository caller with a matching generation
                            // must be able to read the row it is about to replace.
                            if let Some(row) = row {
                                codec::decode_worker_deployment(row.try_get("record_data")?)?;
                            }
                            let token = Self::advance_token_generation(
                                &mut tx,
                                record.namespace_id,
                                &record.name.0,
                            )
                            .await?;
                            record.conflict_token = token;
                            let record_data = codec::encode_worker_deployment(&record)?;
                            sqlx::query(
                                "INSERT INTO worker_deployments
                         (namespace_id, deployment_name, conflict_token, record_data, updated_at)
                         VALUES ($1, $2, $3, $4, now())
                         ON CONFLICT (namespace_id, deployment_name) DO UPDATE SET
                             conflict_token = EXCLUDED.conflict_token,
                             record_data = EXCLUDED.record_data,
                             updated_at = EXCLUDED.updated_at",
                            )
                            .bind(record.namespace_id.0)
                            .bind(&record.name.0)
                            .bind(token.0.as_slice())
                            .bind(record_data)
                            .execute(&mut *tx)
                            .await?;
                            tx.commit().await?;
                            Ok(DeploymentCasResult::Applied { token })
                        }
                    }
                }
                .await;
                conflict_of(result, |_| DeploymentCasResult::Conflict)
            },
        )
        .await
    }

    async fn delete_deployment(
        &self,
        key: &DeploymentKey,
        expected: ConflictToken,
    ) -> Result<DeploymentCasResult> {
        in_operation(
            tracing::debug_span!("dsql.worker_deployment.delete_deployment"),
            async move {
                let result = async {
                    let mut permit = self.director.acquire(DbClass::Commit).await?;
                    let mut tx = permit.begin().await?;
                    let row = sqlx::query(
                        "SELECT conflict_token, record_data
                 FROM worker_deployments
                 WHERE namespace_id = $1 AND deployment_name = $2",
                    )
                    .bind(key.namespace_id.0)
                    .bind(&key.deployment_name.0)
                    .fetch_optional(&mut *tx)
                    .await?;

                    let Some(row) = row else {
                        tx.rollback().await?;
                        return Ok(DeploymentCasResult::NotFound);
                    };
                    let current =
                        Self::token_from_bytes(row.try_get::<Vec<u8>, _>("conflict_token")?)?;
                    if current != expected {
                        tx.rollback().await?;
                        return Ok(DeploymentCasResult::Conflict);
                    }

                    // Deletion must honor the same format check as replacement.
                    codec::decode_worker_deployment(row.try_get("record_data")?)?;
                    let token = Self::advance_token_generation(
                        &mut tx,
                        key.namespace_id,
                        &key.deployment_name.0,
                    )
                    .await?;
                    sqlx::query(
                        "DELETE FROM worker_deployments
                 WHERE namespace_id = $1 AND deployment_name = $2",
                    )
                    .bind(key.namespace_id.0)
                    .bind(&key.deployment_name.0)
                    .execute(&mut *tx)
                    .await?;
                    tx.commit().await?;
                    Ok(DeploymentCasResult::Applied { token })
                }
                .await;
                conflict_of(result, |_| DeploymentCasResult::Conflict)
            },
        )
        .await
    }

    async fn count_deployments(&self, namespace_id: NamespaceId, limit: usize) -> Result<usize> {
        in_operation(
            tracing::debug_span!("dsql.worker_deployment.count_deployments"),
            async move {
                let limit = i64::try_from(limit)?;
                // Bound the input to COUNT so an overfull namespace still costs
                // at most the admission limit in matching primary keys. Polls
                // must never fetch the other deployments' record_data here.
                let count: i64 = repeat_read!(self.director, |permit| {
                    Ok(sqlx::query_scalar(
                        "SELECT COUNT(*) FROM (
                        SELECT 1 FROM worker_deployments
                        WHERE namespace_id = $1 LIMIT $2
                     ) AS deployments",
                    )
                    .bind(namespace_id.0)
                    .bind(limit)
                    .fetch_one(permit.connection()?)
                    .await?)
                })?;
                Ok(usize::try_from(count)?)
            },
        )
        .await
    }

    async fn list_deployments(
        &self,
        namespace_id: NamespaceId,
        after: Option<&DeploymentName>,
        limit: usize,
    ) -> Result<Vec<StoredWorkerDeployment>> {
        in_operation(
            tracing::debug_span!("dsql.worker_deployment.list_deployments"),
            async move {
                if limit == 0 {
                    return Ok(Vec::new());
                }
                let limit = i64::try_from(limit).map_err(|_| {
                    anyhow::anyhow!("worker deployment list limit {limit} exceeds i64 range")
                })?;
                let rows = repeat_read!(self.director, |permit| {
                    let query = if let Some(after) = after {
                        sqlx::query(
                            "SELECT record_data
                     FROM worker_deployments
                     WHERE namespace_id = $1 AND deployment_name > $2
                     ORDER BY deployment_name ASC
                     LIMIT $3",
                        )
                        .bind(namespace_id.0)
                        .bind(&after.0)
                    } else {
                        sqlx::query(
                            "SELECT record_data
                     FROM worker_deployments
                     WHERE namespace_id = $1
                     ORDER BY deployment_name ASC
                     LIMIT $2",
                        )
                        .bind(namespace_id.0)
                    };
                    Ok(query.bind(limit).fetch_all(permit.connection()?).await?)
                })?;

                rows.into_iter()
                    .map(|row| {
                        codec::decode_listed_worker_deployment(
                            row.try_get::<Vec<u8>, _>("record_data")?.as_slice(),
                        )
                    })
                    .collect()
            },
        )
        .await
    }

    async fn list_all_for_namespace(
        &self,
        namespace_id: NamespaceId,
    ) -> Result<Vec<StoredWorkerDeployment>> {
        in_operation(
            tracing::debug_span!("dsql.worker_deployment.list_all_for_namespace"),
            async move {
                let rows = repeat_read!(self.director, |permit| {
                    Ok(sqlx::query(
                        "SELECT record_data
                 FROM worker_deployments
                 WHERE namespace_id = $1
                 ORDER BY deployment_name ASC",
                    )
                    .bind(namespace_id.0)
                    .fetch_all(permit.connection()?)
                    .await?)
                })?;

                rows.into_iter()
                    .map(|row| {
                        codec::decode_listed_worker_deployment(
                            row.try_get::<Vec<u8>, _>("record_data")?.as_slice(),
                        )
                    })
                    .collect()
            },
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use time::{Duration, OffsetDateTime};
    use tokeira_types::NamespaceId;

    use crate::{
        ConflictToken, DeploymentCasResult, DeploymentKey, DeploymentName, StoredRoutingConfig,
        StoredWorkerDeployment, WorkerDeploymentRepository,
        dsql::{DsqlPoolConfig, DsqlStore, ReservoirConfig, codec},
        previous_release as then,
    };

    fn fixed_now() -> OffsetDateTime {
        OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap()
    }

    fn sample_deployment(namespace_id: NamespaceId, name: &str) -> StoredWorkerDeployment {
        StoredWorkerDeployment {
            namespace_id,
            name: DeploymentName(name.to_owned()),
            create_time: fixed_now(),
            queue_routing: Default::default(),
            routing_config: StoredRoutingConfig::default(),
            last_modifier_identity: "tester".to_owned(),
            manager_identity: None,
            routing_config_update_state: Default::default(),
            versions: BTreeMap::new(),
            conflict_token: ConflictToken::default(),
            public_conflict_token: None,
            create_request_ids: BTreeSet::from([format!("create-{name}")]),
        }
    }

    fn deployment_key(namespace_id: NamespaceId, name: &str) -> DeploymentKey {
        DeploymentKey {
            namespace_id,
            deployment_name: DeploymentName(name.to_owned()),
        }
    }

    fn member(build: &str) -> crate::StoredVersion {
        crate::StoredVersion {
            build_id: crate::BuildId(build.into()),
            status: crate::WorkerDeploymentVersionStatus::Inactive,
            create_time: fixed_now(),
            routing_changed_time: None,
            current_since_time: None,
            ramping_since_time: None,
            first_activation_time: None,
            last_current_time: None,
            last_deactivation_time: None,
            ramp_percentage: 0.0,
            drainage_info: None,
            metadata: Default::default(),
            compute_config: Default::default(),
            last_modifier_identity: "worker".into(),
            polled_task_queues: BTreeSet::new(),
            create_request_ids: BTreeSet::from([format!("auto-create-{build}")]),
            compute_config_request_ids: BTreeSet::new(),
        }
    }

    #[test]
    fn queue_routing_default_membership_limit_fits_one_dsql_value() {
        let mut record = sample_deployment(NamespaceId::new(), "orders");
        record.routing_config.revision_number = 100;
        record.conflict_token = ConflictToken::from_generation(101);
        record.public_conflict_token = Some(ConflictToken::from_generation(100));
        // Maximum cardinality under the registry defaults, disjoint families
        // on each build, three types per family and a distinct delivery per build.
        for i in 0..100 {
            let mut version = member(&format!("orders-release-build-{i:03}"));
            let route = crate::StoredQueueRouting {
                revision_number: i + 1,
                current: Some(version.build_id.clone()),
                current_changed_time: Some(fixed_now()),
                ramping: Some(crate::BuildId(format!(
                    "orders-release-build-{:03}",
                    (i + 1) % 100
                ))),
                ramp_percentage: 30.0,
                ramp_percentage_changed_time: Some(fixed_now()),
            };
            for family in 0..100 {
                for task_queue_type in [
                    crate::DeploymentTaskQueueType::Workflow,
                    crate::DeploymentTaskQueueType::Activity,
                    crate::DeploymentTaskQueueType::Nexus,
                ] {
                    let key = crate::VersionTaskQueue {
                        name: format!("orders-fulfillment-queue-{i:02}-{family:03}"),
                        task_queue_type,
                    };
                    assert_eq!(key.name.len(), 31);
                    version.polled_task_queues.insert(key.clone());
                    record.queue_routing.insert(key, route.clone());
                }
            }
            record.versions.insert(version.build_id.clone(), version);
        }
        assert_eq!(record.queue_routing.len(), 30_000);
        let prefix = postcard::to_allocvec(&record).unwrap().len();
        let bytes = codec::encode_worker_deployment(&record).unwrap();
        assert_eq!(codec::decode_worker_deployment(&bytes).unwrap(), record);
        assert_eq!(
            (
                prefix,
                bytes.len(),
                crate::write_budget::DSQL_MAX_VALUE_BYTES - bytes.len()
            ),
            (1_002_382, 1_040_533, 8_043)
        );
        record.last_modifier_identity.push_str(&"x".repeat(8_042));
        assert_eq!(
            codec::encode_worker_deployment(&record).unwrap().len(),
            crate::write_budget::DSQL_MAX_VALUE_BYTES
        );
        record.last_modifier_identity.push('x');
        assert!(
            codec::encode_worker_deployment(&record)
                .unwrap_err()
                .to_string()
                .contains("orders")
        );
    }

    #[test]
    fn queue_routing_refuses_oversized_values_before_sql() {
        let mut record = sample_deployment(NamespaceId::new(), "orders");
        record.last_modifier_identity = "x".repeat(crate::write_budget::DSQL_MAX_VALUE_BYTES);
        let err = codec::encode_worker_deployment(&record)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("orders") && err.contains("1048576") && err.contains("split task queues"),
            "{err}"
        );
    }

    #[test]
    fn queue_routing_indices_cover_the_sorted_union_and_distinguish_legacy_values() {
        let mut record = sample_deployment(NamespaceId::new(), "orders");
        let mut first = member("C");
        for (i, task_queue_type) in [
            crate::DeploymentTaskQueueType::Workflow,
            crate::DeploymentTaskQueueType::Activity,
            crate::DeploymentTaskQueueType::Nexus,
        ]
        .into_iter()
        .enumerate()
        {
            let key = crate::VersionTaskQueue {
                name: "same".into(),
                task_queue_type,
            };
            first.polled_task_queues.insert(key.clone());
            if i != 1 {
                record.queue_routing.insert(
                    key,
                    crate::StoredQueueRouting {
                        revision_number: 7,
                        ramp_percentage: i as f32,
                        ..Default::default()
                    },
                );
            }
        }
        let mut second = member("R");
        second
            .polled_task_queues
            .clone_from(&first.polled_task_queues);
        for version in [first, second] {
            record.versions.insert(version.build_id.clone(), version);
        }
        let bytes = codec::encode_worker_deployment(&record).unwrap();
        assert_eq!(codec::decode_worker_deployment(&bytes).unwrap(), record);
        let (_, suffix) = postcard::take_from_bytes::<StoredWorkerDeployment>(&bytes).unwrap();
        assert_eq!(&suffix[suffix.len() - 4..], &[3, 1, 0, 2]);
        for invalid in [[3, 1, 0, 3], [3, 1, 0, 1], [3, 2, 1, 0], [2, 1, 0, 2]] {
            let mut corrupt = bytes.clone();
            let start = corrupt.len() - 4;
            corrupt[start..].copy_from_slice(&invalid);
            assert!(
                codec::decode_worker_deployment(&corrupt)
                    .unwrap_err()
                    .to_string()
                    .contains("orders")
            );
        }
        record.versions.clear();
        assert!(codec::encode_worker_deployment(&record).is_err());
    }

    #[test]
    fn queue_routing_keeps_the_legacy_deployment_prefix() {
        let mut record = sample_deployment(NamespaceId::new(), "orders");
        record.routing_config.revision_number = 9;
        let mut version = member("C");
        version.polled_task_queues.insert(crate::VersionTaskQueue {
            name: "shipping".into(),
            task_queue_type: crate::DeploymentTaskQueueType::Activity,
        });
        record.versions.insert(version.build_id.clone(), version);
        let legacy = postcard::to_allocvec(&record).unwrap();
        assert_eq!(codec::decode_worker_deployment(&legacy).unwrap(), record);
        let old_view = record.clone();
        record.queue_routing.insert(
            crate::VersionTaskQueue {
                name: "shipping".into(),
                task_queue_type: crate::DeploymentTaskQueueType::Activity,
            },
            crate::StoredQueueRouting {
                revision_number: 8,
                current: Some(crate::BuildId("C".into())),
                current_changed_time: Some(fixed_now()),
                ramping: None,
                ramp_percentage: 30.0,
                ramp_percentage_changed_time: Some(fixed_now()),
            },
        );
        let bytes = codec::encode_worker_deployment(&record).unwrap();
        assert!(bytes.starts_with(&legacy));
        assert_eq!(codec::decode_worker_deployment(&bytes).unwrap(), record);
        let earlier_reader = postcard::from_bytes::<StoredWorkerDeployment>(&bytes).unwrap();
        assert_eq!(earlier_reader, old_view);
        assert_eq!(postcard::to_allocvec(&earlier_reader).unwrap(), legacy);
        let error = codec::decode_worker_deployment(&bytes[..bytes.len() - 1]).unwrap_err();
        assert!(error.to_string().contains("orders"));
        let mut future = legacy.clone();
        future.extend([u8::MAX, 0xff]);
        assert_eq!(
            codec::decode_listed_worker_deployment(&future).unwrap(),
            old_view
        );
        assert!(codec::decode_listed_worker_deployment(&bytes[..bytes.len() - 1]).is_err());
        let error = codec::decode_worker_deployment(&future).unwrap_err();
        assert_eq!(
            codec::UnknownStoredForm::in_chain(&error).unwrap().found,
            255
        );
        assert!(
            codec::UnknownStoredForm::in_chain(
                &codec::decode_worker_deployment(&bytes[..bytes.len() - 1]).unwrap_err()
            )
            .is_none()
        );
    }

    #[test]
    fn deployment_token_reads_legacy_records_and_survives_a_routing_round_trip() {
        let mut record = sample_deployment(NamespaceId::new(), "orders");
        record.conflict_token = ConflictToken::from_generation(7);
        for routes in [false, true] {
            if routes {
                let mut version = member("C");
                let queue = crate::VersionTaskQueue {
                    name: "shipping".into(),
                    task_queue_type: crate::DeploymentTaskQueueType::Activity,
                };
                version.polled_task_queues.insert(queue.clone());
                record.versions.insert(version.build_id.clone(), version);
                record
                    .queue_routing
                    .insert(queue, crate::StoredQueueRouting::default());
            }
            let legacy = postcard::to_allocvec(&record).unwrap();
            let old = if routes {
                postcard::to_allocvec(&(
                    &record,
                    1_u8,
                    crate::api::QueueRoutingTable::pack(&record).unwrap(),
                ))
                .unwrap()
            } else {
                legacy.clone()
            };
            let loaded = codec::decode_worker_deployment(&old).unwrap();
            assert_eq!(loaded.public_conflict_token(), record.conflict_token);
            assert_eq!(loaded, record);
            let mut updated = loaded;
            updated.public_conflict_token = Some(record.conflict_token);
            updated.conflict_token = ConflictToken::from_generation(8);
            let bytes = codec::encode_worker_deployment(&updated).unwrap();
            assert_eq!(codec::decode_worker_deployment(&bytes).unwrap(), updated);
            let (mut earlier, suffix) =
                postcard::take_from_bytes::<StoredWorkerDeployment>(&bytes).unwrap();
            assert_eq!(suffix[0], 2);
            assert_eq!(earlier.public_conflict_token(), updated.conflict_token);
            earlier.conflict_token = ConflictToken::from_generation(9);
            let rewritten = postcard::to_allocvec(&earlier).unwrap();
            assert_eq!(
                codec::decode_worker_deployment(&rewritten)
                    .unwrap()
                    .public_conflict_token(),
                earlier.conflict_token
            );
            for end in [legacy.len() + 1, bytes.len() - 1] {
                assert!(
                    codec::decode_worker_deployment(&bytes[..end])
                        .unwrap_err()
                        .to_string()
                        .contains("orders")
                );
            }
        }
    }

    fn test_pool_config() -> DsqlPoolConfig {
        DsqlPoolConfig {
            reservoir: ReservoirConfig {
                base_lifetime: Duration::minutes(5),
                guard_window: Duration::seconds(45),
                scan_interval: Duration::seconds(60),
            },
            ..DsqlPoolConfig::default()
        }
    }

    async fn ensure_worker_deployments_table(database_url: &str) -> anyhow::Result<()> {
        let pool = sqlx::PgPool::connect(database_url).await?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS worker_deployments (
                namespace_id    UUID        NOT NULL,
                deployment_name TEXT        NOT NULL,
                conflict_token  BYTEA       NOT NULL,
                record_data     BYTEA       NOT NULL,
                updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
                PRIMARY KEY (namespace_id, deployment_name)
            )",
        )
        .execute(&pool)
        .await?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS worker_deployment_token_seq (
                namespace_id    UUID   NOT NULL,
                deployment_name TEXT   NOT NULL,
                generation      BIGINT NOT NULL,
                PRIMARY KEY (namespace_id, deployment_name)
            )",
        )
        .execute(&pool)
        .await?;
        pool.close().await;
        Ok(())
    }

    async fn dsql_store_from_env() -> anyhow::Result<Option<DsqlStore>> {
        let Ok(database_url) = std::env::var("TOKEIRA_DSQL_TEST_DATABASE_URL") else {
            return Ok(None);
        };
        ensure_worker_deployments_table(&database_url).await?;
        DsqlStore::from_database_url_for_tests(database_url, test_pool_config())
            .await
            .map(Some)
    }

    #[tokio::test]
    async fn dsql_worker_deployment_repository_cas_and_pagination_match_contract()
    -> anyhow::Result<()> {
        let Some(store) = dsql_store_from_env().await? else {
            return Ok(());
        };
        let repository = store.worker_deployment_repository();
        let namespace_id = NamespaceId::new();
        let key = deployment_key(namespace_id, "alpha");

        let created = repository
            .put_deployment(sample_deployment(namespace_id, "alpha"), None)
            .await?;
        let DeploymentCasResult::Applied {
            token: create_token,
        } = created
        else {
            panic!("fresh create should apply, got {created:?}");
        };
        let duplicate = repository
            .put_deployment(sample_deployment(namespace_id, "alpha"), None)
            .await?;
        assert_eq!(duplicate, DeploymentCasResult::AlreadyExists);

        let mut current_update = sample_deployment(namespace_id, "alpha");
        current_update.last_modifier_identity = "current-writer".to_owned();
        let updated = repository
            .put_deployment(current_update.clone(), Some(create_token))
            .await?;
        let DeploymentCasResult::Applied {
            token: update_token,
        } = updated
        else {
            panic!("current-token update should apply, got {updated:?}");
        };
        assert_eq!(update_token.generation(), create_token.generation() + 1);
        current_update.conflict_token = update_token;

        let mut stale_update = sample_deployment(namespace_id, "alpha");
        stale_update.last_modifier_identity = "stale-writer".to_owned();
        let stale = repository
            .put_deployment(stale_update, Some(create_token))
            .await?;
        assert_eq!(stale, DeploymentCasResult::Conflict);
        assert_eq!(
            repository.load_deployment(&key).await?,
            Some(current_update)
        );

        for name in ["gamma", "epsilon", "beta", "delta"] {
            let result = repository
                .put_deployment(sample_deployment(namespace_id, name), None)
                .await?;
            assert!(matches!(result, DeploymentCasResult::Applied { .. }));
        }
        let other_namespace_id = NamespaceId::new();
        let result = repository
            .put_deployment(sample_deployment(other_namespace_id, "alpha"), None)
            .await?;
        assert!(matches!(result, DeploymentCasResult::Applied { .. }));

        assert_eq!(repository.count_deployments(namespace_id, 0).await?, 0);
        assert_eq!(repository.count_deployments(namespace_id, 3).await?, 3);
        assert_eq!(repository.count_deployments(namespace_id, 6).await?, 5);

        let mut after = None;
        let mut seen = Vec::new();
        loop {
            let page = repository
                .list_deployments(namespace_id, after.as_ref(), 2)
                .await?;
            if page.is_empty() {
                break;
            }
            after = page.last().map(|record| record.name.clone());
            seen.extend(page.into_iter().map(|record| record.name.0));
        }

        assert_eq!(seen, ["alpha", "beta", "delta", "epsilon", "gamma"]);
        assert_eq!(
            repository
                .list_deployments(namespace_id, after.as_ref(), 2)
                .await?,
            Vec::<StoredWorkerDeployment>::new()
        );

        store.shutdown().await?;
        Ok(())
    }

    /// The bytes in the row, not this release's reading of them: a deployment
    /// without a suffix is what 0.9.1 would write, and one with a suffix starts
    /// with that and gives 0.9.1 the same answers.
    #[tokio::test]
    async fn dsql_worker_deployment_bytes_are_those_of_0_9_1_and_a_suffix() -> anyhow::Result<()> {
        let Some(store) = dsql_store_from_env().await? else {
            return Ok(());
        };
        let pool = sqlx::PgPool::connect(&std::env::var("TOKEIRA_DSQL_TEST_DATABASE_URL")?).await?;
        let repository = store.worker_deployment_repository();
        let namespace_id = NamespaceId::new();
        let key = deployment_key(namespace_id, "orders");
        let queue = crate::VersionTaskQueue {
            name: "shipping".into(),
            task_queue_type: crate::DeploymentTaskQueueType::Activity,
        };
        let mut version = member("C");
        version.polled_task_queues.insert(queue.clone());
        let mut record = sample_deployment(namespace_id, "orders");
        record.versions.insert(version.build_id.clone(), version);
        let mut expected = None;
        for suffix in [false, true] {
            if suffix {
                record
                    .queue_routing
                    .insert(queue.clone(), crate::StoredQueueRouting::default());
                record.public_conflict_token = Some(record.conflict_token);
            }
            let written = repository.put_deployment(record.clone(), expected).await?;
            let DeploymentCasResult::Applied { token } = written else {
                panic!("nobody else writes this deployment, got {written:?}");
            };
            record.conflict_token = token;
            expected = Some(token);
            let bytes: Vec<u8> = sqlx::query_scalar(
                "SELECT record_data FROM worker_deployments
                 WHERE namespace_id = $1 AND deployment_name = $2",
            )
            .bind(namespace_id.0)
            .bind(&key.deployment_name.0)
            .fetch_one(&pool)
            .await?;
            let theirs = then::decode_worker_deployment(&bytes)?;
            assert_eq!(theirs.conflict_token.generation(), token.generation());
            let prefix = then::encode_worker_deployment(&theirs)?;
            assert!(bytes.starts_with(&prefix));
            assert_eq!(bytes.len() > prefix.len(), suffix);
            assert_eq!(
                repository.load_deployment(&key).await?.as_ref(),
                Some(&record)
            );
        }

        let mut future = codec::encode(&record)?;
        future.extend([255, 1, 2]);
        sqlx::query("UPDATE worker_deployments SET record_data = $3 WHERE namespace_id = $1 AND deployment_name = $2")
            .bind(namespace_id.0).bind(&key.deployment_name.0).bind(&future).execute(&pool).await?;
        repository
            .put_deployment(sample_deployment(namespace_id, "billing"), None)
            .await?;
        for listed in [
            repository.list_deployments(namespace_id, None, 2).await?,
            repository.list_all_for_namespace(namespace_id).await?,
        ] {
            assert_eq!(listed.len(), 2);
            assert_eq!(listed[0].name.0, "billing");
            assert_eq!(listed[1], codec::decode_listed_worker_deployment(&future)?);
        }
        for error in [
            repository.load_deployment(&key).await.unwrap_err(),
            repository
                .put_deployment(record.clone(), expected)
                .await
                .unwrap_err(),
            repository
                .delete_deployment(&key, record.conflict_token)
                .await
                .unwrap_err(),
        ] {
            assert!(
                codec::UnknownStoredForm::in_chain(&error).is_some(),
                "{error:?}"
            );
        }
        let after: Vec<u8> = sqlx::query_scalar(
            "SELECT record_data FROM worker_deployments WHERE namespace_id = $1 AND deployment_name = $2"
        ).bind(namespace_id.0).bind(&key.deployment_name.0).fetch_one(&pool).await?;
        assert_eq!(after, future);
        pool.close().await;
        store.shutdown().await?;
        Ok(())
    }
}
