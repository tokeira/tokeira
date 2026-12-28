use super::{run_value_parts::whole_state, *};
use crate::{api::may_be_open_and_pinned_to_version, recovery_index::recovery_state};

impl DsqlRunRepository {
    #[instrument(name = "dsql.has_open_pinned_workflows", skip(self), fields(namespace_id = %namespace_id.0, deployment_name = %version.deployment_name.0, build_id = %version.build_id.0))]
    pub(super) async fn do_has_open_pinned_workflows(
        &self,
        namespace_id: NamespaceId,
        version: &WorkerDeploymentVersionKey,
    ) -> Result<bool> {
        record_dsql_read!(self, "has_open_pinned_workflows", None, |permit| {
            let rows = sqlx::query_as::<_, (Uuid, Vec<u8>, Option<i32>)>(
                "SELECT run_key, state_data, state_parts
             FROM workflow_hot
             WHERE namespace_id = $1",
            )
            .bind(namespace_id.0)
            .fetch_all(permit.connection()?)
            .await?;
            metrics::record_dsql_rows_read("has_open_pinned_workflows", rows.len());

            for (run_key, first, count) in rows {
                let run_key = RunKey(run_key);
                let state_data = whole_state(&mut permit, run_key, first, count).await;
                if may_be_open_and_pinned_to_version(run_key, state_data, namespace_id, version)? {
                    return Ok(true);
                }
            }
            Ok(false)
        })
    }

    #[instrument(name = "dsql.list_recovery_candidates_for_shard", skip(self, cursor), fields(shard_id = shard_id.0, limit))]
    pub(super) async fn do_list_recovery_candidates_for_shard(
        &self,
        shard_id: ShardId,
        cursor: Option<&RecoveryCursor>,
        limit: usize,
    ) -> Result<RecoveryPage> {
        record_dsql_operation!(
            self,
            "list_recovery_candidates_for_shard",
            Some(shard_id),
            {
                let shard = Self::shard_id_to_uuid(shard_id);
                let (rows, next) =
                    read_candidate_page(cursor, limit, |phase, after, limit| async move {
                        let mut permit = self.director.acquire(DbClass::Read).await?;
                        let limit = i64::try_from(limit)?;
                        // Each phase is an ordered range of
                        // `idx_workflow_hot_recovery (shard_id, recovery_needed, run_key)`.
                        let rows = match (phase, after) {
                            (RecoveryPhase::Legacy, None) => {
                                sqlx::query_as::<_, (Uuid, Vec<u8>, Option<i32>)>(
                                    "SELECT run_key, state_data, state_parts FROM workflow_hot
                                 WHERE shard_id = $1 AND recovery_needed IS NULL
                                 ORDER BY run_key ASC LIMIT $2",
                                )
                                .bind(shard)
                                .bind(limit)
                                .fetch_all(permit.connection()?)
                                .await?
                            }
                            (RecoveryPhase::Legacy, Some(after)) => {
                                sqlx::query_as::<_, (Uuid, Vec<u8>, Option<i32>)>(
                                    "SELECT run_key, state_data, state_parts FROM workflow_hot
                                     WHERE shard_id = $1 AND recovery_needed IS NULL
                                       AND run_key > $2
                                     ORDER BY run_key ASC LIMIT $3",
                                )
                                .bind(shard)
                                .bind(after.0)
                                .bind(limit)
                                .fetch_all(permit.connection()?)
                                .await?
                            }
                            (RecoveryPhase::Flagged, None) => {
                                sqlx::query_as::<_, (Uuid, Vec<u8>, Option<i32>)>(
                                    "SELECT run_key, state_data, state_parts FROM workflow_hot
                                 WHERE shard_id = $1 AND recovery_needed = true
                                 ORDER BY run_key ASC LIMIT $2",
                                )
                                .bind(shard)
                                .bind(limit)
                                .fetch_all(permit.connection()?)
                                .await?
                            }
                            (RecoveryPhase::Flagged, Some(after)) => {
                                sqlx::query_as::<_, (Uuid, Vec<u8>, Option<i32>)>(
                                    "SELECT run_key, state_data, state_parts FROM workflow_hot
                                     WHERE shard_id = $1 AND recovery_needed = true
                                       AND run_key > $2
                                     ORDER BY run_key ASC LIMIT $3",
                                )
                                .bind(shard)
                                .bind(after.0)
                                .bind(limit)
                                .fetch_all(permit.connection()?)
                                .await?
                            }
                        };
                        metrics::record_dsql_rows_read(
                            "list_recovery_candidates_for_shard",
                            rows.len(),
                        );
                        // Every row read stays in the page, a run deleted since as
                        // `None`, because the page's count of rows decides whether
                        // its phase has more.
                        let mut page = Vec::with_capacity(rows.len());
                        for (key, first, count) in rows {
                            let run = RunKey(key);
                            let bytes =
                                run_value_parts::whole_state(&mut permit, run, first, count).await;
                            page.push(recovery_state(&self.reported, run, bytes)?);
                        }
                        Ok(page)
                    })
                    .await?;
                Ok(RecoveryPage {
                    states: rows.into_iter().filter_map(|(_, state)| state).collect(),
                    next,
                })
            }
        )
    }
}
