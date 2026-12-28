//! Legacy backlog inspection and bounded, conditional disposal; never runtime delivery.

use std::collections::BTreeMap;

use sqlx::Row;

use super::*;
use crate::write_budget::{WriteBudget, WriteCost, pages};

#[derive(Debug)]
struct LegacyDisposalCopy<'a> {
    key: Uuid,
    run: Uuid,
    kind: i16,
    payload: &'a [u8],
    activity_id: Option<String>,
}

const BACKLOG_STATS_BY_PRIORITY_SQL: &str = "
    SELECT priority_key, COUNT(*), MIN(scheduled_at)
    FROM dispatch_backlog
    WHERE queue_namespace = $1
      AND queue_name = $2
      AND task_kind = $3
      AND deployment IS NOT DISTINCT FROM $4
      AND build_id IS NOT DISTINCT FROM $5
    GROUP BY priority_key";

/// Inserts one backlog entry. `key` derives from the entry's backlog identity, so an
/// entry whose identity is already stored keeps the stored row instead of failing the
/// batch (`runtime-durable-backlog` criterion 3.8).
const PERSIST_BACKLOG_SQL: &str = "
    INSERT INTO dispatch_backlog
      (key, partition_id, queue_namespace, queue_name, task_kind, deployment, build_id,
       priority_key, fair_pass, insertion_tie, run_key, payload_data, scheduled_at)
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
    ON CONFLICT (key) DO NOTHING";

const DRAIN_BACKLOG_SQL: &str = "
    SELECT key, run_key, payload_data, scheduled_at, priority_key, fair_pass,
           insertion_tie, task_kind, deployment, build_id
    FROM dispatch_backlog
    WHERE queue_namespace = $1
      AND queue_name = $2
      AND task_kind = $3
      AND deployment IS NOT DISTINCT FROM $4
      AND build_id IS NOT DISTINCT FROM $5
    ORDER BY priority_key ASC, fair_pass ASC, insertion_tie ASC
    LIMIT $6";

pub(super) const DISPOSAL_FIRST_KEYS_SQL: &str =
    "SELECT key, run_key, task_kind, payload_data FROM dispatch_backlog ORDER BY key LIMIT $1";
pub(super) const DISPOSAL_NEXT_KEYS_SQL: &str = "SELECT key, run_key, task_kind, payload_data FROM dispatch_backlog WHERE key>$1 ORDER BY key LIMIT $2";

impl DsqlRunRepository {
    pub(super) async fn do_dispose_workflow_backlog_page(
        &self,
        after: Option<Uuid>,
    ) -> Result<crate::WorkflowBacklogDisposal> {
        let mut permit = self.director.acquire(DbClass::Maintenance).await?;
        let mut tx = permit.begin().await?;
        let sql = if after.is_some() {
            DISPOSAL_NEXT_KEYS_SQL
        } else {
            DISPOSAL_FIRST_KEYS_SQL
        };
        // LIMIT bounds physical keys, including activities. Filtering first
        // would scan an arbitrarily long activity prefix to find 64 workflows.
        let mut query = sqlx::query_as::<_, (Uuid, Uuid, i16, Vec<u8>)>(sql);
        if let Some(after) = after {
            query = query.bind(after);
        }
        let keys = query
            .bind(crate::LEGACY_WORKFLOW_KEYS as i64)
            .fetch_all(&mut *tx)
            .await?;
        let mut copies = Vec::new();
        for (key, run, kind, payload) in &keys {
            let activity_id = if *kind == TaskKind::Activity.to_db_smallint() {
                match codec::decode_backlog_payload(payload) {
                    Ok((
                        BacklogPayload::Activity {
                            activity_id,
                            schedule_event_id,
                            attempt,
                            ..
                        },
                        _,
                    )) if !activity_id.is_empty() && schedule_event_id > 0 && attempt > 0 => {
                        Some(activity_id)
                    }
                    _ => continue,
                }
            } else if *kind == TaskKind::Workflow.to_db_smallint() {
                None
            } else {
                continue;
            };
            copies.push(LegacyDisposalCopy {
                key: *key,
                run: *run,
                kind: *kind,
                payload,
                activity_id,
            });
        }
        // The cursor remains the physical key page, but inspect copies of one
        // run together. One transaction snapshot permits sharing its decoded
        // authority and one bounded slot read without retaining 64 large states.
        copies.sort_by_key(|copy| copy.run);
        let mut deleted = 0;
        for group in copies.chunk_by(|left, right| left.run == right.run) {
            let run = group[0].run;
            let row = sqlx::query_as::<_, (Vec<u8>, Option<i32>)>(
                "SELECT state_data, state_parts FROM workflow_hot WHERE run_key=$1",
            )
            .bind(run)
            .fetch_optional(&mut *tx)
            .await?;
            // A split state's parts are read in this transaction; parts that don't
            // fit together defer the copy as an undecodable state does.
            let state = match row {
                None => Ok(None),
                Some((first, count)) => {
                    super::run_value_parts::join_state(&mut tx, RunKey(run), first, count)
                        .await
                        .and_then(|bytes| codec::decode_workflow_state(RunKey(run), &bytes))
                        .map(Some)
                }
            };
            let state = match state {
                Ok(state) => state,
                Err(error) => {
                    // An unavailable database is not corrupt derived data. Abort
                    // the transaction so a transient parts read cannot count as
                    // a successfully inspected (and silently deferred) page.
                    if error.downcast_ref::<sqlx::Error>().is_some() {
                        return Err(error);
                    }
                    tracing::warn!(run_key=%run, ?error, "legacy copies deferred: invalid state");
                    continue;
                }
            };
            let slots: Vec<_> = group
                .iter()
                .filter_map(|copy| copy.activity_id.as_ref())
                .map(|id| crate::activity_dispatch_key(RunKey(run), id))
                .collect();
            let mut current_slots = BTreeMap::new();
            let desired = if slots.is_empty() {
                Ok(None)
            } else {
                state
                    .as_ref()
                    .map(|state| {
                        let home = tokeira_types::execution_home_bundle(
                            state.namespace_id.0.as_bytes(),
                            state.workflow_id.0.as_bytes(),
                            self.shard_count,
                        );
                        crate::derive_activity_dispatch(state, home)
                    })
                    .transpose()
            };
            if state.is_some() && !slots.is_empty() {
                let mut query = sqlx::QueryBuilder::<sqlx::Postgres>::new("SELECT ");
                query
                    .push(super::activity_dispatch::COLUMNS)
                    .push(" FROM activity_dispatch WHERE key=ANY(")
                    .push_bind(slots)
                    .push(")");
                for row in query.build().fetch_all(&mut *tx).await? {
                    current_slots.insert(
                        row.try_get::<Uuid, _>("key")?,
                        super::activity_dispatch::decode(&row),
                    );
                }
            }
            for copy in group {
                let key = copy.key;
                let covered = if let Some(activity_id) = &copy.activity_id {
                    match state.as_ref() {
                        None => true,
                        Some(_) => {
                            let desired = match &desired {
                                Ok(Some(desired)) => desired,
                                Ok(None) => unreachable!(
                                    "activity group with existing authority derives a set"
                                ),
                                Err(error) => {
                                    tracing::warn!(%key, ?error, "legacy activity copy deferred: invalid authority");
                                    continue;
                                }
                            };
                            let slot = crate::activity_dispatch_key(RunKey(run), activity_id);
                            let current = match current_slots.get(&slot) {
                                None => None,
                                Some(Ok(current)) => Some(current),
                                Some(Err(error)) => {
                                    tracing::warn!(%key, ?error, "legacy activity copy deferred: invalid dispatch row");
                                    continue;
                                }
                            };
                            desired.get(&slot) == current
                        }
                    }
                } else {
                    let expected = state.as_ref().and_then(|state| {
                        crate::derive_workflow_dispatch(
                            state,
                            tokeira_types::execution_home_bundle(
                                state.namespace_id.0.as_bytes(),
                                state.workflow_id.0.as_bytes(),
                                self.shard_count,
                            ),
                        )
                    });
                    let mut current = sqlx::QueryBuilder::<sqlx::Postgres>::new(
                        super::workflow_dispatch::SELECT_ROW,
                    );
                    current.push(" WHERE run_key=").push_bind(run);
                    let current = current
                        .build()
                        .fetch_optional(&mut *tx)
                        .await?
                        .map(super::workflow_dispatch::decode)
                        .transpose();
                    let current = match current {
                        Ok(current) => current,
                        Err(error) => {
                            tracing::warn!(%key, run_key=%run, ?error, "legacy workflow copy deferred: invalid dispatch row");
                            continue;
                        }
                    };
                    expected == current
                };
                // Current writers maintain the canonical set atomically. Match the
                // observed physical copy too: disposal never consumes a replacement.
                if covered {
                    deleted += sqlx::query("DELETE FROM dispatch_backlog WHERE key=$1 AND run_key=$2 AND task_kind=$3 AND payload_data=$4")
                    .bind(key).bind(run).bind(copy.kind).bind(copy.payload)
                    .execute(&mut *tx).await?.rows_affected() as usize;
                }
            }
        }
        // Deletion changes no value bytes, and the physical page is below
        // the shared transaction row ceiling. No payload is rewritten.
        #[cfg(all(test, feature = "dsql-integration"))]
        super::pause_point::reached(super::pause_point::PauseKey::Disposal).await;
        tx.commit().await?;
        Ok(crate::WorkflowBacklogDisposal {
            last_examined: keys.last().map(|(key, _, _, _)| *key),
            examined: keys.len(),
            deleted,
            deferred: keys.len() - deleted,
            exhausted: keys.len() < crate::LEGACY_WORKFLOW_KEYS,
        })
    }

    pub(super) async fn do_list_versioned_backlog_queue_keys(&self) -> Result<Vec<QueueKey>> {
        record_dsql_operation!(self, "list_versioned_backlog_queue_keys", None, {
            let mut permit = self.director.acquire(DbClass::Read).await?;
            let rows = sqlx::query_as::<_, (Uuid, String, i16, String, String)>(
                "SELECT DISTINCT queue_namespace, queue_name, task_kind, deployment, build_id
                 FROM dispatch_backlog
                 WHERE deployment IS NOT NULL
                   AND build_id IS NOT NULL
                 ORDER BY queue_namespace, queue_name, task_kind, deployment, build_id",
            )
            .fetch_all(permit.connection()?)
            .await?;
            metrics::record_dsql_rows_read("list_versioned_backlog_queue_keys", rows.len());
            rows.into_iter()
                .map(
                    |(namespace_id, task_queue, task_kind, deployment, build_id)| {
                        Ok(QueueKey {
                            namespace_id: NamespaceId(namespace_id),
                            task_queue: TaskQueueName(task_queue),
                            task_kind: TaskKind::try_from(task_kind)?,
                            deployment: Some(DeploymentId(deployment)),
                            build_id: Some(BuildId(build_id)),
                        })
                    },
                )
                .collect()
        })
    }

    pub(super) async fn do_backlog_stats_by_priority(
        &self,
        queue: &QueueKey,
    ) -> Result<std::collections::BTreeMap<i16, crate::BacklogBandStats>> {
        record_dsql_operation!(self, "backlog_stats_by_priority", None, {
            let mut permit = self.director.acquire(DbClass::Read).await?;
            let deployment = queue.deployment.as_ref().map(|value| value.0.as_str());
            let build_id = queue.build_id.as_ref().map(|value| value.0.as_str());
            let rows =
                sqlx::query_as::<_, (i16, i64, OffsetDateTime)>(BACKLOG_STATS_BY_PRIORITY_SQL)
                    .bind(queue.namespace_id.0)
                    .bind(&queue.task_queue.0)
                    .bind(queue.task_kind.to_db_smallint())
                    .bind(deployment)
                    .bind(build_id)
                    .fetch_all(permit.connection()?)
                    .await?;
            rows.into_iter()
                .map(|(priority_key, count, oldest_scheduled_at)| {
                    Ok((
                        priority_key,
                        crate::BacklogBandStats {
                            count: usize::try_from(count)?,
                            oldest_scheduled_at,
                        },
                    ))
                })
                .collect()
        })
    }

    #[instrument(name = "dsql.list_dispatchable_workflow_tasks", skip(self), fields(namespace_id = %queue.namespace_id.0, task_queue = %queue.task_queue.0, limit))]
    pub(super) async fn do_list_dispatchable_workflow_tasks(
        &self,
        queue: &QueueKey,
        limit: usize,
    ) -> Result<Vec<DispatchableWorkflowTask>> {
        record_dsql_operation!(self, "list_dispatchable_workflow_tasks", None, {
            if limit == 0 {
                metrics::record_dsql_rows_read("list_dispatchable_workflow_tasks", 0);
                return Ok(Vec::new());
            }

            let mut permit = self.director.acquire(DbClass::Read).await?;
            let rows = sqlx::query_as::<_, (Uuid, Vec<u8>, Option<i32>)>(
                "SELECT run_key, state_data, state_parts
             FROM workflow_hot
             WHERE namespace_id = $1",
            )
            .bind(queue.namespace_id.0)
            .fetch_all(permit.connection()?)
            .await?;
            metrics::record_dsql_rows_read("list_dispatchable_workflow_tasks", rows.len());
            // A state in parts or pages can prove unreadable here, before the envelope
            // decoder below sees the run. Whichever finds it, the run's backlog stays
            // hidden from has_deployment_task_queue_pressure. A database failure
            // still prevents a complete answer from this node.
            let mut readable = Vec::with_capacity(rows.len());
            for (key, first, count) in rows {
                match super::run_value_parts::whole_state(&mut permit, RunKey(key), first, count)
                    .await
                {
                    Ok(Some(bytes)) => readable.push((key, bytes)),
                    Ok(None) => {}
                    Err(error)
                        if crate::codec::skip_unreadable_run(
                            RunKey(key),
                            "workflow republishing",
                            &error,
                        ) => {}
                    Err(error) => return Err(error),
                }
            }
            collect_dispatchable_workflow_tasks(readable, Some(queue), limit)
        })
    }

    pub(super) async fn do_persist_to_backlog(
        &self,
        entries: Vec<BacklogEntry>,
    ) -> std::result::Result<(), crate::BacklogPersistError> {
        let mut persisted = 0;
        record_dsql_operation!(self, "persist_to_backlog", None, {
            self.persist_backlog_pages(entries, &mut persisted).await
        })
        .map_err(|source| crate::BacklogPersistError { persisted, source })
    }

    /// Write the entries in order, in transactions within the budgets of
    /// `write_budget` (`bounded-bulk-writes`), counting into `persisted` the
    /// entries of each committed page. A page that fails stops the call, so the
    /// count is always a prefix of the entries.
    async fn persist_backlog_pages(
        &self,
        entries: Vec<BacklogEntry>,
        persisted: &mut usize,
    ) -> Result<()> {
        // Encode once: the encoded payload is both the stored value and its
        // cost against the budget.
        let rows = entries
            .into_iter()
            .map(|entry| {
                let payload =
                    codec::encode_backlog_payload(&entry.payload, entry.priority.as_ref())?;
                Ok((entry, payload))
            })
            .collect::<Result<Vec<_>>>()?;
        if rows.is_empty() {
            metrics::record_dsql_rows_written("persist_to_backlog", 0);
            return Ok(());
        }
        let costs = rows
            .iter()
            .map(|(_, payload)| WriteCost::write(payload.len()))
            .collect::<Vec<_>>();
        for page in pages(&costs, WriteBudget::TRANSACTION) {
            let mut permit = self.director.acquire(DbClass::Commit).await?;
            let mut tx = permit.begin().await?;
            let mut page_rows = 0;
            for (entry, payload) in &rows[page.clone()] {
                let partition_id = partition_for(entry.run_key, self.projection_partition_count);
                let deployment = entry
                    .queue
                    .deployment
                    .as_ref()
                    .map(|value| value.0.as_str());
                let build_id = entry.queue.build_id.as_ref().map(|value| value.0.as_str());
                let key = Self::dispatch_backlog_key(
                    partition_id,
                    entry.queue.namespace_id,
                    &entry.queue.task_queue.0,
                    entry.queue.task_kind,
                    deployment,
                    build_id,
                    entry.run_key,
                    &entry.payload,
                );
                let inserted = sqlx::query(PERSIST_BACKLOG_SQL)
                    .bind(key)
                    .bind(i32::try_from(partition_id)?)
                    .bind(entry.queue.namespace_id.0)
                    .bind(&entry.queue.task_queue.0)
                    .bind(entry.queue.task_kind.to_db_smallint())
                    .bind(deployment)
                    .bind(build_id)
                    .bind(entry.order.priority_key)
                    .bind(entry.order.fair_pass)
                    .bind(convert::i64_from_u64(
                        entry.order.insertion_tie,
                        "dispatch_backlog.insertion_tie",
                    )?)
                    .bind(entry.run_key.0)
                    .bind(payload)
                    .bind(entry.scheduled_at)
                    .execute(&mut *tx)
                    .await?;
                page_rows += inserted.rows_affected();
            }
            tx.commit().await?;
            *persisted = page.end;
            metrics::record_dsql_rows_written("persist_to_backlog", page_rows);
        }
        Ok(())
    }

    pub(super) async fn do_drain_backlog(
        &self,
        queue: &QueueKey,
        limit: usize,
    ) -> Result<Vec<BacklogEntry>> {
        record_dsql_operation!(self, "drain_backlog", None, {
            if limit == 0 {
                metrics::record_dsql_rows_read("drain_backlog", 0);
                metrics::record_dsql_rows_written("drain_backlog", 0);
                return Ok(Vec::new());
            }

            let mut permit = self.director.acquire(DbClass::Commit).await?;
            let mut tx = permit.begin().await?;
            let deployment = queue.deployment.as_ref().map(|value| value.0.as_str());
            let build_id = queue.build_id.as_ref().map(|value| value.0.as_str());
            let rows = sqlx::query_as::<
                _,
                (
                    Uuid,
                    Uuid,
                    Vec<u8>,
                    OffsetDateTime,
                    i16,
                    i64,
                    i64,
                    i16,
                    Option<String>,
                    Option<String>,
                ),
            >(DRAIN_BACKLOG_SQL)
            .bind(queue.namespace_id.0)
            .bind(&queue.task_queue.0)
            .bind(queue.task_kind.to_db_smallint())
            .bind(deployment)
            .bind(build_id)
            .bind(i64::try_from(limit)?)
            .fetch_all(&mut *tx)
            .await?;
            metrics::record_dsql_rows_read("drain_backlog", rows.len());

            let mut drained = Vec::with_capacity(rows.len());
            for (
                key,
                run_key,
                payload_data,
                scheduled_at,
                priority_key,
                fair_pass,
                insertion_tie,
                task_kind_raw,
                stored_deployment,
                stored_build_id,
            ) in rows
            {
                sqlx::query("DELETE FROM dispatch_backlog WHERE key = $1")
                    .bind(key)
                    .execute(&mut *tx)
                    .await?;
                let decoded = codec::decode_backlog_payload(&payload_data)?;
                drained.push(BacklogEntry {
                    run_key: RunKey(run_key),
                    queue: QueueKey {
                        namespace_id: queue.namespace_id,
                        task_queue: queue.task_queue.clone(),
                        task_kind: TaskKind::try_from(task_kind_raw)?,
                        deployment: stored_deployment.map(DeploymentId),
                        build_id: stored_build_id.map(BuildId),
                    },
                    payload: decoded.0,
                    priority: decoded.1,
                    scheduled_at,
                    order: DeliveryOrder {
                        priority_key,
                        fair_pass,
                        insertion_tie: convert::u64_from_i64(
                            insertion_tie,
                            "dispatch_backlog.insertion_tie",
                        )?,
                    },
                });
            }
            tx.commit().await?;
            metrics::record_dsql_rows_written("drain_backlog", drained.len() as u64);
            Ok(drained)
        })
    }
}

pub(super) fn collect_dispatchable_workflow_tasks(
    rows: Vec<(Uuid, Vec<u8>)>,
    queue_filter: Option<&QueueKey>,
    limit: usize,
) -> Result<Vec<DispatchableWorkflowTask>> {
    if limit == 0 {
        return Ok(Vec::new());
    }
    let mut tasks = Vec::new();
    for (run_key, state_data) in rows {
        // Administrative republishing includes speculative tasks, which have
        // no workflow_dispatch row. Derive these hints from authoritative state;
        // normal polling uses the bounded workflow_dispatch discovery path.
        let state = match codec::decode_workflow_state(RunKey(run_key), &state_data) {
            Ok(state) => state,
            Err(error)
                if crate::codec::skip_unreadable_run(
                    RunKey(run_key),
                    "workflow republishing",
                    &error,
                ) =>
            {
                continue;
            }
            Err(error) => return Err(error),
        };
        let Some(task) = dispatchable_workflow_task(&state) else {
            continue;
        };
        let scan_queue = task.normal_queue.as_ref().unwrap_or(&task.queue);
        if queue_filter.is_some_and(|filter| filter != scan_queue) {
            continue;
        }
        debug_assert_eq!(task.run_key, RunKey(run_key));
        tasks.push(task);
        if tasks.len() == limit {
            break;
        }
    }
    Ok(tasks)
}

#[cfg(test)]
mod tests {
    use time::OffsetDateTime;
    use tokeira_types::{
        ids::{LogicalTaskSeq, NamespaceId, RunKey},
        task_queue::{BuildId, DeploymentId, QueueKey, TaskKind, TaskQueueName},
    };
    use uuid::Uuid;

    use super::{
        BACKLOG_STATS_BY_PRIORITY_SQL, DRAIN_BACKLOG_SQL, DsqlRunRepository, PERSIST_BACKLOG_SQL,
        partition_for,
    };
    use crate::api::{BacklogEntry, BacklogPayload, DeliveryOrder};

    #[test]
    fn priority_backlog_queries_keep_grouping_and_order_shape() {
        assert!(BACKLOG_STATS_BY_PRIORITY_SQL.contains("GROUP BY priority_key"));
        assert!(
            DRAIN_BACKLOG_SQL
                .contains("ORDER BY priority_key ASC, fair_pass ASC, insertion_tie ASC")
        );
    }

    #[test]
    fn backlog_insert_keeps_the_stored_row_for_a_known_identity() {
        assert!(PERSIST_BACKLOG_SQL.contains("INSERT INTO dispatch_backlog"));
        assert!(
            PERSIST_BACKLOG_SQL
                .trim_end()
                .ends_with("ON CONFLICT (key) DO NOTHING")
        );
    }

    /// Every pair from a set of entries that varies each identity field, and fields
    /// outside the identity, has equal backlog identities exactly when DSQL derives
    /// equal row keys. So both stores agree on which entries are duplicates.
    #[test]
    fn backlog_identity_and_row_key_agree_on_duplicates() {
        let keyed: Vec<_> = backlog_entries()
            .into_iter()
            .map(|entry| (entry.identity(), row_key(&entry), entry))
            .collect();
        for (identity_a, key_a, a) in &keyed {
            for (identity_b, key_b, b) in &keyed {
                assert_eq!(identity_a == identity_b, key_a == key_b, "{a:?}\n{b:?}");
            }
        }
    }

    /// DSQL's row key for `entry`, derived as `do_persist_to_backlog` derives it.
    fn row_key(entry: &BacklogEntry) -> Uuid {
        DsqlRunRepository::dispatch_backlog_key(
            partition_for(entry.run_key, 8),
            entry.queue.namespace_id,
            &entry.queue.task_queue.0,
            entry.queue.task_kind,
            entry
                .queue
                .deployment
                .as_ref()
                .map(|value| value.0.as_str()),
            entry.queue.build_id.as_ref().map(|value| value.0.as_str()),
            entry.run_key,
            &entry.payload,
        )
    }

    fn backlog_entries() -> Vec<BacklogEntry> {
        let namespace_id = NamespaceId(Uuid::from_u128(1));
        let queue = |name: &str, task_kind, versioned: bool| QueueKey {
            namespace_id,
            task_queue: TaskQueueName(name.into()),
            task_kind,
            deployment: versioned.then(|| DeploymentId("deployment".into())),
            build_id: versioned.then(|| BuildId("build".into())),
        };
        let queues = [
            queue("orders", TaskKind::Workflow, false),
            queue("orders", TaskKind::Workflow, true),
            queue("orders", TaskKind::Activity, false),
            queue("billing", TaskKind::Workflow, false),
        ];
        let runs = [RunKey(Uuid::from_u128(10)), RunKey(Uuid::from_u128(11))];
        let mut entries = Vec::new();
        for queue in &queues {
            for run_key in runs {
                // `variant` changes only fields outside the identity.
                for variant in 0..2 {
                    for payload in payloads(variant) {
                        entries.push(BacklogEntry {
                            run_key,
                            queue: queue.clone(),
                            payload,
                            priority: None,
                            scheduled_at: OffsetDateTime::UNIX_EPOCH
                                + time::Duration::seconds(variant),
                            order: DeliveryOrder {
                                priority_key: 3,
                                fair_pass: variant,
                                insertion_tie: variant.unsigned_abs(),
                            },
                        });
                    }
                }
            }
        }
        entries
    }

    fn payloads(variant: i64) -> Vec<BacklogPayload> {
        let activity = |activity_id: &str, attempt, stamp| BacklogPayload::Activity {
            activity_id: activity_id.into(),
            retired_input: Default::default(),
            schedule_event_id: 7 + variant,
            attempt,
            dispatch_revision: variant,
            stamp,
        };
        vec![
            BacklogPayload::Workflow {
                logical_seq: LogicalTaskSeq(1),
            },
            BacklogPayload::Workflow {
                logical_seq: LogicalTaskSeq(2),
            },
            activity("a1", 1, 0),
            activity("a1", 2, 0),
            activity("a1", 1, 1),
            activity("a2", 1, 0),
        ]
    }
}
