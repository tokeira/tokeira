//! Point reads must seek a single hot row even when the caller needs only
//! existence. Explain the same SQL the repository sends, including every form
//! of the source-operation query.

use super::{bulk_write, load, outbound, preparation, timers};
use sqlx::Execute;
use tokeira_kernel::{OperationKey, OperationKind};
use tokeira_types::{RunKey, ShardId};

const GUARDS: [(&str, &str); 3] = [
    (
        timers::KEEP_TIMER,
        "run_bulk_write WHERE run_key = $1 AND phase = $2",
    ),
    (
        bulk_write::PURGE_PROTECTED,
        "run_preparation WHERE target_run_key = $1 AND phase <> 5",
    ),
    (
        preparation::TARGET_OCCUPIED,
        "run_bulk_write WHERE run_key = $1",
    ),
];

fn operation_probes() -> [String; 5] {
    let end = OperationKey {
        source_run: RunKey::new(),
        kind: OperationKind::ChildStart,
        initiating_event: 2,
    };
    let page = |after| {
        outbound::operation_page_query(ShardId(0), end.kind, after, end, 1)
            .build()
            .sql()
            .as_str()
            .to_owned()
    };
    [
        bulk_write::PURGE_TARGET_PINNED.to_owned(),
        outbound::OPERATION_BOUND.to_owned(),
        page(None),
        page(Some(OperationKey {
            initiating_event: 1,
            ..end
        })),
        page(Some(OperationKey {
            source_run: RunKey(uuid::Uuid::nil()),
            ..end
        })),
    ]
}

#[test]
fn hot_run_point_reads_require_a_non_null_primary_value() {
    let probe = "SELECT transition_seq FROM workflow_hot WHERE run_key = $1";
    assert_eq!(load::PROBE_HOT_RUN, probe);
    assert_eq!(load::LOCK_HOT_RUN, format!("{probe} FOR UPDATE"));
    assert_eq!(
        load::READ_HOT_SHARD,
        "SELECT shard_id, transition_seq FROM workflow_hot WHERE run_key = $1"
    );
    assert_eq!(
        load::READ_RUN_IDENTITY,
        "SELECT namespace_id, workflow_id, transition_seq FROM workflow_hot WHERE run_key = $1"
    );
    for (sql, other) in GUARDS {
        assert_eq!(
            sql.split_whitespace().collect::<Vec<_>>().join(" "),
            format!("SELECT ({probe}) IS NOT NULL OR EXISTS (SELECT 1 FROM {other})")
        );
    }
    let source = "AND (SELECT transition_seq FROM workflow_hot WHERE run_key = run_operation.source_run_key) IS NOT NULL";
    for sql in operation_probes() {
        let count = |text| sql.matches(text).count();
        assert!(count(source) > 0, "{sql}");
        assert_eq!(count(source), count("FROM run_operation"), "{sql}");
    }
    let target = "target_namespace = $1 AND target_workflow_id = $2";
    assert_eq!(
        bulk_write::PURGE_TARGET_PINNED
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" "),
        format!(
            "SELECT EXISTS (SELECT 1 FROM run_operation WHERE {target} {source}) \
             OR EXISTS (SELECT 1 FROM run_intent WHERE {target}) \
             OR EXISTS (SELECT 1 FROM outbound_parent_reference WHERE parent_namespace_id = $1 AND parent_workflow_id = $2)"
        )
    );
}

#[cfg(feature = "dsql-integration")]
mod live {
    use super::*;
    use crate::{
        contract_tests::SHARD_COUNT,
        dsql::{
            query_plan_for_tests::generic_plan,
            run_repository::{
                DsqlRunRepository, bulk_write_tests::Fixture,
                outbound_live_tests::assert_lookup_seek,
            },
        },
        write_budget::MAX_ROWS_PER_TRANSACTION,
    };
    use anyhow::{Context, Result};
    use tokeira_types::NamespaceId;
    use uuid::Uuid;

    async fn explain_probes(fixture: &Fixture) -> Result<Vec<(&'static str, Vec<String>)>> {
        let mut connection = fixture.pool.acquire().await?;
        let mut plans = Vec::new();
        for sql in [
            load::PROBE_HOT_RUN,
            load::LOCK_HOT_RUN,
            load::READ_HOT_SHARD,
            load::READ_RUN_IDENTITY,
            load::LOOKUP_NAMED_RUN,
        ]
        .into_iter()
        .chain(GUARDS.map(|(sql, _)| sql))
        {
            plans.push((
                "workflow_hot.run_key = $1",
                generic_plan(&mut connection, sql).await?,
            ));
        }
        for sql in operation_probes() {
            plans.push((
                "workflow_hot.run_key = run_operation.source_run_key",
                generic_plan(&mut connection, &sql).await?,
            ));
        }
        Ok(plans)
    }

    // A log with a backlog holds every partition's entries, so a read that filters them
    // by run costs more the further the projectors are behind.
    #[tokio::test]
    #[ignore = "requires a disposable Aurora DSQL database"]
    async fn a_pending_images_live_read_seeks_the_primary_key() -> Result<()> {
        let fixture = Fixture::connect()
            .await?
            .context("requires a disposable database")?;
        let mut connection = fixture.pool.acquire().await?;
        let plan = generic_plan(&mut connection, load::READ_PENDING_PROJECTION).await;
        drop(connection);
        fixture.store.shutdown().await?;
        fixture.pool.close().await;
        let plan = plan?;
        assert!(
            plan.iter()
                .any(|line| line.contains("using projection_log_pkey")),
            "{plan:#?}"
        );
        assert!(
            plan.iter().any(|line| line.contains("Index Cond:")
                && ["partition_id", "fanout", "run_key"]
                    .iter()
                    .all(|column| line.contains(column))),
            "{plan:#?}"
        );
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires a disposable Aurora DSQL database"]
    async fn hot_run_live_point_reads_seek_the_primary_key() -> Result<()> {
        let fixture = Fixture::connect()
            .await?
            .context("requires a disposable database")?;
        // A few dozen keys can make a full secondary scan look cheap. Seed
        // one per contract home, committing before EXPLAIN so all are visible.
        let namespace = NamespaceId::new();
        let keys: Vec<_> = (0..SHARD_COUNT).map(|_| Uuid::new_v4()).collect();
        let mut inserted = 0;
        let plans = async {
            for batch in keys.chunks(MAX_ROWS_PER_TRANSACTION) {
                let mut query = sqlx::QueryBuilder::<sqlx::Postgres>::new(
                    "INSERT INTO workflow_hot (run_key, namespace_id, workflow_id, shard_id, transition_seq, state_data) ",
                );
                query.push_values(batch.iter().enumerate(), |mut row, (index, key)| {
                    let home = ShardId((inserted + index) as u32);
                    row.push_bind(*key)
                        .push_bind(namespace.0)
                        .push_bind(key.to_string())
                        .push_bind(DsqlRunRepository::shard_id_to_uuid(home))
                        .push_bind(1i64)
                        .push_bind(Vec::<u8>::new());
                });
                query.build().execute(&fixture.pool).await?;
                inserted += batch.len();
            }
            explain_probes(&fixture).await
        }.await;
        // Remove synthetic states even when planning fails or a plan regresses.
        for batch in keys[..inserted].chunks(MAX_ROWS_PER_TRANSACTION) {
            sqlx::query("DELETE FROM workflow_hot WHERE run_key = ANY($1)")
                .bind(batch)
                .execute(&fixture.pool)
                .await?;
        }
        fixture.store.shutdown().await?;
        fixture.pool.close().await;
        for (condition, plan) in plans? {
            assert_lookup_seek(&plan, "workflow_hot", condition);
            assert!(
                !plan.iter().any(|line| line.contains("idx_workflow_hot_")),
                "unexpected secondary index: {plan:#?}"
            );
        }
        Ok(())
    }
}
