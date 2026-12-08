//! The shared-transaction apply against an operator-owned ephemeral Aurora DSQL
//! cluster. No connection occurs unless the dedicated test URL is provided. Each test
//! applies into namespaces of its own and deletes what it wrote.

use std::collections::BTreeMap;

use anyhow::Result;
use tokeira_storage::ProjectionRecord;
use tokeira_types::{ArchetypeId, ExecutionStatus, RunKey, SearchAttrValue, SearchAttributes};
use uuid::Uuid;

use super::{bounded_apply_tests::Live, tests::live_image};
use crate::{
    ApplyOutcome, CompiledFilter, PageBounds, ProjectionSink, RollupDimension, SortOrder,
    VisibilityStore,
};

const ATTR: &str = "Shared1";
const RUNS: usize = 40;

/// Each run starts with the token `alpha{n}`; three runs in four close with
/// `omega{n}`. The calls: the first half's starts; the rest's starts with the first
/// half's closes; the second half's closes, each with its run's start again, now stale.
fn calls(live: &Live, runs: &[RunKey]) -> Vec<Vec<ProjectionRecord>> {
    let start = |n: usize| {
        live.image(
            runs[n],
            1,
            vec![(ATTR.to_owned(), SearchAttrValue::Text(format!("alpha{n}")))],
        )
    };
    let close = |n: usize| {
        let mut record = live_image(runs[n], live.namespace_id, 3, ExecutionStatus::Completed);
        record.context.search_attributes = SearchAttributes(BTreeMap::from([(
            ATTR.to_owned(),
            SearchAttrValue::Text(format!("omega{n}")),
        )]));
        record
    };
    let closes = |n: &usize| n % 4 != 3;
    let half = RUNS / 2;
    vec![
        (0..half).map(start).collect(),
        (half..RUNS)
            .map(start)
            .chain((0..half).filter(closes).map(close))
            .collect(),
        (half..RUNS)
            .filter(closes)
            .flat_map(|n| [close(n), start(n)])
            .collect(),
    ]
}

/// What a namespace's visibility shows, by run position: each row's status, version and
/// memo, the rollup's status counts, which tokens match, and the rows left below each
/// run's version.
async fn shown(live: &Live, runs: &[RunKey]) -> Result<String> {
    let listed = live
        .visibility
        .list_executions(
            live.namespace_id,
            &CompiledFilter {
                archetype: None,
                expr: None,
            },
            SortOrder::Default,
            &PageBounds {
                limit: 100,
                after: None,
            },
        )
        .await?
        .rows;
    let attr = (
        ATTR.to_owned(),
        live.visibility
            .resolve_attr(live.namespace_id, ATTR)
            .await?
            .expect("the test registers its attribute"),
    );
    let mut lines = Vec::new();
    for (n, run_key) in runs.iter().enumerate() {
        let row = listed
            .iter()
            .find(|row| row.run_key == *run_key)
            .map(|row| {
                format!(
                    "{} seq {} memo {:?}",
                    row.status_keyword, row.source_transition_seq.0, row.memo
                )
            });
        let alpha = live.matching(&attr, &format!("alpha{n}")).await?;
        let omega = live.matching(&attr, &format!("omega{n}")).await?;
        let seq = if n % 4 == 3 { 1 } else { 3 };
        let below = live
            .below(
                *run_key,
                super::Version {
                    epoch: listed
                        .iter()
                        .find(|row| row.run_key == *run_key)
                        .map_or(0, |row| row.authority_epoch),
                    seq,
                },
            )
            .await?;
        lines.push(format!(
            "{n}: {row:?} alpha {} omega {} below {below:?}",
            alpha == [*run_key],
            omega == [*run_key],
        ));
    }
    let counts: BTreeMap<String, i64> = live
        .visibility
        .count_from_rollup(
            live.namespace_id,
            ArchetypeId::WORKFLOW,
            RollupDimension::ExecutionStatus,
        )
        .await?
        .groups
        .into_iter()
        .map(|group| (group.value, group.count))
        .collect();
    lines.push(format!("rollup {counts:?}"));
    Ok(lines.join("\n"))
}

// Shared transactions leave what one-at-a-time applies leave: the same outcomes, rows,
// matches, counts, and nothing below each run's version.
#[tokio::test]
async fn dsql_shared_applies_match_one_at_a_time() -> Result<()> {
    let (Some(alone), Some(shared)) = (Live::connect().await?, Live::connect().await?) else {
        return Ok(());
    };
    alone.register_text("Shared", 1).await?;
    shared.register_text("Shared", 1).await?;
    let alone_runs: Vec<RunKey> = (0..RUNS).map(|_| RunKey(Uuid::new_v4())).collect();
    let shared_runs: Vec<RunKey> = (0..RUNS).map(|_| RunKey(Uuid::new_v4())).collect();

    let mut alone_outcomes = Vec::new();
    for call in calls(&alone, &alone_runs) {
        for record in &call {
            alone_outcomes.push(alone.visibility.apply(record, record.partition_id).await?);
        }
    }
    let mut shared_outcomes = Vec::new();
    for call in calls(&shared, &shared_runs) {
        for outcome in shared.visibility.apply_many(&call).await {
            shared_outcomes.push(outcome?);
        }
    }
    let alone_shown = shown(&alone, &alone_runs).await?;
    let shared_shown = shown(&shared, &shared_runs).await?;
    alone.finish().await?;
    shared.finish().await?;

    assert_eq!(shared_outcomes, alone_outcomes, "each image's outcome");
    assert!(
        alone_outcomes.contains(&ApplyOutcome::Current),
        "the stale starts come back Current"
    );
    assert_eq!(shared_shown, alone_shown, "what visibility shows");
    assert!(
        alone_shown.contains("\"Completed\": 30") && alone_shown.contains("\"Running\": 10"),
        "{alone_shown}"
    );
    Ok(())
}

/// `EXPLAIN` of one of the shared transaction's fixed statements, to bind and plan.
fn explain(
    sql: &'static str,
) -> sqlx::query::Query<'static, sqlx::Postgres, sqlx::postgres::PgArguments> {
    // SQL safety: `sql` is one of `batch`'s constant statements, prefixed with
    // `EXPLAIN`, which plans it without running it; only this live test sends it.
    sqlx::query(sqlx::AssertSqlSafe(format!("EXPLAIN {sql}")))
}

/// `EXPLAIN` lines for `query`.
async fn plan(
    live: &Live,
    query: sqlx::query::Query<'_, sqlx::Postgres, sqlx::postgres::PgArguments>,
) -> Result<Vec<String>> {
    Ok(query
        .fetch_all(&live.pool)
        .await?
        .into_iter()
        .map(|row| sqlx::Row::try_get::<String, _>(&row, 0))
        .collect::<std::result::Result<_, _>>()?)
}

// The shared transaction's statements over many runs each seek by their table's key or
// the registry's name index, and none scans a table: the run keys come as one array.
#[tokio::test]
async fn dsql_shared_statements_use_their_keys() -> Result<()> {
    let Some(live) = Live::connect().await? else {
        return Ok(());
    };
    let namespace = live.namespace_id.0;
    let runs = vec![Uuid::new_v4(), Uuid::new_v4()];
    let older: Vec<(Uuid, super::Version)> = runs
        .iter()
        .map(|run| (*run, super::Version { epoch: 1, seq: 5 }))
        .collect();
    let mut plans = vec![
        (
            "stored rows",
            plan(
                &live,
                explain(super::batch::READ_ROWS_OF_RUNS)
                    .bind(namespace)
                    .bind(1i64)
                    .bind(runs.clone()),
            )
            .await?,
            "execution_visibility_current_pkey",
        ),
        (
            "stored versions",
            plan(
                &live,
                explain(super::batch::VERSIONS_OF_RUNS)
                    .bind(namespace)
                    .bind(runs.clone()),
            )
            .await?,
            "execution_visibility_attr_value_pkey",
        ),
        (
            "registry",
            plan(
                &live,
                explain(super::batch::REGISTRY_OF_NAMES)
                    .bind(namespace)
                    .bind(vec!["Shared1".to_owned(), "Shared2".to_owned()]),
            )
            .await?,
            "idx_sa_registry_ns_name",
        ),
    ];
    for (label, table, key) in [
        (
            "older cells",
            super::ATTR_CELL_TABLE,
            "execution_visibility_attr_cell_pkey",
        ),
        (
            "older values",
            super::attributes::ATTR_VALUE_TABLE,
            "execution_visibility_attr_value_pkey",
        ),
    ] {
        let mut delete = super::batch::older_delete("EXPLAIN ", table, namespace, &older);
        plans.push((label, plan(&live, delete.build()).await?, key));
    }
    live.finish().await?;
    for (label, lines, key) in &plans {
        assert!(
            lines
                .iter()
                .any(|line| line.contains(&format!("using {key}"))),
            "{label} uses {key}: {lines:#?}"
        );
        assert!(
            !lines
                .iter()
                .any(|line| line.contains("Full Scan") || line.contains("Seq Scan")),
            "{label} never scans a table: {lines:#?}"
        );
    }
    let (_, versions, _) = &plans[1];
    assert!(
        versions
            .iter()
            .any(|line| line.contains("using execution_visibility_attr_cell_pkey")),
        "stored versions reads the cell table by its key too: {versions:#?}"
    );
    Ok(())
}
