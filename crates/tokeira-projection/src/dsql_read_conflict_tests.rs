//! The visibility reads and the changes of the registered attributes after
//! another session's schema change, on a live DSQL cluster. Every connection of
//! the store has the old catalog then, and DSQL may refuse its next statement
//! once. Absent the test URL, no database I/O.

use anyhow::{Context as _, Result, ensure};
use tokeira_storage::dsql::schema_state_for_tests::fixture_statement;
use tokeira_types::{ArchetypeId, RunKey, SearchAttrValue};
use uuid::Uuid;

use super::bounded_apply_tests::Live;
use crate::{
    AttrDescriptor, CompiledFilter, GroupByField, ProjectionSink, RollupDimension, SearchAttrType,
    SystemField, VisibilityStore,
};

// Two changes of the schema that touch no table of the store.
const CREATE_TABLE: &str = "CREATE TABLE read_conflict_test (id UUID PRIMARY KEY)";
const DROP_TABLE: &str = "DROP TABLE IF EXISTS read_conflict_test";

const READS: [&str; 8] = [
    "list_executions",
    "count_executions",
    "count_executions by status",
    "count_executions by attribute",
    "count_from_rollup",
    "resolve_attr",
    "registered_attrs",
    "get_row",
];

#[tokio::test]
async fn dsql_reads_answer_after_a_schema_change() -> Result<()> {
    let Some(live) = Live::connect().await? else {
        return Ok(());
    };
    // An earlier run on this cluster can have ended before its last change.
    fixture_statement(&live.pool, async |db| {
        sqlx::query(DROP_TABLE).execute(db).await
    })
    .await?;
    let result = read_after_each_change(&live).await;
    let dropped = fixture_statement(&live.pool, async |db| {
        sqlx::query(DROP_TABLE).execute(db).await
    })
    .await;
    live.finish().await?;
    dropped?;
    result
}

async fn read_after_each_change(live: &Live) -> Result<()> {
    let (store, ns) = (&live.visibility, live.namespace_id);
    let name = "ReadConflictKeyword".to_owned();
    let attr_type = SearchAttrType::Keyword;
    let attr_id = store.register_attr(ns, name.clone(), attr_type).await?;
    let attribute = (name.clone(), AttrDescriptor { attr_id, attr_type });
    let run = RunKey(Uuid::new_v4());
    let value = SearchAttrValue::Keyword("value".to_owned());
    let image = live.image(run, 1, vec![(name.clone(), value)]);
    store.apply(&image, 0).await?;
    let all = CompiledFilter::default();
    for (change, read) in READS.into_iter().enumerate() {
        let change = [CREATE_TABLE, DROP_TABLE][change % 2];
        fixture_statement(&live.pool, async |db| sqlx::query(change).execute(db).await).await?;
        let count = async |group| store.count_executions(ns, &all, group).await;
        let found = match read {
            "list_executions" => live.matching(&attribute, "value").await? == [run],
            "count_executions" => count(None).await?.total_count == 1,
            "count_executions by status" => {
                let group = GroupByField::System(SystemField::ExecutionStatus);
                count(Some(group)).await?.total_count == 1
            }
            "count_executions by attribute" => {
                let name = name.clone();
                let group = GroupByField::Custom {
                    name,
                    attr_id,
                    attr_type,
                };
                count(Some(group)).await?.total_count == 1
            }
            "count_from_rollup" => {
                let dimension = RollupDimension::ExecutionStatus;
                let count = store.count_from_rollup(ns, ArchetypeId::WORKFLOW, dimension);
                count.await?.total_count == 1
            }
            "resolve_attr" => store.resolve_attr(ns, &name).await?.as_ref() == Some(&attribute.1),
            "registered_attrs" => store.registered_attrs(ns).await? == [(name.clone(), attr_type)],
            "get_row" => {
                let row = store.get_row(run).await;
                row.context("the row was not readable")?.run_key == run
            }
            other => anyhow::bail!("no read called {other}"),
        };
        ensure!(
            found,
            "{read} did not find the run or its attribute after a schema change"
        );
    }
    fixture_statement(&live.pool, async |db| {
        sqlx::query(CREATE_TABLE).execute(db).await
    })
    .await?;
    let added = "WriteConflictKeyword".to_owned();
    store.register_attr(ns, added.clone(), attr_type).await?;
    fixture_statement(&live.pool, async |db| {
        sqlx::query(DROP_TABLE).execute(db).await
    })
    .await?;
    store.unregister_attrs(ns, &[added]).await?;
    let left = store.registered_attrs(ns).await?;
    ensure!(
        left == [(name, attr_type)],
        "unexpected attributes: {left:?}"
    );
    Ok(())
}
