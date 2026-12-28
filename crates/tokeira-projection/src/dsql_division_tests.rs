//! Exercise workflow paging and grouped counts in isolated namespaces on
//! Aurora DSQL. The optional probe times the same store paths, excluding
//! seeding and EXPLAIN from its samples.

use std::collections::BTreeMap;

use anyhow::{Context as _, ensure};
use sqlx::QueryBuilder;
use time::OffsetDateTime;
use tokeira_types::RunId;

use super::{attributes::ROWS_PER_STATEMENT, bounded_apply_tests::Live, tests::live_image, *};
use crate::{
    MAX_PAGE_SIZE, NAMESPACE_DIVISION, QuerySurface, VisibilityQueryService, compile_query,
    query_service::tests::grouping::{ACTIVITY, check_activity_division},
    visibility_api::{
        CountWorkflowExecutionsRequest, ListWorkflowExecutionsRequest, VisibilityApi,
    },
};

#[tokio::test]
async fn dsql_activity_division_is_the_public_keyword() -> Result<()> {
    let Some(live) = Live::connect().await? else {
        return Ok(());
    };
    let mut image = live.image(RunKey(Uuid::new_v4()), 1, vec![]);
    image.context.archetype_id = ACTIVITY;
    live.visibility.apply(&image, 0).await?;
    let service = VisibilityQueryService::new(live.visibility.clone());
    check_activity_division(&service, live.namespace_id).await;
    live.finish().await
}

#[tokio::test]
async fn dsql_removal_hides_cells_and_restoring_the_definition_recovers_them() -> Result<()> {
    let Some(live) = Live::connect().await? else {
        return Ok(());
    };
    let result = check_removal(&live).await;
    live.finish().await?;
    result
}

async fn check_removal(live: &Live) -> Result<()> {
    let ns = live.namespace_id;
    let store = &live.visibility;
    let service = VisibilityQueryService::new(store.clone());
    let list = |query: &str| {
        service.list_workflows(ListWorkflowExecutionsRequest {
            namespace: ns.0.to_string(),
            query: Some(query.to_owned()),
            page_size: 10,
            next_page_token: None,
        })
    };
    let name = "Paid".to_owned();
    let names = std::slice::from_ref(&name);
    let value = SearchAttrValue::Bool(true);
    let key = RunKey(Uuid::new_v4());
    let image = |seq| live.image(key, seq, vec![(name.clone(), value.clone())]);
    let id = store
        .register_attr(ns, name.clone(), SearchAttrType::Bool)
        .await?;
    store.apply(&image(1), 0).await?;
    ensure!(list("Paid = true").await?.executions[0].search_attributes.0[&name] == value);
    store.unregister_attrs(ns, names).await?;
    store.unregister_attrs(ns, names).await?;
    ensure!(store.resolve_attr(ns, &name).await?.is_none());
    ensure!(store.registered_attrs(ns).await?.is_empty());
    ensure!(list("Paid = true").await.is_err());
    ensure!(list("").await?.executions[0].search_attributes.0.is_empty());
    store.apply(&image(2), 0).await?;
    store
        .register_attr(ns, "Archived".into(), SearchAttrType::Bool)
        .await?;
    ensure!(list("Archived = true").await?.executions.is_empty());
    store
        .register_attr(ns, name.clone(), SearchAttrType::Keyword)
        .await?;
    ensure!(list("Paid IS NOT NULL").await?.executions.is_empty());
    ensure!(
        list("Paid IS NULL").await?.executions[0]
            .search_attributes
            .0
            .is_empty()
    );
    store.unregister_attrs(ns, names).await?;
    ensure!(
        store
            .register_attr(ns, name.clone(), SearchAttrType::Bool)
            .await?
            == id
    );
    ensure!(list("Paid = true").await?.executions[0].search_attributes.0[&name] == value);
    Ok(())
}

#[tokio::test]
async fn dsql_workflow_pages_cover_tied_open_and_closed_runs() -> Result<()> {
    let Some(live) = Live::connect().await? else {
        return Ok(());
    };
    let result = check_workflow_pages(&live).await;
    live.finish().await?;
    result
}

async fn check_workflow_pages(live: &Live) -> Result<()> {
    let ns = live.namespace_id;
    ensure!(
        live.visibility
            .resolve_attr(ns, NAMESPACE_DIVISION)
            .await?
            .is_none()
    );
    let runs = [
        (60, None),
        (20, None),
        (40, None),
        (50, Some(300)),
        (10, Some(200)),
        (30, Some(300)),
    ];
    let mut keys = runs.map(|_| Uuid::new_v4());
    keys.sort_unstable();
    for (key, (id, close)) in keys.into_iter().zip(runs) {
        let status = if close.is_none() {
            ExecutionStatus::Running
        } else {
            ExecutionStatus::Completed
        };
        let mut image = live_image(RunKey(key), ns, 1, status);
        image.context.run_id = RunId(Uuid::from_u128(id));
        image.context.close_time = close.map(OffsetDateTime::from_unix_timestamp).transpose()?;
        live.visibility.apply(&image, 0).await?;
    }
    let service = VisibilityQueryService::new(live.visibility.clone());
    for query in [None, Some("GROUP BY ExecutionStatus".into())] {
        let count = service
            .count_workflows(CountWorkflowExecutionsRequest {
                namespace: ns.0.to_string(),
                query,
            })
            .await?;
        ensure!(count.total_count == i64::try_from(runs.len())?);
    }
    for page_size in [1, 2] {
        let mut request = ListWorkflowExecutionsRequest {
            namespace: ns.0.to_string(),
            query: None,
            page_size,
            next_page_token: None,
        };
        for expected in [20, 40, 60, 30, 50, 10].chunks(page_size) {
            let page = service.list_workflows(request.clone()).await?;
            let ids: Vec<_> = page
                .executions
                .iter()
                .map(|e| e.run_id.0.as_u128())
                .collect();
            ensure!(
                ids == expected,
                "page size {page_size}, expected {expected:?}, got {ids:?}"
            );
            ensure!(page.next_page_token.is_some());
            request.next_page_token = page.next_page_token;
        }
        let last = service.list_workflows(request).await?;
        ensure!(last.executions.is_empty() && last.next_page_token.is_none());
    }
    Ok(())
}

#[tokio::test]
async fn dsql_status_counts_exclude_divided_and_deleted_runs() -> Result<()> {
    let Some(live) = Live::connect().await? else {
        return Ok(());
    };
    let result = check_status_counts(&live).await;
    live.finish().await?;
    result
}

async fn check_status_counts(live: &Live) -> Result<()> {
    let ns = live.namespace_id;
    let derived = live.visibility.division_attr_id(ns);
    let registered = live
        .visibility
        .register_attr(ns, NAMESPACE_DIVISION.into(), SearchAttrType::Keyword)
        .await?;
    ensure!(derived == registered);
    for (status, division, deleted) in [
        (ExecutionStatus::Running, None, false),
        (ExecutionStatus::Running, None, false),
        (ExecutionStatus::Completed, None, false),
        (ExecutionStatus::Running, Some(""), false),
        (ExecutionStatus::Terminated, Some(""), false),
        (ExecutionStatus::Completed, Some("d"), false),
        (ExecutionStatus::Running, None, true),
        (ExecutionStatus::Completed, Some("d"), true),
    ] {
        let key = Uuid::new_v4();
        let mut image = live_image(RunKey(key), ns, 1, status);
        image.context.run_id = RunId(key);
        if let Some(name) = division {
            image.context.search_attributes.0.insert(
                NAMESPACE_DIVISION.into(),
                SearchAttrValue::Keyword(name.into()),
            );
        }
        live.visibility.apply(&image, 0).await?;
        if deleted {
            image.transition_seq = TransitionSeq(2);
            image.context.lifecycle_state = VisibilityLifecycleState::Deleted;
            live.visibility.apply_deletion(&image).await?;
        }
    }
    let service = VisibilityQueryService::new(live.visibility.clone());
    let default_counts = [("Running", 2), ("Completed", 1)];
    for (query, expected) in [
        ("GROUP BY ExecutionStatus", &default_counts[..]),
        (
            "WorkflowType = 'workflow_type' GROUP BY ExecutionStatus",
            &default_counts,
        ),
        (
            "NamespaceDivision IS NOT NULL GROUP BY ExecutionStatus",
            &[("Running", 1), ("Completed", 1), ("Terminated", 1)],
        ),
        (
            "GROUP BY TemporalNamespaceDivision",
            &[("", 2), ("d", 1), ("", 3)],
        ),
    ] {
        let result = service
            .count_workflows(CountWorkflowExecutionsRequest {
                namespace: ns.0.to_string(),
                query: Some(query.into()),
            })
            .await?;
        let counts: Vec<_> = result
            .groups
            .iter()
            .map(|g| (g.value.as_str(), g.count))
            .collect();
        ensure!(
            counts == expected,
            "{query} expected {expected:?}, got {counts:?}"
        );
        ensure!(result.total_count == expected.iter().map(|(_, count)| count).sum::<i64>());
    }
    Ok(())
}

const RUNS: usize = 8 * MAX_PAGE_SIZE;
type Keyword = (&'static str, fn(Uuid) -> String);
const CUSTOM_KEYWORDS: [Keyword; 3] = [
    ("OrderId", |key| key.to_string()),
    ("CustomerId", |key| {
        format!("customer-{}", key.as_bytes()[15])
    }),
    ("Region", |key| {
        ["east", "west", "north", "south"][usize::from(key.as_bytes()[14] % 4)].into()
    }),
];
const LOOKUP_INDEX: &str = "idx_execution_visibility_attr_cell_lookup";

#[tokio::test]
#[ignore = "requires TOKEIRA_DSQL_TEST_DATABASE_URL for an ephemeral Aurora DSQL cluster"]
async fn measure_workflow_division_queries() -> Result<()> {
    let live = Live::connect()
        .await?
        .context("set TOKEIRA_DSQL_TEST_DATABASE_URL")?;
    let mut keys: Vec<_> = (0..RUNS).map(|_| Uuid::new_v4()).collect();
    keys.sort_unstable();
    let result = measure(&live, &keys).await;
    // An attribute DELETE can touch all custom cells plus a division per
    // run. Bound each disjoint UUID range by the existing apply budget.
    for chunk in keys.chunks(TRANSACTION_ROW_BUDGET / (CUSTOM_KEYWORDS.len() + 1)) {
        for sql in [
            "DELETE FROM execution_visibility_attr_cell WHERE namespace_id = $1 AND run_key BETWEEN $2 AND $3",
            "DELETE FROM execution_visibility_current WHERE namespace_id = $1 AND archetype_id = 0 AND run_key BETWEEN $2 AND $3",
        ] {
            sqlx::query(sql)
                .bind(live.namespace_id.0)
                .bind(chunk[0])
                .bind(chunk[chunk.len() - 1])
                .execute(&live.pool)
                .await?;
        }
    }
    live.finish().await?;
    result
}

async fn measure(live: &Live, keys: &[Uuid]) -> Result<()> {
    let register = |name: &str| {
        live.visibility
            .register_attr(live.namespace_id, name.into(), SearchAttrType::Keyword)
    };
    let division = register(NAMESPACE_DIVISION).await?;
    seed(live, keys).await?;
    for (name, value) in CUSTOM_KEYWORDS {
        seed_keyword(live, keys, register(name).await?, value).await?;
    }
    measure_shape(live, keys, &[]).await?;

    // Reuse the same runs, versions and rollup. One in every hundred sorted
    // run IDs puts a divided run on the first page as well as later pages.
    let divided: Vec<_> = keys.iter().step_by(100).copied().collect();
    seed_keyword(live, &divided, division, |_| "d".into()).await?;
    measure_shape(live, keys, &divided).await
}

async fn seed(live: &Live, keys: &[Uuid]) -> Result<()> {
    let ns = live.namespace_id;
    let mut stripes = BTreeMap::new();
    for chunk in keys.chunks(ROWS_PER_STATEMENT) {
        let mut rows = QueryBuilder::<Postgres>::new(
            "INSERT INTO execution_visibility_current (namespace_id, archetype_id, run_key, business_id,
             run_id, authority_epoch, source_transition_seq, status_keyword, lifecycle_state,
             start_time, update_time, task_queue) ");
        rows.push_values(chunk, |mut row, &key| {
            *stripes.entry(stripe_for(RunKey(key))).or_insert(0i64) += 1;
            row.push_bind(ns.0)
                .push("0")
                .push_bind(key)
                .push_bind(key.to_string())
                .push_bind(key)
                .push("0")
                .push("1")
                .push("'Running'")
                .push("0")
                .push_bind(OffsetDateTime::UNIX_EPOCH)
                .push_bind(OffsetDateTime::UNIX_EPOCH)
                .push("'q'");
        });
        rows.build().execute(&live.pool).await?;
    }
    let deltas = stripes
        .into_iter()
        .map(|(stripe, delta)| RollupDelta {
            namespace_id: ns,
            archetype_id: ArchetypeId::WORKFLOW,
            dimension: RollupDimension::ExecutionStatus,
            value: "Running".into(),
            stripe,
            delta,
        })
        .collect::<Vec<_>>();
    live.visibility.accumulate_rollup(&deltas).await
}

async fn seed_keyword(
    live: &Live,
    keys: &[Uuid],
    attr: AttrId,
    value: fn(Uuid) -> String,
) -> Result<()> {
    let attr = i64::try_from(attr.0)?;
    for chunk in keys.chunks(ROWS_PER_STATEMENT) {
        let mut cells = QueryBuilder::<Postgres>::new(
            "INSERT INTO execution_visibility_attr_cell (namespace_id, run_key, authority_epoch,
             source_transition_seq, attr_id, attr_type, value_discriminator, keyword_value) ",
        );
        cells.push_values(chunk, |mut row, &key| {
            let keyword = value(key);
            row.push_bind(live.namespace_id.0)
                .push_bind(key)
                .push("0")
                .push("1")
                .push_bind(attr)
                .push_bind(SearchAttrType::Keyword.to_db_smallint())
                .push_bind(keyword.clone())
                .push_bind(keyword);
        });
        cells.build().execute(&live.pool).await?;
    }
    Ok(())
}

fn explain(namespace_id: NamespaceId, sql: &str) -> Query<'static, Postgres, PgArguments> {
    // SQL safety: EXPLAIN only prefixes statements built by the production
    // visibility compiler. The namespace and all other request values stay bound.
    sqlx::query(AssertSqlSafe(format!("EXPLAIN {sql}"))).bind(namespace_id.0)
}

#[allow(
    clippy::print_stdout,
    reason = "The ignored DSQL probe reports its query plans and timings to the invoking operator."
)]
async fn measure_shape(live: &Live, keys: &[Uuid], divided: &[Uuid]) -> Result<()> {
    let ns = live.namespace_id;
    let store = &live.visibility;
    let page = PageBounds {
        limit: 100,
        after: None,
    };
    let cells: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM execution_visibility_attr_cell WHERE namespace_id = $1",
    )
    .bind(ns.0)
    .fetch_one(&live.pool)
    .await?;
    let divisions = divided.len();
    ensure!(cells == i64::try_from(keys.len() * CUSTOM_KEYWORDS.len() + divisions)?);
    println!(
        "{RUNS} open runs, {cells} keyword cells, {divisions} divided runs, page size {}",
        page.limit
    );
    let mut filter = compile_query(None, ns, store, QuerySurface::Workflow)
        .await?
        .filter;
    filter.archetype = Some(ArchetypeId::WORKFLOW);
    let division = filter
        .default_division_id()
        .context("expected the implicit division filter")?;
    let baseline = CompiledFilter {
        archetype: filter.archetype,
        expr: None,
    };
    for (with, case) in [(false, &baseline), (true, &filter)] {
        let list = list_query(case, TextMatch::Ordered, SortOrder::Workflow, &page)?;
        let (count, binds) = count_sql(case, TextMatch::Ordered)?;
        let list_plan =
            bind_sql_values(explain(ns, &list.sql), &list.values).bind(i64::try_from(list.limit)?);
        let count_plan = bind_sql_values(explain(ns, &count), &binds);
        let status_sql = if case.expr.is_some() {
            default_status_sql()
        } else {
            ROLLUP_SQL.to_owned()
        };
        let mut status_plan = explain(ns, &status_sql)
            .bind(i64::from(ArchetypeId::WORKFLOW.0))
            .bind(RollupDimension::ExecutionStatus.to_db_smallint());
        if case.expr.is_some() {
            status_plan = status_plan.bind(i64::try_from(division.0)?);
        }
        for (name, plan) in [
            ("list", list_plan),
            ("count", count_plan),
            ("status", status_plan),
        ] {
            println!("EXPLAIN {name} divided_runs={divisions} condition={with}");
            let mut lookup = false;
            for row in plan.fetch_all(&live.pool).await? {
                let line: String = row.try_get(0)?;
                lookup |= line.contains(LOOKUP_INDEX);
                println!("{line}");
            }
            if with {
                println!("{name} divided_runs={divisions} plan_names_{LOOKUP_INDEX}={lookup}");
            }
        }
    }
    let mut samples = BTreeMap::<_, Vec<_>>::new();
    // Discard a warm-up pair and alternate which path runs first to balance
    // connection warmup and time-dependent cluster load.
    for round in 0..=12 {
        for with in [round % 2 == 0, round % 2 != 0] {
            let case = if with { &filter } else { &baseline };
            let times = sample_requests(live, case, &page, keys, divided).await?;
            if round > 0 {
                for (name, elapsed) in times {
                    samples.entry((name, with)).or_default().push(elapsed);
                }
            }
        }
    }
    for ((name, with), mut times) in samples {
        times.sort_unstable();
        let n = times.len();
        let median = (times[n / 2 - 1] + times[n / 2]) / 2;
        let surface = if with { "workflow" } else { "activity" };
        println!(
            "{name} divided_runs={divisions} condition={with} compiler={surface} n={n} median={median:?} min={:?} max={:?}",
            times[0],
            times[n - 1]
        );
    }
    let by_division = store
        .count_executions(
            ns,
            &baseline,
            Some(GroupByField::Custom {
                name: NAMESPACE_DIVISION.into(),
                attr_id: division,
                attr_type: SearchAttrType::Keyword,
            }),
        )
        .await?;
    let mut expected = Vec::new();
    if divisions > 0 {
        expected.push(RollupCounter {
            value: "d".into(),
            count: i64::try_from(divisions)?,
        });
    }
    expected.push(RollupCounter {
        value: String::new(),
        count: i64::try_from(keys.len() - divisions)?,
    });
    ensure!(by_division.groups == expected);
    Ok(())
}

async fn sample_requests(
    live: &Live,
    planned: &CompiledFilter,
    page: &PageBounds,
    keys: &[Uuid],
    divided: &[Uuid],
) -> Result<[(&'static str, std::time::Duration); 7]> {
    let ns = live.namespace_id;
    let store = &live.visibility;
    let with = planned.expr.is_some();
    // Both compilers avoid the registry for these queries. The activity
    // surface omits the implicit condition, giving a baseline on the same
    // workflow rows. Check both timed filters against the explained SQL.
    let surface = if with {
        QuerySurface::Workflow
    } else {
        QuerySurface::Activity(ArchetypeId(17))
    };
    let start = Instant::now();
    let mut list = compile_query(None, ns, store, surface).await?;
    let list_compile = start.elapsed();
    list.filter.archetype = Some(ArchetypeId::WORKFLOW);
    let listed = store
        .list_executions(ns, &list.filter, SortOrder::Workflow, page)
        .await?;
    let list_total = start.elapsed();

    let start = Instant::now();
    let mut count = compile_query(None, ns, store, surface).await?;
    let count_compile = start.elapsed();
    count.filter.archetype = Some(ArchetypeId::WORKFLOW);
    let total = store
        .count_executions(ns, &count.filter, count.group_by)
        .await?;
    let count_total = start.elapsed();

    let start = Instant::now();
    let mut status = compile_query(Some("GROUP BY ExecutionStatus"), ns, store, surface).await?;
    let status_compile = start.elapsed();
    status.filter.archetype = Some(ArchetypeId::WORKFLOW);
    let grouped = if status.filter.expr.is_none() {
        store
            .count_from_rollup(ns, ArchetypeId::WORKFLOW, RollupDimension::ExecutionStatus)
            .await?
    } else {
        store
            .count_executions(ns, &status.filter, status.group_by.clone())
            .await?
    };
    let status_total = start.elapsed();

    ensure!(
        [&list.filter, &count.filter, &status.filter]
            .into_iter()
            .all(|f| f == planned)
    );
    ensure!(status.group_by == Some(GroupByField::System(SystemField::ExecutionStatus)));
    let expected = keys
        .iter()
        .copied()
        .filter(|key| !with || divided.binary_search(key).is_err())
        .take(page.limit);
    ensure!(listed.rows.iter().map(|row| row.run_id.0).eq(expected));
    ensure!(listed.next_page_token.is_some());
    let runs = if with {
        keys.len() - divided.len()
    } else {
        keys.len()
    };
    ensure!(total.total_count == i64::try_from(runs)?);
    ensure!(grouped.groups.len() == 1 && grouped.total_count == total.total_count);

    // Each total spans a fresh compile and its own statement. The first
    // interval of the list sample isolates compilation of the empty query.
    Ok([
        ("compile empty query", list_compile),
        ("list compile+statement", list_total),
        ("count compile+statement", count_total),
        ("status compile+statement", status_total),
        ("list statement", list_total - list_compile),
        ("count statement", count_total - count_compile),
        ("status statement", status_total - status_compile),
    ])
}
