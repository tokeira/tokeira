//! Exercise the public query service against a reference partition of projected
//! runs. A foreign archetype shares the namespace in every case.

use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet},
};

use super::*;
use crate::seed_predefined_search_attributes;

const NS: NamespaceId = NamespaceId(Uuid::from_u128(42));
pub(crate) const ACTIVITY: ArchetypeId = ArchetypeId(356_119_067);
const DIVISION: &str = "TemporalNamespaceDivision";
const LOW: &str = "TemporalLowCardinalityKeyword02";
// API short names in enum order (proto/upstream/temporal/api/enums/v1/workflow.proto:72-83).
const STATUSES: &[(ExecutionStatus, &str)] = &[
    (ExecutionStatus::Running, "Running"),
    (ExecutionStatus::Completed, "Completed"),
    (ExecutionStatus::Failed, "Failed"),
    (ExecutionStatus::Cancelled, "Canceled"),
    (ExecutionStatus::Terminated, "Terminated"),
    (ExecutionStatus::ContinuedAsNew, "ContinuedAsNew"),
    (ExecutionStatus::TimedOut, "TimedOut"),
    (ExecutionStatus::Paused, "Paused"),
];

#[derive(Debug, Clone)]
struct Run {
    status: usize,
    division: Option<&'static str>,
    keyword: &'static str,
}

fn runs() -> impl Strategy<Value = Vec<Run>> {
    prop::collection::vec(
        (
            0..STATUSES.len(),
            prop::sample::select(vec![None, None, Some(""), Some("d"), Some("Z"), Some("é")]),
            prop::sample::select(vec!["a", "Z", "é", ""]),
        )
            .prop_map(|(status, division, keyword)| Run {
                status,
                division,
                keyword,
            }),
        0..25,
    )
}

type Service = VisibilityQueryService<InMemoryVisibilityStore>;

async fn service(rows: &[Run]) -> Service {
    let store = InMemoryVisibilityStore::default();
    seed_predefined_search_attributes(&store, NS).await.unwrap();
    store
        .register_attr(NS, LOW.into(), SearchAttrType::Keyword)
        .await
        .unwrap();
    let sink = VisibilitySink::new(store.clone());
    let mut activity = projection_record(NS, RunKey(Uuid::from_u128(100)), "activity", "q", None);
    activity.context.search_attributes = SearchAttributes::default();
    activity.context.archetype_id = ACTIVITY;
    sink.apply(&activity, 0).await.unwrap();
    for (i, run) in rows.iter().enumerate() {
        let status = STATUSES[run.status].0;
        let mut image = projection_record(
            NS,
            RunKey(Uuid::from_u128(i as u128 + 1)),
            &format!("wf-{i}"),
            "q",
            (!status.is_open()).then_some(OffsetDateTime::UNIX_EPOCH),
        );
        image.context.start_time = OffsetDateTime::UNIX_EPOCH;
        image.context.run_id = RunId(Uuid::from_u128(200 + (i as u128 ^ 1)));
        image.context.execution_status = status;
        image.context.status_keyword = format!("{status:?}");
        let attrs = &mut image.context.search_attributes.0;
        attrs.clear();
        attrs.insert(LOW.into(), SearchAttrValue::Keyword(run.keyword.into()));
        if let Some(name) = run.division {
            attrs.insert(DIVISION.into(), SearchAttrValue::Keyword(name.into()));
        }
        sink.apply(&image, 0).await.unwrap();
    }
    VisibilityQueryService::new(store)
}

fn list(query: &str) -> ListWorkflowExecutionsRequest {
    ListWorkflowExecutionsRequest {
        namespace: NS.0.to_string(),
        query: Some(query.into()),
        page_size: 100,
        next_page_token: None,
    }
}

fn count(query: &str) -> CountWorkflowExecutionsRequest {
    CountWorkflowExecutionsRequest {
        namespace: NS.0.to_string(),
        query: Some(query.into()),
    }
}

fn block_on<F: std::future::Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(future)
}

async fn check_pages(svc: &Service, activity: bool, expected: &[RunId], size: usize) {
    let mut token = None;
    // The inclusive end requests the empty page exactly when the row count
    // is a multiple of the page size. Bound reads by the oracle, not the cursor.
    for offset in (0..=expected.len()).step_by(size) {
        let (ids, next): (Vec<_>, _) = if activity {
            let page = svc
                .list_activities(
                    ACTIVITY,
                    ListActivityExecutionsRequest {
                        namespace: NS.0.to_string(),
                        query: Some("TaskQueue = 'q'".into()),
                        page_size: size,
                        next_page_token: token,
                    },
                )
                .await
                .unwrap();
            (
                page.executions.into_iter().map(|e| e.run_id).collect(),
                page.next_page_token,
            )
        } else {
            let page = svc
                .list_workflows(ListWorkflowExecutionsRequest {
                    page_size: size,
                    next_page_token: token,
                    ..list("TaskQueue = 'q'")
                })
                .await
                .unwrap();
            (
                page.executions.into_iter().map(|e| e.run_id).collect(),
                page.next_page_token,
            )
        };
        assert_eq!(ids, &expected[offset..(offset + size).min(expected.len())]);
        assert_eq!(next.is_some(), ids.len() == size);
        token = next;
    }
    assert!(token.is_none());
}

async fn check_all_page_sizes(rows: &[(u8, Option<u8>, bool)]) {
    let store = InMemoryVisibilityStore::default();
    seed_predefined_search_attributes(&store, NS).await.unwrap();
    let sink = VisibilitySink::new(store.clone());
    let mut workflows = Vec::new();
    let mut activities = Vec::new();
    for (i, &(start, close, matches)) in rows.iter().enumerate() {
        for archetype in [ArchetypeId::WORKFLOW, ACTIVITY] {
            let key = 2 * i as u128 + u128::from(archetype == ACTIVITY);
            let run_id = RunId(Uuid::from_u128(key ^ 2));
            let mut image = projection_record(
                NS,
                RunKey(Uuid::from_u128(key)),
                &format!("id-{i}"),
                if matches { "q" } else { "other" },
                close.map(|t| OffsetDateTime::from_unix_timestamp(10 + i64::from(t)).unwrap()),
            );
            image.context.start_time =
                OffsetDateTime::from_unix_timestamp(i64::from(start)).unwrap();
            image.context.run_id = run_id;
            image.context.archetype_id = archetype;
            image.context.search_attributes = SearchAttributes::default();
            sink.apply(&image, 0).await.unwrap();
            if matches {
                if archetype == ACTIVITY {
                    activities.push((Reverse((close, start, key)), run_id));
                } else {
                    workflows.push((
                        (close.is_some(), Reverse(close), Reverse(start), run_id.0),
                        run_id,
                    ));
                }
            }
        }
    }
    workflows.sort_by_key(|(order, _)| *order);
    activities.sort_by_key(|(order, _)| *order);
    let workflows: Vec<_> = workflows.into_iter().map(|(_, id)| id).collect();
    let activities: Vec<_> = activities.into_iter().map(|(_, id)| id).collect();
    let svc = VisibilityQueryService::new(store);
    for size in 1..=rows.len() + 1 {
        check_pages(&svc, false, &workflows, size).await;
        check_pages(&svc, true, &activities, size).await;
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    // Feature: v132-visibility-query-converter, Property 9: pages cover the list once
    // Both endpoint orders partition into full pages and one final short or empty page.
    #[test]
    fn prop_pages_cover_the_list_once(
        rows in prop::collection::vec((0u8..4, prop::option::of(0u8..4), any::<bool>()), 0..16)
    ) {
        block_on(check_all_page_sizes(&rows));
    }

    // Feature: v132-visibility-query-converter, Property 5: the default division condition
    // Only a resolved division in the filter or grouping can admit a divided workflow.
    #[test]
    fn prop_default_division_condition(rows in runs(), case in 0..9usize, size in 1..=3usize) {
        let query = [
            "", "  ", "GROUP BY ExecutionStatus", "WorkflowId = 'wf-1' OR WorkflowType = 'Workflow'",
            "TemporalNamespaceDivision IS NULL OR NamespaceDivision IS NOT NULL",
            "NamespaceDivision = 'd'", "GROUP BY TemporalNamespaceDivision",
            "ExecutionStatus = 1 GROUP BY `NamespaceDivision`",
            "WorkflowId != 'TemporalNamespaceDivision'",
        ][case];
        let mut counts = [0i64; STATUSES.len()];
        let mut expected = BTreeSet::new();
        for (i, row) in rows.iter().enumerate() {
            let matches = match case {
                4 | 6 => true,
                5 => row.division == Some("d"),
                7 => row.status == 0,
                _ => row.division.is_none(),
            };
            if matches {
                expected.insert(format!("wf-{i}"));
                counts[row.status] += 1;
            }
        }
        let expected_statuses: Vec<_> = STATUSES.iter().zip(counts)
            .filter(|(_, n)| *n > 0)
            .map(|((_, name), count)| GroupCount { value: (*name).into(), count }).collect();
        let (listed, counted, by_status) = block_on(async {
            let svc = service(&rows).await;
            let mut req = list(query);
            req.page_size = size;
            let mut ids = Vec::new();
            loop {
                let page = svc.list_workflows(req.clone()).await.unwrap();
                assert_eq!(page.next_page_token.is_some(), page.executions.len() == size);
                ids.extend(page.executions.into_iter().map(|e| e.workflow_id));
                assert!(ids.len() <= expected.len());
                req.next_page_token = page.next_page_token;
                if req.next_page_token.is_none() {
                    break;
                }
            }
            // Replacing a division grouping with a status grouping requires
            // naming the division in WHERE to keep the same matching rows.
            let predicate = match case {
                2 => "",
                6 => "NamespaceDivision IS NULL OR NamespaceDivision IS NOT NULL",
                7 => "ExecutionStatus = 1 AND (NamespaceDivision IS NULL OR NamespaceDivision IS NOT NULL)",
                _ => query,
            };
            let statuses = format!("{predicate} GROUP BY ExecutionStatus");
            (ids, svc.count_workflows(count(query)).await.unwrap(),
                svc.count_workflows(count(&statuses)).await.unwrap())
        });
        prop_assert_eq!(counted.total_count, expected.len() as i64);
        prop_assert_eq!(by_status.groups, expected_statuses);
        prop_assert_eq!(listed.len(), expected.len());
        prop_assert_eq!(listed.into_iter().collect::<BTreeSet<_>>(), expected);
    }

    // Feature: v132-visibility-query-converter, Property 6: grouped counts
    // Each matching row contributes to exactly one ordered bucket, including the default division.
    #[test]
    fn prop_grouped_counts(rows in runs(), field in 0..3usize, predicate in 0..3usize,
        rejected in prop::sample::select(vec!["WorkflowId", "TemporalWorkflowType", "TaskQueue", "ScheduleId", "StartTime"]),
        multiple in any::<bool>()) {
        let by = ["ExecutionStatus", DIVISION, LOW][field];
        let condition = ["", "WorkflowType = 'Workflow' ", "NamespaceDivision IS NOT NULL "][predicate];
        let query = format!("{condition}GROUP BY {by}");
        let bad = if multiple {format!("GROUP BY Bogus, {rejected}")} else {format!("GROUP BY {rejected}")};
        let (actual, error) = block_on(async {
            let svc = service(&rows).await;
            (svc.count_workflows(count(&query)).await.unwrap(), svc.count_workflows(count(&bad)).await.unwrap_err())
        });
        let mut buckets = BTreeMap::new();
        for row in &rows {
            if predicate == 2 && row.division.is_none() || predicate != 2 && field != 1 && row.division.is_some() {
                continue;
            }
            let (rank, value) = match field {
                0 => (row.status, Some(STATUSES[row.status].1)),
                1 => (usize::from(row.division.is_none()), row.division),
                _ => (0, Some(row.keyword)),
            };
            *buckets.entry((rank, value)).or_insert(0i64) += 1;
        }
        let expected: Vec<_> = buckets.into_iter().map(|((_, value), count)| GroupCount { value: value.unwrap_or_default().into(), count }).collect();
        prop_assert_eq!(actual.total_count, expected.iter().map(|g| g.count).sum::<i64>());
        prop_assert_eq!(actual.groups, expected);
        let reason = if multiple {"supports only a single field".into()} else {format!("is not supported for search attribute {rejected}")};
        prop_assert_eq!(error.to_string(), format!("invalid query: operation is not supported: 'GROUP BY' clause {reason}"));
    }
}

#[tokio::test]
async fn workflow_pages_put_open_runs_first_and_break_ties_by_run_id() {
    let rows = [0, 0, 0, 1, 4, 1].map(|status| Run {
        status,
        division: None,
        keyword: "a",
    });
    let svc = service(&rows).await;
    let mut req = list("GROUP BY ExecutionStatus");
    req.page_size = 1;
    for id in ["wf-1", "wf-0", "wf-2", "wf-3", "wf-5", "wf-4"] {
        let page = svc.list_workflows(req.clone()).await.unwrap();
        assert_eq!(page.executions[0].workflow_id, id);
        assert!(page.next_page_token.is_some());
        req.next_page_token = page.next_page_token;
    }
    let end = svc.list_workflows(req).await.unwrap();
    assert!(end.executions.is_empty());
    assert_eq!(end.next_page_token, None);
    for query in [
        "GROUP BY Bogus",
        "GROUP BY TaskQueue",
        "ORDER BY StartTime DESC",
    ] {
        let error = svc.list_workflows(list(query)).await.unwrap_err();
        assert_eq!(
            error.to_string(),
            svc.count_workflows(count(query))
                .await
                .unwrap_err()
                .to_string()
        );
    }
}

#[tokio::test]
async fn default_lists_and_counts_agree_before_and_after_division_registration() {
    let (ns, svc) = build_service().await;
    let request = ListWorkflowExecutionsRequest {
        namespace: ns.0.to_string(),
        ..list("")
    };
    let total = CountWorkflowExecutionsRequest {
        namespace: ns.0.to_string(),
        query: None,
    };
    let status = CountWorkflowExecutionsRequest {
        namespace: ns.0.to_string(),
        ..count("GROUP BY ExecutionStatus")
    };
    assert!(
        svc.store
            .resolve_attr(ns, DIVISION)
            .await
            .unwrap()
            .is_none()
    );
    let before = svc.list_workflows(request.clone()).await.unwrap();
    let statuses = svc.count_workflows(status.clone()).await.unwrap();
    assert_eq!(before.executions.len(), 2);
    assert_eq!(
        svc.count_workflows(total.clone())
            .await
            .unwrap()
            .total_count,
        2
    );
    assert_eq!(statuses.total_count, 2);
    assert_eq!(
        statuses.groups,
        [
            GroupCount {
                value: "Running".into(),
                count: 1
            },
            GroupCount {
                value: "Completed".into(),
                count: 1
            },
        ]
    );

    let id = svc
        .store
        .register_attr(ns, DIVISION.into(), SearchAttrType::Keyword)
        .await
        .unwrap();
    assert_eq!(id, svc.store.division_attr_id(ns));
    let sink = VisibilitySink::new(svc.store.clone());
    let mut divided = projection_record(ns, RunKey(Uuid::from_u128(3)), "wf-c", "q", None);
    divided
        .context
        .search_attributes
        .0
        .insert(DIVISION.into(), SearchAttrValue::Keyword("d".into()));
    sink.apply(&divided, 0).await.unwrap();
    assert_eq!(svc.list_workflows(request).await.unwrap(), before);
    assert_eq!(svc.count_workflows(total).await.unwrap().total_count, 2);
    assert_eq!(svc.count_workflows(status).await.unwrap(), statuses);
    let named = svc
        .count_workflows(CountWorkflowExecutionsRequest {
            namespace: ns.0.to_string(),
            ..count("TemporalNamespaceDivision = 'd'")
        })
        .await
        .unwrap();
    assert_eq!(named.total_count, 1);
}

#[tokio::test]
async fn status_counts_subtract_divided_runs_and_use_api_names() {
    let rows =
        [(3, None), (3, Some("d")), (0, Some("")), (4, Some(""))].map(|(status, division)| Run {
            status,
            division,
            keyword: "a",
        });
    let svc = service(&rows).await;
    for query in [
        "GROUP BY ExecutionStatus",
        "ExecutionStatus = 'Canceled' GROUP BY ExecutionStatus",
        "ExecutionStatus = 4 GROUP BY ExecutionStatus",
    ] {
        let result = svc.count_workflows(count(query)).await.unwrap();
        assert_eq!(result.total_count, 1);
        assert_eq!(
            result.groups,
            [GroupCount {
                value: "Canceled".into(),
                count: 1
            }]
        );
    }
    let result = svc
        .count_workflows(count("GROUP BY TemporalNamespaceDivision"))
        .await
        .unwrap();
    assert_eq!(
        result.groups,
        [
            GroupCount {
                value: String::new(),
                count: 2
            },
            GroupCount {
                value: "d".into(),
                count: 1
            },
            GroupCount {
                value: String::new(),
                count: 1
            },
        ]
    );
}

#[tokio::test]
async fn activity_division_is_the_decimal_archetype_keyword() {
    let svc = service(&[Run {
        status: 0,
        division: Some("3332429922"),
        keyword: "x",
    }])
    .await;
    let by_status = svc
        .count_activities(
            ACTIVITY,
            CountActivityExecutionsRequest {
                namespace: NS.0.to_string(),
                query: Some("GROUP BY ExecutionStatus".into()),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        by_status.groups,
        [GroupCount {
            value: "Running".into(),
            count: 1
        }]
    );
    check_activity_division(&svc, NS).await;
}

pub(crate) async fn check_activity_division(svc: &dyn VisibilityApi, namespace: NamespaceId) {
    // farm.Fingerprint32("activity.activity") from go-farm 3414d57e47da
    // (chasm/lib/activity/library.go:27-35 and chasm/registrable_component.go:205-207 @ v1.32.0).
    for (predicate, expected) in [
        ("TemporalNamespaceDivision = '3332429922'", 1),
        ("TemporalNamespaceDivision = '356119067'", 0),
        ("", 1),
        ("NamespaceDivision IS NULL", 0),
        ("NamespaceDivision IN ('03332429922', 'activity')", 0),
        ("NamespaceDivision IN ('3332429922', 'other')", 1),
        ("NamespaceDivision != '356119067'", 1),
        ("NamespaceDivision != '3332429922'", 0),
        ("NamespaceDivision NOT IN ('356119067', '3332429922')", 0),
        ("NamespaceDivision NOT IN ('356119067', 'other')", 1),
        ("NamespaceDivision STARTS_WITH '333'", 1),
        ("NamespaceDivision NOT STARTS_WITH '356'", 1),
        ("NamespaceDivision < '34'", 1),
        ("TemporalNamespaceDivision BETWEEN '33' AND '34'", 1),
        ("TemporalNamespaceDivision BETWEEN '35' AND '36'", 0),
    ] {
        let query = format!("{predicate} GROUP BY TemporalNamespaceDivision");
        let response = svc
            .count_activities(
                ACTIVITY,
                CountActivityExecutionsRequest {
                    namespace: namespace.0.to_string(),
                    query: Some(query),
                },
            )
            .await
            .unwrap();
        let plain = svc
            .count_activities(
                ACTIVITY,
                CountActivityExecutionsRequest {
                    namespace: namespace.0.to_string(),
                    query: Some(predicate.into()),
                },
            )
            .await
            .unwrap();
        assert_eq!(plain.total_count, expected, "{predicate}");
        let listed = svc
            .list_activities(
                ACTIVITY,
                ListActivityExecutionsRequest {
                    namespace: namespace.0.to_string(),
                    query: Some(predicate.into()),
                    page_size: 10,
                    next_page_token: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(listed.executions.len() as i64, expected, "{predicate}");
        assert_eq!(response.total_count, expected, "{predicate}");
        if expected == 1 {
            assert_eq!(
                listed.executions[0].search_attributes.0.get(DIVISION),
                Some(&SearchAttrValue::Keyword("3332429922".into()))
            );
            assert_eq!(
                response.groups,
                [GroupCount {
                    value: "3332429922".into(),
                    count: 1
                }]
            );
        } else {
            assert!(response.groups.is_empty());
        }
    }
}

#[tokio::test]
async fn scalar_tuples_fail_at_sql_execution_with_the_operation_name() {
    let service = service(&[]).await;
    for (query, comparison) in [
        ("WorkflowId = ('x','y')", "character varying ="),
        (
            r"WorkflowId = ('x','y') AND WorkflowId = 'a\0'",
            "character varying =",
        ),
        ("WorkflowId IN ('x',('y','z'))", "character varying ="),
        ("HistoryLength > (1,2)", "bigint >"),
        ("HistoryLength BETWEEN (1,2) AND 3", "bigint >="),
        ("HistoryLength NOT BETWEEN 1 AND (2,3)", "bigint >"),
        ("ExecutionStatus = ('Running','Completed')", "integer ="),
        ("HistoryLength = (1,2) GROUP BY ExecutionStatus", "bigint ="),
    ] {
        let message =
            format!("ERROR: operator does not exist: {comparison} record (SQLSTATE 42883)");
        let list_error = service.list_workflows(list(query)).await.unwrap_err();
        assert!(list_error.is::<VisibilityQueryFailed>());
        assert_eq!(
            list_error.to_string(),
            format!("ListWorkflowExecutions operation failed.: {message}")
        );
        let count_error = service.count_workflows(count(query)).await.unwrap_err();
        assert!(count_error.is::<VisibilityQueryFailed>());
        let op = if query.contains("GROUP BY") {
            "CountExecutions"
        } else {
            "CountWorkflowExecutions"
        };
        assert_eq!(
            count_error.to_string(),
            format!("{op} operation failed.: {message}")
        );
    }
}

#[tokio::test]
async fn activity_tuple_failure_names_the_underlying_visibility_operation() {
    let service = service(&[]).await;
    let query = "ActivityId = ('x','y')";
    let err = service
        .list_activities(
            ACTIVITY,
            ListActivityExecutionsRequest {
                namespace: NS.0.to_string(),
                query: Some(query.into()),
                page_size: 10,
                next_page_token: None,
            },
        )
        .await
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "ListWorkflowExecutions operation failed.: ERROR: operator does not exist: character varying = record (SQLSTATE 42883)"
    );
    let err = service
        .count_activities(
            ACTIVITY,
            CountActivityExecutionsRequest {
                namespace: NS.0.to_string(),
                query: Some(query.into()),
            },
        )
        .await
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "CountChasmExecutions operation failed. Query failed: ERROR: operator does not exist: character varying = record (SQLSTATE 42883)"
    );
}

#[tokio::test]
async fn lists_convert_before_decoding_then_execute() {
    let service = service(&[]).await;
    for (query, invalid) in [
        (r"WorkflowId = 'a\0b'", false),
        (r"WorkflowId = 'a\0b' AND Bad = 1", true),
        ("WorkflowId = ('x','y')", false),
        ("WorkflowId = ('x','y') AND Bad = 1", true),
    ] {
        let mut workflow = list(query);
        workflow.next_page_token = Some("garbage".into());
        let activity = ListActivityExecutionsRequest {
            namespace: NS.0.to_string(),
            page_size: 10,
            query: Some(query.into()),
            next_page_token: Some("garbage".into()),
        };
        for error in [
            service.list_workflows(workflow).await.unwrap_err(),
            service
                .list_activities(ACTIVITY, activity)
                .await
                .unwrap_err(),
        ] {
            if invalid {
                assert!(error.is::<InvalidVisibilityQuery>(), "{error}");
            } else {
                assert!(error.is::<crate::InvalidVisibilityPageToken>(), "{error}");
            }
        }
    }
}

#[tokio::test]
async fn keyword_nul_is_valid_for_lists_and_counts() {
    let service = service(&[]).await;
    service
        .store
        .register_attr(NS, "Tags".into(), SearchAttrType::KeywordList)
        .await
        .unwrap();
    for query in [
        "WorkflowId = 'a\0b'",
        r"WorkflowId STARTS_WITH 'a\0b'",
        r"WorkflowId BETWEEN 'a' AND 'b\0'",
        r"WorkflowId NOT IN ('x','y\0z')",
        r"Tags = 'a\0b'",
        "Tags IN ('a','b\0')",
        r"Tags IN (('x','y\0')) GROUP BY ExecutionStatus",
    ] {
        service.list_workflows(list(query)).await.unwrap();
        service.count_workflows(count(query)).await.unwrap();
    }
    service
        .count_workflows(count(r"Tags = 'a\\0b'"))
        .await
        .unwrap();
}
