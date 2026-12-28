//! Workflow and standalone activity reads preserve the distinction between
//! registry errors, admission failures and errors executing the SQL.

use super::{standalone::visibility_service as service, *};
use tokeira_projection::{
    AttrDescriptor, AttrId, CompiledFilter, CountResult, ExecutionRow, FilterExpr, GroupByField,
    InMemoryVisibilityStore, ListResult, PageBounds, RollupDelta, RollupDimension, SearchAttrType,
    SortOrder, VisibilityQueryService, VisibilityStore,
};
use tokeira_storage::{PersistenceCapacityExhausted, ProjectionRecord};
use tokeira_types::{ArchetypeId, NamespaceId, RunKey, SearchAttrValue};
use tonic::Code;

#[derive(Clone, Copy)]
enum FailingStore {
    Offline,
    AtCapacity,
    Deadline,
}

impl FailingStore {
    fn service(self) -> WorkflowServiceGrpc {
        service(Arc::new(VisibilityQueryService::new(self)))
    }

    fn failure(self, message: &'static str) -> anyhow::Error {
        match self {
            Self::Offline => anyhow::anyhow!(message),
            Self::AtCapacity => anyhow::anyhow!(message).context(PersistenceCapacityExhausted),
            Self::Deadline => Status::deadline_exceeded(message).into(),
        }
    }
}

#[async_trait]
impl VisibilityStore for FailingStore {
    async fn list_executions(
        &self,
        _: NamespaceId,
        _: &CompiledFilter,
        _: SortOrder,
        _: &PageBounds,
    ) -> Result<ListResult> {
        Err(self.failure("database offline"))
    }

    async fn count_executions(
        &self,
        _: NamespaceId,
        filter: &CompiledFilter,
        group: Option<GroupByField>,
    ) -> Result<CountResult> {
        // Workflow status rollups subtract divided runs in the same
        // snapshot. The implicit division predicate reaches the store.
        if group.is_some() && matches!(filter.expr, Some(FilterExpr::IsNull { .. })) {
            return Err(self.failure("rollup offline"));
        }
        Err(self.failure("database offline"))
    }

    async fn count_from_rollup(
        &self,
        _: NamespaceId,
        _: ArchetypeId,
        _: RollupDimension,
    ) -> Result<CountResult> {
        Err(self.failure("rollup offline"))
    }

    async fn resolve_attr(&self, _: NamespaceId, name: &str) -> Result<Option<AttrDescriptor>> {
        if name == "ExecutionStatus" {
            return Ok(None);
        }
        Err(self.failure("registry offline"))
    }

    fn division_attr_id(&self, _: NamespaceId) -> AttrId {
        AttrId(1)
    }
    async fn register_attr(&self, _: NamespaceId, _: String, _: SearchAttrType) -> Result<AttrId> {
        unreachable!()
    }
    async fn registered_attrs(&self, _: NamespaceId) -> Result<Vec<(String, SearchAttrType)>> {
        Err(self.failure("registry offline"))
    }
    async fn unregister_attrs(&self, _: NamespaceId, _: &[String]) -> Result<()> {
        unreachable!()
    }
    async fn get_row(&self, _: RunKey) -> Option<ExecutionRow> {
        unreachable!()
    }
    async fn upsert_execution(&self, _: &ExecutionRow) -> Result<()> {
        unreachable!()
    }
    async fn apply_deletion(&self, _: &ProjectionRecord) -> Result<()> {
        unreachable!()
    }
    async fn upsert_search_attr_index(
        &self,
        _: RunKey,
        _: NamespaceId,
        _: AttrId,
        _: SearchAttrType,
        _: &SearchAttrValue,
    ) -> Result<()> {
        unreachable!()
    }
    async fn remove_search_attr_index(
        &self,
        _: RunKey,
        _: NamespaceId,
        _: AttrId,
        _: SearchAttrType,
    ) -> Result<()> {
        unreachable!()
    }
    async fn accumulate_rollup(&self, _: &[RollupDelta]) -> Result<()> {
        unreachable!()
    }
}

async fn activity_errors(service: &WorkflowServiceGrpc, query: &str) -> [Status; 2] {
    let list = service
        .list_activity_executions(Request::new(
            workflowservice::ListActivityExecutionsRequest {
                namespace: "default".into(),
                page_size: 10,
                query: query.into(),
                ..Default::default()
            },
        ))
        .await
        .unwrap_err();
    let count = service
        .count_activity_executions(Request::new(
            workflowservice::CountActivityExecutionsRequest {
                namespace: "default".into(),
                query: query.into(),
            },
        ))
        .await
        .unwrap_err();
    [list, count]
}

#[tokio::test]
async fn activity_visibility_reads_use_the_sql_operation_prefix() {
    let [list, count] = activity_errors(&FailingStore::Offline.service(), "").await;
    assert_eq!(list.code(), Code::Unavailable);
    assert_eq!(
        list.message(),
        "ListWorkflowExecutions operation failed.: database offline"
    );
    assert_eq!(count.code(), Code::Unavailable);
    assert_eq!(
        count.message(),
        "CountChasmExecutions operation failed. Query failed: database offline"
    );
}

#[tokio::test]
async fn grouped_counts_preserve_typed_errors_on_both_store_paths() {
    for (query, message) in [
        ("GROUP BY ExecutionStatus", "rollup offline"),
        (
            "WorkflowId = 'a' GROUP BY ExecutionStatus",
            "database offline",
        ),
    ] {
        for (store, code) in [
            (FailingStore::Offline, Code::Unavailable),
            (FailingStore::AtCapacity, Code::ResourceExhausted),
            (FailingStore::Deadline, Code::DeadlineExceeded),
        ] {
            let service = store.service();
            let error = service
                .count_workflow_executions(Request::new(
                    workflowservice::CountWorkflowExecutionsRequest {
                        namespace: "default".into(),
                        query: query.into(),
                    },
                ))
                .await
                .unwrap_err();
            let activity = service
                .count_activity_executions(Request::new(
                    workflowservice::CountActivityExecutionsRequest {
                        namespace: "default".into(),
                        query: query.into(),
                    },
                ))
                .await
                .unwrap_err();
            for error in [error, activity] {
                assert_eq!(error.code(), code, "{query}: {error}");
                if code == Code::Unavailable {
                    assert_eq!(
                        error.message(),
                        format!("CountExecutions operation failed.: {message}")
                    );
                }
            }
        }
    }
}

#[tokio::test]
async fn visibility_reads_keep_persistence_limits_and_provider_errors() {
    for (store, query, code, message) in [
        (
            FailingStore::AtCapacity,
            "",
            Code::ResourceExhausted,
            "System Persistence Max QPS Reached.",
        ),
        (
            FailingStore::AtCapacity,
            "Custom = 1",
            Code::ResourceExhausted,
            "System Persistence Max QPS Reached.",
        ),
        (
            FailingStore::Deadline,
            "Custom = 1",
            Code::DeadlineExceeded,
            "registry offline",
        ),
        (
            FailingStore::Offline,
            "Custom = 1",
            Code::Unavailable,
            "registry offline",
        ),
    ] {
        let service = store.service();
        for error in read_errors(&service, query, &[])
            .await
            .into_iter()
            .chain(activity_errors(&service, query).await)
        {
            assert_eq!(error.code(), code, "{error}");
            assert_eq!(error.message(), message);
        }
    }
}

#[tokio::test]
async fn schedule_query_errors_preserve_parser_positions_and_clause_validation() {
    let grpc = service(Arc::new(VisibilityQueryService::new(
        InMemoryVisibilityStore::default(),
    )));
    for (predicate, refusal) in [
        (
            "ScheduleId =",
            "malformed SQL query: syntax error at position 40",
        ),
        (
            "ScheduleId IN ()",
            "malformed SQL query: syntax error at position 44",
        ),
        (
            "SchedulePaused",
            "invalid expression: incomplete expression",
        ),
        (
            "GROUP BY ScheduleId",
            "operation is not supported: 'GROUP BY' clause is not supported for search attribute ScheduleId",
        ),
        (
            "GROUP BY SchedulePaused, ScheduleId",
            "operation is not supported: 'GROUP BY' clause supports only a single field",
        ),
        (
            "ORDER BY ScheduleId",
            "malformed SQL query: syntax error at position 213 near 'order'",
        ),
        (
            "SchedulePaused = true ORDER BY ScheduleId",
            "malformed SQL query: syntax error at position 235 near 'order'",
        ),
        ("ORDER BY Missing", "invalid search attribute: Missing"),
    ] {
        assert_schedule_refusal(&grpc, predicate, refusal).await;
    }
}

#[tokio::test]
async fn schedule_keyword_list_refusals_precede_scanning_and_reservation() {
    let store = InMemoryVisibilityStore::default();
    store
        .register_attr(
            tokeira_types::DEFAULT_NAMESPACE_ID,
            "Tags".into(),
            SearchAttrType::KeywordList,
        )
        .await
        .unwrap();
    let grpc = service(Arc::new(VisibilityQueryService::new(store)));
    for (predicate, refusal) in [
        (
            "Tags > 'a' AND Missing = 1",
            "operation is not supported: operator '>' not supported for KeywordList type search attribute 'Tags'",
        ),
        (
            "WorkflowId = 'abc' OR Tags STARTS_WITH 'b'",
            "operation is not supported: operator 'STARTS_WITH' not supported for KeywordList type search attribute 'Tags'",
        ),
        (
            "Tags NOT STARTS_WITH 'b'",
            "operation is not supported: operator 'NOT STARTS_WITH' not supported for KeywordList type search attribute 'Tags'",
        ),
        (
            "BuildIds > 'a'",
            "operation is not supported: operator '>' not supported for KeywordList type search attribute 'BuildIds'",
        ),
        (
            "Tags LIKE 'b%'",
            "operation is not supported: operator 'LIKE' not supported for KeywordList type search attribute 'Tags'",
        ),
        (
            "Tags BETWEEN 1 AND 2",
            "invalid expression: cannot do range condition on search attribute 'Tags' of type KeywordList",
        ),
        (
            "Tags >= 42",
            "invalid expression: invalid value type for search attribute Tags of type KeywordList: 42 (type: int64)",
        ),
        (
            "Tags != 1.25",
            "invalid expression: invalid value type for search attribute Tags of type KeywordList: 1.25 (type: float64)",
        ),
        (
            "Tags NOT IN ('text', true, 3)",
            "invalid expression: invalid value type for search attribute Tags of type KeywordList: true (type: bool)",
        ),
        (
            "Tags = NULL",
            "invalid expression: unexpected value type *sqlparser.NullVal",
        ),
        (
            "Missing = 1 OR Tags > 'a'",
            "invalid search attribute: Missing",
        ),
    ] {
        assert_schedule_refusal(&grpc, predicate, refusal).await;
    }
}

async fn assert_schedule_refusal(grpc: &WorkflowServiceGrpc, predicate: &str, refusal: &str) {
    let list = grpc
        .list_schedules(Request::new(workflowservice::ListSchedulesRequest {
            namespace: "default".into(),
            query: predicate.into(),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    let count = grpc
        .count_schedules(Request::new(workflowservice::CountSchedulesRequest {
            namespace: "default".into(),
            query: predicate.into(),
        }))
        .await
        .unwrap_err();
    for error in [list, count] {
        assert_eq!(error.code(), Code::InvalidArgument, "{predicate}");
        assert_eq!(
            error.message(),
            format!("invalid query: {refusal}"),
            "{predicate}"
        );
    }
}

#[tokio::test]
async fn schedule_field_with_nul_is_unknown_without_a_registry_read() {
    let error = FailingStore::AtCapacity
        .service()
        .inner
        .check_schedule_query(tokeira_types::DEFAULT_NAMESPACE_ID, "`bad\0name` = 'x'")
        .await
        .unwrap_err();
    assert!(matches!(error, crate::EdgeError::BadRequest(message)
        if message == "invalid query: invalid search attribute: bad\0name"));
}

#[tokio::test]
async fn batch_list_handles_nul_and_preserves_persistence_limits_during_attribute_lookup() {
    let namespace_id = tokeira_types::DEFAULT_NAMESPACE_ID;
    let online = service(Arc::new(VisibilityQueryService::new(
        InMemoryVisibilityStore::default(),
    )));
    let (targets, _) = online
        .inner
        .list_workflows_batch_internal(namespace_id, Some(r"WorkflowId = 'a\0b'".into()), b"", 10)
        .await
        .unwrap();
    assert!(targets.is_empty());
    let error = FailingStore::AtCapacity
        .service()
        .inner
        .list_workflows_batch_internal(namespace_id, Some("Custom = 1".into()), b"", 10)
        .await
        .unwrap_err();
    assert!(matches!(error, crate::EdgeError::PersistenceLimitExceeded));
}

async fn read_errors(service: &WorkflowServiceGrpc, query: &str, token: &[u8]) -> [Status; 3] {
    let list = service
        .list_workflow_executions(Request::new(
            workflowservice::ListWorkflowExecutionsRequest {
                namespace: "default".into(),
                page_size: 10,
                next_page_token: token.into(),
                query: query.into(),
            },
        ))
        .await
        .unwrap_err();
    let scan = service
        .scan_workflow_executions(Request::new(
            workflowservice::ScanWorkflowExecutionsRequest {
                namespace: "default".into(),
                page_size: 10,
                next_page_token: token.into(),
                query: query.into(),
            },
        ))
        .await
        .unwrap_err();
    let count = service
        .count_workflow_executions(Request::new(
            workflowservice::CountWorkflowExecutionsRequest {
                namespace: "default".into(),
                query: query.into(),
            },
        ))
        .await
        .unwrap_err();
    [list, scan, count]
}

#[tokio::test]
async fn visibility_reads_report_database_failures_as_unavailable() {
    let offline = FailingStore::Offline.service();
    for query in ["", r"WorkflowId = 'a\0b'"] {
        for (index, error) in read_errors(&offline, query, &[]).await.iter().enumerate() {
            let op = if index == 2 { "Count" } else { "List" };
            assert_eq!(error.code(), Code::Unavailable, "{error}");
            assert_eq!(
                error.message(),
                format!("{op}WorkflowExecutions operation failed.: database offline")
            );
        }
    }
}

#[tokio::test]
async fn visibility_reads_preserve_query_and_cursor_refusals() {
    let service = service(Arc::new(VisibilityQueryService::new(
        InMemoryVisibilityStore::default(),
    )));
    for error in read_errors(&service, "WorkflowId =", &[]).await {
        assert_eq!(error.code(), Code::InvalidArgument);
        assert!(error.message().starts_with("invalid query: "));
    }
    let [list, scan, count] = read_errors(&service, "WorkflowId = ('x','y')", b"garbage").await;
    for error in [list, scan] {
        assert_eq!(error.code(), Code::InvalidArgument);
    }
    assert_eq!(count.code(), Code::Unavailable);
}

// The order is the namespace, the page size, the cluster's archival state. The
// query, the token and the store are never looked at
// (service/frontend/workflow_handler.go:2768-2784 @ v1.32.0).
#[tokio::test]
async fn archived_listing_is_refused_without_reading_the_store() {
    const TOO_BIG: &str = "PageSize is larger than allowed 10000.";
    const NO_ARCHIVAL: &str = "Cluster is not configured for visibility archival.";
    let service = FailingStore::Offline.service();
    for (namespace, page_size, code, message) in [
        ("default", -1, Code::InvalidArgument, NO_ARCHIVAL),
        ("default", 0, Code::InvalidArgument, NO_ARCHIVAL),
        ("default", 10_000, Code::InvalidArgument, NO_ARCHIVAL),
        ("default", 10_001, Code::InvalidArgument, TOO_BIG),
        ("default", i32::MAX, Code::InvalidArgument, TOO_BIG),
        ("", 10_001, Code::InvalidArgument, "Namespace is empty."),
        (
            "unknown",
            10_001,
            Code::NotFound,
            "Namespace unknown is not found.",
        ),
    ] {
        for (query, token) in [("", &b""[..]), ("WorkflowId =", b"garbage")] {
            let error = service
                .list_archived_workflow_executions(Request::new(
                    workflowservice::ListArchivedWorkflowExecutionsRequest {
                        namespace: namespace.into(),
                        page_size,
                        next_page_token: token.into(),
                        query: query.into(),
                    },
                ))
                .await
                .unwrap_err();
            assert_eq!(
                (error.code(), error.message()),
                (code, message),
                "namespace={namespace:?} page_size={page_size} query={query:?}"
            );
        }
    }
}
