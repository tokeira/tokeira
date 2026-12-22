//! Read-side query service for the visibility projection.
//!
//! Implements the [`VisibilityApi`] trait that the edge layer depends on,
//! translating `ListWorkflowExecutions` and `CountWorkflowExecutions`
//! requests into store queries. Filter compilation, pagination token
//! encoding, and namespace resolution happen here so that the store
//! implementations stay purely mechanical.

use std::collections::HashMap;

use crate::visibility_api::{
    ActivityExecutionSummary, CountActivityExecutionsRequest, CountActivityExecutionsResponse,
    CountWorkflowExecutionsRequest, CountWorkflowExecutionsResponse, GroupCount,
    ListActivityExecutionsRequest, ListActivityExecutionsResponse, ListWorkflowExecutionsRequest,
    ListWorkflowExecutionsResponse, SearchAttributeLookup, VisibilityApi, WorkflowExecutionSummary,
};
use anyhow::Result;
use async_trait::async_trait;
use tokeira_types::{ArchetypeId, NamespaceId};
use uuid::Uuid;

use crate::{
    filter::{CompiledQuery, QueryRefusal, QuerySurface, SqlFailure, compile_query},
    store::VisibilityStore,
    types::{
        CountResult, GroupByField, PageBounds, PageToken, RollupDimension, SearchAttrType,
        SortOrder, SystemField,
    },
};

/// A caller-supplied visibility expression that cannot be parsed, typed, or
/// resolved against the namespace search-attribute registry. It displays as the
/// whole `INVALID_ARGUMENT` message `1.32.0` sends, `invalid query: ` followed by the
/// converter's text (`ConverterError.ToInvalidArgument`,
/// `common/persistence/visibility/store/query/errors.go:34-36 @ v1.32.0`); the field
/// holds the converter's text alone.
#[derive(Debug, thiserror::Error)]
#[error("invalid query: {0}")]
pub struct InvalidVisibilityQuery(pub String);

/// A visibility query accepted by the converter but rejected by SQL.
/// The edge forwards this message unchanged with UNAVAILABLE, as in
/// common/persistence/visibility/store/sql/visibility_store.go:97-102 @ v1.32.0.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct VisibilityQueryFailed(pub String);

/// The SQL store chooses a different error prefix for a list and a count.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Operation {
    List,
    Count,
}

/// Conversion and execution can fail independently. List operations must
/// decode their cursor between the two even when the SQL failure is known
/// in advance (common/persistence/visibility/store/sql/visibility_store.go:383-423 @ v1.32.0).
pub(crate) type PreparedQuery = Result<CompiledQuery, VisibilityQueryFailed>;

/// Only conversion and registry errors interrupt preparation. The returned
/// result carries any SQL failure to the operation's execution step.
pub(crate) async fn prepare_query<S: VisibilityStore + ?Sized>(
    store: &S,
    query: Option<&str>,
    namespace_id: NamespaceId,
    surface: QuerySurface,
    operation: Operation,
) -> Result<PreparedQuery> {
    let error = match compile_query(query, namespace_id, store, surface).await {
        Ok(compiled) => return Ok(Ok(compiled)),
        Err(error) => error,
    };
    let error = match error.downcast::<QueryRefusal>() {
        Ok(refusal) => return Err(InvalidVisibilityQuery(refusal.0).into()),
        Err(other) => other.downcast::<SqlFailure>()?,
    };
    // Both list endpoints use listExecutionsInternal. Grouped counts
    // share a third prefix (common/persistence/visibility/store/sql/visibility_store.go:291-299,420-422,644-650,704-707 @ v1.32.0).
    let prefix = match (operation, surface) {
        (Operation::List, _) => "ListWorkflowExecutions operation failed.",
        (Operation::Count, _) if error.grouped => "CountExecutions operation failed.",
        (Operation::Count, QuerySurface::Activity(_) | QuerySurface::Component) => {
            "CountChasmExecutions operation failed. Query failed"
        }
        (Operation::Count, QuerySurface::Workflow) => "CountWorkflowExecutions operation failed.",
    };
    Ok(Err(VisibilityQueryFailed(format!("{prefix}: {error}"))))
}

fn list_page(size: usize, token: Option<&str>, sort: SortOrder) -> Result<PageBounds> {
    let after = token.map(PageToken::decode).transpose()?;
    if let Some(cursor) = &after {
        cursor.check_order(sort)?;
    }
    Ok(PageBounds {
        // The workflow edge supplies a positive size. Scan, archived lists
        // and direct callers can still pass zero (service/frontend/workflow_handler.go:2736-2739 @ v1.32.0).
        limit: size.clamp(1, crate::types::MAX_PAGE_SIZE),
        after,
    })
}

/// Read workflow and activity visibility with a caller-independent archetype scope.
#[derive(Debug)]
pub struct VisibilityQueryService<S> {
    store: S,
}

impl<S> VisibilityQueryService<S> {
    /// Use the same store for attribute resolution and execution reads.
    pub fn new(store: S) -> Self {
        Self { store }
    }
}

impl<S: VisibilityStore> VisibilityQueryService<S> {
    async fn count(
        &self,
        namespace_id: NamespaceId,
        archetype: ArchetypeId,
        CompiledQuery {
            mut filter,
            group_by,
        }: CompiledQuery,
    ) -> Result<CountResult> {
        // Force scope after conversion even when the query names a division.
        // A workflow's implicit IS NULL reaches the store intact so the rollup
        // and the divided runs can be read in the same snapshot.
        filter.archetype = Some(archetype);
        let grouped = group_by.is_some();
        let result = if filter.expr.is_none()
            && group_by == Some(GroupByField::System(SystemField::ExecutionStatus))
        {
            self.store
                .count_from_rollup(namespace_id, archetype, RollupDimension::ExecutionStatus)
                .await
        } else {
            self.store
                .count_executions(namespace_id, &filter, group_by)
                .await
        };
        // Only the compiled query identifies a grouped count. Both surfaces
        // and the rollup use the same prefix. Context keeps typed causes
        // such as persistence exhaustion available to the edge
        // (common/persistence/visibility/store/sql/visibility_store.go:291-299,644-650,704-707 @ v1.32.0).
        result.map_err(|error| {
            if grouped && !error.is::<VisibilityQueryFailed>() {
                let failure =
                    VisibilityQueryFailed(format!("CountExecutions operation failed.: {error}"));
                error.context(failure)
            } else {
                error
            }
        })
    }
}

#[async_trait]
impl<S> VisibilityApi for VisibilityQueryService<S>
where
    S: VisibilityStore + 'static,
{
    async fn list_workflows(
        &self,
        req: ListWorkflowExecutionsRequest,
    ) -> Result<ListWorkflowExecutionsResponse> {
        let namespace_id = parse_namespace(&req.namespace)?;
        let prepared = prepare_query(
            &self.store,
            req.query.as_deref(),
            namespace_id,
            QuerySurface::Workflow,
            Operation::List,
        )
        .await?;
        let page = list_page(
            req.page_size,
            req.next_page_token.as_deref(),
            SortOrder::Workflow,
        )?;
        let mut filter = prepared?.filter;
        filter.archetype = Some(ArchetypeId::WORKFLOW);
        let result = self
            .store
            .list_executions(namespace_id, &filter, SortOrder::Workflow, &page)
            .await?;
        Ok(ListWorkflowExecutionsResponse {
            executions: result.rows.into_iter().map(map_summary).collect(),
            next_page_token: result.next_page_token.map(|t| t.encode()).transpose()?,
        })
    }

    async fn count_workflows(
        &self,
        req: CountWorkflowExecutionsRequest,
    ) -> Result<CountWorkflowExecutionsResponse> {
        let namespace_id = parse_namespace(&req.namespace)?;
        let compiled = prepare_query(
            &self.store,
            req.query.as_deref(),
            namespace_id,
            QuerySurface::Workflow,
            Operation::Count,
        )
        .await??;
        let result = self
            .count(namespace_id, ArchetypeId::WORKFLOW, compiled)
            .await?;
        Ok(CountWorkflowExecutionsResponse {
            total_count: result.total_count,
            groups: result
                .groups
                .into_iter()
                .map(|g| GroupCount {
                    value: g.value,
                    count: g.count,
                })
                .collect(),
        })
    }

    async fn list_activities(
        &self,
        archetype_id: ArchetypeId,
        req: ListActivityExecutionsRequest,
    ) -> Result<ListActivityExecutionsResponse> {
        let namespace_id = parse_namespace(&req.namespace)?;
        let prepared = prepare_query(
            &self.store,
            req.query.as_deref(),
            namespace_id,
            QuerySurface::Activity(archetype_id),
            Operation::List,
        )
        .await?;
        let page = list_page(
            req.page_size,
            req.next_page_token.as_deref(),
            SortOrder::Default,
        )?;
        let mut filter = prepared?.filter;
        filter.archetype = Some(archetype_id);
        let result = self
            .store
            .list_executions(namespace_id, &filter, SortOrder::Default, &page)
            .await?;
        Ok(ListActivityExecutionsResponse {
            executions: result.rows.into_iter().map(map_activity_summary).collect(),
            next_page_token: result.next_page_token.map(|t| t.encode()).transpose()?,
        })
    }

    async fn count_activities(
        &self,
        archetype_id: ArchetypeId,
        req: CountActivityExecutionsRequest,
    ) -> Result<CountActivityExecutionsResponse> {
        let namespace_id = parse_namespace(&req.namespace)?;
        let compiled = prepare_query(
            &self.store,
            req.query.as_deref(),
            namespace_id,
            QuerySurface::Activity(archetype_id),
            Operation::Count,
        )
        .await??;
        let result = self.count(namespace_id, archetype_id, compiled).await?;
        Ok(CountActivityExecutionsResponse {
            total_count: result.total_count,
            groups: result
                .groups
                .into_iter()
                .map(|g| GroupCount {
                    value: g.value,
                    count: g.count,
                })
                .collect(),
        })
    }

    async fn apply_deletion(&self, tombstone: tokeira_storage::ProjectionRecord) -> Result<()> {
        self.store.apply_deletion(&tombstone).await
    }

    async fn registered_search_attributes(
        &self,
        namespace_id: NamespaceId,
    ) -> Result<Option<HashMap<String, SearchAttrType>>> {
        Ok(Some(
            self.store
                .registered_attrs(namespace_id)
                .await?
                .into_iter()
                .collect(),
        ))
    }

    async fn search_attribute_types(
        &self,
        namespace_id: NamespaceId,
        keys: &[String],
    ) -> Result<SearchAttributeLookup> {
        // A key is registered iff the store resolves it (predefined keys are
        // seeded at namespace registration; custom keys arrive via
        // AddSearchAttributes). The query path uses the same resolution to
        // compile filters, so admission and query agree on what "defined"
        // means. Reading stops at the first unregistered key: a request can
        // name only as many registered keys as the namespace has, so the reads
        // are bounded by the registry's size however many keys it sends.
        let mut types = Vec::with_capacity(keys.len());
        for key in keys {
            match self.store.resolve_attr(namespace_id, key).await? {
                Some(descriptor) => types.push(descriptor.attr_type),
                None => return Ok(SearchAttributeLookup::Unknown(key.clone())),
            }
        }
        Ok(SearchAttributeLookup::Registered(types))
    }
}

fn parse_namespace(input: &str) -> Result<NamespaceId> {
    Ok(NamespaceId(Uuid::parse_str(input)?))
}

fn map_summary(row: crate::types::ExecutionRow) -> WorkflowExecutionSummary {
    WorkflowExecutionSummary {
        namespace: row.namespace_id.0.to_string(),
        workflow_id: row.workflow_id.0,
        run_id: row.run_id,
        workflow_type: row.workflow_type.0,
        task_queue: row.task_queue.0,
        status: row.status,
        start_time: Some(row.start_time),
        execution_time: row.execution_time,
        close_time: row.close_time,
        history_length: row.history_length,
        state_transition_count: row.state_transition_count,
        parent_workflow_id: row.parent_workflow_id,
        parent_run_id: row.parent_run_id,
        root_workflow_id: row.root_workflow_id,
        root_run_id: row.root_run_id,
        memo: row.memo,
        // The projection row carries the complete post-transition image. List
        // APIs return it just as Describe does; dropping it here made indexed
        // filtering succeed while the matching execution's public payload was
        // empty (`ListWorkflowExecutions` response construction,
        // visibility_manager_impl.go @ v1.31.0).
        search_attributes: row.search_attributes,
    }
}

fn map_activity_summary(mut row: crate::types::ExecutionRow) -> ActivityExecutionSummary {
    // The visibility writer overrides a supplied division. Only numbered
    // CHASM fields are split out of the list's public map. Do this on the
    // reply so Describe still reads the original attributes
    // (service/history/visibility_queue_task_executor.go:482-486,
    // common/persistence/visibility/visibility_manager_impl.go:272-282,
    // common/searchattribute/sadefs/constants.go:375-385 and
    // chasm/lib/activity/frontend.go:208-214 @ v1.32.0).
    if row.archetype_id == crate::STORED_ACTIVITY_ARCHETYPE {
        row.search_attributes.0.insert(
            crate::NAMESPACE_DIVISION.to_owned(),
            tokeira_types::SearchAttrValue::Keyword(crate::ACTIVITY_DIVISION.to_owned()),
        );
    }
    ActivityExecutionSummary {
        namespace: row.namespace_id.0.to_string(),
        // Generic business identity / execution type carry the activity id / type.
        activity_id: row.business_id,
        run_id: row.run_id,
        activity_type: row.workflow_type.0,
        task_queue: row.task_queue.0,
        // The index stores the collapsed API status (23.7/24.3); the edge maps it to
        // the `ActivityExecutionStatus` wire enum.
        status_keyword: row.status_keyword,
        schedule_time: Some(row.start_time),
        execution_time: row.execution_time,
        close_time: row.close_time,
        // `transition_count` → `state_transition_count` (Requirement 10.14).
        state_transition_count: row.transition_count,
        state_size_bytes: row.history_size_bytes,
        execution_duration: row.execution_duration,
        search_attributes: row.search_attributes,
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::{
        memory::InMemoryVisibilityStore, sink::ProjectionSink, store::VisibilityStore,
        visibility_sink::VisibilitySink,
    };
    use time::OffsetDateTime;
    use tokeira_storage::{ProjectionContext, ProjectionRecord};
    use tokeira_types::{
        ExecutionStatus, Memo, NamespaceId, RunId, RunKey, SearchAttrValue, SearchAttributes,
        TaskQueueName, TransitionSeq, WorkflowId, WorkflowType,
    };
    use uuid::Uuid;

    pub(crate) mod grouping;

    #[tokio::test]
    async fn search_attribute_types_reports_types_and_the_first_unregistered_key() {
        let store = InMemoryVisibilityStore::default();
        let namespace_id = NamespaceId(Uuid::from_u128(7));
        for (name, attr_type) in [
            ("CustomKeywordField", SearchAttrType::Keyword),
            ("CustomIntField", SearchAttrType::Int),
        ] {
            store
                .register_attr(namespace_id, name.to_owned(), attr_type)
                .await
                .expect("register custom SA");
        }
        let svc = VisibilityQueryService::new(store);
        assert_eq!(
            svc.registered_search_attributes(namespace_id)
                .await
                .unwrap(),
            Some(HashMap::from([
                ("CustomKeywordField".into(), SearchAttrType::Keyword),
                ("CustomIntField".into(), SearchAttrType::Int),
            ]))
        );
        assert_eq!(
            svc.registered_search_attributes(NamespaceId(Uuid::from_u128(8)))
                .await
                .unwrap(),
            Some(HashMap::new())
        );
        let keys = |names: &[&str]| {
            names
                .iter()
                .map(|name| (*name).to_owned())
                .collect::<Vec<_>>()
        };

        assert_eq!(
            svc.search_attribute_types(
                namespace_id,
                &keys(&["CustomIntField", "CustomKeywordField"])
            )
            .await
            .unwrap(),
            SearchAttributeLookup::Registered(vec![SearchAttrType::Int, SearchAttrType::Keyword]),
            "registered keys answer with their types, in the order asked"
        );
        assert_eq!(
            svc.search_attribute_types(
                namespace_id,
                &keys(&["CustomIntField", "MissingA", "MissingB"])
            )
            .await
            .unwrap(),
            SearchAttributeLookup::Unknown("MissingA".to_owned()),
            "the first unregistered key is reported"
        );
        assert_eq!(
            svc.search_attribute_types(NamespaceId(Uuid::from_u128(8)), &keys(&["CustomIntField"]))
                .await
                .unwrap(),
            SearchAttributeLookup::Unknown("CustomIntField".to_owned()),
            "registration is per namespace"
        );
    }

    fn projection_record(
        namespace_id: NamespaceId,
        run_key: RunKey,
        workflow_id: &str,
        task_queue: &str,
        close_time: Option<OffsetDateTime>,
    ) -> ProjectionRecord {
        let mut search_attr_patch = SearchAttributes::default();
        search_attr_patch.0.insert(
            "CustomKeyword".to_string(),
            SearchAttrValue::Keyword("blue".to_string()),
        );

        ProjectionRecord {
            partition_id: 0,
            fanout: 1,
            run_key,
            transition_seq: TransitionSeq(1),
            context: ProjectionContext {
                archetype_id: tokeira_types::ArchetypeId::WORKFLOW,
                namespace_id,
                business_id: workflow_id.to_string(),
                authority_epoch: 0,
                status_keyword: if close_time.is_some() {
                    "Completed".to_string()
                } else {
                    "Running".to_string()
                },
                lifecycle_state: if close_time.is_some() {
                    tokeira_types::VisibilityLifecycleState::Closed
                } else {
                    tokeira_types::VisibilityLifecycleState::Open
                },
                workflow_id: WorkflowId(workflow_id.to_string()),
                run_id: RunId(Uuid::from_u128(run_key.0.as_u128() + 100)),
                workflow_type: WorkflowType("Workflow".to_string()),
                task_queue: TaskQueueName(task_queue.to_string()),
                execution_status: if close_time.is_some() {
                    ExecutionStatus::Completed
                } else {
                    ExecutionStatus::Running
                },
                start_time: OffsetDateTime::from_unix_timestamp(run_key.0.as_u128() as i64)
                    .unwrap(),
                update_time: close_time.unwrap_or_else(|| {
                    OffsetDateTime::from_unix_timestamp(run_key.0.as_u128() as i64).unwrap()
                }),
                execution_time: None,
                close_time,
                history_length: 10,
                execution_duration: None,
                state_transition_count: 20,
                transition_count: 20,
                history_size_bytes: 0,
                parent_workflow_id: None,
                parent_run_id: None,
                root_workflow_id: Some(WorkflowId(workflow_id.to_string())),
                root_run_id: Some(RunId(Uuid::from_u128(run_key.0.as_u128() + 100))),
                search_attr_generation: 1,
                memo: Memo::default(),
                search_attributes: search_attr_patch,
            },
        }
    }

    async fn build_service() -> (NamespaceId, VisibilityQueryService<InMemoryVisibilityStore>) {
        let namespace_id = NamespaceId(Uuid::from_u128(1));
        let store = InMemoryVisibilityStore::default();
        store
            .register_attr(
                namespace_id,
                "CustomKeyword".to_string(),
                crate::types::SearchAttrType::Keyword,
            )
            .await
            .unwrap();
        let sink = VisibilitySink::new(store.clone());
        sink.apply(
            &projection_record(
                namespace_id,
                RunKey(Uuid::from_u128(1)),
                "wf-a",
                "queue-a",
                None,
            ),
            0,
        )
        .await
        .unwrap();
        sink.apply(
            &projection_record(
                namespace_id,
                RunKey(Uuid::from_u128(2)),
                "wf-b",
                "queue-b",
                Some(OffsetDateTime::from_unix_timestamp(200).unwrap()),
            ),
            0,
        )
        .await
        .unwrap();
        (namespace_id, VisibilityQueryService::new(store))
    }

    #[tokio::test]
    async fn activity_endpoints_are_archetype_scoped_and_mapped() {
        let namespace_id = NamespaceId(Uuid::from_u128(7));
        let activity = tokeira_types::ArchetypeId(99);
        let store = InMemoryVisibilityStore::default();
        let sink = VisibilitySink::new(store.clone());

        // One workflow and one activity share the index.
        let mut wf =
            projection_record(namespace_id, RunKey(Uuid::from_u128(1)), "wf-a", "qa", None);
        wf.context.search_attributes = SearchAttributes::default();
        sink.apply(&wf, 0).await.unwrap();

        let mut act = projection_record(
            namespace_id,
            RunKey(Uuid::from_u128(2)),
            "act-1",
            "act-q",
            None,
        );
        act.context.search_attributes = SearchAttributes::default();
        act.context.archetype_id = activity;
        act.context.workflow_type = WorkflowType("MyActivity".to_string());
        act.context.transition_count = 5;
        act.context.execution_time = Some(act.context.start_time + time::Duration::seconds(10));
        sink.apply(&act, 0).await.unwrap();

        let service = VisibilityQueryService::new(store);

        // list_activities returns only the activity row, mapped to the activity shape.
        let listed = service
            .list_activities(
                activity,
                ListActivityExecutionsRequest {
                    namespace: namespace_id.0.to_string(),
                    query: None,
                    page_size: 10,
                    next_page_token: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(listed.executions.len(), 1);
        let a = &listed.executions[0];
        assert_eq!(a.activity_id, "act-1");
        assert_eq!(a.activity_type, "MyActivity"); // execution_type, not the workflow type
        assert_eq!(a.task_queue, "act-q");
        assert_eq!(a.status_keyword, "Running");
        assert_eq!(a.execution_time, act.context.execution_time);
        let paused = service
            .list_activities(
                activity,
                ListActivityExecutionsRequest {
                    namespace: namespace_id.0.to_string(),
                    query: Some("ExecutionStatus = 'Paused'".into()),
                    page_size: 10,
                    next_page_token: None,
                },
            )
            .await
            .unwrap();
        assert!(paused.executions.is_empty());
        assert_eq!(a.state_transition_count, 5); // generic transition_count (Req 10.14)

        // The workflow endpoint excludes the activity (the leak fix, end to end).
        let workflows = service
            .list_workflows(ListWorkflowExecutionsRequest {
                namespace: namespace_id.0.to_string(),
                query: None,
                page_size: 10,
                next_page_token: None,
            })
            .await
            .unwrap();
        assert_eq!(workflows.executions.len(), 1);
        assert_eq!(workflows.executions[0].workflow_id, "wf-a");

        // count_activities counts only activities.
        let count = service
            .count_activities(
                activity,
                CountActivityExecutionsRequest {
                    namespace: namespace_id.0.to_string(),
                    query: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(count.total_count, 1);
    }

    use proptest::prelude::*;

    fn arb_status() -> impl Strategy<Value = ExecutionStatus> {
        prop_oneof![
            Just(ExecutionStatus::Running),
            Just(ExecutionStatus::Completed),
            Just(ExecutionStatus::Failed),
            Just(ExecutionStatus::Cancelled),
            Just(ExecutionStatus::Terminated),
            Just(ExecutionStatus::ContinuedAsNew),
            Just(ExecutionStatus::TimedOut),
        ]
    }

    fn arb_execution_row() -> impl Strategy<Value = crate::types::ExecutionRow> {
        (
            any::<u128>(),
            any::<u128>(),
            "[a-z]{1,8}",
            any::<u128>(),
            "[A-Z][a-z]{1,6}",
            "[a-z]{1,6}",
            arb_status(),
            1i64..1_000_000,
            proptest::option::of(1i64..2_000_000),
            1i64..100,
            1i64..100,
        )
            .prop_map(
                |(ns, rk, wf_id, run_id, wf_type, tq, status, start, close, hl, stc)| {
                    crate::types::ExecutionRow {
                        run_key: RunKey(Uuid::from_u128(rk)),
                        namespace_id: NamespaceId(Uuid::from_u128(ns)),
                        archetype_id: tokeira_types::ArchetypeId::WORKFLOW,
                        business_id: wf_id.clone(),
                        workflow_id: WorkflowId(wf_id.clone()),
                        run_id: RunId(Uuid::from_u128(run_id)),
                        authority_epoch: 0,
                        source_transition_seq: TransitionSeq(stc as u64),
                        status_keyword: crate::types::workflow_status_keyword(status),
                        lifecycle_state: crate::types::workflow_lifecycle_state(status),
                        workflow_type: WorkflowType(wf_type),
                        task_queue: TaskQueueName(tq),
                        status,
                        start_time: time::OffsetDateTime::from_unix_timestamp(start).unwrap(),
                        update_time: close
                            .map(|c| time::OffsetDateTime::from_unix_timestamp(c).unwrap())
                            .unwrap_or_else(|| {
                                time::OffsetDateTime::from_unix_timestamp(start).unwrap()
                            }),
                        execution_time: None,
                        close_time: close
                            .map(|c| time::OffsetDateTime::from_unix_timestamp(c).unwrap()),
                        history_length: hl,
                        execution_duration: close.map(|c| (c - start) * 1_000_000_000),
                        state_transition_count: stc,
                        history_size_bytes: 0,
                        parent_workflow_id: None,
                        parent_run_id: None,
                        root_workflow_id: WorkflowId(wf_id),
                        root_run_id: RunId(Uuid::from_u128(run_id)),
                        memo: Memo::default(),
                        search_attributes: SearchAttributes::default(),
                        transition_count: stc,
                        search_attr_generation: 0,
                        search_attr_version: 0,
                    }
                },
            )
    }

    // Feature: projection-visibility, Property 14:
    // ExecutionRow to Summary Mapping
    // **Validates: Requirements 7.1, 7.5**
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]
        #[test]
        fn prop_row_to_summary_mapping(
            row in arb_execution_row(),
        ) {
            let summary = map_summary(row.clone());
            prop_assert_eq!(
                summary.namespace,
                row.namespace_id.0.to_string()
            );
            prop_assert_eq!(
                summary.workflow_id, row.workflow_id.0
            );
            prop_assert_eq!(summary.run_id, row.run_id);
            prop_assert_eq!(
                summary.workflow_type,
                row.workflow_type.0
            );
            prop_assert_eq!(
                summary.task_queue, row.task_queue.0
            );
            prop_assert_eq!(summary.status, row.status);
            prop_assert_eq!(
                summary.start_time,
                Some(row.start_time)
            );
            prop_assert_eq!(
                summary.close_time, row.close_time
            );
        }
    }

    #[tokio::test]
    async fn list_workflows_returns_rows_and_pagination() {
        let (namespace_id, service) = build_service().await;
        let first = service
            .list_workflows(ListWorkflowExecutionsRequest {
                namespace: namespace_id.0.to_string(),
                query: None,
                page_size: 1,
                next_page_token: None,
            })
            .await
            .unwrap();
        assert_eq!(first.executions.len(), 1);
        assert_eq!(first.executions[0].workflow_id, "wf-a");
        assert!(first.next_page_token.is_some());

        let second = service
            .list_workflows(ListWorkflowExecutionsRequest {
                namespace: namespace_id.0.to_string(),
                query: None,
                page_size: 1,
                next_page_token: first.next_page_token,
            })
            .await
            .unwrap();
        assert_eq!(second.executions.len(), 1);
        assert_ne!(
            first.executions[0].workflow_id,
            second.executions[0].workflow_id
        );
    }

    #[tokio::test]
    async fn lists_reject_malformed_and_wrong_order_tokens() {
        let (namespace_id, service) = build_service().await;
        let token = |sort_order| {
            PageToken {
                close_time: None,
                start_time: OffsetDateTime::UNIX_EPOCH,
                run_key: RunKey(Uuid::nil()),
                sort_order,
            }
            .encode()
            .unwrap()
        };
        for malformed in [true, false] {
            let workflow = service
                .list_workflows(ListWorkflowExecutionsRequest {
                    namespace: namespace_id.0.to_string(),
                    query: None,
                    page_size: 10,
                    next_page_token: Some(if malformed {
                        "nope".into()
                    } else {
                        token(SortOrder::Default)
                    }),
                })
                .await
                .unwrap_err();
            let activity = service
                .list_activities(
                    ArchetypeId(17),
                    ListActivityExecutionsRequest {
                        namespace: namespace_id.0.to_string(),
                        query: None,
                        page_size: 10,
                        next_page_token: Some(if malformed {
                            "nope".into()
                        } else {
                            token(SortOrder::Workflow)
                        }),
                    },
                )
                .await
                .unwrap_err();
            for error in [workflow, activity] {
                assert!(error.is::<crate::InvalidVisibilityPageToken>());
                assert!(error.to_string().contains("restart from its first page"));
            }
        }
    }

    #[tokio::test]
    async fn count_workflows_supports_total_and_grouping() {
        let (namespace_id, service) = build_service().await;
        let total = service
            .count_workflows(CountWorkflowExecutionsRequest {
                namespace: namespace_id.0.to_string(),
                query: None,
            })
            .await
            .unwrap();
        assert_eq!(total.total_count, 2);

        let grouped = service
            .count_workflows(CountWorkflowExecutionsRequest {
                namespace: namespace_id.0.to_string(),
                query: Some("CustomKeyword = \"blue\" GROUP BY ExecutionStatus".to_string()),
            })
            .await
            .unwrap();
        assert_eq!(grouped.total_count, 2);
        assert_eq!(
            grouped.groups,
            vec![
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
    }
}
