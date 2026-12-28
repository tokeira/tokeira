//! Projection sink that materializes post-transition visibility snapshots.
//!
//! The sink is the write-side of the CQRS projection plane. It receives
//! `ProjectionRecord`s from projectors, resolves search-attribute schemas, computes
//! rollup deltas, and persists the results through the [`VisibilityStore`] trait.
//!
//! Rollup deltas are computed by [`compute_rollup_deltas`] so that aggregate
//! counts (by status, workflow type, task queue) stay consistent without
//! full-table scans.

use anyhow::Result;
use async_trait::async_trait;
use tokeira_storage::ProjectionRecord;

use crate::{
    metrics as projection_metrics,
    rollup::compute_rollup_deltas,
    sink::{ApplyOutcome, ProjectionSink},
    store::VisibilityStore,
    types::{
        AttrDescriptor, AttrId, CompiledFilter, CountResult, ExecutionRow, GroupByField,
        ListResult, PageBounds, RollupDelta, RollupDimension, SearchAttrType, SortOrder,
        VisibilitySnapshot, projected_value, search_attr_type_of, visibility_version_is_newer,
    },
};

#[derive(Debug)]
pub struct VisibilitySink<S> {
    store: S,
}

impl<S> VisibilitySink<S> {
    pub fn new(store: S) -> Self {
        Self { store }
    }
}

#[async_trait]
impl<S> VisibilityStore for VisibilitySink<S>
where
    S: VisibilityStore,
{
    async fn upsert_snapshot(&self, snapshot: &VisibilitySnapshot) -> Result<()> {
        self.store.upsert_snapshot(snapshot).await
    }
    async fn upsert_execution(&self, row: &ExecutionRow) -> Result<()> {
        self.store.upsert_execution(row).await
    }
    async fn apply_deletion(&self, tombstone: &ProjectionRecord) -> Result<()> {
        self.store.apply_deletion(tombstone).await
    }
    async fn upsert_search_attr_index(
        &self,
        run_key: tokeira_types::RunKey,
        namespace_id: tokeira_types::NamespaceId,
        attr_id: AttrId,
        attr_type: SearchAttrType,
        value: &tokeira_types::SearchAttrValue,
    ) -> Result<()> {
        self.store
            .upsert_search_attr_index(run_key, namespace_id, attr_id, attr_type, value)
            .await
    }
    async fn remove_search_attr_index(
        &self,
        run_key: tokeira_types::RunKey,
        namespace_id: tokeira_types::NamespaceId,
        attr_id: AttrId,
        attr_type: SearchAttrType,
    ) -> Result<()> {
        self.store
            .remove_search_attr_index(run_key, namespace_id, attr_id, attr_type)
            .await
    }
    async fn accumulate_rollup(&self, entries: &[RollupDelta]) -> Result<()> {
        self.store.accumulate_rollup(entries).await
    }
    async fn list_executions(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        filter: &CompiledFilter,
        sort: SortOrder,
        page: &PageBounds,
    ) -> Result<ListResult> {
        self.store
            .list_executions(namespace_id, filter, sort, page)
            .await
    }
    async fn list_component_executions(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        filter: &CompiledFilter,
        sort: SortOrder,
        page: &PageBounds,
    ) -> Result<ListResult> {
        self.store
            .list_component_executions(namespace_id, filter, sort, page)
            .await
    }
    async fn count_executions(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        filter: &CompiledFilter,
        group_by: Option<GroupByField>,
    ) -> Result<CountResult> {
        self.store
            .count_executions(namespace_id, filter, group_by)
            .await
    }
    async fn count_from_rollup(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        archetype_id: tokeira_types::ArchetypeId,
        dimension: RollupDimension,
    ) -> Result<CountResult> {
        self.store
            .count_from_rollup(namespace_id, archetype_id, dimension)
            .await
    }
    fn division_attr_id(&self, namespace_id: tokeira_types::NamespaceId) -> AttrId {
        self.store.division_attr_id(namespace_id)
    }
    async fn resolve_attr(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        name: &str,
    ) -> Result<Option<AttrDescriptor>> {
        self.store.resolve_attr(namespace_id, name).await
    }
    async fn register_attr(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        name: String,
        attr_type: SearchAttrType,
    ) -> Result<AttrId> {
        self.store
            .register_attr(namespace_id, name, attr_type)
            .await
    }
    async fn registered_attrs(
        &self,
        namespace_id: tokeira_types::NamespaceId,
    ) -> Result<Vec<(String, SearchAttrType)>> {
        self.store.registered_attrs(namespace_id).await
    }
    async fn unregister_attrs(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        names: &[String],
    ) -> Result<()> {
        self.store.unregister_attrs(namespace_id, names).await
    }
    async fn projection_attr(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        name: &str,
        value_type: SearchAttrType,
    ) -> Result<Option<AttrDescriptor>> {
        self.store
            .projection_attr(namespace_id, name, value_type)
            .await
    }
    async fn get_row(&self, run_key: tokeira_types::RunKey) -> Option<ExecutionRow> {
        self.store.get_row(run_key).await
    }
}

#[async_trait]
impl<S> ProjectionSink for VisibilitySink<S>
where
    S: VisibilityStore,
{
    async fn apply(&self, record: &ProjectionRecord, _partition_id: u32) -> Result<ApplyOutcome> {
        let started = std::time::Instant::now();
        let previous = self.store.get_row(record.run_key).await;
        if !visibility_version_is_newer(
            previous.as_ref(),
            record.context.authority_epoch,
            record.transition_seq,
        ) {
            return Ok(ApplyOutcome::Current);
        }
        if record.context.lifecycle_state == tokeira_types::VisibilityLifecycleState::Deleted {
            self.store.apply_deletion(record).await?;
            projection_metrics::record_sink_write_duration(record.partition_id, started.elapsed());
            return Ok(ApplyOutcome::Advanced);
        }
        // Visibility rows are full post-transition snapshots, not deltas: every
        // column is taken from the context image, so the row is constructed
        // directly from `record.context` rather than cloned from `previous` and
        // patched field-by-field. Building from context makes it structurally
        // impossible to leave a column frozen at its prior value across a
        // superseding transition — the omission failure mode Property 12 (and the
        // earlier stale `status`/`close_time`) exercised. `previous` is still
        // consulted below to retire search-attribute index entries this snapshot
        // dropped and to compute rollup deltas.
        let mut row = ExecutionRow::from_projection_record(record);
        let mut resolved_search_attrs = Vec::new();
        for (name, value) in &record.context.search_attributes.0 {
            let Some(attr) = self
                .store
                .projection_attr(
                    record.context.namespace_id,
                    name,
                    search_attr_type_of(value),
                )
                .await?
            else {
                tracing::warn!(attribute = name, "No visibility index for search attribute");
                continue;
            };
            let Some(normalized) = projected_value(name, attr.attr_type, value) else {
                continue;
            };
            resolved_search_attrs.push((name.clone(), attr, normalized));
        }
        row.search_attributes.0 = resolved_search_attrs
            .iter()
            .map(|(name, _, value)| (name.clone(), value.clone()))
            .collect();
        let search_patch = row.search_attributes.clone();

        self.store.upsert_execution(&row).await?;
        if let Some(previous) = previous.as_ref() {
            for (name, previous_value) in &previous.search_attributes.0 {
                if search_patch.0.contains_key(name) {
                    continue;
                }
                let Some(attr) = self
                    .store
                    .projection_attr(
                        record.context.namespace_id,
                        name,
                        search_attr_type_of(previous_value),
                    )
                    .await?
                else {
                    continue;
                };
                self.store
                    .remove_search_attr_index(
                        record.run_key,
                        record.context.namespace_id,
                        attr.attr_id,
                        search_attr_type_of(previous_value),
                    )
                    .await?;
            }
        }
        for (_name, attr, value) in &resolved_search_attrs {
            self.store
                .remove_search_attr_index(
                    record.run_key,
                    record.context.namespace_id,
                    attr.attr_id,
                    attr.attr_type,
                )
                .await?;
            self.store
                .upsert_search_attr_index(
                    record.run_key,
                    record.context.namespace_id,
                    attr.attr_id,
                    attr.attr_type,
                    value,
                )
                .await?;
            row.search_attr_version += 1;
        }
        self.store.upsert_execution(&row).await?;
        let deltas = compute_rollup_deltas(previous.as_ref(), &row);
        self.store.accumulate_rollup(&deltas).await?;
        projection_metrics::record_sink_write_duration(record.partition_id, started.elapsed());
        Ok(ApplyOutcome::Advanced)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::InMemoryVisibilityStore;
    use time::OffsetDateTime;
    use tokeira_storage::ProjectionContext;
    use tokeira_types::{
        ArchetypeId, ExecutionStatus, Memo, NamespaceId, Payload, RunId, RunKey, SearchAttrValue,
        SearchAttributes, TaskQueueName, TransitionSeq, VisibilityLifecycleState, WorkflowId,
        WorkflowType,
    };
    use uuid::Uuid;

    use crate::{FieldRef, FilterExpr};

    fn context(namespace_id: NamespaceId) -> ProjectionContext {
        ProjectionContext {
            archetype_id: ArchetypeId::WORKFLOW,
            namespace_id,
            business_id: "wf-1".to_string(),
            authority_epoch: 0,
            status_keyword: "Running".to_string(),
            lifecycle_state: VisibilityLifecycleState::Open,
            workflow_id: WorkflowId("wf-1".to_string()),
            run_id: RunId(Uuid::from_u128(2)),
            workflow_type: WorkflowType("Workflow".to_string()),
            task_queue: TaskQueueName("queue-a".to_string()),
            execution_status: ExecutionStatus::Running,
            start_time: OffsetDateTime::from_unix_timestamp(10).unwrap(),
            update_time: OffsetDateTime::from_unix_timestamp(10).unwrap(),
            execution_time: Some(OffsetDateTime::from_unix_timestamp(11).unwrap()),
            close_time: None,
            history_length: 3,
            execution_duration: None,
            state_transition_count: 4,
            transition_count: 4,
            history_size_bytes: 0,
            parent_workflow_id: None,
            parent_run_id: None,
            root_workflow_id: Some(WorkflowId("wf-1".to_string())),
            root_run_id: Some(RunId(Uuid::from_u128(2))),
            search_attr_generation: 0,
            memo: Memo::default(),
            search_attributes: SearchAttributes::default(),
        }
    }

    fn record_with_search_attr(
        namespace_id: NamespaceId,
        value: SearchAttrValue,
    ) -> ProjectionRecord {
        let mut memo_patch = Memo::default();
        memo_patch
            .0
            .insert("note".to_string(), Payload::new("hello"));
        let mut search_attr_patch = SearchAttributes::default();
        search_attr_patch
            .0
            .insert("CustomKeyword".to_string(), value);

        let mut context = context(namespace_id);
        context.memo = memo_patch;
        context.search_attributes = search_attr_patch;

        ProjectionRecord {
            partition_id: 0,
            fanout: 1,
            run_key: RunKey(Uuid::from_u128(3)),
            transition_seq: TransitionSeq(1),
            context,
        }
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

    fn arb_context(ns: NamespaceId) -> impl Strategy<Value = ProjectionContext> {
        (
            arb_status(),
            "[a-z]{1,8}",
            any::<u128>(),
            "[A-Z][a-z]{1,6}",
            "[a-z]{1,6}",
            1i64..1_000_000,
            1i64..100,
            1i64..100,
        )
            .prop_map(
                move |(status, wf_id, run_id, wf_type, tq, start, hl, stc)| ProjectionContext {
                    archetype_id: ArchetypeId::WORKFLOW,
                    namespace_id: ns,
                    business_id: wf_id.clone(),
                    authority_epoch: 0,
                    status_keyword: crate::types::workflow_status_keyword(status),
                    lifecycle_state: crate::types::workflow_lifecycle_state(status),
                    workflow_id: WorkflowId(wf_id.clone()),
                    run_id: RunId(Uuid::from_u128(run_id)),
                    workflow_type: WorkflowType(wf_type),
                    task_queue: TaskQueueName(tq),
                    execution_status: status,
                    start_time: OffsetDateTime::from_unix_timestamp(start).unwrap(),
                    update_time: OffsetDateTime::from_unix_timestamp(start).unwrap(),
                    execution_time: None,
                    close_time: None,
                    history_length: hl,
                    execution_duration: None,
                    state_transition_count: stc,
                    transition_count: stc,
                    history_size_bytes: 0,
                    parent_workflow_id: None,
                    parent_run_id: None,
                    root_workflow_id: Some(WorkflowId(wf_id)),
                    root_run_id: Some(RunId(Uuid::from_u128(run_id))),
                    search_attr_generation: stc as u64,
                    memo: Memo::default(),
                    search_attributes: SearchAttributes::default(),
                },
            )
    }

    fn arb_record(ns: NamespaceId) -> impl Strategy<Value = ProjectionRecord> {
        (any::<u128>(), arb_context(ns)).prop_map(|(rk, ctx)| ProjectionRecord {
            partition_id: 0,
            fanout: 1,
            run_key: RunKey(Uuid::from_u128(rk)),
            transition_seq: TransitionSeq(1),
            context: ctx,
        })
    }

    // Feature: projection-visibility, Property 1:
    // Apply Correctness
    // **Validates: Requirements 1.1, 1.2, 1.4, 1.5**
    proptest! {
        #![proptest_config(
            ProptestConfig::with_cases(100)
        )]
        #[test]
        fn prop_apply_correctness(
            record in arb_record(
                NamespaceId(Uuid::from_u128(1))
            ),
        ) {
            let rt =
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
            rt.block_on(async {
                let store =
                    InMemoryVisibilityStore::default();
                let sink =
                    VisibilitySink::new(store.clone());
                sink.apply(&record, 0).await.unwrap();
                let row =
                    store.get_row(record.run_key).await.unwrap();
                prop_assert_eq!(
                    row.namespace_id,
                    record.context.namespace_id
                );
                prop_assert_eq!(
                    row.workflow_id,
                    record.context.workflow_id
                );
                prop_assert_eq!(
                    row.run_id, record.context.run_id
                );
                prop_assert_eq!(
                    row.workflow_type,
                    record.context.workflow_type
                );
                prop_assert_eq!(
                    row.task_queue,
                    record.context.task_queue
                );
                prop_assert_eq!(
                    row.start_time,
                    record.context.start_time
                );
                prop_assert_eq!(
                    row.history_length,
                    record.context.history_length
                );
                prop_assert_eq!(
                    row.state_transition_count,
                    record.context.state_transition_count
                );
                // Snapshot application is intentionally self-contained; the
                // context is the post-transition image produced by storage.
                prop_assert_eq!(row.status, record.context.execution_status);
                Ok(())
            })?;
        }
    }

    // Feature: projection-visibility, Property 2:
    // Idempotent Apply
    // **Validates: Requirements 1.3**
    proptest! {
        #![proptest_config(
            ProptestConfig::with_cases(100)
        )]
        #[test]
        fn prop_idempotent_apply(
            record in arb_record(
                NamespaceId(Uuid::from_u128(1))
            ),
        ) {
            let rt =
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
            rt.block_on(async {
                let store =
                    InMemoryVisibilityStore::default();
                let sink =
                    VisibilitySink::new(store.clone());
                sink.apply(&record, 0).await.unwrap();
                let row1 =
                    store.get_row(record.run_key).await.unwrap();
                sink.apply(&record, 0).await.unwrap();
                let row2 =
                    store.get_row(record.run_key).await.unwrap();
                // Core fields must be identical
                prop_assert_eq!(
                    row1.namespace_id,
                    row2.namespace_id
                );
                prop_assert_eq!(
                    row1.workflow_id, row2.workflow_id
                );
                prop_assert_eq!(row1.run_id, row2.run_id);
                prop_assert_eq!(row1.status, row2.status);
                prop_assert_eq!(
                    row1.start_time, row2.start_time
                );
                prop_assert_eq!(
                    row1.close_time, row2.close_time
                );
                prop_assert_eq!(
                    row1.workflow_type,
                    row2.workflow_type
                );
                prop_assert_eq!(
                    row1.task_queue, row2.task_queue
                );
                prop_assert_eq!(
                    row1.history_length,
                    row2.history_length
                );
                prop_assert_eq!(
                    row1.state_transition_count,
                    row2.state_transition_count
                );
                Ok(())
            })?;
        }
    }

    // Feature: temporal-v1.32-compatibility, Property 11
    // A different name never sees a value. Only a new image can change its indexed type.
    proptest! {
        #[test]
        fn reprojection_uses_the_current_type_for_the_same_name(text in "[a-z]{1,24}", seq in 2..100u64) {
            tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
                let ns = NamespaceId(Uuid::from_u128(1));
                let store = InMemoryVisibilityStore::default();
                let sink = VisibilitySink::new(store.clone());
                let name = "CustomKeyword".to_owned();
                let names = std::slice::from_ref(&name);
                let other = NamespaceId(Uuid::from_u128(2));
                store.register_attr(other, name.clone(), SearchAttrType::Keyword).await.unwrap();
                let value = SearchAttrValue::Keyword(text.clone());
                let mut record = record_with_search_attr(ns, value.clone());
                let id = store.register_attr(ns, name.clone(), SearchAttrType::Keyword).await.unwrap();
                sink.apply(&record, 0).await.unwrap();
                store.unregister_attrs(ns, names).await.unwrap();
                assert!(store.resolve_attr(ns, &name).await.unwrap().is_none());
                assert!(store.registered_attrs(ns).await.unwrap().is_empty());
                assert_eq!(store.registered_attrs(other).await.unwrap(), [(name.clone(), SearchAttrType::Keyword)]);
                let list = || async {
                    store.list_executions(ns, &CompiledFilter { archetype: None, expr: None }, SortOrder::Workflow,
                        &PageBounds { limit: 1, after: None }).await.unwrap().rows.remove(0).search_attributes
                };
                assert!(list().await.0.is_empty());
                record.transition_seq = TransitionSeq(seq);
                sink.apply(&record, 0).await.unwrap();
                assert_ne!(store.register_attr(ns, "Other".into(), SearchAttrType::Keyword).await.unwrap(), id);
                assert!(list().await.0.is_empty());
                assert_eq!(store.register_attr(ns, name.clone(), SearchAttrType::Keyword).await.unwrap(), id);
                assert_eq!(list().await.0[&name], value);
                store.unregister_attrs(ns, names).await.unwrap();
                store.register_attr(ns, name.clone(), SearchAttrType::Text).await.unwrap();
                assert!(list().await.0.is_empty());
                record.transition_seq = TransitionSeq(seq + 1);
                sink.apply(&record, 0).await.unwrap();
                assert_eq!(list().await.0[&name], SearchAttrValue::Text(text));
            });
        }
    }

    #[tokio::test]
    async fn restoring_text_registration_resumes_string_normalization() {
        let ns = NamespaceId(Uuid::from_u128(1));
        let store = InMemoryVisibilityStore::default();
        let name = "CustomKeyword".to_owned();
        store
            .register_attr(ns, name.clone(), SearchAttrType::Text)
            .await
            .unwrap();
        store
            .unregister_attrs(ns, std::slice::from_ref(&name))
            .await
            .unwrap();
        store
            .register_attr(ns, name.clone(), SearchAttrType::Text)
            .await
            .unwrap();
        let record = record_with_search_attr(ns, SearchAttrValue::Keyword("blue".into()));
        VisibilitySink::new(store.clone())
            .apply(&record, 0)
            .await
            .unwrap();
        assert_eq!(
            store
                .get_row(record.run_key)
                .await
                .unwrap()
                .search_attributes
                .0[&name],
            SearchAttrValue::Text("blue".into())
        );
    }

    async fn listed(store: &InMemoryVisibilityStore, ns: NamespaceId) -> ExecutionRow {
        store
            .list_executions(
                ns,
                &CompiledFilter {
                    archetype: None,
                    expr: None,
                },
                SortOrder::Workflow,
                &PageBounds {
                    limit: 1,
                    after: None,
                },
            )
            .await
            .unwrap()
            .rows
            .remove(0)
    }

    #[tokio::test]
    async fn first_registration_exposes_a_previously_private_value() {
        let ns = NamespaceId(Uuid::nil());
        let store = InMemoryVisibilityStore::default();
        let sink = VisibilitySink::new(store.clone());
        let record = record_with_search_attr(ns, SearchAttrValue::Keyword("blue".into()));
        sink.apply(&record, 0).await.unwrap();
        assert!(store.registered_attrs(ns).await.unwrap().is_empty());
        assert!(listed(&store, ns).await.search_attributes.0.is_empty());
        store
            .register_attr(ns, "CustomKeyword".into(), SearchAttrType::Keyword)
            .await
            .unwrap();
        assert_eq!(
            listed(&store, ns).await.search_attributes,
            record.context.search_attributes
        );
    }

    #[tokio::test]
    async fn empty_keyword_list_stays_present_until_cleared() {
        let ns = NamespaceId(Uuid::nil());
        let store = InMemoryVisibilityStore::default();
        let sink = VisibilitySink::new(store.clone());
        store
            .register_attr(ns, "CustomKeyword".into(), SearchAttrType::KeywordList)
            .await
            .unwrap();
        let record = record_with_search_attr(ns, SearchAttrValue::KeywordList(vec!["blue".into()]));
        sink.apply(&record, 0).await.unwrap();
        assert_eq!(
            listed(&store, ns).await.search_attributes,
            record.context.search_attributes
        );
        let mut empty = record_with_search_attr(ns, SearchAttrValue::KeywordList(Vec::new()));
        empty.transition_seq = TransitionSeq(2);
        sink.apply(&empty, 0).await.unwrap();
        assert_eq!(
            listed(&store, ns).await.search_attributes,
            empty.context.search_attributes
        );
        let mut cleared = empty.clone();
        cleared.transition_seq = TransitionSeq(3);
        cleared.context.search_attributes.0.clear();
        sink.apply(&cleared, 0).await.unwrap();
        assert!(listed(&store, ns).await.search_attributes.0.is_empty());

        empty.context.archetype_id = ArchetypeId(1);
        empty.run_key = RunKey(Uuid::from_u128(4));
        sink.apply(&empty, 0).await.unwrap();
        assert_eq!(
            store
                .get_row(empty.run_key)
                .await
                .unwrap()
                .search_attributes,
            empty.context.search_attributes
        );
    }

    proptest! {
        // Feature: temporal-v1.32-compatibility, Property 12
        // Every close advances List, independently of which values can still be decoded.
        #[test]
        fn retyped_double_does_not_block_close(number in any::<i32>(), fraction in any::<bool>()) {
            tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
                let ns = NamespaceId(Uuid::nil());
                let store = InMemoryVisibilityStore::default();
                let sink = VisibilitySink::new(store.clone());
                let name = "CustomKeyword".to_owned();
                store.register_attr(ns, name.clone(), SearchAttrType::Double).await.unwrap();
                store.register_attr(ns, "Keep".into(), SearchAttrType::Bool).await.unwrap();
                let mut record = record_with_search_attr(ns, SearchAttrValue::Double(f64::from(number) + if fraction { 0.5 } else { 0.0 }));
                sink.apply(&record, 0).await.unwrap();
                store.unregister_attrs(ns, std::slice::from_ref(&name)).await.unwrap();
                store.register_attr(ns, name.clone(), SearchAttrType::Int).await.unwrap();
                record.transition_seq = TransitionSeq(2);
                record.context.search_attributes.0.insert("Keep".into(), SearchAttrValue::Bool(true));
                record.context.execution_status = ExecutionStatus::Completed;
                record.context.status_keyword = crate::types::workflow_status_keyword(ExecutionStatus::Completed);
                record.context.lifecycle_state = VisibilityLifecycleState::Closed;
                record.context.close_time = Some(OffsetDateTime::UNIX_EPOCH);
                sink.apply(&record, 0).await.unwrap();
                let row = listed(&store, ns).await;
                assert_eq!(row.status, ExecutionStatus::Completed);
                assert_eq!(row.close_time, record.context.close_time);
                assert_eq!(row.search_attributes.0["Keep"], SearchAttrValue::Bool(true));
                assert_eq!(row.search_attributes.0.get(&name).cloned(), (!fraction).then_some(SearchAttrValue::Int(i64::from(number))));
            });
        }
    }

    #[tokio::test]
    async fn apply_persists_row_and_indexes() {
        let namespace_id = NamespaceId(Uuid::from_u128(1));
        let store = InMemoryVisibilityStore::default();
        store
            .register_attr(
                namespace_id,
                "CustomKeyword".to_string(),
                SearchAttrType::Keyword,
            )
            .await
            .unwrap();
        let sink = VisibilitySink::new(store.clone());
        let record =
            record_with_search_attr(namespace_id, SearchAttrValue::Keyword("blue".to_string()));

        sink.apply(&record, 0).await.unwrap();

        let row = store.get_row(record.run_key).await.unwrap();
        assert_eq!(row.workflow_id.0, "wf-1");
        assert_eq!(row.status, ExecutionStatus::Running);
        assert_eq!(row.memo.0["note"], Payload::new("hello"));

        let filter = CompiledFilter {
            archetype: None,
            expr: Some(FilterExpr::Compare {
                field: FieldRef::Custom {
                    name: "CustomKeyword".to_string(),
                    attr_id: AttrId(1),
                    attr_type: SearchAttrType::Keyword,
                },
                op: crate::types::CompareOp::Eq,
                value: crate::types::FilterValue::String("blue".to_string()),
            }),
        };
        let result = store
            .list_executions(
                namespace_id,
                &filter,
                SortOrder::Default,
                &PageBounds {
                    limit: 10,
                    after: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(result.rows.len(), 1);
    }

    #[tokio::test]
    async fn newer_snapshot_removes_omitted_search_attributes() {
        let namespace_id = NamespaceId(Uuid::from_u128(1));
        let store = InMemoryVisibilityStore::default();
        store
            .register_attr(
                namespace_id,
                "CustomKeyword".to_string(),
                SearchAttrType::Keyword,
            )
            .await
            .unwrap();
        let sink = VisibilitySink::new(store.clone());
        let first =
            record_with_search_attr(namespace_id, SearchAttrValue::Keyword("blue".to_string()));
        let mut second_context = context(namespace_id);
        second_context.search_attr_generation = 2;
        let second = ProjectionRecord {
            partition_id: first.partition_id,
            fanout: first.fanout,
            run_key: first.run_key,
            transition_seq: TransitionSeq(2),
            context: second_context,
        };

        sink.apply(&first, 0).await.unwrap();
        sink.apply(&second, 0).await.unwrap();

        let filter = CompiledFilter {
            archetype: None,
            expr: Some(FilterExpr::Compare {
                field: FieldRef::Custom {
                    name: "CustomKeyword".to_string(),
                    attr_id: AttrId(1),
                    attr_type: SearchAttrType::Keyword,
                },
                op: crate::types::CompareOp::Eq,
                value: crate::types::FilterValue::String("blue".to_string()),
            }),
        };
        let result = store
            .list_executions(
                namespace_id,
                &filter,
                SortOrder::Default,
                &PageBounds {
                    limit: 10,
                    after: None,
                },
            )
            .await
            .unwrap();
        assert!(result.rows.is_empty());
    }

    /// Build a projection record whose entire content is a deterministic
    /// function of its version `(authority_epoch, transition_seq)`.
    ///
    /// Because content depends only on the version, two records that tie on
    /// version are byte-identical, so "the newest version's image" is
    /// unambiguous regardless of apply order, retries, or ties — which is
    /// exactly the convergence target Properties 12 and 13 assert against.
    /// `transition_seq` selects the status from a table spanning open and
    /// terminal statuses, so a stale (older, possibly-open) snapshot applied
    /// after a newer terminal one must be rejected by the version gate, not
    /// allowed to reopen the row. `workflow_type`/`task_queue` derive from the
    /// run key (stable across an execution's versions), so the rollup
    /// dimensions partition executions the way a real producer would.
    fn record_for(
        run_key: RunKey,
        namespace_id: NamespaceId,
        authority_epoch: i64,
        seq: u64,
    ) -> ProjectionRecord {
        const STATUSES: [ExecutionStatus; 8] = [
            ExecutionStatus::Running,
            ExecutionStatus::Paused,
            ExecutionStatus::Completed,
            ExecutionStatus::Failed,
            ExecutionStatus::Cancelled,
            ExecutionStatus::Terminated,
            ExecutionStatus::ContinuedAsNew,
            ExecutionStatus::TimedOut,
        ];
        let status = STATUSES[(seq % 8) as usize];
        let h = run_key.0.as_u128();
        let business = format!("wf-{}", run_key.0);
        let start = OffsetDateTime::from_unix_timestamp(1_000).unwrap();
        let close = if status.is_open() {
            None
        } else {
            Some(OffsetDateTime::from_unix_timestamp(1_000 + seq as i64).unwrap())
        };
        let context = ProjectionContext {
            archetype_id: ArchetypeId::WORKFLOW,
            namespace_id,
            business_id: business.clone(),
            authority_epoch,
            status_keyword: crate::types::workflow_status_keyword(status),
            lifecycle_state: crate::types::workflow_lifecycle_state(status),
            workflow_id: WorkflowId(business.clone()),
            run_id: RunId(run_key.0),
            workflow_type: WorkflowType(format!("Type{}", h % 3)),
            task_queue: TaskQueueName(format!("queue-{}", h % 2)),
            execution_status: status,
            start_time: start,
            update_time: close.unwrap_or(start),
            execution_time: Some(start),
            close_time: close,
            history_length: seq as i64,
            execution_duration: None,
            state_transition_count: seq as i64,
            transition_count: seq as i64,
            history_size_bytes: 0,
            parent_workflow_id: None,
            parent_run_id: None,
            root_workflow_id: Some(WorkflowId(business)),
            root_run_id: Some(RunId(run_key.0)),
            search_attr_generation: seq,
            memo: Memo::default(),
            search_attributes: SearchAttributes::default(),
        };
        ProjectionRecord {
            partition_id: 0,
            fanout: 1,
            run_key,
            transition_seq: TransitionSeq(seq),
            context,
        }
    }

    /// Collapse a count result into a value→count map, dropping zero buckets.
    ///
    /// `accumulate_rollup` leaves a `0` counter behind when an execution leaves
    /// a status/type/queue bucket (the `-1` is not GC'd), whereas a fresh scan
    /// only reports buckets with live rows. Treating "absent" and "zero" as
    /// equal is the right comparison: both mean "no live execution here".
    fn nonzero_map(result: &CountResult) -> std::collections::BTreeMap<String, i64> {
        result
            .groups
            .iter()
            .filter(|g| g.count != 0)
            .map(|g| (g.value.clone(), g.count))
            .collect()
    }

    // Feature: chasm-foundation, Property 12: Monotonic snapshot apply.
    // For any interleaving/retry/out-of-order set of versioned snapshots for one
    // execution, the sink converges to the newest-version image and the stored
    // version never regresses — so a stale (older) snapshot can neither revert
    // the status nor reopen a closed execution.
    // **Validates: Requirements 10.3**
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]
        #[test]
        fn prop_monotonic_snapshot_apply(
            versions in proptest::collection::vec((0i64..3, 1u64..40), 1..12),
        ) {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async {
                let ns = NamespaceId(Uuid::from_u128(1));
                let run_key = RunKey(Uuid::from_u128(7));
                let store = InMemoryVisibilityStore::default();
                let sink = VisibilitySink::new(store.clone());

                // Apply each version in the generated (arbitrary) order, with
                // duplicates standing in for retries. After every apply the
                // stored row must equal the image of the highest version seen
                // so far — a step-wise non-regression invariant that also proves
                // final convergence on the last iteration.
                let mut applied_max: Option<(i64, u64)> = None;
                for &(epoch, seq) in &versions {
                    sink.apply(&record_for(run_key, ns, epoch, seq), 0)
                        .await
                        .unwrap();
                    applied_max = Some(match applied_max {
                        Some(m) => m.max((epoch, seq)),
                        None => (epoch, seq),
                    });
                    let (max_epoch, max_seq) = applied_max.unwrap();
                    let expected = record_for(run_key, ns, max_epoch, max_seq);
                    let row = store.get_row(run_key).await.unwrap();

                    prop_assert_eq!(row.authority_epoch, max_epoch);
                    prop_assert_eq!(row.source_transition_seq, TransitionSeq(max_seq));
                    prop_assert_eq!(row.status, expected.context.execution_status);
                    prop_assert_eq!(row.status_keyword, expected.context.status_keyword);
                    prop_assert_eq!(row.lifecycle_state, expected.context.lifecycle_state);
                    prop_assert_eq!(row.close_time, expected.context.close_time);
                    prop_assert_eq!(row.history_length, expected.context.history_length);
                    prop_assert_eq!(row.transition_count, expected.context.transition_count);
                }
                Ok(())
            })?;
        }
    }

    // Feature: chasm-foundation, Property 13: Idempotent rollups.
    // For any replayed/superseded/out-of-order stream of versioned snapshots
    // across many executions, the maintained striped rollup never double-counts:
    // for every dimension it equals a fresh rebuild scanned from the current
    // rows, and its total equals the live execution count.
    // **Validates: Requirements 10.8**
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]
        #[test]
        fn prop_rollup_idempotent_rebuildable(
            // (execution, authority_epoch, transition_seq) applied in order;
            // repeated triples model retries, arbitrary ordering models the
            // interleaving of independent executions' transitions.
            ops in proptest::collection::vec((0u128..5, 0i64..3, 1u64..30), 1..40),
        ) {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async {
                let ns = NamespaceId(Uuid::from_u128(1));
                let store = InMemoryVisibilityStore::default();
                let sink = VisibilitySink::new(store.clone());

                for &(exec, epoch, seq) in &ops {
                    let run_key = RunKey(Uuid::from_u128(exec + 1));
                    sink.apply(&record_for(run_key, ns, epoch, seq), 0)
                        .await
                        .unwrap();
                }

                for (dimension, group_by) in [
                    (
                        RollupDimension::ExecutionStatus,
                        GroupByField::System(crate::types::SystemField::ExecutionStatus),
                    ),
                    (
                        RollupDimension::WorkflowType,
                        GroupByField::System(crate::types::SystemField::WorkflowType),
                    ),
                    (
                        RollupDimension::TaskQueue,
                        GroupByField::System(crate::types::SystemField::TaskQueue),
                    ),
                ] {
                    let rollup = store
                        .count_from_rollup(ns, ArchetypeId::WORKFLOW, dimension)
                        .await
                        .unwrap();
                    let scan = store
                        .count_executions(ns, &CompiledFilter::default(), Some(group_by))
                        .await
                        .unwrap();
                    prop_assert_eq!(
                        nonzero_map(&rollup),
                        nonzero_map(&scan),
                        "maintained rollup must equal the rebuild for {:?}",
                        dimension
                    );
                    // Every live row falls in exactly one bucket of a
                    // partitioning dimension, so the rollup total equals the
                    // scanned live count.
                    let live: i64 = scan.groups.iter().map(|g| g.count).sum();
                    let rollup_total: i64 =
                        rollup.groups.iter().filter(|g| g.count != 0).map(|g| g.count).sum();
                    prop_assert_eq!(rollup_total, live);
                }
                Ok(())
            })?;
        }
    }

    // Feature: temporal-ui-support, Property 11: visibility tombstone monotonicity
    // A deletion is a retained version fence: older snapshots and duplicate
    // delivery cannot resurrect query, index, or rollup membership.
    // **Validates: Requirements 9.5**
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]
        #[test]
        fn prop_visibility_tombstone_monotonicity(
            delivery in proptest::collection::vec(0u8..4, 0..16),
            delete_position in 0usize..20,
        ) {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async {
                let namespace_id = NamespaceId(Uuid::from_u128(1));
                let store = InMemoryVisibilityStore::default();
                store
                    .register_attr(
                        namespace_id,
                        "CustomKeyword".to_string(),
                        SearchAttrType::Keyword,
                    )
                    .await
                    .unwrap();
                let sink = VisibilitySink::new(store.clone());

                let first = record_with_search_attr(
                    namespace_id,
                    SearchAttrValue::Keyword("blue".to_string()),
                );
                let mut second = first.clone();
                second.transition_seq = TransitionSeq(2);
                second.context.transition_count = 2;
                second.context.state_transition_count = 2;
                second.context.search_attr_generation = 2;

                let mut tombstone = second.clone();
                tombstone.transition_seq = TransitionSeq(3);
                tombstone.context.lifecycle_state = VisibilityLifecycleState::Deleted;
                tombstone.context.execution_status = ExecutionStatus::Terminated;
                tombstone.context.status_keyword = "Terminated".to_string();
                tombstone.context.close_time = Some(
                    OffsetDateTime::from_unix_timestamp(20).unwrap(),
                );
                tombstone.context.update_time =
                    OffsetDateTime::from_unix_timestamp(20).unwrap();
                tombstone.context.transition_count = 3;
                tombstone.context.state_transition_count = 3;
                tombstone.context.search_attr_generation = 3;
                tombstone.context.memo = Memo::default();
                tombstone.context.search_attributes = SearchAttributes::default();

                // Establish the pre-delete index/rollup membership, then deliver
                // arbitrary stale snapshots, retries, and the tombstone in a
                // generated order. The explicit final retry proves convergence
                // even when the generated position precedes every stale record.
                sink.apply(&first, 0).await.unwrap();
                let mut delivery = delivery.clone();
                delivery.insert(delete_position.min(delivery.len()), 2);
                for item in delivery {
                    let record = match item {
                        0 => &first,
                        1 => &second,
                        2 => &tombstone,
                        _ => &tombstone,
                    };
                    sink.apply(record, 0).await.unwrap();
                }
                sink.apply(&tombstone, 0).await.unwrap();
                sink.apply(&first, 0).await.unwrap();

                let row = store.get_row(first.run_key).await.unwrap();
                prop_assert_eq!(row.lifecycle_state, VisibilityLifecycleState::Deleted);
                prop_assert_eq!(row.source_transition_seq, TransitionSeq(3));
                prop_assert!(row.search_attributes.0.is_empty());

                let page = PageBounds { limit: 10, after: None };
                let filter = CompiledFilter::default();
                let listed = store
                    .list_executions(namespace_id, &filter, SortOrder::Default, &page)
                    .await
                    .unwrap();
                prop_assert!(listed.rows.is_empty());
                let counted = store
                    .count_executions(namespace_id, &filter, None)
                    .await
                    .unwrap();
                prop_assert_eq!(counted.total_count, 0);
                let grouped = store
                    .count_executions(
                        namespace_id,
                        &filter,
                        Some(GroupByField::System(
                            crate::types::SystemField::ExecutionStatus,
                        )),
                    )
                    .await
                    .unwrap();
                prop_assert_eq!(grouped.total_count, 0);
                prop_assert!(grouped.groups.is_empty());
                for dimension in [
                    RollupDimension::ExecutionStatus,
                    RollupDimension::WorkflowType,
                    RollupDimension::TaskQueue,
                ] {
                    let rollup = store
                        .count_from_rollup(
                            namespace_id,
                            ArchetypeId::WORKFLOW,
                            dimension,
                        )
                        .await
                        .unwrap();
                    prop_assert_eq!(rollup.total_count, 0);
                    prop_assert!(nonzero_map(&rollup).is_empty());
                }

                // A newer visible probe with no attributes makes stale index
                // residue observable. If deletion had only hidden the row, the
                // CustomKeyword filter would incorrectly match this probe.
                let mut probe = tombstone.clone();
                probe.transition_seq = TransitionSeq(4);
                probe.context.lifecycle_state = VisibilityLifecycleState::Open;
                probe.context.execution_status = ExecutionStatus::Running;
                probe.context.status_keyword = "Running".to_string();
                probe.context.close_time = None;
                probe.context.transition_count = 4;
                probe.context.state_transition_count = 4;
                probe.context.search_attr_generation = 4;
                sink.apply(&probe, 0).await.unwrap();
                let indexed_filter = CompiledFilter {
                    archetype: None,
                    expr: Some(FilterExpr::Compare {
                        field: FieldRef::Custom {
                            name: "CustomKeyword".to_string(),
                            attr_id: AttrId(1),
                            attr_type: SearchAttrType::Keyword,
                        },
                        op: crate::types::CompareOp::Eq,
                        value: crate::types::FilterValue::String("blue".to_string()),
                    }),
                };
                let indexed = store
                    .list_executions(
                        namespace_id,
                        &indexed_filter,
                        SortOrder::Default,
                        &page,
                    )
                    .await
                    .unwrap();
                prop_assert!(indexed.rows.is_empty());
                Ok(())
            })?;
        }
    }
}
