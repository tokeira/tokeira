//! Fault boundaries are tested against real memory state and counted delegation.
use super::*;
use crate::{InMemoryVisibilityStore, QuerySurface, VisibilitySink, compile_query};
use std::{
    future::Future,
    io::ErrorKind,
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};
use time::OffsetDateTime;
use tokeira_storage::{
    ProjectionContext,
    test_hooks::{
        StoreCall, StoreCompletion, StoreDecision, StoreFault, TaskIdentity, TaskKey,
        repository::StoreHookError,
    },
};
use tokeira_types::*;
use uuid::Uuid;

const FAULTS: [StoreFault; 3] = [
    StoreFault::SerializationConflict,
    StoreFault::TimeoutBeforeApply,
    StoreFault::AmbiguousAfterApply,
];
#[derive(Debug, Default)]
struct Hook {
    decision: Mutex<Option<StoreFault>>,
    records: Mutex<Vec<(StoreCall, StoreCompletion)>>,
}
#[async_trait]
impl StoreHook for Hook {
    async fn before(&self, _: &StoreCall) -> StoreDecision {
        self.decision
            .lock()
            .unwrap()
            .take()
            .map_or(StoreDecision::Apply, StoreDecision::Fault)
    }
    fn after(&self, call: &StoreCall, result: &StoreCompletion) {
        self.records
            .lock()
            .unwrap()
            .push((call.clone(), result.clone()));
    }
    fn synchronous(&self, _: &StoreCall, _: &StoreCompletion) {
        panic!("no synchronous visibility methods");
    }
}
async fn scoped<T>(future: impl Future<Output = T>) -> T {
    TaskIdentity::new(TaskKey::root("visibility"))
        .scope(future)
        .await
}
#[derive(Debug, Default, Clone)]
struct Probe {
    inner: InMemoryVisibilityStore,
    calls: Arc<AtomicUsize>,
}
#[async_trait]
impl VisibilityStore for Probe {
    async fn upsert_snapshot(&self, snapshot: &VisibilitySnapshot) -> Result<()> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.inner.upsert_snapshot(snapshot).await
    }
    async fn upsert_execution(&self, row: &ExecutionRow) -> Result<()> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.inner.upsert_execution(row).await
    }
    async fn apply_deletion(&self, tombstone: &ProjectionRecord) -> Result<()> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.inner.apply_deletion(tombstone).await
    }
    async fn upsert_search_attr_index(
        &self,
        run_key: tokeira_types::RunKey,
        namespace_id: tokeira_types::NamespaceId,
        attr_id: AttrId,
        attr_type: SearchAttrType,
        value: &tokeira_types::SearchAttrValue,
    ) -> Result<()> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.inner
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
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.inner
            .remove_search_attr_index(run_key, namespace_id, attr_id, attr_type)
            .await
    }
    async fn accumulate_rollup(&self, entries: &[RollupDelta]) -> Result<()> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.inner.accumulate_rollup(entries).await
    }
    async fn list_executions(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        filter: &CompiledFilter,
        sort: SortOrder,
        page: &PageBounds,
    ) -> Result<ListResult> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.inner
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
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.inner
            .list_component_executions(namespace_id, filter, sort, page)
            .await
    }
    async fn count_executions(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        filter: &CompiledFilter,
        group_by: Option<GroupByField>,
    ) -> Result<CountResult> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.inner
            .count_executions(namespace_id, filter, group_by)
            .await
    }
    async fn count_from_rollup(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        archetype_id: tokeira_types::ArchetypeId,
        dimension: RollupDimension,
    ) -> Result<CountResult> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.inner
            .count_from_rollup(namespace_id, archetype_id, dimension)
            .await
    }
    fn division_attr_id(&self, namespace_id: NamespaceId) -> AttrId {
        self.inner.division_attr_id(namespace_id)
    }
    async fn resolve_attr(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        name: &str,
    ) -> Result<Option<AttrDescriptor>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.inner.resolve_attr(namespace_id, name).await
    }
    async fn register_attr(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        name: String,
        attr_type: SearchAttrType,
    ) -> Result<AttrId> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.inner
            .register_attr(namespace_id, name, attr_type)
            .await
    }
    async fn registered_attrs(
        &self,
        namespace_id: tokeira_types::NamespaceId,
    ) -> Result<Vec<(String, SearchAttrType)>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.inner.registered_attrs(namespace_id).await
    }
    async fn unregister_attrs(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        names: &[String],
    ) -> Result<()> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.inner.unregister_attrs(namespace_id, names).await
    }
    async fn get_row(&self, run_key: tokeira_types::RunKey) -> Option<ExecutionRow> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.inner.get_row(run_key).await
    }
}
#[tokio::test]
async fn workflow_defaults_compile_without_registry_reads() {
    let ns = NamespaceId(Uuid::from_u128(1));
    let store = Probe::default();
    let id = store.division_attr_id(ns);
    for registered in [false, true] {
        if registered {
            let assigned = store
                .inner
                .register_attr(ns, NAMESPACE_DIVISION.into(), SearchAttrType::Keyword)
                .await
                .unwrap();
            assert_eq!(assigned, id);
        }
        for query in [None, Some(""), Some("GROUP BY ExecutionStatus")] {
            let mut compiled = compile_query(query, ns, &store, QuerySurface::Workflow)
                .await
                .unwrap();
            compiled.filter.archetype = Some(ArchetypeId::WORKFLOW);
            assert_eq!(compiled.filter.default_division_id(), Some(id));
            assert_eq!(store.calls.load(Ordering::SeqCst), 0);
        }
    }
    // An explicitly named attribute still goes through the registry.
    compile_query(
        Some("TemporalNamespaceDivision = 'd'"),
        ns,
        &store,
        QuerySurface::Workflow,
    )
    .await
    .unwrap();
    assert_eq!(store.calls.load(Ordering::SeqCst), 1);
}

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

fn record() -> ProjectionRecord {
    ProjectionRecord {
        partition_id: 0,
        fanout: 1,
        run_key: RunKey(Uuid::from_u128(3)),
        transition_seq: TransitionSeq(1),
        context: context(NamespaceId(Uuid::from_u128(1))),
    }
}
async fn invoke(store: &impl VisibilityStore, method: &str) -> Result<()> {
    let record = record();
    let row = ExecutionRow::from_projection_record(&record);
    let ns = row.namespace_id;
    let filter = CompiledFilter::default();
    let page = PageBounds {
        limit: 10,
        after: None,
    };
    match method {
        "upsert_snapshot" => store.upsert_snapshot(&row.to_snapshot()).await,
        "upsert_execution" => store.upsert_execution(&row).await,
        "apply_deletion" => {
            let mut record = record;
            record.context.lifecycle_state = VisibilityLifecycleState::Deleted;
            store.apply_deletion(&record).await
        }
        "upsert_search_attr_index" => {
            store
                .upsert_search_attr_index(
                    row.run_key,
                    ns,
                    AttrId(1),
                    SearchAttrType::Keyword,
                    &SearchAttrValue::Keyword("value".into()),
                )
                .await
        }
        "remove_search_attr_index" => {
            store
                .remove_search_attr_index(row.run_key, ns, AttrId(1), SearchAttrType::Keyword)
                .await
        }
        "accumulate_rollup" => {
            store
                .accumulate_rollup(&[RollupDelta {
                    namespace_id: ns,
                    archetype_id: ArchetypeId::WORKFLOW,
                    dimension: RollupDimension::ExecutionStatus,
                    value: "Running".into(),
                    stripe: 0,
                    delta: 1,
                }])
                .await
        }
        "list_executions" => store
            .list_executions(ns, &filter, SortOrder::Default, &page)
            .await
            .map(|_| ()),
        "list_component_executions" => store
            .list_component_executions(ns, &filter, SortOrder::Default, &page)
            .await
            .map(|_| ()),
        "count_executions" => store.count_executions(ns, &filter, None).await.map(|_| ()),
        "count_from_rollup" => store
            .count_from_rollup(ns, ArchetypeId::WORKFLOW, RollupDimension::ExecutionStatus)
            .await
            .map(|_| ()),
        "resolve_attr" => store.resolve_attr(ns, "Custom").await.map(|_| ()),
        "registered_attrs" => store.registered_attrs(ns).await.map(|_| ()),
        "unregister_attrs" => store.unregister_attrs(ns, &["Custom".into()]).await,
        "register_attr" => store
            .register_attr(ns, "Custom".into(), SearchAttrType::Keyword)
            .await
            .map(|_| ()),
        _ => panic!("unknown method"),
    }
}
fn assert_error(error: &anyhow::Error, fault: StoreFault) {
    let error = error
        .downcast_ref::<sqlx::Error>()
        .expect("SQLx error preserved");
    match (fault, error) {
        (StoreFault::SerializationConflict, sqlx::Error::Database(error)) => {
            assert_eq!(error.code().as_deref(), Some("40001"))
        }
        (StoreFault::TimeoutBeforeApply, sqlx::Error::Io(error)) => {
            assert_eq!(error.kind(), ErrorKind::TimedOut)
        }
        (StoreFault::AmbiguousAfterApply, sqlx::Error::Io(error)) => {
            assert_eq!(error.kind(), ErrorKind::ConnectionReset)
        }
        pair => panic!("wrong error shape: {pair:?}"),
    }
}
#[tokio::test]
async fn every_visibility_fault_preserves_backend_shape_and_delegation_count() {
    for method in [
        "upsert_snapshot",
        "upsert_execution",
        "apply_deletion",
        "upsert_search_attr_index",
        "remove_search_attr_index",
        "accumulate_rollup",
        "list_executions",
        "list_component_executions",
        "count_executions",
        "count_from_rollup",
        "resolve_attr",
        "register_attr",
        "registered_attrs",
        "unregister_attrs",
    ] {
        for fault in FAULTS {
            let hook = Arc::new(Hook::default());
            *hook.decision.lock().unwrap() = Some(fault);
            let probe = Probe::default();
            let store = HookedVisibility::new(probe.clone(), hook.clone());
            let error = scoped(invoke(&store, method)).await.unwrap_err();
            {
                let records = hook.records.lock().unwrap();
                assert_eq!(records.len(), 1);
                let (call, result) = &records[0];
                let invalid =
                    call.access == StoreAccess::Read && fault != StoreFault::TimeoutBeforeApply;
                if invalid {
                    assert!(error.is::<StoreHookError>());
                    assert_eq!(result.outcome, StoreOutcome::Refused);
                } else {
                    assert_error(&error, fault);
                    assert_eq!(result.fault, Some(fault));
                }
                assert_eq!(
                    probe.calls.load(Ordering::SeqCst),
                    usize::from(!invalid && fault == StoreFault::AmbiguousAfterApply),
                    "{method}/{fault:?}"
                );
                assert!(result.applied_runs.is_empty());
            }
            if fault != StoreFault::AmbiguousAfterApply {
                assert!(probe.inner.get_row(record().run_key).await.is_none());
            }
        }
    }
}
#[tokio::test]
async fn get_row_timeout_matches_hidden_dsql_failure() {
    let probe = Probe::default();
    probe
        .inner
        .upsert_execution(&ExecutionRow::from_projection_record(&record()))
        .await
        .unwrap();
    let hook = Arc::new(Hook::default());
    *hook.decision.lock().unwrap() = Some(StoreFault::TimeoutBeforeApply);
    let store = HookedVisibility::new(probe.clone(), hook.clone());
    assert!(scoped(store.get_row(record().run_key)).await.is_none());
    assert_eq!(probe.calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        hook.records.lock().unwrap()[0].1.outcome,
        StoreOutcome::Error
    );
    assert!(scoped(store.get_row(record().run_key)).await.is_some());
}
#[tokio::test]
async fn get_row_refuses_invalid_faults_before_backend_access() {
    for fault in [
        StoreFault::SerializationConflict,
        StoreFault::AmbiguousAfterApply,
    ] {
        let probe = Probe::default();
        let hook = Arc::new(Hook::default());
        *hook.decision.lock().unwrap() = Some(fault);
        let store = HookedVisibility::new(probe.clone(), hook.clone());
        assert!(
            tokio::spawn(async move { scoped(store.get_row(record().run_key)).await })
                .await
                .unwrap_err()
                .is_panic()
        );
        assert_eq!(probe.calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            hook.records.lock().unwrap()[0].1.outcome,
            StoreOutcome::Refused
        );
    }
}
#[tokio::test]
async fn sink_faults_apply_once_and_retry_keeps_rows_and_rollups() {
    for fault in FAULTS {
        let raw = InMemoryVisibilityStore::default();
        let hook = Arc::new(Hook::default());
        *hook.decision.lock().unwrap() = Some(fault);
        let sink = HookedVisibility::new(VisibilitySink::new(raw.clone()), hook.clone());
        let record = record();
        let error = scoped(sink.apply(&record, 0)).await.unwrap_err();
        assert_error(&error, fault);
        assert_eq!(
            raw.get_row(record.run_key).await.is_some(),
            fault == StoreFault::AmbiguousAfterApply
        );
        assert_eq!(
            scoped(sink.apply(&record, 0)).await.unwrap(),
            if fault == StoreFault::AmbiguousAfterApply {
                ApplyOutcome::Current
            } else {
                ApplyOutcome::Advanced
            }
        );
        let row = raw.get_row(record.run_key).await.unwrap();
        let counts = raw
            .count_from_rollup(
                record.context.namespace_id,
                ArchetypeId::WORKFLOW,
                RollupDimension::ExecutionStatus,
            )
            .await
            .unwrap();
        assert_eq!(counts.total_count, 1);
        assert_eq!(
            scoped(sink.apply(&record, 0)).await.unwrap(),
            ApplyOutcome::Current
        );
        assert_eq!(raw.get_row(record.run_key).await.unwrap(), row);
        assert_eq!(
            raw.count_from_rollup(
                record.context.namespace_id,
                ArchetypeId::WORKFLOW,
                RollupDimension::ExecutionStatus
            )
            .await
            .unwrap(),
            counts
        );
        let records = hook.records.lock().unwrap();
        assert_eq!(records.len(), 3);
        assert!(
            records
                .iter()
                .all(|(call, _)| call.repository == "ProjectionSink")
        );
        assert_eq!(
            records
                .iter()
                .filter(|(_, result)| result.outcome == StoreOutcome::Applied)
                .count(),
            1
        );
    }
}

#[derive(Debug, Default)]
struct ParkingHook {
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}
#[async_trait]
impl StoreHook for ParkingHook {
    async fn before(&self, _: &StoreCall) -> StoreDecision {
        self.entered.notify_one();
        self.release.notified().await;
        StoreDecision::Apply
    }
    fn after(&self, _: &StoreCall, _: &StoreCompletion) {}
    fn synchronous(&self, _: &StoreCall, _: &StoreCompletion) {
        panic!("async boundary")
    }
}
#[tokio::test]
async fn parking_precedes_every_inner_visibility_lock() {
    let raw = InMemoryVisibilityStore::default();
    let hook = Arc::new(ParkingHook::default());
    let sink = HookedVisibility::new(VisibilitySink::new(raw.clone()), hook.clone());
    let task = tokio::spawn(async move { scoped(sink.apply(&record(), 0)).await });
    hook.entered.notified().await;
    assert!(raw.get_row(record().run_key).await.is_none());
    raw.register_attr(
        record().context.namespace_id,
        "Other".into(),
        SearchAttrType::Keyword,
    )
    .await
    .unwrap();
    hook.release.notify_one();
    assert_eq!(task.await.unwrap().unwrap(), ApplyOutcome::Advanced);
}
