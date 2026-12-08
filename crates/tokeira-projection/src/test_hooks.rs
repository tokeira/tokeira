//! Visibility boundaries matching the DSQL trait operations.
//!
//! A sink apply is one operation, including its internal row, index and rollup
//! calls. Wrap the query handle and the sink around separate raw-store clones;
//! wrapping the sink's inner store would invent extra DSQL operation boundaries.
//! DSQL propagates SQLx errors from writes (dsql_store.rs:517–619,813–868), reads
//! (630–800), and exhausted apply retries (270–298,900–952). Its inherited
//! upsert_snapshot delegates to upsert_execution (store.rs:20–24). No method has
//! a typed serialization conflict. get_row alone hides transport errors as None
//! (dsql_store.rs:871–890); invalid hook decisions still panic as fixture errors.

use crate::{ApplyOutcome, ProjectionSink, VisibilityStore, types::*};
use anyhow::Result;
use async_trait::async_trait;
use std::sync::Arc;
use tokeira_storage::{
    ProjectionRecord,
    test_hooks::{
        ResourceKey, StoreAccess, StoreHook, StoreOutcome, WriteDomain,
        repository::{HookedRepository, applied, backend_fault, completion},
    },
};

/// A fixture-owned visibility query store or sink; the raw inner store is never
/// instrumented again during a sink apply. Synchronous methods: none.
#[derive(Clone, Debug)]
pub struct HookedVisibility<S> {
    inner: S,
    boundary: HookedRepository<()>,
}
impl<S> HookedVisibility<S> {
    /// Retain the stack's hook without global registration.
    pub fn new(inner: S, hook: Arc<dyn StoreHook>) -> Self {
        Self {
            inner,
            boundary: HookedRepository::new((), hook),
        }
    }
}
fn named(domain: &str, key: impl Into<String>) -> ResourceKey {
    ResourceKey::Named {
        domain: domain.into(),
        key: key.into(),
    }
}
#[async_trait]
impl<S: VisibilityStore> VisibilityStore for HookedVisibility<S> {
    async fn upsert_snapshot(&self, snapshot: &VisibilitySnapshot) -> Result<()> {
        let call = self.boundary.call(
            "VisibilityStore",
            "upsert_snapshot",
            StoreAccess::Write(vec![WriteDomain::Projections]),
            vec![
                ResourceKey::Run(snapshot.run_key),
                ResourceKey::Namespace(snapshot.namespace_id),
            ],
        )?;
        self.boundary
            .invoke(
                call,
                self.inner.upsert_snapshot(snapshot),
                applied,
                backend_fault,
            )
            .await
    }
    async fn upsert_execution(&self, row: &ExecutionRow) -> Result<()> {
        let call = self.boundary.call(
            "VisibilityStore",
            "upsert_execution",
            StoreAccess::Write(vec![WriteDomain::Projections]),
            vec![
                ResourceKey::Run(row.run_key),
                ResourceKey::Namespace(row.namespace_id),
            ],
        )?;
        self.boundary
            .invoke(
                call,
                self.inner.upsert_execution(row),
                applied,
                backend_fault,
            )
            .await
    }
    async fn apply_deletion(&self, tombstone: &ProjectionRecord) -> Result<()> {
        let call = self.boundary.call(
            "VisibilityStore",
            "apply_deletion",
            StoreAccess::Write(vec![WriteDomain::Projections]),
            vec![
                ResourceKey::Run(tombstone.run_key),
                ResourceKey::Namespace(tombstone.context.namespace_id),
            ],
        )?;
        self.boundary
            .invoke(
                call,
                self.inner.apply_deletion(tombstone),
                applied,
                backend_fault,
            )
            .await
    }
    async fn upsert_search_attr_index(
        &self,
        run_key: tokeira_types::RunKey,
        namespace_id: tokeira_types::NamespaceId,
        attr_id: AttrId,
        attr_type: SearchAttrType,
        value: &tokeira_types::SearchAttrValue,
    ) -> Result<()> {
        let call = self.boundary.call(
            "VisibilityStore",
            "upsert_search_attr_index",
            StoreAccess::Write(vec![WriteDomain::Projections]),
            vec![
                ResourceKey::Run(run_key),
                ResourceKey::Namespace(namespace_id),
                named("search-attribute-id", attr_id.0.to_string()),
            ],
        )?;
        self.boundary
            .invoke(
                call,
                self.inner.upsert_search_attr_index(
                    run_key,
                    namespace_id,
                    attr_id,
                    attr_type,
                    value,
                ),
                applied,
                backend_fault,
            )
            .await
    }
    async fn remove_search_attr_index(
        &self,
        run_key: tokeira_types::RunKey,
        namespace_id: tokeira_types::NamespaceId,
        attr_id: AttrId,
        attr_type: SearchAttrType,
    ) -> Result<()> {
        let call = self.boundary.call(
            "VisibilityStore",
            "remove_search_attr_index",
            StoreAccess::Write(vec![WriteDomain::Projections]),
            vec![
                ResourceKey::Run(run_key),
                ResourceKey::Namespace(namespace_id),
                named("search-attribute-id", attr_id.0.to_string()),
            ],
        )?;
        self.boundary
            .invoke(
                call,
                self.inner
                    .remove_search_attr_index(run_key, namespace_id, attr_id, attr_type),
                applied,
                backend_fault,
            )
            .await
    }
    async fn accumulate_rollup(&self, entries: &[RollupDelta]) -> Result<()> {
        let call = self.boundary.call(
            "VisibilityStore",
            "accumulate_rollup",
            StoreAccess::Write(vec![WriteDomain::Projections]),
            std::iter::once(named("visibility-rollups", "all"))
                .chain(entries.iter().map(|entry| {
                    named(
                        "visibility-rollup",
                        format!(
                            "{}/{}/{:?}/{}/{}",
                            entry.namespace_id.0,
                            entry.archetype_id.0,
                            entry.dimension,
                            entry.value,
                            entry.stripe
                        ),
                    )
                }))
                .collect(),
        )?;
        self.boundary
            .invoke(
                call,
                self.inner.accumulate_rollup(entries),
                applied,
                backend_fault,
            )
            .await
    }
    async fn list_executions(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        filter: &CompiledFilter,
        sort: SortOrder,
        page: &PageBounds,
    ) -> Result<ListResult> {
        let call = self.boundary.call(
            "VisibilityStore",
            "list_executions",
            StoreAccess::Read,
            vec![ResourceKey::Namespace(namespace_id)],
        )?;
        self.boundary
            .invoke(
                call,
                self.inner.list_executions(namespace_id, filter, sort, page),
                applied,
                backend_fault,
            )
            .await
    }
    async fn list_component_executions(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        filter: &CompiledFilter,
        sort: SortOrder,
        page: &PageBounds,
    ) -> Result<ListResult> {
        let call = self.boundary.call(
            "VisibilityStore",
            "list_component_executions",
            StoreAccess::Read,
            vec![ResourceKey::Namespace(namespace_id)],
        )?;
        self.boundary
            .invoke(
                call,
                self.inner
                    .list_component_executions(namespace_id, filter, sort, page),
                applied,
                backend_fault,
            )
            .await
    }
    async fn count_executions(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        filter: &CompiledFilter,
        group_by: Option<GroupByField>,
    ) -> Result<CountResult> {
        let call = self.boundary.call(
            "VisibilityStore",
            "count_executions",
            StoreAccess::Read,
            vec![ResourceKey::Namespace(namespace_id)],
        )?;
        self.boundary
            .invoke(
                call,
                self.inner.count_executions(namespace_id, filter, group_by),
                applied,
                backend_fault,
            )
            .await
    }
    async fn count_from_rollup(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        archetype_id: tokeira_types::ArchetypeId,
        dimension: RollupDimension,
    ) -> Result<CountResult> {
        let call = self.boundary.call(
            "VisibilityStore",
            "count_from_rollup",
            StoreAccess::Read,
            vec![
                ResourceKey::Namespace(namespace_id),
                named(
                    "visibility-rollup-dimension",
                    format!("{}/{dimension:?}", archetype_id.0),
                ),
            ],
        )?;
        self.boundary
            .invoke(
                call,
                self.inner
                    .count_from_rollup(namespace_id, archetype_id, dimension),
                applied,
                backend_fault,
            )
            .await
    }
    async fn resolve_attr(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        name: &str,
    ) -> Result<Option<AttrDescriptor>> {
        let call = self.boundary.call(
            "VisibilityStore",
            "resolve_attr",
            StoreAccess::Read,
            vec![
                ResourceKey::Namespace(namespace_id),
                named("search-attribute", name),
            ],
        )?;
        self.boundary
            .invoke(
                call,
                self.inner.resolve_attr(namespace_id, name),
                applied,
                backend_fault,
            )
            .await
    }
    async fn register_attr(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        name: String,
        attr_type: SearchAttrType,
    ) -> Result<AttrId> {
        let call = self.boundary.call(
            "VisibilityStore",
            "register_attr",
            StoreAccess::Write(vec![WriteDomain::Projections]),
            vec![
                ResourceKey::Namespace(namespace_id),
                named("search-attribute", &name),
            ],
        )?;
        self.boundary
            .invoke(
                call,
                self.inner.register_attr(namespace_id, name, attr_type),
                applied,
                backend_fault,
            )
            .await
    }
    async fn get_row(&self, run_key: tokeira_types::RunKey) -> Option<ExecutionRow> {
        let call = self
            .boundary
            .call(
                "VisibilityStore",
                "get_row",
                StoreAccess::Read,
                vec![ResourceKey::Run(run_key)],
            )
            .expect("visibility observation requires a task scope");
        self.boundary
            .invoke(
                call,
                async { Ok(self.inner.get_row(run_key).await) },
                applied,
                |_| Ok(None),
            )
            .await
            .expect("invalid fault for visibility observation")
    }
}
#[async_trait]
impl<S: ProjectionSink> ProjectionSink for HookedVisibility<S> {
    async fn apply(&self, record: &ProjectionRecord, partition_id: u32) -> Result<ApplyOutcome> {
        let call = self.boundary.call(
            "ProjectionSink",
            "apply",
            StoreAccess::Write(vec![WriteDomain::Projections]),
            vec![
                ResourceKey::Run(record.run_key),
                ResourceKey::Namespace(record.context.namespace_id),
                named("projection-partition", partition_id.to_string()),
            ],
        )?;
        self.boundary
            .invoke(
                call,
                self.inner.apply(record, partition_id),
                |outcome| {
                    completion(match outcome {
                        ApplyOutcome::Advanced => StoreOutcome::Applied,
                        ApplyOutcome::Current => StoreOutcome::Duplicate,
                    })
                },
                backend_fault,
            )
            .await
    }

    /// One operation for the whole call, over every image's run, namespace and
    /// partition: the DSQL store answers the call in transactions its images
    /// share, so a fault at this boundary fails every image in it.
    async fn apply_many(&self, records: &[ProjectionRecord]) -> Vec<Result<ApplyOutcome>> {
        let resources = records
            .iter()
            .flat_map(|record| {
                [
                    ResourceKey::Run(record.run_key),
                    ResourceKey::Namespace(record.context.namespace_id),
                    named("projection-partition", record.partition_id.to_string()),
                ]
            })
            .collect();
        let call = match self.boundary.call(
            "ProjectionSink",
            "apply_many",
            StoreAccess::Write(vec![WriteDomain::Projections]),
            resources,
        ) {
            Ok(call) => call,
            Err(error) => return failed_each(records, &error),
        };
        match self
            .boundary
            .invoke(
                call,
                async { Ok(self.inner.apply_many(records).await) },
                |outcomes| {
                    completion(
                        if outcomes
                            .iter()
                            .any(|outcome| matches!(outcome, Ok(ApplyOutcome::Advanced)))
                        {
                            StoreOutcome::Applied
                        } else {
                            StoreOutcome::Duplicate
                        },
                    )
                },
                backend_fault,
            )
            .await
        {
            Ok(outcomes) => outcomes,
            Err(error) => failed_each(records, &error),
        }
    }
}

/// `error` as every record's answer, for a failure of the call as a whole.
fn failed_each(records: &[ProjectionRecord], error: &anyhow::Error) -> Vec<Result<ApplyOutcome>> {
    records
        .iter()
        .map(|_| Err(anyhow::anyhow!("{error:#}")))
        .collect()
}
#[cfg(test)]
mod tests;
