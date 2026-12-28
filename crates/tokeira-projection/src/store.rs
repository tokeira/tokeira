//! Visibility storage keeps projection images independent of the names operators
//! make available to queries. Only the active registry admits new requests.

use anyhow::Result;
use async_trait::async_trait;
use tokeira_storage::ProjectionRecord;
use tokeira_types::{ArchetypeId, NamespaceId, RunKey, SearchAttrValue};

use crate::types::{
    AttrDescriptor, AttrId, CompiledFilter, CountResult, ExecutionRow, GroupByField, ListResult,
    PageBounds, RollupDelta, RollupDimension, SearchAttrType, SortOrder, VisibilitySnapshot,
};

#[async_trait]
pub trait VisibilityStore: Send + Sync {
    /// Apply a complete versioned visibility image.
    ///
    /// Stores that understand the generalized CHASM visibility schema should
    /// persist the snapshot directly and enforce `(authority_epoch,
    /// source_transition_seq)` monotonicity. The default mirrors workflow
    /// snapshots into the legacy workflow row shape so older stores remain
    /// usable while task 23 migrates them.
    async fn upsert_snapshot(&self, snapshot: &VisibilitySnapshot) -> Result<()> {
        if let Some(row) = ExecutionRow::from_workflow_snapshot(snapshot) {
            self.upsert_execution(&row).await?;
        }
        Ok(())
    }
    async fn upsert_execution(&self, row: &ExecutionRow) -> Result<()>;
    /// Apply a versioned deletion tombstone while retaining its high-water mark.
    ///
    /// A physical delete would allow an older delayed snapshot to recreate the
    /// visibility row. Implementations therefore remove query indexes and rollup
    /// membership but preserve the `Deleted` row for version fencing.
    async fn apply_deletion(&self, tombstone: &ProjectionRecord) -> Result<()>;
    async fn upsert_search_attr_index(
        &self,
        run_key: RunKey,
        namespace_id: NamespaceId,
        attr_id: AttrId,
        attr_type: SearchAttrType,
        value: &SearchAttrValue,
    ) -> Result<()>;
    async fn remove_search_attr_index(
        &self,
        run_key: RunKey,
        namespace_id: NamespaceId,
        attr_id: AttrId,
        attr_type: SearchAttrType,
    ) -> Result<()>;
    async fn accumulate_rollup(&self, entries: &[RollupDelta]) -> Result<()>;

    async fn list_executions(
        &self,
        namespace_id: NamespaceId,
        filter: &CompiledFilter,
        sort: SortOrder,
        page: &PageBounds,
    ) -> Result<ListResult>;
    /// Read generic component rows with their complete typed attribute images.
    /// Implementations that store attributes separately must hydrate them in the
    /// same transaction snapshot as the rows, so versions and values cannot tear.
    async fn list_component_executions(
        &self,
        namespace_id: NamespaceId,
        filter: &CompiledFilter,
        sort: SortOrder,
        page: &PageBounds,
    ) -> Result<ListResult> {
        self.list_executions(namespace_id, filter, sort, page).await
    }
    async fn count_executions(
        &self,
        namespace_id: NamespaceId,
        filter: &CompiledFilter,
        group_by: Option<GroupByField>,
    ) -> Result<CountResult>;
    async fn count_from_rollup(
        &self,
        namespace_id: NamespaceId,
        archetype_id: ArchetypeId,
        dimension: RollupDimension,
    ) -> Result<CountResult>;

    /// The ID registration assigns to the predefined division keyword, even
    /// before registration. The implicit filter on every ordinary workflow
    /// query needs this ID without a registry read. No other attribute in
    /// the namespace may use it.
    fn division_attr_id(&self, namespace_id: NamespaceId) -> AttrId;

    async fn resolve_attr(
        &self,
        namespace_id: NamespaceId,
        name: &str,
    ) -> Result<Option<AttrDescriptor>>;
    async fn register_attr(
        &self,
        namespace_id: NamespaceId,
        name: String,
        attr_type: SearchAttrType,
    ) -> Result<AttrId>;

    /// Active definitions in this namespace, independent of which frontend
    /// registered them. Includes the predefined and library-owned entries.
    async fn registered_attrs(
        &self,
        namespace_id: NamespaceId,
    ) -> Result<Vec<(String, SearchAttrType)>>;

    /// Retire these definitions together, without rewriting any execution.
    /// A repeated or unknown name has no effect.
    async fn unregister_attrs(&self, namespace_id: NamespaceId, names: &[String]) -> Result<()>;

    /// Resolve an already admitted image even when its definition has since
    /// been removed. Query and admission paths must use `resolve_attr` instead.
    async fn projection_attr(
        &self,
        namespace_id: NamespaceId,
        name: &str,
        _value_type: SearchAttrType,
    ) -> Result<Option<AttrDescriptor>> {
        self.resolve_attr(namespace_id, name).await
    }

    async fn get_row(&self, run_key: RunKey) -> Option<ExecutionRow>;
}
