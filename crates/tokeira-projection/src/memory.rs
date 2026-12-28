//! In-memory visibility store for development and tests.
//!
//! Maintains a multi-index structure over execution rows and search attributes:
//! per-type inverted indexes (`sa_keyword_idx`, `sa_int_idx`, etc.) enable
//! efficient filter evaluation, while `rollups` tracks pre-aggregated counters
//! by status, workflow type, and task queue for fast count queries.

use std::{
    cmp::Reverse,
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
};

use anyhow::{Result, bail};
use async_trait::async_trait;
use tokeira_storage::ProjectionRecord;
use tokeira_types::{ArchetypeId, NamespaceId, RunKey, SearchAttrValue, VisibilityLifecycleState};
use tokio::sync::Mutex;

use crate::{
    rollup::compute_rollup_deltas,
    store::VisibilityStore,
    types::{
        AttrDescriptor, AttrId, CompareOp, CompiledFilter, CountResult, ExecutionRow, FieldRef,
        FilterExpr, FilterValue, GroupByField, ListResult, NAMESPACE_DIVISION, PageBounds,
        PageToken, RollupCounter, RollupDelta, RollupDimension, SearchAttrType, SortOrder,
        SystemField, VisibilitySnapshot, search_attr_type_of, text_search_tokens,
        visibility_version_is_newer,
    },
};

#[derive(Default, Clone)]
pub struct InMemoryVisibilityStore {
    inner: Arc<Mutex<VisibilityState>>,
}

// Manual impl: summarizes without taking the interior lock — a `Debug` that
// must lock the store invites deadlock from inside failure paths.
impl std::fmt::Debug for InMemoryVisibilityStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InMemoryVisibilityStore")
            .finish_non_exhaustive()
    }
}

#[derive(Default)]
struct VisibilityState {
    rows: HashMap<RunKey, ExecutionRow>,
    snapshots: HashMap<(NamespaceId, ArchetypeId, RunKey), VisibilitySnapshot>,
    sa_current: HashMap<(RunKey, AttrId), SearchAttrValue>,
    sa_keyword_idx: HashMap<(NamespaceId, AttrId, String), HashSet<RunKey>>,
    sa_keyword_list_idx: HashMap<(NamespaceId, AttrId, String), HashSet<RunKey>>,
    sa_int_idx: HashMap<(NamespaceId, AttrId, i64), HashSet<RunKey>>,
    sa_bool_idx: HashMap<(NamespaceId, AttrId, bool), HashSet<RunKey>>,
    sa_double_idx: HashMap<(NamespaceId, AttrId, String), HashSet<RunKey>>,
    sa_datetime_idx: HashMap<(NamespaceId, AttrId, i128), HashSet<RunKey>>,
    sa_text_idx: HashMap<(NamespaceId, AttrId, String), HashSet<RunKey>>,
    rollups: HashMap<(NamespaceId, ArchetypeId, RollupDimension, String), i64>,
    registry: BTreeMap<(NamespaceId, String), AttrDescriptor>,
    // The ID identifies a name for the life of the store, independently
    // of its active definition. Otherwise re-registration would orphan
    // cells and a later image could not clear them while the name is absent.
    attr_ids: HashMap<(NamespaceId, String), AttrId>,
    next_attr_id: u64,
}

impl InMemoryVisibilityStore {
    // Images can precede the first registration. Reserve the same private
    // identity for both paths under the registry lock. Only registration
    // makes a name visible to queries (common/persistence/visibility/store/sql/visibility_store.go:895-903 @ v1.32.0).
    fn attribute_id(&self, inner: &mut VisibilityState, key: &(NamespaceId, String)) -> AttrId {
        *inner.attr_ids.entry(key.clone()).or_insert_with(|| {
            if key.1 == NAMESPACE_DIVISION {
                self.division_attr_id(key.0)
            } else {
                inner.next_attr_id += 1;
                AttrId(inner.next_attr_id)
            }
        })
    }

    pub(crate) fn index_text(text: &str) -> Vec<String> {
        text_search_tokens(text)
    }
}

#[async_trait]
impl VisibilityStore for InMemoryVisibilityStore {
    async fn upsert_snapshot(&self, snapshot: &VisibilitySnapshot) -> Result<()> {
        let mut inner = self.inner.lock().await;
        inner.snapshots.insert(
            (
                snapshot.namespace_id,
                snapshot.archetype_id,
                snapshot.run_key,
            ),
            snapshot.clone(),
        );
        if let Some(row) = ExecutionRow::from_workflow_snapshot(snapshot) {
            inner.rows.insert(row.run_key, row);
        }
        Ok(())
    }

    async fn upsert_execution(&self, row: &ExecutionRow) -> Result<()> {
        let mut inner = self.inner.lock().await;
        inner.rows.insert(row.run_key, row.clone());
        let snapshot = row.to_snapshot();
        inner.snapshots.insert(
            (
                snapshot.namespace_id,
                snapshot.archetype_id,
                snapshot.run_key,
            ),
            snapshot,
        );
        Ok(())
    }

    async fn apply_deletion(&self, tombstone: &ProjectionRecord) -> Result<()> {
        if tombstone.context.lifecycle_state != VisibilityLifecycleState::Deleted {
            bail!("visibility deletion requires a Deleted projection record");
        }

        let mut inner = self.inner.lock().await;
        let previous = inner.rows.get(&tombstone.run_key).cloned();
        if !visibility_version_is_newer(
            previous.as_ref(),
            tombstone.context.authority_epoch,
            tombstone.transition_seq,
        ) {
            return Ok(());
        }

        if let Some(previous) = previous.as_ref() {
            remove_run_search_attributes(&mut inner, previous);
        }
        let row = ExecutionRow::from_projection_record(tombstone);
        apply_rollup_deltas(&mut inner, &compute_rollup_deltas(previous.as_ref(), &row));
        let snapshot = row.to_snapshot();
        inner.snapshots.insert(
            (
                snapshot.namespace_id,
                snapshot.archetype_id,
                snapshot.run_key,
            ),
            snapshot,
        );
        inner.rows.insert(row.run_key, row);

        Ok(())
    }

    async fn upsert_search_attr_index(
        &self,
        run_key: RunKey,
        namespace_id: NamespaceId,
        attr_id: AttrId,
        attr_type: SearchAttrType,
        value: &SearchAttrValue,
    ) -> Result<()> {
        let mut inner = self.inner.lock().await;
        inner.sa_current.insert((run_key, attr_id), value.clone());
        match (attr_type, value) {
            (SearchAttrType::Keyword, SearchAttrValue::Keyword(v)) => {
                inner
                    .sa_keyword_idx
                    .entry((namespace_id, attr_id, v.clone()))
                    .or_default()
                    .insert(run_key);
            }
            (SearchAttrType::KeywordList, SearchAttrValue::KeywordList(values)) => {
                for v in values {
                    inner
                        .sa_keyword_list_idx
                        .entry((namespace_id, attr_id, v.clone()))
                        .or_default()
                        .insert(run_key);
                }
            }
            (SearchAttrType::Int, SearchAttrValue::Int(v)) => {
                inner
                    .sa_int_idx
                    .entry((namespace_id, attr_id, *v))
                    .or_default()
                    .insert(run_key);
            }
            (SearchAttrType::Bool, SearchAttrValue::Bool(v)) => {
                inner
                    .sa_bool_idx
                    .entry((namespace_id, attr_id, *v))
                    .or_default()
                    .insert(run_key);
            }
            (SearchAttrType::Double, SearchAttrValue::Double(v)) => {
                inner
                    .sa_double_idx
                    .entry((namespace_id, attr_id, format!("{v:.17}")))
                    .or_default()
                    .insert(run_key);
            }
            (SearchAttrType::Datetime, SearchAttrValue::Datetime(v)) => {
                inner
                    .sa_datetime_idx
                    .entry((namespace_id, attr_id, v.unix_timestamp_nanos()))
                    .or_default()
                    .insert(run_key);
            }
            (SearchAttrType::Text, SearchAttrValue::Text(v)) => {
                for token in Self::index_text(v) {
                    inner
                        .sa_text_idx
                        .entry((namespace_id, attr_id, token))
                        .or_default()
                        .insert(run_key);
                }
            }
            _ => {}
        }
        Ok(())
    }

    async fn remove_search_attr_index(
        &self,
        run_key: RunKey,
        namespace_id: NamespaceId,
        attr_id: AttrId,
        _attr_type: SearchAttrType,
    ) -> Result<()> {
        let mut inner = self.inner.lock().await;
        let Some(previous) = inner.sa_current.remove(&(run_key, attr_id)) else {
            return Ok(());
        };
        // A replacement can have a different type. Remove the old index
        // entry using the stored value, independent of the new registration.
        match (search_attr_type_of(&previous), previous) {
            (SearchAttrType::Keyword, SearchAttrValue::Keyword(v)) => {
                if let Some(set) = inner
                    .sa_keyword_idx
                    .get_mut(&(namespace_id, attr_id, v.clone()))
                {
                    set.remove(&run_key);
                }
            }
            (SearchAttrType::KeywordList, SearchAttrValue::KeywordList(values)) => {
                for v in values {
                    if let Some(set) =
                        inner
                            .sa_keyword_list_idx
                            .get_mut(&(namespace_id, attr_id, v.clone()))
                    {
                        set.remove(&run_key);
                    }
                }
            }
            (SearchAttrType::Int, SearchAttrValue::Int(v)) => {
                if let Some(set) = inner.sa_int_idx.get_mut(&(namespace_id, attr_id, v)) {
                    set.remove(&run_key);
                }
            }
            (SearchAttrType::Bool, SearchAttrValue::Bool(v)) => {
                if let Some(set) = inner.sa_bool_idx.get_mut(&(namespace_id, attr_id, v)) {
                    set.remove(&run_key);
                }
            }
            (SearchAttrType::Double, SearchAttrValue::Double(v)) => {
                if let Some(set) =
                    inner
                        .sa_double_idx
                        .get_mut(&(namespace_id, attr_id, format!("{v:.17}")))
                {
                    set.remove(&run_key);
                }
            }
            (SearchAttrType::Datetime, SearchAttrValue::Datetime(v)) => {
                if let Some(set) = inner.sa_datetime_idx.get_mut(&(
                    namespace_id,
                    attr_id,
                    v.unix_timestamp_nanos(),
                )) {
                    set.remove(&run_key);
                }
            }
            (SearchAttrType::Text, SearchAttrValue::Text(v)) => {
                for token in Self::index_text(&v) {
                    if let Some(set) = inner.sa_text_idx.get_mut(&(namespace_id, attr_id, token)) {
                        set.remove(&run_key);
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }

    async fn accumulate_rollup(&self, entries: &[RollupDelta]) -> Result<()> {
        let mut inner = self.inner.lock().await;
        apply_rollup_deltas(&mut inner, entries);
        Ok(())
    }

    async fn list_executions(
        &self,
        namespace_id: NamespaceId,
        filter: &CompiledFilter,
        sort: SortOrder,
        page: &PageBounds,
    ) -> Result<ListResult> {
        let inner = self.inner.lock().await;
        let mut rows = Vec::new();
        let mut phrases = HashMap::new();
        for row in inner.rows.values() {
            if row.namespace_id == namespace_id
                && matches_filter(&inner, row, filter, &mut phrases)?
            {
                rows.push(row.clone());
            }
        }
        sort_rows(&mut rows, sort);
        if let Some(after) = &page.after {
            after.check_order(sort)?;
            rows.retain(|row| row_after(row, after));
        }
        let limit = page.limit.min(crate::types::MAX_PAGE_SIZE);
        rows.truncate(limit);
        for row in &mut rows {
            row.search_attributes.0.retain(|name, value| {
                inner
                    .registry
                    .get(&(namespace_id, name.clone()))
                    .is_some_and(|attr| attr.attr_type == search_attr_type_of(value))
            });
        }
        let next_page_token = PageToken::for_page(&rows, limit, sort);
        Ok(ListResult {
            rows,
            next_page_token,
        })
    }

    async fn count_executions(
        &self,
        namespace_id: NamespaceId,
        filter: &CompiledFilter,
        group_by: Option<GroupByField>,
    ) -> Result<CountResult> {
        let inner = self.inner.lock().await;
        let status = group_by == Some(GroupByField::System(SystemField::ExecutionStatus));
        if status && let Some(division) = filter.default_division_id() {
            return Ok(rollup_counts(
                &inner,
                namespace_id,
                ArchetypeId::WORKFLOW,
                RollupDimension::ExecutionStatus,
                Some(division),
            ));
        }
        let mut counts = BTreeMap::<Option<String>, i64>::new();
        let mut total_count = 0;
        let mut phrases = HashMap::new();
        for row in inner.rows.values() {
            if row.namespace_id == namespace_id
                && matches_filter(&inner, row, filter, &mut phrases)?
            {
                total_count += 1;
                if let Some(field) = &group_by {
                    let value = group_value(&inner, row, field);
                    *counts.entry(value).or_default() += 1;
                }
            }
        }
        let Some(group_by) = group_by else {
            return Ok(CountResult {
                total_count,
                groups: Vec::new(),
            });
        };
        if let GroupByField::Custom { name, .. } = group_by {
            return Ok(CountResult::grouped_attributes(&name, counts));
        }
        let groups = counts
            .into_iter()
            .map(|(value, count)| RollupCounter {
                value: value.unwrap_or_default(),
                count,
            })
            .collect();
        Ok(CountResult::grouped(groups, status))
    }

    async fn count_from_rollup(
        &self,
        namespace_id: NamespaceId,
        archetype_id: ArchetypeId,
        dimension: RollupDimension,
    ) -> Result<CountResult> {
        let inner = self.inner.lock().await;
        Ok(rollup_counts(
            &inner,
            namespace_id,
            archetype_id,
            dimension,
            None,
        ))
    }

    fn division_attr_id(&self, _namespace_id: NamespaceId) -> AttrId {
        // Sequential IDs start at one. Reserve zero in every namespace so
        // the implicit filter is stable regardless of registration order.
        AttrId(0)
    }

    async fn resolve_attr(
        &self,
        namespace_id: NamespaceId,
        name: &str,
    ) -> Result<Option<AttrDescriptor>> {
        Ok(self
            .inner
            .lock()
            .await
            .registry
            .get(&(namespace_id, name.to_string()))
            .cloned())
    }

    async fn register_attr(
        &self,
        namespace_id: NamespaceId,
        name: String,
        attr_type: SearchAttrType,
    ) -> Result<AttrId> {
        let mut inner = self.inner.lock().await;
        let key = (namespace_id, name);
        if let Some(existing) = inner.registry.get(&key) {
            return Ok(existing.attr_id);
        }
        let attr_id = self.attribute_id(&mut inner, &key);
        inner
            .registry
            .insert(key, AttrDescriptor { attr_id, attr_type });
        Ok(attr_id)
    }

    async fn registered_attrs(
        &self,
        namespace_id: NamespaceId,
    ) -> Result<Vec<(String, SearchAttrType)>> {
        Ok(self
            .inner
            .lock()
            .await
            .registry
            .range((namespace_id, String::new())..)
            .take_while(|((ns, _), _)| *ns == namespace_id)
            .map(|((_, name), attr)| (name.clone(), attr.attr_type))
            .collect())
    }

    async fn unregister_attrs(&self, namespace_id: NamespaceId, names: &[String]) -> Result<()> {
        let mut inner = self.inner.lock().await;
        for name in names {
            inner.registry.remove(&(namespace_id, name.clone()));
        }
        Ok(())
    }

    async fn projection_attr(
        &self,
        namespace_id: NamespaceId,
        name: &str,
        value_type: SearchAttrType,
    ) -> Result<Option<AttrDescriptor>> {
        let mut inner = self.inner.lock().await;
        let key = (namespace_id, name.to_owned());
        Ok(Some(AttrDescriptor {
            attr_id: self.attribute_id(&mut inner, &key),
            attr_type: inner
                .registry
                .get(&key)
                .map_or(value_type, |attr| attr.attr_type),
        }))
    }

    async fn get_row(&self, run_key: RunKey) -> Option<ExecutionRow> {
        self.inner.lock().await.rows.get(&run_key).cloned()
    }
}

fn remove_run_search_attributes(inner: &mut VisibilityState, row: &ExecutionRow) {
    let attr_ids: Vec<_> = inner
        .sa_current
        .keys()
        .filter_map(|(candidate_run_key, attr_id)| {
            (*candidate_run_key == row.run_key).then_some(*attr_id)
        })
        .collect();

    for attr_id in attr_ids {
        let Some(previous) = inner.sa_current.remove(&(row.run_key, attr_id)) else {
            continue;
        };
        match previous {
            SearchAttrValue::Keyword(value) => {
                if let Some(set) = inner
                    .sa_keyword_idx
                    .get_mut(&(row.namespace_id, attr_id, value))
                {
                    set.remove(&row.run_key);
                }
            }
            SearchAttrValue::KeywordList(values) => {
                for value in values {
                    if let Some(set) =
                        inner
                            .sa_keyword_list_idx
                            .get_mut(&(row.namespace_id, attr_id, value))
                    {
                        set.remove(&row.run_key);
                    }
                }
            }
            SearchAttrValue::Int(value) => {
                if let Some(set) = inner
                    .sa_int_idx
                    .get_mut(&(row.namespace_id, attr_id, value))
                {
                    set.remove(&row.run_key);
                }
            }
            SearchAttrValue::Bool(value) => {
                if let Some(set) = inner
                    .sa_bool_idx
                    .get_mut(&(row.namespace_id, attr_id, value))
                {
                    set.remove(&row.run_key);
                }
            }
            SearchAttrValue::Double(value) => {
                if let Some(set) = inner.sa_double_idx.get_mut(&(
                    row.namespace_id,
                    attr_id,
                    format!("{value:.17}"),
                )) {
                    set.remove(&row.run_key);
                }
            }
            SearchAttrValue::Datetime(value) => {
                if let Some(set) = inner.sa_datetime_idx.get_mut(&(
                    row.namespace_id,
                    attr_id,
                    value.unix_timestamp_nanos(),
                )) {
                    set.remove(&row.run_key);
                }
            }
            SearchAttrValue::Text(value) => {
                for token in InMemoryVisibilityStore::index_text(&value) {
                    if let Some(set) =
                        inner
                            .sa_text_idx
                            .get_mut(&(row.namespace_id, attr_id, token))
                    {
                        set.remove(&row.run_key);
                    }
                }
            }
        }
    }
}

fn apply_rollup_deltas(inner: &mut VisibilityState, entries: &[RollupDelta]) {
    for entry in entries {
        // The in-memory store aggregates without stripes because striping only
        // mitigates DSQL hot-row contention. Removing zero counters keeps grouped
        // count responses free of empty groups after a tombstone is applied.
        let key = (
            entry.namespace_id,
            entry.archetype_id,
            entry.dimension,
            entry.value.clone(),
        );
        let next = inner.rollups.get(&key).copied().unwrap_or_default() + entry.delta;
        if next <= 0 {
            inner.rollups.remove(&key);
        } else {
            inner.rollups.insert(key, next);
        }
    }
}

fn rollup_counts(
    inner: &VisibilityState,
    namespace: NamespaceId,
    archetype: ArchetypeId,
    dimension: RollupDimension,
    excluded_division: Option<AttrId>,
) -> CountResult {
    let mut counts = BTreeMap::new();
    for ((ns, arch, dim, value), count) in &inner.rollups {
        if *ns == namespace && *arch == archetype && *dim == dimension {
            counts.insert(value, *count);
        }
    }
    if let Some(division) = excluded_division {
        // Hold one lock across the subtraction. A keyword indexes each run once,
        // including when its value is the empty string.
        for ((ns, id, _), runs) in &inner.sa_keyword_idx {
            if *ns == namespace && *id == division {
                for run in runs {
                    if let Some(row) = inner.rows.get(run)
                        && row.archetype_id == archetype
                        && row.lifecycle_state != VisibilityLifecycleState::Deleted
                        && let Some(count) = counts.get_mut(&row.status_keyword)
                    {
                        *count -= 1;
                    }
                }
            }
        }
    }
    let groups = counts
        .into_iter()
        .filter(|(_, count)| *count > 0)
        .map(|(value, count)| RollupCounter {
            value: value.clone(),
            count,
        })
        .collect();
    CountResult::grouped(groups, dimension == RollupDimension::ExecutionStatus)
}

fn sort_rows(rows: &mut [ExecutionRow], sort: SortOrder) {
    rows.sort_by(|a, b| match sort {
        // None precedes every Some, and only the two times descend
        // (common/persistence/sql/sqlplugin/postgresql/query_converter.go:170-178 @ v1.32.0).
        SortOrder::Workflow => (a.close_time.map(Reverse), Reverse(a.start_time), a.run_id.0)
            .cmp(&(b.close_time.map(Reverse), Reverse(b.start_time), b.run_id.0)),
        SortOrder::Default => b
            .close_time
            .cmp(&a.close_time)
            .then_with(|| b.start_time.cmp(&a.start_time))
            .then_with(|| b.run_key.0.cmp(&a.run_key.0)),
        SortOrder::StartTimeAsc => a
            .start_time
            .cmp(&b.start_time)
            .then_with(|| a.run_key.0.cmp(&b.run_key.0)),
        SortOrder::StartTimeDesc => b
            .start_time
            .cmp(&a.start_time)
            .then_with(|| b.run_key.0.cmp(&a.run_key.0)),
        SortOrder::CloseTimeAsc => a
            .close_time
            .cmp(&b.close_time)
            .then_with(|| a.run_key.0.cmp(&b.run_key.0)),
        SortOrder::CloseTimeDesc => b
            .close_time
            .cmp(&a.close_time)
            .then_with(|| b.run_key.0.cmp(&a.run_key.0)),
    });
}

fn row_after(row: &ExecutionRow, token: &PageToken) -> bool {
    if token.sort_order == SortOrder::Workflow {
        return (
            row.close_time.map(Reverse),
            Reverse(row.start_time),
            row.run_id.0,
        ) > (
            token.close_time.map(Reverse),
            Reverse(token.start_time),
            token.run_key.0,
        );
    }
    (row.close_time, row.start_time, row.run_key.0)
        < (token.close_time, token.start_time, token.run_key.0)
}

fn matches_filter<'a>(
    inner: &VisibilityState,
    row: &ExecutionRow,
    filter: &'a CompiledFilter,
    phrases: &mut HashMap<&'a str, crate::text::Alternatives>,
) -> Result<bool> {
    // Deletion tombstones remain stored as version high-water marks but must
    // never reappear through any list/count filter, including an empty filter.
    if row.lifecycle_state == VisibilityLifecycleState::Deleted {
        return Ok(false);
    }
    // Forced archetype scope (Requirement 13.1): a row outside the query's
    // archetype is never visible, regardless of the user expression.
    if let Some(archetype) = filter.archetype
        && row.archetype_id != archetype
    {
        return Ok(false);
    }
    // A row is returned only when the whole expression is true; unknown is not.
    match &filter.expr {
        Some(expr) => Ok(eval_expr(inner, row, expr, phrases)? == Some(true)),
        None => Ok(true),
    }
}

/// Evaluate `expr` with SQL's three-valued logic, as `1.32.0`'s SQL visibility store
/// does: `None` is unknown. A comparison on a field the row has no value for is
/// unknown, `NOT` keeps unknown unknown, and `AND`/`OR` combine it as SQL does
/// (`common/persistence/sql/sqlplugin/postgresql/query_converter.go:54-124 @
/// v1.32.0` builds `!=` on `KeywordList` and `Text` as SQL `NOT` over the column).
/// Only `IS NULL` is never unknown.
fn eval_expr<'a>(
    inner: &VisibilityState,
    row: &ExecutionRow,
    expr: &'a FilterExpr,
    phrases: &mut HashMap<&'a str, crate::text::Alternatives>,
) -> Result<Option<bool>> {
    match expr {
        FilterExpr::And(lhs, rhs) => {
            let (lhs, rhs) = (
                eval_expr(inner, row, lhs, phrases)?,
                eval_expr(inner, row, rhs, phrases)?,
            );
            Ok(match (lhs, rhs) {
                (Some(false), _) | (_, Some(false)) => Some(false),
                (Some(true), Some(true)) => Some(true),
                _ => None,
            })
        }
        FilterExpr::Or(lhs, rhs) => {
            let (lhs, rhs) = (
                eval_expr(inner, row, lhs, phrases)?,
                eval_expr(inner, row, rhs, phrases)?,
            );
            Ok(match (lhs, rhs) {
                (Some(true), _) | (_, Some(true)) => Some(true),
                (Some(false), Some(false)) => Some(false),
                _ => None,
            })
        }
        FilterExpr::Not(expr) => Ok(eval_expr(inner, row, expr, phrases)?.map(|value| !value)),
        FilterExpr::IsNull { field } => Ok(Some(field_value(inner, row, field).is_none())),
        FilterExpr::Compare { field, op, value } => {
            eval_compare(inner, row, field, *op, value, phrases)
        }
        FilterExpr::In { field, values } => eval_in(inner, row, field, values),
        FilterExpr::Between { field, low, high } => {
            reject_multi_value_range(field, "BETWEEN")?;
            Ok(field_value(inner, row, field).map(|value| {
                compare(Some(value.clone()), CompareOp::Ge, low)
                    && compare(Some(value), CompareOp::Le, high)
            }))
        }
        FilterExpr::StartsWith { field, prefix } => eval_starts_with(inner, row, field, prefix),
    }
}

fn eval_compare<'a>(
    inner: &VisibilityState,
    row: &ExecutionRow,
    field: &FieldRef,
    op: CompareOp,
    value: &'a FilterValue,
    phrases: &mut HashMap<&'a str, crate::text::Alternatives>,
) -> Result<Option<bool>> {
    if matches!(
        op,
        CompareOp::Lt | CompareOp::Le | CompareOp::Gt | CompareOp::Ge
    ) {
        reject_multi_value_range(field, "range comparison")?;
    }
    match custom_value(inner, row, field) {
        Some(SearchAttrValue::KeywordList(values)) => {
            eval_keyword_list_compare(&values, op, value).map(Some)
        }
        Some(SearchAttrValue::Text(text)) => {
            let FilterValue::String(literal) = value else {
                return Ok(Some(false));
            };
            let alternatives = phrases
                .entry(literal)
                .or_insert_with(|| crate::text::Alternatives::new(literal));
            Ok(Some(alternatives.matches(&text) != (op == CompareOp::Ne)))
        }
        _ => Ok(field_value(inner, row, field).map(|left| compare(Some(left), op, value))),
    }
}

fn eval_in(
    inner: &VisibilityState,
    row: &ExecutionRow,
    field: &FieldRef,
    values: &[FilterValue],
) -> Result<Option<bool>> {
    match custom_value(inner, row, field) {
        Some(SearchAttrValue::KeywordList(elements)) => Ok(Some(values.iter().any(|value| {
            let FilterValue::String(candidate) = value else {
                return false;
            };
            elements.iter().any(|element| element == candidate)
        }))),
        Some(SearchAttrValue::Text(text)) => {
            let candidates = values
                .iter()
                .filter_map(|value| {
                    let FilterValue::String(candidate) = value else {
                        return None;
                    };
                    normalize_text_literal(candidate)
                })
                .collect::<HashSet<_>>();
            if candidates.is_empty() {
                return Ok(Some(false));
            }
            Ok(Some(
                InMemoryVisibilityStore::index_text(&text)
                    .iter()
                    .any(|token| candidates.contains(token)),
            ))
        }
        _ => Ok(field_value(inner, row, field).map(|left| {
            values
                .iter()
                .any(|v| compare(Some(left.clone()), CompareOp::Eq, v))
        })),
    }
}

fn eval_starts_with(
    inner: &VisibilityState,
    row: &ExecutionRow,
    field: &FieldRef,
    prefix: &str,
) -> Result<Option<bool>> {
    match custom_value(inner, row, field) {
        Some(SearchAttrValue::KeywordList(values)) => {
            Ok(Some(values.iter().any(|value| value.starts_with(prefix))))
        }
        Some(SearchAttrValue::Text(text)) => {
            let prefix = prefix.to_ascii_lowercase();
            Ok(Some(
                InMemoryVisibilityStore::index_text(&text)
                    .iter()
                    .any(|token| token.starts_with(&prefix)),
            ))
        }
        _ => Ok(field_value(inner, row, field)
            .map(|value| matches!(value, FilterValue::String(v) if v.starts_with(prefix)))),
    }
}

fn eval_keyword_list_compare(
    values: &[String],
    op: CompareOp,
    value: &FilterValue,
) -> Result<bool> {
    let FilterValue::String(candidate) = value else {
        return Ok(false);
    };
    match op {
        CompareOp::Eq => Ok(values.iter().any(|value| value == candidate)),
        CompareOp::Ne => Ok(values.iter().all(|value| value != candidate)),
        CompareOp::Lt | CompareOp::Le | CompareOp::Gt | CompareOp::Ge => {
            bail!("KeywordList does not support ordered comparison operators")
        }
    }
}

fn normalize_text_literal(value: &str) -> Option<String> {
    let mut tokens = text_search_tokens(value);
    if tokens.len() == 1 {
        tokens.pop()
    } else {
        None
    }
}

fn custom_value(
    inner: &VisibilityState,
    row: &ExecutionRow,
    field: &FieldRef,
) -> Option<SearchAttrValue> {
    let FieldRef::Custom {
        attr_id, attr_type, ..
    } = field
    else {
        return None;
    };
    inner
        .sa_current
        .get(&(row.run_key, *attr_id))
        .filter(|v| search_attr_type_of(v) == *attr_type)
        .cloned()
}

fn reject_multi_value_range(field: &FieldRef, op: &str) -> Result<()> {
    if matches!(
        field,
        FieldRef::Custom {
            attr_type: SearchAttrType::KeywordList | SearchAttrType::Text,
            ..
        }
    ) {
        bail!("{op} is not supported for KeywordList or Text search attributes");
    }
    Ok(())
}

// Map the row, never the operand. Rewriting equality alone would expose
// the storage key in ranges, negations and grouped counts.
fn activity_division(id: ArchetypeId) -> String {
    if id == crate::STORED_ACTIVITY_ARCHETYPE {
        crate::ACTIVITY_DIVISION.to_owned()
    } else {
        id.0.to_string()
    }
}

fn field_value(
    inner: &VisibilityState,
    row: &ExecutionRow,
    field: &FieldRef,
) -> Option<FilterValue> {
    match field {
        FieldRef::System(SystemField::Archetype) => {
            Some(FilterValue::Int(i64::from(row.archetype_id.0)))
        }
        FieldRef::System(SystemField::ActivityDivision) => {
            Some(FilterValue::String(activity_division(row.archetype_id)))
        }
        FieldRef::System(SystemField::WorkflowId) => {
            Some(FilterValue::String(row.workflow_id.0.clone()))
        }
        FieldRef::System(SystemField::RunId) => Some(FilterValue::String(row.run_id.0.to_string())),
        FieldRef::System(SystemField::WorkflowType) => {
            Some(FilterValue::String(row.workflow_type.0.clone()))
        }
        FieldRef::System(SystemField::TaskQueue) => {
            Some(FilterValue::String(row.task_queue.0.clone()))
        }
        // Status is filtered as the generic `status_keyword` string, not the
        // workflow `ExecutionStatus` enum (Requirement 10.5).
        FieldRef::System(SystemField::ExecutionStatus) => {
            Some(FilterValue::String(row.status_keyword.clone()))
        }
        FieldRef::System(SystemField::StartTime) => Some(FilterValue::Datetime(row.start_time)),
        FieldRef::System(SystemField::ExecutionTime) => {
            row.execution_time.map(FilterValue::Datetime)
        }
        FieldRef::System(SystemField::CloseTime) => row.close_time.map(FilterValue::Datetime),
        FieldRef::System(SystemField::HistoryLength) => Some(FilterValue::Int(row.history_length)),
        FieldRef::System(SystemField::ExecutionDuration) => {
            row.execution_duration.map(FilterValue::Int)
        }
        FieldRef::System(SystemField::StateTransitionCount) => {
            Some(FilterValue::Int(row.state_transition_count))
        }
        FieldRef::System(SystemField::HistorySizeBytes) => {
            Some(FilterValue::Int(row.history_size_bytes))
        }
        FieldRef::System(SystemField::ParentWorkflowId) => row
            .parent_workflow_id
            .as_ref()
            .map(|value| FilterValue::String(value.0.clone())),
        FieldRef::System(SystemField::ParentRunId) => row
            .parent_run_id
            .map(|value| FilterValue::String(value.0.to_string())),
        FieldRef::System(SystemField::RootWorkflowId) => {
            Some(FilterValue::String(row.root_workflow_id.0.clone()))
        }
        FieldRef::System(SystemField::RootRunId) => {
            Some(FilterValue::String(row.root_run_id.0.to_string()))
        }
        FieldRef::Custom { .. } => custom_value(inner, row, field)
            .as_ref()
            .map(search_attr_to_filter),
    }
}

fn search_attr_to_filter(value: &SearchAttrValue) -> FilterValue {
    match value {
        SearchAttrValue::Keyword(v) => FilterValue::String(v.clone()),
        SearchAttrValue::KeywordList(v) => FilterValue::String(v.join(",")),
        SearchAttrValue::Int(v) => FilterValue::Int(*v),
        SearchAttrValue::Double(v) => FilterValue::Float(*v),
        SearchAttrValue::Bool(v) => FilterValue::Bool(*v),
        SearchAttrValue::Datetime(v) => FilterValue::Datetime(*v),
        SearchAttrValue::Text(v) => FilterValue::String(v.clone()),
    }
}

fn compare(left: Option<FilterValue>, op: CompareOp, right: &FilterValue) -> bool {
    let Some(left) = left else {
        return false;
    };
    match (left, right) {
        (FilterValue::String(a), FilterValue::String(b)) => cmp_ord(&a, b, op),
        (FilterValue::Int(a), FilterValue::Int(b)) => cmp_ord(&a, b, op),
        (FilterValue::Float(a), FilterValue::Float(b)) => cmp_partial(a, *b, op),
        // `Int` and `Double` fields accept either number kind and compare them
        // numerically, as SQL does (`converter.go:664-671 @ v1.32.0`).
        (FilterValue::Int(a), FilterValue::Float(b)) => cmp_partial(int_as_float(a), *b, op),
        (FilterValue::Float(a), FilterValue::Int(b)) => cmp_partial(a, int_as_float(*b), op),
        (FilterValue::Bool(a), FilterValue::Bool(b)) => cmp_ord(&a, b, op),
        (FilterValue::Datetime(a), FilterValue::Datetime(b)) => cmp_ord(&a, b, op),
        _ => false,
    }
}

#[allow(clippy::cast_precision_loss)]
fn int_as_float(value: i64) -> f64 {
    // The same widening SQL applies when it compares a bigint with a double.
    value as f64
}

fn cmp_ord<T: Ord>(a: &T, b: &T, op: CompareOp) -> bool {
    match op {
        CompareOp::Eq => a == b,
        CompareOp::Ne => a != b,
        CompareOp::Lt => a < b,
        CompareOp::Le => a <= b,
        CompareOp::Gt => a > b,
        CompareOp::Ge => a >= b,
    }
}

fn cmp_partial(a: f64, b: f64, op: CompareOp) -> bool {
    match op {
        CompareOp::Eq => a == b,
        CompareOp::Ne => a != b,
        CompareOp::Lt => a < b,
        CompareOp::Le => a <= b,
        CompareOp::Gt => a > b,
        CompareOp::Ge => a >= b,
    }
}

fn group_value(
    inner: &VisibilityState,
    row: &ExecutionRow,
    field: &GroupByField,
) -> Option<String> {
    match field {
        GroupByField::System(SystemField::ActivityDivision) => {
            Some(activity_division(row.archetype_id))
        }
        GroupByField::System(SystemField::Archetype) => Some(row.archetype_id.0.to_string()),
        GroupByField::System(SystemField::ExecutionStatus) => Some(row.status_keyword.clone()),
        GroupByField::System(SystemField::WorkflowType) => Some(row.workflow_type.0.clone()),
        GroupByField::System(SystemField::TaskQueue) => Some(row.task_queue.0.clone()),
        GroupByField::System(SystemField::WorkflowId) => Some(row.workflow_id.0.clone()),
        GroupByField::System(SystemField::RunId) => Some(row.run_id.0.to_string()),
        GroupByField::System(SystemField::StartTime) => Some(row.start_time.to_string()),
        GroupByField::System(SystemField::ExecutionTime) => {
            row.execution_time.map(|v| v.to_string())
        }
        GroupByField::System(SystemField::CloseTime) => row.close_time.map(|v| v.to_string()),
        GroupByField::System(SystemField::HistoryLength) => Some(row.history_length.to_string()),
        GroupByField::System(SystemField::ExecutionDuration) => {
            row.execution_duration.map(|v| v.to_string())
        }
        GroupByField::System(SystemField::StateTransitionCount) => {
            Some(row.state_transition_count.to_string())
        }
        GroupByField::System(SystemField::HistorySizeBytes) => {
            Some(row.history_size_bytes.to_string())
        }
        GroupByField::System(SystemField::ParentWorkflowId) => {
            row.parent_workflow_id.as_ref().map(|v| v.0.clone())
        }
        GroupByField::System(SystemField::ParentRunId) => {
            row.parent_run_id.map(|v| v.0.to_string())
        }
        GroupByField::System(SystemField::RootWorkflowId) => Some(row.root_workflow_id.0.clone()),
        GroupByField::System(SystemField::RootRunId) => Some(row.root_run_id.0.to_string()),
        GroupByField::Custom {
            attr_id, attr_type, ..
        } => inner
            .sa_current
            .get(&(row.run_key, *attr_id))
            .filter(|v| search_attr_type_of(v) == *attr_type)
            .map(|v| match v {
                SearchAttrValue::Keyword(v) => v.clone(),
                SearchAttrValue::KeywordList(v) => v.join(","),
                SearchAttrValue::Int(v) => v.to_string(),
                SearchAttrValue::Double(v) => v.to_string(),
                SearchAttrValue::Bool(v) => v.to_string(),
                SearchAttrValue::Datetime(v) => v.to_string(),
                SearchAttrValue::Text(v) => v.clone(),
            }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use time::OffsetDateTime;
    use tokeira_types::{
        ArchetypeId, ExecutionStatus, Memo, RunId, RunKey, SearchAttributes, TaskQueueName,
        TransitionSeq, WorkflowId, WorkflowType,
    };
    use uuid::Uuid;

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

    fn arb_execution_row(ns: NamespaceId) -> impl Strategy<Value = ExecutionRow> {
        (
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
                move |(rk, wf_id, run_id, wf_type, tq, status, start, close, hl, stc)| {
                    ExecutionRow {
                        run_key: RunKey(Uuid::from_u128(rk)),
                        namespace_id: ns,
                        archetype_id: ArchetypeId::WORKFLOW,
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
                        start_time: OffsetDateTime::from_unix_timestamp(start).unwrap(),
                        update_time: close
                            .map(|c| OffsetDateTime::from_unix_timestamp(c).unwrap())
                            .unwrap_or_else(|| OffsetDateTime::from_unix_timestamp(start).unwrap()),
                        execution_time: None,
                        close_time: close.map(|c| OffsetDateTime::from_unix_timestamp(c).unwrap()),
                        history_length: hl,
                        execution_duration: close.map(|c| (c - start) * 1_000_000_000),
                        state_transition_count: stc,
                        history_size_bytes: 0,
                        parent_workflow_id: None,
                        parent_run_id: None,
                        root_workflow_id: WorkflowId(wf_id.clone()),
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

    fn row(run_key: u128) -> ExecutionRow {
        ExecutionRow {
            run_key: RunKey(Uuid::from_u128(run_key)),
            namespace_id: NamespaceId(Uuid::from_u128(1)),
            archetype_id: ArchetypeId::WORKFLOW,
            business_id: format!("wf-{run_key}"),
            workflow_id: WorkflowId(format!("wf-{run_key}")),
            run_id: RunId(Uuid::from_u128(run_key + 100)),
            authority_epoch: 0,
            source_transition_seq: TransitionSeq(1),
            status_keyword: crate::types::workflow_status_keyword(ExecutionStatus::Running),
            lifecycle_state: crate::types::workflow_lifecycle_state(ExecutionStatus::Running),
            workflow_type: WorkflowType("Example".to_owned()),
            task_queue: tokeira_types::TaskQueueName("main".to_owned()),
            status: ExecutionStatus::Running,
            start_time: OffsetDateTime::from_unix_timestamp(1).unwrap(),
            update_time: OffsetDateTime::from_unix_timestamp(1).unwrap(),
            execution_time: None,
            close_time: None,
            history_length: 1,
            execution_duration: None,
            state_transition_count: 1,
            history_size_bytes: 0,
            parent_workflow_id: None,
            parent_run_id: None,
            root_workflow_id: WorkflowId(format!("wf-{run_key}")),
            root_run_id: RunId(Uuid::from_u128(run_key + 100)),
            memo: Memo::default(),
            search_attributes: SearchAttributes::default(),
            transition_count: 1,
            search_attr_generation: 0,
            search_attr_version: 0,
        }
    }

    fn page() -> PageBounds {
        PageBounds {
            limit: 10,
            after: None,
        }
    }

    #[tokio::test]
    async fn list_and_count_are_archetype_scoped() {
        // The shared index holds multiple archetypes (workflows + activities). A
        // scoped query must never see another archetype's rows (Requirement 13.1).
        let store = InMemoryVisibilityStore::default();
        let ns = NamespaceId(Uuid::from_u128(1));
        let activity = ArchetypeId(7);

        let wf = row(1);
        let mut act = row(2);
        act.archetype_id = activity;
        store.upsert_execution(&wf).await.unwrap();
        store.upsert_execution(&act).await.unwrap();

        let scoped = |arch: Option<ArchetypeId>| CompiledFilter {
            expr: None,
            archetype: arch,
        };

        // Workflow scope sees only the workflow row, never the activity.
        let wf_list = store
            .list_executions(
                ns,
                &scoped(Some(ArchetypeId::WORKFLOW)),
                SortOrder::Default,
                &page(),
            )
            .await
            .unwrap();
        assert_eq!(wf_list.rows.len(), 1);
        assert_eq!(wf_list.rows[0].archetype_id, ArchetypeId::WORKFLOW);

        // Activity scope sees only the activity row.
        let act_list = store
            .list_executions(ns, &scoped(Some(activity)), SortOrder::Default, &page())
            .await
            .unwrap();
        assert_eq!(act_list.rows.len(), 1);
        assert_eq!(act_list.rows[0].archetype_id, activity);

        // Unscoped (`None`, the store-mechanics default) spans both.
        let all = store
            .list_executions(ns, &scoped(None), SortOrder::Default, &page())
            .await
            .unwrap();
        assert_eq!(all.rows.len(), 2);

        // Count is scoped the same way.
        let wf_count = store
            .count_executions(ns, &scoped(Some(ArchetypeId::WORKFLOW)), None)
            .await
            .unwrap();
        assert_eq!(wf_count.total_count, 1);
    }

    #[tokio::test]
    async fn temporal_namespace_division_resolves_to_archetype() {
        use crate::filter::compile_filter;
        let store = InMemoryVisibilityStore::default();
        let ns = NamespaceId(Uuid::from_u128(1));
        let wf = row(1); // archetype WORKFLOW (0)
        let mut act = row(2);
        act.archetype_id = ArchetypeId(7);
        store.upsert_execution(&wf).await.unwrap();
        store.upsert_execution(&act).await.unwrap();

        // TemporalNamespaceDivision and the reserved `archetype` resolve to the
        // archetype_id column instead of erroring as an unknown SA (Req 13.2); the
        // empty/default/workflow division selects the workflow archetype.
        for query in [
            "TemporalNamespaceDivision = 'workflow'",
            "archetype = 'workflow'",
            "TemporalNamespaceDivision = ''",
        ] {
            let filter = compile_filter(Some(query), ns, &store).await.unwrap();
            let result = store
                .list_executions(ns, &filter, SortOrder::Default, &page())
                .await
                .unwrap();
            assert_eq!(result.rows.len(), 1, "{query}");
            assert_eq!(result.rows[0].archetype_id, ArchetypeId::WORKFLOW);
        }

        // A division name with no tokeira archetype maps to a sentinel → matches
        // nothing (a contradicting predicate yields empty, never a scope escape).
        let filter = compile_filter(Some("TemporalNamespaceDivision = 'scheduler'"), ns, &store)
            .await
            .unwrap();
        let result = store
            .list_executions(ns, &filter, SortOrder::Default, &page())
            .await
            .unwrap();
        assert!(result.rows.is_empty());
    }

    #[tokio::test]
    async fn keyword_list_filter_uses_element_membership() {
        let store = InMemoryVisibilityStore::default();
        let ns = NamespaceId(Uuid::from_u128(1));
        let row = row(1);
        let attr_id = store
            .register_attr(ns, "tags".to_owned(), SearchAttrType::KeywordList)
            .await
            .unwrap();
        store.upsert_execution(&row).await.unwrap();
        store
            .upsert_search_attr_index(
                row.run_key,
                ns,
                attr_id,
                SearchAttrType::KeywordList,
                &SearchAttrValue::KeywordList(vec!["a".to_owned(), "b".to_owned()]),
            )
            .await
            .unwrap();
        let field = FieldRef::Custom {
            name: "tags".to_owned(),
            attr_id,
            attr_type: SearchAttrType::KeywordList,
        };

        let result = store
            .list_executions(
                ns,
                &CompiledFilter {
                    archetype: None,
                    expr: Some(FilterExpr::Compare {
                        field: field.clone(),
                        op: CompareOp::Eq,
                        value: FilterValue::String("a".to_owned()),
                    }),
                },
                SortOrder::Default,
                &page(),
            )
            .await
            .unwrap();
        assert_eq!(result.rows.len(), 1);

        let result = store
            .list_executions(
                ns,
                &CompiledFilter {
                    archetype: None,
                    expr: Some(FilterExpr::Compare {
                        field,
                        op: CompareOp::Ne,
                        value: FilterValue::String("a".to_owned()),
                    }),
                },
                SortOrder::Default,
                &page(),
            )
            .await
            .unwrap();
        assert!(result.rows.is_empty());
    }

    #[tokio::test]
    async fn paused_status_filter_matches_and_clears_on_unpause() {
        let store = InMemoryVisibilityStore::default();
        let ns = NamespaceId(Uuid::from_u128(1));

        // Seed a paused execution. Status is queried via `status_keyword`, so it
        // must stay consistent with the typed `status` on a manual mutation.
        let mut paused = row(42);
        paused.status = ExecutionStatus::Paused;
        paused.status_keyword = crate::types::workflow_status_keyword(ExecutionStatus::Paused);
        store.upsert_execution(&paused).await.unwrap();

        let status_filter = |status: ExecutionStatus| CompiledFilter {
            archetype: None,
            expr: Some(FilterExpr::Compare {
                field: FieldRef::System(SystemField::ExecutionStatus),
                op: CompareOp::Eq,
                value: FilterValue::String(crate::types::workflow_status_keyword(status)),
            }),
        };

        // ListWorkflowExecutions for ExecutionStatus = "Paused" returns the run.
        let listed = store
            .list_executions(
                ns,
                &status_filter(ExecutionStatus::Paused),
                SortOrder::Default,
                &page(),
            )
            .await
            .unwrap();
        assert_eq!(listed.rows.len(), 1);
        assert_eq!(listed.rows[0].run_key, paused.run_key);

        // CountWorkflowExecutions for the same predicate counts it.
        let counted = store
            .count_executions(ns, &status_filter(ExecutionStatus::Paused), None)
            .await
            .unwrap();
        assert_eq!(counted.total_count, 1);

        // Unpause projects a Running status update for the same run.
        let mut running = paused.clone();
        running.status = ExecutionStatus::Running;
        running.status_keyword = crate::types::workflow_status_keyword(ExecutionStatus::Running);
        store.upsert_execution(&running).await.unwrap();

        // The run no longer matches "Paused".
        let listed = store
            .list_executions(
                ns,
                &status_filter(ExecutionStatus::Paused),
                SortOrder::Default,
                &page(),
            )
            .await
            .unwrap();
        assert!(listed.rows.is_empty());

        // The run now matches "Running".
        let listed = store
            .list_executions(
                ns,
                &status_filter(ExecutionStatus::Running),
                SortOrder::Default,
                &page(),
            )
            .await
            .unwrap();
        assert_eq!(listed.rows.len(), 1);
        assert_eq!(listed.rows[0].run_key, paused.run_key);
    }

    #[tokio::test]
    async fn text_filter_uses_normalized_token_matching() {
        let store = InMemoryVisibilityStore::default();
        let ns = NamespaceId(Uuid::from_u128(1));
        let row = row(2);
        let attr_id = store
            .register_attr(ns, "text".to_owned(), SearchAttrType::Text)
            .await
            .unwrap();
        store.upsert_execution(&row).await.unwrap();
        store
            .upsert_search_attr_index(
                row.run_key,
                ns,
                attr_id,
                SearchAttrType::Text,
                &SearchAttrValue::Text("Hello World".to_owned()),
            )
            .await
            .unwrap();
        let field = FieldRef::Custom {
            name: "text".to_owned(),
            attr_id,
            attr_type: SearchAttrType::Text,
        };

        let result = store
            .list_executions(
                ns,
                &CompiledFilter {
                    archetype: None,
                    expr: Some(FilterExpr::Compare {
                        field: field.clone(),
                        op: CompareOp::Eq,
                        value: FilterValue::String("hello".to_owned()),
                    }),
                },
                SortOrder::Default,
                &page(),
            )
            .await
            .unwrap();
        assert_eq!(result.rows.len(), 1);

        let result = store
            .list_executions(
                ns,
                &CompiledFilter {
                    archetype: None,
                    expr: Some(FilterExpr::Compare {
                        field: field.clone(),
                        op: CompareOp::Eq,
                        value: FilterValue::String("hello world".to_owned()),
                    }),
                },
                SortOrder::Default,
                &page(),
            )
            .await
            .unwrap();
        assert_eq!(result.rows.len(), 1);

        // Temporal Text equality is token-set membership rather than phrase
        // equality, so changing token order does not change the result.
        let result = store
            .list_executions(
                ns,
                &CompiledFilter {
                    archetype: None,
                    expr: Some(FilterExpr::Compare {
                        field: field.clone(),
                        op: CompareOp::Eq,
                        value: FilterValue::String("world hello".to_owned()),
                    }),
                },
                SortOrder::Default,
                &page(),
            )
            .await
            .unwrap();
        assert_eq!(result.rows.len(), 1);

        let result = store
            .list_executions(
                ns,
                &CompiledFilter {
                    archetype: None,
                    expr: Some(FilterExpr::In {
                        field,
                        values: vec![FilterValue::String("HEL".to_owned())],
                    }),
                },
                SortOrder::Default,
                &page(),
            )
            .await
            .unwrap();
        assert!(result.rows.is_empty());
    }

    // Feature: projection-visibility, Property 3:
    // Search Attribute Indexing
    // **Validates: Requirements 2.1, 2.2, 2.6**
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]
        #[test]
        fn prop_search_attr_indexing(
            keyword in "[a-z]{1,10}",
            int_val in any::<i64>(),
            bool_val in any::<bool>(),
        ) {
            let rt =
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
            rt.block_on(async {
                let ns = NamespaceId(Uuid::from_u128(1));
                let rk = RunKey(Uuid::from_u128(42));
                let store =
                    InMemoryVisibilityStore::default();
                let kw_id = store
                    .register_attr(
                        ns,
                        "kw".into(),
                        SearchAttrType::Keyword,
                    )
                    .await
                    .unwrap();
                let int_id = store
                    .register_attr(
                        ns,
                        "num".into(),
                        SearchAttrType::Int,
                    )
                    .await
                    .unwrap();
                let bool_id = store
                    .register_attr(
                        ns,
                        "flag".into(),
                        SearchAttrType::Bool,
                    )
                    .await
                    .unwrap();
                store
                    .upsert_search_attr_index(
                        rk,
                        ns,
                        kw_id,
                        SearchAttrType::Keyword,
                        &SearchAttrValue::Keyword(
                            keyword.clone(),
                        ),
                    )
                    .await
                    .unwrap();
                store
                    .upsert_search_attr_index(
                        rk,
                        ns,
                        int_id,
                        SearchAttrType::Int,
                        &SearchAttrValue::Int(int_val),
                    )
                    .await
                    .unwrap();
                store
                    .upsert_search_attr_index(
                        rk,
                        ns,
                        bool_id,
                        SearchAttrType::Bool,
                        &SearchAttrValue::Bool(bool_val),
                    )
                    .await
                    .unwrap();
                let inner = store.inner.lock().await;
                let kw_set = inner
                    .sa_keyword_idx
                    .get(&(ns, kw_id, keyword));
                prop_assert!(
                    kw_set
                        .map(|s| s.contains(&rk))
                        .unwrap_or(false)
                );
                let int_set = inner
                    .sa_int_idx
                    .get(&(ns, int_id, int_val));
                prop_assert!(
                    int_set
                        .map(|s| s.contains(&rk))
                        .unwrap_or(false)
                );
                let bool_set = inner
                    .sa_bool_idx
                    .get(&(ns, bool_id, bool_val));
                prop_assert!(
                    bool_set
                        .map(|s| s.contains(&rk))
                        .unwrap_or(false)
                );
                Ok(())
            })?;
        }
    }

    // Feature: projection-visibility, Property 4:
    // Index Update Cleanup
    // **Validates: Requirements 2.3**
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]
        #[test]
        fn prop_index_update_cleanup(
            old_val in "[a-z]{1,10}",
            new_val in "[a-z]{1,10}",
        ) {
            let rt =
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
            rt.block_on(async {
                let ns = NamespaceId(Uuid::from_u128(1));
                let rk = RunKey(Uuid::from_u128(42));
                let store =
                    InMemoryVisibilityStore::default();
                let attr_id = store
                    .register_attr(
                        ns,
                        "tag".into(),
                        SearchAttrType::Keyword,
                    )
                    .await
                    .unwrap();
                store
                    .upsert_search_attr_index(
                        rk,
                        ns,
                        attr_id,
                        SearchAttrType::Keyword,
                        &SearchAttrValue::Keyword(
                            old_val.clone(),
                        ),
                    )
                    .await
                    .unwrap();
                // Remove old, insert new
                store
                    .remove_search_attr_index(
                        rk,
                        ns,
                        attr_id,
                        SearchAttrType::Keyword,
                    )
                    .await
                    .unwrap();
                store
                    .upsert_search_attr_index(
                        rk,
                        ns,
                        attr_id,
                        SearchAttrType::Keyword,
                        &SearchAttrValue::Keyword(
                            new_val.clone(),
                        ),
                    )
                    .await
                    .unwrap();
                let inner = store.inner.lock().await;
                // Old value should not contain rk
                // (unless old == new)
                if old_val != new_val {
                    let old_set = inner
                        .sa_keyword_idx
                        .get(&(ns, attr_id, old_val));
                    prop_assert!(
                        old_set
                            .map(|s| !s.contains(&rk))
                            .unwrap_or(true)
                    );
                }
                // New value should contain rk
                let new_set = inner
                    .sa_keyword_idx
                    .get(&(ns, attr_id, new_val));
                prop_assert!(
                    new_set
                        .map(|s| s.contains(&rk))
                        .unwrap_or(false)
                );
                Ok(())
            })?;
        }
    }

    // Feature: projection-visibility, Property 5:
    // Text Tokenization
    // **Validates: Requirements 2.7**
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]
        #[test]
        fn prop_text_tokenization(
            text in "[a-zA-Z0-9 ]{1,50}",
        ) {
            let tokens =
                InMemoryVisibilityStore::index_text(&text);
            let expected: std::collections::HashSet<String> = {
                let mut out =
                    std::collections::HashSet::new();
                let mut token = String::new();
                for ch in text.chars() {
                    if ch.is_ascii_alphanumeric() {
                        token.push(
                            ch.to_ascii_lowercase(),
                        );
                    } else if !token.is_empty() {
                        out.insert(
                            std::mem::take(&mut token),
                        );
                    }
                }
                if !token.is_empty() {
                    out.insert(token);
                }
                out
            };
            let actual: std::collections::HashSet<String> =
                tokens.into_iter().collect();
            prop_assert_eq!(actual, expected);
        }
    }

    // Feature: projection-visibility, Property 7:
    // Pagination Completeness
    // **Validates: Requirements 4.1, 4.2, 4.3**
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]
        #[test]
        fn prop_pagination_completeness(
            rows in proptest::collection::vec(
                arb_execution_row(
                    NamespaceId(Uuid::from_u128(1))
                ),
                1..20,
            ),
            page_size in 1usize..10,
        ) {
            let rt =
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
            rt.block_on(async {
                let ns = NamespaceId(Uuid::from_u128(1));
                let store =
                    InMemoryVisibilityStore::default();
                // Deduplicate by run_key
                let mut seen =
                    std::collections::HashSet::new();
                let mut unique_rows = Vec::new();
                for row in &rows {
                    if seen.insert(row.run_key) {
                        store
                            .upsert_execution(row)
                            .await
                            .unwrap();
                        unique_rows.push(row.clone());
                    }
                }
                let filter = CompiledFilter::default();
                // Get all rows in one shot
                let all = store
                    .list_executions(
                        ns,
                        &filter,
                        SortOrder::Default,
                        &PageBounds {
                            limit: 10000,
                            after: None,
                        },
                    )
                    .await
                    .unwrap();
                // Paginate
                let mut collected = Vec::new();
                let mut token: Option<PageToken> = None;
                loop {
                    let result = store
                        .list_executions(
                            ns,
                            &filter,
                            SortOrder::Default,
                            &PageBounds {
                                limit: page_size,
                                after: token,
                            },
                        )
                        .await
                        .unwrap();
                    collected
                        .extend(result.rows.clone());
                    if result.next_page_token.is_none() {
                        break;
                    }
                    token = result.next_page_token;
                }
                let all_keys: Vec<_> = all
                    .rows
                    .iter()
                    .map(|r| r.run_key)
                    .collect();
                let paged_keys: Vec<_> = collected
                    .iter()
                    .map(|r| r.run_key)
                    .collect();
                prop_assert_eq!(paged_keys, all_keys);
                Ok(())
            })?;
        }
    }

    // Feature: projection-visibility, Property 8:
    // Sort Order Correctness
    // **Validates: Requirements 4.4, 4.5**
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]
        #[test]
        fn prop_sort_order_correctness(
            rows in proptest::collection::vec(
                arb_execution_row(
                    NamespaceId(Uuid::from_u128(1))
                ),
                2..15,
            ),
        ) {
            let rt =
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
            rt.block_on(async {
                let ns = NamespaceId(Uuid::from_u128(1));
                let store =
                    InMemoryVisibilityStore::default();
                let mut seen =
                    std::collections::HashSet::new();
                for row in &rows {
                    if seen.insert(row.run_key) {
                        store
                            .upsert_execution(row)
                            .await
                            .unwrap();
                    }
                }
                let filter = CompiledFilter::default();
                let page = PageBounds {
                    limit: 10000,
                    after: None,
                };
                // Default sort
                let result = store
                    .list_executions(
                        ns,
                        &filter,
                        SortOrder::Default,
                        &page,
                    )
                    .await
                    .unwrap();
                for w in result.rows.windows(2) {
                    let a = &w[0];
                    let b = &w[1];
                    let ord = b
                        .close_time
                        .cmp(&a.close_time)
                        .then(
                            b.start_time
                                .cmp(&a.start_time),
                        )
                        .then(
                            b.run_key.0.cmp(&a.run_key.0),
                        );
                    prop_assert!(
                        !ord.is_gt(),
                        "default sort violated"
                    );
                }
                // StartTimeAsc
                let result = store
                    .list_executions(
                        ns,
                        &filter,
                        SortOrder::StartTimeAsc,
                        &page,
                    )
                    .await
                    .unwrap();
                for w in result.rows.windows(2) {
                    prop_assert!(
                        w[0].start_time
                            <= w[1].start_time,
                        "StartTimeAsc violated"
                    );
                }
                Ok(())
            })?;
        }
    }

    // Feature: projection-visibility, Property 9:
    // Count-List Consistency
    // **Validates: Requirements 5.1**
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]
        #[test]
        fn prop_count_list_consistency(
            rows in proptest::collection::vec(
                arb_execution_row(
                    NamespaceId(Uuid::from_u128(1))
                ),
                1..20,
            ),
        ) {
            let rt =
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
            rt.block_on(async {
                let ns = NamespaceId(Uuid::from_u128(1));
                let store =
                    InMemoryVisibilityStore::default();
                let mut seen =
                    std::collections::HashSet::new();
                for row in &rows {
                    if seen.insert(row.run_key) {
                        store
                            .upsert_execution(row)
                            .await
                            .unwrap();
                    }
                }
                let filter = CompiledFilter::default();
                let list = store
                    .list_executions(
                        ns,
                        &filter,
                        SortOrder::Default,
                        &PageBounds {
                            limit: 10000,
                            after: None,
                        },
                    )
                    .await
                    .unwrap();
                let count = store
                    .count_executions(
                        ns, &filter, None,
                    )
                    .await
                    .unwrap();
                prop_assert_eq!(
                    count.total_count,
                    list.rows.len() as i64
                );
                Ok(())
            })?;
        }
    }

    // Feature: projection-visibility, Property 10:
    // Group-By Count Correctness
    // **Validates: Requirements 5.2, 5.3**
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]
        #[test]
        fn prop_group_by_count_correctness(
            rows in proptest::collection::vec(
                arb_execution_row(
                    NamespaceId(Uuid::from_u128(1))
                ),
                1..20,
            ),
        ) {
            let rt =
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
            rt.block_on(async {
                let ns = NamespaceId(Uuid::from_u128(1));
                let store =
                    InMemoryVisibilityStore::default();
                let mut seen =
                    std::collections::HashSet::new();
                for row in &rows {
                    if seen.insert(row.run_key) {
                        store
                            .upsert_execution(row)
                            .await
                            .unwrap();
                    }
                }
                let filter = CompiledFilter::default();
                let group_by = Some(
                    GroupByField::System(
                        SystemField::ExecutionStatus,
                    ),
                );
                let result = store
                    .count_executions(
                        ns,
                        &filter,
                        group_by,
                    )
                    .await
                    .unwrap();
                let group_sum: i64 = result
                    .groups
                    .iter()
                    .map(|g| g.count)
                    .sum();
                prop_assert_eq!(
                    group_sum,
                    result.total_count
                );
                Ok(())
            })?;
        }
    }

    // Feature: projection-visibility, Property 13:
    // Rollup-Accelerated Count Consistency
    // **Validates: Requirements 6.4**
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]
        #[test]
        fn prop_rollup_count_consistency(
            rows in proptest::collection::vec(
                arb_execution_row(
                    NamespaceId(Uuid::from_u128(1))
                ),
                1..15,
            ),
        ) {
            let rt =
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
            rt.block_on(async {
                let ns = NamespaceId(Uuid::from_u128(1));
                let store =
                    InMemoryVisibilityStore::default();
                let mut seen =
                    std::collections::HashSet::new();
                for row in &rows {
                    if seen.insert(row.run_key) {
                        // Upsert row
                        store
                            .upsert_execution(row)
                            .await
                            .unwrap();
                        // Compute and accumulate rollup
                        // deltas for new row
                        let deltas =
                            crate::rollup::compute_rollup_deltas(
                                None, row,
                            );
                        store
                            .accumulate_rollup(&deltas)
                            .await
                            .unwrap();
                    }
                }
                // Compare rollup count vs scan count
                // for ExecutionStatus dimension
                let rollup_result = store
                    .count_from_rollup(
                        ns,
                        ArchetypeId::WORKFLOW,
                        RollupDimension::ExecutionStatus,
                    )
                    .await
                    .unwrap();
                let scan_result = store
                    .count_executions(
                        ns,
                        &CompiledFilter::default(),
                        Some(GroupByField::System(
                            SystemField::ExecutionStatus,
                        )),
                    )
                    .await
                    .unwrap();
                prop_assert_eq!(
                    rollup_result.total_count,
                    scan_result.total_count
                );
                Ok(())
            })?;
        }
    }
}
