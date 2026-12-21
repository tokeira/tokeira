//! Visibility data model for the projection plane.
//!
//! `VisibilitySnapshot` is the archetype-neutral post-transition image the
//! projection sink applies monotonically. `ExecutionRow` remains the workflow
//! compatibility view consumed by existing Temporal list/count translation
//! while workflows migrate onto the snapshot protocol. `FilterExpr` is the
//! compiled representation of a user-supplied visibility query, and
//! `SearchAttrType` defines the typed dimensions that custom search attributes
//! can occupy. Together these types form the contract between the projection
//! sink and the query path.

use anyhow::{Result, anyhow};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use time::OffsetDateTime;
use tokeira_storage::ProjectionRecord;
use tokeira_types::{
    ArchetypeId, ExecutionStatus, Memo, NamespaceId, RunId, RunKey, SearchAttrValue,
    SearchAttributes, TaskQueueName, TransitionSeq, VisibilityLifecycleState, WorkflowId,
    WorkflowType,
};
use uuid::Uuid;

/// The predefined keyword used for workflow visibility partitions.
pub(crate) const NAMESPACE_DIVISION: &str = "TemporalNamespaceDivision";

/// FNV-1a/32 of `activity.activity` in the CHASM registry. This stays the
/// scope key even when a query explicitly names a public division.
pub(crate) const STORED_ACTIVITY_ARCHETYPE: ArchetypeId = ArchetypeId(356_119_067);

/// Decimal FarmHash fingerprint of the same name. Visibility compares the
/// keyword as text, including for ranges and prefixes (chasm/lib/activity/library.go:27-35,
/// chasm/registrable_component.go:205-207 and service/history/visibility_queue_task_executor.go:482-486 @ v1.32.0).
pub(crate) const ACTIVITY_DIVISION: &str = "3332429922";

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct AttrId(pub u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SearchAttrType {
    Keyword,
    KeywordList,
    Int,
    Bool,
    Double,
    Datetime,
    Text,
}

#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
#[error("unknown search attribute type database value {value}")]
pub struct SearchAttrTypeDecodeError {
    pub value: i16,
}

impl SearchAttrType {
    pub fn to_db_smallint(self) -> i16 {
        match self {
            Self::Keyword => 0,
            Self::KeywordList => 1,
            Self::Int => 2,
            Self::Bool => 3,
            Self::Double => 4,
            Self::Datetime => 5,
            Self::Text => 6,
        }
    }
}

impl TryFrom<i16> for SearchAttrType {
    type Error = SearchAttrTypeDecodeError;

    fn try_from(value: i16) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(Self::Keyword),
            1 => Ok(Self::KeywordList),
            2 => Ok(Self::Int),
            3 => Ok(Self::Bool),
            4 => Ok(Self::Double),
            5 => Ok(Self::Datetime),
            6 => Ok(Self::Text),
            value => Err(SearchAttrTypeDecodeError { value }),
        }
    }
}

/// Decode the stored JSON shape against the active definition. A producer
/// without type metadata can only infer Keyword for a string or Int for an
/// integral number. A later registration can also change which type reads
/// the same JSON. Callers can isolate incompatible values per attribute
/// (common/searchattribute/sadefs/encode_value.go:40-69,110-130 @ v1.32.0).
pub fn normalize_search_attr_value(
    expected: SearchAttrType,
    value: &SearchAttrValue,
) -> Result<SearchAttrValue> {
    match (expected, value) {
        (SearchAttrType::Text, SearchAttrValue::Keyword(text)) => {
            Ok(SearchAttrValue::Text(text.clone()))
        }
        (SearchAttrType::Keyword, SearchAttrValue::Text(text)) => {
            Ok(SearchAttrValue::Keyword(text.clone()))
        }
        (SearchAttrType::Double, SearchAttrValue::Int(number)) => {
            Ok(SearchAttrValue::Double(*number as f64))
        }
        // A JSON integer such as 3 can survive a Double registration only
        // as 3.0. The upper bound is exclusive because i64::MAX rounds up
        // to 2^63 as f64 and Rust would saturate the cast at that boundary.
        (SearchAttrType::Int, SearchAttrValue::Double(number))
            if number.fract() == 0.0
                && *number >= i64::MIN as f64
                && *number < -(i64::MIN as f64) =>
        {
            Ok(SearchAttrValue::Int(*number as i64))
        }
        (SearchAttrType::Keyword, SearchAttrValue::Datetime(time)) => Ok(SearchAttrValue::Keyword(
            tokeira_types::datetime_rfc3339(time),
        )),
        (SearchAttrType::Text, SearchAttrValue::Datetime(time)) => {
            Ok(SearchAttrValue::Text(tokeira_types::datetime_rfc3339(time)))
        }
        (
            SearchAttrType::Datetime,
            SearchAttrValue::Keyword(text) | SearchAttrValue::Text(text),
        ) => OffsetDateTime::parse(text, &time::format_description::well_known::Rfc3339)
            .map(SearchAttrValue::Datetime)
            .map_err(|_| anyhow!("invalid Datetime search attribute value")),
        (
            SearchAttrType::Keyword | SearchAttrType::Text | SearchAttrType::Datetime,
            SearchAttrValue::KeywordList(items),
        ) if items.len() == 1 => {
            normalize_search_attr_value(expected, &SearchAttrValue::Keyword(items[0].clone()))
        }
        _ if expected == search_attr_type_of(value) => Ok(value.clone()),
        _ => Err(anyhow!(
            "search attribute type mismatch: expected {:?}, got {:?}",
            expected,
            search_attr_type_of(value)
        )),
    }
}

/// A type change can leave a run with an incompatible value on every
/// later transition. Temporal SQL returns a
/// decode error before filtering nils (common/searchattribute/encode.go:91-100
/// and common/persistence/visibility/store/sql/visibility_store.go:800-826
/// @ v1.32.0). Omit just that field here so the close can still be published.
pub(crate) fn projected_value(
    name: &str,
    expected: SearchAttrType,
    value: &SearchAttrValue,
) -> Option<SearchAttrValue> {
    normalize_search_attr_value(expected, value)
        .inspect_err(|error| {
            tracing::warn!(attribute = name, %error, "Omitting incompatible visibility value");
        })
        .ok()
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AttrDescriptor {
    pub attr_id: AttrId,
    pub attr_type: SearchAttrType,
}

/// Complete post-transition visibility image for one execution.
///
/// This is the archetype-neutral contract between correctness producers and
/// the projection plane. It intentionally carries a full row image rather than
/// deltas: the sink can then apply "newest version wins" per
/// `(namespace_id, archetype_id, run_key)` and safely ignore retried or
/// out-of-order projection records.
#[derive(Clone, Debug, PartialEq)]
pub struct VisibilitySnapshot {
    /// Namespace owning the projected execution.
    pub namespace_id: NamespaceId,
    /// Execution archetype; `0` is the legacy workflow engine.
    pub archetype_id: ArchetypeId,
    /// Durable storage key for the execution.
    pub run_key: RunKey,
    /// User/business identifier for the archetype (`workflow_id`, `activity_id`, etc.).
    pub business_id: String,
    /// User-visible run identifier.
    pub run_id: RunId,
    /// Producer authority fence. A future authority migration bumps this value
    /// so older producers cannot regress the same projected row.
    pub authority_epoch: i64,
    /// Source transition sequence that produced this image.
    pub source_transition_seq: TransitionSeq,
    /// Archetype-specific status string used by compatibility queries.
    pub status_keyword: String,
    /// Cross-archetype open/closed/deleted discriminator.
    pub lifecycle_state: VisibilityLifecycleState,
    /// Execution start timestamp.
    pub start_time: OffsetDateTime,
    /// Last update timestamp represented by this snapshot.
    pub update_time: OffsetDateTime,
    /// Close timestamp when the execution is terminal.
    pub close_time: Option<OffsetDateTime>,
    /// Archetype-specific execution type, if one exists.
    pub execution_type: Option<String>,
    /// Task queue associated with the execution, if any.
    pub task_queue: Option<TaskQueueName>,
    /// Generic transition counter exposed through archetype-specific wire fields.
    pub transition_count: i64,
    /// Approximate serialized history/state size in bytes.
    pub history_size_bytes: i64,
    /// Memo values stored with the execution.
    pub memo: Memo,
    /// Complete typed search attributes for the current generation.
    pub search_attributes: SearchAttributes,
    /// Current search-attribute generation pointer.
    pub search_attr_generation: u64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ExecutionRow {
    /// Durable storage key for the projected workflow run.
    pub run_key: RunKey,
    /// Namespace that owns the workflow execution.
    pub namespace_id: NamespaceId,
    /// Archetype discriminator in the shared visibility index.
    ///
    /// Existing workflow rows always carry [`ArchetypeId::WORKFLOW`]. Keeping
    /// the field on the compatibility row prevents workflow visibility from
    /// depending on null-as-workflow conventions while CHASM activity rows are
    /// introduced beside it.
    pub archetype_id: ArchetypeId,
    /// Generic business identifier mirrored from `workflow_id` for workflow rows.
    pub business_id: String,
    /// Workflow identifier exposed through Temporal workflow list APIs.
    pub workflow_id: WorkflowId,
    /// User-visible run identifier.
    pub run_id: RunId,
    /// Projection authority fence for this row.
    ///
    /// The initial workflow producer uses epoch 0. A future workflow-to-CHASM
    /// migration must bump this value so a retired producer cannot overwrite
    /// rows emitted by the new authority.
    pub authority_epoch: i64,
    /// Transition sequence that produced the stored row image.
    pub source_transition_seq: TransitionSeq,
    /// Generic status keyword used by the shared visibility plane.
    pub status_keyword: String,
    /// Cross-archetype open/closed/deleted lifecycle state.
    pub lifecycle_state: VisibilityLifecycleState,
    /// Workflow type used by existing workflow visibility responses.
    pub workflow_type: WorkflowType,
    /// Workflow task queue used by existing workflow visibility filters.
    pub task_queue: TaskQueueName,
    /// Workflow-typed status retained for Temporal workflow API translation.
    pub status: ExecutionStatus,
    /// Workflow start timestamp.
    pub start_time: OffsetDateTime,
    /// Last projected update timestamp for the generic snapshot row.
    pub update_time: OffsetDateTime,
    /// Scheduled execution timestamp when distinct from start time.
    pub execution_time: Option<OffsetDateTime>,
    /// Close timestamp for terminal workflow rows.
    pub close_time: Option<OffsetDateTime>,
    /// Durable history length after the source transition.
    pub history_length: i64,
    /// Closed-run duration in nanoseconds, matching Temporal visibility shape.
    pub execution_duration: Option<i64>,
    /// Number of committed workflow transitions after the source transition.
    pub state_transition_count: i64,
    /// Approximate serialized history size in bytes.
    pub history_size_bytes: i64,
    /// Parent workflow id for child workflow rows.
    pub parent_workflow_id: Option<WorkflowId>,
    /// Parent run id for child workflow rows.
    pub parent_run_id: Option<RunId>,
    /// Canonical root workflow id for describe/list metadata.
    pub root_workflow_id: WorkflowId,
    /// Canonical root run id for describe/list metadata.
    pub root_run_id: RunId,
    /// Memo values attached to the workflow row.
    pub memo: Memo,
    /// Complete search-attribute image for the current generation.
    ///
    /// The old sink applied search attributes as patches. Task 23 moves toward
    /// full snapshots; retaining the image here lets the compatibility row
    /// participate in generation-based application without rereading index rows.
    pub search_attributes: SearchAttributes,
    /// Generic transition counter exposed through archetype-specific fields.
    pub transition_count: i64,
    /// Search-attribute generation pointer for the snapshot protocol.
    pub search_attr_generation: u64,
    /// Legacy search-attribute mutation counter used by existing tests.
    pub search_attr_version: u64,
}

impl ExecutionRow {
    /// Construct the workflow compatibility row carried by a projection record.
    ///
    /// Projection records are complete post-transition images, so this conversion
    /// deliberately does not consult an earlier row. That prevents fields omitted
    /// by an update-style conversion from surviving into a newer version.
    pub(crate) fn from_projection_record(record: &ProjectionRecord) -> Self {
        Self {
            run_key: record.run_key,
            namespace_id: record.context.namespace_id,
            archetype_id: record.context.archetype_id,
            business_id: record.context.business_id.clone(),
            workflow_id: record.context.workflow_id.clone(),
            run_id: record.context.run_id,
            authority_epoch: record.context.authority_epoch,
            source_transition_seq: record.transition_seq,
            status_keyword: record.context.status_keyword.clone(),
            lifecycle_state: record.context.lifecycle_state,
            workflow_type: record.context.workflow_type.clone(),
            task_queue: record.context.task_queue.clone(),
            status: record.context.execution_status,
            start_time: record.context.start_time,
            update_time: record.context.update_time,
            execution_time: record.context.execution_time,
            close_time: record.context.close_time,
            history_length: record.context.history_length,
            execution_duration: record.context.execution_duration,
            state_transition_count: record.context.state_transition_count,
            history_size_bytes: record.context.history_size_bytes,
            parent_workflow_id: record.context.parent_workflow_id.clone(),
            parent_run_id: record.context.parent_run_id,
            root_workflow_id: record
                .context
                .root_workflow_id
                .clone()
                .unwrap_or_else(|| record.context.workflow_id.clone()),
            root_run_id: record.context.root_run_id.unwrap_or(record.context.run_id),
            memo: record.context.memo.clone(),
            search_attributes: record.context.search_attributes.clone(),
            transition_count: record.context.transition_count,
            search_attr_generation: record.context.search_attr_generation,
            search_attr_version: 0,
        }
    }

    /// Mirror a workflow visibility snapshot into the legacy workflow query row.
    ///
    /// Activity snapshots use the dedicated activity list/count surface. Reject
    /// them here so workflow queries cannot expose another archetype's rows.
    pub fn from_workflow_snapshot(snapshot: &VisibilitySnapshot) -> Option<Self> {
        if snapshot.archetype_id != ArchetypeId::WORKFLOW {
            return None;
        }
        let status = workflow_status_from_keyword(&snapshot.status_keyword)?;
        let workflow_id = WorkflowId(snapshot.business_id.clone());
        let workflow_type = WorkflowType(snapshot.execution_type.clone().unwrap_or_default());
        let task_queue = snapshot
            .task_queue
            .clone()
            .unwrap_or_else(|| TaskQueueName(String::new()));
        Some(Self {
            run_key: snapshot.run_key,
            namespace_id: snapshot.namespace_id,
            archetype_id: snapshot.archetype_id,
            business_id: snapshot.business_id.clone(),
            workflow_id,
            run_id: snapshot.run_id,
            authority_epoch: snapshot.authority_epoch,
            source_transition_seq: snapshot.source_transition_seq,
            status_keyword: snapshot.status_keyword.clone(),
            lifecycle_state: snapshot.lifecycle_state,
            workflow_type,
            task_queue,
            status,
            start_time: snapshot.start_time,
            update_time: snapshot.update_time,
            execution_time: Some(snapshot.start_time),
            close_time: snapshot.close_time,
            history_length: snapshot.transition_count,
            execution_duration: None,
            state_transition_count: snapshot.transition_count,
            history_size_bytes: snapshot.history_size_bytes,
            parent_workflow_id: None,
            parent_run_id: None,
            root_workflow_id: WorkflowId(snapshot.business_id.clone()),
            root_run_id: snapshot.run_id,
            memo: snapshot.memo.clone(),
            search_attributes: snapshot.search_attributes.clone(),
            transition_count: snapshot.transition_count,
            search_attr_generation: snapshot.search_attr_generation,
            search_attr_version: snapshot.search_attr_generation,
        })
    }

    /// Build the generic snapshot for this workflow row.
    ///
    /// The workflow-specific fields remain available for existing Temporal
    /// list/count translation, while the sink can reason over the
    /// archetype-neutral `VisibilitySnapshot` contract introduced for CHASM.
    pub fn to_snapshot(&self) -> VisibilitySnapshot {
        VisibilitySnapshot {
            namespace_id: self.namespace_id,
            archetype_id: self.archetype_id,
            run_key: self.run_key,
            business_id: self.business_id.clone(),
            run_id: self.run_id,
            authority_epoch: self.authority_epoch,
            source_transition_seq: self.source_transition_seq,
            status_keyword: self.status_keyword.clone(),
            lifecycle_state: self.lifecycle_state,
            start_time: self.start_time,
            update_time: self.update_time,
            close_time: self.close_time,
            execution_type: Some(self.workflow_type.0.clone()),
            task_queue: Some(self.task_queue.clone()),
            transition_count: self.transition_count,
            history_size_bytes: self.history_size_bytes,
            memo: self.memo.clone(),
            search_attributes: self.search_attributes.clone(),
            search_attr_generation: self.search_attr_generation,
        }
    }
}

/// Return true when an incoming visibility version can replace `current`.
///
/// Projectors may retry or observe records out of order. Comparing the
/// authority epoch first and source transition second enforces the design rule
/// that a retired producer cannot regress a row owned by a newer authority, and
/// that duplicate records from the same authority are idempotent no-ops.
pub fn visibility_version_is_newer(
    current: Option<&ExecutionRow>,
    authority_epoch: i64,
    source_transition_seq: TransitionSeq,
) -> bool {
    current.is_none_or(|row| {
        (authority_epoch, source_transition_seq.0)
            > (row.authority_epoch, row.source_transition_seq.0)
    })
}

/// Return the canonical workflow status keyword stored in generic visibility.
pub fn workflow_status_keyword(status: ExecutionStatus) -> String {
    format!("{status:?}")
}

/// Decode a workflow status keyword produced by [`workflow_status_keyword`].
pub fn workflow_status_from_keyword(value: &str) -> Option<ExecutionStatus> {
    match value {
        "Running" => Some(ExecutionStatus::Running),
        "Paused" => Some(ExecutionStatus::Paused),
        "Completed" => Some(ExecutionStatus::Completed),
        "Failed" => Some(ExecutionStatus::Failed),
        "Cancelled" => Some(ExecutionStatus::Cancelled),
        "Terminated" => Some(ExecutionStatus::Terminated),
        "ContinuedAsNew" => Some(ExecutionStatus::ContinuedAsNew),
        "TimedOut" => Some(ExecutionStatus::TimedOut),
        _ => None,
    }
}

/// Map workflow terminal/open status into the archetype-neutral lifecycle column.
pub fn workflow_lifecycle_state(status: ExecutionStatus) -> VisibilityLifecycleState {
    if status.is_open() {
        VisibilityLifecycleState::Open
    } else {
        VisibilityLifecycleState::Closed
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum FilterExpr {
    And(Box<FilterExpr>, Box<FilterExpr>),
    Or(Box<FilterExpr>, Box<FilterExpr>),
    Not(Box<FilterExpr>),
    IsNull {
        field: FieldRef,
    },
    Compare {
        field: FieldRef,
        op: CompareOp,
        value: FilterValue,
    },
    In {
        field: FieldRef,
        values: Vec<FilterValue>,
    },
    Between {
        field: FieldRef,
        low: FilterValue,
        high: FilterValue,
    },
    StartsWith {
        field: FieldRef,
        prefix: String,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub enum FieldRef {
    System(SystemField),
    Custom {
        name: String,
        attr_id: AttrId,
        attr_type: SearchAttrType,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SystemField {
    /// Component queries compare the archetype as an integer.
    Archetype,
    WorkflowId,
    RunId,
    WorkflowType,
    TaskQueue,
    ExecutionStatus,
    StartTime,
    ExecutionTime,
    CloseTime,
    HistoryLength,
    ExecutionDuration,
    StateTransitionCount,
    HistorySizeBytes,
    ParentWorkflowId,
    ParentRunId,
    RootWorkflowId,
    RootRunId,
    /// Activities expose the archetype id as a decimal keyword, so even range
    /// and prefix comparisons use its string form.
    ActivityDivision,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CompareOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

#[derive(Clone, Debug, PartialEq)]
pub enum FilterValue {
    String(String),
    Int(i64),
    Float(f64),
    Bool(bool),
    Datetime(OffsetDateTime),
}

#[derive(Clone, Debug, PartialEq, Default)]
pub struct CompiledFilter {
    pub expr: Option<FilterExpr>,
    /// Forced archetype scope for the query, or `None` to span all archetypes.
    ///
    /// The visibility endpoints set this *after* compiling the user query
    /// (workflow endpoints → [`ArchetypeId::WORKFLOW`], activity endpoints → the
    /// activity archetype) so the shared index never leaks one archetype's rows
    /// into another's list/count, and a user query cannot escape the scope
    /// (Requirement 13.1). `None` (the default) is for store-mechanics tests.
    pub archetype: Option<ArchetypeId>,
}

impl CompiledFilter {
    /// Only a lone division absence test can be answered by subtracting divided
    /// runs from the workflow status rollup. Any other predicate needs the rows.
    pub(crate) fn default_division_id(&self) -> Option<AttrId> {
        match &self.expr {
            Some(FilterExpr::IsNull {
                field:
                    FieldRef::Custom {
                        name,
                        attr_id,
                        attr_type: SearchAttrType::Keyword,
                    },
            }) if self.archetype == Some(ArchetypeId::WORKFLOW) && name == NAMESPACE_DIVISION => {
                Some(*attr_id)
            }
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SortOrder {
    Default,
    StartTimeAsc,
    StartTimeDesc,
    CloseTimeAsc,
    CloseTimeDesc,
    /// Public workflow lists put open runs first and break ties by ascending
    /// run id. Component cursors retain the store's default run-key order.
    Workflow,
}

/// An unreadable cursor or one issued for a different list order. The client
/// cannot safely infer a position in the new order from the old cursor.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
#[error("Invalid visibility page token. The listing must restart from its first page.")]
pub struct InvalidVisibilityPageToken;

#[derive(Clone, Debug, PartialEq)]
pub struct PageToken {
    pub close_time: Option<OffsetDateTime>,
    pub start_time: OffsetDateTime,
    pub run_key: RunKey,
    pub sort_order: SortOrder,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PageBounds {
    pub limit: usize,
    pub after: Option<PageToken>,
}

pub const MAX_PAGE_SIZE: usize = 1000;

#[derive(Serialize, Deserialize)]
struct PageTokenWire {
    ct: Option<i64>,
    st: i64,
    rk: String,
    so: SortOrder,
}

impl PageToken {
    /// A full page always has a continuation, even when the next read will
    /// return zero rows (common/persistence/visibility/store/sql/visibility_store.go:424-447 @ v1.32.0).
    pub(crate) fn for_page(rows: &[ExecutionRow], limit: usize, sort: SortOrder) -> Option<Self> {
        rows.last()
            .filter(|_| rows.len() == limit)
            .map(|row| Self::after(row, sort))
    }

    /// A run key cannot resume a run-id order, even though both are UUIDs.
    pub(crate) fn check_order(&self, sort: SortOrder) -> Result<(), InvalidVisibilityPageToken> {
        if self.sort_order != sort {
            return Err(InvalidVisibilityPageToken);
        }
        Ok(())
    }

    /// The sort tag determines which UUID the cursor carries. The public workflow
    /// order uses the wire run id, which can differ from the internal run key.
    fn after(row: &ExecutionRow, sort_order: SortOrder) -> Self {
        Self {
            close_time: row.close_time,
            start_time: row.start_time,
            run_key: if sort_order == SortOrder::Workflow {
                RunKey(row.run_id.0)
            } else {
                row.run_key
            },
            sort_order,
        }
    }

    pub fn encode(&self) -> Result<String> {
        let wire = PageTokenWire {
            ct: self.close_time.map(|v| v.unix_timestamp_nanos() as i64),
            st: self.start_time.unix_timestamp_nanos() as i64,
            rk: self.run_key.0.to_string(),
            so: self.sort_order,
        };
        let json = serde_json::to_vec(&wire)?;
        Ok(STANDARD.encode(json))
    }

    /// Reject malformed client input uniformly, without exposing decoder details.
    pub fn decode(s: &str) -> Result<Self, InvalidVisibilityPageToken> {
        let decoded = STANDARD.decode(s).map_err(|_| InvalidVisibilityPageToken)?;
        let wire: PageTokenWire =
            serde_json::from_slice(&decoded).map_err(|_| InvalidVisibilityPageToken)?;
        let run_key = RunKey(Uuid::parse_str(&wire.rk).map_err(|_| InvalidVisibilityPageToken)?);
        Ok(Self {
            close_time: wire
                .ct
                .map(|v| OffsetDateTime::from_unix_timestamp_nanos(v as i128))
                .transpose()
                .map_err(|_| InvalidVisibilityPageToken)?,
            start_time: OffsetDateTime::from_unix_timestamp_nanos(wire.st as i128)
                .map_err(|_| InvalidVisibilityPageToken)?,
            run_key,
            sort_order: wire.so,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum RollupDimension {
    ExecutionStatus,
    WorkflowType,
    TaskQueue,
}

#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
#[error("unknown rollup dimension database value {value}")]
pub struct RollupDimensionDecodeError {
    pub value: i16,
}

impl RollupDimension {
    pub fn to_db_smallint(self) -> i16 {
        match self {
            Self::ExecutionStatus => 0,
            Self::WorkflowType => 1,
            Self::TaskQueue => 2,
        }
    }
}

impl TryFrom<i16> for RollupDimension {
    type Error = RollupDimensionDecodeError;

    fn try_from(value: i16) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(Self::ExecutionStatus),
            1 => Ok(Self::WorkflowType),
            2 => Ok(Self::TaskQueue),
            value => Err(RollupDimensionDecodeError { value }),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct RollupDelta {
    pub namespace_id: NamespaceId,
    /// The archetype this count belongs to. Rollups are archetype-scoped so a
    /// `status = "Running"` count never mixes workflows and activities
    /// (Requirement 10.1; see reference/DECISION-visibility-dsql-schema.md).
    pub archetype_id: ArchetypeId,
    pub dimension: RollupDimension,
    pub value: String,
    /// Counter stripe = `hash(run_key) % ROLLUP_STRIPES`, so concurrent applies for
    /// different executions spread across counter rows (DSQL hot-key avoidance). A
    /// `+1`/`-1` pair for the same execution shares a stripe and cancels. The
    /// in-memory store ignores it (it aggregates per `(archetype, dimension, value)`);
    /// the DSQL store keys counter rows by it.
    pub stripe: i32,
    pub delta: i64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RollupCounter {
    pub value: String,
    pub count: i64,
}

#[derive(Clone, Debug, PartialEq)]
pub enum GroupByField {
    System(SystemField),
    Custom {
        name: String,
        attr_id: AttrId,
        attr_type: SearchAttrType,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub struct ListResult {
    pub rows: Vec<ExecutionRow>,
    pub next_page_token: Option<PageToken>,
}

#[derive(Clone, Debug, PartialEq, Default)]
pub struct CountResult {
    pub total_count: i64,
    pub groups: Vec<RollupCounter>,
}

/// The workflow status names, by enum number (`enums/v1/workflow.pb.go:338-360`,
/// `go.temporal.io/api@v1.63.5`).
pub(crate) const STATUS_NAMES: [(&str, &str); 9] = [
    ("Unspecified", "WORKFLOW_EXECUTION_STATUS_UNSPECIFIED"),
    ("Running", "WORKFLOW_EXECUTION_STATUS_RUNNING"),
    ("Completed", "WORKFLOW_EXECUTION_STATUS_COMPLETED"),
    ("Failed", "WORKFLOW_EXECUTION_STATUS_FAILED"),
    ("Canceled", "WORKFLOW_EXECUTION_STATUS_CANCELED"),
    ("Terminated", "WORKFLOW_EXECUTION_STATUS_TERMINATED"),
    (
        "ContinuedAsNew",
        "WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW",
    ),
    ("TimedOut", "WORKFLOW_EXECUTION_STATUS_TIMED_OUT"),
    ("Paused", "WORKFLOW_EXECUTION_STATUS_PAUSED"),
];

impl CountResult {
    /// SQL groups on the stored column. Render NULL only after ordering so a
    /// missing division follows every keyword, including a stored empty string
    /// (common/persistence/sql/sqlplugin/postgresql/query_converter.go:194-209
    /// and common/persistence/sql/sqlplugin/visibility.go:217-223 @ v1.32.0).
    pub(crate) fn grouped_attributes(
        name: &str,
        buckets: impl IntoIterator<Item = (Option<String>, i64)>,
    ) -> Self {
        let mut buckets: Vec<_> = buckets.into_iter().collect();
        buckets.sort_unstable_by(|(a, _), (b, _)| {
            if name == NAMESPACE_DIVISION {
                a.is_none().cmp(&b.is_none()).then_with(|| a.cmp(b))
            } else {
                a.cmp(b)
            }
        });
        let groups = buckets
            .into_iter()
            .map(|(value, count)| RollupCounter {
                value: value.unwrap_or_default(),
                count,
            })
            .collect();
        Self::from_ordered_groups(groups)
    }

    /// SQL does not specify bucket order. Use the enum numbers for statuses and
    /// byte order for other keywords so both stores return the same sequence
    /// (common/persistence/sql/sqlplugin/postgresql/query_converter.go:183-209 @ v1.32.0).
    pub(crate) fn grouped(mut groups: Vec<RollupCounter>, status: bool) -> Self {
        if status {
            for bucket in &mut groups {
                // The projection stores Rust's variant name. The SQL plugin
                // returns the API short name (common/persistence/sql/sqlplugin/visibility.go:193-202 @ v1.32.0).
                if bucket.value == "Cancelled" {
                    bucket.value = "Canceled".into();
                }
            }
            let rank = |value: &str| {
                STATUS_NAMES
                    .iter()
                    .position(|(name, _)| *name == value)
                    .unwrap_or(usize::MAX)
            };
            groups.sort_unstable_by(|a, b| {
                rank(&a.value)
                    .cmp(&rank(&b.value))
                    .then_with(|| a.value.cmp(&b.value))
            });
        } else {
            groups.sort_unstable_by(|a, b| a.value.cmp(&b.value));
        }
        Self::from_ordered_groups(groups)
    }

    fn from_ordered_groups(groups: Vec<RollupCounter>) -> Self {
        Self {
            total_count: groups.iter().map(|bucket| bucket.count).sum(),
            groups,
        }
    }
}

pub fn search_attr_type_of(value: &SearchAttrValue) -> SearchAttrType {
    match value {
        SearchAttrValue::Keyword(_) => SearchAttrType::Keyword,
        SearchAttrValue::KeywordList(_) => SearchAttrType::KeywordList,
        SearchAttrValue::Int(_) => SearchAttrType::Int,
        SearchAttrValue::Bool(_) => SearchAttrType::Bool,
        SearchAttrValue::Double(_) => SearchAttrType::Double,
        SearchAttrValue::Datetime(_) => SearchAttrType::Datetime,
        SearchAttrValue::Text(_) => SearchAttrType::Text,
    }
}

pub(crate) fn text_search_tokens(text: &str) -> Vec<String> {
    let mut out = std::collections::HashSet::new();
    let mut token = String::new();
    for ch in text.chars() {
        if ch.is_ascii_alphanumeric() {
            token.push(ch.to_ascii_lowercase());
        } else if !token.is_empty() {
            out.insert(std::mem::take(&mut token));
        }
    }
    if !token.is_empty() {
        out.insert(token);
    }
    out.into_iter().collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn page_token_round_trips() {
        let token = PageToken {
            close_time: Some(OffsetDateTime::from_unix_timestamp(123).unwrap()),
            start_time: OffsetDateTime::from_unix_timestamp(45).unwrap(),
            run_key: RunKey(Uuid::from_u128(7)),
            sort_order: SortOrder::CloseTimeDesc,
        };

        let encoded = token.encode().unwrap();
        let decoded = PageToken::decode(&encoded).unwrap();

        assert_eq!(decoded, token);
    }

    #[test]
    fn page_token_decode_rejects_invalid_input() {
        for token in [
            "not-base64".to_owned(),
            STANDARD.encode("not JSON"),
            STANDARD.encode(r#"{"ct":null,"st":0,"rk":"bad","so":"Default"}"#),
        ] {
            assert_eq!(PageToken::decode(&token), Err(InvalidVisibilityPageToken));
        }
    }

    #[test]
    fn search_attr_type_database_encoding_is_stable() {
        let cases = [
            (SearchAttrType::Keyword, 0),
            (SearchAttrType::KeywordList, 1),
            (SearchAttrType::Int, 2),
            (SearchAttrType::Bool, 3),
            (SearchAttrType::Double, 4),
            (SearchAttrType::Datetime, 5),
            (SearchAttrType::Text, 6),
        ];

        for (attr_type, value) in cases {
            assert_eq!(attr_type.to_db_smallint(), value);
            assert_eq!(SearchAttrType::try_from(value), Ok(attr_type));
        }
    }

    #[test]
    fn search_attr_type_rejects_unknown_database_values() {
        for value in [7, -1, 100] {
            assert_eq!(
                SearchAttrType::try_from(value),
                Err(SearchAttrTypeDecodeError { value })
            );
        }
    }

    #[test]
    fn registered_schema_resolves_ambiguous_string_search_attributes() {
        let text = normalize_search_attr_value(
            SearchAttrType::Text,
            &SearchAttrValue::Keyword("searchable phrase".into()),
        )
        .unwrap();
        assert_eq!(text, SearchAttrValue::Text("searchable phrase".into()));

        let timestamp = "2026-07-12T13:14:15Z";
        let datetime = normalize_search_attr_value(
            SearchAttrType::Datetime,
            &SearchAttrValue::Keyword(timestamp.into()),
        )
        .unwrap();
        assert_eq!(
            datetime,
            SearchAttrValue::Datetime(
                OffsetDateTime::parse(timestamp, &time::format_description::well_known::Rfc3339)
                    .unwrap()
            )
        );
    }

    #[test]
    fn registration_decodes_compatible_json_shapes() {
        let time = OffsetDateTime::UNIX_EPOCH;
        let timestamp = "1970-01-01T00:00:00Z";
        for (stored, expected) in [
            (SearchAttrValue::Int(3), SearchAttrValue::Double(3.0)),
            (
                SearchAttrValue::Text("note".into()),
                SearchAttrValue::Keyword("note".into()),
            ),
            (
                SearchAttrValue::Datetime(time),
                SearchAttrValue::Keyword(timestamp.into()),
            ),
            (
                SearchAttrValue::Datetime(time),
                SearchAttrValue::Text(timestamp.into()),
            ),
            (
                SearchAttrValue::Text(timestamp.into()),
                SearchAttrValue::Datetime(time),
            ),
            (
                SearchAttrValue::KeywordList(vec!["note".into()]),
                SearchAttrValue::Text("note".into()),
            ),
        ] {
            assert_eq!(
                normalize_search_attr_value(search_attr_type_of(&expected), &stored).unwrap(),
                expected
            );
        }
    }

    #[test]
    fn registered_schema_rejects_structurally_incompatible_search_attributes() {
        let error = normalize_search_attr_value(
            SearchAttrType::Int,
            &SearchAttrValue::Keyword("not-an-integer".into()),
        )
        .unwrap_err();
        assert!(error.to_string().contains("type mismatch"));
    }

    #[test]
    fn rollup_dimension_database_encoding_is_stable() {
        let cases = [
            (RollupDimension::ExecutionStatus, 0),
            (RollupDimension::WorkflowType, 1),
            (RollupDimension::TaskQueue, 2),
        ];

        for (dimension, value) in cases {
            assert_eq!(dimension.to_db_smallint(), value);
            assert_eq!(RollupDimension::try_from(value), Ok(dimension));
        }
    }

    #[test]
    fn rollup_dimension_rejects_unknown_database_values() {
        for value in [3, -1, 100] {
            assert_eq!(
                RollupDimension::try_from(value),
                Err(RollupDimensionDecodeError { value })
            );
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn search_attr_type_database_encoding_round_trips(
            attr_type in prop_oneof![
                Just(SearchAttrType::Keyword),
                Just(SearchAttrType::KeywordList),
                Just(SearchAttrType::Int),
                Just(SearchAttrType::Bool),
                Just(SearchAttrType::Double),
                Just(SearchAttrType::Datetime),
                Just(SearchAttrType::Text),
            ],
        ) {
            prop_assert_eq!(
                SearchAttrType::try_from(attr_type.to_db_smallint()),
                Ok(attr_type)
            );
        }

        #[test]
        fn rollup_dimension_database_encoding_round_trips(
            dimension in prop_oneof![
                Just(RollupDimension::ExecutionStatus),
                Just(RollupDimension::WorkflowType),
                Just(RollupDimension::TaskQueue),
            ],
        ) {
            prop_assert_eq!(
                RollupDimension::try_from(dimension.to_db_smallint()),
                Ok(dimension)
            );
        }
    }
}
