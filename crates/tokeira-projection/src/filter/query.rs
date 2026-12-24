//! The visibility query converter: syntax tree → typed [`FilterExpr`].
//!
//! Every public visibility query (`ListWorkflowExecutions`, `CountWorkflowExecutions`,
//! the activity list and count, and the strings Tokeira builds for the legacy
//! open/closed lists) and the embedder component query pass through
//! [`compile_query`]. It reads a query the way Temporal `1.32.0`'s default (unified)
//! converter does (`common/persistence/visibility/store/query/converter.go @
//! v1.32.0`): which forms it accepts, how it resolves each field name, how it types
//! each literal, and the exact text of each refusal.
//!
//! Contract:
//! - A refusal is a [`QueryRefusal`] whose text is what `1.32.0` prints after
//!   `invalid query: `. A registry that cannot be read is an
//!   `AttributeLookupError`, never a refusal, so a
//!   storage fault never reaches the caller as `INVALID_ARGUMENT`.
//! - Refusal precedence follows `convertSelectStmt` (`converter.go:258-323`): parse,
//!   `LIMIT`, the `WHERE` expression left to right (within a comparison: field, then
//!   value, then operator), the number of `GROUP BY` fields, each `GROUP BY` field,
//!   each `ORDER BY` field, then the SQL store's `ORDER BY` refusal
//!   (`store/sql/visibility_store.go:970-973 @ v1.32.0`).
//! - Field names are resolved before the synchronous walk, in one registry read per
//!   distinct name. Resolution failures are recorded, not raised, so the walk still
//!   reports the leftmost failing comparison first.
//! - The forced archetype scope is never set here: the caller sets
//!   `CompiledFilter::archetype` after compilation, so no query text can reach it.

mod printable;
pub use printable::is_go_printable;

use std::collections::HashMap;

use anyhow::Result;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokeira_types::{ArchetypeId, NamespaceId};

use super::{
    AttributeLookupError, NO_ARCHETYPE_MATCH, SqlFailure, SqlFailureCause, archetype_division_to_id,
};
use crate::{
    query_parser::{ComparisonOp, Expr, IsSuffix, ParsedQuery, Value, parse_query},
    store::VisibilityStore,
    system_attrs::{STANDARD_SEARCH_ATTRIBUTES, StandardSearchAttrCategory},
    types::{
        CompareOp, CompiledFilter, FieldRef, FilterExpr, FilterValue, GroupByField,
        NAMESPACE_DIVISION, STATUS_NAMES, SearchAttrType, SystemField,
    },
};

/// Which endpoint family a query serves. It selects the alias set a field name may
/// resolve through and how the namespace division is read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QuerySurface {
    /// `ListWorkflowExecutions`, `CountWorkflowExecutions` and the legacy lists.
    Workflow,
    /// `ListActivityExecutions` and `CountActivityExecutions` over the given
    /// activity archetype; the activity aliases resolve only here.
    Activity(ArchetypeId),
    /// The embedder component query. It keeps reading `archetype` and
    /// `TemporalNamespaceDivision` as the archetype-id column
    /// (`.kiro/specs/chasm-foundation/reference/DECISION-temporal-namespace-division.md`).
    Component,
}

/// A compiled query: the filter and the validated `GROUP BY` field, if any.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct CompiledQuery {
    /// Includes the workflow division default. Callers still force the archetype.
    pub filter: CompiledFilter,
    /// Only counts aggregate. Lists validate the clause and use just the filter.
    pub group_by: Option<GroupByField>,
}

/// A query the converter refuses. The text is what follows `invalid query: `.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct QueryRefusal(pub String);

/// Compile a visibility query for `surface`.
///
/// An empty workflow query still selects the default division. Errors are
/// a [`QueryRefusal`] for conversion failures, an `AttributeLookupError` for
/// registry failures, or a deferred SQL failure for a scalar tuple.
/// The query service supplies the operation name for the last case.
pub async fn compile_query<S: VisibilityStore + ?Sized>(
    input: Option<&str>,
    namespace_id: NamespaceId,
    store: &S,
    surface: QuerySurface,
) -> Result<CompiledQuery> {
    let parsed = parse_query(input.unwrap_or_default()).map_err(|error| QueryRefusal(error.0))?;
    let mut names = Vec::new();
    collect_query_columns(&parsed, &mut names);
    let mut resolved = HashMap::new();
    for name in names {
        if !resolved.contains_key(name) {
            let field = resolve_field(name, namespace_id, store, surface).await?;
            resolved.insert(name.to_owned(), field);
        }
    }
    let mut compiler = Compiler {
        resolved: &resolved,
        sql_failure: None,
    };
    let mut compiled = compiler.compile(&parsed)?;
    // Only a successful conversion may reach SQL. Never let a discarded
    // predicate turn into an unfiltered read (common/persistence/visibility/store/sql/visibility_store.go:395-422,635-650 @ v1.32.0).
    if let Some(mut failure) = compiler.sql_failure {
        failure.grouped = compiled.group_by.is_some();
        return Err(failure.into());
    }
    // Even a grouping alias suppresses the default, but a custom field shadowing
    // that alias does not (common/persistence/visibility/store/query/converter.go:196-232,507-509 @ v1.32.0).
    // Only explicit names need resolution. The predefined keyword's ID is
    // known before registration, when IS NULL matches every workflow.
    if surface == QuerySurface::Workflow
        && !resolved
            .values()
            .flatten()
            .any(|field| field.name == NAMESPACE_DIVISION)
    {
        let default = FilterExpr::IsNull {
            field: FieldRef::Custom {
                name: NAMESPACE_DIVISION.to_owned(),
                attr_id: store.division_attr_id(namespace_id),
                attr_type: SearchAttrType::Keyword,
            },
        };
        compiled.filter.expr = Some(match compiled.filter.expr {
            Some(user) => FilterExpr::And(Box::new(default), Box::new(user)),
            None => default,
        });
    }
    Ok(compiled)
}

/// What a resolved field name stands for.
#[derive(Clone, Debug, PartialEq)]
struct Resolved {
    field: FieldRef,
    /// The search attribute's own name (`1.32.0`'s `FieldName`), which the
    /// `GROUP BY` allowlist reads; the name as written is the map key.
    name: String,
    attr_type: SearchAttrType,
    reader: Reader,
}

/// The value reader a field selects (`parseSQLVal`, `converter.go:606-638 @ v1.32.0`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reader {
    Plain,
    ExecutionStatus,
    ExecutionDuration,
    /// The component surface's division/archetype reading.
    Archetype,
}

/// Keep converter order, including trailing clauses, so callers can resolve
/// each distinct alias once before compiling the predicates.
pub(super) fn collect_query_columns<'a>(query: &'a ParsedQuery, out: &mut Vec<&'a str>) {
    if let Some(expr) = &query.filter {
        collect_expr_columns(expr, out);
    }
    for value in query.group_by.iter().chain(&query.order_by) {
        if let Value::Column(column) = value {
            out.push(&column.name);
        }
    }
}

fn collect_expr_columns<'a>(expr: &'a Expr, out: &mut Vec<&'a str>) {
    match expr {
        Expr::And(left, right) | Expr::Or(left, right) => {
            collect_expr_columns(left, out);
            collect_expr_columns(right, out);
        }
        Expr::Not(inner) | Expr::Paren(inner) => collect_expr_columns(inner, out),
        Expr::Comparison { left, .. } | Expr::Range { left, .. } | Expr::Is { left, .. } => {
            if let Value::Column(column) = left.as_ref() {
                out.push(&column.name);
            }
        }
        // A bare column is refused as incomplete without being resolved
        // (`converter.go:349-350 @ v1.32.0`).
        Expr::Value(_) => {}
    }
}

/// System attributes Tokeira keeps as dedicated columns.
fn system_field(name: &str) -> Option<SystemField> {
    Some(match name {
        "WorkflowId" => SystemField::WorkflowId,
        "RunId" => SystemField::RunId,
        "WorkflowType" => SystemField::WorkflowType,
        "TaskQueue" => SystemField::TaskQueue,
        "ExecutionStatus" => SystemField::ExecutionStatus,
        "StartTime" => SystemField::StartTime,
        "ExecutionTime" => SystemField::ExecutionTime,
        "CloseTime" => SystemField::CloseTime,
        "HistoryLength" => SystemField::HistoryLength,
        "ExecutionDuration" => SystemField::ExecutionDuration,
        "StateTransitionCount" => SystemField::StateTransitionCount,
        "HistorySizeBytes" => SystemField::HistorySizeBytes,
        "ParentWorkflowId" => SystemField::ParentWorkflowId,
        "ParentRunId" => SystemField::ParentRunId,
        "RootWorkflowId" => SystemField::RootWorkflowId,
        "RootRunId" => SystemField::RootRunId,
        _ => return None,
    })
}

fn system_resolved(name: &str, field: SystemField) -> Resolved {
    let attr_type = STANDARD_SEARCH_ATTRIBUTES
        .iter()
        .find(|attr| attr.name == name)
        .map_or(SearchAttrType::Keyword, |attr| attr.attr_type);
    let reader = match field {
        SystemField::ExecutionStatus => Reader::ExecutionStatus,
        SystemField::ExecutionDuration => Reader::ExecutionDuration,
        _ => Reader::Plain,
    };
    Resolved {
        field: FieldRef::System(field),
        name: name.to_owned(),
        attr_type,
        reader,
    }
}

/// Resolve a field name as `ResolveSearchAttributeAlias` does
/// (`common/persistence/visibility/store/query/resolve.go:13-85 @ v1.32.0`): a
/// registered custom attribute; then, on the activity surface, the activity
/// archetype's aliases; then a system or predefined attribute of that exact name;
/// then `ScheduleId`/`TemporalScheduleId` as `WorkflowId`; then the name with the
/// `Temporal` prefix removed or added. `Ok(None)` is an unknown name.
async fn resolve_field<S: VisibilityStore + ?Sized>(
    name: &str,
    namespace_id: NamespaceId,
    store: &S,
    surface: QuerySurface,
) -> Result<Option<Resolved>> {
    // No registry name can contain NUL. Avoid binding an impossible name.
    if name.contains('\0') {
        return Ok(None);
    }
    if surface == QuerySurface::Component && matches!(name, NAMESPACE_DIVISION | "archetype") {
        // The embedder contract: both names are the archetype-id column, compared as
        // a division name or id (`archetype_division_to_id`).
        return Ok(Some(Resolved {
            field: FieldRef::System(SystemField::Archetype),
            name: name.to_owned(),
            attr_type: SearchAttrType::Keyword,
            reader: Reader::Archetype,
        }));
    }
    if surface == QuerySurface::Component && name == "ExecutionStatus" {
        // A component's status keyword is whatever its archetype writes, not a
        // workflow status, so it is read as a plain keyword — as a CHASM archetype's
        // own status attribute is in `1.32.0` (`chasm/lib/activity/activity.go:81`).
        return Ok(Some(Resolved {
            field: FieldRef::System(SystemField::ExecutionStatus),
            name: name.to_owned(),
            attr_type: SearchAttrType::Keyword,
            reader: Reader::Plain,
        }));
    }
    let standard = STANDARD_SEARCH_ATTRIBUTES
        .iter()
        .any(|attr| attr.name == name);
    // Only a name that is not a system or predefined attribute can be a custom one
    // (`sadefs.IsMappable`), so a registered custom name shadows nothing standard.
    if !standard && let Some(found) = registered(name, namespace_id, store).await? {
        return Ok(Some(found));
    }
    if let QuerySurface::Activity(_) = surface
        && let Some(found) = activity_alias(name)
    {
        return Ok(Some(found));
    }
    if let Some(found) = standard_attr(name, namespace_id, store, surface).await? {
        return Ok(Some(found));
    }
    let candidate = if name.strip_prefix("Temporal").unwrap_or(name) == "ScheduleId" {
        // The value is compared as given: the schedule-id prefix rewrite belongs to
        // the schedule list alone (`converter.go:518-532`,
        // `service/worker/scheduler/schedule_id_query_rewriter.go:169 @ v1.32.0`).
        "WorkflowId".to_owned()
    } else if let Some(stripped) = name.strip_prefix("Temporal") {
        stripped.to_owned()
    } else {
        format!("Temporal{name}")
    };
    standard_attr(&candidate, namespace_id, store, surface).await
}

/// The aliases the standalone-activity archetype registers
/// (`chasm/lib/activity/library.go:61-67`, `chasm/lib/activity/activity.go:80-81 @
/// v1.32.0`). Tokeira stores the business id and the activity type in the generic
/// business-id and type columns, and the status in the status keyword column. The
/// status alias names a low-cardinality keyword field, so its values are read as
/// plain keywords, not through the workflow-status reader.
fn activity_alias(name: &str) -> Option<Resolved> {
    let (field, field_name) = match name {
        "ActivityId" => (SystemField::WorkflowId, "WorkflowId"),
        "ActivityType" => (SystemField::WorkflowType, "TemporalKeyword01"),
        "ExecutionStatus" => (
            SystemField::ExecutionStatus,
            "TemporalLowCardinalityKeyword01",
        ),
        _ => return None,
    };
    Some(Resolved {
        field: FieldRef::System(field),
        name: field_name.to_owned(),
        attr_type: SearchAttrType::Keyword,
        reader: Reader::Plain,
    })
}

/// A system attribute, or a predefined one the namespace registry carries.
async fn standard_attr<S: VisibilityStore + ?Sized>(
    name: &str,
    namespace_id: NamespaceId,
    store: &S,
    surface: QuerySurface,
) -> Result<Option<Resolved>> {
    // CHASM writes the decimal text of the archetype id
    // (service/history/visibility_queue_task_executor.go:482-486 @ v1.32.0).
    // Preserve keyword semantics for '007', IN, ranges and STARTS_WITH.
    if matches!(surface, QuerySurface::Activity(_)) && name == NAMESPACE_DIVISION {
        return Ok(Some(system_resolved(name, SystemField::ActivityDivision)));
    }
    let Some(attr) = STANDARD_SEARCH_ATTRIBUTES
        .iter()
        .find(|attr| attr.name == name)
    else {
        return Ok(None);
    };
    match attr.category {
        StandardSearchAttrCategory::System => {
            Ok(system_field(name).map(|field| system_resolved(name, field)))
        }
        StandardSearchAttrCategory::Predefined => registered(name, namespace_id, store).await,
    }
}

async fn registered<S: VisibilityStore + ?Sized>(
    name: &str,
    namespace_id: NamespaceId,
    store: &S,
) -> Result<Option<Resolved>> {
    let attr = store
        .resolve_attr(namespace_id, name)
        .await
        .map_err(AttributeLookupError)?;
    Ok(attr.map(|attr| Resolved {
        field: FieldRef::Custom {
            name: name.to_owned(),
            attr_id: attr.attr_id,
            attr_type: attr.attr_type,
        },
        name: name.to_owned(),
        attr_type: attr.attr_type,
        reader: Reader::Plain,
    }))
}

/// The `IndexedValueType` short name the API prints (`enums/v1/common.pb.go`,
/// `go.temporal.io/api@v1.63.5`).
fn type_name(attr_type: SearchAttrType) -> &'static str {
    match attr_type {
        SearchAttrType::Keyword => "Keyword",
        SearchAttrType::KeywordList => "KeywordList",
        SearchAttrType::Int => "Int",
        SearchAttrType::Bool => "Bool",
        SearchAttrType::Double => "Double",
        SearchAttrType::Datetime => "Datetime",
        SearchAttrType::Text => "Text",
    }
}

/// The operators each type allows (`converter.go:93-127 @ v1.32.0`).
fn operator_allowed(attr_type: SearchAttrType, op: ComparisonOp) -> bool {
    use ComparisonOp::{Eq, Ge, Gt, In, Le, Lt, Ne, NotIn, NotStartsWith, StartsWith};
    match attr_type {
        SearchAttrType::Keyword => matches!(
            op,
            Eq | Ne | Lt | Gt | Le | Ge | In | NotIn | StartsWith | NotStartsWith
        ),
        SearchAttrType::KeywordList => matches!(op, Eq | Ne | In | NotIn),
        SearchAttrType::Text => matches!(op, Eq | Ne),
        SearchAttrType::Int
        | SearchAttrType::Double
        | SearchAttrType::Bool
        | SearchAttrType::Datetime => matches!(op, Eq | Ne | Lt | Gt | Le | Ge | In | NotIn),
    }
}

/// The `GROUP BY` allowlist (`converter.go:84-91,723-733 @ v1.32.0`).
pub(super) fn group_by_allowed(field_name: &str) -> bool {
    matches!(field_name, "ExecutionStatus" | NAMESPACE_DIVISION)
        || field_name.starts_with("TemporalLowCardinalityKeyword")
}

/// A literal as `sqlquery.ParseValue` returns it (`common/sqlquery/query.go:51-72 @
/// v1.32.0`): Go's `string`, `int64`, `float64` or `bool`.
#[derive(Clone, Debug, PartialEq)]
enum GoValue {
    Str(String),
    Int(i64),
    Float(f64),
    Bool(bool),
}

impl GoValue {
    /// `%T`.
    fn go_type(&self) -> &'static str {
        match self {
            Self::Str(_) => "string",
            Self::Int(_) => "int64",
            Self::Float(_) => "float64",
            Self::Bool(_) => "bool",
        }
    }

    /// `%#v`.
    fn go_sharp_v(&self) -> String {
        match self {
            Self::Str(text) => go_quote(text),
            Self::Int(value) => value.to_string(),
            Self::Float(value) => go_float(*value),
            Self::Bool(value) => value.to_string(),
        }
    }

    /// `%v`.
    fn go_v(&self) -> String {
        match self {
            Self::Str(text) => text.clone(),
            other => other.go_sharp_v(),
        }
    }
}

/// A value after the field's reader ran: what `parseValueExpr` returns.
#[derive(Clone, Debug, PartialEq)]
enum Read {
    /// A number, boolean or string passed through unchanged.
    Go(GoValue),
    /// A datetime, which `1.32.0` returns formatted as a string.
    Datetime(OffsetDateTime),
    /// A workflow status, which `1.32.0` returns as a string.
    Status(String),
    /// An execution duration in nanoseconds (`int64`).
    Duration(i64),
    /// The component surface's archetype id.
    Archetype(i64),
    /// A value list.
    Tuple(Vec<Read>),
}

impl Read {
    // In UTF-8 byte order, p is below p\0… and every storable extension
    // of p is above it. Keep the comparison on the field so a missing
    // attribute stays unknown under NOT, including NOT BETWEEN.
    fn truncate_at_keyword_nul(&mut self, column: &Resolved) -> bool {
        if matches!(
            column.attr_type,
            SearchAttrType::Keyword | SearchAttrType::KeywordList
        ) && let Self::Go(GoValue::Str(text)) = self
            && let Some(end) = text.find('\0')
        {
            text.truncate(end);
            return true;
        }
        false
    }

    fn into_filter_value(self, attr_type: SearchAttrType) -> FilterValue {
        match self {
            // Storage keys rollups and rows by Rust's ExecutionStatus spelling.
            // The public keyword uses the API spelling in both directions.
            Self::Status(text) if text == "Canceled" => FilterValue::String("Cancelled".into()),
            Self::Go(GoValue::Str(text)) | Self::Status(text) => FilterValue::String(text),
            // An integer compared with a `Double` field is that number as a double;
            // `validateValueType` accepts either kind for `Int` and `Double`
            // (`converter.go:664-671 @ v1.32.0`), and SQL compares them numerically.
            Self::Go(GoValue::Int(value)) if attr_type == SearchAttrType::Double => {
                FilterValue::Float(int_as_double(value))
            }
            Self::Go(GoValue::Int(value)) | Self::Duration(value) | Self::Archetype(value) => {
                FilterValue::Int(value)
            }
            Self::Go(GoValue::Float(value)) => FilterValue::Float(value),
            Self::Go(GoValue::Bool(value)) => FilterValue::Bool(value),
            Self::Datetime(value) => FilterValue::Datetime(value),
            Self::Tuple(_) => unreachable!("tuples are unpacked before conversion"),
        }
    }

    // FTS errors render the typed SQL tuple with SQL quoting, after
    // ParseValue has stripped boundary quotes (store/sql/query_converter.go:24-35,275-277 @ v1.32.0).
    fn sql_strings(&self) -> String {
        match self {
            Self::Tuple(items) => format!(
                "({})",
                items
                    .iter()
                    .map(Self::sql_strings)
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            Self::Go(GoValue::Str(text)) => {
                let escaped = text
                    .replace('\\', "\\\\")
                    .replace('\'', "''")
                    .replace('"', "\\\"")
                    .replace('\u{8}', "\\b")
                    .replace('\n', "\\n")
                    .replace('\r', "\\r")
                    .replace('\t', "\\t");
                format!("'{escaped}'")
            }
            _ => unreachable!("Text and KeywordList values have already been checked as strings"),
        }
    }

    /// `%v` of the value `1.32.0` holds.
    fn go_v(&self) -> String {
        match self {
            Self::Go(value) => value.go_v(),
            Self::Datetime(value) => value.format(&Rfc3339).unwrap_or_default(),
            Self::Status(text) => text.clone(),
            Self::Duration(value) | Self::Archetype(value) => value.to_string(),
            Self::Tuple(items) => format!(
                "[{}]",
                items.iter().map(Read::go_v).collect::<Vec<_>>().join(" ")
            ),
        }
    }
}

type Refused<T> = std::result::Result<T, QueryRefusal>;

/// A lone column is incomplete even if its name would not resolve
/// (common/persistence/visibility/store/query/converter.go:348-354 @ v1.32.0).
pub(super) fn bare_value_error(value: &Value) -> String {
    match value {
        Value::Func => "operation is not supported: function expression".to_owned(),
        Value::Column(_) => "invalid expression: incomplete expression".to_owned(),
        _ => format!(
            "operation is not supported: expression of type {}",
            value.go_type()
        ),
    }
}

fn refuse<T>(message: String) -> Refused<T> {
    Err(QueryRefusal(message))
}

struct Compiler<'a> {
    resolved: &'a HashMap<String, Option<Resolved>>,
    sql_failure: Option<SqlFailure>,
}

impl<'a> Compiler<'a> {
    // DSQL cannot bind NUL. Empty membership is false for every present
    // value and unknown for an absent one, including under NOT. This keeps
    // the membership semantics of common/persistence/sql/sqlplugin/mysql/query_converter.go:77-110
    // @ v1.32.0 without sending the literal to either store.
    fn no_match(field: FieldRef, negated: bool) -> FilterExpr {
        let empty = FilterExpr::In {
            field,
            values: Vec::new(),
        };
        if negated {
            FilterExpr::Not(Box::new(empty))
        } else {
            empty
        }
    }

    // The SQL adapter emits the column and the row verbatim. Report the
    // first failing operator only after all converter checks have passed.
    // The status alias for an activity is a varchar, unlike workflow status
    // (common/searchattribute/sadefs/constants.go:231-251, schema/postgresql/v12/visibility/schema.sql:16-37,44-107
    // and common/persistence/visibility/store/sql/query_converter.go:143-159,265-293 @ v1.32.0).
    fn scalar_tuple(&mut self, column: &Resolved, operator: &'static str) -> Option<FilterExpr> {
        let column_type = match column.attr_type {
            SearchAttrType::Keyword if column.reader == Reader::ExecutionStatus => "integer",
            SearchAttrType::Keyword if column.name == "RunId" => "character",
            SearchAttrType::Keyword => "character varying",
            SearchAttrType::Int => "bigint",
            SearchAttrType::Double => "numeric",
            SearchAttrType::Datetime => "timestamp without time zone",
            SearchAttrType::Bool => "boolean",
            SearchAttrType::KeywordList | SearchAttrType::Text => {
                unreachable!("specialized comparison")
            }
        };
        self.sql_failure.get_or_insert(SqlFailure {
            cause: SqlFailureCause::ScalarTuple {
                column_type,
                operator,
            },
            grouped: false,
        });
        None
    }

    fn compile(&mut self, query: &ParsedQuery) -> Refused<CompiledQuery> {
        if query.has_limit {
            return refuse("operation is not supported: 'LIMIT' clause".to_owned());
        }
        let expr = query
            .filter
            .as_ref()
            .map(|expr| self.expr(expr))
            .transpose()?
            .flatten()
            .map(|expr| *expr);
        if query.group_by.len() > 1 {
            return refuse(
                "operation is not supported: 'GROUP BY' clause supports only a single field"
                    .to_owned(),
            );
        }
        let mut group_by = None;
        for value in &query.group_by {
            let (alias, column) = self.column(value)?;
            if !group_by_allowed(&column.name) {
                return refuse(format!(
                    "operation is not supported: 'GROUP BY' clause is not supported for search attribute {alias}"
                ));
            }
            group_by = Some(match &column.field {
                FieldRef::System(field) => GroupByField::System(*field),
                FieldRef::Custom {
                    name,
                    attr_id,
                    attr_type,
                } => GroupByField::Custom {
                    name: name.clone(),
                    attr_id: *attr_id,
                    attr_type: *attr_type,
                },
            });
        }
        for value in &query.order_by {
            let (_, column) = self.column(value)?;
            if column.attr_type == SearchAttrType::Text {
                return refuse(
                    "operation is not supported: unable to sort by search attribute type Text"
                        .to_owned(),
                );
            }
        }
        // `1.32.0`'s SQL store sorts only in its default order and refuses the
        // clause once every field resolved (common/persistence/visibility/store/sql/visibility_store.go:970-973 @ v1.32.0).
        if !query.order_by.is_empty() {
            return refuse("operation is not supported: 'ORDER BY' clause".to_owned());
        }
        Ok(CompiledQuery {
            filter: CompiledFilter {
                expr,
                archetype: None,
            },
            group_by,
        })
    }

    /// `convertColName` (`converter.go:485-516 @ v1.32.0`).
    fn column<'v>(&self, value: &'v Value) -> Refused<(&'v str, &'a Resolved)> {
        let Value::Column(alias) = value else {
            return refuse(format!(
                "invalid expression: must be a column name but was {}",
                value.go_type()
            ));
        };
        let alias = &alias.name;
        match self.resolved.get(alias.as_str()) {
            Some(Some(column)) => Ok((alias, column)),
            _ => refuse(format!("invalid search attribute: {alias}")),
        }
    }

    /// `convertWhereExpr` (`converter.go:326-354 @ v1.32.0`).
    fn expr(&mut self, expr: &Expr) -> Refused<Option<Box<FilterExpr>>> {
        match expr {
            // None records a SQL execution error. Convert both branches so
            // a later converter refusal still wins (query/converter.go:374-398 @ v1.32.0).
            Expr::And(left, right) | Expr::Or(left, right) => {
                let pair = self.expr(left)?.zip(self.expr(right)?);
                Ok(pair.map(|(left, right)| {
                    let combine = if matches!(expr, Expr::And(..)) {
                        FilterExpr::And
                    } else {
                        FilterExpr::Or
                    };
                    Box::new(combine(left, right))
                }))
            }
            Expr::Paren(inner) => self.expr(inner),
            Expr::Not(inner) => Ok(self.expr(inner)?.map(|e| Box::new(FilterExpr::Not(e)))),
            _ => Ok(self.leaf(expr)?.map(Box::new)),
        }
    }

    // Keep the much larger unboxed predicates and diagnostics out of the
    // recursive walk. Parentheses and Boolean operators can alternate down
    // the whole nesting budget in a single accepted query.
    fn leaf(&mut self, expr: &Expr) -> Refused<Option<FilterExpr>> {
        match expr {
            Expr::And(..) | Expr::Or(..) | Expr::Paren(_) | Expr::Not(_) => {
                unreachable!("handled by the Boolean walk")
            }
            Expr::Value(value) => refuse(bare_value_error(value)),
            Expr::Is { left, suffix } => {
                let (_, column) = self.column(left)?;
                let is_null = FilterExpr::IsNull {
                    field: column.field.clone(),
                };
                match suffix {
                    IsSuffix::Null => Ok(Some(is_null)),
                    IsSuffix::NotNull => Ok(Some(FilterExpr::Not(Box::new(is_null)))),
                    _ => refuse(
                        "invalid expression: 'IS' operator can only be used as 'IS NULL' or 'IS NOT NULL'"
                            .to_owned(),
                    ),
                }
            }
            Expr::Range {
                left,
                negated,
                from,
                to,
            } => self.range(left, *negated, from, to),
            Expr::Comparison { left, op, right } => self.comparison(left, *op, right),
        }
    }

    /// `convertRangeCond` (`converter.go:438-465 @ v1.32.0`): the type is checked
    /// before either end is read.
    fn range(
        &mut self,
        left: &Value,
        negated: bool,
        from: &Value,
        to: &Value,
    ) -> Refused<Option<FilterExpr>> {
        let (alias, column) = self.column(left)?;
        check_range_type(alias, column.attr_type)?;
        let mut low = read_value(alias, column, from)?;
        let mut high = read_value(alias, column, to)?;
        // PostgreSQL expands BETWEEN into inclusive bounds, and NOT
        // BETWEEN into the two strict comparisons outside the range
        // (common/persistence/visibility/store/sql/query_converter.go:228-249 @ v1.32.0).
        if matches!(low, Read::Tuple(_)) {
            return Ok(self.scalar_tuple(column, if negated { "<" } else { ">=" }));
        }
        if matches!(high, Read::Tuple(_)) {
            return Ok(self.scalar_tuple(column, if negated { ">" } else { "<=" }));
        }
        // The upper bound stays inclusive on its prefix. A truncated
        // lower bound becomes strict, which BETWEEN cannot express.
        let strict = low.truncate_at_keyword_nul(column);
        high.truncate_at_keyword_nul(column);
        let low = low.into_filter_value(column.attr_type);
        let high = high.into_filter_value(column.attr_type);
        let field = column.field.clone();
        let between = if strict {
            FilterExpr::And(
                Box::new(FilterExpr::Compare {
                    field: field.clone(),
                    op: CompareOp::Gt,
                    value: low,
                }),
                Box::new(FilterExpr::Compare {
                    field,
                    op: CompareOp::Le,
                    value: high,
                }),
            )
        } else {
            FilterExpr::Between { field, low, high }
        };
        Ok(Some(if negated {
            FilterExpr::Not(Box::new(between))
        } else {
            between
        }))
    }

    /// `convertComparisonExpr` (`converter.go:401-436 @ v1.32.0`): field, then value,
    /// then operator.
    fn comparison(
        &mut self,
        left: &Value,
        op: ComparisonOp,
        right: &Value,
    ) -> Refused<Option<FilterExpr>> {
        let (alias, column) = self.column(left)?;
        let mut read = read_value(alias, column, right)?;
        check_operator(alias, column.attr_type, op)?;
        let field = column.field.clone();
        let op = if read.truncate_at_keyword_nul(column) {
            match op {
                ComparisonOp::Gt | ComparisonOp::Ge => ComparisonOp::Gt,
                ComparisonOp::Lt | ComparisonOp::Le => ComparisonOp::Le,
                _ => {
                    return Ok(Some(Self::no_match(
                        field,
                        matches!(op, ComparisonOp::Ne | ComparisonOp::NotStartsWith),
                    )));
                }
            }
        } else {
            op
        };
        match op {
            ComparisonOp::In | ComparisonOp::NotIn => {
                let Read::Tuple(items) = read else {
                    // `postgresql/query_converter.go:66-74 @ v1.32.0`.
                    return refuse(format!(
                        "invalid expression: unexpected value type (expected tuple of strings, got {})",
                        right.to_sql()
                    ));
                };
                // IN compares each candidate with = (NOT IN uses <>).
                // A KeywordList tests JSON containment instead. A record
                // becomes an object which cannot match a stored string, so
                // only the other candidates contribute to the disjunction
                // (common/persistence/sql/sqlplugin/postgresql/query_converter.go:66-81,212-246 @ v1.32.0).
                let mut values = Vec::with_capacity(items.len());
                for mut item in items {
                    if matches!(item, Read::Tuple(_)) {
                        if column.attr_type == SearchAttrType::KeywordList {
                            continue;
                        }
                        return Ok(self.scalar_tuple(
                            column,
                            if op == ComparisonOp::In { "=" } else { "<>" },
                        ));
                    }
                    if !item.truncate_at_keyword_nul(column) {
                        values.push(item.into_filter_value(column.attr_type));
                    }
                }
                let in_list = FilterExpr::In { field, values };
                Ok(Some(if op == ComparisonOp::NotIn {
                    FilterExpr::Not(Box::new(in_list))
                } else {
                    in_list
                }))
            }
            ComparisonOp::StartsWith | ComparisonOp::NotStartsWith => {
                let (Read::Go(GoValue::Str(prefix)) | Read::Status(prefix)) = read else {
                    // `store/sql/query_converter.go:177-186 @ v1.32.0`.
                    return refuse(format!(
                        "invalid expression: right-hand side of {} operator must be a literal string (got: {})",
                        go_quote(op.as_sql()),
                        read.go_v()
                    ));
                };
                let starts_with = FilterExpr::StartsWith { field, prefix };
                Ok(Some(if op == ComparisonOp::NotStartsWith {
                    FilterExpr::Not(Box::new(starts_with))
                } else {
                    starts_with
                }))
            }
            _ => {
                if matches!(read, Read::Tuple(_)) {
                    // PostgreSQL requires a Text string but accepts
                    // jsonb_build_array(('x','y')) for KeywordList. An empty
                    // membership test preserves UNKNOWN on absent attributes
                    // even under NOT (common/persistence/sql/sqlplugin/postgresql/query_converter.go:54-65,92-104,237-246 @ v1.32.0).
                    match column.attr_type {
                        SearchAttrType::Text => {
                            return refuse(format!(
                                "invalid expression: unexpected value type (expected string, got {})",
                                read.sql_strings()
                            ));
                        }
                        SearchAttrType::KeywordList => {
                            return Ok(Some(Self::no_match(field, op == ComparisonOp::Ne)));
                        }
                        _ => {
                            return Ok(self.scalar_tuple(
                                column,
                                if op == ComparisonOp::Ne {
                                    "<>"
                                } else {
                                    op.as_sql()
                                },
                            ));
                        }
                    }
                }
                let value = read.into_filter_value(column.attr_type);
                let op = match op {
                    ComparisonOp::Eq => CompareOp::Eq,
                    ComparisonOp::Ne => CompareOp::Ne,
                    ComparisonOp::Lt => CompareOp::Lt,
                    ComparisonOp::Gt => CompareOp::Gt,
                    ComparisonOp::Le => CompareOp::Le,
                    ComparisonOp::Ge => CompareOp::Ge,
                    other => unreachable!("operator {other:?} is refused for every type"),
                };
                Ok(Some(FilterExpr::Compare { field, op, value }))
            }
        }
    }
}

#[allow(clippy::cast_precision_loss)]
fn int_as_double(value: i64) -> f64 {
    // Go's float64(int64) rounds to nearest the same way.
    value as f64
}

pub(super) fn check_range_type(alias: &str, attr_type: SearchAttrType) -> Refused<()> {
    if !matches!(
        attr_type,
        SearchAttrType::Datetime
            | SearchAttrType::Double
            | SearchAttrType::Int
            | SearchAttrType::Keyword
    ) {
        return refuse(format!(
            "invalid expression: cannot do range condition on search attribute '{alias}' of type {}",
            type_name(attr_type)
        ));
    }
    Ok(())
}

pub(super) fn check_operator(
    alias: &str,
    attr_type: SearchAttrType,
    op: ComparisonOp,
) -> Refused<()> {
    if !operator_allowed(attr_type, op) {
        return refuse(format!(
            "operation is not supported: operator '{}' not supported for {} type search attribute '{alias}'",
            op.as_sql().to_uppercase(),
            type_name(attr_type)
        ));
    }
    Ok(())
}

/// Use the visibility converter's literal decoding for schedule filters
/// too. An embedder without a registry can only preserve a custom
/// literal's own type until the stored value is available.
pub(super) fn schedule_value(
    alias: &str,
    kind: Option<SearchAttrType>,
    value: &Value,
) -> Refused<super::ScheduleFilterValue> {
    let kind = kind.unwrap_or(match value {
        Value::Str(_) => SearchAttrType::Keyword,
        Value::Bool(_) => SearchAttrType::Bool,
        _ => SearchAttrType::Double,
    });
    let reader = match alias {
        "ExecutionStatus" => Reader::ExecutionStatus,
        "ExecutionDuration" => Reader::ExecutionDuration,
        _ => Reader::Plain,
    };
    Ok(match read_typed_value(alias, kind, reader, value)? {
        Read::Go(GoValue::Str(text)) | Read::Status(text) => {
            super::ScheduleFilterValue::String(text)
        }
        Read::Go(GoValue::Bool(flag)) => super::ScheduleFilterValue::Bool(flag),
        Read::Go(GoValue::Int(n)) | Read::Duration(n) => super::ScheduleFilterValue::Int(n),
        Read::Go(GoValue::Float(number)) => super::ScheduleFilterValue::Double(number),
        Read::Datetime(time) => super::ScheduleFilterValue::Datetime(time),
        Read::Tuple(_) | Read::Archetype(_) => {
            return refuse("invalid expression: expected scalar".to_owned());
        }
    })
}

fn read_value(alias: &str, column: &Resolved, value: &Value) -> Refused<Read> {
    read_typed_value(alias, column.attr_type, column.reader, value)
}

/// `parseValueExpr` (`converter.go:518-601 @ v1.32.0`).
fn read_typed_value(
    alias: &str,
    attr_type: SearchAttrType,
    reader: Reader,
    value: &Value,
) -> Refused<Read> {
    match value {
        Value::Str(_) | Value::Int(_) | Value::Float(_) | Value::Literal { .. } => {
            let parsed = parse_literal(value)?;
            match reader {
                Reader::ExecutionStatus => read_status(parsed),
                Reader::ExecutionDuration => read_duration(parsed),
                Reader::Archetype => read_archetype(alias, parsed),
                Reader::Plain => validate_value_type(alias, attr_type, parsed),
            }
        }
        // A boolean skips the field-specific readers (`converter.go:531-532`).
        Value::Bool(flag) => match reader {
            Reader::Archetype => read_archetype(alias, GoValue::Bool(*flag)),
            _ => validate_value_type(alias, attr_type, GoValue::Bool(*flag)),
        },
        Value::Tuple(items) => items
            .iter()
            .map(|item| read_typed_value(alias, attr_type, reader, item))
            .collect::<Refused<Vec<_>>>()
            .map(Read::Tuple),
        Value::InvalidSign(sql) => refuse(format!(
            "invalid expression: unary operator not supported in {}",
            go_quote(sql)
        )),
        Value::Unary { op, operand } => {
            if !matches!(*op, "+" | "-") {
                return refuse(format!(
                    "operation is not supported: unary operator {}",
                    go_quote(op)
                ));
            }
            let read = read_typed_value(alias, attr_type, reader, operand)?;
            if *op == "+"
                && matches!(
                    read,
                    Read::Go(GoValue::Int(_) | GoValue::Float(_)) | Read::Duration(_)
                )
            {
                return Ok(read);
            }
            // Go negates int64 with wraparound.
            match read {
                Read::Go(GoValue::Int(number)) => Ok(Read::Go(GoValue::Int(number.wrapping_neg()))),
                Read::Go(GoValue::Float(number)) => Ok(Read::Go(GoValue::Float(-number))),
                Read::Duration(nanos) => Ok(Read::Duration(nanos.wrapping_neg())),
                _ => refuse(format!(
                    "invalid expression: unary expression {}",
                    go_quote(&value.to_sql())
                )),
            }
        }
        Value::Func => refuse("operation is not supported: nested func".to_owned()),
        Value::Column(column) => refuse(format!(
            "operation is not supported: column name on the right side of comparison expression (did you forget to quote {}?)",
            go_quote(&column.sql)
        )),
        Value::Unsupported("*sqlparser.GroupConcatExpr") => {
            refuse("operation is not supported: 'group_concat'".to_owned())
        }
        Value::Null | Value::Paren(_) | Value::Unsupported(_) => refuse(format!(
            "invalid expression: unexpected value type {}",
            value.go_type()
        )),
    }
}

/// `sqlquery.ParseValue` over the literal (`common/sqlquery/query.go:51-72 @
/// v1.32.0`). A quoted literal is wrapped in single quotes and every leading and
/// trailing single quote then trimmed (`strings.Trim(sqlValue, "'")`), so a string
/// that itself begins or ends with `'` loses those quotes, as in `1.32.0`.
fn parse_literal(value: &Value) -> Refused<GoValue> {
    match value {
        Value::Str(text) => Ok(GoValue::Str(text.trim_matches('\'').to_owned())),
        Value::Int(text) | Value::Float(text) | Value::Literal { raw: text, .. } => {
            // Hex and bit literals supply their digits to the decimal reader,
            // but errors print the SQL spelling (query/converter.go:612-627
            // and common/sqlquery/query.go:51-71 @ v1.32.0).
            if text.is_empty() {
                return Ok(GoValue::Str(String::new()));
            }
            if let Ok(number) = text.parse::<i64>() {
                return Ok(GoValue::Int(number));
            }
            // Go's `ParseFloat` refuses a literal out of `float64` range.
            match text.parse::<f64>() {
                Ok(number) if number.is_finite() => Ok(GoValue::Float(number)),
                _ => refuse(format!(
                    "invalid expression: unable to parse value {}",
                    go_quote(&value.to_sql())
                )),
            }
        }
        _ => unreachable!("only literals are parsed"),
    }
}

/// `validateValueType` (`converter.go:650-721 @ v1.32.0`).
fn validate_value_type(alias: &str, attr_type: SearchAttrType, value: GoValue) -> Refused<Read> {
    let type_error = |value: &GoValue| {
        QueryRefusal(format!(
            "invalid expression: invalid value type for search attribute {alias} of type {}: {} (type: {})",
            type_name(attr_type),
            value.go_sharp_v(),
            value.go_type()
        ))
    };
    match (attr_type, value) {
        (
            SearchAttrType::Int | SearchAttrType::Double,
            value @ (GoValue::Int(_) | GoValue::Float(_)),
        )
        | (SearchAttrType::Bool, value @ GoValue::Bool(_))
        | (SearchAttrType::Keyword | SearchAttrType::KeywordList, value @ GoValue::Str(_)) => {
            Ok(Read::Go(value))
        }
        (SearchAttrType::Datetime, GoValue::Int(nanos)) => {
            OffsetDateTime::from_unix_timestamp_nanos(i128::from(nanos))
                .map(Read::Datetime)
                .map_err(|_| type_error(&GoValue::Int(nanos)))
        }
        (SearchAttrType::Datetime, GoValue::Str(text)) => OffsetDateTime::parse(&text, &Rfc3339)
            .map(Read::Datetime)
            .map_err(|_| {
                QueryRefusal(format!(
                    "invalid expression: unable to parse datetime '{text}'"
                ))
            }),
        (SearchAttrType::Text, GoValue::Str(text)) => {
            // MySQL can run a nonblank literal containing NUL even though
            // SQLite and PostgreSQL cannot. Keep it as a word separator per
            // .kiro/specs/v132-visibility-query-converter/design.md
            // (common/persistence/visibility/store/query/converter.go:702-712
            // and common/persistence/sql/sqlplugin/mysql/query_converter.go:113-142 @ v1.32.0).
            if text.trim().is_empty() {
                return refuse(format!(
                    "invalid expression: no tokens found filtering on Text type search attribute {alias}"
                ));
            }
            Ok(Read::Go(GoValue::Str(text)))
        }
        (_, value) => Err(type_error(&value)),
    }
}

/// `parseExecutionStatusValue` (`common/persistence/visibility/store/query/converter.go:735-765 @ v1.32.0`).
/// Resolve the API spelling before translating to the stored keyword.
fn read_status(value: GoValue) -> Refused<Read> {
    match value {
        GoValue::Int(number) => {
            // `1.32.0` looks the number up as `int32(v)`, which wraps.
            #[allow(clippy::cast_possible_truncation)]
            let wrapped = number as i32;
            usize::try_from(wrapped)
                .ok()
                .and_then(|index| STATUS_NAMES.get(index))
                .map(|(short, _)| Read::Status((*short).to_owned()))
                .ok_or_else(|| {
                    QueryRefusal(format!(
                        "invalid expression: invalid ExecutionStatus value {number}"
                    ))
                })
        }
        GoValue::Str(text) => STATUS_NAMES
            .iter()
            .find(|(short, full)| *short == text || *full == text)
            .map(|(short, _)| Read::Status((*short).to_owned()))
            .ok_or_else(|| {
                QueryRefusal(format!(
                    "invalid expression: invalid ExecutionStatus value '{text}'"
                ))
            }),
        other => refuse(format!(
            "invalid expression: unexpected value type {} for search attribute ExecutionStatus",
            other.go_type()
        )),
    }
}

/// `parseExecutionDurationValue` (`converter.go:767-790 @ v1.32.0`).
fn read_duration(value: GoValue) -> Refused<Read> {
    match value {
        GoValue::Int(nanos) => Ok(Read::Duration(nanos)),
        GoValue::Str(text) => parse_execution_duration(&text)
            .map(Read::Duration)
            .ok_or_else(|| {
                QueryRefusal(format!(
                    "invalid expression: invalid duration value for search attribute ExecutionDuration: {text}"
                ))
            }),
        other => refuse(format!(
            "invalid expression: unexpected value type {} for search attribute ExecutionDuration",
            other.go_type()
        )),
    }
}

/// The component surface reads a division name or an archetype id.
fn read_archetype(alias: &str, value: GoValue) -> Refused<Read> {
    match value {
        GoValue::Str(text) => Ok(Read::Archetype(archetype_division_to_id(&text))),
        GoValue::Int(id) => Ok(Read::Archetype(if id < 0 {
            NO_ARCHETYPE_MATCH
        } else {
            id
        })),
        other => validate_value_type(alias, SearchAttrType::Keyword, other),
    }
}

/// `ParseExecutionDurationStr` (`common/persistence/visibility/store/query/util.go:137-151
/// @ v1.32.0`): integer nanoseconds, then a Go duration with Temporal's `d` unit
/// (`common/primitives/timestamp/parse_duration.go @ v1.32.0`), then `hh:mm:ss`.
pub(crate) fn parse_execution_duration(text: &str) -> Option<i64> {
    if let Ok(nanos) = text.parse::<i64>() {
        return Some(nanos);
    }
    parse_go_duration(&expand_days(text)).or_else(|| parse_hhmmss(text))
}

/// `timestamp.ParseDuration` rewrites each `<number>d` as `fmt.Sprintf("%fh", 24*n)`
/// before Go's parser sees it.
fn expand_days(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut i = 0;
    while i < bytes.len() {
        let start = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        let int_end = i;
        if i < bytes.len() && bytes[i] == b'.' {
            i += 1;
            while i < bytes.len() && bytes[i].is_ascii_digit() {
                i += 1;
            }
        }
        // The pattern is `(\d+(\.\d*)?|(\.\d+))d`.
        let number = &text[start..i];
        let valid = int_end > start || (i > start + 1 && bytes[start] == b'.');
        if valid && i < bytes.len() && bytes[i] == b'd' {
            let days: f64 = number.parse().unwrap_or(0.0);
            out.push_str(&format!("{:.6}h", 24.0 * days));
            i += 1;
            continue;
        }
        if i == start {
            let ch = text[i..]
                .chars()
                .next()
                .expect("index is on a char boundary");
            out.push(ch);
            i += ch.len_utf8();
        } else {
            out.push_str(number);
        }
    }
    out
}

/// Go's `time.ParseDuration`: `[-+]?([0-9]*(\.[0-9]*)?[a-z]+)+`, units `ns us µs μs
/// ms s m h`, refusing anything beyond `int64` nanoseconds.
fn parse_go_duration(text: &str) -> Option<i64> {
    const LIMIT: u64 = 1 << 63;
    let mut rest = text;
    let mut negative = false;
    if let Some(stripped) = rest.strip_prefix('-') {
        negative = true;
        rest = stripped;
    } else if let Some(stripped) = rest.strip_prefix('+') {
        rest = stripped;
    }
    if rest == "0" {
        return Some(0);
    }
    if rest.is_empty() {
        return None;
    }
    let mut total: u64 = 0;
    while !rest.is_empty() {
        let first = rest.as_bytes()[0];
        if !(first == b'.' || first.is_ascii_digit()) {
            return None;
        }
        let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
        let mut whole: u64 = 0;
        for byte in rest[..digits].bytes() {
            if whole > LIMIT / 10 {
                return None;
            }
            whole = whole * 10 + u64::from(byte - b'0');
            if whole > LIMIT {
                return None;
            }
        }
        rest = &rest[digits..];
        let mut fraction: u64 = 0;
        let mut scale = 1.0_f64;
        let mut fraction_digits = 0;
        if let Some(stripped) = rest.strip_prefix('.') {
            rest = stripped;
            fraction_digits = rest.bytes().take_while(u8::is_ascii_digit).count();
            let mut overflow = false;
            for byte in rest[..fraction_digits].bytes() {
                if overflow || fraction > (LIMIT - 1) / 10 {
                    overflow = true;
                    continue;
                }
                let next = fraction * 10 + u64::from(byte - b'0');
                if next > LIMIT {
                    overflow = true;
                    continue;
                }
                fraction = next;
                scale *= 10.0;
            }
            rest = &rest[fraction_digits..];
        }
        if digits == 0 && fraction_digits == 0 {
            return None;
        }
        let unit_len = rest
            .char_indices()
            .find(|(_, ch)| *ch == '.' || ch.is_ascii_digit())
            .map_or(rest.len(), |(index, _)| index);
        if unit_len == 0 {
            return None;
        }
        let unit: u64 = match &rest[..unit_len] {
            "ns" => 1,
            "us" | "\u{b5}s" | "\u{3bc}s" => 1_000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            "m" => 60_000_000_000,
            "h" => 3_600_000_000_000,
            _ => return None,
        };
        rest = &rest[unit_len..];
        if whole > LIMIT / unit {
            return None;
        }
        whole *= unit;
        if fraction > 0 {
            #[allow(
                clippy::cast_precision_loss,
                clippy::cast_possible_truncation,
                clippy::cast_sign_loss
            )]
            let part = (fraction as f64 * (unit as f64 / scale)) as u64;
            whole += part;
            if whole > LIMIT {
                return None;
            }
        }
        total += whole;
        if total > LIMIT {
            return None;
        }
    }
    if negative {
        #[allow(clippy::cast_possible_wrap)]
        return Some((total as i64).wrapping_neg());
    }
    i64::try_from(total).ok()
}

/// `timestamp.ParseHHMMSSDuration`: `fmt.Sscanf(d, "%d:%d:%d")`, hours not negative,
/// minutes and seconds from 0 to 59. `Sscanf` ignores anything after the third number.
fn parse_hhmmss(text: &str) -> Option<i64> {
    fn number(input: &str) -> Option<(i64, &str)> {
        let input = input.trim_start_matches([' ', '\t']);
        let sign = usize::from(input.starts_with(['+', '-']));
        let digits = input[sign..].bytes().take_while(u8::is_ascii_digit).count();
        if digits == 0 {
            return None;
        }
        let end = sign + digits;
        Some((input[..end].parse().ok()?, &input[end..]))
    }
    let (hours, rest) = number(text)?;
    let (minutes, rest) = number(rest.strip_prefix(':')?)?;
    let (seconds, _) = number(rest.strip_prefix(':')?)?;
    if hours < 0 || !(0..=59).contains(&minutes) || !(0..=59).contains(&seconds) {
        return None;
    }
    // `time.Duration` arithmetic wraps on overflow.
    Some(
        hours
            .wrapping_mul(3_600_000_000_000)
            .wrapping_add(minutes * 60_000_000_000)
            .wrapping_add(seconds * 1_000_000_000),
    )
}

/// Go's `strconv.Quote`, which `%q` prints.
fn go_quote(text: &str) -> String {
    let mut out = String::with_capacity(text.len() + 2);
    out.push('"');
    for ch in text.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{7}' => out.push_str("\\a"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{b}' => out.push_str("\\v"),
            ch if (ch as u32) < 0x20 || ch == '\u{7f}' => {
                out.push_str(&format!("\\x{:02x}", ch as u32));
            }
            ch if ch.is_ascii() || is_go_printable(ch) => out.push(ch),
            ch if u32::from(ch) < 0x10000 => out.push_str(&format!("\\u{:04x}", u32::from(ch))),
            ch => out.push_str(&format!("\\U{:08x}", u32::from(ch))),
        }
    }
    out.push('"');
    out
}

/// Go's `%v` of a `float64`: `strconv.FormatFloat(v, 'g', -1, 64)`, the shortest
/// digits in `%e` form when the exponent is below -4 or at least 6.
fn go_float(value: f64) -> String {
    if value == 0.0 {
        return if value.is_sign_negative() { "-0" } else { "0" }.to_owned();
    }
    let scientific = format!("{value:e}");
    let (mantissa, exponent) = scientific
        .split_once('e')
        .expect("`{:e}` always prints an exponent");
    let exponent: i32 = exponent.parse().expect("`{:e}` prints a decimal exponent");
    let negative = mantissa.starts_with('-');
    let digits: String = mantissa.chars().filter(char::is_ascii_digit).collect();
    let mut out = String::new();
    if negative {
        out.push('-');
    }
    if !(-4..6).contains(&exponent) {
        out.push_str(&digits[..1]);
        if digits.len() > 1 {
            out.push('.');
            out.push_str(&digits[1..]);
        }
        out.push_str(&format!(
            "e{}{:02}",
            if exponent < 0 { '-' } else { '+' },
            exponent.abs()
        ));
        return out;
    }
    let point = exponent + 1;
    let length = i32::try_from(digits.len()).expect("a float has few digits");
    if point <= 0 {
        out.push_str("0.");
        out.push_str(&"0".repeat(usize::try_from(-point).expect("non-negative")));
        out.push_str(&digits);
    } else if point >= length {
        out.push_str(&digits);
        out.push_str(&"0".repeat(usize::try_from(point - length).expect("non-negative")));
    } else {
        let point = usize::try_from(point).expect("positive");
        out.push_str(&digits[..point]);
        out.push('.');
        out.push_str(&digits[point..]);
    }
    out
}

#[cfg(test)]
mod tests;
