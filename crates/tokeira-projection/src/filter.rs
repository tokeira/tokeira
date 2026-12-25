//! Filter compilation for visibility queries.
//!
//! Public visibility queries and the embedder component query are read by the
//! converter in the `query` child module (re-exported here as [`compile_query`]), which follows
//! Temporal `1.32.0`'s default query converter: its grammar, field resolution, value
//! typing and refusal texts. Field references are resolved against the visibility
//! store's attribute registry so that unknown or ill-typed filters are refused at
//! compile time rather than at evaluation time.
//!
//! Schedule list and count compile the same syntax tree to a predicate over
//! the schedule's stored fields. The store never reparses an admitted filter.

use std::{cmp::Ordering, collections::HashSet};

use anyhow::{Result, anyhow};
use time::OffsetDateTime;
use tokeira_types::{NamespaceId, SearchAttrValue, SearchAttributes};

use crate::{
    query_parser::{ComparisonOp, Expr, IsSuffix, ParsedQuery, Value, parse_query},
    store::VisibilityStore,
    types::{CompiledFilter, SearchAttrType},
};

mod query;

pub use query::{CompiledQuery, QueryRefusal, QuerySurface, compile_query, is_go_printable};

/// A failure that SQL would report only after conversion and cursor
/// validation. Grouped counts use a distinct operation name.
#[derive(Debug, thiserror::Error)]
#[error("{cause}")]
pub(crate) struct SqlFailure {
    pub(crate) cause: SqlFailureCause,
    pub(crate) grouped: bool,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum SqlFailureCause {
    /// Use pgx's message (pgconn/errors.go:53-55 in pgx v5.10.0) because
    /// lib/pq's character offset refers to SQL generated only by Temporal.
    #[error("ERROR: operator does not exist: {column_type} {operator} record (SQLSTATE 42883)")]
    ScalarTuple {
        column_type: &'static str,
        operator: &'static str,
    },
}

/// Preserves registry availability failures separately from invalid predicates.
#[derive(Debug, thiserror::Error)]
#[error(transparent)]
pub struct AttributeLookupError(
    /// The provider's original error, including any typed persistence limit.
    #[from]
    pub anyhow::Error,
);

/// Compile a query as the embedder component surface reads it, returning only the
/// filter. Callers that serve a public endpoint use [`compile_query`] with that
/// endpoint's [`QuerySurface`].
pub async fn compile_filter<S: VisibilityStore + ?Sized>(
    input: Option<&str>,
    namespace_id: NamespaceId,
    store: &S,
) -> Result<CompiledFilter> {
    Ok(
        compile_query(input, namespace_id, store, QuerySurface::Component)
            .await?
            .filter,
    )
}

/// The values one schedule exposes to a `ListSchedules` or `CountSchedules`
/// query: its ID, its pause flag and its search attributes.
///
/// `ScheduleNextActionTime`, `ScheduleIdleCloseTime`,
/// `ScheduleRunningWorkflowCount` and `ScheduleBufferedStartsCount` read a
/// registered custom attribute first. Only unregistered names refer to the
/// CHASM columns, which v1.32.0's default scheduler leaves empty.
/// Its frontend routes list and count through the CHASM scheduler's query
/// path by default (`chasmSchedulerEnabled`,
/// `service/frontend/workflow_handler.go:3895-3902`;
/// `history.enableCHASMSchedulerRouting`,
/// `common/dynamicconfig/constants.go:3174-3179 @ v1.32.0`), which maps the
/// four names to the generic columns `TemporalDatetime01`,
/// `TemporalDatetime02`, `TemporalInt01` and `TemporalInt02`
/// (`chasm/lib/scheduler/scheduler.go:75-86`, `library.go:65-71`;
/// `prepareSchedulerQuery`, `workflow_handler.go:5137-5195 @ v1.32.0`). Only a
/// CHASM schedule writes those columns; the workflow-backed scheduler that
/// creates every schedule by default upserts only its custom attributes and
/// `TemporalSchedulePaused` (`service/worker/scheduler/workflow.go:1223-1268,
/// 1296-1308 @ v1.32.0`). For each of its schedules the columns are NULL in
/// SQL visibility (`schema/postgresql/v12/visibility/schema.sql:95-100`;
/// the `LEFT JOIN chasm_search_attributes` of
/// `common/persistence/sql/sqlplugin/mysql/query_converter.go:182, 224
/// @ v1.32.0`), so a condition on them is unknown, as SQL reads a NULL.
#[derive(Clone, Copy, Debug)]
pub struct ScheduleFilterTarget<'a> {
    pub schedule_id: &'a str,
    pub paused: bool,
    pub search_attributes: &'a SearchAttributes,
}

/// A compiled schedule query.
///
/// The grammar is the subset of v1.32.0's visibility query language that a
/// schedule list uses: comparisons (`=`, `!=`, `>`, `>=`, `<`, `<=`), `IN`,
/// `NOT IN`, `STARTS_WITH`, `NOT STARTS_WITH`, `BETWEEN`, `NOT BETWEEN`, `IS NULL` and
/// `IS NOT NULL`, negated by `NOT` and joined by `AND` and `OR`, with SQL
/// precedence and parentheses.
///
/// A field with no value is NULL and the query is read with SQL's three
/// values, as v1.32.0's SQL visibility store runs it: the store converter
/// passes comparisons, `NOT`, `AND`, `OR` and `IS NULL` through to the
/// database unchanged (`common/persistence/visibility/store/sql/query_converter.go:86-160,
/// 252-263`; `common/persistence/visibility/store/query/converter.go:326-398,
/// 467-483 @ v1.32.0`). A comparison with a NULL, `NOT` of an unknown and an
/// `AND` or `OR` that the known side does not settle are all unknown, and a
/// schedule matches only a query that is true for it. For example, with no
/// running-workflow count, `ScheduleRunningWorkflowCount = 0`, its `NOT` and
/// `ScheduleRunningWorkflowCount != 0` match no schedule,
/// `ScheduleRunningWorkflowCount IS NULL` matches every schedule, and
/// `ScheduleRunningWorkflowCount = 0 OR TemporalSchedulePaused = true` matches
/// the paused ones.
#[derive(Clone, Debug, PartialEq)]
pub struct ScheduleFilter {
    expr: ScheduleFilterExpr,
}

impl ScheduleFilter {
    /// Only SQL true includes the schedule. An unknown result excludes it.
    pub fn matches(&self, target: &ScheduleFilterTarget<'_>) -> bool {
        self.expr.truth(target) == Some(true)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ScheduleCompareOp {
    Eq,
    Ne,
    Gt,
    Ge,
    Lt,
    Le,
}

impl ScheduleCompareOp {
    fn holds(self, ordering: Ordering) -> bool {
        match self {
            Self::Eq => ordering == Ordering::Equal,
            Self::Ne => ordering != Ordering::Equal,
            Self::Gt => ordering == Ordering::Greater,
            Self::Ge => ordering != Ordering::Less,
            Self::Lt => ordering == Ordering::Less,
            Self::Le => ordering != Ordering::Greater,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
enum ScheduleFilterExpr {
    And(Box<ScheduleFilterExpr>, Box<ScheduleFilterExpr>),
    Or(Box<ScheduleFilterExpr>, Box<ScheduleFilterExpr>),
    Not(Box<ScheduleFilterExpr>),
    Compare {
        field: ScheduleField,
        op: ScheduleCompareOp,
        value: ScheduleFilterValue,
    },
    In {
        field: ScheduleField,
        values: Vec<ScheduleFilterValue>,
        keywords: Option<HashSet<String>>,
        negated: bool,
    },
    StartsWith {
        field: ScheduleField,
        prefix: String,
        negated: bool,
    },
    IsNull {
        field: ScheduleField,
        negated: bool,
    },
}

impl ScheduleFilterExpr {
    /// The query's SQL truth value for one schedule: `Some(true)`,
    /// `Some(false)`, or `None` for unknown. A predicate on a field with no
    /// value is unknown, except `IS NULL` and `IS NOT NULL`; so is one whose
    /// literal cannot be compared with the value, as a cast that fails yields
    /// no row. `AND` and `OR` follow SQL's three-valued tables, so
    /// `NOT (unknown AND false)` is true.
    fn truth(&self, target: &ScheduleFilterTarget<'_>) -> Option<bool> {
        match self {
            Self::And(left, right) => sql_and(left.truth(target), right.truth(target)),
            Self::Or(left, right) => sql_or(left.truth(target), right.truth(target)),
            Self::Not(inner) => inner.truth(target).map(|truth| !truth),
            Self::Compare { field, op, value } => match field.value(target)? {
                ScheduleValue::Scalar(actual) => {
                    compare_schedule_values(&actual, value).map(|ordering| op.holds(ordering))
                }
                ScheduleValue::Keywords(items) => {
                    let ScheduleFilterValue::String(key) = value else {
                        return None;
                    };
                    match op {
                        ScheduleCompareOp::Eq => Some(items.contains(key)),
                        ScheduleCompareOp::Ne => Some(!items.contains(key)),
                        _ => None,
                    }
                }
            },
            Self::In {
                field,
                values,
                keywords,
                negated,
            } => {
                // PostgreSQL negates the entire disjunction of containment tests.
                // A present empty array contains nothing. A missing column has
                // already returned unknown, even under negation
                // (common/persistence/sql/sqlplugin/postgresql/query_converter.go:54-81,212-246 @ v1.32.0).
                let actual = match field.value(target)? {
                    ScheduleValue::Keywords(items) => {
                        let keywords = keywords.as_ref()?;
                        let found = items.iter().any(|item| keywords.contains(item));
                        return Some(found != *negated);
                    }
                    ScheduleValue::Scalar(value) => value,
                };
                values
                    .iter()
                    .map(|value| {
                        compare_schedule_values(&actual, value)
                            .map(|ordering| ordering == Ordering::Equal)
                    })
                    .fold(Some(false), sql_or)
                    .map(|found| found != *negated)
            }
            Self::StartsWith {
                field,
                prefix,
                negated,
            } => match field.value(target)? {
                ScheduleValue::Scalar(ScheduleFilterValue::String(actual)) => {
                    Some(actual.starts_with(prefix.as_str()) != *negated)
                }
                _ => None,
            },
            Self::IsNull { field, negated } => Some(field.value(target).is_none() != *negated),
        }
    }

    /// The first name in the query that v1.32.0 refuses for schedules. Every
    /// name the schedule itself answers parses to a dedicated field, so only
    /// a name read as a search attribute can be reserved.
    fn reserved_name(&self) -> Option<&str> {
        match self {
            Self::And(left, right) | Self::Or(left, right) => {
                left.reserved_name().or_else(|| right.reserved_name())
            }
            Self::Not(inner) => inner.reserved_name(),
            Self::Compare { field, .. }
            | Self::In { field, .. }
            | Self::StartsWith { field, .. }
            | Self::IsNull { field, .. } => match field {
                ScheduleField::SearchAttribute(name) if is_reserved_for_schedules(name) => {
                    Some(name)
                }
                _ => None,
            },
        }
    }
}

/// SQL's `AND` over three values: false wins, then unknown.
fn sql_and(left: Option<bool>, right: Option<bool>) -> Option<bool> {
    match (left, right) {
        (Some(false), _) | (_, Some(false)) => Some(false),
        (Some(true), Some(true)) => Some(true),
        _ => None,
    }
}

/// SQL's `OR` over three values: true wins, then unknown.
fn sql_or(left: Option<bool>, right: Option<bool>) -> Option<bool> {
    match (left, right) {
        (Some(true), _) | (_, Some(true)) => Some(true),
        (Some(false), Some(false)) => Some(false),
        _ => None,
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ScheduleField {
    ScheduleId { infer_custom: bool },
    Paused { infer_custom: bool },
    Unpublished,
    SearchAttribute(String),
}

// An absent registry leaves custom fields untyped. A registry that is
// present but has no entry for a name must instead reject that name.
type ScheduleLookup<'a> = Option<&'a dyn Fn(&str) -> Option<SearchAttrType>>;

impl ScheduleField {
    fn chasm_type(name: &str) -> Option<SearchAttrType> {
        Some(match name {
            "ScheduleNextActionTime" | "ScheduleIdleCloseTime" => SearchAttrType::Datetime,
            "ScheduleRunningWorkflowCount" | "ScheduleBufferedStartsCount" => SearchAttrType::Int,
            _ => return None,
        })
    }

    // Bind the value source and the type together. A registered name refers
    // to the custom column even on schedules where that column is NULL.
    // This lookup precedes both the CHASM mapper and the ID rewrite
    // (common/searchattribute/sadefs/constants.go:299-322,
    // common/persistence/visibility/store/query/resolve.go:52-78 and
    // service/worker/scheduler/schedule_id_query_rewriter.go:98-108,155-160 @ v1.32.0).
    fn resolve(name: &str, lookup: ScheduleLookup<'_>) -> Result<(Self, Option<SearchAttrType>)> {
        if name == "TemporalSchedulePaused" {
            return Ok((
                Self::Paused {
                    infer_custom: false,
                },
                Some(SearchAttrType::Bool),
            ));
        }
        let chasm = Self::chasm_type(name);
        if chasm.is_some() || matches!(name, "ScheduleId" | "SchedulePaused") {
            if let Some(kind) = lookup.and_then(|custom| custom(name)) {
                return Ok((Self::SearchAttribute(name.to_owned()), Some(kind)));
            }
            if chasm.is_some() {
                return Ok((Self::Unpublished, chasm));
            }
            // Only an embedder without a registry needs to infer the source
            // per schedule. In that case preserve the literal's own type.
            let infer_custom = lookup.is_none();
            let (field, kind) = if name == "ScheduleId" {
                (Self::ScheduleId { infer_custom }, SearchAttrType::Keyword)
            } else {
                (Self::Paused { infer_custom }, SearchAttrType::Bool)
            };
            return Ok((field, lookup.map(|_| kind)));
        }
        let kind = match lookup {
            Some(custom) => Some(
                schedule_attribute_type(name, custom)
                    .ok_or_else(|| anyhow!("invalid query: invalid search attribute: {name}"))?,
            ),
            None => standard_attribute_type(name),
        };
        Ok((Self::SearchAttribute(name.to_owned()), kind))
    }

    fn value<'a>(&self, target: &ScheduleFilterTarget<'a>) -> Option<ScheduleValue<'a>> {
        let custom = |name: &str| target.search_attributes.0.get(name).map(search_attr_value);
        match self {
            Self::ScheduleId { infer_custom } => {
                if *infer_custom && let Some(value) = custom("ScheduleId") {
                    return Some(value);
                }
                Some(ScheduleValue::Scalar(ScheduleFilterValue::String(
                    target.schedule_id.to_owned(),
                )))
            }
            Self::Paused { infer_custom } => {
                if *infer_custom && let Some(value) = custom("SchedulePaused") {
                    return Some(value);
                }
                Some(ScheduleValue::Scalar(ScheduleFilterValue::Bool(
                    target.paused,
                )))
            }
            Self::Unpublished => None,
            Self::SearchAttribute(name) => custom(name),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
enum ScheduleFilterValue {
    String(String),
    Bool(bool),
    Int(i64),
    Double(f64),
    Datetime(OffsetDateTime),
}

/// Order an attribute's value against a query literal, or `None` when the two
/// cannot be compared, which matches nothing. A datetime accepts RFC 3339 text
/// or integer nanoseconds, as v1.32.0's converter does for datetime fields.
fn compare_schedule_values(
    actual: &ScheduleFilterValue,
    literal: &ScheduleFilterValue,
) -> Option<Ordering> {
    use ScheduleFilterValue as V;
    match (actual, literal) {
        (V::String(actual), V::String(literal)) => Some(actual.as_str().cmp(literal.as_str())),
        (V::Bool(actual), V::Bool(literal)) => Some(actual.cmp(literal)),
        (V::Int(actual), V::Int(literal)) => Some(actual.cmp(literal)),
        (V::Int(actual), V::Double(literal)) => (*actual as f64).partial_cmp(literal),
        (V::Double(actual), V::Int(literal)) => actual.partial_cmp(&(*literal as f64)),
        (V::Double(actual), V::Double(literal)) => actual.partial_cmp(literal),
        (V::Datetime(actual), literal) => {
            datetime_literal(literal).map(|literal| actual.cmp(&literal))
        }
        _ => None,
    }
}

fn datetime_literal(value: &ScheduleFilterValue) -> Option<OffsetDateTime> {
    match value {
        ScheduleFilterValue::Datetime(value) => Some(*value),
        ScheduleFilterValue::String(text) => {
            OffsetDateTime::parse(text, &time::format_description::well_known::Rfc3339).ok()
        }
        ScheduleFilterValue::Int(nanos) => {
            OffsetDateTime::from_unix_timestamp_nanos(i128::from(*nanos)).ok()
        }
        _ => None,
    }
}

enum ScheduleValue<'a> {
    Scalar(ScheduleFilterValue),
    Keywords(&'a [String]),
}

fn search_attr_value(value: &SearchAttrValue) -> ScheduleValue<'_> {
    ScheduleValue::Scalar(match value {
        SearchAttrValue::Keyword(value) | SearchAttrValue::Text(value) => {
            ScheduleFilterValue::String(value.clone())
        }
        SearchAttrValue::Int(value) => ScheduleFilterValue::Int(*value),
        SearchAttrValue::Double(value) => ScheduleFilterValue::Double(*value),
        SearchAttrValue::Bool(value) => ScheduleFilterValue::Bool(*value),
        SearchAttrValue::Datetime(value) => ScheduleFilterValue::Datetime(*value),
        SearchAttrValue::KeywordList(items) => return ScheduleValue::Keywords(items),
    })
}

/// Compile a filter for a store without a namespace registry. The public
/// endpoints resolve custom attributes before passing the filter to the store.
pub fn compile_schedule_filter(query: &str) -> Result<ScheduleFilter> {
    ScheduleQuery::parse(query)?.without_registry()
}

/// Keep the visibility syntax tree until the registry has supplied field
/// types. Lowering a range earlier loses its distinct type check.
#[derive(Debug)]
pub struct ScheduleQuery(ParsedQuery);

impl ScheduleQuery {
    /// Parse the condition before looking up any name, even for an empty store.
    pub fn parse(input: &str) -> Result<Self> {
        let parsed = parse_query(input).map_err(|error| anyhow!("invalid query: {error}"))?;
        if parsed.has_limit {
            return Err(anyhow!(
                "invalid query: operation is not supported: 'LIMIT' clause"
            ));
        }
        Ok(Self(parsed))
    }

    fn attribute_names(&self) -> Vec<&str> {
        let mut names = Vec::new();
        query::collect_query_columns(&self.0, &mut names);
        names.retain(|name| *name != "TemporalSchedulePaused");
        names
    }

    /// Namespace lookups needed for type validation, in predicate order.
    pub fn custom_candidates(&self) -> impl Iterator<Item = &str> {
        self.attribute_names()
            .into_iter()
            .filter_map(schedule_attribute_custom_candidate)
    }

    /// Resolve each predicate before the next name and return the exact
    /// filter the store should evaluate. Reservation follows conversion of
    /// the whole expression (service/worker/scheduler/query.go:82-105,121-134 @ v1.32.0).
    pub fn check(&self, lookup: impl Fn(&str) -> Option<SearchAttrType>) -> Result<ScheduleFilter> {
        self.compile(Some(&lookup))
    }

    /// With no registry, keep each custom literal's type. For `ScheduleId`
    /// and `SchedulePaused`, use the stored custom value when present and
    /// the built-in value otherwise. Syntax and reservation checks still apply.
    pub fn without_registry(&self) -> Result<ScheduleFilter> {
        self.compile(None)
    }

    fn compile(&self, lookup: ScheduleLookup<'_>) -> Result<ScheduleFilter> {
        let expr = self
            .0
            .filter
            .as_deref()
            .map(|expr| compile_schedule_expr(expr, lookup))
            .transpose()?;
        let reserved_clause = self.check_clauses(lookup)?;
        if let Some(name) = expr
            .as_deref()
            .and_then(ScheduleFilterExpr::reserved_name)
            .or(reserved_clause)
        {
            return Err(anyhow!(
                "invalid query filter for schedules: cannot filter on {name:?}"
            ));
        }
        if let Some(end) = self.0.clause_end {
            // Rebuilding WHERE for a synthetic ID preserves GROUP BY but
            // drops ORDER BY. Custom IDs leave the original text intact
            // (service/worker/scheduler/schedule_id_query_rewriter.go:53-70,76-101,155-160 @ v1.32.0).
            let rewritten = self
                .0
                .filter
                .as_deref()
                .filter(|expr| rewrites_schedule_id(expr, lookup));
            let clause = match (self.0.group_by.is_empty(), rewritten) {
                (true, Some(_)) => None,
                (true, None) => Some(("order", end)),
                (false, None) => Some(("group", end)),
                (false, Some(expr)) => {
                    Some(("group", rewritten_condition_len(expr) + " group".len()))
                }
            };
            if let Some((keyword, end)) = clause {
                let error = crate::query_parser::syntax_error_at(
                    SCHEDULE_WHERE_PREFIX.len(),
                    end,
                    Some(keyword),
                );
                return Err(anyhow!("invalid query: malformed SQL query: {error}"));
            }
        }
        let expr = expr
            .ok_or_else(|| anyhow!("invalid query: invalid expression: incomplete expression"))?;
        Ok(ScheduleFilter { expr: *expr })
    }

    // The converter checks the original clauses before reservation and
    // before the frontend wraps the user's condition (common/persistence/visibility/store/query/converter.go:286-321,
    // service/worker/scheduler/query.go:95-105,129-140 and
    // service/frontend/workflow_handler.go:5169-5192 @ v1.32.0).
    fn check_clauses(&self, lookup: ScheduleLookup<'_>) -> Result<Option<&str>> {
        if self.0.group_by.len() > 1 {
            return Err(anyhow!(
                "invalid query: operation is not supported: 'GROUP BY' clause supports only a single field"
            ));
        }
        let mut reserved = None;
        for (index, value) in self.0.group_by.iter().chain(&self.0.order_by).enumerate() {
            let name = schedule_column(value)?;
            let (_, kind) = ScheduleField::resolve(name, lookup)?;
            if index < self.0.group_by.len() {
                let resolved = match name {
                    "NamespaceDivision" if lookup.and_then(|custom| custom(name)).is_none() => {
                        "TemporalNamespaceDivision"
                    }
                    "TemporalExecutionStatus" => "ExecutionStatus",
                    _ => name,
                };
                if !query::group_by_allowed(resolved) {
                    return Err(anyhow!(
                        "invalid query: operation is not supported: 'GROUP BY' clause is not supported for search attribute {name}"
                    ));
                }
            } else if kind == Some(SearchAttrType::Text) {
                return Err(anyhow!(
                    "invalid query: operation is not supported: unable to sort by search attribute type Text"
                ));
            }
            if is_reserved_for_schedules(name) {
                reserved.get_or_insert(name);
            }
        }
        Ok(reserved)
    }
}

// Syntax positions include the CHASM base query even for V1 schedules.
// chasmSchedulerEnabled ORs creation (off) with history.enableCHASMSchedulerRouting
// (on). List and count both pass that result to prepareSchedulerQuery
// (common/dynamicconfig/constants.go:3159-3164,3174-3179 and
// service/frontend/workflow_handler.go:3895-3902,5117-5132,5315-5330 @ v1.32.0).
// The division is the decimal ID of scheduler.scheduler
// (common/persistence/visibility/store/query/converter.go:238-249,
// service/worker/scheduler/fx.go:25-28,42-48, chasm/scheduler.go:6-14,
// chasm/registrable_component.go:205-207 and
// service/frontend/workflow_handler.go:5146-5149,5191 @ v1.32.0).
const SCHEDULE_WHERE_PREFIX: &str = concat!(
    "select * from table1 where ((TemporalNamespaceDivision = 'TemporalScheduler' ",
    "AND TemporalSystemExecutionStatus = 'Running') OR (TemporalNamespaceDivision = '403648407' ",
    "AND ExecutionStatus = 'Running')) AND ("
);

fn rewrites_schedule_id(expr: &Expr, lookup: ScheduleLookup<'_>) -> bool {
    match expr {
        Expr::And(left, right) | Expr::Or(left, right) => {
            rewrites_schedule_id(left, lookup) || rewrites_schedule_id(right, lookup)
        }
        Expr::Not(inner) | Expr::Paren(inner) => rewrites_schedule_id(inner, lookup),
        Expr::Comparison { left, .. } | Expr::Is { left, .. } => {
            matches!(left.as_ref(), Value::Column(column) if column.name == "ScheduleId")
                && lookup.and_then(|custom| custom("ScheduleId")).is_none()
        }
        Expr::Range { .. } | Expr::Value(_) => false,
    }
}

// Only a surviving GROUP BY after a synthetic ID rewrite needs the
// canonical length. Count the rendered bytes without constructing a second
// query. Each ID comparison has both the workflow-backed and CHASM
// forms, while a null test only changes the column name
// (service/worker/scheduler/schedule_id_query_rewriter.go:58-70,111-140,143-177
// and common/primitives/constants.go:31 @ v1.32.0, sqlparser v0.1.0
// ast.go:2011-2017,2034-2110,2155-2159,2192-2194,2229-2231).
fn rewritten_condition_len(expr: &Expr) -> usize {
    fn column(value: &Value) -> &crate::query_parser::Column {
        let Value::Column(column) = value else {
            unreachable!("the converter validated each column")
        };
        column
    }
    match expr {
        Expr::And(left, right) => {
            rewritten_condition_len(left) + " and ".len() + rewritten_condition_len(right)
        }
        Expr::Or(left, right) => {
            rewritten_condition_len(left) + " or ".len() + rewritten_condition_len(right)
        }
        Expr::Paren(inner) => "()".len() + rewritten_condition_len(inner),
        Expr::Not(inner) => "not ".len() + rewritten_condition_len(inner),
        Expr::Comparison { left, op, right } => {
            let field = column(left);
            let comparison = 2 + op.as_sql().len() + right.to_sql().len();
            if field.name != "ScheduleId" {
                return field.sql.len() + comparison;
            }
            // For a synthetic ID the converter accepts only keyword
            // literals here. A parenthesised scalar is a ParenExpr and
            // fails before the rewrite (sqlparser v0.1.0 sql.y:2818-2826,
            // common/persistence/visibility/store/query/converter.go:409-412,518-599
            // and service/worker/scheduler/schedule_id_query_rewriter.go:163-181 @ v1.32.0).
            let ids = match right.as_ref() {
                Value::Tuple(items) => items.len(),
                _ => 1,
            };
            let join = match op {
                ComparisonOp::Ne | ComparisonOp::NotIn | ComparisonOp::NotStartsWith => " and ",
                _ => " or ",
            };
            "()".len()
                + 2 * ("WorkflowId".len() + comparison)
                + ids * "temporal-sys-scheduler:".len()
                + join.len()
        }
        Expr::Is { left, suffix } => {
            let field = column(left);
            let name = if field.name == "ScheduleId" {
                "WorkflowId"
            } else {
                &field.sql
            };
            name.len()
                + if *suffix == IsSuffix::Null {
                    " is null".len()
                } else {
                    " is not null".len()
                }
        }
        Expr::Range {
            left,
            negated,
            from,
            to,
        } => {
            let op = if *negated {
                " not between "
            } else {
                " between "
            };
            column(left).sql.len()
                + op.len()
                + from.to_sql().len()
                + " and ".len()
                + to.to_sql().len()
        }
        Expr::Value(_) => unreachable!("a bare value fails conversion"),
    }
}

/// The search attribute names a schedule query reads in conversion order.
pub fn schedule_query_attribute_names(query: &str) -> Result<Vec<String>> {
    Ok(ScheduleQuery::parse(query)?
        .attribute_names()
        .into_iter()
        .map(str::to_owned)
        .collect())
}

/// The custom search attribute whose registration decides whether `name`
/// resolves, or `None` when only the standard catalog can resolve it.
///
/// v1.32.0 tries `name` as a custom attribute only when it lacks the
/// reserved prefix (`sadefs.IsMappable`); a prefixed name falls back to the
/// name without the prefix, which may be custom
/// (`common/persistence/visibility/store/query/resolve.go:52-75 @ v1.32.0`).
pub fn schedule_attribute_custom_candidate(name: &str) -> Option<&str> {
    let candidate = name.strip_prefix(RESERVED_PREFIX).unwrap_or(name);
    standard_attribute_type(candidate)
        .is_none()
        .then_some(candidate)
}

/// Refuse a schedule query's names as v1.32.0 does: first any name that
/// resolves to nothing, then any reserved name.
///
/// `is_custom` answers whether the namespace registers a name as a custom
/// search attribute. Resolution runs over every name before reservation is
/// checked, so an unknown name is refused even when a reserved one precedes
/// it. For example, `ExecutionDuration > '1s' AND Foo = 'x'`, with `Foo`
/// unregistered, is refused with `invalid query: invalid search attribute:
/// Foo` (`common/persistence/visibility/store/query/resolve.go:13-85`,
/// `query/errors.go:22, 34-36`, `service/worker/scheduler/query.go:97-106
/// @ v1.32.0`).
pub fn check_schedule_query_names(
    names: &[String],
    is_custom: impl Fn(&str) -> bool,
) -> Result<()> {
    // This name-only API needs just the presence of a mapping. Actual
    // predicate validation uses the registry type in ScheduleQuery::check.
    let present = |name: &str| is_custom(name).then_some(SearchAttrType::Keyword);
    if let Some(unknown) = names
        .iter()
        .find(|name| schedule_attribute_type(name, &present).is_none())
    {
        return Err(anyhow!(
            "invalid query: invalid search attribute: {unknown}"
        ));
    }
    if let Some(name) = names.iter().find(|name| is_reserved_for_schedules(name)) {
        return Err(anyhow!(
            "invalid query filter for schedules: cannot filter on {name:?}"
        ));
    }
    Ok(())
}

const RESERVED_PREFIX: &str = "Temporal";

fn standard_attribute_type(name: &str) -> Option<SearchAttrType> {
    crate::system_attrs::STANDARD_SEARCH_ATTRIBUTES
        .iter()
        .find(|attr| attr.name == name)
        .map(|attr| attr.attr_type)
}

// A predefined list such as BuildIds can fail conversion before reservation.
// A custom name takes precedence over adding the Temporal prefix. Removing
// it is a fallback only after the exact predefined name has been tried
// (common/persistence/visibility/store/query/resolve.go:52-84 and
// common/searchattribute/sadefs/constants.go:156-157 @ v1.32.0).
fn schedule_attribute_type(
    name: &str,
    custom: &dyn Fn(&str) -> Option<SearchAttrType>,
) -> Option<SearchAttrType> {
    if let Some(kind) = standard_attribute_type(name) {
        return Some(kind);
    }
    match name.strip_prefix(RESERVED_PREFIX) {
        Some("ScheduleId") => Some(SearchAttrType::Keyword),
        None if name == "ScheduleId" => custom(name).or(Some(SearchAttrType::Keyword)),
        Some(rest) => standard_attribute_type(rest).or_else(|| custom(rest)),
        None => custom(name)
            .or_else(|| ScheduleField::chasm_type(name))
            .or_else(|| standard_attribute_type(&format!("{RESERVED_PREFIX}{name}"))),
    }
}

/// Internal field names `sadefs.IsReserved` reports beyond the standard
/// catalog (`common/searchattribute/sadefs/constants.go:186-193 @ v1.32.0`).
const RESERVED_FIELD_NAMES: &[&str] = &["NamespaceId", "MemoEncoding", "Memo", "VisibilityTaskKey"];

/// Whether v1.32.0's schedule-query validator refuses `name`: every system,
/// predefined or reserved name and every `Temporal`-prefixed name, except
/// `TemporalSchedulePaused`, which a schedule publishes
/// (`service/worker/scheduler/query.go:100-106`,
/// `common/searchattribute/sadefs/constants.go:299-311 @ v1.32.0`). The
/// standard catalog is `sadefs`' system and predefined tables.
fn is_reserved_for_schedules(name: &str) -> bool {
    name != "TemporalSchedulePaused"
        && (name.starts_with(RESERVED_PREFIX)
            || RESERVED_FIELD_NAMES.contains(&name)
            || standard_attribute_type(name).is_some())
}

// Only the Boolean structure recurses. Keep the larger predicate and
// diagnostic values off the stack for deeply nested visibility queries.
fn compile_schedule_expr(
    expr: &Expr,
    lookup: ScheduleLookup<'_>,
) -> Result<Box<ScheduleFilterExpr>> {
    let child = |inner: &Expr| compile_schedule_expr(inner, lookup);
    Ok(Box::new(match expr {
        Expr::Paren(inner) => return child(inner),
        Expr::And(left, right) => ScheduleFilterExpr::And(child(left)?, child(right)?),
        Expr::Or(left, right) => ScheduleFilterExpr::Or(child(left)?, child(right)?),
        Expr::Not(inner) => ScheduleFilterExpr::Not(child(inner)?),
        _ => compile_schedule_predicate(expr, lookup)?,
    }))
}

fn schedule_column(value: &Value) -> Result<&str> {
    let Value::Column(column) = value else {
        return Err(anyhow!(
            "invalid query: invalid expression: must be a column name but was {}",
            value.go_type()
        ));
    };
    Ok(&column.name)
}

fn compile_schedule_predicate(
    expr: &Expr,
    lookup: ScheduleLookup<'_>,
) -> Result<ScheduleFilterExpr> {
    let left = match expr {
        Expr::Comparison { left, .. } | Expr::Range { left, .. } | Expr::Is { left, .. } => left,
        Expr::Value(value) => {
            return Err(anyhow!("invalid query: {}", query::bare_value_error(value)));
        }
        _ => unreachable!("Boolean operators are compiled before predicates"),
    };
    let name = schedule_column(left)?;
    let (field, kind) = ScheduleField::resolve(name, lookup)?;
    let read = |value: &Value| {
        query::schedule_value(name, kind, value).map_err(|error| anyhow!("invalid query: {error}"))
    };

    // A range checks the type before either endpoint. A comparison checks
    // the literals before the operator, including every member of an IN list
    // (common/persistence/visibility/store/query/converter.go:401-464,531-543 @ v1.32.0).
    match expr {
        Expr::Is { suffix, .. } => {
            let negated = match suffix {
                IsSuffix::Null => false,
                IsSuffix::NotNull => true,
                _ => {
                    return Err(anyhow!(
                        "invalid query: invalid expression: 'IS' operator can only be used as 'IS NULL' or 'IS NOT NULL'"
                    ));
                }
            };
            Ok(ScheduleFilterExpr::IsNull { field, negated })
        }
        Expr::Range {
            negated, from, to, ..
        } => {
            if let Some(kind) = kind {
                query::check_range_type(name, kind)
                    .map_err(|error| anyhow!("invalid query: {error}"))?;
            }
            let bound = |op, value| {
                Box::new(ScheduleFilterExpr::Compare {
                    field: field.clone(),
                    op,
                    value,
                })
            };
            // Negate the entire inclusive range so a missing field remains
            // unknown (common/persistence/visibility/store/sql/query_converter.go:228-249 @ v1.32.0).
            let between = ScheduleFilterExpr::And(
                bound(ScheduleCompareOp::Ge, read(from)?),
                bound(ScheduleCompareOp::Le, read(to)?),
            );
            Ok(if *negated {
                ScheduleFilterExpr::Not(Box::new(between))
            } else {
                between
            })
        }
        Expr::Comparison { op, right, .. } => {
            let check = || {
                query::check_operator(name, kind.unwrap_or(SearchAttrType::Keyword), *op)
                    .map_err(|error| anyhow!("invalid query: {error}"))
            };
            if let Value::Tuple(items) = right.as_ref() {
                let values = items.iter().map(read).collect::<Result<Vec<_>>>()?;
                check()?;
                if !matches!(op, ComparisonOp::In | ComparisonOp::NotIn) {
                    return Err(anyhow!("unsupported schedule query"));
                }
                // Index alternatives once so each stored list takes one pass.
                let keywords = values
                    .iter()
                    .map(|value| match value {
                        ScheduleFilterValue::String(text) => Some(text.clone()),
                        _ => None,
                    })
                    .collect();
                return Ok(ScheduleFilterExpr::In {
                    field,
                    keywords,
                    values,
                    negated: *op == ComparisonOp::NotIn,
                });
            }
            let value = read(right)?;
            check()?;
            let op = match op {
                ComparisonOp::Eq => ScheduleCompareOp::Eq,
                ComparisonOp::Ne => ScheduleCompareOp::Ne,
                ComparisonOp::Ge => ScheduleCompareOp::Ge,
                ComparisonOp::Le => ScheduleCompareOp::Le,
                ComparisonOp::Gt => ScheduleCompareOp::Gt,
                ComparisonOp::Lt => ScheduleCompareOp::Lt,
                ComparisonOp::StartsWith | ComparisonOp::NotStartsWith => {
                    let ScheduleFilterValue::String(prefix) = value else {
                        return Err(anyhow!("unsupported schedule query"));
                    };
                    return Ok(ScheduleFilterExpr::StartsWith {
                        field,
                        prefix,
                        negated: *op == ComparisonOp::NotStartsWith,
                    });
                }
                _ => return Err(anyhow!("unsupported schedule query")),
            };
            Ok(ScheduleFilterExpr::Compare { field, op, value })
        }
        _ => unreachable!("only named predicates have a left operand"),
    }
}

/// Map a `TemporalNamespaceDivision`/`archetype` query value to the archetype id it
/// compiles to (reference/DECISION-temporal-namespace-division.md). The empty/default
/// division and the canonical `workflow` name map to the workflow archetype (the
/// universal id 0); a numeric value is taken as the id; any other name has no tokeira
/// archetype and maps to a sentinel that matches no row, so a contradicting predicate
/// yields empty under the endpoint-forced scope — never a scope escape. Naming
/// non-default archetypes (e.g. activity) is the edge's job and a non-requirement here.
fn archetype_division_to_id(value: &str) -> i64 {
    let v = value.trim().trim_matches('"').trim_matches('\'').trim();
    match v.to_ascii_lowercase().as_str() {
        "" | "default" | "workflow" => i64::from(tokeira_types::ArchetypeId::WORKFLOW.0),
        other => other.parse::<i64>().unwrap_or(NO_ARCHETYPE_MATCH),
    }
}

/// Sentinel archetype id used when a division name has no tokeira archetype; no real
/// `archetype_id` is negative, so the predicate matches nothing.
const NO_ARCHETYPE_MATCH: i64 = -1;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        memory::InMemoryVisibilityStore,
        types::{CompareOp, FieldRef, FilterExpr, FilterValue, SearchAttrType, SystemField},
    };
    use proptest::prelude::*;
    use time::OffsetDateTime;
    use tokeira_types::ArchetypeId;

    #[test]
    fn schedule_validation_and_evaluation_share_visibility_syntax() {
        let mut attributes = SearchAttributes::default();
        attributes.0.insert("Rank".into(), SearchAttrValue::Int(8));
        attributes.0.insert(
            "Tags".into(),
            SearchAttrValue::KeywordList(vec!["it's blue".into()]),
        );
        let target = ScheduleFilterTarget {
            schedule_id: "nightly",
            paused: false,
            search_attributes: &attributes,
        };
        for (input, expected) in [
            ("Rank BETWEEN 6 AND 8 AND Rank BETWEEN 8 AND 10", true),
            ("Rank BETWEEN 6 AND 8 AND Rank BETWEEN 9 AND 10", false),
            ("Rank BETWEEN 1 AND 7", false),
            ("ScheduleId = 'alpha AND beta' AND Rank = 8", false),
            (
                "(ScheduleId = 'nightly' or ScheduleId = 'two') AND Rank < 3",
                false,
            ),
            ("Rank NOT BETWEEN 1 AND 7", true),
            ("Rank NOT BETWEEN 1 AND 8", false),
            ("ScheduleRunningWorkflowCount NOT BETWEEN 1 AND 7", false),
            ("Tags <> 'red'", true),
            ("Tags IN ('it''s blue', 'red')", true),
            (
                "(Rank BETWEEN 6 AND 8\nAND Tags = 'it''s blue') OR SchedulePaused = true",
                true,
            ),
        ] {
            let parsed = ScheduleQuery::parse(input).expect(input);
            let admitted = parsed
                .check(|name| match name {
                    "Rank" => Some(SearchAttrType::Int),
                    "Tags" => Some(SearchAttrType::KeywordList),
                    _ => None,
                })
                .expect(input);
            assert_eq!(admitted.matches(&target), expected, "{input}");
            let filter = compile_schedule_filter(input).expect(input);
            assert_eq!(filter.matches(&target), expected, "{input}");
        }
    }

    #[test]
    fn schedule_aliases_follow_the_registered_type_and_value() {
        let mut attributes = SearchAttributes::default();
        attributes
            .0
            .insert("ScheduleId".into(), SearchAttrValue::Int(5));
        attributes.0.insert(
            "SchedulePaused".into(),
            SearchAttrValue::Keyword("hold".into()),
        );
        let target = ScheduleFilterTarget {
            schedule_id: "nightly",
            paused: false,
            search_attributes: &attributes,
        };
        let query = ScheduleQuery::parse(
            "ScheduleId BETWEEN 1 AND 7 AND SchedulePaused = 'hold' AND TemporalSchedulePaused = false",
        ).unwrap();
        assert_eq!(
            query.custom_candidates().collect::<Vec<_>>(),
            ["ScheduleId", "SchedulePaused"]
        );
        let filter = query
            .check(|name| match name {
                "ScheduleId" => Some(SearchAttrType::Int),
                "SchedulePaused" => Some(SearchAttrType::Keyword),
                _ => None,
            })
            .unwrap();
        assert!(filter.matches(&target));
        assert!(query.without_registry().unwrap().matches(&target));

        let builtin =
            ScheduleQuery::parse("ScheduleId = 'nightly' AND SchedulePaused = false").unwrap();
        assert!(builtin.check(|_| None).unwrap().matches(&target));
        assert!(
            ScheduleQuery::parse("ScheduleId = 5")
                .unwrap()
                .check(|_| None)
                .is_err()
        );
        assert!(
            ScheduleQuery::parse("SchedulePaused = 'hold'")
                .unwrap()
                .check(|_| None)
                .is_err()
        );
    }

    #[test]
    fn registered_schedule_fields_take_precedence_over_chasm() {
        for name in [
            "ScheduleNextActionTime",
            "ScheduleIdleCloseTime",
            "ScheduleRunningWorkflowCount",
            "ScheduleBufferedStartsCount",
        ] {
            let mut attributes = SearchAttributes::default();
            attributes
                .0
                .insert(name.into(), SearchAttrValue::Keyword("hold".into()));
            let target = ScheduleFilterTarget {
                schedule_id: "nightly",
                paused: false,
                search_attributes: &attributes,
            };
            let query = ScheduleQuery::parse(&format!("{name} = 'hold'")).unwrap();
            assert_eq!(query.custom_candidates().collect::<Vec<_>>(), [name]);
            let lookup = |alias: &str| (alias == name).then_some(SearchAttrType::Keyword);
            assert!(query.check(lookup).unwrap().matches(&target));
            assert!(query.check(|_| None).is_err());
            let null = ScheduleQuery::parse(&format!("{name} IS NULL")).unwrap();
            assert!(null.check(|_| None).unwrap().matches(&target));
            assert!(!null.check(lookup).unwrap().matches(&target));
            assert!(null.check(lookup).unwrap().matches(&ScheduleFilterTarget {
                search_attributes: &SearchAttributes::default(),
                ..target
            }));
        }
    }

    #[test]
    fn schedule_aliases_without_a_registry_use_stored_values_when_present() {
        let mut attributes = SearchAttributes::default();
        attributes
            .0
            .insert("ScheduleId".into(), SearchAttrValue::Int(5));
        attributes.0.insert(
            "SchedulePaused".into(),
            SearchAttrValue::Keyword("hold".into()),
        );
        let target = ScheduleFilterTarget {
            schedule_id: "nightly",
            paused: false,
            search_attributes: &attributes,
        };
        assert!(
            compile_schedule_filter("ScheduleId = 5 AND SchedulePaused = 'hold'")
                .unwrap()
                .matches(&target)
        );
        assert!(
            compile_schedule_filter("ScheduleId = 'nightly' AND SchedulePaused = false")
                .unwrap()
                .matches(&ScheduleFilterTarget {
                    search_attributes: &SearchAttributes::default(),
                    ..target
                })
        );
    }

    #[test]
    fn registered_schedule_id_without_a_value_is_null_even_under_negation() {
        let target = ScheduleFilterTarget {
            schedule_id: "nightly",
            paused: false,
            search_attributes: &SearchAttributes::default(),
        };
        for (query, expected) in [
            ("ScheduleId = 'nightly'", false),
            ("NOT ScheduleId = 'daily'", false),
            ("ScheduleId IS NULL", true),
        ] {
            let filter = ScheduleQuery::parse(query)
                .unwrap()
                .check(|_| Some(SearchAttrType::Keyword))
                .unwrap();
            assert_eq!(filter.matches(&target), expected, "{query}");
        }
    }

    #[test]
    fn registered_schedule_paused_is_independent_of_the_pause_flag() {
        let mut attributes = SearchAttributes::default();
        attributes
            .0
            .insert("SchedulePaused".into(), SearchAttrValue::Bool(true));
        let target = ScheduleFilterTarget {
            schedule_id: "nightly",
            paused: false,
            search_attributes: &attributes,
        };
        let filter =
            ScheduleQuery::parse("SchedulePaused = true AND TemporalSchedulePaused = false")
                .unwrap()
                .check(|_| Some(SearchAttrType::Bool))
                .unwrap();
        assert!(filter.matches(&target));
    }

    #[test]
    fn registered_schedule_id_refuses_keyword_list_ordering() {
        let error = ScheduleQuery::parse("ScheduleId > 'a'")
            .unwrap()
            .check(|_| Some(SearchAttrType::KeywordList))
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "invalid query: operation is not supported: operator '>' not supported for KeywordList type search attribute 'ScheduleId'"
        );
    }

    #[test]
    fn schedule_group_by_checks_fields_before_the_wrapped_query() {
        for (input, refusal) in [
            (
                "GROUP BY SchedulePaused",
                "invalid query: operation is not supported: 'GROUP BY' clause is not supported for search attribute SchedulePaused",
            ),
            (
                "GROUP BY ExecutionStatus",
                "invalid query filter for schedules: cannot filter on \"ExecutionStatus\"",
            ),
            (
                "GROUP BY NamespaceDivision",
                "invalid query: malformed SQL query: syntax error at position 213 near 'group'",
            ),
            (
                "ScheduleId='a' GROUP BY NamespaceDivision",
                "invalid query: malformed SQL query: syntax error at position 275 near 'group'",
            ),
            (
                "ScheduleId NOT IN ('a','b') AND SchedulePaused=false GROUP BY NamespaceDivision",
                "invalid query: malformed SQL query: syntax error at position 350 near 'group'",
            ),
            (
                "ScheduleId IS NOT NULL GROUP BY NamespaceDivision",
                "invalid query: malformed SQL query: syntax error at position 236 near 'group'",
            ),
        ] {
            let error = ScheduleQuery::parse(input)
                .and_then(|query| query.check(|_| None))
                .unwrap_err();
            assert_eq!(error.to_string(), refusal, "{input}");
        }
    }

    #[test]
    fn schedule_order_by_reports_the_wrapped_position_unless_the_id_rewrite_drops_it() {
        let input = " ScheduleId = 'order by' ORDER BY SchedulePaused";
        let query = ScheduleQuery::parse(input).unwrap();
        let error = query
            .check(|name| (name == "ScheduleId").then_some(SearchAttrType::Keyword))
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "invalid query: malformed SQL query: syntax error at position 238 near 'order'"
        );
        let filter = query.check(|_| None).unwrap();
        assert!(filter.matches(&ScheduleFilterTarget {
            schedule_id: "order by",
            paused: false,
            search_attributes: &SearchAttributes::default(),
        }));
    }

    #[test]
    fn schedule_filter_conjoins_custom_and_paused_attributes() {
        let mut attributes = SearchAttributes::default();
        attributes.0.insert(
            "CustomKeywordField".to_string(),
            SearchAttrValue::Keyword("schedule sa value".to_string()),
        );
        let filter = compile_schedule_filter(
            "CustomKeywordField = 'schedule sa value' AND TemporalSchedulePaused = false",
        )
        .expect("supported schedule conjunction");

        let target = |paused| ScheduleFilterTarget {
            schedule_id: "schedule",
            paused,
            search_attributes: &attributes,
        };
        assert!(filter.matches(&target(false)));
        assert!(!filter.matches(&target(true)));
    }

    #[test]
    fn schedule_filter_reads_schedule_ids_and_refuses_unknown_operators() {
        let attributes = SearchAttributes::default();
        let target = ScheduleFilterTarget {
            schedule_id: "nightly-report",
            paused: false,
            search_attributes: &attributes,
        };
        for (query, expected) in [
            ("ScheduleId STARTS_WITH 'nightly'", true),
            ("ScheduleId not starts_with 'nightly'", false),
            ("ScheduleId NOT IN ('a', 'nightly-report')", false),
            ("ScheduleId != 'other'", true),
            ("`ScheduleId` IS NOT NULL", true),
            ("ScheduleId IS NULL", false),
            ("NOT ScheduleId = 'other'", true),
            (
                "NOT (ScheduleId = 'other' OR ScheduleId = 'nightly-report')",
                false,
            ),
        ] {
            let filter = compile_schedule_filter(query).expect(query);
            assert_eq!(filter.matches(&target), expected, "{query}");
        }
        for query in [
            "ScheduleId LIKE 'nightly%'",
            "ScheduleId IN ()",
            "ScheduleId STARTS_WITH nightly",
            "ScheduleRunningWorkflowCount STARTS_WITH '1'",
            "ScheduleRunningWorkflowCount = 'two'",
            "ScheduleNextActionTime > 'tomorrow'",
            "ScheduleIdleCloseTime = true",
            "ScheduleIdleCloseTime STARTS_WITH '2'",
            "ScheduleId IS NULL OR",
            "= 'x'",
            "NOT",
        ] {
            assert!(compile_schedule_filter(query).is_err(), "{query}");
        }
    }

    // The four unregistered scheduler attributes are NULL, and the
    // query is read with SQL's three values, as v1.32.0's SQL visibility
    // reads the NULL generic columns of a workflow-backed schedule.
    #[test]
    fn schedule_attributes_are_null_and_read_with_sql_logic() {
        let attributes = SearchAttributes::default();
        let target = |paused| ScheduleFilterTarget {
            schedule_id: "nightly-report",
            paused,
            search_attributes: &attributes,
        };
        for (query, unpaused, paused) in [
            ("ScheduleRunningWorkflowCount = 0", false, false),
            ("ScheduleRunningWorkflowCount != 0", false, false),
            ("NOT ScheduleRunningWorkflowCount = 0", false, false),
            ("ScheduleRunningWorkflowCount BETWEEN 0 AND 9", false, false),
            ("ScheduleRunningWorkflowCount IN (0, 1)", false, false),
            ("ScheduleRunningWorkflowCount NOT IN (0, 1)", false, false),
            ("ScheduleBufferedStartsCount <= 0", false, false),
            (
                "ScheduleNextActionTime > '1970-01-01T00:00:00Z'",
                false,
                false,
            ),
            ("ScheduleNextActionTime < 4102444800000000000", false, false),
            ("ScheduleRunningWorkflowCount IS NULL", true, true),
            ("ScheduleBufferedStartsCount IS NULL", true, true),
            ("ScheduleNextActionTime IS NULL", true, true),
            ("ScheduleNextActionTime IS NOT NULL", false, false),
            ("ScheduleIdleCloseTime IS NULL", true, true),
            (
                "ScheduleIdleCloseTime < '2100-01-01T00:00:00Z'",
                false,
                false,
            ),
            (
                "NOT ScheduleIdleCloseTime < '2100-01-01T00:00:00Z' OR TemporalSchedulePaused = true",
                false,
                true,
            ),
            ("NOT ScheduleNextActionTime IS NULL", false, false),
            (
                "ScheduleRunningWorkflowCount = 0 OR TemporalSchedulePaused = true",
                false,
                true,
            ),
            (
                "ScheduleRunningWorkflowCount = 0 AND TemporalSchedulePaused = true",
                false,
                false,
            ),
            // NOT (unknown AND false) is true; NOT (unknown AND true) is unknown.
            (
                "NOT (ScheduleRunningWorkflowCount = 0 AND TemporalSchedulePaused = true)",
                true,
                false,
            ),
            // NOT (unknown OR true) is false; NOT (unknown OR false) is unknown.
            (
                "NOT (ScheduleBufferedStartsCount > 0 OR TemporalSchedulePaused = true)",
                false,
                false,
            ),
            (
                "NOT NOT ScheduleId = 'nightly-report' AND ScheduleNextActionTime IS NULL",
                true,
                true,
            ),
        ] {
            let filter = compile_schedule_filter(query).expect(query);
            assert_eq!(
                filter.matches(&target(false)),
                unpaused,
                "{query}, unpaused"
            );
            assert_eq!(filter.matches(&target(true)), paused, "{query}, paused");
        }
    }

    #[test]
    fn schedule_filter_refuses_reserved_names_as_v1_32_0_does() {
        for (query, name) in [
            ("ExecutionDuration > '1s'", "ExecutionDuration"),
            ("WorkflowType = 'scheduler'", "WorkflowType"),
            ("BatcherUser = 'someone'", "BatcherUser"),
            ("NamespaceId = 'ns'", "NamespaceId"),
            ("TemporalScheduleId = 'nightly'", "TemporalScheduleId"),
            ("TemporalScheduledById IS NULL", "TemporalScheduledById"),
            (
                "TemporalSchedulePaused = false AND (ScheduleId = 'a' OR StartTime > 0)",
                "StartTime",
            ),
        ] {
            let error = compile_schedule_filter(query).expect_err(query);
            assert_eq!(
                error.to_string(),
                format!("invalid query filter for schedules: cannot filter on \"{name}\""),
                "{query}"
            );
        }
        // A malformed predicate anywhere wins over a reserved name.
        assert_eq!(
            compile_schedule_filter("ExecutionDuration > 1 AND ScheduleId IN ()")
                .expect_err("malformed")
                .to_string(),
            "invalid query: malformed SQL query: syntax error at position 70"
        );
        for query in [
            "TemporalSchedulePaused = true",
            "SchedulePaused = true",
            "ScheduleId = 'nightly'",
            "CustomKeywordField = 'x'",
        ] {
            compile_schedule_filter(query).expect(query);
        }
    }

    #[test]
    fn schedule_query_names_resolve_before_reservation_as_v1_32_0_does() {
        let custom = |name: &str| name == "CustomKeywordField";
        let check = |query: &str| {
            schedule_query_attribute_names(query)
                .and_then(|names| check_schedule_query_names(&names, custom))
                .map_err(|error| error.to_string())
        };
        let unknown = |name: &str| Err(format!("invalid query: invalid search attribute: {name}"));
        let reserved = |name: &str| {
            Err(format!(
                "invalid query filter for schedules: cannot filter on \"{name}\""
            ))
        };

        // A name that resolves to nothing, including every spelling v1.32.0
        // does not know and the reserved-only fields.
        for name in [
            "Foo",
            "namespace",
            "Namespace",
            "notes",
            "Notes",
            "paused",
            "Paused",
            "schedule_id",
            "NamespaceId",
            "TemporalFoo",
        ] {
            assert_eq!(check(&format!("{name} = 'x'")), unknown(name), "{name}");
        }
        // Resolution covers every name before any is checked for reservation,
        // wherever the unknown one sits.
        assert_eq!(
            check("ExecutionDuration > '1s' AND Foo = 'x'"),
            unknown("Foo")
        );
        assert_eq!(check("Foo = 'x' OR WorkflowType = 'w'"), unknown("Foo"));
        assert_eq!(check("Foo = 'x' AND Bar = 'y'"), unknown("Foo"));
        // A malformed predicate wins over an unknown name.
        assert_eq!(
            check("Foo = 'x' AND ScheduleId IN ()"),
            Err("invalid query: malformed SQL query: syntax error at position 58".to_string())
        );
        // Names that resolve, then meet the reserved check.
        assert_eq!(
            check("ExecutionDuration > '1s'"),
            reserved("ExecutionDuration")
        );
        assert_eq!(
            check("TemporalScheduleId = 'a'"),
            reserved("TemporalScheduleId")
        );
        assert_eq!(
            check("TemporalCustomKeywordField = 'a'"),
            reserved("TemporalCustomKeywordField")
        );
        assert_eq!(
            check("TemporalWorkflowId = 'a'"),
            reserved("TemporalWorkflowId")
        );
        for query in [
            "CustomKeywordField = 'x'",
            "ChangeVersion = 'x'",
            "ScheduleId = 'a' AND TemporalSchedulePaused = true AND SchedulePaused = false",
            "ScheduleNextActionTime IS NULL AND ScheduleRunningWorkflowCount = 0",
            "ScheduleIdleCloseTime IS NULL",
        ] {
            assert_eq!(check(query), Ok(()), "{query}");
        }
        assert_eq!(
            schedule_attribute_custom_candidate("TemporalFoo"),
            Some("Foo")
        );
        assert_eq!(schedule_attribute_custom_candidate("Foo"), Some("Foo"));
        assert_eq!(schedule_attribute_custom_candidate("WorkflowType"), None);
    }

    fn arb_system_string_field() -> impl Strategy<Value = &'static str> {
        prop_oneof![Just("WorkflowId"), Just("WorkflowType"), Just("TaskQueue"),]
    }

    fn arb_compare_op() -> impl Strategy<Value = &'static str> {
        prop_oneof![Just("="), Just("!="),]
    }

    fn format_compare(field: &str, op: &str, value: &str) -> String {
        format!("{field} {op} \"{value}\"")
    }

    #[tokio::test]
    async fn quoted_visibility_literals_preserve_text_across_predicates() {
        let store = InMemoryVisibilityStore::default();
        let namespace_id = NamespaceId(uuid::Uuid::from_u128(1));
        for (name, kind) in [
            ("KeywordValue", SearchAttrType::Keyword),
            ("TextValue", SearchAttrType::Text),
            ("ListValue", SearchAttrType::KeywordList),
        ] {
            store
                .register_attr(namespace_id, name.to_string(), kind)
                .await
                .unwrap();
        }
        for text in [
            "nan",
            "NaN",
            "inf",
            "true",
            "false",
            "123",
            "1.25",
            "2026-01-02T03:04:05Z",
            " padded ",
        ] {
            for quote in ['\'', '"'] {
                let literal = format!("{quote}{text}{quote}");
                let expected = FilterValue::String(text.to_string());
                for field in ["WorkflowId", "KeywordValue", "TextValue", "ListValue"] {
                    let query = format!("{field} = {literal}");
                    let compiled = compile_filter(Some(&query), namespace_id, &store)
                        .await
                        .unwrap();
                    assert!(
                        matches!(compiled.expr, Some(FilterExpr::Compare { value, .. }) if value == expected),
                        "{query}"
                    );
                }
                let query = format!("WorkflowId IN ({literal})");
                let compiled = compile_filter(Some(&query), namespace_id, &store)
                    .await
                    .unwrap();
                assert!(
                    matches!(compiled.expr, Some(FilterExpr::In { values, .. }) if values == vec![expected.clone()]),
                    "{query}"
                );
                let query = format!("WorkflowId BETWEEN {literal} AND {literal}");
                let compiled = compile_filter(Some(&query), namespace_id, &store)
                    .await
                    .unwrap();
                assert!(
                    matches!(compiled.expr, Some(FilterExpr::Between { low, high, .. }) if low == expected && high == expected),
                    "{query}"
                );
            }
        }
    }

    #[tokio::test]
    async fn datetime_fields_convert_literals_across_predicates() {
        let store = InMemoryVisibilityStore::default();
        let namespace_id = NamespaceId(uuid::Uuid::from_u128(1));
        store
            .register_attr(
                namespace_id,
                "CustomTime".to_string(),
                SearchAttrType::Datetime,
            )
            .await
            .unwrap();
        let expected = FilterValue::Datetime(OffsetDateTime::UNIX_EPOCH);
        for field in ["StartTime", "ExecutionTime", "CloseTime", "CustomTime"] {
            for literal in ["'1970-01-01T00:00:00Z'", "\"1970-01-01T00:00:00Z\"", "0"] {
                let query = format!("{field} = {literal}");
                let compiled = compile_filter(Some(&query), namespace_id, &store)
                    .await
                    .unwrap();
                assert!(
                    matches!(compiled.expr, Some(FilterExpr::Compare { value, .. }) if value == expected),
                    "{query}"
                );
                let query = format!("{field} IN ({literal})");
                let compiled = compile_filter(Some(&query), namespace_id, &store)
                    .await
                    .unwrap();
                assert!(
                    matches!(compiled.expr, Some(FilterExpr::In { values, .. }) if values == vec![expected.clone()]),
                    "{query}"
                );
                let query = format!("{field} BETWEEN {literal} AND {literal}");
                let compiled = compile_filter(Some(&query), namespace_id, &store)
                    .await
                    .unwrap();
                assert!(
                    matches!(compiled.expr, Some(FilterExpr::Between { low, high, .. }) if low == expected && high == expected),
                    "{query}"
                );
            }
            assert!(
                compile_filter(Some(&format!("{field} = 'nan'")), namespace_id, &store)
                    .await
                    .is_err()
            );
        }
    }

    #[tokio::test]
    async fn typed_attributes_reject_quoted_numeric_and_boolean_literals() {
        let store = InMemoryVisibilityStore::default();
        let namespace_id = NamespaceId(uuid::Uuid::from_u128(1));
        for (field, kind, literal) in [
            ("IntValue", SearchAttrType::Int, "123"),
            ("DoubleValue", SearchAttrType::Double, "1.25"),
            ("BoolValue", SearchAttrType::Bool, "true"),
        ] {
            store
                .register_attr(namespace_id, field.to_string(), kind)
                .await
                .unwrap();
            compile_filter(Some(&format!("{field} = {literal}")), namespace_id, &store)
                .await
                .unwrap();
            for quote in ['\'', '"'] {
                assert!(
                    compile_filter(
                        Some(&format!("{field} = {quote}{literal}{quote}")),
                        namespace_id,
                        &store
                    )
                    .await
                    .is_err()
                );
            }
        }
    }

    #[test]
    fn schedule_filters_preserve_quoted_text_literals() {
        for text in ["nan", "inf", "true", "false", "123", "1.25"] {
            let mut attributes = SearchAttributes::default();
            attributes.0.insert(
                "KeywordValue".to_string(),
                SearchAttrValue::Keyword(text.to_string()),
            );
            for quote in ['\'', '"'] {
                for field in ["ScheduleId", "KeywordValue"] {
                    for query in [
                        format!("{field} = {quote}{text}{quote}"),
                        format!("{field} IN ({quote}{text}{quote})"),
                    ] {
                        let filter = compile_schedule_filter(&query).unwrap();
                        assert!(
                            filter.matches(&ScheduleFilterTarget {
                                schedule_id: text,
                                paused: false,
                                search_attributes: &attributes,
                            }),
                            "{query}"
                        );
                    }
                }
            }
        }
    }

    // Feature: projection-visibility, Property 6:
    // Filter Expression Round-Trip
    // **Validates: Requirements 3.1**
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]
        #[test]
        fn prop_filter_round_trip(
            field in arb_system_string_field(),
            op in arb_compare_op(),
            value in "[a-z]{1,10}",
        ) {
            let rt =
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
            rt.block_on(async {
                let store =
                    InMemoryVisibilityStore::default();
                let ns =
                    NamespaceId(uuid::Uuid::from_u128(1));
                let input =
                    format_compare(field, op, &value);
                let compiled = compile_filter(
                    Some(&input),
                    ns,
                    &store,
                )
                .await
                .unwrap();
                let expr = compiled.expr.unwrap();
                match &expr {
                    FilterExpr::Compare {
                        field: f,
                        op: parsed_op,
                        value: v,
                    } => {
                        let expected_field =
                            match field {
                                "WorkflowId" => {
                                    SystemField::WorkflowId
                                }
                                "WorkflowType" => {
                                    SystemField::WorkflowType
                                }
                                "TaskQueue" => {
                                    SystemField::TaskQueue
                                }
                                _ => unreachable!(),
                            };
                        prop_assert_eq!(
                            f.clone(),
                            FieldRef::System(
                                expected_field
                            )
                        );
                        let expected_op = match op {
                            "=" => CompareOp::Eq,
                            "!=" => CompareOp::Ne,
                            _ => unreachable!(),
                        };
                        prop_assert_eq!(
                            *parsed_op,
                            expected_op
                        );
                        prop_assert_eq!(
                            v.clone(),
                            FilterValue::String(
                                value.clone()
                            )
                        );
                    }
                    _ => {
                        prop_assert!(
                            false,
                            "expected Compare"
                        );
                    }
                }
                Ok(())
            })?;
        }
    }

    #[tokio::test]
    async fn compile_filter_rejects_unknown_attribute() {
        let store = InMemoryVisibilityStore::default();
        let namespace_id = NamespaceId(uuid::Uuid::from_u128(1));
        let error = compile_filter(Some("CustomKeyword = \"x\""), namespace_id, &store)
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "invalid search attribute: CustomKeyword");
    }

    #[tokio::test]
    async fn compile_filter_rejects_type_mismatch() {
        let store = InMemoryVisibilityStore::default();
        let namespace_id = NamespaceId(uuid::Uuid::from_u128(1));
        store
            .register_attr(namespace_id, "Attempts".to_string(), SearchAttrType::Int)
            .await
            .unwrap();

        let error = compile_filter(Some("Attempts = \"abc\""), namespace_id, &store)
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "invalid expression: invalid value type for search attribute Attempts of type Int: \"abc\" (type: string)"
        );
    }

    #[tokio::test]
    async fn temporal_prefix_fallback_preserves_custom_attribute_precedence() {
        let store = InMemoryVisibilityStore::default();
        let namespace_id = NamespaceId(uuid::Uuid::from_u128(1));
        let system = store
            .register_attr(
                namespace_id,
                "TemporalWorkflowVersioningBehavior".to_string(),
                SearchAttrType::Keyword,
            )
            .await
            .unwrap();

        let fallback = compile_filter(
            Some("WorkflowVersioningBehavior = 'Pinned'"),
            namespace_id,
            &store,
        )
        .await
        .unwrap();
        let Some(FilterExpr::Compare {
            field: FieldRef::Custom { name, attr_id, .. },
            ..
        }) = fallback.expr
        else {
            panic!("expected custom-attribute comparison")
        };
        assert_eq!(name, "TemporalWorkflowVersioningBehavior");
        assert_eq!(attr_id, system);

        let custom = store
            .register_attr(
                namespace_id,
                "WorkflowVersioningBehavior".to_string(),
                SearchAttrType::Keyword,
            )
            .await
            .unwrap();
        let exact = compile_filter(
            Some("WorkflowVersioningBehavior = 'user-defined'"),
            namespace_id,
            &store,
        )
        .await
        .unwrap();
        let Some(FilterExpr::Compare {
            field: FieldRef::Custom { name, attr_id, .. },
            ..
        }) = exact.expr
        else {
            panic!("expected custom-attribute comparison")
        };
        assert_eq!(name, "WorkflowVersioningBehavior");
        assert_eq!(attr_id, custom);
    }

    #[tokio::test]
    async fn compile_filter_resolves_paused_execution_status() {
        let store = InMemoryVisibilityStore::default();
        let namespace_id = NamespaceId(uuid::Uuid::from_u128(1));
        let compiled = compile_filter(Some("ExecutionStatus = \"Paused\""), namespace_id, &store)
            .await
            .unwrap();
        match compiled.expr.expect("expr") {
            FilterExpr::Compare { field, op, value } => {
                assert_eq!(field, FieldRef::System(SystemField::ExecutionStatus));
                assert_eq!(op, CompareOp::Eq);
                assert_eq!(value, FilterValue::String("Paused".to_string()));
            }
            other => panic!("expected Compare, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn compile_filter_resolves_activity_id_to_business_id_column() {
        // `ActivityId` is the standalone-activity business-id alias
        // (`WithBusinessIDAlias("ActivityId") @ v1.31.0`); it must resolve to the same
        // business-id column as `WorkflowId` so `CountActivityExecutions` with
        // `ActivityId = '<id>'` matches (TestCountActivityExecutions/CountByActivityId).
        let store = InMemoryVisibilityStore::default();
        let namespace_id = NamespaceId(uuid::Uuid::from_u128(1));
        let compiled = compile_query(
            Some("ActivityId = \"act-1\""),
            namespace_id,
            &store,
            QuerySurface::Activity(ArchetypeId(7)),
        )
        .await
        .unwrap()
        .filter;
        match compiled.expr.expect("expr") {
            FilterExpr::Compare { field, op, value } => {
                assert_eq!(field, FieldRef::System(SystemField::WorkflowId));
                assert_eq!(op, CompareOp::Eq);
                assert_eq!(value, FilterValue::String("act-1".to_string()));
            }
            other => panic!("expected Compare, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn compile_filter_resolves_activity_type_to_workflow_type_column() {
        // `ActivityType` is the standalone-activity type keyword SA
        // (`TypeSearchAttribute = NewSearchAttributeKeyword("ActivityType", …)`,
        // `chasm/lib/activity/activity.go:39 @ v1.31.0`). tokeira stores the activity
        // type in the generic execution_type/`WorkflowType` column, so the alias must
        // resolve there for `CountActivityExecutions` with `ActivityType = '<name>'`
        // to match (TestCountActivityExecutions/CountByActivityType).
        let store = InMemoryVisibilityStore::default();
        let namespace_id = NamespaceId(uuid::Uuid::from_u128(1));
        let compiled = compile_query(
            Some("ActivityType = \"PaymentActivity\""),
            namespace_id,
            &store,
            QuerySurface::Activity(ArchetypeId(7)),
        )
        .await
        .unwrap()
        .filter;
        match compiled.expr.expect("expr") {
            FilterExpr::Compare { field, op, value } => {
                assert_eq!(field, FieldRef::System(SystemField::WorkflowType));
                assert_eq!(op, CompareOp::Eq);
                assert_eq!(value, FilterValue::String("PaymentActivity".to_string()));
            }
            other => panic!("expected Compare, got {other:?}"),
        }
    }
}
