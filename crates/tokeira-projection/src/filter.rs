//! Filter compilation for visibility queries.
//!
//! Public visibility queries and the embedder component query are read by the
//! converter in the `query` child module (re-exported here as [`compile_query`]), which follows
//! Temporal `1.32.0`'s default query converter: its grammar, field resolution, value
//! typing and refusal texts. Field references are resolved against the visibility
//! store's attribute registry so that unknown or ill-typed filters are refused at
//! compile time rather than at evaluation time.
//!
//! The schedule list filter ([`compile_schedule_filter`]) is a separate parser with
//! its own contract.

use std::{cmp::Ordering, collections::HashSet};

use anyhow::{Result, anyhow};
use time::OffsetDateTime;
use tokeira_types::{NamespaceId, SearchAttrValue, SearchAttributes};

use crate::{store::VisibilityStore, types::CompiledFilter};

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
/// `ScheduleRunningWorkflowCount` and `ScheduleBufferedStartsCount` have no
/// value here, because v1.32.0's default scheduler publishes none of them.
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
/// `NOT IN`, `STARTS_WITH`, `NOT STARTS_WITH`, `BETWEEN`, `IS NULL` and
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

    /// Every name the query reads as a search attribute, left to right, the
    /// order in which v1.32.0's converter resolves them.
    fn attribute_names<'a>(&'a self, names: &mut Vec<&'a str>) {
        match self {
            Self::And(left, right) | Self::Or(left, right) => {
                left.attribute_names(names);
                right.attribute_names(names);
            }
            Self::Not(inner) => inner.attribute_names(names),
            Self::Compare { field, .. }
            | Self::In { field, .. }
            | Self::StartsWith { field, .. }
            | Self::IsNull { field, .. } => {
                if let ScheduleField::SearchAttribute(name) = field {
                    names.push(name);
                }
            }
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
    ScheduleId,
    Paused,
    NextActionTime,
    IdleCloseTime,
    RunningWorkflowCount,
    BufferedStartsCount,
    SearchAttribute(String),
}

impl ScheduleField {
    fn parse(input: &str) -> Self {
        match input.trim() {
            // `TemporalScheduleId` is not an alias here: it carries the reserved
            // prefix, so v1.32.0's validator refuses it before the rewrite that
            // would accept it runs (`service/worker/scheduler/query.go:100-106`,
            // `service/frontend/workflow_handler.go:5169-5186 @ v1.32.0`). It
            // falls through to a search attribute and `compile_schedule_filter`
            // refuses it.
            "ScheduleId" => Self::ScheduleId,
            // `SchedulePaused` resolves by adding the reserved prefix
            // (`common/persistence/visibility/store/query/resolve.go:66-71
            // @ v1.32.0`). Every other name, including any spelling v1.32.0
            // does not resolve, is a search attribute and must pass
            // `check_schedule_query_names`.
            "TemporalSchedulePaused" | "SchedulePaused" => Self::Paused,
            "ScheduleNextActionTime" => Self::NextActionTime,
            "ScheduleIdleCloseTime" => Self::IdleCloseTime,
            "ScheduleRunningWorkflowCount" => Self::RunningWorkflowCount,
            "ScheduleBufferedStartsCount" => Self::BufferedStartsCount,
            other => Self::SearchAttribute(other.to_string()),
        }
    }

    fn value<'a>(&self, target: &ScheduleFilterTarget<'a>) -> Option<ScheduleValue<'a>> {
        match self {
            Self::ScheduleId => {
                // ScheduleId is a synthetic field until the namespace defines a
                // custom SA with that name; the custom value then takes normal
                // SA precedence (`schedule_id_query_rewriter.go:143-150
                // @ v1.32.0`). Otherwise v1.32.0 rewrites it to a WorkflowId
                // comparison against the schedule's own ID, which is never
                // null, so `IS NULL` never matches it.
                target
                    .search_attributes
                    .0
                    .get("ScheduleId")
                    .map(search_attr_value)
                    .or_else(|| {
                        Some(ScheduleValue::Scalar(ScheduleFilterValue::String(
                            target.schedule_id.to_string(),
                        )))
                    })
            }
            Self::Paused => Some(ScheduleValue::Scalar(ScheduleFilterValue::Bool(
                target.paused,
            ))),
            // NULL for every schedule: see `ScheduleFilterTarget`.
            Self::NextActionTime
            | Self::IdleCloseTime
            | Self::RunningWorkflowCount
            | Self::BufferedStartsCount => None,
            Self::SearchAttribute(name) => {
                target.search_attributes.0.get(name).map(search_attr_value)
            }
        }
    }

    /// Coerce a literal to the type a system-defined schedule attribute
    /// holds, refusing one that can never match. Custom search attributes are
    /// typed per schedule, so their literals are coerced at evaluation instead.
    fn coerce(&self, value: ScheduleFilterValue) -> Result<ScheduleFilterValue> {
        match (self, value) {
            (Self::NextActionTime | Self::IdleCloseTime, value) => datetime_literal(&value)
                .map(ScheduleFilterValue::Datetime)
                .ok_or_else(|| anyhow!("unsupported schedule query")),
            (Self::RunningWorkflowCount | Self::BufferedStartsCount, value) => match value {
                ScheduleFilterValue::Int(_) => Ok(value),
                _ => Err(anyhow!("unsupported schedule query")),
            },
            (_, value) => Ok(value),
        }
    }

    fn accepts_starts_with(&self) -> bool {
        !matches!(
            self,
            Self::Paused
                | Self::NextActionTime
                | Self::IdleCloseTime
                | Self::RunningWorkflowCount
                | Self::BufferedStartsCount
        )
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

pub fn compile_schedule_filter(query: &str) -> Result<ScheduleFilter> {
    let input = query.trim();
    if input.is_empty() {
        return Err(anyhow!("unsupported schedule query"));
    }
    let expr = compile_schedule_expr(input)?;
    // v1.32.0 resolves every name before it checks any for reservation, so a
    // malformed predicate anywhere in the query wins over a reserved name
    // (`service/worker/scheduler/query.go:70-110 @ v1.32.0`); the check
    // therefore runs on the compiled tree, not predicate by predicate.
    if let Some(name) = expr.reserved_name() {
        return Err(anyhow!(
            "invalid query filter for schedules: cannot filter on {name:?}"
        ));
    }
    Ok(ScheduleFilter { expr })
}

/// The names a schedule query reads as search attributes, in the order
/// v1.32.0 resolves them, once the whole query has parsed.
///
/// v1.32.0 parses the query, then resolves each name while converting it,
/// and only then checks the resolved names for reservation
/// (`service/worker/scheduler/query.go:70-110 @ v1.32.0`). A malformed
/// predicate therefore wins over any name, so this refuses one exactly as
/// [`compile_schedule_filter`] does. The caller looks up each name's
/// [`schedule_attribute_custom_candidate`] in the namespace's registry and
/// passes the answers to [`check_schedule_query_names`].
pub fn schedule_query_attribute_names(query: &str) -> Result<Vec<String>> {
    let input = query.trim();
    if input.is_empty() {
        return Err(anyhow!("unsupported schedule query"));
    }
    let expr = compile_schedule_expr(input)?;
    let mut names = Vec::new();
    expr.attribute_names(&mut names);
    Ok(names.into_iter().map(str::to_owned).collect())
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
    (!is_standard_attribute(candidate)).then_some(candidate)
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
    if let Some(unknown) = names.iter().find(|name| !resolves(name, &is_custom)) {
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

fn is_standard_attribute(name: &str) -> bool {
    crate::system_attrs::STANDARD_SEARCH_ATTRIBUTES
        .iter()
        .any(|attr| attr.name == name)
}

/// Whether v1.32.0's `ResolveSearchAttributeAlias` finds a field for a name
/// the query reads as a search attribute
/// (`common/persistence/visibility/store/query/resolve.go:13-85 @ v1.32.0`):
/// a custom attribute, a standard one, `ScheduleId` under either spelling,
/// or a standard or custom one once the reserved prefix is toggled. The
/// reserved-only names (`NamespaceId`, `Memo` and the like) are in no type
/// map, so they resolve to nothing. The scheduler's own names, which the
/// CHASM mapper that default routing supplies resolves
/// (`service/frontend/workflow_handler.go:5157-5167 @ v1.32.0`), are parsed
/// as schedule fields before this is asked (`ScheduleField::parse`).
fn resolves(name: &str, is_custom: &impl Fn(&str) -> bool) -> bool {
    if is_standard_attribute(name) {
        return true;
    }
    match name.strip_prefix(RESERVED_PREFIX) {
        Some("ScheduleId") => true,
        Some(rest) => is_standard_attribute(rest) || is_custom(rest),
        None => is_custom(name) || is_standard_attribute(&format!("{RESERVED_PREFIX}{name}")),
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
            || is_standard_attribute(name))
}

fn compile_schedule_expr(input: &str) -> Result<ScheduleFilterExpr> {
    let input = strip_enclosing_parentheses(input.trim());
    // `OR` binds looser than `AND`, so split on it first: `a OR b AND c` is
    // `a OR (b AND c)`, as in v1.32.0's SQL grammar.
    if let Some((left, right)) = split_top_level(input, " OR ") {
        return Ok(ScheduleFilterExpr::Or(
            Box::new(compile_schedule_expr(left)?),
            Box::new(compile_schedule_expr(right)?),
        ));
    }
    if let Some((left, right)) = split_top_level(input, " AND ") {
        return Ok(ScheduleFilterExpr::And(
            Box::new(compile_schedule_expr(left)?),
            Box::new(compile_schedule_expr(right)?),
        ));
    }
    // `NOT` binds tighter than `AND` and looser than a comparison, so once
    // the connectives are split a leading `NOT` covers the rest:
    // `NOT a = 1 AND b = 2` is `(NOT a = 1) AND b = 2`
    // (`convertNotExpr`, `common/persistence/visibility/store/query/converter.go:366-373
    // @ v1.32.0`).
    if let Some(negated) = strip_words(input, &["NOT"]) {
        return Ok(ScheduleFilterExpr::Not(Box::new(compile_schedule_expr(
            negated,
        )?)));
    }
    compile_schedule_predicate(input)
}

fn compile_schedule_predicate(input: &str) -> Result<ScheduleFilterExpr> {
    let unsupported = || anyhow!("unsupported schedule query");
    let (name, rest) = split_schedule_field(input).ok_or_else(unsupported)?;
    let field = ScheduleField::parse(name);
    for (words, negated) in [
        (&["NOT", "STARTS_WITH"][..], true),
        (&["STARTS_WITH"][..], false),
    ] {
        if let Some(prefix) = strip_words(rest, words) {
            if !field.accepts_starts_with() {
                return Err(unsupported());
            }
            let prefix = quoted_text(prefix.trim()).ok_or_else(unsupported)?;
            return Ok(ScheduleFilterExpr::StartsWith {
                field,
                prefix: prefix.to_string(),
                negated,
            });
        }
    }
    for (words, negated) in [(&["NOT", "IN"][..], true), (&["IN"][..], false)] {
        if let Some(list) = strip_words(rest, words) {
            let body = list
                .trim()
                .strip_prefix('(')
                .and_then(|body| body.strip_suffix(')'))
                .ok_or_else(unsupported)?;
            let values = split_schedule_list(body)
                .into_iter()
                .map(|value| field.coerce(parse_schedule_value(value)))
                .collect::<Result<Vec<_>>>()?;
            if values.is_empty() {
                return Err(unsupported());
            }
            // Index the literals once so a long list takes one pass per
            // schedule even when the query has many alternatives.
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
                negated,
            });
        }
    }
    for (words, negated) in [
        (&["IS", "NOT", "NULL"][..], true),
        (&["IS", "NULL"][..], false),
    ] {
        if let Some(tail) = strip_words(rest, words) {
            if !tail.trim().is_empty() {
                return Err(unsupported());
            }
            return Ok(ScheduleFilterExpr::IsNull { field, negated });
        }
    }
    if let Some(range) = strip_words(rest, &["BETWEEN"]) {
        let (low, high) = split_once_ascii_case(range, " AND ").ok_or_else(unsupported)?;
        let bound = |op, value: &str| -> Result<ScheduleFilterExpr> {
            Ok(ScheduleFilterExpr::Compare {
                field: field.clone(),
                op,
                value: field.coerce(parse_schedule_value(value))?,
            })
        };
        return Ok(ScheduleFilterExpr::And(
            Box::new(bound(ScheduleCompareOp::Ge, low)?),
            Box::new(bound(ScheduleCompareOp::Le, high)?),
        ));
    }
    for (symbol, op) in [
        ("!=", ScheduleCompareOp::Ne),
        (">=", ScheduleCompareOp::Ge),
        ("<=", ScheduleCompareOp::Le),
        ("=", ScheduleCompareOp::Eq),
        (">", ScheduleCompareOp::Gt),
        ("<", ScheduleCompareOp::Lt),
    ] {
        if let Some(value) = rest.strip_prefix(symbol) {
            return Ok(ScheduleFilterExpr::Compare {
                value: field.coerce(parse_schedule_value(value))?,
                field,
                op,
            });
        }
    }
    Err(unsupported())
}

/// Split a predicate into its field name and the text after it, which starts
/// at the operator. A name is a bare identifier or a backquoted one.
fn split_schedule_field(input: &str) -> Option<(&str, &str)> {
    let input = input.trim();
    if let Some(quoted) = input.strip_prefix('`') {
        let (name, rest) = quoted.split_once('`')?;
        return (!name.is_empty()).then(|| (name, rest.trim_start()));
    }
    let end = input
        .find(|ch: char| !(ch.is_ascii_alphanumeric() || ch == '_'))
        .unwrap_or(input.len());
    (end > 0).then(|| (&input[..end], input[end..].trim_start()))
}

/// Strip a sequence of case-insensitive keywords, each a whole word, from the
/// start of `input`, returning what follows them.
fn strip_words<'a>(input: &'a str, words: &[&str]) -> Option<&'a str> {
    let mut rest = input;
    for word in words {
        let candidate = rest.get(..word.len())?;
        if !candidate.eq_ignore_ascii_case(word) {
            return None;
        }
        let after = &rest[word.len()..];
        if after
            .chars()
            .next()
            .is_some_and(|ch| ch.is_ascii_alphanumeric() || ch == '_')
        {
            return None;
        }
        rest = after.trim_start();
    }
    Some(rest)
}

fn split_once_ascii_case<'a>(input: &'a str, needle: &str) -> Option<(&'a str, &'a str)> {
    input
        .as_bytes()
        .windows(needle.len())
        .position(|window| window.eq_ignore_ascii_case(needle.as_bytes()))
        .map(|index| (&input[..index], &input[index + needle.len()..]))
}

/// Split an `IN` list at the commas outside quoted literals.
fn split_schedule_list(body: &str) -> Vec<&str> {
    let mut values = Vec::new();
    let mut quote = None;
    let mut start = 0;
    for (index, ch) in body.char_indices() {
        match ch {
            '\'' | '"' if quote == Some(ch) => quote = None,
            '\'' | '"' if quote.is_none() => quote = Some(ch),
            ',' if quote.is_none() => {
                values.push(body[start..index].trim());
                start = index + 1;
            }
            _ => {}
        }
    }
    let last = body[start..].trim();
    if !last.is_empty() || !values.is_empty() {
        values.push(last);
    }
    values
}

fn parse_schedule_value(input: &str) -> ScheduleFilterValue {
    let value = input.trim();
    if let Some(text) = quoted_text(value) {
        return ScheduleFilterValue::String(text.to_string());
    }
    if value.eq_ignore_ascii_case("true") {
        return ScheduleFilterValue::Bool(true);
    }
    if value.eq_ignore_ascii_case("false") {
        return ScheduleFilterValue::Bool(false);
    }
    if let Ok(parsed) = value.parse::<i64>() {
        return ScheduleFilterValue::Int(parsed);
    }
    if let Ok(parsed) = value.parse::<f64>() {
        return ScheduleFilterValue::Double(parsed);
    }
    ScheduleFilterValue::String(value.to_string())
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

fn quoted_text(input: &str) -> Option<&str> {
    let quote = input.chars().next().filter(|ch| matches!(ch, '\'' | '"'))?;
    input.strip_prefix(quote)?.strip_suffix(quote)
}

/// Split `input` at the first top-level occurrence of `needle`: outside
/// single-quoted string values and, for `" AND "`, not the connective of a
/// `BETWEEN low AND high` range. A composed query like
/// `CloseTime BETWEEN 'a' AND 'b' AND WorkflowId = 'x'` (the legacy
/// list-closed conversion; also any user query) must conjoin at the SECOND
/// `AND` — v1.31.0's visibility query parser is a real SQL grammar
/// (`common/persistence/visibility/store/query` @ v1.31.0), so range and
/// string-literal `AND`s never split.
fn split_top_level<'a>(input: &'a str, needle: &str) -> Option<(&'a str, &'a str)> {
    const BETWEEN_KEYWORD: &str = " BETWEEN ";
    let mut quote = None;
    let mut depth = 0usize;
    let mut between_pending = false;
    let mut skip_until = 0;
    for (i, ch) in input.char_indices() {
        if i < skip_until {
            continue;
        }
        if matches!(ch, '\'' | '"') {
            if quote == Some(ch) {
                quote = None;
            } else if quote.is_none() {
                quote = Some(ch);
            }
            continue;
        }
        if quote.is_some() {
            continue;
        }
        if ch == '(' {
            depth += 1;
            continue;
        }
        if ch == ')' {
            depth = depth.saturating_sub(1);
            continue;
        }
        if depth != 0 {
            continue;
        }
        let rest = &input[i..];
        if rest
            .get(..BETWEEN_KEYWORD.len())
            .is_some_and(|candidate| candidate.eq_ignore_ascii_case(BETWEEN_KEYWORD))
        {
            between_pending = true;
            skip_until = i + BETWEEN_KEYWORD.len();
            continue;
        }
        if rest
            .get(..needle.len())
            .is_some_and(|candidate| candidate.eq_ignore_ascii_case(needle))
        {
            if needle == " AND " && between_pending {
                between_pending = false;
                skip_until = i + needle.len();
                continue;
            }
            return Some((&input[..i], &input[i + needle.len()..]));
        }
    }
    None
}

/// Remove only parentheses that enclose the complete expression.
///
/// Visibility queries use SQL-style grouping and boolean keywords are
/// case-insensitive in v1.31.0. Stripping a complete outer group before the
/// recursive split keeps parentheses out of field names without erasing a
/// meaningful boundary such as `(A OR B) AND C`.
fn strip_enclosing_parentheses(mut input: &str) -> &str {
    loop {
        let Some(inner) = input
            .strip_prefix('(')
            .and_then(|value| value.strip_suffix(')'))
        else {
            return input;
        };
        let mut quote = None;
        let mut depth = 0usize;
        let mut encloses_all = true;
        for (index, ch) in input.char_indices() {
            if matches!(ch, '\'' | '"') {
                if quote == Some(ch) {
                    quote = None;
                } else if quote.is_none() {
                    quote = Some(ch);
                }
                continue;
            }
            if quote.is_some() {
                continue;
            }
            match ch {
                '(' => depth += 1,
                ')' => {
                    depth = depth.saturating_sub(1);
                    if depth == 0 && index + ch.len_utf8() != input.len() {
                        encloses_all = false;
                        break;
                    }
                }
                _ => {}
            }
        }
        if !encloses_all {
            return input;
        }
        input = inner.trim();
    }
}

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

    // The four scheduler attributes are NULL for every schedule, and the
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
            "unsupported schedule query"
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
            Err("unsupported schedule query".to_string())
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

    // The legacy list-closed conversion emits
    // `CloseTime BETWEEN 'a' AND 'b' AND WorkflowId = 'x'` — the conjunction
    // must split at the SECOND `AND`, never the range connective
    // (TestWorkflowTimeout, tests/workflow_failures_test.go @ v1.31.0).
    #[test]
    fn split_top_level_skips_between_connective() {
        let input = "CloseTime BETWEEN '2026-07-04T15:00:19Z' AND '2026-07-04T15:00:29Z' AND WorkflowId = 'wf-1'";
        let (lhs, rhs) = split_top_level(input, " AND ").expect("must split at the conjunction");
        assert_eq!(
            lhs,
            "CloseTime BETWEEN '2026-07-04T15:00:19Z' AND '2026-07-04T15:00:29Z'"
        );
        assert_eq!(rhs, "WorkflowId = 'wf-1'");
    }

    #[test]
    fn split_top_level_two_between_ranges_split_at_conjunction() {
        let input = "StartTime BETWEEN 1 AND 2 AND CloseTime BETWEEN 3 AND 4";
        let (lhs, rhs) = split_top_level(input, " AND ").expect("must split between the ranges");
        assert_eq!(lhs, "StartTime BETWEEN 1 AND 2");
        assert_eq!(rhs, "CloseTime BETWEEN 3 AND 4");
    }

    #[test]
    fn split_top_level_ignores_and_inside_quoted_value() {
        let input = "WorkflowId = 'alpha AND beta' AND TaskQueue = 'q'";
        let (lhs, rhs) = split_top_level(input, " AND ").expect("must split after the literal");
        assert_eq!(lhs, "WorkflowId = 'alpha AND beta'");
        assert_eq!(rhs, "TaskQueue = 'q'");
    }

    #[test]
    fn split_top_level_lone_between_does_not_split() {
        assert_eq!(split_top_level("StartTime BETWEEN 1 AND 2", " AND "), None);
    }

    #[test]
    fn grouped_boolean_queries_are_case_insensitive_and_preserve_precedence() {
        let input = "(WorkflowId = \"one\" or WorkflowId = \"two\") AND ExecutionTime < 3";
        let (lhs, rhs) = split_top_level(input, " AND ").expect("outer conjunction");
        assert_eq!(lhs, "(WorkflowId = \"one\" or WorkflowId = \"two\")");
        assert_eq!(rhs, "ExecutionTime < 3");

        let grouped = strip_enclosing_parentheses(lhs);
        let (first, second) = split_top_level(grouped, " OR ").expect("inner disjunction");
        assert_eq!(first, "WorkflowId = \"one\"");
        assert_eq!(second, "WorkflowId = \"two\"");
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
