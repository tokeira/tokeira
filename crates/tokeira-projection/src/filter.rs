//! Filter compilation for visibility queries.
//!
//! Translates a user-supplied filter string (e.g. `WorkflowType = "Foo" AND
//! StartTime > ...`) into a typed `FilterExpr` tree. Field references are
//! resolved against the visibility store's attribute registry so that unknown
//! or type-mismatched filters are rejected at compile time rather than at
//! evaluation time.

use std::cmp::Ordering;

use anyhow::{Result, anyhow};
use async_recursion::async_recursion;
use time::OffsetDateTime;
use tokeira_types::{NamespaceId, SearchAttrValue, SearchAttributes};

use crate::{
    store::VisibilityStore,
    types::{
        CompareOp, CompiledFilter, FieldRef, FilterExpr, FilterValue, SearchAttrType, SystemField,
    },
};

/// Preserves registry availability failures separately from invalid predicates.
#[derive(Debug, thiserror::Error)]
#[error(transparent)]
pub(crate) struct AttributeLookupError(#[from] pub(crate) anyhow::Error);

/// Resolve a visibility predicate against registered fields and validate its literal types.
/// An absent or blank predicate matches every execution within the caller's scope.
pub async fn compile_filter<S: VisibilityStore + ?Sized>(
    input: Option<&str>,
    namespace_id: NamespaceId,
    store: &S,
) -> Result<CompiledFilter> {
    let Some(input) = input.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(CompiledFilter {
            expr: None,
            archetype: None,
        });
    };
    let expr = compile_expr(input, namespace_id, store).await?;
    Ok(CompiledFilter {
        expr: Some(expr),
        archetype: None,
    })
}

/// The values one schedule exposes to a `ListSchedules` or `CountSchedules`
/// query.
///
/// `next_action_time` and the two counts are the scheduler's Temporal-managed
/// search attributes `ScheduleNextActionTime`, `ScheduleRunningWorkflowCount`
/// and `ScheduleBufferedStartsCount`
/// (`chasm/lib/scheduler/scheduler.go:75-86, 1001-1030 @ v1.32.0`). Tokeira
/// keeps schedules in memory and evaluates the query against them directly, so
/// the caller reads these from the live schedule at query time; there is no
/// indexed copy that could lag behind it.
#[derive(Clone, Copy, Debug)]
pub struct ScheduleFilterTarget<'a> {
    pub schedule_id: &'a str,
    pub paused: bool,
    pub search_attributes: &'a SearchAttributes,
    /// The schedule's next action time, or `None` when it has none. A query on
    /// `ScheduleNextActionTime` then matches only `IS NULL`, as v1.32.0 omits
    /// the attribute when there is no future action time.
    pub next_action_time: Option<OffsetDateTime>,
    pub running_workflow_count: i64,
    pub buffered_starts_count: i64,
}

/// A compiled schedule query.
///
/// The grammar is the subset of v1.32.0's visibility query language that a
/// schedule list uses: comparisons (`=`, `!=`, `>`, `>=`, `<`, `<=`), `IN`,
/// `NOT IN`, `STARTS_WITH`, `NOT STARTS_WITH`, `BETWEEN`, `IS NULL` and
/// `IS NOT NULL`, joined by `AND` and `OR` with SQL precedence and parentheses.
/// A field with no value satisfies only `IS NULL`, as a missing column does in
/// SQL.
#[derive(Clone, Debug, PartialEq)]
pub struct ScheduleFilter {
    expr: ScheduleFilterExpr,
}

impl ScheduleFilter {
    pub fn matches(&self, target: &ScheduleFilterTarget<'_>) -> bool {
        self.expr.matches(target)
    }

    /// Whether the query reads `ScheduleNextActionTime`. Computing a next
    /// action time walks the schedule's spec, so a caller fills
    /// [`ScheduleFilterTarget::next_action_time`] only when this is true.
    pub fn references_next_action_time(&self) -> bool {
        self.expr.references(&ScheduleField::NextActionTime)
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
    Compare {
        field: ScheduleField,
        op: ScheduleCompareOp,
        value: ScheduleFilterValue,
    },
    In {
        field: ScheduleField,
        values: Vec<ScheduleFilterValue>,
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
    fn matches(&self, target: &ScheduleFilterTarget<'_>) -> bool {
        match self {
            Self::And(left, right) => left.matches(target) && right.matches(target),
            Self::Or(left, right) => left.matches(target) || right.matches(target),
            Self::Compare { field, op, value } => field
                .value(target)
                .and_then(|actual| compare_schedule_values(&actual, value))
                .is_some_and(|ordering| op.holds(ordering)),
            Self::In {
                field,
                values,
                negated,
            } => field.value(target).is_some_and(|actual| {
                let found = values
                    .iter()
                    .any(|value| compare_schedule_values(&actual, value) == Some(Ordering::Equal));
                found != *negated
            }),
            Self::StartsWith {
                field,
                prefix,
                negated,
            } => match field.value(target) {
                Some(ScheduleFilterValue::String(actual)) => {
                    actual.starts_with(prefix.as_str()) != *negated
                }
                _ => false,
            },
            Self::IsNull { field, negated } => field.value(target).is_none() != *negated,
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

    fn references(&self, wanted: &ScheduleField) -> bool {
        match self {
            Self::And(left, right) | Self::Or(left, right) => {
                left.references(wanted) || right.references(wanted)
            }
            Self::Compare { field, .. }
            | Self::In { field, .. }
            | Self::StartsWith { field, .. }
            | Self::IsNull { field, .. } => field == wanted,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ScheduleField {
    ScheduleId,
    Paused,
    NextActionTime,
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
            "ScheduleRunningWorkflowCount" => Self::RunningWorkflowCount,
            "ScheduleBufferedStartsCount" => Self::BufferedStartsCount,
            other => Self::SearchAttribute(other.to_string()),
        }
    }

    fn value(&self, target: &ScheduleFilterTarget<'_>) -> Option<ScheduleFilterValue> {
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
                    .and_then(search_attr_value)
                    .or_else(|| Some(ScheduleFilterValue::String(target.schedule_id.to_string())))
            }
            Self::Paused => Some(ScheduleFilterValue::Bool(target.paused)),
            Self::NextActionTime => target.next_action_time.map(ScheduleFilterValue::Datetime),
            // Both counts are emitted even when zero, so that exact and range
            // queries both work (`scheduler.go:1020-1026 @ v1.32.0`).
            Self::RunningWorkflowCount => {
                Some(ScheduleFilterValue::Int(target.running_workflow_count))
            }
            Self::BufferedStartsCount => {
                Some(ScheduleFilterValue::Int(target.buffered_starts_count))
            }
            Self::SearchAttribute(name) => target
                .search_attributes
                .0
                .get(name)
                .and_then(search_attr_value),
        }
    }

    /// Coerce a literal to the type a system-defined schedule attribute
    /// holds, refusing one that can never match. Custom search attributes are
    /// typed per schedule, so their literals are coerced at evaluation instead.
    fn coerce(&self, value: ScheduleFilterValue) -> Result<ScheduleFilterValue> {
        match (self, value) {
            (Self::NextActionTime, value) => datetime_literal(&value)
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

fn search_attr_value(value: &SearchAttrValue) -> Option<ScheduleFilterValue> {
    match value {
        SearchAttrValue::Keyword(value) | SearchAttrValue::Text(value) => {
            Some(ScheduleFilterValue::String(value.clone()))
        }
        SearchAttrValue::Int(value) => Some(ScheduleFilterValue::Int(*value)),
        SearchAttrValue::Double(value) => Some(ScheduleFilterValue::Double(*value)),
        SearchAttrValue::Bool(value) => Some(ScheduleFilterValue::Bool(*value)),
        SearchAttrValue::Datetime(value) => Some(ScheduleFilterValue::Datetime(*value)),
        SearchAttrValue::KeywordList(_) => None,
    }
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

/// Whether v1.32.0's `ResolveSearchAttributeAlias` finds a field for `name`
/// on the workflow-backed schedule path, which has no CHASM mapper
/// (`service/frontend/workflow_handler.go:5160-5167`,
/// `common/persistence/visibility/store/query/resolve.go:52-75 @ v1.32.0`):
/// a custom attribute, a standard one, `ScheduleId` under either spelling,
/// or a standard or custom one once the reserved prefix is toggled. The
/// reserved-only names (`NamespaceId`, `Memo` and the like) are in no type
/// map, so they resolve to nothing.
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
            return Ok(ScheduleFilterExpr::In {
                field,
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

#[async_recursion]
async fn compile_expr<S>(input: &str, namespace_id: NamespaceId, store: &S) -> Result<FilterExpr>
where
    S: VisibilityStore + ?Sized,
{
    let input = strip_enclosing_parentheses(input.trim());
    if let Some((lhs, rhs)) = split_top_level(input, " AND ") {
        return Ok(FilterExpr::And(
            Box::new(compile_expr(lhs, namespace_id, store).await?),
            Box::new(compile_expr(rhs, namespace_id, store).await?),
        ));
    }
    if let Some((lhs, rhs)) = split_top_level(input, " OR ") {
        return Ok(FilterExpr::Or(
            Box::new(compile_expr(lhs, namespace_id, store).await?),
            Box::new(compile_expr(rhs, namespace_id, store).await?),
        ));
    }
    if let Some((field, prefix)) = parse_not_starts_with(input) {
        let field = resolve_field(field, namespace_id, store).await?;
        ensure_starts_with_field(&field)?;
        return Ok(FilterExpr::Not(Box::new(FilterExpr::StartsWith {
            field,
            prefix,
        })));
    }
    if let Some(field) = parse_is_null(input) {
        return Ok(FilterExpr::IsNull {
            field: resolve_field(field, namespace_id, store).await?,
        });
    }
    if let Some((field, low, high)) = parse_between(input) {
        let field = resolve_field(field, namespace_id, store).await?;
        let low = normalize_temporal_value(&field, parse_value(&low))?;
        let high = normalize_temporal_value(&field, parse_value(&high))?;
        ensure_value_type(&field, &low)?;
        ensure_value_type(&field, &high)?;
        return Ok(FilterExpr::Between { field, low, high });
    }
    if let Some((field, values)) = parse_in(input) {
        let field = resolve_field(field, namespace_id, store).await?;
        let values: Vec<_> = values
            .into_iter()
            .map(|v| normalize_temporal_value(&field, parse_value(&v)))
            .collect::<Result<_>>()?;
        for value in &values {
            ensure_value_type(&field, value)?;
        }
        return Ok(FilterExpr::In { field, values });
    }
    if let Some((field, prefix)) = parse_starts_with(input) {
        let field = resolve_field(field, namespace_id, store).await?;
        ensure_starts_with_field(&field)?;
        return Ok(FilterExpr::StartsWith { field, prefix });
    }
    for (needle, op) in [
        ("!=", CompareOp::Ne),
        (">=", CompareOp::Ge),
        ("<=", CompareOp::Le),
        ("=", CompareOp::Eq),
        (">", CompareOp::Gt),
        ("<", CompareOp::Lt),
    ] {
        if let Some((field, value)) = input.split_once(needle) {
            let field = resolve_field(field.trim(), namespace_id, store).await?;
            // `TemporalNamespaceDivision`/`archetype` compiles to the archetype id;
            // the value is the division name, not a typed SA value.
            if matches!(field, FieldRef::System(SystemField::Archetype)) {
                let value = FilterValue::Int(archetype_division_to_id(value.trim()));
                return Ok(FilterExpr::Compare { field, op, value });
            }
            let value = normalize_temporal_value(&field, parse_value(value.trim()))?;
            ensure_value_type(&field, &value)?;
            return Ok(FilterExpr::Compare { field, op, value });
        }
    }
    Err(anyhow!("unsupported filter expression: {input}"))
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

async fn resolve_field<S: VisibilityStore + ?Sized>(
    field: &str,
    namespace_id: NamespaceId,
    store: &S,
) -> Result<FieldRef> {
    let trimmed = field.trim();
    let system = match trimmed {
        // `TemporalNamespaceDivision` is Temporal's division SA; tokeira resolves it
        // (and the reserved `archetype` name) to the first-class `archetype_id`
        // column rather than a generic string SA (Req 13.2;
        // reference/DECISION-temporal-namespace-division.md). Resolving it here is
        // archetype-neutral — a field name → a column, no archetype-value knowledge.
        "TemporalNamespaceDivision" | "archetype" => Some(SystemField::Archetype),
        "WorkflowId" => Some(SystemField::WorkflowId),
        // `ActivityId` is the standalone-activity business-id alias
        // (`chasm.WithBusinessIDAlias("ActivityId")`, `chasm/lib/activity/library.go:66
        // @ v1.31.0`). The business id is stored in the generic business-id column
        // (`workflow_id`/`business_id`) for every archetype, so resolving the alias to
        // `WorkflowId` here is the same field-name → column mapping the comment above
        // describes — it scopes correctly because the activity count/list paths AND the
        // query are archetype-scoped to the activity archetype.
        "ActivityId" => Some(SystemField::WorkflowId),
        "RunId" => Some(SystemField::RunId),
        "WorkflowType" => Some(SystemField::WorkflowType),
        // `ActivityType` is the standalone-activity type keyword SA
        // (`TypeSearchAttribute = NewSearchAttributeKeyword("ActivityType", …)`,
        // `chasm/lib/activity/activity.go:39 @ v1.31.0`). tokeira's activity
        // visibility snapshot stores the activity type in the generic
        // `execution_type`/`workflow_type` column (design.md "Record shape"), so the
        // alias resolves there — the same field-name → column mapping `ActivityId`
        // uses for the business id. Archetype-scoping of the count/list path keeps it
        // matching only activities.
        "ActivityType" => Some(SystemField::WorkflowType),
        "TaskQueue" => Some(SystemField::TaskQueue),
        "ExecutionStatus" => Some(SystemField::ExecutionStatus),
        "StartTime" => Some(SystemField::StartTime),
        "ExecutionTime" => Some(SystemField::ExecutionTime),
        "CloseTime" => Some(SystemField::CloseTime),
        "HistoryLength" => Some(SystemField::HistoryLength),
        "ExecutionDuration" => Some(SystemField::ExecutionDuration),
        "StateTransitionCount" => Some(SystemField::StateTransitionCount),
        "HistorySizeBytes" => Some(SystemField::HistorySizeBytes),
        "ParentWorkflowId" => Some(SystemField::ParentWorkflowId),
        "ParentRunId" => Some(SystemField::ParentRunId),
        "RootWorkflowId" => Some(SystemField::RootWorkflowId),
        "RootRunId" => Some(SystemField::RootRunId),
        _ => None,
    };
    if let Some(system) = system {
        return Ok(FieldRef::System(system));
    }
    if let Some(attr) = store
        .resolve_attr(namespace_id, trimmed)
        .await
        .map_err(AttributeLookupError)?
    {
        return Ok(FieldRef::Custom {
            name: trimmed.to_string(),
            attr_id: attr.attr_id,
            attr_type: attr.attr_type,
        });
    }

    // v1.31.0 resolves a registered custom alias before trying the reserved-prefix
    // fallback. Thus a user-defined `WorkflowVersioningBehavior` remains distinct from
    // `TemporalWorkflowVersioningBehavior`, while the unregistered short name aliases the
    // system attribute (`common/persistence/visibility/store/query/resolve.go @ v1.31.0`).
    let prefixed_or_stripped = trimmed
        .strip_prefix("Temporal")
        .map(str::to_owned)
        .unwrap_or_else(|| format!("Temporal{trimmed}"));
    if let Some(attr) = store
        .resolve_attr(namespace_id, &prefixed_or_stripped)
        .await
        .map_err(AttributeLookupError)?
    {
        return Ok(FieldRef::Custom {
            name: prefixed_or_stripped,
            attr_id: attr.attr_id,
            attr_type: attr.attr_type,
        });
    }
    Err(anyhow!("unknown search attribute: {trimmed}"))
}

fn quoted_text(input: &str) -> Option<&str> {
    let quote = input.chars().next().filter(|ch| matches!(ch, '\'' | '"'))?;
    input.strip_prefix(quote)?.strip_suffix(quote)
}

fn parse_value(input: &str) -> FilterValue {
    let trimmed = input.trim();
    // Quoting determines the literal type, even for text like "nan" or "true"
    // (common/sqlquery/query.go, ParseValue @ v1.31.0). Datetime conversion
    // belongs to the resolved field, so timestamp-shaped workflow IDs stay text.
    if let Some(text) = quoted_text(trimmed) {
        return FilterValue::String(text.to_string());
    }
    if trimmed.eq_ignore_ascii_case("true") {
        return FilterValue::Bool(true);
    }
    if trimmed.eq_ignore_ascii_case("false") {
        return FilterValue::Bool(false);
    }
    // ExecutionStatus is no longer a distinct value type: it is queried as a
    // generic keyword string compared against the `status_keyword` column, so a
    // status name like "Running" parses as a plain string below (Requirement 10.5).
    if let Ok(value) = trimmed.parse::<i64>() {
        return FilterValue::Int(value);
    }
    if let Ok(value) = trimmed.parse::<f64>() {
        return FilterValue::Float(value);
    }
    FilterValue::String(trimmed.to_string())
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

fn parse_between(input: &str) -> Option<(&str, String, String)> {
    let (field, rest) = input.split_once(" BETWEEN ")?;
    let (low, high) = rest.split_once(" AND ")?;
    Some((
        field.trim(),
        low.trim().to_string(),
        high.trim().to_string(),
    ))
}

fn parse_in(input: &str) -> Option<(&str, Vec<String>)> {
    let (field, rest) = input.split_once(" IN ")?;
    let body = rest.trim();
    let body = body.strip_prefix('(')?.strip_suffix(')')?;
    let values = body.split(',').map(|s| s.trim().to_string()).collect();
    Some((field.trim(), values))
}

fn parse_starts_with(input: &str) -> Option<(&str, String)> {
    let (field, rest) = input.split_once(" STARTS_WITH ")?;
    Some((
        field.trim(),
        rest.trim().trim_matches('"').trim_matches('\'').to_string(),
    ))
}

fn parse_not_starts_with(input: &str) -> Option<(&str, String)> {
    let (field, rest) = split_once_ascii_case(input, " NOT STARTS_WITH ")?;
    Some((
        field.trim(),
        rest.trim().trim_matches('"').trim_matches('\'').to_string(),
    ))
}

fn parse_is_null(input: &str) -> Option<&str> {
    let (field, tail) = split_once_ascii_case(input, " IS NULL")?;
    tail.trim().is_empty().then_some(field.trim())
}

fn split_once_ascii_case<'a>(input: &'a str, needle: &str) -> Option<(&'a str, &'a str)> {
    input
        .as_bytes()
        .windows(needle.len())
        .position(|window| window.eq_ignore_ascii_case(needle.as_bytes()))
        .map(|index| (&input[..index], &input[index + needle.len()..]))
}

fn normalize_temporal_value(field: &FieldRef, value: FilterValue) -> Result<FilterValue> {
    if !matches!(
        field,
        FieldRef::System(
            SystemField::StartTime | SystemField::ExecutionTime | SystemField::CloseTime
        ) | FieldRef::Custom {
            attr_type: SearchAttrType::Datetime,
            ..
        }
    ) {
        return Ok(value);
    }
    // Both system and custom datetime fields accept RFC3339 text or integer
    // nanoseconds, including IN and BETWEEN operands (validateValueType in
    // common/persistence/visibility/store/query/converter.go @ v1.31.0).
    match value {
        FilterValue::Int(nanos) => OffsetDateTime::from_unix_timestamp_nanos(i128::from(nanos))
            .map(FilterValue::Datetime)
            .map_err(|error| anyhow!("invalid nanosecond visibility timestamp: {error}")),
        FilterValue::String(text) => {
            OffsetDateTime::parse(&text, &time::format_description::well_known::Rfc3339)
                .map(FilterValue::Datetime)
                .map_err(|error| anyhow!("invalid visibility timestamp: {error}"))
        }
        other => Ok(other),
    }
}

pub fn expected_type_for_field(field: &FieldRef) -> Option<SearchAttrType> {
    match field {
        FieldRef::Custom { attr_type, .. } => Some(*attr_type),
        _ => None,
    }
}

fn ensure_value_type(field: &FieldRef, value: &FilterValue) -> Result<()> {
    let matches = match field {
        FieldRef::System(SystemField::WorkflowId)
        | FieldRef::System(SystemField::RunId)
        | FieldRef::System(SystemField::WorkflowType)
        | FieldRef::System(SystemField::TaskQueue)
        | FieldRef::System(SystemField::ExecutionStatus)
        | FieldRef::System(SystemField::ParentWorkflowId)
        | FieldRef::System(SystemField::ParentRunId)
        | FieldRef::System(SystemField::RootWorkflowId)
        | FieldRef::System(SystemField::RootRunId) => {
            matches!(value, FilterValue::String(_))
        }
        FieldRef::System(SystemField::StartTime)
        | FieldRef::System(SystemField::ExecutionTime)
        | FieldRef::System(SystemField::CloseTime) => {
            matches!(value, FilterValue::Datetime(_))
        }
        FieldRef::System(SystemField::HistoryLength)
        | FieldRef::System(SystemField::ExecutionDuration)
        | FieldRef::System(SystemField::StateTransitionCount)
        | FieldRef::System(SystemField::HistorySizeBytes)
        // Archetype compiles to the integer archetype id (the division value is
        // mapped to it in `compile_expr`).
        | FieldRef::System(SystemField::Archetype) => {
            matches!(value, FilterValue::Int(_))
        }
        FieldRef::Custom { attr_type, .. } => match attr_type {
            SearchAttrType::Keyword | SearchAttrType::KeywordList | SearchAttrType::Text => {
                matches!(value, FilterValue::String(_))
            }
            SearchAttrType::Int => matches!(value, FilterValue::Int(_)),
            SearchAttrType::Bool => matches!(value, FilterValue::Bool(_)),
            SearchAttrType::Double => matches!(value, FilterValue::Float(_)),
            SearchAttrType::Datetime => matches!(value, FilterValue::Datetime(_)),
        },
    };

    if matches {
        Ok(())
    } else {
        Err(anyhow!("type mismatch for filter field"))
    }
}

fn ensure_starts_with_field(field: &FieldRef) -> Result<()> {
    match field {
        FieldRef::System(SystemField::WorkflowId)
        | FieldRef::System(SystemField::RunId)
        | FieldRef::System(SystemField::WorkflowType)
        | FieldRef::System(SystemField::TaskQueue)
        | FieldRef::System(SystemField::ParentWorkflowId)
        | FieldRef::System(SystemField::ParentRunId)
        | FieldRef::System(SystemField::RootWorkflowId)
        | FieldRef::System(SystemField::RootRunId)
        | FieldRef::Custom {
            attr_type: SearchAttrType::Keyword | SearchAttrType::KeywordList | SearchAttrType::Text,
            ..
        } => Ok(()),
        _ => Err(anyhow!("type mismatch for filter field")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::InMemoryVisibilityStore;
    use proptest::prelude::*;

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
            next_action_time: None,
            running_workflow_count: 0,
            buffered_starts_count: 0,
        };
        assert!(filter.matches(&target(false)));
        assert!(!filter.matches(&target(true)));
    }

    #[test]
    fn schedule_filter_reads_live_schedule_attributes_and_refuses_unknown_operators() {
        let attributes = SearchAttributes::default();
        let next = OffsetDateTime::from_unix_timestamp(1_000).expect("valid timestamp");
        let target = ScheduleFilterTarget {
            schedule_id: "nightly-report",
            paused: false,
            search_attributes: &attributes,
            next_action_time: Some(next),
            running_workflow_count: 2,
            buffered_starts_count: 0,
        };
        for (query, expected) in [
            ("ScheduleId STARTS_WITH 'nightly'", true),
            ("ScheduleId not starts_with 'nightly'", false),
            ("ScheduleId NOT IN ('a', 'nightly-report')", false),
            ("ScheduleId != 'other'", true),
            ("`ScheduleId` IS NOT NULL", true),
            ("ScheduleId IS NULL", false),
            ("ScheduleRunningWorkflowCount BETWEEN 1 AND 2", true),
            ("ScheduleRunningWorkflowCount > 2", false),
            ("ScheduleBufferedStartsCount <= 0", true),
            ("ScheduleNextActionTime = '1970-01-01T00:16:40Z'", true),
            ("ScheduleNextActionTime >= 1000000000001", false),
            ("ScheduleNextActionTime IS NULL", false),
        ] {
            let filter = compile_schedule_filter(query).expect(query);
            assert_eq!(filter.matches(&target), expected, "{query}");
            assert_eq!(
                filter.references_next_action_time(),
                query.starts_with("ScheduleNextActionTime"),
                "{query}"
            );
        }
        for query in [
            "ScheduleId LIKE 'nightly%'",
            "ScheduleId IN ()",
            "ScheduleId STARTS_WITH nightly",
            "ScheduleRunningWorkflowCount STARTS_WITH '1'",
            "ScheduleRunningWorkflowCount = 'two'",
            "ScheduleNextActionTime > 'tomorrow'",
            "ScheduleId IS NULL OR",
            "= 'x'",
        ] {
            assert!(compile_schedule_filter(query).is_err(), "{query}");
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
                                next_action_time: None,
                                running_workflow_count: 0,
                                buffered_starts_count: 0,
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
        assert!(error.to_string().contains("unknown search attribute"));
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
        assert!(error.to_string().contains("type mismatch"));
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
        let compiled = compile_filter(Some("ActivityId = \"act-1\""), namespace_id, &store)
            .await
            .unwrap();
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
        let compiled = compile_filter(
            Some("ActivityType = \"PaymentActivity\""),
            namespace_id,
            &store,
        )
        .await
        .unwrap();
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
