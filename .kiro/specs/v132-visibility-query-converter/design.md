# Design Document: v132 Visibility Query Converter

## Overview

Tokeira parses the whole visibility query in the projection. The converter
returns a filter and an optional grouping field. For example, a workflow count
with `GROUP BY TemporalNamespaceDivision` includes all divisions. Without a
reference to that field the filter includes `TemporalNamespaceDivision IS NULL`,
as in Temporal's default converter
(`common/persistence/visibility/store/query/converter.go:196-232,292-303,507-509 @ v1.32.0`).

The change is a read-path change in `crates/tokeira-projection` with a thin edge
follow-through. It adds no crate, no dependency, no configuration option, no kernel
code, no history event and no storage migration.

## Dependencies and Non-Goals

### Owning relationships

- `projection-visibility` owns the index, the attribute registry, and how a stored value
  matches a typed comparison. This design feeds it the same `FilterExpr` nodes.
- `chasm-extension-visibility` owns the embedder `ComponentQuery`; it keeps its
  `archetype` and division reading (requirements, Requirement 9).
- `api-conformance-visibility-legacy` owns the legacy open/closed/scan translations in
  `crates/tokeira-edge/src/grpc/translate.rs`. Their output strings pass through
  this parser.
- `v132-lifecycle-fidelity` owns `compile_schedule_filter`
  (`crates/tokeira-projection/src/filter.rs:378`). It parses schedule filters separately.

### Non-goals

- The former converter `1.32.0` keeps behind `system.visibilityEnableUnifiedQueryConverter
  = false`. The switch is a pinned constant (requirements, Requirement 10).
- Elasticsearch-only behaviour, chiefly `ORDER BY` support. Tokeira answers as the SQL
  store, which the conformance harness runs.
- Stored match semantics of `Text` (token matching) and `KeywordList` (membership).
- Divisions written by Temporal's own system workflows (scheduler, worker-deployment
  workflows). Tokeira does not run those as workflows, so nothing of Tokeira's writes a
  division; only a caller's start request can.

## Architecture

### Departures from Temporal's mechanism

| `1.32.0` mechanism | Tokeira mechanism | Effect on the query |
|---|---|---|
| Temporal parses MySQL syntax before converting expressions (`common/persistence/visibility/store/query/converter.go:238-254,326-354 @ v1.32.0`). | One recursive-descent parser builds the expression tree used by the converter. | Both stores use the same grammar and field validation. |
| A missing search attribute is SQL `NULL` in `executions_visibility`. | A missing attribute has no cell for the current run version. | Both stores preserve SQL's three-valued logic. For example, `NOT (CustomKeywordField = 'x')` excludes a run with no value for the field. |
| Temporal supplies a default division only when the query omits it (`common/persistence/visibility/store/query/converter.go:201-232,507-509 @ v1.32.0`). | Tokeira applies the endpoint's archetype after conversion in `query_service.rs`. | A division predicate can narrow the result. It cannot make an activity appear in a workflow response or a workflow in an activity response. |
| `GROUP BY` is part of the converted query; the SQL list statement ignores it (`postgresql/query_converter.go:127-181`). | Same: the parser returns the group field; list ignores it, count uses it. | Direct match. |

**Endpoint scope.** Naming a division in Temporal suppresses the default
archetype predicate. Tokeira always restricts the query to the endpoint's
archetype because the response and field aliases are specific to that kind
of execution. For example, an activity query naming a scheduler division
returns no schedulers. This restriction applies to lists and counts.

History is authority (`AGENTS.md` §3): nothing here writes; the converter reads
projection rows that are derived from committed transitions. The kernel is untouched
(`AGENTS.md` §2). Storage: no migration and no schema change; the design reads the
predefined `TemporalNamespaceDivision` attribute rows the projection already writes for
start-time search attributes. The test `a_start_requests_division_is_stored_and_queryable`
in `crates/tokeira-projection/src/filter/query/tests.rs` checks the predefined
`Keyword` and the results of equality and `IS NULL` queries.

### Flow

```mermaid
flowchart LR
  E[edge translate.rs<br/>query string as received] --> Q[query_service.rs<br/>list / count / activities]
  Q --> P[query_parser.rs<br/>tokens → syntax tree<br/>refusal texts]
  P --> R[filter/query.rs<br/>resolve fields per QuerySurface<br/>type values · division rule]
  R --> C[CompiledQuery<br/>CompiledFilter + GroupByField]
  C --> S[(VisibilityStore<br/>DSQL / memory)]
  CQ[component_query.rs] --> P
```

## Components and Interfaces

### 1. Parser — `crates/tokeira-projection/src/query_parser.rs` (new module)

A synchronous, allocation-light tokenizer and recursive-descent parser. It owns syntax
only: no registry, no types.

- Tokens: identifiers (bare or backquoted), single- or double-quoted strings with `\`
  escapes and doubled quotes, integers, decimals, the operators `= != <> < > <= >=`,
  `<=>`, `(`, `)`, `,`, `+`, `-`, and keywords matched case-insensitively (`AND OR NOT
  IN BETWEEN IS NULL TRUE FALSE STARTS_WITH LIKE REGEXP GROUP ORDER BY ASC DESC
  LIMIT`). `LIKE`, `REGEXP` and `<=>` parse only so the compiler can refuse them with
  the operator text (requirements, Requirement 2.3).
- Grammar, lowest precedence first: `OR`, `AND`, `NOT`, predicate. A predicate is a
  parenthesised expression or `operand op value` with the forms of requirements
  Requirement 2.3. A function call (`name(`) parses as a function expression so the
  converter can refuse it with its own text.
- Output: a private syntax tree with field names as written, literals tagged
  string/int/float/bool, signed literals kept as a sign over a literal, and the
  `GROUP BY`, `ORDER BY` and `LIMIT` clauses.
- Failure: `ParseError(String)` carrying the text after `invalid query: `. Unparsable
  input yields `malformed SQL query: syntax error at position <n> near '<token>'`, the
  shape `sqlparser` prints (`Tokenizer.Error`, `github.com/temporalio/sqlparser@v0.1.0`
  `token.go:434-441`). `<n>` counts from the start of the statement `1.32.0` actually
  parses, `select * from table1 where ` followed by the query (`converter.go:245-249 @
  v1.32.0`), so it is the query offset plus that prefix's length.
- Nesting: parentheses nest at most 199 deep. The 200th level is refused with
  `malformed SQL query: max nesting level reached at position <n> near '('`, the bound
  `sqlparser` itself applies (`incNesting`, `sql.go:22-28`, same module). That bound is
  also what keeps the recursive descent from exhausting the stack on hostile input, so
  no new limit is introduced.

The parser's private types (`Token`, the syntax-tree enum) are local to the module and
are not part of any interface.

### 2. Compiler — `crates/tokeira-projection/src/filter/query.rs`

The endpoint supplies the query surface.

```rust
pub async fn compile_query<S: VisibilityStore + ?Sized>(
    input: Option<&str>,
    namespace_id: NamespaceId,
    store: &S,
    surface: QuerySurface,
) -> Result<CompiledQuery>;

pub enum QuerySurface { Workflow, Activity(ArchetypeId), Component }

pub struct CompiledQuery { pub filter: CompiledFilter, pub group_by: Option<GroupByField> }
```

The public query service maps `QueryRefusal` to `InvalidVisibilityQuery` and
passes registry errors through unchanged (`query_service.rs:41-52`).

Steps, in the order requirements Requirement 1.5 fixes:

1. Parse. Refuse `LIMIT`.
2. Walk the `WHERE` tree left to right. For each comparison: resolve the field
   (step 4), read the value (step 5), then check the operator against the type table
   (requirements Requirement 4.1), in that order, because `convertComparisonExpr`
   reads the value before checking the operator (`converter.go:401-436 @ v1.32.0`).
3. Check `GROUP BY` count, resolve the field, check the allowlist. Resolve each
   `ORDER BY` field, refuse `Text`, then refuse `ORDER BY` itself.
4. Resolution follows `ResolveSearchAttributeAlias` (`resolve.go:13-85 @ v1.32.0`):
   registered custom name (when `is_banned_predefined_search_attribute` and the reserved
   names do not exclude it); on `QuerySurface::Activity`, the archetype's aliases
   (`ActivityId` → business id, `ActivityType` → type column) in `activity_alias`;
   the system and predefined names; `ScheduleId`/`TemporalScheduleId` → `WorkflowId`;
   the `Temporal` prefix toggled. The `archetype` name and the
   `TemporalNamespaceDivision` → archetype-column mapping in `resolve_field`
   apply only on `QuerySurface::Component`.
5. Values follow `validateValueType` (`converter.go:650-721 @ v1.32.0`) with the two
   field-specific readers: `ExecutionStatus` accepts the short name, the full enum name,
   or the number, and compiles to the short name the `status_keyword` column stores;
   `ExecutionDuration` accepts integer nanoseconds or a duration string and compiles to
   nanoseconds. The duration reader accepts Go's units (`ns us µs ms s m h`), Temporal's
   `d`, signed and fractional components, and `hh:mm:ss`
   (`common/primitives/timestamp/parse_duration.go @ v1.32.0`, called from
   `query/util.go:137-151`). `Int` and `Double` fields accept either number kind; an
   integer compared with a `Double` field compiles to `FilterValue::Float`, a double
   compared with an `Int` field keeps `FilterValue::Float` and the store compares
   numerically.
6. The division rule: the compiler records whether any resolved field (WHERE, GROUP
   BY or ORDER BY) is `TemporalNamespaceDivision`. On `QuerySurface::Workflow`, when it
   is not, it conjoins `IsNull { TemporalNamespaceDivision }` to the user expression
   (an absent expression becomes just that condition). On `QuerySurface::Activity`, a
   division comparison compiles to an `archetype_id` comparison against the decimal
   value (a non-decimal value matches nothing, `NO_ARCHETYPE_MATCH`); no default
   condition is added because the forced scope already selects the archetype.
7. The caller's forced archetype is set on `CompiledFilter.archetype` after
   compilation, as today; the parser cannot reach it.

### 3. Query service — `crates/tokeira-projection/src/query_service.rs`

- The workflow and activity endpoints call `compile_public_query` with their
  surface. Counts use the validated `group_by` field. List and Scan use only
  the filter.
- The default division condition has a DSQL cost. It compiles to
  `NOT EXISTS (SELECT 1 FROM execution_visibility_attr_cell idx WHERE <same run and
  version> AND idx.attr_id = <division>)` (`compile_is_null`,
  `crates/tokeira-projection/src/dsql_store.rs:1550-1563`), one primary-key probe per
  candidate run unless the planner turns it into an anti-join over the division's few
  cells (`idx_execution_visibility_attr_cell_lookup` leads with `namespace_id, attr_id`,
  `crates/tokeira-storage/migrations/V089__idx_execution_visibility_attr_cell_lookup.sql`).
  The default condition makes the filter non-empty even for
  `GROUP BY ExecutionStatus` alone. The query service passes that filter to
  the store so it can account for divided runs (`query_service.rs:71-93`).
- The compiler derives the division's attribute id rather than reading the
  registry. DSQL attribute ids are a hash of the namespace and the name
  (`deterministic_attr_id`, `crates/tokeira-projection/src/dsql_store.rs`), and
  `register_attr` has written no other id since the store's first version. A
  namespace that never registered the division has no cell with that id, so the
  condition excludes nothing. A registry read would add a round trip to every
  workflow-surface list and count.
- For each status, DSQL subtracts the count of runs with a division from the
  rollup total. The two counts share a snapshot because `default_status_sql`
  reads both in one statement (`dsql_store.rs:2174-2214`). Only cells for
  the current run version contribute to the subtraction.
  On DSQL with 8,000 runs and three keyword attributes per run, adding the
  condition costs 2–4% on a list and 9–12% on a count. The status count also
  subtracts runs with a division from each status total. Its extra cost grows
  from 21% with no divided runs to 73% with 80. The full rule stands.
- The converter rejects `GROUP BY WorkflowType` and `GROUP BY TaskQueue`
  before the store reads any counts.
- `InvalidVisibilityQuery` displays `invalid query: {0}`. The edge's `BadRequest`
  mapping (`crates/tokeira-edge/src/errors.rs:606-608`) preserves that text.

### 4. Grouped counts — `crates/tokeira-projection/src/dsql_store.rs`, `memory.rs`

- Grouping by `TemporalNamespaceDivision` (a predefined `Keyword` → `GroupByField::Custom`)
  groups the stored value, so a run with no division and a run whose division is `""`
  fall in different groups; the no-division group then prints as `""` (requirements
  Requirement 6.6). DSQL groups on the stored keyword without `COALESCE`; the in-memory
  store groups on the optional value.
- Group order: `ExecutionStatus` by status number, others by value in byte order, the
  no-division group last.
- `TemporalLowCardinalityKeyword*` fields are custom `Keyword` attributes and group like
  any other `Keyword`.

### 5. Edge — `crates/tokeira-edge/src/grpc/translate.rs`

- `count_request_to_edge` and `count_activity_request_to_edge` pass the query string
  intact, including any `GROUP BY` clause (`translate.rs:4236-4243,4261-4268`).
- `count_response_to_proto` (`translate.rs:5077-5094`) encodes each group value
  as a Keyword payload.
- The edge stays a thin translator (`crates/tokeira-edge/AGENTS.md`): it parses no query.

### 6. Component query — `crates/tokeira-projection/src/component_query.rs`

The component query calls `compile_query(…, QuerySurface::Component)` and
ignores `group_by`. Its tests check both the `ComponentQueryError::InvalidQuery`
variant and the message including `invalid query: ` (`component_query/tests.rs:180-191`).
`ExecutionStatus` on this surface is the archetype's own status keyword, so it is
read as a plain `Keyword` without the workflow-status reader, as the activity
archetype's status alias is (`chasm/lib/activity/activity.go:81 @ v1.32.0`).

## Data Models

No stored format changes. In-memory changes:

| Type | Change |
|---|---|
| `QuerySurface` (new) | Which endpoint family a query serves; selects alias set and division rule. |
| `CompiledQuery` (new) | `CompiledFilter` plus `Option<GroupByField>`. |
| `FilterValue` | Unchanged variants; `ExecutionStatus` values are always the short name string. |
| `CountWorkflowExecutionsRequest`, `CountActivityExecutionsRequest` | Lose `group_by`. |
| `InvalidVisibilityQuery` | Display gains the `invalid query: ` prefix. |

Page tokens are opaque to clients, but a client can hold one across an upgrade. A token
records the list order it was issued for. A store refuses a token that does not decode,
or that was issued for another order, with `INVALID_ARGUMENT` and a message saying the
listing must restart from its first page; a client's token never produces `INTERNAL`. An
earlier version cannot read a token this version issues, so a listing paged across the
upgrade restarts; the changelog says so.

## Replay signatures

| Leaf | `1.32.0` |
|---|---|
| `TestCountGroupByWorkflow` | `invalid query: operation is not supported: 'GROUP BY' clause is not supported for search attribute WorkflowType`. |
| `TestCountGroupByNamespaceDivision` | Accepted with `count = 10`, including 6 in `""` and 4 in `es-functional-division`. |

`TestAdvancedVisibilitySuite` and `TestAdvancedVisibilitySuiteLegacy` each pass
both leaves in the [advanced visibility checkpoint](../../../docs/readiness/conformance.md#advanced-visibility-checkpoint)
and all three [query converter runs](../../../docs/readiness/conformance.md#query-converter-after-the-merge-of-main).
Both use the same converter. The harness labels the legacy entrypoint's
`false` override `TOKEIRA_CONFIG_TEST_UNHONOURED`.

## Correctness Properties

Each property is a `proptest` in `crates/tokeira-projection`, tagged
`// Feature: v132-visibility-query-converter, Property N: <title>`. The reference
model for Properties 2–6 is a table written from the cited `1.32.0` lines, not from
the code under test.

### Property 1: The converter is total and refusals have one shape

*For any* string, including deeply nested parentheses, `compile_query` returns without
panicking, and every refusal's message starts with `invalid query: ` followed by one of
`malformed SQL query`, `operation is not supported`, `invalid expression`,
`invalid search attribute`.

**Validates: Requirements 1.2, 1.4, 2.4**

### Property 2: Operator acceptance matches the type table

*For any* registered field of any type and any operator, `field op value` (with a value
of the right type) is accepted exactly when the table in requirements Requirement 4.1
allows it, and a refusal has the exact text of requirements Requirement 4.2 or 4.3.

**Validates: Requirements 4.1–4.3**

### Property 3: Value typing matches `validateValueType`

*For any* field type and any literal (string, int, float, bool, signed number, unquoted
word), acceptance and the refusal text match the reference model built from
`converter.go:518-790 @ v1.32.0`, including `ExecutionStatus` names and numbers and
`ExecutionDuration` strings, and an accepted `Int`/`Double` cross-kind value matches the
same rows as its numeric equal.

**Validates: Requirements 5.1–5.10**

### Property 4: Resolution order

*For any* registry contents (custom names that shadow predefined names, `Temporal`
-prefixed and unprefixed pairs) and any surface, a field name resolves to the first
match in requirements Requirement 3.1's order, and an unmatched name is refused with
`invalid search attribute: <name>`; `archetype` resolves only on the component surface
and the activity aliases only on the activity surface.

**Validates: Requirements 3.1–3.5, 9.1**

### Property 5: The default division condition

*For any* set of workflow rows, each with or without a division value, and any
accepted workflow-surface query, the rows returned equal the reference filter applied
with `TemporalNamespaceDivision IS NULL` conjoined exactly when the query does not name
the field in WHERE, GROUP BY or ORDER BY; and no row of another archetype is ever
returned.

**Validates: Requirements 8.1–8.4, 1.3**

### Property 6: Grouped counts

*For any* rows and any accepted grouped count, the groups partition the matching rows:
their counts are positive, their stored values are distinct (no division and `""` are
different stored values that both print as `""`), their sum equals `count`, and the order
is the one in requirements Requirement 6.7. *For any* `GROUP BY` with more than one field or a field outside the allowlist, the
refusal text is exact.

**Validates: Requirements 6.1–6.7**

### Property 9: Pages cover the list once

*For any* rows and any page size, following next-page tokens from the first page of a
workflow or activity list returns every matching execution exactly once, in the
endpoint's list order (requirements Requirement 7.4 for workflows); a page carries a
token exactly when it holds page-size executions, and the call with the last token
returns an empty page and no token.

**Validates: Requirements 7.4, 7.5**

### Property 7: Refusal precedence

*For any* query that combines failures from several stages (parse, `LIMIT`, `WHERE`,
`GROUP BY` count, `GROUP BY` field, `ORDER BY` field, `ORDER BY`), the refusal is the
one of the earliest stage in requirements Requirement 1.5's order, and within `WHERE`
the leftmost failing comparison's.

**Validates: Requirements 1.5, 7.1–7.3**

### Property 8: Three-valued negation

*For any* rows with generated absent fields and any accepted expression `e` (nested
`NOT`, `AND`, `OR` over every comparison form), the rows each store returns are exactly
those for which a three-valued (true / false / unknown) reference evaluator, with a
comparison on an absent field unknown, yields true. In particular `NOT p` returns the
rows where `p` is false, never those where it is unknown, and `!=`, `NOT IN`,
`NOT BETWEEN` and `NOT STARTS_WITH` never return a row with no value for the field.

**Validates: Requirement 4.6**
