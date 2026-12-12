# Design Document: v132 Visibility Query Converter

## Overview

Tokeira replaces its substring-splitting visibility filter with a small SQL-subset
parser whose accepted language, field resolution, value typing and refusal texts follow
Temporal `1.32.0`'s default (unified) query converter
(`common/persistence/visibility/store/query/converter.go @ v1.32.0`). The parser
produces the `FilterExpr` tree and `GroupByField` the projection already evaluates, so
the DSQL and in-memory stores keep their evaluation code. `GROUP BY` moves from the
edge into the same parser. `TemporalNamespaceDivision` becomes, on the public workflow
endpoints, the stored attribute a start request sets, with the default
`TemporalNamespaceDivision IS NULL` condition `1.32.0` adds.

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
  `crates/tokeira-edge/src/grpc/translate.rs:3972-4135`; their output strings now pass
  through this parser.
- `v132-lifecycle-fidelity` owns `compile_schedule_filter`
  (`crates/tokeira-projection/src/filter.rs:178`). This design does not touch it.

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

| `1.32.0` mechanism | Tokeira mechanism | Same observable answer because |
|---|---|---|
| `sqlparser.Parse("select * from table1 where …")` over a MySQL grammar, then a generic converter over a store-specific expression builder (`converter.go:238-256`). | One recursive-descent parser for the subset the converter accepts, producing `FilterExpr` directly. | The converter refuses every SQL form outside the subset with a fixed text (`converter.go:326-354`); the parser refuses the same forms with the same texts. Only the text after `malformed SQL query: ` for unparsable input differs (see "Differences that remain"). |
| Store columns per search attribute in `executions_visibility`; a missing value is SQL `NULL`. | One attribute-value table per type joined by `attr_id` (`projection-visibility`); a missing value is the absence of a row. | Today absence acts as `NULL` only for a single positive comparison and scalar `!=`; both stores negate a two-valued match for `NOT` and `NOT STARTS_WITH`, and treat `KeywordList`/`Text` `!=` as "no matching value", so they return runs with no value (requirements, "Current Tokeira behaviour"). This design moves both stores to SQL's three-valued logic (Property 8). |
| The division is a stored Keyword column; CHASM executions store their archetype id there and every query not naming the field filters `IS NULL` or `= <archetype id>` (`converter.go:196-232`). | Every row carries a first-class `archetype_id`, and each endpoint forces its archetype (`crates/tokeira-projection/src/query_service.rs:59,89,150,179`). The division column exists only as the predefined attribute a start request may set. | On the workflow endpoints the converter adds `TemporalNamespaceDivision IS NULL` exactly as `1.32.0` does. On the activity endpoints the division compares against the archetype id, the value `1.32.0` would have stored. The forced scope is narrower than `1.32.0`'s, never wider (see "Differences that remain"). |
| `GROUP BY` is part of the converted query; the SQL list statement ignores it (`postgresql/query_converter.go:127-181`). | Same: the parser returns the group field; list ignores it, count uses it. | Direct match. |

History is authority (`AGENTS.md` §3): nothing here writes; the converter reads
projection rows that are derived from committed transitions. The kernel is untouched
(`AGENTS.md` §2). Storage: no migration and no schema change; the design reads the
predefined `TemporalNamespaceDivision` attribute rows the projection already writes for
start-time search attributes (`crates/tokeira-projection/src/system_attrs.rs:162-165`
registers it as a predefined `Keyword`). Task 1.1 verifies those rows exist; if a start's
division is not stored today, the work stops and is reported, because storing it would
be a storage change outside this spec.

### Flow

```mermaid
flowchart LR
  E[edge translate.rs<br/>query string as received] --> Q[query_service.rs<br/>list / count / activities]
  Q --> P[query_parser.rs<br/>tokens → syntax tree<br/>refusal texts]
  P --> R[filter.rs<br/>resolve fields per QuerySurface<br/>type values · division rule]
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

### 2. Compiler — `crates/tokeira-projection/src/filter.rs`

`compile_filter` becomes:

```rust
pub async fn compile_query<S: VisibilityStore + ?Sized>(
    input: Option<&str>,
    namespace_id: NamespaceId,
    store: &S,
    surface: QuerySurface,
) -> Result<CompiledQuery, CompileError>;

pub enum QuerySurface { Workflow, Activity(ArchetypeId), Component }

pub struct CompiledQuery { pub filter: CompiledFilter, pub group_by: Option<GroupByField> }
```

`QuerySurface` and `CompiledQuery` are the only new named types on the interface.
`CompileError` is the existing split between `InvalidVisibilityQuery` (a refusal) and
`AttributeLookupError` (the registry was unreachable, surfaced as `UNAVAILABLE`, never as
a refusal; `filter.rs:21-24`).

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
   (`ActivityId` → business id, `ActivityType` → type column) from the archetype's
   registered visibility mapper rather than the global `match` at `filter.rs:373,384`;
   the system and predefined names; `ScheduleId`/`TemporalScheduleId` → `WorkflowId`;
   the `Temporal` prefix toggled. The `archetype` name and the
   `TemporalNamespaceDivision` → archetype-column mapping (`filter.rs:340-350,364`)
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

- `list_workflows`, `count_workflows`, `list_activities`, `count_activities` call
  `compile_query` with their surface and take `group_by` from the result;
  `parse_group_by` (`query_service.rs:249-287`) is deleted.
- List and Scan ignore `group_by` after it validated (requirements Requirement 6.8).
- The default division condition has a DSQL cost. It compiles to
  `NOT EXISTS (SELECT 1 FROM execution_visibility_attr_cell idx WHERE <same run and
  version> AND idx.attr_id = <division>)` (`compile_is_null`,
  `crates/tokeira-projection/src/dsql_store.rs:1464-1477`), one primary-key probe per
  candidate run unless the planner turns it into an anti-join over the division's few
  cells (`idx_execution_visibility_attr_cell_lookup` leads with `namespace_id, attr_id`,
  `crates/tokeira-storage/migrations/V089__idx_execution_visibility_attr_cell_lookup.sql`).
  It also makes every workflow-surface filter non-empty, so the unfiltered
  `GROUP BY ExecutionStatus` rollup arm (`query_service.rs:94-102`) no longer matches
  and that count would fall back to a scan of every run in the namespace.
- The compiler derives the division's attribute id rather than reading the
  registry. DSQL attribute ids are a hash of the namespace and the name
  (`deterministic_attr_id`, `crates/tokeira-projection/src/dsql_store.rs`), and
  `register_attr` has written no other id since the store's first version. A
  namespace that never registered the division has no cell with that id, so the
  condition excludes nothing. A registry read would add a round trip to every
  workflow-surface list and count.
- The workflow surface keeps that rollup answer without a storage change: the rollup
  count for each status minus a grouped count of the runs that have a division, read
  through the division attribute's lookup index. The difference counts exactly the
  runs the rollup counts that have no division.
  Making the rollup itself skip divided runs would change what the rollup stores and is
  out of scope.
  Measured on DSQL with 8,000 runs of three attributes each, the condition adds
  about 6% to the list statement and 12% to the count statement, and the status
  count pays one index probe per run that has a division. Tokeira never sets a
  division itself, so only runs started with a caller-set division pay it. The
  full rule stands.
- The `WorkflowType` and `TaskQueue` rollup arms (`query_service.rs:103-120,189-198`)
  become unreachable from the public endpoints, because the converter refuses those
  `GROUP BY` fields.
- `InvalidVisibilityQuery`'s `Display` becomes `invalid query: {0}`, so the edge's
  existing `BadRequest` mapping (`crates/tokeira-edge/src/errors.rs:598-602`) emits the
  full refusal unchanged.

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
  unchanged; `split_count_group_by` (`translate.rs:4149-4180`) is deleted, and the
  `group_by` field leaves `CountWorkflowExecutionsRequest` and
  `CountActivityExecutionsRequest` in `crates/tokeira-projection/src/visibility_api.rs`.
- `count_response_to_proto` (`translate.rs:4992-5009`) already encodes each group value
  as a Keyword payload; unchanged.
- The edge stays a thin translator (`crates/tokeira-edge/AGENTS.md`): it parses no query.

### 6. Component query — `crates/tokeira-projection/src/component_query.rs`

Calls `compile_query(…, QuerySurface::Component)`, ignores `group_by`, and
keeps mapping a refusal to `ComponentQueryError::InvalidQuery`. Its message gains the
`invalid query: ` prefix; that surface is Tokeira's own, and its tests assert the
variant, not the text (`component_query/tests.rs:182`).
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

Focused replays on the conformance branch at the baseline engine (`FINDINGS-v1.32.0.md`):

| Leaf | Tokeira today | `1.32.0` |
|---|---|---|
| `TestCountGroupByWorkflow` | `GROUP BY WorkflowType` → `INVALID_ARGUMENT` `'GROUP BY' clause is only supported for ExecutionStatus` (`translate.rs:4170-4174`); the corpus looks for `'group by' clause is not supported for`. | `invalid query: operation is not supported: 'GROUP BY' clause is not supported for search attribute WorkflowType`. |
| `TestCountGroupByNamespaceDivision` | `GROUP BY TemporalNamespaceDivision` refused by the same edge check. | Accepted; `count = 10`, groups `""` → 6, `es-functional-division` → 4. |

Both entrypoints (`TestAdvancedVisibilitySuite`, `…Legacy`) fail the same two leaves.

## Differences that remain

1. **Malformed-query detail.** After `invalid query: malformed SQL query: `, `1.32.0`
   prints `sqlparser`'s yacc message. Tokeira prints the same
   `syntax error at position <n> near '<token>'` shape, but for some inputs the
   position or token can differ, because the parsers differ. No corpus test reads that
   detail.
   Some forms `sqlparser` reads and the converter then refuses are refused here as
   malformed, so the refusal text differs while both refuse: bind variables
   (`A = ?`, `A = :x`), hex and bit literals (`A = 0x1F`, `A = x'1F'`, `A = b'01'`),
   the `!` prefix (`A = !1`), a bare exponent (`A = 1e`), and a reserved word used as
   a function name (`current_date = 1`).
2. **Archetype scope.** A `1.32.0` workflow query that names a CHASM archetype's
   division (for example `TemporalNamespaceDivision = '<scheduler archetype id>'`) lists
   that archetype's executions through `ListWorkflowExecutions`, and an activity query
   that names a division drops the activity filter. Tokeira keeps each endpoint's
   archetype forced, so such queries return no executions of another archetype.
3. **Text match.** `1.32.0`'s PostgreSQL store matches a `Text` value against any of
   the query's tokens (`strings.Join(tokens, " | ")`,
   `common/persistence/sql/sqlplugin/postgresql/query_converter.go:112 @ v1.32.0`).
   Tokeira's DSQL store matches only a literal of one token, and its in-memory store
   needs every token of the literal. For example, `Notes = 'hello world'` returns a run
   whose `Notes` is `"hello there"` in `1.32.0` and returns nothing in Tokeira. This
   is stored match behaviour, outside this spec.
4. **Archetype ids.** On the activity endpoints the division compares against Tokeira's
   archetype id. Where Tokeira's id for an archetype is not the number `1.32.0`
   computes, a query naming `1.32.0`'s number matches nothing.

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
