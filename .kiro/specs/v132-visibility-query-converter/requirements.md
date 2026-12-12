# Requirements Document: v132 Visibility Query Converter

## Introduction

This is a delta spec of the Temporal `1.32.0` campaign
(`.kiro/specs/temporal-v1.32-compatibility/`, Requirement 9.1). It owns how Tokeira
reads a visibility query: which queries it accepts, which it refuses and with what
text, how it types each value, how it resolves each field name, and what `GROUP BY`,
`ORDER BY` and the namespace division do.

Temporal `1.32.0` turns `system.visibilityEnableUnifiedQueryConverter` on by default
(`common/dynamicconfig/constants.go:96-101 @ v1.32.0`; the same key defaults to
`false` at `v1.31.0`). With the switch on, the SQL visibility store parses every
`ListWorkflowExecutions`, `CountWorkflowExecutions`, `ListChasmExecutions` and
`CountChasmExecutions` query with the unified converter
(`common/persistence/visibility/store/query/converter.go @ v1.32.0`) instead of the
store's own converter (`common/persistence/visibility/store/sql/query_converter_legacy.go
@ v1.32.0`); the switch is read at
`common/persistence/visibility/store/sql/visibility_store.go:196-247,545-553 @ v1.32.0`.
Tokeira answers every public visibility query as that default converter does.

The compatibility authority is Temporal server at tag `v1.32.0` in the reference fork
(`AGENTS.md` §8) and the API module `go.temporal.io/api@v1.63.5`. Behavioural claims
cite `path:line @ v1.32.0`. Corpus assertions cite `tests/<file>.go:line @ v1.32.0`.
Tokeira anchors cite the campaign branch `compat/temporal-1.32` at `2e28fe4d`.

Tokeira's visibility store is SQL-shaped (one DSQL index, `crates/tokeira-projection`),
and the conformance harness runs the corpus with SQL visibility: the two
Elasticsearch-only leaves of `TestAdvancedVisibilitySuite` skip themselves
(`tests/advanced_visibility_test.go:641-643 @ v1.32.0`; `docs/readiness/conformance.md`
row 4.24). Where the SQL and Elasticsearch stores answer differently, Tokeira answers as
the SQL store does. Two places show it: grouping by the division (Requirement 6.6) and
`ORDER BY` (Requirement 7).

Baseline evidence: `../temporal-v1.32-compatibility/reference/FINDINGS-v1.32.0.md`
("Visibility" paragraph and the per-suite table). This spec owns these suites:

| Suite | Baseline (pass / fail / skip / unknown) | Class | This spec |
|---|---|---|---|
| `TestAdvancedVisibilitySuite` (Tier 4.24) | 19 / 3 / 12 / 0 | regression | Requirements 6, 8 |
| `TestAdvancedVisibilitySuiteLegacy` | 19 / 3 / 12 / 0 | new-suite | Requirements 6, 8, 11 |
| `TestWorkflowVisibilityTestSuite` (Tier 4.23) | 2 / 0 / 0 / 0 | unchanged-clean | Requirement 12 |
| `TestWorkflowAliasSearchAttributeTestSuite` (Tier 4.26) | 3 / 0 / 0 / 0 | unchanged-clean | Requirements 3, 12 |

The three failures in each advanced-visibility entrypoint are the suite parent and
two leaves: `TestCountGroupByNamespaceDivision` and `TestCountGroupByWorkflow`
(`outcomes-v1.32.0.json`).

Other suites send visibility queries but their failures belong to other delta specs:
the batch `…/VisibilityQuery` leaves to `v132-batch-operations-and-workers` and
`v132-standalone-activities`, and `TestScheduleCountsVisibility` and
`TestScheduleNextActionTimeVisibility` to `v132-lifecycle-fidelity`. Those specs
consume the converter this spec defines.

### Sibling work this spec depends on or defers to

- `.kiro/specs/projection-visibility/` builds the visibility index, its attribute
  registry and the stored match semantics of each value type (Keyword equality,
  KeywordList membership, Text token match, null handling). This spec changes how a
  query is read, not how a stored value matches.
- `.kiro/specs/chasm-extension-visibility/` and
  `.kiro/specs/chasm-foundation/reference/DECISION-temporal-namespace-division.md`
  define the archetype scope each endpoint forces and the embedder component query.
  Requirement 8 replaces that note's reading of `TemporalNamespaceDivision` on the
  public workflow and activity endpoints, and with it criterion 2 of
  `.kiro/specs/chasm-foundation/requirements.md` Requirement 13 (the division "compiles
  to `archetype_id`" and is not resolved as a stored attribute) for those endpoints;
  the embedder component query keeps it (Requirement 9).
- `.kiro/specs/api-conformance-visibility-legacy/` owns `ListOpenWorkflowExecutions`,
  `ListClosedWorkflowExecutions` and `ScanWorkflowExecutions`. Their translated query
  strings go through this converter, so a closed-list status filter is written by its
  status name, as `1.32.0` writes it (`ExecutionStatus = 'Canceled'`,
  `service/frontend/workflow_handler.go:2697-2701 @ v1.32.0`).
- `.kiro/specs/bounded-visibility-apply/` owns how projection rows are written; this
  spec writes nothing.
- `v132-lifecycle-fidelity` owns the schedule list filter
  (`crates/tokeira-projection/src/filter.rs:178`, `compile_schedule_filter`), a
  separate parser, and the `ScheduleId` rewrite inside it
  (`service/worker/scheduler/schedule_id_query_rewriter.go @ v1.32.0`).
- `v132-standalone-activities` owns the activity endpoints' other behaviour; the
  query they accept is this spec's.

## Glossary

- **Unified_Converter**: Temporal's `query.QueryConverter`
  (`common/persistence/visibility/store/query/converter.go @ v1.32.0`) with the SQL
  store converter beneath it, the converter `1.32.0` selects by default.
- **Public_Query**: the `query` string of `ListWorkflowExecutions`,
  `CountWorkflowExecutions`, `ScanWorkflowExecutions`, `ListActivityExecutions`,
  `CountActivityExecutions`, and the query strings Tokeira builds from the legacy
  open/closed filters and from batch-operation visibility queries.
- **Workflow_Endpoint**: an RPC answering Public_Queries over workflow executions.
- **Activity_Endpoint**: an RPC answering Public_Queries over standalone activity
  executions (`ListActivityExecutions`, `CountActivityExecutions`).
- **Component_Query**: Tokeira's embedder query over CHASM components
  (`crates/tokeira-projection/src/component_query.rs`). It is not part of the Temporal
  wire and is not a Public_Query.
- **Query_Refusal**: gRPC `INVALID_ARGUMENT` whose message is `invalid query: ` followed
  by the converter's text (`ConverterError.ToInvalidArgument`,
  `common/persistence/visibility/store/query/errors.go:34-36 @ v1.32.0`). Message
  prefixes used below: `malformed SQL query`, `operation is not supported`,
  `invalid expression`, `invalid search attribute` (`errors.go:19-22 @ v1.32.0`).
- **Type_Name**: the short name of an `IndexedValueType` as the API prints it:
  `Text`, `Keyword`, `Int`, `Double`, `Bool`, `Datetime`, `KeywordList`
  (`enums/v1/common.pb.go:128-150`, `go.temporal.io/api@v1.63.5`).
- **Division_Field**: the predefined Keyword search attribute
  `TemporalNamespaceDivision` (`common/searchattribute/sadefs/constants.go:36,163 @
  v1.32.0`), which a start request may set.
- **Named_Division**: a Public_Query names the Division_Field when the field appears
  anywhere in its `WHERE`, `GROUP BY` or `ORDER BY` clause, under any accepted alias.

## Current Tokeira behaviour

The Public_Query path today:

- The edge splits `GROUP BY` off a count query with a substring search and accepts
  only `ExecutionStatus`, refusing everything else with texts that lack the
  `invalid query:` prefix (`crates/tokeira-edge/src/grpc/translate.rs:4149-4180`).
- The projection compiles the rest with a hand-written splitter over ` AND `, ` OR `,
  ` BETWEEN `, ` IN `, ` STARTS_WITH `, ` NOT STARTS_WITH `, ` IS NULL ` and the six
  comparison operators (`crates/tokeira-projection/src/filter.rs:255-331`). It has no
  general `NOT`, `NOT IN`, `NOT BETWEEN`, `IS NOT NULL`, `<>`, unary sign, backquoted
  name, `LIMIT` or `ORDER BY` handling, and an unquoted word becomes a string value
  (`filter.rs:442-466`).
- Value typing is exact-type only: an integer for a `Double` field, a number for
  `ExecutionStatus`, or a duration string for `ExecutionDuration` is refused, while an
  unknown status name is accepted (`filter.rs:662-705`). `STARTS_WITH` is accepted on
  `KeywordList` and `Text` (`filter.rs:707-723`).
- Refusal texts are Tokeira's own (`unknown search attribute: X`,
  `type mismatch for filter field`, `unsupported filter expression: …`), surfaced as
  `INVALID_ARGUMENT` without the `invalid query:` prefix
  (`crates/tokeira-projection/src/query_service.rs:25-30`,
  `crates/tokeira-edge/src/errors.rs:598-602`).
- `TemporalNamespaceDivision` and the name `archetype` resolve to the archetype-id
  column, and the activity names `ActivityId` and `ActivityType` resolve on every
  endpoint (`filter.rs:352-436`). A division set on a start request is stored but no
  query can reach it, and no default division filter exists.
- `ScheduleId` is not resolved on the Workflow_Endpoints.
- An absent value is not treated as SQL `NULL` everywhere. Both stores already exclude
  a run with no value from a scalar `!=` (`compile_scalar_custom_compare`,
  `crates/tokeira-projection/src/dsql_store.rs:1595-1614`; `compare`,
  `crates/tokeira-projection/src/memory.rs:811-814`). But both stores include it in
  `NOT STARTS_WITH` and in any other `NOT`, because they negate a two-valued match
  (`dsql_store.rs:1455`, `memory.rs:570`), and in `!=` on a `KeywordList` or `Text`
  field (`dsql_store.rs:1579-1587`, `memory.rs:601-607`).
  - Example: run `a` has no `CustomKeywordField`; `CustomKeywordField NOT STARTS_WITH
    'x'` returns `a` today, and `1.32.0` does not return it.

What already matches `1.32.0`: the custom-then-predefined resolution order with the
`Temporal` prefix fallback (`filter.rs:404-434`), RFC 3339 and integer-nanosecond
datetimes, quoted literals keeping their text, the endpoint-forced archetype scope,
`GROUP BY ExecutionStatus` results, and the stored match semantics.

## Requirements

### Requirement 1: One converter for every Public_Query

**User Story:** As a Temporal SDK or CLI user, I want each visibility query read the
way Temporal `1.32.0` reads it by default, so that a query that works against Temporal
works against Tokeira, and one that fails fails the same way.

#### Acceptance Criteria

1. THE Workflow_Endpoints and Activity_Endpoints SHALL parse every Public_Query with one
   converter that follows the Unified_Converter.
2. WHEN a Public_Query is refused, THE endpoint SHALL return a Query_Refusal whose text
   after `invalid query: ` is the Unified_Converter's text for that query, as given in
   Requirements 2–8.
   - Example: `CountWorkflowExecutions(query = "GROUP BY WorkflowType")` →
     `INVALID_ARGUMENT`, `invalid query: operation is not supported: 'GROUP BY' clause
     is not supported for search attribute WorkflowType`.
3. WHEN the Public_Query is empty or only whitespace, THE endpoint SHALL apply no user
   predicate and SHALL still apply the default division filter of Requirement 8
   (`converter.go:238-243 @ v1.32.0`).
4. THE converter SHALL return a refusal, never abort the process, for any input string;
   an internal fault while converting SHALL surface as an error on that request only
   (`converter.go:189-194 @ v1.32.0`, `metrics.CapturePanic`).
5. THE converter SHALL refuse a query with the first failure it meets in this order:
   parse; `LIMIT`; the `WHERE` expression, left to right; the number of `GROUP BY`
   fields; each `GROUP BY` field; each `ORDER BY` field; then the store's `ORDER BY`
   refusal (`converter.go:238-323 @ v1.32.0`;
   `store/sql/visibility_store.go:935-975 @ v1.32.0`).
   - Example: `WorkflowType = 'a' AND Bogus = 1 GROUP BY TaskQueue` →
     `invalid query: invalid search attribute: Bogus`.

### Requirement 2: Grammar

**User Story:** As a user, I want the same SQL subset accepted and refused, so that
query builders and saved queries are portable.

#### Acceptance Criteria

1. THE converter SHALL accept a `WHERE` expression with no `WHERE` keyword, optionally
   followed by `GROUP BY` and `ORDER BY` clauses, and SHALL accept a query that starts
   with `ORDER BY` or `GROUP BY` (case-insensitively) with no expression
   (`converter.go:238-243 @ v1.32.0`).
2. THE converter SHALL treat keywords case-insensitively, accept string literals in
   single or double quotes, and accept field names in backquotes, dropping the
   backquotes before resolution (`converter.go:494 @ v1.32.0`).
   - Example: `` `WorkflowType` = "a" `` and `workflowtype` … — the first is accepted;
     the second is refused as `invalid query: invalid search attribute: workflowtype`,
     because field names are case-sensitive.
3. THE converter SHALL accept these expression forms: parentheses; `AND`; `OR`; `NOT`
   over any expression; `=`, `!=`, `<>`, `<`, `>`, `<=`, `>=`; `IN (…)` and
   `NOT IN (…)`; `BETWEEN … AND …` and `NOT BETWEEN … AND …`; `STARTS_WITH` and
   `NOT STARTS_WITH`; `IS NULL` and `IS NOT NULL` (`converter.go:326-483 @ v1.32.0`).
   `<>` is the same operator as `!=`. The comparison operators `LIKE`, `NOT LIKE`,
   `REGEXP`, `NOT REGEXP` and `<=>` also parse, because `sqlparser` accepts them
   (`ast.go:2141-2147`, `github.com/temporalio/sqlparser@v0.1.0`); the converter then
   refuses them by type with the Requirement 4.2 text.
4. WHEN the text is not a valid statement of that grammar, THE converter SHALL refuse it
   with `invalid query: malformed SQL query: ` followed by a description of the syntax
   error (`converter.go:250-252 @ v1.32.0`).
   - Example: `WorkflowType = ` → `invalid query: malformed SQL query: syntax error at
     position …`.
   - Example: a query nesting 200 parentheses → `invalid query: malformed SQL query: max
     nesting level reached at position …` (`incNesting`, `sql.go:22-28`,
     `github.com/temporalio/sqlparser@v0.1.0`).
5. WHEN the query has a `LIMIT` clause, THE converter SHALL refuse it with
   `invalid query: operation is not supported: 'LIMIT' clause`
   (`converter.go:266-268 @ v1.32.0`).
6. WHEN an expression is a function call, THE converter SHALL refuse it with
   `invalid query: operation is not supported: function expression`; WHEN it is a bare
   field name, with `invalid query: invalid expression: incomplete expression`; and WHEN
   it is any other unsupported form, with
   `invalid query: operation is not supported: expression of type <form>`, where
   `<form>` is the Go type name of `sqlparser`'s expression node, as `%T` prints it
   (`converter.go:347-353 @ v1.32.0`).
   - Example: `WorkflowId` → `invalid query: invalid expression: incomplete expression`.
7. WHEN the left side of a comparison is not a field name, THE converter SHALL refuse it
   with `invalid query: invalid expression: must be a column name but was <form>`, with
   `<form>` as in Criterion 6 (`converter.go:485-492 @ v1.32.0`).
   - Example: `'a' = WorkflowId` → `invalid query: invalid expression: must be a column
     name but was *sqlparser.SQLVal`.
8. WHEN `IS` is used with anything other than `NULL` or `NOT NULL`, THE converter SHALL
   refuse it with `invalid query: invalid expression: 'IS' operator can only be used as
   'IS NULL' or 'IS NOT NULL'` (`converter.go:467-483 @ v1.32.0`).
   - Example: `CustomBoolField IS TRUE` → that refusal.

### Requirement 3: Field resolution

**User Story:** As a user, I want each field name to resolve to the same search
attribute as in Temporal, so that aliases and prefixes behave the same.

#### Acceptance Criteria

1. THE converter SHALL resolve a field name in this order and stop at the first match
   (`ResolveSearchAttributeAlias`, `common/persistence/visibility/store/query/resolve.go:13-85
   @ v1.32.0`):
   1. a custom search attribute registered for the namespace under that name, when the
      name is one a user may register;
   2. on an Activity_Endpoint, an alias of the activity archetype (`ActivityId` for the
      business id, `ActivityType` for the type, and the archetype's other registered
      aliases);
   3. a system or predefined search attribute of that exact name;
   4. `ScheduleId` or `TemporalScheduleId` → `WorkflowId`;
   5. the name with the `Temporal` prefix removed, or added when absent.
2. WHEN no step matches, THE converter SHALL refuse the query with
   `invalid query: invalid search attribute: <name>` (`resolve.go:83-84 @ v1.32.0`).
   - Example: `ListWorkflowExecutions(query = "ActivityId = 'a'")` →
     `invalid query: invalid search attribute: ActivityId`, because the workflow
     endpoint has no activity aliases.
   - Example: `archetype = 0` → `invalid query: invalid search attribute: archetype`.
3. WHEN `ScheduleId` resolves to `WorkflowId` on a Workflow_Endpoint, THE converter SHALL
   compare the value as given, without a prefix (`converter.go:518-532 @ v1.32.0`; the
   prefix rewrite lives only in the schedule list,
   `service/worker/scheduler/schedule_id_query_rewriter.go:169 @ v1.32.0`).
   - Example: `ScheduleId = 'nightly'` on `ListWorkflowExecutions` matches the
     workflow whose id is `nightly`.
4. THE converter SHALL resolve the predefined attributes users may not set, such as
   `TemporalWorkerDeployment`, as ordinary query fields; a query may read what a
   request may not write.
5. THE converter SHALL treat field names case-sensitively.

### Requirement 4: Operators by type

**User Story:** As a user, I want the same operators allowed on each attribute type, so
that a filter that is refused in Temporal is refused here too.

#### Acceptance Criteria

1. THE converter SHALL allow these comparison operators by the resolved type
   (`converter.go:93-127,401-436 @ v1.32.0`):

   | Type | Allowed |
   |---|---|
   | `Keyword` | `=`, `!=`, `<`, `>`, `<=`, `>=`, `IN`, `NOT IN`, `STARTS_WITH`, `NOT STARTS_WITH` |
   | `KeywordList` | `=`, `!=`, `IN`, `NOT IN` |
   | `Text` | `=`, `!=` |
   | `Int`, `Double`, `Bool`, `Datetime` | `=`, `!=`, `<`, `>`, `<=`, `>=`, `IN`, `NOT IN` |

2. WHEN an operator is not allowed for the type, THE converter SHALL refuse the query
   with `invalid query: operation is not supported: operator '<OP>' not supported for
   <Type_Name> type search attribute '<name>'`, where `<OP>` is the operator in upper
   case (`errors.go:38-49 @ v1.32.0`).
   - Example: `CustomTextField STARTS_WITH 'a'` → `invalid query: operation is not
     supported: operator 'STARTS_WITH' not supported for Text type search attribute
     'CustomTextField'`.
   - Example: `WorkflowId LIKE 'a%'` → `invalid query: operation is not supported:
     operator 'LIKE' not supported for Keyword type search attribute 'WorkflowId'`.
3. THE converter SHALL allow `BETWEEN` and `NOT BETWEEN` on `Datetime`, `Double`, `Int`
   and `Keyword` only, and SHALL refuse any other type with `invalid query: invalid
   expression: cannot do range condition on search attribute '<name>' of type
   <Type_Name>` (`converter.go:438-465 @ v1.32.0`).
   - Example: `CustomBoolField BETWEEN true AND false` → that refusal with `Bool`.
4. WHEN the right side of `STARTS_WITH` or `NOT STARTS_WITH` is not a single string,
   THE converter SHALL refuse the query with `invalid query: invalid expression:
   right-hand side of "<op>" operator must be a literal string (got: <value>)`, where
   `<op>` is `starts_with` or `not starts_with`, in lower case however the query wrote it
   (`store/sql/query_converter.go:177-186 @ v1.32.0`;
   `ast.go:2148-2149`, `github.com/temporalio/sqlparser@v0.1.0`).
5. WHEN `IN` or `NOT IN` on a `KeywordList` field has a single value rather than a list,
   THE converter SHALL refuse the query with `invalid query: invalid expression:
   unexpected value type (expected tuple of strings, got <value>)`
   (`common/persistence/sql/sqlplugin/postgresql/query_converter.go:66-74 @ v1.32.0`).
6. THE converter SHALL keep each operator's stored match meaning as
   `projection-visibility` defines it, and SHALL evaluate every expression with SQL's
   three-valued logic, as `1.32.0`'s SQL store does: a comparison on a field the run
   has no value for is unknown, `NOT` of unknown is unknown, `AND` and `OR` combine
   unknown as SQL does, and a run is returned only when the whole expression is true.
   `!=`, `NOT IN`, `NOT BETWEEN` and `NOT STARTS_WITH` are unknown on a run with no
   value for the field, on every type (`postgresql/query_converter.go:54-124 @
   v1.32.0` builds `!=` on `KeywordList` and `Text` as SQL `NOT` over the column).
   Range comparisons on `Keyword` compare in byte order.
   - Example: run `a` has no `CustomKeywordField`; `CustomKeywordField != 'x'`,
     `NOT CustomKeywordField = 'x'` and `CustomKeywordField NOT STARTS_WITH 'x'` do not
     return `a`.
   - Example: run `b` has no `CustomIntField` and `CustomKeywordField = 'y'`;
     `NOT (CustomIntField = 1 AND CustomKeywordField = 'x')` returns `b`, because the
     `AND` is false, not unknown.

### Requirement 5: Values and type coercion

**User Story:** As a user, I want each literal read and checked against its field's type
as Temporal does, so that numbers, statuses, durations and timestamps mean the same.

#### Acceptance Criteria

1. THE converter SHALL read a quoted literal as a string, an unquoted integer as a
   64-bit integer, another unquoted number as a double, and `true`/`false` (any case)
   as a boolean (`converter.go:518-648 @ v1.32.0`;
   `common/sqlquery/query.go`, `ParseValue`, `@ v1.32.0`).
2. WHEN the right side of a comparison is an unquoted word other than `true`, `false` or
   a number, THE converter SHALL refuse the query with `invalid query: operation is not
   supported: column name on the right side of comparison expression (did you forget to
   quote "<word>"?)` (`converter.go:586-590 @ v1.32.0`).
   - Example: `WorkflowType = Foo` → that refusal naming `Foo`.
3. THE converter SHALL accept a leading `-` or `+` on an unquoted number and SHALL
   refuse a sign on a quoted string with `invalid query: invalid expression: unary
   operator not supported in "<expr>"` (`converter.go:544-581 @ v1.32.0`).
   - Example: `CustomIntField > -5` is accepted; `CustomIntField > -'5'` is refused.
4. THE converter SHALL check each value against its field's type
   (`validateValueType`, `converter.go:650-721 @ v1.32.0`):
   - `Int` and `Double` accept an integer or a double, either way round;
   - `Bool` accepts only a boolean;
   - `Keyword` and `KeywordList` accept only a string;
   - `Text` accepts only a string with at least one non-space character;
   - `Datetime` accepts an integer (Unix nanoseconds) or an RFC 3339 string with
     optional fractional seconds.
5. WHEN a value has the wrong type, THE converter SHALL refuse the query with
   `invalid query: invalid expression: invalid value type for search attribute <name>
   of type <Type_Name>: <value> (type: <go-type>)`, where `<value>` is the value as Go's
   `%#v` prints it (a string in double quotes) and `<go-type>` is `string`, `int64`,
   `float64` or `bool` (`converter.go:655-662 @ v1.32.0`).
   - Example: `WorkflowId = 123` → `invalid query: invalid expression: invalid value
     type for search attribute WorkflowId of type Keyword: 123 (type: int64)`.
   - Example: `CustomKeywordField = true` → `… of type Keyword: true (type: bool)`.
   - Example: `CustomDoubleField = 3` is accepted and matches a stored `3.0`.
6. WHEN a `Datetime` string does not parse, THE converter SHALL refuse the query with
   `invalid query: invalid expression: unable to parse datetime '<text>'`
   (`converter.go:684-690 @ v1.32.0`).
7. WHEN a `Text` value is empty or only spaces, THE converter SHALL refuse the query
   with `invalid query: invalid expression: no tokens found filtering on Text type
   search attribute <name>` (`converter.go:703-710 @ v1.32.0`).
8. THE converter SHALL read `ExecutionStatus` values as a status name (`Running`) or the
   full enum name (`WORKFLOW_EXECUTION_STATUS_RUNNING`) or the enum number (`1`), and
   SHALL refuse others (`parseExecutionStatusValue`, `converter.go:735-765 @ v1.32.0`;
   `WorkflowExecutionStatusFromString`, `enums/v1/workflow.go-helpers.pb.go:105-112`,
   API `v1.63.5`):
   - unknown name → `invalid query: invalid expression: invalid ExecutionStatus value
     '<name>'`;
   - unknown number → `invalid query: invalid expression: invalid ExecutionStatus value
     <n>`;
   - a decimal number → `invalid query: invalid expression: unexpected value type
     float64 for search attribute ExecutionStatus`;
   - `true` or `false` → the Criterion 5 refusal with type `Keyword`, because a boolean
     skips the field-specific reader (`converter.go:531-532 @ v1.32.0`).
   - Example: `ExecutionStatus = 5` matches terminated executions.
   - Example: `ExecutionStatus = 'Done'` → `invalid query: invalid expression: invalid
     ExecutionStatus value 'Done'`.
9. THE converter SHALL read `ExecutionDuration` values as integer nanoseconds or as a
   duration string (`300ms`, `2h45m`, `1d`, or `hh:mm:ss`), and SHALL refuse others
   with `invalid query: invalid expression: invalid duration value for search attribute
   ExecutionDuration: <text>`, or, for a decimal number, `invalid query: invalid
   expression: unexpected value type float64 for search attribute ExecutionDuration`
   (`parseExecutionDurationValue`, `converter.go:767-790`;
   `ParseExecutionDurationStr`, `common/persistence/visibility/store/query/util.go:137-151
   @ v1.32.0`).
   - Example: `ExecutionDuration > '1h'` matches runs longer than an hour.
10. THE converter SHALL apply Criteria 4–9 to every value of an `IN` list and to both
    ends of a `BETWEEN` (`converter.go:533-543 @ v1.32.0`).

### Requirement 6: `GROUP BY`

**User Story:** As a user, I want `CountWorkflowExecutions … GROUP BY` to accept and refuse
the same fields, with the same group values, so that dashboards built on Temporal work.

#### Acceptance Criteria

1. THE converter SHALL accept at most one `GROUP BY` field and SHALL refuse more with
   `invalid query: operation is not supported: 'GROUP BY' clause supports only a single
   field` (`converter.go:285-291 @ v1.32.0`).
   - Example: `GROUP BY ExecutionStatus, WorkflowType` → that refusal
     (`tests/advanced_visibility_test.go:1018-1022 @ v1.32.0`).
2. THE converter SHALL accept as the `GROUP BY` field `ExecutionStatus`,
   `TemporalNamespaceDivision`, and any field whose resolved name starts with
   `TemporalLowCardinalityKeyword` (`converter.go:84-91,723-733 @ v1.32.0`).
3. WHEN the `GROUP BY` field resolves but is not allowed, THE converter SHALL refuse the
   query with `invalid query: operation is not supported: 'GROUP BY' clause is not
   supported for search attribute <name>`, where `<name>` is the field as written
   (`converter.go:292-301 @ v1.32.0`).
   - Example: `GROUP BY WorkflowType` → that refusal naming `WorkflowType`
     (`tests/advanced_visibility_test.go:1012-1016 @ v1.32.0`).
4. WHEN the `GROUP BY` field does not resolve, THE converter SHALL refuse the query with
   the Requirement 3.2 refusal.
5. WHEN a count is grouped, THE response SHALL carry one group per distinct value, each
   group value a single Keyword-typed payload, and `count` equal to the sum of the
   groups (`store/sql/visibility_store.go:700-737 @ v1.32.0`).
   - Example: 6 running and 4 terminated runs of type `T`,
     `WorkflowType = 'T' GROUP BY ExecutionStatus` → `count = 10`, groups
     `["Running"] → 6` and `["Terminated"] → 4`
     (`tests/advanced_visibility_test.go:943-1010 @ v1.32.0`).
6. WHEN the count is grouped by `TemporalNamespaceDivision`, THE response SHALL place
   executions with no division in a group whose value is the empty string, apart from
   executions started with the empty string as their division. `1.32.0`'s SQL store
   groups the stored column, where a missing division is `NULL` and an empty one is
   `''`, and prints `NULL` as the empty string only afterwards
   (`schema/postgresql/v12/visibility/schema.sql:51`,
   `common/persistence/sql/sqlplugin/visibility.go:216-224 @ v1.32.0`).
   - Example: 6 runs with no division and 4 with division `d`,
     `WorkflowType = 'T' GROUP BY TemporalNamespaceDivision` → `count = 10`, groups
     `[""] → 6` and `["d"] → 4` (`tests/advanced_visibility_test.go:1025-1095 @
     v1.32.0`).
   - Example: 1 run with no division and 2 started with division `""` → `count = 3`,
     groups `[""] → 2`, then `[""] → 1`. The Elasticsearch store answers one group,
     `[""] → 3` (`elasticsearch/visibility_store.go:507-513 @ v1.32.0`).
7. THE response SHALL order `ExecutionStatus` groups by status number and other groups
   by value in byte order, with the group of executions with no division last, where an
   ascending PostgreSQL order puts `NULL`. `1.32.0`'s SQL store leaves group order to the
   database
   (`common/persistence/sql/sqlplugin/postgresql/query_converter.go:183-209 @ v1.32.0`);
   this order is one it can return, and the corpus's index-based assertion for
   `ExecutionStatus` holds under it.
8. WHEN a List or Scan query carries a valid `GROUP BY`, THE endpoint SHALL validate it
   as above and then list the matching executions without grouping
   (`postgresql/query_converter.go:127-181 @ v1.32.0`: the select statement ignores the
   grouping).
9. THE edge SHALL pass the whole query string to the converter and SHALL NOT parse
   `GROUP BY` itself.

### Requirement 7: `ORDER BY`, list order and pages

**User Story:** As a user, I want `ORDER BY` refused as Temporal's SQL visibility refuses
it, and lists ordered and paged as it orders and pages them, so that I learn at once that
results come in the default order and a client reading page after page sees every
execution once.

#### Acceptance Criteria

1. THE converter SHALL resolve each `ORDER BY` field and SHALL refuse an unknown one with
   the Requirement 3.2 refusal.
2. WHEN an `ORDER BY` field is of type `Text`, THE converter SHALL refuse the query with
   `invalid query: operation is not supported: unable to sort by search attribute type
   Text` (`converter.go:304-321 @ v1.32.0`).
3. WHEN every `ORDER BY` field resolves and none is `Text`, THE converter SHALL refuse the
   query with `invalid query: operation is not supported: 'ORDER BY' clause`
   (`store/sql/visibility_store.go:970-973 @ v1.32.0`).
   - Example: `ORDER BY StartTime DESC` → that refusal.
4. THE Workflow_Endpoints SHALL keep listing in the default order: close time
   descending with open runs first, then start time descending, then run id
   (`postgresql/query_converter.go:170-178 @ v1.32.0`).
5. WHEN a page holds as many executions as the page size, THE Workflow_Endpoints and
   Activity_Endpoints SHALL return a next-page token, even when no execution remains;
   the call with that token returns an empty page and no token
   (`common/persistence/visibility/store/sql/visibility_store.go:437-447 @ v1.32.0`;
   activities reach the same code through `ListChasmExecutions`, `:206-232`).
   - Example: 10 running runs of type `T` listed with page size 10 → 10 runs and a
     token; the call with that token → no runs and no token
     (`tests/advanced_visibility_test.go:591-636 @ v1.32.0`).
6. WHEN a `ListWorkflowExecutions` request's page size is zero, negative or larger than
   the visibility maximum page size, THE Workflow_Endpoints SHALL list with the maximum
   page size (`service/frontend/workflow_handler.go:2736-2739 @ v1.32.0`), as the
   Activity_Endpoints already do.
   - Example: 3 runs listed with no page size → all 3 runs in one page and no token.

### Requirement 8: The namespace division

**User Story:** As a user, I want a workflow started with `TemporalNamespaceDivision`
hidden from ordinary queries and found by queries that name the division, so that
Temporal tooling that uses divisions behaves the same.

#### Acceptance Criteria

1. THE Division_Field SHALL resolve on the Workflow_Endpoints to the stored predefined
   Keyword value a start request set, and SHALL be null for a run whose start set none.
2. WHEN a Workflow_Endpoint query is not a Named_Division, THE converter SHALL add the
   condition `TemporalNamespaceDivision IS NULL` to it (`converter.go:196-232 @
   v1.32.0`).
   - Example: with runs `a` (no division) and `b` (division `d`),
     `ListWorkflowExecutions(query = "")` → `a` only.
3. WHEN a Workflow_Endpoint query is a Named_Division, THE converter SHALL add no
   division condition, including when the name appears only in `GROUP BY`
   (`converter.go:507-509 @ v1.32.0`; `tests/advanced_visibility_test.go:1062-1066 @
   v1.32.0`).
   - Example: `TemporalNamespaceDivision = 'd'` → `b` only;
     `TemporalNamespaceDivision IS NULL OR TemporalNamespaceDivision IS NOT NULL` →
     `a` and `b`; `GROUP BY TemporalNamespaceDivision` → groups `[""] → 1`, `["d"] → 1`.
4. THE Workflow_Endpoints SHALL keep their forced workflow-archetype scope; a division
   condition SHALL narrow it and SHALL NOT widen it.
5. ON an Activity_Endpoint, THE Division_Field SHALL compare against the activity
   archetype's id written as a decimal string, as the stored division of a CHASM
   execution is in `1.32.0` (`converter.go:206-215 @ v1.32.0`;
   `chasm/visibility_manager.go:78-82 @ v1.32.0`), and THE endpoint SHALL keep its forced
   activity-archetype scope.
6. THE legacy open and closed list translations SHALL carry no division condition of
   their own; Criterion 2 applies to them as to any Public_Query.

### Requirement 9: The embedder component query keeps its contract

**User Story:** As an embedder of Tokeira's CHASM runtime, I want my component queries
unchanged, so that the public-wire change does not break code that is not on that wire.

#### Acceptance Criteria

1. THE Component_Query SHALL keep resolving `archetype` and `TemporalNamespaceDivision`
   to the archetype-id column as
   `.kiro/specs/chasm-foundation/reference/DECISION-temporal-namespace-division.md`
   describes, and SHALL keep its forced archetype scope.
2. THE Component_Query SHALL use the same grammar, operators and value typing as
   Requirements 2, 4 and 5, so that one parser serves both.

### Requirement 10: The switch is a constant

**User Story:** As an operator, I want no visibility-converter knob, so that the server
answers one way.

#### Acceptance Criteria

1. THE Empty_Configuration SHALL apply the Unified_Converter
   (`.kiro/specs/temporal-v1.32-compatibility/` Requirement 12.3).
2. THE key `system.visibilityEnableUnifiedQueryConverter` SHALL stay classified as a
   pinned behavioural constant with value `true` and no conformance override
   (`crates/tokeira-compatibility/data/temporal-v1.32.0-classification.json`), and
   Tokeira SHALL add no configuration option for it.
3. THE stores' former converter, which `1.32.0` selects only when the switch is `false`,
   is out of scope: the switch is off by default only at `1.31.0`, and Tokeira adopts
   no dynamic configuration (umbrella Requirement 12.5; the config-as-constant
   convention in `docs/testing/functional-conformance-harness.md`).

### Requirement 11: The legacy-mode suite runs on the unified converter

**User Story:** As the integration seat, I want `TestAdvancedVisibilitySuiteLegacy`
accounted for without a second converter.

#### Acceptance Criteria

1. THE `TestAdvancedVisibilitySuiteLegacy` entrypoint SHALL run against the one
   converter, with its `system.visibilityEnableUnifiedQueryConverter = false` override
   not honoured and labelled as such by the harness
   (`tests/advanced_visibility_test.go:62-64,81 @ v1.32.0`).
2. THE entrypoint SHALL come out clean, because every assertion it makes is the same as
   in `TestAdvancedVisibilitySuite`: `1.32.0`'s former SQL converter was changed in the
   same release to give the same `GROUP BY` answers, and the release's other
   converter changes (the signed-number rule) landed in both converters
   (`common/persistence/visibility/store/query/converter_legacy.go:537-574 @ v1.32.0`)
   (`store/sql/query_converter_legacy.go:232-256 @ v1.32.0`).
3. IF a leaf of the entrypoint fails only because the override is not honoured, THEN
   THE leaf SHALL be skipped by name in the fork's skip registry with that reason,
   never edited.

### Requirement 12: Evidence and the Ledger

**User Story:** As the integration seat, I want measured evidence before this spec counts as
done.

#### Acceptance Criteria

1. WHEN the implementation lands, `TestAdvancedVisibilitySuite`,
   `TestAdvancedVisibilitySuiteLegacy`, `TestWorkflowVisibilityTestSuite` and
   `TestWorkflowAliasSearchAttributeTestSuite` SHALL come out clean three times on the
   conformance branch, and the Ledger rows 4.23, 4.24 and 4.26 SHALL be updated with
   pass, fail and classified-skip counts.
2. THE batch `…/VisibilityQuery` leaves and the two schedule visibility suites SHALL be
   re-run once after this spec lands and their outcomes reported to their owning specs.
3. WHEN this spec lands, `docs/conformance/v1.32.0/tokeira-configuration.md` SHALL record the
   switch's flip to `true` with its `1.32.0` citation (umbrella Requirement 12.6).
