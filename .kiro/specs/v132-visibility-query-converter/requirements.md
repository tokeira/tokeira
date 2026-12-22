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
The [query converter checkpoint](../../../docs/readiness/conformance.md#query-converter-after-the-merge-of-main)
records the server and fork revisions for the visibility runs.

Tokeira's visibility store is SQL-shaped (one DSQL index, `crates/tokeira-projection`),
and the conformance harness runs the corpus with SQL visibility.
Each advanced visibility entrypoint skips just `TestListWorkflow_OrderBy`,
which requires Elasticsearch (`tests/advanced_visibility_test.go:639-643 @ v1.32.0`).
Where the SQL and Elasticsearch stores answer differently, Tokeira answers as
the SQL store does. Two places show it: grouping by the division (Requirement 6.6) and
`ORDER BY` (Requirement 7).

The [baseline](../temporal-v1.32-compatibility/reference/FINDINGS-v1.32.0.md#per-suite-comparison)
includes suite parents. The checkpoint counts terminal tests only.

| Suite | Baseline (pass / fail / skip / unknown) | Class | This spec |
|---|---|---|---|
| `TestAdvancedVisibilitySuite` (Tier 4.24) | 19 / 3 / 12 / 0 | regression | Requirements 6, 8 |
| `TestAdvancedVisibilitySuiteLegacy` | 19 / 3 / 12 / 0 | new-suite | Requirements 6, 8, 11 |
| `TestWorkflowVisibilityTestSuite` (Tier 4.23) | 2 / 0 / 0 / 0 | unchanged-clean | Requirement 12 |
| `TestWorkflowAliasSearchAttributeTestSuite` (Tier 4.26) | 3 / 0 / 0 / 0 | unchanged-clean | Requirements 3, 12 |

The three failures in each advanced-visibility entrypoint are the suite parent and
two leaves: `TestCountGroupByNamespaceDivision` and `TestCountGroupByWorkflow`
(`outcomes-v1.32.0.json`).

The public batch `…/VisibilityQuery` cases belong to `v132-batch-operations-and-workers`
and `v132-standalone-activities`. The [functional test order](../../../docs/readiness/functional-test-order.md#out-of-public-scope--do-not-run)
classifies `TestAdminBatchRefreshWorkflowTasksTestSuite` as internal.
`TestScheduleCountsVisibility` and `TestScheduleNextActionTimeVisibility` belong
to `v132-lifecycle-fidelity`.

### Sibling work this spec depends on or defers to

- `.kiro/specs/projection-visibility/` builds the visibility index, its attribute
  registry and the normalized tokens stored for each Text value. Requirement 13
  defines public Text comparisons and KeywordList membership over that index.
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
  (`crates/tokeira-projection/src/filter.rs:378`, `compile_schedule_filter`), a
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

## Public query path

The edge passes the whole count query to the projection
(`crates/tokeira-edge/src/grpc/translate.rs:4236-4243,4261-4268`).
For example, `WorkflowType = 'GROUP BY'` tests a workflow type. The quoted
words do not introduce a grouping clause.

- `crates/tokeira-projection/src/query_parser.rs` parses the expression and
  clauses together. In `filter/query.rs`, `compile_query` resolves fields for
  the endpoint, checks values and operators, and returns the filter and any
  validated grouping field. The public query service prefixes a refusal with
  `invalid query: ` (`query_service.rs:30-52`).
- Workflow queries select runs with no division by default. Naming
  `TemporalNamespaceDivision` in `GROUP BY` includes both named and missing
  divisions (`filter/query.rs:79-121`). The endpoint still restricts the result
  to workflows (`query_service.rs:71-93,137-149`).
- Both stores apply SQL's three-valued logic (`memory.rs`, `eval_expr`, and
  `dsql_store.rs`, `compile_polar`). For example, `CustomKeywordField NOT
  STARTS_WITH 'x'` excludes a run with no value for that field.

## Requirements

### Requirement 1: One converter for every Public_Query

**User Story:** As a Temporal SDK or CLI user, I want each visibility query read the
way Temporal `1.32.0` reads it by default, so that a query that works against Temporal
works against Tokeira, and one that fails fails the same way.

#### Acceptance Criteria

1. THE Workflow_Endpoints and Activity_Endpoints SHALL parse every Public_Query with one
   converter that follows the Unified_Converter.
2. WHEN the Unified_Converter refuses a Public_Query, THE endpoint SHALL return a Query_Refusal whose text
   after `invalid query: ` is the Unified_Converter's text for that query, as given in
   Requirements 2–8 and 13.
   - Example: `CountWorkflowExecutions(query = "GROUP BY WorkflowType")` →
     `INVALID_ARGUMENT`, `invalid query: operation is not supported: 'GROUP BY' clause
     is not supported for search attribute WorkflowType`.
3. WHEN the Public_Query is empty or only whitespace, THE endpoint SHALL apply no user
   predicate and SHALL still apply the default division filter of Requirement 8
   (`converter.go:238-243 @ v1.32.0`).
4. THE converter SHALL return a refusal, never abort the process, for any input string;
   an internal fault while converting SHALL surface as an error on that request only
   (`converter.go:189-194 @ v1.32.0`, `metrics.CapturePanic`).
5. THE converter SHALL report the first failure it encounters while checking
   syntax, statement depth, `LIMIT`, the `WHERE` expression from left to right, the number of `GROUP BY`
   fields, each `GROUP BY` field, each `ORDER BY` field, then the store's `ORDER BY`
   refusal (`converter.go:238-323 @ v1.32.0`,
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
   error (`common/persistence/visibility/store/query/converter.go:245-249 @ v1.32.0`).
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
8. WHEN a resolved column uses `IS TRUE`, `IS FALSE` or their negations, THE converter SHALL
   refuse it with `invalid query: invalid expression: 'IS' operator can only be used as
   'IS NULL' or 'IS NOT NULL'` (`converter.go:467-483 @ v1.32.0`).
   - Example: `CustomBoolField IS TRUE` → that refusal.
9. WHEN a syntactically valid statement reaches depth 1,000 from its root
   at depth zero, THE parser SHALL refuse it before conversion. For example,
   `WorkflowId` followed by 995 `IS NULL` suffixes reaches the column check.
   With 996 suffixes a visibility read returns `INVALID_ARGUMENT` with
   `invalid query: malformed SQL query: max ast depth reached`. A batch
   selector returns `invalid visibility query: max ast depth reached`.
   The limit includes both arms of an outer `UNION`. For example, a sum of
   998 literals in either arm's filter reaches depth 1,000. A trailing
   `AND` without an operand gives the syntax error in either case
   (sqlparser v0.1.0 `ast.go:44-67,112-129,458-467`, `go.mod:52 @ v1.32.0`,
   `common/persistence/visibility/store/query/converter.go:238-254 @ v1.32.0`,
   `common/persistence/visibility/store/query/errors.go:18-35 @ v1.32.0`,
   `service/frontend/workflow_handler.go:5765-5771 @ v1.32.0`).
10. WHEN a batch selector fails to parse, THE batch frontend SHALL return
    `INVALID_ARGUMENT` with `invalid visibility query: ` followed directly by
    the parser's error. For example, empty parentheses give
    `invalid visibility query: syntax error at position 29`
    (`service/frontend/workflow_handler.go:5765-5771` and
    `common/sqlquery/query.go:14 @ v1.32.0`).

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
5. THE converter SHALL resolve field names case-sensitively after the scanner
   lowercases unquoted keywords and `dual` (sqlparser v0.1.0
   `token.go:608-624` and `sql.y:2956-2964,3101-3199`).
   For example, `Share = 'x'` looks up `share` and `` `Share` = 'x' `` looks up `Share`.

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
6. THE converter SHALL evaluate every expression with SQL's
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
5. WHEN an Activity_Endpoint filters on the Division_Field, THE endpoint
   SHALL compare the keyword `3332429922` for a standalone activity and keep
   its activity scope. For example, with one activity,
   `TemporalNamespaceDivision = '3332429922'` lists it and counts one.
   `TemporalNamespaceDivision = '356119067'` lists nothing and counts zero
   (`chasm/lib/activity/library.go:27-35`, `chasm/registrable_component.go:205-207`,
   `service/history/visibility_queue_task_executor.go:482-486` and
   `common/persistence/visibility/store/query/converter.go:104-115,129-135,201-223,507-509 @ v1.32.0`).
6. THE legacy open and closed list translations SHALL carry no division condition of
   their own; Criterion 2 applies to them as to any Public_Query.
7. WHEN `CountActivityExecutions` groups by the Division_Field, THE response
   SHALL use the same keyword as the filter. For example, two standalone
   activities give one bucket keyed by `3332429922` with count two
   (`chasm/lib/activity/frontend.go:246-264` and
   `common/persistence/visibility/store/query/converter.go:83-91 @ v1.32.0`).
8. WHEN listing a standalone activity, THE endpoint SHALL include
   `TemporalNamespaceDivision` as the keyword `3332429922` in its search
   attributes. For example, a start with only `ComponentId = 'parent'`
   shows both fields in the list and only `ComponentId` in Describe
   (`common/persistence/visibility/visibility_manager_impl.go:197-199,239-240,272-282`,
   `common/searchattribute/sadefs/constants.go:375-385`,
   `chasm/lib/activity/frontend.go:208-214` and
   `chasm/lib/activity/activity.go:199-203,1837-1839,1874 @ v1.32.0`).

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

### Requirement 13: SQL expressions, scalar comparisons and indexed terms

**User Story:** As a visibility client, I want the same answer for a saved query
in development and in production, including the error that tells me how to fix it.

#### Acceptance Criteria

1. WHEN a query is syntactically incomplete, THE parser SHALL report the position
   in the prefixed statement and include the token only when the scanner supplies
   one (`common/persistence/visibility/store/query/converter.go:238-254 @ v1.32.0`,
   `github.com/temporalio/sqlparser` v0.1.0 `token.go:434-441`).
   - `WorkflowId = 'a' HAVING` returns `INVALID_ARGUMENT` with
     `invalid query: malformed SQL query: syntax error at position 51`.
   - `WorkflowId IN (SELECT FROM runs)` reports `syntax error at position 54 near 'from'`.
2. WHEN a trailing `HAVING` parses, THE converter SHALL ignore it, including all
   fields it mentions (`converter.go:257-324 @ v1.32.0`).
   - `GROUP BY ExecutionStatus HAVING count(*) > 1` counts every status, including
     a status with only one run.
3. WHEN `LIKE` or `NOT LIKE` has a valid `ESCAPE` expression, THE converter SHALL
   check the comparison as it checks one without `ESCAPE` (`sql.y:1975-1983,2067-2074`
   in sqlparser v0.1.0 and `converter.go:401-435 @ v1.32.0`).
   - `WorkflowId LIKE 'a%' ESCAPE '!'` returns the unsupported Keyword operator
     message for `LIKE`.
4. WHEN arithmetic, a subquery, a unary operator, a function, `CASE`,
   `COLLATE` or `INTERVAL` parses,
   THE converter SHALL use the SQL node and its position to select the refusal
   (`sql.y:1961-2009,2076-2094,2106-2448` in sqlparser v0.1.0 and
   `converter.go:326-354,485-493,518-598 @ v1.32.0`).
   - `HistoryLength + 1 = 3` reports `must be a column name but was *sqlparser.BinaryExpr`.
     `HistoryLength = 1 + 2` reports `unexpected value type *sqlparser.BinaryExpr`.
   - `WorkflowId IN (SELECT 'x')` reports `unexpected value type *sqlparser.Subquery`.
     `WorkflowId = !true` reports `unary operator "!"` and
     `WorkflowId = CURRENT_TIMESTAMP` reports `nested func`.
   - `WorkflowId = CASE WHEN 1 THEN 2 END` reports `unexpected value type *sqlparser.CaseExpr`.
     `'a' COLLATE utf8mb4_bin` and `INTERVAL 1 DAY` in the same position
     identify `*sqlparser.CollateExpr` and `*sqlparser.IntervalExpr`.
   - A parenthesised value followed by `COLLATE` also forms a
     `*sqlparser.CollateExpr`. As the whole condition it gives
     `operation is not supported: expression of type *sqlparser.CollateExpr`
     (sqlparser v0.1.0 `sql.y:2183-2186`,
     `common/persistence/visibility/store/query/converter.go:333-354 @ v1.32.0`).
   - `COUNT(t.*)` as a value reports `nested func`. The value `x->'$.a'`
     or `x->>'$.a'` reports `*sqlparser.BinaryExpr`. Extraction takes a column
     on the left and a literal on the right. `WorkflowId = x->y` fails near
     `'y'` (sqlparser v0.1.0 `sql.y:2175-2182,2591-2623`).
   - `WorkflowId = CAST('x' AS CHAR CHARACTER SET utf8)` reports
     `*sqlparser.ConvertExpr`. A `CHAR` length can precede the character set.
     `WorkflowId = CAST('x' AS VARCHAR)` fails parsing at position 60 near `'varchar'`
     (sqlparser v0.1.0 `sql.y:982-993,2478-2532` and `token.go:375`).
   - A subquery in a value position reports `*sqlparser.Subquery`. It can
     contain a derived table with an alias, parenthesised table references,
     `USE INDEX`, `IGNORE INDEX` or `FORCE INDEX` with a nonempty column list,
     or `UNION` with either arm in parentheses. For example,
     `WorkflowId IN ((SELECT 1) UNION (SELECT 2))` reports that type.
     `SELECT` accepts `SQL_CACHE` or `SQL_NO_CACHE`, then optional `DISTINCT`
     and `STRAIGHT_JOIN`. `WorkflowId IN (SELECT ALL 1)` fails near `'all'`
     (sqlparser v0.1.0 `sql.y:333-382,1568-1611,1693-1715,1877-1892,2076-2094`).
   - `JOIN`, `INNER JOIN` and `CROSS JOIN` allow an optional `ON` or `USING`.
     `LEFT JOIN` and `RIGHT JOIN` require one of the two. `STRAIGHT_JOIN`
     allows an optional `ON`. `NATURAL JOIN`, `NATURAL LEFT JOIN` and
     `NATURAL RIGHT JOIN` take no condition. `OUTER` is optional after
     `LEFT` or `RIGHT`. For example, `WorkflowId IN (SELECT 1 FROM t NATURAL JOIN u)`
     reports `*sqlparser.Subquery` and adding `ON 1` fails near `'on'`
     (sqlparser v0.1.0 `sql.y:1744-1778,1805-1855`).
5. WHEN a value is a bind variable, a hex or bit literal or a number with an
   incomplete exponent, THE converter SHALL read the scanner's value with
   `ParseValue` and print the SQL spelling on failure
   (`token.go:463-485,507-511,627-650,681-749` and `ast.go:2349-2362` in
   sqlparser v0.1.0, `converter.go:606-638` and `common/sqlquery/query.go:51-71 @ v1.32.0`).
   - `WorkflowId = ?` reports `unable to parse value ":v1"`. A named bind
     keeps its colon. `WorkflowId IN ::ids` reports `unexpected value type sqlparser.ListArg`.
   - `HistoryLength = x'10'` compares with ten and `HistoryLength = b'11'` with
     eleven. `HistoryLength = 1E+` reports `unable to parse value "1E+"`.
6. WHEN a tuple occupies a scalar position, THE converter SHALL validate its
   members and the remaining clauses in conversion order before reporting a SQL
   execution failure (`converter.go:401-465,533-543` and
   `common/persistence/visibility/store/sql/query_converter.go:143-200,228-249,284-293 @ v1.32.0`).
   - `HistoryLength = (1,2) AND Bad = 1` reports `invalid search attribute: Bad`.
     `CustomTextField = ('x','y')` reports
     `unexpected value type (expected string, got ('x', 'y'))`
     (`common/persistence/sql/sqlplugin/postgresql/query_converter.go:92-104 @ v1.32.0`).
7. WHEN a scalar comparison reaches execution with a record operand, THE public
   endpoint SHALL return `UNAVAILABLE` with the operation prefix below followed by
   `: ERROR: operator does not exist: <column type> <operator> record (SQLSTATE 42883)`
   (`common/persistence/visibility/store/sql/visibility_store.go:97-102,291-299,420-422,644-650,704-707 @ v1.32.0`,
   `pgconn/errors.go:53-55` in pgx v5.10.0).
   - Counting `WorkflowId = ('x','y')` returns
     `CountWorkflowExecutions operation failed.: ERROR: operator does not exist: character varying = record (SQLSTATE 42883)`.
   - `HistoryLength BETWEEN (1,2) AND 3` names `bigint >= record`.
     `ExecutionStatus != ('Running','Completed')` on workflows names `integer <> record`.

   | Request | Operation prefix |
   |---|---|
   | Workflow or activity list | `ListWorkflowExecutions operation failed.` |
   | Workflow count | `CountWorkflowExecutions operation failed.` |
   | Activity count | `CountChasmExecutions operation failed. Query failed` |
   | Count with grouping | `CountExecutions operation failed.` |

8. WHEN a run has a Text value, THE stores SHALL match `=` if any phrase occurs as
   consecutive folded words and `!=` if none occurs. Neither selects a missing value.
   - A run with `hello` matches `Notes = 'hello world'`. Only consecutive `hello` and
     `world` in that order match `Notes = 'hello-world'`. A space separates alternatives.
   - A nonblank literal with no words matches no value. For example, `Notes != '!!!'`
     selects every run with Notes, including an empty string. A double quote separates
     words, so `Notes = 'hello"world'` also searches for a phrase.
   - WHEN a Text literal contains a raw NUL or the escape `\0`, THE stores SHALL
     treat it as a word separator within the phrase. For example, `Notes != 'a\0b'`
     selects `a x b` and excludes `a b`.
   - THE converter SHALL answer nonblank Text literals without interpreting
     full-text operators. The [design](design.md#sql-store-decisions) explains the SQL store choices.
9. WHEN a run has a KeywordList value, THE stores SHALL test whole element
   membership for `=`, any overlap for `IN` and their complements for `!=` and
   `NOT IN` (`common/persistence/sql/sqlplugin/postgresql/query_converter.go:54-81,212-246 @ v1.32.0`).
   - A list containing only `red fox` matches `Tags IN ('red fox','blue')`.
     `Tags = 'fox'` does not match it. Missing values follow Requirement 4.6.
   - A tuple is a JSON object inside the array tested for containment.
     `Tags = ('x','y')` selects nothing. `Tags != ('x','y')` selects every
     run with Tags. `Tags IN ('red',('x','y'))` matches only lists containing `red`.
10. WHEN listing executions, THE query service SHALL convert the query, check
    the page token and then execute the query, in that order
    (`common/persistence/visibility/store/sql/visibility_store.go:383-423 @ v1.32.0`).
    - With token `garbage`, `WorkflowId = ('x','y')` reports the page token error.
      Adding `AND Bad = 1` reports `invalid search attribute: Bad`.
11. WHEN a component query reaches a SQL execution failure, THE component
    handle SHALL return `ComponentQueryError::Store` with a `VisibilityQueryFailed`
    source. For example, counting `WorkflowId = ('x','y')` reports SQLSTATE 42883.
12. WHEN a Text comparison or an `IN` predicate has many terms, THE DSQL
    compiler SHALL bind candidates by type so the number of parameters is
    independent of the number of terms. For example, a literal with 70,000
    distinct words uses one text array and matches any of those words.
13. WHEN a query stays within the parser's nesting bound, THE visibility
    and batch parsers SHALL handle it on a 1 MiB debug thread stack.
    For example, 199 nested `(SELECT 1 FROM t WHERE …)` expressions parse,
    and a 200th opening parenthesis gives the nesting error.
    Type lengths, decimal precision and scale, and `USING` column lists
    consume no levels. Index hints and parenthesised table references each
    consume one (sqlparser v0.1.0 `sql.y:864-903,1693-1705,1762-1766,1877-1892,3201-3214`).
    With 198 pairs of parentheses around `CAST(1 AS CHAR(10))`, a comparison
    to `WorkflowId` reports `*sqlparser.ParenExpr`.
14. WHEN a query or subquery ends with `FOR UPDATE` or `LOCK IN SHARE MODE`,
    THE converter SHALL ignore the lock clause after checking its syntax
    (sqlparser v0.1.0 `sql.y:333-345,2717-2728` and
    `common/persistence/visibility/store/query/converter.go:257-324 @ v1.32.0`).
    For example, `WorkflowId = 'a' FOR UPDATE` selects the same executions
    as `WorkflowId = 'a'`. `WorkflowId IN (SELECT 1 LOCK IN SHARE MODE)`
    reports `*sqlparser.Subquery`.
15. WHEN the operand of a sign is a string literal or any node other than
    `*sqlparser.SQLVal`,
    THE converter SHALL quote the signed expression as `sqlparser.String`
    formats it (`common/persistence/visibility/store/query/converter.go:544-559 @ v1.32.0`
    and sqlparser v0.1.0 `sql.y:143-145,2211-2248`, `ast.go:2593-2600`).
    For example, `WorkflowId = - f(1)` reports `unary operator not supported in "-f(1)"`.
    `COLLATE` binds before a sign, so `WorkflowId = - 'a' COLLATE x`
    reports `unary operator not supported in "-'a' collate x"`.
16. WHEN an outer `UNION` passes syntax and depth checks, THE visibility
    converter SHALL return `INVALID_ARGUMENT` at the first `UNION`. For example,
    `WorkflowId = 'a' UNION SELECT 1` fails at position 50 near `'union'`.
    The design explains this deliberate difference from v1.32.0. The same
    statement passes the batch frontend's syntax check
    (`service/frontend/workflow_handler.go:5765-5771 @ v1.32.0`).
17. WHEN a parenthesised expression starts with a subquery, THE parser
    SHALL require a complete SELECT or UNION as the left arm of a UNION
    (sqlparser v0.1.0 `sql.y:333-349,364-383`). For example,
    `WorkflowId IN (((SELECT 1)) UNION (SELECT 2))` fails at position 61
    near `'union'`. The expression `((SELECT 1) UNION SELECT 2) UNION SELECT 3`
    is a valid subquery.
18. WHEN SQL contains any of these forms, THE parser SHALL accept them in
    the following positions before conversion (sqlparser v0.1.0
    `sql.y:346-349,1707-1715,1936-1949,2298-2310,2577-2590,2625-2643`
    and `token.go:478-481,608-624,887-893`).
    - A table name can take `PARTITION (p,q)` before its alias.
    - A keyword after a qualifier and dot can name a column or function.
      For example, `WorkflowId IN (SELECT t.select FROM t PARTITION (p))`
      reports `unexpected value type *sqlparser.Subquery`.
    - `DEFAULT` and `DEFAULT(name)` are expressions. A comparison can take
      `(DEFAULT)` on the right. A bare `DEFAULT` there is a syntax error.
    - `SELECT NEXT` takes `VALUE` or a number or bind argument followed by
      `VALUES`, then `FOR` or `FROM` and a table name. `NEXT VALUE` means one.
    - A system variable starting with `@@` is one identifier, including
      embedded dots, single quotes, double quotes and backquotes.
19. WHEN workflow List, Scan, archived List, Count or activity List or Count
    encounters an unclassified error executing the SQL, THE endpoint SHALL
    return `UNAVAILABLE` with the operation prefix in 13.7. For example,
    Scan uses `ListWorkflowExecutions operation failed.` and a grouped
    count uses `CountExecutions operation failed.` even on the status rollup.
    Typed errors keep their status. A persistence limit returns
    `RESOURCE_EXHAUSTED` with cause `PERSISTENCE_LIMIT` and scope `SYSTEM`.
    Query and cursor refusals keep `INVALID_ARGUMENT`. WHEN a search attribute
    lookup fails, THE edge SHALL preserve typed errors and return `UNAVAILABLE`
    for unclassified registry failures without the list or count prefix.
    For example, a provider failure reading `Custom = 1` returns
    `UNAVAILABLE` with `registry offline`. The same lookup at capacity returns
    `RESOURCE_EXHAUSTED`, including on a batch operation's internal list
    (`common/persistence/sql/cluster_metadata.go:62-70 @ v1.32.0`,
    `common/persistence/sql/common.go:128-137 @ v1.32.0`,
    `common/searchattribute/manager.go:123-144 @ v1.32.0`,
    `common/persistence/visibility/store/sql/visibility_store.go:97-102,259-262,291-299,373-380,395-423,610-613,632-651,704-707 @ v1.32.0`,
    `common/persistence/visibility/visibility_manager_rate_limited.go:110-147 @ v1.32.0`,
    `common/persistence/persistence_rate_limited_clients.go:24-28 @ v1.32.0`).
20. WHEN a Keyword or KeywordList literal contains a raw NUL or the
    escape `\0`, THE query service SHALL answer as on a store that orders
    UTF-8 bytes and holds no value containing NUL. For example, `Owner > 'a\0'`
    includes `ab` and excludes `a`. THE service SHALL compare ordered
    bounds in byte order, discard impossible members of an `IN` list
    and preserve unknown results for missing attributes under negation.
    For example, `Tags IN ('a','b\0')` matches a list containing `a`.
    Its negation excludes a run without Tags. Batch selectors follow
    the same rule. See [SQL store decisions](design.md#sql-store-decisions).
21. WHEN a predicate takes one or more `IS` suffixes, THE parser SHALL
    attach each suffix to the preceding expression before applying `NOT`,
    `AND` or `OR`. THE converter SHALL check the immediate operand for a
    column before checking the suffix. For example, `WorkflowId IS NULL IS NULL`
    reports `must be a column name but was *sqlparser.IsExpr` and
    `WorkflowId = 'a' IS TRUE` names `*sqlparser.ComparisonExpr`
    (sqlparser v0.1.0 `sql.y:132-136,1903-1937,1961-2036` and
    `common/persistence/visibility/store/query/converter.go:467-493 @ v1.32.0`).
22. WHEN a visibility image fails to apply, THE projector SHALL retain
    its [retry history](../projection-passes/bugfix.md) while space permits.
    For example, a newer transition of the same run can apply while the
    failed image waits. WHEN a new run fails at capacity, THE projector SHALL
    slow the partition and keep all live histories.
    At the 70th unexpected failure the projector logs
    the run, transition and last error and counts the event once per retained
    retry history. The image stays in the log for recovery.
23. WHEN a caller supplies U+0000 in a name, identifier or other value that
    would reach a DSQL text column, THE edge SHALL refuse the request with
    `INVALID_ARGUMENT` before committing it. Earlier validation and
    lookup errors take precedence. On a workflow task completion that
    includes the run load, the task match and the command order, so a
    stale retry with a NUL binary checksum gives `Workflow task not found.`. A request for a namespace containing
    NUL gives `NamespaceNotFound` after authorization. Only registration
    stores the name, so it checks for NUL after the global flag and
    retention period. For example, an ID containing
    NUL gives `WorkflowId must not contain the NUL character (U+0000).`
    This includes a decoded Keyword, Text or KeywordList member, including
    in a scheduled action. A Keyword named Owner gives
    `invalid value for search attribute Owner of type Keyword: value must not contain the NUL character (U+0000).`
24. WHEN a workflow command supplies such a value, THE server SHALL fail the
    workflow task with the cause for that command's invalid attributes.
    For example, an invalid timer ID gives `BAD_START_TIMER_ATTRIBUTES`.
    An invalid search attribute on an upsert, child start or continue-as-new
    gives `BAD_SEARCH_ATTRIBUTES`. A missing child workflow type takes
    precedence and gives `BAD_START_CHILD_EXECUTION_ATTRIBUTES`. An
    activity, child, continue-as-new, upsert, timer start, or cancel or
    signal of another run is checked for NUL, search values included, only
    after every other check on it, including the pending limit, the size
    limits and a duplicate timer. A timer cancel naming an ID with NUL gets
    the missing-timer answer. A duplicate activity ID answers
    after the activity's input size and pending limit. Once the task matches, a
    close command that is not last gives `InvalidArgument` with
    `invalid command sequence` before any command is checked or any target
    is looked up, and leaves history unchanged. Each command is read by its
    declared type: `COMMAND_TYPE_UNSPECIFIED` gives
    `unknown command type: COMMAND_TYPE_UNSPECIFIED`, and a type without its
    own attributes fails the task with that type's cause and
    `<Type>CommandAttributes is not set on <Type>Command.`. A target
    namespace is looked up when the task reaches that command, and a
    deleted namespace is recorded as v1.32.0 records it. A target run ID
    that google/uuid does not accept fails the task with that command's
    cause and `Invalid RunId set on <Type>Command.`, and a signal with no
    name then fails it with
    `SignalName is not set on SignalExternalWorkflowExecutionCommand.`. A
    run ID on any call that names a run is accepted in each form
    google/uuid's `Validate` accepts and read in the standard form. Any
    other value gives `InvalidArgument`, with `Invalid RunId.` where the
    frontend checks it, `DescribeMutableState` included, and with
    `RunId is not valid UUID.` where history checks it as it loads the run.
    A batch refuses such an execution in its list with `InvalidArgument`.
    A standalone activity call also admits the forms google/uuid's `Parse`
    accepts, and history then refuses those `Validate` does not. An
    update's first execution run ID is compared as sent, so any text but
    the standard form of that ID gives `NotFound`. A heartbeat reply past
    its limit is timed out unless the sticky queue or identity it would
    store contains NUL. If an earlier command
    fails, the task fails with that command's cause. Otherwise a target
    that does not exist, including a name containing NUL, gives
    `NamespaceNotFound` on the RPC and leaves the task and history
    unchanged. For example, an activity with no ID
    followed by a child in a missing namespace gives
    `BAD_SCHEDULE_ACTIVITY_ATTRIBUTES`; in the opposite order the call
    gives `NamespaceNotFound`. A child start checks the search attribute
    key count before priority and priority before its queue. An activity
    sent with no task queue gives `BAD_SCHEDULE_ACTIVITY_ATTRIBUTES` with
    `taskQueue is not set` before its other checks. A completion whose run
    no longer exists gives `NotFound` naming the workflow and run IDs, and
    one whose run has closed gives `Workflow task not found.`.
25. THE server SHALL preserve opaque bytes and replay accepted history
    unchanged. For example, a zero byte in workflow input survives a start
    and a Keyword with U+0000 in a recorded start survives replay.
26. WHEN a workflow command reuses a timer or activity ID, names an empty
    timer ID, or cancels an activity or Nexus operation that the run cannot
    cancel, THE server SHALL fail the workflow task with v1.32.0's cause
    and text, and the completion call SHALL answer `InvalidArgument` with
    them. For example, a second timer `t` gives `START_TIMER_DUPLICATE_ID`
    with `invalid history builder state for action: add-timer-started-event,
    TimerID: t`, a second activity `a` gives
    `SCHEDULE_ACTIVITY_DUPLICATE_ID`, a cancel of no pending activity gives
    `BAD_REQUEST_CANCEL_ACTIVITY_ATTRIBUTES` with
    `invalid history builder state for action:
    add-activitytask-cancel-requested-event, ScheduledEventID: 7`, and a
    cancel of no pending Nexus operation gives
    `BAD_REQUEST_CANCEL_NEXUS_OPERATION_ATTRIBUTES`. A cancel of an activity
    or operation whose finish is buffered records the cancel request and
    nothing else. WHEN a valid child start names a pending child's workflow
    ID, THE server SHALL admit it under the
    [child workflow ID contract](../v132-child-workflow-ids/requirements.md).
27. WHEN a terminate, cancel, pause or unpause names a run ID, THE server
    SHALL act on that run, closed or not, and on the current run when the
    ID is empty. WHEN a terminate or cancel carries a first execution run
    ID, THE server SHALL act on the current run whatever the run ID says,
    and SHALL answer `NotFound` with `workflow execution not found` when
    the current run's chain did not start with the run that ID names,
    compared as sent. A terminate, pause or unpause of a closed run gives
    `NotFound` with `workflow execution already completed`, before that
    comparison. A cancel of a closed run succeeds and changes nothing, and
    a cancel of an open run is compared before an earlier cancel request
    makes it change nothing. A run ID that names no run gives `NotFound`
    with `workflow execution not found for workflow ID "<id>" and run ID
    "<id>"`. For example, a terminate that names an older, closed run gives
    `workflow execution already completed` and leaves the current run
    running.
28. IF a call takes a lease by workflow ID and finds the selected run
    closed, THEN THE server SHALL confirm it is still current before
    answering or changing it. IF the workflow has a different current run
    or has reserved a successor, THEN THE server SHALL repeat the lookup
    and operation for up to eight attempts in all, without waiting past
    the call's deadline. IF the same closed run is current and has no
    reservation, THEN THE server SHALL keep its answer. IF the run keeps
    changing or the reservation outlasts the retries, THEN THE server
    SHALL return `Unavailable` with `unable to locate current workflow execution`.
    For example, if a workflow continues as new twice while a cancel
    acquires it, the third attempt cancels the third run. A cancel naming
    the first run alone succeeds without changing any run.
29. WHEN a query, either direction of history, or an activity task
    heartbeat, completion, failure or cancellation by ID has an empty
    run ID, THE server SHALL pin the first run it resolves without a
    pending successor reservation. IF publication is pending, THEN THE
    server SHALL retry only the lookup within the same eight attempts and
    return `Unavailable` on exhaustion. For example, a completion by
    activity ID waits for the successor and completes its activity.
30. IF the running workflow selected for signal-with-start or
    update-with-start finishes before accepting the command and is still
    current, THEN THE server SHALL resolve the start again under its reuse
    policy. For example, allowing duplicates starts a new run with the
    signal or update, and the finished run has neither.
31. IF a call targets an explicit run ID that names a reserved
    successor, THEN THE server SHALL retry the same ID within the same
    eight attempts and return `Unavailable` on exhaustion. This applies
    to every call that selects a specific run, including query, history,
    describe, signal, terminate, the admin mutable-state read, update
    polling and activity task calls by ID. For example, history follows
    the ID in a continue-as-new event even if that run closes before the
    next attempt. An unrelated missing ID gives `NotFound`.
