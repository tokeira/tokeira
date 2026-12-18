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

- `projection-visibility` owns the index and the attribute registry. This design
  defines how Text comparisons combine normalized terms and how KeywordList
  predicates test membership.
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
- Divisions written by Temporal's own system workflows (scheduler, worker-deployment
  workflows). Tokeira does not run those as workflows, so nothing of Tokeira's writes a
  division; only a caller's start request can.

## Architecture

### SQL store decisions

**SQL execution errors follow PostgreSQL with pgx.** DSQL speaks the
PostgreSQL dialect. Both Tokeira stores therefore report the error from
Temporal's `postgres12_pgx` plugin for a record in a scalar comparison.
For example, `WorkflowId = ('a','b')` fails with
`ERROR: operator does not exist: character varying = record (SQLSTATE 42883)`.
The pgx message includes the severity, error and SQLSTATE. The lib/pq
message includes a character offset into Temporal's generated SQL. Tokeira
queries a different schema and has no such offset to report
(`common/persistence/sql/sqlplugin/postgresql/plugin.go:23` and `go.mod:35 @ v1.32.0`,
pgx v5.10.0 `pgconn/errors.go:53-55`, lib/pq v1.12.3 `error.go:177-196`).

The type is the PostgreSQL column's SQL name. The workflow status reader
selects `integer`. Activity status is a keyword. The system field mapping
and the generated columns determine the other names
(`common/searchattribute/sadefs/constants.go:231-251,343-350` and
`schema/postgresql/v12/visibility/schema.sql:16-37,44-107 @ v1.32.0`).

| Field | Type in the error |
|---|---|
| Workflow ExecutionStatus | `integer` |
| RunId | `character` |
| Other Keyword fields, including workflow ID and activity status | `character varying` |
| Int, including history length and execution duration | `bigint` |
| Double | `numeric` |
| Bool | `boolean` |
| Datetime | `timestamp without time zone` |

The SQL adapter builds row operands for comparisons and both bounds of a
range (`common/persistence/visibility/store/sql/query_converter.go:143-200,228-249,265-293 @ v1.32.0`).
PostgreSQL spells inequality `<>`. A record in `IN` invokes `=`, and one
in `NOT IN` invokes `<>`. The lower and upper bounds of `BETWEEN` invoke
`>=` and `<=` respectively. For `NOT BETWEEN` they invoke `<` and `>`.

**Text searches use ordered words.** A run with `café crème` matches
`Notes = 'cafe-creme'`. A run with `café au lait crème` matches only when
the query uses a space between `cafe` and `creme`. SQLite quotes each
alternative and joins them with OR
(`common/persistence/sql/sqlplugin/sqlite/query_converter.go:117-148,267-271 @ v1.32.0`).
Its visibility index uses unicode61 with diacritic removal option 2
(`schema/sqlite/v3/visibility/schema.sql:157-163 @ v1.32.0`). Tokeira uses
that rule so non-ASCII words, accents, order and repeated words have the
same meaning in both stores. PostgreSQL uses a `::tsvector` column and
a `::tsquery` expression joined with `|`
(`schema/postgresql/v12/visibility/schema.sql:85 @ v1.32.0`,
`common/persistence/sql/sqlplugin/postgresql/query_converter.go:105-124 @ v1.32.0`).

Only U+0020 separates alternatives. The SQL converter escapes backspace,
tab, line feed and carriage return as `\b`, `\t`, `\n` and `\r` first.
For example a tab between `hello` and `world` gives the phrase `hello tworld`.
Other escapes introduce only word separators
(`common/persistence/visibility/store/sql/query_converter.go:25-34,216-225,265-277 @ v1.32.0`,
`common/persistence/visibility/store/query/util.go:109-118 @ v1.32.0`).
Drop alternatives with no words. The converter refuses a blank literal
(`common/persistence/visibility/store/query/converter.go:702-712 @ v1.32.0`).

**Full-text syntax belongs to the SQL store.** Tokeira answers a Text
comparison that any of Temporal's SQL stores accepts. This avoids requiring callers
to know a backend's expression grammar. For example, SQLite's quoted FTS5
expression can fail on an embedded double quote, while PostgreSQL accepts
it. PostgreSQL's `::tsquery` can fail on `!!!`, while SQLite accepts it
(`common/persistence/sql/sqlplugin/sqlite/query_converter.go:117-148,267-271 @ v1.32.0`,
`common/persistence/sql/sqlplugin/postgresql/query_converter.go:105-124 @ v1.32.0`).
A quote separates words. A wordless nonblank query has no matching phrase.

**NUL separates words in a Text phrase.** For example, `Notes = 'a\0b'`
and the same request with a raw zero byte both match `a b` and exclude
`a x b`. Two backslashes followed by a zero represent a literal backslash
and digit. Tokeira uses the same word rule for queries and stored values.
SQLite's unicode61 tokenizer scans a stored value by length and marks
byte zero as a separator (`lib/sqlite_darwin_arm64.go:224076-224085,224125-224130,224233-224237,230441-230462`
in `modernc.org/sqlite` v1.51.0).

The parser decodes `\0` to the same byte as a raw NUL
(`token.go:764-807` and `dependency/sqltypes/value.go:353-374` in
`github.com/temporalio/sqlparser` v0.1.0). Temporal accepts the nonblank
string and embeds that byte in quoted SQL
(`common/persistence/visibility/store/query/converter.go:702-712 @ v1.32.0`,
`common/persistence/visibility/store/sql/query_converter.go:25-34,216-225,265-277 @ v1.32.0`,
`common/persistence/visibility/store/query/util.go:60-62,109-118 @ v1.32.0`).

- MySQL can execute this query. Its converter puts the literal inside
  `MATCH ... AGAINST`. Count has no arguments and uses `COM_QUERY`. List
  binds the page size and uses `COM_STMT_PREPARE` because the visibility
  store disables parameter interpolation
  (`common/persistence/sql/sqlplugin/mysql/query_converter.go:113-142,179-234 @ v1.32.0`,
  `common/persistence/sql/sqlplugin/mysql/visibility.go:232-234,267-276 @ v1.32.0`,
  `common/persistence/sql/sqlplugin/mysql/session/session.go:152-161,176-180 @ v1.32.0`,
  `src/database/sql/sql.go:1786-1809` in Go 1.26.8). For both commands the
  driver copies the entire SQL string after the command byte and writes the
  payload length in the packet header. The closing quote reaches MySQL
  even with a zero byte in the literal (`connection.go:206-212,397-416`
  and `packets.go:126-147,448-466` in `github.com/go-sql-driver/mysql` v1.9.3,
  pinned in `go.mod:27 @ v1.32.0`).
- SQLite places the literal inside the FTS expression
  (`common/persistence/sql/sqlplugin/sqlite/query_converter.go:117-148,267-271 @ v1.32.0`).
  The driver prepares a zero-terminated SQL string (`conn.go:627-628` in
  `modernc.org/sqlite` v1.51.0). The string ends before the closing quote.
- PostgreSQL receives the literal inline in the cast to `tsquery`
  (`common/persistence/sql/sqlplugin/postgresql/query_converter.go:105-124,135-139,183-209 @ v1.32.0`).
  The pgx driver (`common/persistence/sql/sqlplugin/postgresql/driver/pgx.go:20-27 @ v1.32.0`)
  appends a zero terminator to the SQL in Parse and Query messages
  (`pgproto3/parse.go:57-73` and `pgproto3/query.go:33-37` in pgx v5.10.0).
  PostgreSQL reads only through the first zero and checks the remaining
  message layout (`PostgresMain`, `pq_getmsgstring` and `pq_getmsgend` in
  PostgreSQL 14.20). The suffix cannot reach the parser as part of the literal.

**Absence and KeywordList follow PostgreSQL.** Both Text comparisons leave
a missing attribute unknown, including under negation. This preserves the
same missing-field rule across types. SQLite's `rowid NOT IN` includes
absence. PostgreSQL negates the match on the column and tests whole list
elements using JSON containment, preserving case and spaces
(`common/persistence/sql/sqlplugin/sqlite/query_converter.go:37-148 @ v1.32.0`,
`common/persistence/sql/sqlplugin/postgresql/query_converter.go:54-124,212-246 @ v1.32.0`).

**Decision to refuse NUL on receipt.** Tokeira refuses U+0000 in request
values destined for DSQL text. For example, a start with `"a\u0000b"` as
the JSON value of a Keyword named Owner returns `INVALID_ARGUMENT` with
`invalid value for search attribute Owner of type Keyword: value must not contain the NUL character (U+0000).`
The caller can remove the character and retry. Accepting the request
could commit a run whose visibility update can never be written.

NUL is valid UTF-8, encoded as the single byte `0x00`. Temporal accepts
it in strings. Its search attribute validator checks for invalid UTF-8
after decoding each string or list element
(`common/searchattribute/sadefs/encode_value.go:62-90 @ v1.32.0`,
`common/searchattribute/validator.go:155-169 @ v1.32.0`).
MySQL, SQLite and Elasticsearch can hold the value. With PostgreSQL the
request succeeds and the later visibility write to JSONB fails. The
visibility task retries and reaches the dead-letter queue under the
default policy
(`service/history/visibility_queue_task_executor.go:216-233 @ v1.32.0`,
`common/persistence/sql/sqlplugin/postgresql/visibility.go:54-70,163-179 @ v1.32.0`,
`schema/postgresql/v12/visibility/schema.sql:33 @ v1.32.0`,
`service/history/queues/executable.go:367-384,613-620 @ v1.32.0`,
`common/dynamicconfig/constants.go:2860-2869 @ v1.32.0`).

DSQL refuses the same character with both client and server encoding set
to UTF8. The driver sends `client_encoding=UTF8`. A connection setting
cannot make NUL storable. Every other UTF-8 character can be stored.

| DSQL expression | SQLSTATE | Diagnostic |
|---|---|---|
| `chr(0)` | `54000` | `null character not permitted` |
| `E'a\x00b'` | `22021` | `invalid byte sequence for encoding "UTF8": 0x00` |
| `U&'a\0000b'` | `42601` | `invalid Unicode escape value` |

Only incoming values destined for text columns need this check.
A workflow start or schedule with NUL in a search attribute name receives
the usual missing mapping error. No such name can be registered, so the
edge answers without a database read
(`common/namespace/namespace.go:365-373 @ v1.32.0`,
`service/frontend/workflow_handler.go:3641-3656,3971-3978,4649-4669 @ v1.32.0`). The edge checks
string values after decoding, so the JSON string `"a\\u0000b"` retains
its literal backslash. A direct refusal names the field.

A namespace name containing NUL cannot be registered. For example, after
authorization, `DescribeWorkflowExecution` for `ns\0` returns
`NamespaceNotFound` without reading the store. The name length check
precedes authorization. Only registration stores the name and checks for
NUL after the global flag and retention period, before the first name lookup
(`common/rpc/interceptor/namespace_validator.go:111-137,280-286 @ v1.32.0`,
`service/frontend/fx.go:294-305 @ v1.32.0`,
`service/frontend/namespace_handler.go:102-123,189-196,246 @ v1.32.0`).

Nexus HTTP gives its own missing-namespace response. For example,
`/namespaces/ns%00/` in an operation path gives HTTP 404 without a
store read (`service/frontend/nexus_handler.go:369-380 @ v1.32.0`).

The kernel matches the started task and pause state before it reaches any
command. A stale task gives `Workflow task not found.` even if its child
names a missing namespace
(`service/history/api/respondworkflowtaskcompleted/api.go:202-219 @ v1.32.0`).
A command resolves its target namespace before attribute validation.
A name containing NUL gives `NamespaceNotFound` without changing history
(`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:985-990,1161-1167,1274-1279 @ v1.32.0`).
An invalid command instead fails the workflow task and schedules its
replacement together. In a command's search attributes v1.32.0 refuses
only too many keys; it accepts a NUL value. So the kernel checks the
values the command supplies for NUL last, as it checks names. That check
keeps the cause and context v1.32.0 gives a refused search attribute:
`BAD_SEARCH_ATTRIBUTES`, and for a child its workflow ID, type and namespace.
Continue-as-new names the effective type and queue. Upsert returns the
value error directly
(`service/history/api/command_attr_validator.go:355-366,402-452,489-546 @ v1.32.0`,
`common/searchattribute/validator.go:79-91,155-170 @ v1.32.0`).
Error text prints a type name as it is and a queue as protobuf text, so
a NUL in a queue name prints as `\x00`
(`service/history/api/command_attr_validator.go:405-456,543-546 @ v1.32.0`).

A child start checks priority after the search attribute key count and
before normalizing its queue. For example, a negative priority key with a
NUL in a Keyword value or in the queue gives
`BAD_START_CHILD_EXECUTION_ATTRIBUTES` with `priority key can't be negative`.
An activity checks the queue first and priority before timeouts. A wire
activity has no default queue: a missing queue gives `taskQueue is not set`
and an empty name gives `missing task queue name`, as in v1.32.0. An
activity built through the Rust API still takes the workflow's queue when
it names none, since no Temporal SDK reaches that path. A bad
priority fails the task with `BAD_SCHEDULE_ACTIVITY_ATTRIBUTES`. Continue-as-new
checks its queue before timeouts and search values and has no priority field
(`service/history/api/command_attr_validator.go:117-130,413-452,529-546 @ v1.32.0`,
`chasm/lib/activity/validator.go:54-77,101-128 @ v1.32.0`,
`common/tqid/task_queue_validator.go:73-147 @ v1.32.0`,
`common/priorities/priority_util.go:10-18,51-61 @ v1.32.0`,
`proto/upstream/temporal/api/command/v1/message.proto:158-193`).
The kernel checks an activity, child, continue-as-new, upsert, timer start,
or cancel or signal of another run for NUL, search values included, only
after the last check v1.32.0 makes on the command: the pending limit, the
payload sizes or a duplicate timer. A signal's input size follows its
pending limit, so a NUL target at that limit answers the limit
(`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:513-522,1006-1008,1091-1114,1243-1246,1294-1306,1354-1376 @ v1.32.0`,
`service/history/workflow/mutable_state_impl.go:5388-5405 @ v1.32.0`).
A timer cancel stores nothing, and no stored timer holds NUL, so it gets
v1.32.0's missing-timer answer, for example
`invalid history builder state for action: add-timer-canceled-event, TimerID: t`
(`service/history/workflow/mutable_state_impl.go:85-86,5477-5501 @ v1.32.0`).
A command the run's state refuses fails the workflow task, as in
v1.32.0, and the completion call answers `InvalidArgument` with the cause
and its text. A timer ID already in use gives `START_TIMER_DUPLICATE_ID`
with `invalid history builder state for action: add-timer-started-event,
TimerID: t`. An activity ID already in use gives
`SCHEDULE_ACTIVITY_DUPLICATE_ID` with `invalid history builder state for
action: add-activitytask-scheduled-event, ActivityID: a`, after the
activity's input size and pending limit. An empty timer ID gives
`TimerId is not set on StartTimerCommand.` or
`TimerId is not set on CancelTimerCommand.`. An activity cancel needs a
positive scheduled event ID, or it gives
`ScheduledEventId is not set on RequestCancelActivityTaskCommand.`. One
that names no pending activity, or one already cancel requested, gives
`BAD_REQUEST_CANCEL_ACTIVITY_ATTRIBUTES` with `invalid history builder
state for action: add-activitytask-cancel-requested-event,
ScheduledEventID: 7`. A Nexus cancel that names no pending operation gives
`BAD_REQUEST_CANCEL_NEXUS_OPERATION_ATTRIBUTES` with `requested
cancelation for a non-existing or already completed operation with
scheduled event ID of 7`, and a second cancel gives `cancelation was
already requested for an operation with scheduled event ID 7`. An activity
or operation whose finish is buffered while the task runs still takes the
cancel: history records the cancel request and nothing else
(`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:513-559,677-697,778-794,922-946 @ v1.32.0`,
`service/history/api/command_attr_validator.go:153-158,165-177,190-195 @ v1.32.0`,
`service/history/workflow/mutable_state_impl.go:85-86,4195-4211,4623-4656,5388-5405 @ v1.32.0`,
`components/nexusoperations/workflow/commands.go:255-323 @ v1.32.0`).
A child workflow ID already in use is the exception, stated next.

**A child workflow ID already in use.** v1.32.0 keys a run's pending
children by their initiated event, has no such check, and records both
initiated events. The second child's start task then starts the ID with
the command's reuse policy. Under most policies it meets the running
child and records `StartChildWorkflowExecutionFailed` with
`WORKFLOW_ALREADY_EXISTS`, and schedules a workflow task unless one is
pending. Under `TERMINATE_IF_RUNNING` the start task, holding the
parent's lock, has the start terminate the pending child and start the
second one, then records the second child's Started event. The first
child's close waits for that lock, so the parent's history normally reads
the second initiated event, the second child's Started, then the first
child's termination. The termination carries the reason
`TerminateIfRunning WorkflowIdReusePolicy`, the details
`terminated by new runID: <run ID>` and the identity `history-service`.
Within `history.workflowIdReuseMinimalInterval` (1 s by default) of the
pending child's start, the start answers a transient `ResourceExhausted`
with cause `BUSY_WORKFLOW` and the task retries. A start task whose parent
has closed and whose child has not started records nothing
(`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1243-1262 @ v1.32.0`,
`service/history/workflow/mutable_state_impl.go:6351-6379 @ v1.32.0`,
`service/history/transfer_queue_active_task_executor.go:824-828,864-886,1113-1166,1408-1431,1585-1610,1674-1711 @ v1.32.0`,
`service/history/api/startworkflow/api.go:122-124 @ v1.32.0`,
`service/history/api/workflow_id_dedup.go:167-234,260-272 @ v1.32.0`,
`common/dynamicconfig/constants.go:3066-3069 @ v1.32.0`,
`common/util.go:302-321 @ v1.32.0`).

Tokeira's stored state keys a run's pending children by workflow ID and
cannot hold two. The kernel records the second initiated event, keeps the
start out of the pending children, and the start never leaves the kernel.
For the rest of the batch the start counts toward the child limit, and a
cancel of the same workflow ID is refused as for any child the batch
initiated. Once the completion has written everything else, including a
task it scheduled or started, the kernel records the failure with
`WORKFLOW_ALREADY_EXISTS` as any external event is recorded: buffered
while a task is started, appended otherwise. It then schedules a workflow
task unless one is pending. A completion that closes the run records no
failure. Tokeira records this failure whatever the reuse policy, so under
`TERMINATE_IF_RUNNING` the pending child keeps running and the second
start fails. It records the failure too when the first child has closed
and the parent has not yet recorded it, where v1.32.0 could start the
second child. When two starts of a new workflow ID come in one batch,
Tokeira records the second start's failure before the first child's
Started event. Temporal v1.32.0 normally records Started first because
the start task holds the parent's lock while starting the child and
recording Started. If the start succeeds but the call returns a transient
error, the task retries and the other start can record its failure first
(`service/history/transfer_queue_active_task_executor.go:824-830,1095-1166 @ v1.32.0`).

Tokeira matches a child's events by initiated event ID and workflow ID.
A child's outcome retires only the pending child it names.
In replay, a start whose workflow ID a pending child still holds waits
beside that child: its failure drops it, and the holder's outcome makes
the earliest waiting start pending. That start is one the run accepted
because the holder's outcome had arrived while the task ran, buffered and
written after the task's commands. Any refused start in the same batch
follows the accepted one, and a start refused in an earlier batch has its
failure written before the holder's outcome, since the flush writes
failures before outcomes.

A reset keeps each refused start that has no outcome in the copied
prefix. For example, the failure may be buffered while a task started
inline is running, and the reset may go back to that task. Tokeira
reapplies a start failure once if it matches a pending child or one of
those refused starts. Because Tokeira keys pending children by workflow
ID, a refused start has no start task to regenerate. For each refusal still
unanswered after reapply, Tokeira records `WORKFLOW_ALREADY_EXISTS` in
the reset batch immediately after scheduling the new workflow task.

Temporal v1.32.0 holds each unanswered initiation in the copied prefix
as a pending child and regenerates its start task
(`service/history/workflow/mutable_state_impl.go:6386-6413 @ v1.32.0`,
`service/history/ndc/state_rebuilder.go:141 @ v1.32.0`,
`service/history/workflow/task_refresher.go:501-538 @ v1.32.0`).
That task first tries to reconnect. The latest run for the child ID
must name this workflow ID as its parent. Its parent run must be this
run's original run or have the same original run as this run
(`service/history/transfer_queue_active_task_executor.go:1207-1242 @ v1.32.0`).
When both checks pass, the task records `ChildWorkflowExecutionStarted` for this initiation
with the child chain's first run ID. This applies whether the latest run
is running or closed, under every reuse policy. Otherwise the task
attempts a start under the usual conflict and reuse policies
(`service/history/ndc/workflow_resetter.go:562-566 @ v1.32.0`,
`service/history/transfer_queue_active_task_executor.go:1041-1112,1179-1245,1374-1405,1697-1711 @ v1.32.0`,
`service/history/api/workflow_id_dedup.go:48-236,260-272 @ v1.32.0`).

Tokeira requires both IDs on reapply because event numbers restart in
each run. A failure for child B at initiated event 7 in a later run
must not answer child A's start at event 7 in this run. Temporal v1.32.0
looks up the pending child by initiated event ID alone, so it applies
that failure to A
(`service/history/ndc/workflow_resetter.go:801-824,867-875,1252-1346 @ v1.32.0`).

The deprecated reapply type `NONE` excludes only signals and updates.
Excluding every type, including Nexus and the deprecated cancel request,
skips the base's history after the fork and all later runs. The base is
then the last run visited. If it is current, the reset still reapplies
eligible child events and `WorkflowExecutionOptionsUpdated` from its
termination batch. For example, terminating the current base fails an
in-flight workflow task and flushes a buffered child completion. The
reset records the completion and retires the child. If a later run is
current, its termination batch contributes nothing
(`service/history/api/resetworkflow/api.go:233-259 @ v1.32.0`,
`service/history/ndc/workflow_resetter.go:179-203,698-711,730-734,949-1013,1038-1102,1380-1391 @ v1.32.0`,
`service/history/workflow/util.go:27-51,98-125 @ v1.32.0`).

A system Nexus signal-with-start checks search attributes and priority
as v1.32.0 does (`chasm/lib/workflow/validator.go:210-219 @ v1.32.0`).
That validator checks search attributes, priority and links, never the
version override. Checking the override
for text that dispatch cannot store is Tokeira's storage check, placed
after those.

The frontend checks a completion's own fields before history reads the
task: the identity length, then the shape of the deployment options. A NUL
binary checksum beside versioned options with no deployment name gives the
deployment options error
(`service/frontend/workflow_handler.go:1205-1240,6600-6636 @ v1.32.0`).
History then loads the run and matches the task. A completion whose run is
gone gives `NotFound` with
`workflow execution not found for workflow ID "<id>" and run ID "<id>"`
(`service/history/api/respondworkflowtaskcompleted/api.go:132-150 @ v1.32.0`,
`common/persistence/execution_manager.go:474-481 @ v1.32.0`).
A Tokeira run is keyed by its run key, so the edge writes the workflow and
run IDs into the task token it issues and reads them back for this answer.
A token issued before carries neither ID and gives the words before them.
A query held for a task is keyed by the task its token names, not by the
token's bytes. A forwarded start binds the query on the owner while the
polling node encodes the bytes the worker returns, and a node of the
earlier release writes no IDs, so either encoding answers the query.
A closed run, or a task that no longer matches, gives
`Workflow task not found.`. The pause, version and page checks follow
(`service/history/api/respondworkflowtaskcompleted/api.go:201-291 @ v1.32.0`).

Only then does history check the command order, before any command. A
close command that is not last gives `invalid command sequence: [...],
command ... must be the last command.` with nothing persisted, even when an
earlier command names a missing namespace
(`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:168-175 @ v1.32.0`,
`service/history/api/command_attr_validator.go:637-690 @ v1.32.0`).
History reads each command by its declared type and that type's attributes.
A command of type `COMMAND_TYPE_UNSPECIFIED` is no known type, so the
sequence check answers `unknown command type: COMMAND_TYPE_UNSPECIFIED`.
A declared type whose attributes are absent or of another type fails the
task with that type's cause and text, for example
`BAD_START_TIMER_ATTRIBUTES` with
`StartTimerCommandAttributes is not set on StartTimerCommand.`
(`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:289-345 @ v1.32.0`,
`service/history/api/command_attr_validator.go:56-470 @ v1.32.0`,
`components/nexusoperations/workflow/commands.go:43-50,249-256 @ v1.32.0`).
A close command keeps its own type in that sequence check whatever its
attributes say. When events are buffered, a close command with missing or
invalid attributes gives `UNHANDLED_COMMAND`, as v1.32.0 checks buffered
events first
(`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:801-803,856-858,952-954,1047-1049 @ v1.32.0`).

**Decision on a child start without attributes.** v1.32.0 sets the parent
namespace on the missing attributes before validating them, which
dereferences nil
(`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1168-1169 @ v1.32.0`).
The panic is recovered as an `Internal` error
(`common/rpc/interceptor/service_error_interceptor.go:71 @ v1.32.0`), so that
answer is an artefact of the panic, not a rule. Tokeira gives the cause and
text it gives every other declared type: `BAD_START_CHILD_EXECUTION_ATTRIBUTES`
and `StartChildWorkflowExecutionCommandAttributes is not set on
StartChildWorkflowExecutionCommand.`.

**Decision to refuse a completion's own NUL text after the command order.**
v1.32.0 stores a completion's binary checksum, build ID, deployment version,
sticky queue and worker identity without checking for NUL. DSQL cannot
store them. Tokeira refuses such a value with `InvalidArgument` naming the
field, for example
`BinaryChecksum must not contain the NUL character (U+0000).`, at the point
where v1.32.0 makes its last refusal on the request: after the command
order. The edge finds both answers on receipt and passes the first to the
kernel as data. The kernel raises it after the task match and the pause
check, so a stale retry carrying `binary_checksum="a\u0000"` gives
`Workflow task not found.`, and nothing is committed. A heartbeat reply past
its limit records no completed event. v1.32.0 times the task out, stores only
the request's sticky queue, and answers `NotFound` with
`workflow task heartbeat timeout`
(`service/history/api/respondworkflowtaskcompleted/api.go:304-365,768-774 @ v1.32.0`).
Tokeira binds the worker's identity to that queue. So on that path it refuses
only a NUL in the sticky queue or in the identity, and only when the timeout
would record them. A NUL checksum, build ID or deployment version is not
stored there, so the timeout answers. A reply to a query-only task stores
nothing, so it carries no such refusal.

A target namespace lookup is a read before the commit. The edge looks up
each target in command order and stops at the first miss. The miss takes
that command's place, and the kernel refuses it only when it reaches that
place. So an earlier command's failure answers first, and otherwise nothing
is committed
(`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:168-185,985-990,1161-1167,1274-1279 @ v1.32.0`).
A deleted namespace is still a namespace. v1.32.0's registry keeps deleted
entries, so history records the command
(`common/namespace/nsregistry/registry.go:558-570 @ v1.32.0`). Its transfer
task then proceeds as for any namespace; only a namespace the registry no
longer holds gives `NAMESPACE_NOT_FOUND`
(`service/history/transfer_queue_active_task_executor.go:692-709,2001-2032 @ v1.32.0`).
Tokeira likewise records the command. Authorization, the scoped worker
check and the legacy namespace check cover every target before any history
check, so they answer even beside an invalid command order or a stale task.

A request to cancel or signal another run checks its run ID after the
workflow ID and before the signal name, with google/uuid's rule: 36
characters with hyphens, the same in braces or after a `urn:uuid:` prefix
in any case, or 32 hex digits. Any other value fails the task with that
command's cause, for example `BAD_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_ATTRIBUTES`
with `Invalid RunId set on RequestCancelExternalWorkflowExecutionCommand.
WorkflowId=target RunId=abc Namespace=`. A signal then needs a name, or it
fails with `SignalName is not set on SignalExternalWorkflowExecutionCommand.
WorkflowId=target Namespace= RunId=`
(`service/history/api/command_attr_validator.go:285-293,334-345 @ v1.32.0`,
google/uuid v1.6.0 `Validate`).

Every call that names a run reads its run ID with `Validate` before it
loads the run, and an empty ID names the current run. A call whose
frontend checks the execution refuses any other value with
`Invalid RunId.`. `DescribeMutableState` is one: it checks that the
execution is set, then its workflow ID, then its run ID, before any lookup
(`service/frontend/admin_handler.go:440 @ v1.32.0`). The calls the
frontend passes on unchecked are refused by history as it loads the run,
with `RunId is not valid UUID.`: the workflow activity calls by ID, the
activity pause, unpause, reset and options calls,
`PollWorkflowExecutionUpdate` and `UpdateWorkflowExecutionOptions`. A
batch sends each execution it lists, as listed, through that item's call,
which refuses a bad run ID in the frontend or, for the activity unpause,
reset and options batches and the workflow options batch, in history. The
batch keeps only the item's outcome, so Tokeira refuses such an item with
`InvalidArgument`. A
standalone activity call is first read with google/uuid's `Parse`, which
also takes a 38-character form between any two characters, not only
braces. History then validates it as it loads the execution, so
`x<uuid>y` gets `RunId is not valid UUID.` and changes nothing. The one
run ID no call validates is an update's `first_execution_run_id`: history
compares it, as sent, with the first run ID it stores, so anything other
than that ID's standard form gives `NotFound` with
`workflow execution not found`
(`service/frontend/validators.go:15-28 @ v1.32.0`,
`service/worker/batcher/activities.go:255-300 @ v1.32.0`,
`service/history/workflow/cache/cache.go:224-235,435-437 @ v1.32.0`,
`service/history/chasm_engine.go:1179-1230 @ v1.32.0`,
`service/history/handler.go:277,404,455,506 @ v1.32.0`,
`chasm/lib/activity/validator.go:339-342 @ v1.32.0`,
`service/history/api/updateworkflow/api.go:109-111 @ v1.32.0`,
`service/history/consts/const.go:55 @ v1.32.0`).

**Decision on a target run ID in another form.** v1.32.0 accepts a target
run ID in any form google/uuid accepts: upper case, in braces, after
`urn:uuid:`, or as 32 hex digits. It records the ID as sent, and its SQL
store reads it as the same 16 bytes, so the same run is cancelled or
signalled
(`service/history/historybuilder/event_factory.go:628-631,709-712 @ v1.32.0`,
`common/persistence/sql/execution.go:214-221 @ v1.32.0`,
`common/primitives/uuid.go:19-25 @ v1.32.0`). Tokeira stores a run ID as a
UUID. It reaches the same run with the same result, but its history and
error text give the ID in the standard form:
`{0A1B2C3D-4E5F-6071-8293-A4B5C6D7E8F9}` reads back as
`0a1b2c3d-4e5f-6071-8293-a4b5c6d7e8f9`. Keeping the text as sent would mean
storing a second copy of every target run ID, for forms the server never
issues. A run ID on any other call is read the same way: each form
`Validate` takes names the same run, and Tokeira keeps the parsed UUID.
History returns that error before it answers queries, so the edge holds
query answers until the transition shows whether the task was handled
(`service/history/api/respondworkflowtaskcompleted/api.go:442-451,768 @ v1.32.0`).

**Decision on the run a call acts on.** v1.32.0 loads the run a request
names, closed or not, and the current run when the run ID is empty, a
closed current run included. A terminate or cancel that carries a first
execution run ID loads the current run whatever the run ID says, and the
frontend never checks that ID. Under the run's lock, a terminate answers
`NotFound` with `workflow execution already completed` for a closed run,
then `workflow execution not found` when the run's chain did not start
with the run the ID names, compared as sent, and only then checks the
parent. A cancel succeeds and changes nothing for a closed run, then
makes the same comparison, then checks the parent, and then succeeds and
changes nothing if a cancel was already requested
(`service/history/api/terminateworkflow/api.go:31-60 @ v1.32.0`,
`service/history/api/requestcancelworkflow/api.go:29-81 @ v1.32.0`,
`service/history/api/consistency_checker.go:186-198,229-272 @ v1.32.0`,
`service/frontend/workflow_handler.go:2239-2269,2443-2481 @ v1.32.0`,
`service/history/consts/const.go:51,55 @ v1.32.0`). When the current run
it loaded has closed, v1.32.0 reads the current run again under the lock.
Tokeira passes the first execution run ID as sent to the kernel, which
compares it with the stored first run ID in its standard form in the
transition that acts on the run. A run stored without a first run ID
began its own chain. Signal-with-start names no run and acts on the
current run. A run ID that names no run gives `NotFound` with
`workflow execution not found for workflow ID "<id>" and run ID "<id>"`,
with the run ID in its standard form
(`common/persistence/execution_manager.go:474-481 @ v1.32.0`).

**A call that finds the current run closed checks the pointer again.**
For example, if a workflow continues as new between a cancel's lookup
and its transition, the cancel follows the successor. If the workflow
finishes without a successor, the cancel succeeds and changes nothing.
A request that names a specific run stays with it.

The check applies when history receives an empty run ID for the lease.
This includes terminate, cancel, pause, unpause, signal, update, workflow
options, sticky queue reset, delete, reset and describe. It also includes
pause, unpause, reset and options for activities within a workflow
(`service/history/api/update_workflow_util.go:14-34 @ v1.32.0`,
`service/history/api/pauseworkflow/api.go:38-56 @ v1.32.0`,
`service/history/api/unpauseworkflow/api.go:38-56 @ v1.32.0`,
`service/history/api/signalworkflow/api.go:34-57 @ v1.32.0`,
`service/history/api/updateworkflow/api.go:74-90,109-125 @ v1.32.0`,
`service/history/api/updateworkflowoptions/api.go:47-61 @ v1.32.0`,
`service/history/api/resetstickytaskqueue/api.go:26-43 @ v1.32.0`,
`service/history/api/deleteworkflow/api.go:25-52 @ v1.32.0`,
`service/history/api/resetworkflow/api.go:56-73,86-116 @ v1.32.0`,
`service/history/api/describeworkflow/api.go:77-88 @ v1.32.0`,
`service/history/api/pauseactivity/api.go:26-38 @ v1.32.0`,
`service/history/api/unpauseactivity/api.go:26-42 @ v1.32.0`,
`service/history/api/resetactivity/api.go:24-38 @ v1.32.0`,
`service/history/api/updateactivityoptions/api.go:56-66 @ v1.32.0`).

Query and both directions of history fill in an empty run ID before
taking the lease, as do activity task heartbeat, completion, failure and
cancellation by ID. Tokeira reads the published pointer and any
reservation in one statement or under one lock. While publication is
pending, only the lookup repeats. These calls stay with the first run
they resolve, even if it closes. History page tokens keep that run ID
(`service/history/api/queryworkflow/api.go:52-73 @ v1.32.0`,
`service/history/api/consistency_checker.go:97-111 @ v1.32.0`,
`service/history/workflow/cache/cache.go:451-485 @ v1.32.0`,
`service/history/api/get_workflow_util.go:43-67,307-315 @ v1.32.0`,
`service/history/api/getworkflowexecutionhistory/api.go:155-165,273-286 @ v1.32.0`,
`service/history/api/getworkflowexecutionhistoryreverse/api.go:44-51,83-92 @ v1.32.0`,
`service/history/api/activity_util.go:26-40 @ v1.32.0`,
`service/history/api/consistency_checker.go:187-198 @ v1.32.0`).

Update polling and the admin mutable-state read also check the selected
run. A poll waits on the update it found under that lease, even if the
workflow later moves. Signal-with-start and update-with-start check the
current run before deciding whether a request is a duplicate or may
start a run. For example, a signal-with-start can signal a successor
that has just become current without starting another run. If the
selected run finishes before accepting the signal or update and no
successor replaces it, the bounded start loop applies the reuse policy
again. Allowing duplicates starts a new run, while rejecting duplicates
refuses the start
(`service/history/api/pollupdate/api.go:29-47,64-77 @ v1.32.0`,
`service/history/api/describemutablestate/api.go:33-65 @ v1.32.0`,
`service/history/api/signalwithstartworkflow/api.go:35-52,78-85 @ v1.32.0`,
`service/history/api/signalwithstartworkflow/signal_with_start_workflow.go:41-75 @ v1.32.0`,
`service/history/api/multioperation/api.go:189-232,286-300 @ v1.32.0`).

Only an attempt that changed nothing can follow a successor. A closed
refusal, a closed cancel and a duplicate signal all qualify. A signal
ID belongs to its run. If the successor reuses that ID and replaces
the workflow's receipt, the closed predecessor's signal event still
confirms a duplicate pinned to that run
(`service/history/api/signalworkflow/api.go:42-57,87-90,115-122 @ v1.32.0`,
`service/history/workflow/mutable_state_impl.go:2511-2530 @ v1.32.0`).
Delete checks before removing a closed run and stays with a run it
terminated itself. Reset can check a closed base twice at the edge,
once before validation and again after a publication conflict. Between
those checks the runtime compares the expected current run and fences
publication against the pointer and the participants' versions.

**Decision on a reserved successor.** A reservation counts as a change
of current run. Temporal
submits a close and its new run together. If the write fails, the task
completion returns an error
(`service/history/api/respondworkflowtaskcompleted/api.go:643-663,673-710 @ v1.32.0`).
Tokeira can also commit the close with a reservation when the pair
exceeds the store's transaction limit. This keeps the chosen successor
recoverable for continue-as-new, retry and cron. The pointer still
names the closed run until publication. The lookup reads the
pointer and its reservation in one snapshot, so it sees the successor
whether publication has happened or not. Only the published run can
be loaded. For example, a cancel retries while a reservation is pending
and can never succeed as a no-op on that predecessor.

An explicit run ID stays fixed through publication. For example, a
client can read the predecessor's continue-as-new event and request
history for its `new_execution_run_id` before the successor is readable
(`proto/upstream/temporal/api/history/v1/message.proto:255-257`).
The lookup checks for a published run first, so a run that publishes
and closes between attempts stays reachable by ID. On a miss it checks
for a matching reservation in the same snapshot. This prevents a false
`NotFound` if publication removes the reservation between the two checks.
Tokeira retries a reserved ID and answers `Unavailable` if publication
outlasts the budget. This keeps the close recoverable without telling
a client that the promised run does not exist. An unrelated missing ID
still gives `NotFound`.

**A client call can reach history eight times.** When the current run
changes, the history lease returns `Unavailable` with
`unable to locate current workflow execution`. Each of three nested
policies allows two attempts. Each outer retry gives the inner policies
a fresh budget. For example, two moves let the history client try again
and the third lookup can succeed
(`service/history/api/consistency_checker.go:236-272 @ v1.32.0`,
`service/history/consts/const.go:29-30 @ v1.32.0`,
`service/history/api/retry_util.go:12-18 @ v1.32.0`,
`common/rpc/interceptor/retry.go:29-43 @ v1.32.0`).

| Layer | Initial delay | Maximum interval | Source |
|---|---|---|---|
| History handler | 50 ms | 10 s | `service/history/fx.go:264-268 @ v1.32.0`, `service/fx.go:44,159-180 @ v1.32.0`, `common/util.go:55-56,225-227 @ v1.32.0` |
| Frontend history client | 50 ms | 10 s | `common/resource/fx.go:328-334 @ v1.32.0`, `common/util.go:45-46,179-181,192-202,338-369 @ v1.32.0`, `service/frontend/fx.go:931,962-972 @ v1.32.0` |
| Frontend handler | 200 ms | 1 s | `service/frontend/fx.go:320,386-391 @ v1.32.0`, `common/util.go:51-53,217-222 @ v1.32.0` |

The seven delays before jitter are 50, 50, 50, 200, 50, 50 and 50 ms.
Each policy starts at exponent zero, so its coefficient of two never
increases the only delay. Its one-minute expiration must allow the full
initial interval. Jitter then selects a whole number of nanoseconds
uniformly from 40 ms up to 50 ms or from 160 ms up to 200 ms, excluding
the upper limit. The draw is independent of workflow identities. If the
delay would pass the call's deadline, that layer returns the last error
without waiting. The enclosing layer draws its own delay. For example,
with 45 ms left, history can decline a 48 ms wait and the history client
can still wait 42 ms and try again
(`common/backoff/retrypolicy.go:19-22,81-101,141-184,227-232 @ v1.32.0`,
`common/backoff/retry.go:63-100 @ v1.32.0`).

| Incoming value | Where it reaches text |
|---|---|
| Namespace, workflow, child and external target IDs, activity and timer IDs, request IDs | Execution keys, deduplication, dispatch and timers |
| Workflow and activity types, schedule IDs and the caller's workflow pause reason | Visibility columns and server-managed keywords |
| Normal and sticky queues, sticky worker identity, deployment, version and build IDs | Dispatch, worker provenance and visibility |
| Workflow rule IDs, compute scaling names and provider endpoints | Rule keys and worker compute actions |
| Search attribute names, Keyword, KeywordList and Text | Registry, keyword cells and word index |

Batch job IDs and explicit targets stay in memory. An invalid version
override fails each affected item when it runs
(`service/worker/batcher/workflow.go:246-254 @ v1.32.0`,
`service/worker/batcher/activities.go:780-791 @ v1.32.0`).
Scheduled starts validate the action before saving it. Worker heartbeats,
payloads, memos, worker failure reports and stored history keep their
bytes. Replay and the projector do not run admission checks.

**Queries assume no stored value contains NUL.** For example,
`Tags IN ('a','b\0')` has the same matches as `Tags IN ('a')`.
The result is the one a store would give if it compared UTF-8 bytes
in order and held no value containing NUL.
Equality and prefix tests with such a literal match no value. The
converter drops impossible list members after type checking.

Ordered Keyword comparisons use UTF-8 byte order. The prefix before the
first NUL sorts below the literal. Every stored extension of that prefix
sorts above it because its next byte is greater than zero. Thus
`Owner > 'a\0x'` and `Owner >= 'a\0x'` both mean `Owner > 'a'`.
Both `<` and `<=` become `<=` on the prefix. The two bounds of a range
follow the same rule independently. For example, `Owner BETWEEN 'a\0' AND 'b\0'`
includes `ab` and `b` and excludes `a`. An absent attribute stays unknown
even under negation. Both stores use the same expression and no NUL reaches
a DSQL parameter. Batch queries use the same list operation. Text phrases
retain the word separator rule above.

### Departures from Temporal's mechanism

| `1.32.0` mechanism | Tokeira mechanism | Effect on the query |
|---|---|---|
| Temporal parses MySQL syntax before converting expressions (`common/persistence/visibility/store/query/converter.go:238-254,326-354 @ v1.32.0`). | One recursive-descent parser builds the expression tree used by the converter. | Both stores use the same grammar and field validation. |
| A missing search attribute is SQL `NULL` in `executions_visibility`. | A missing attribute has no cell for the current run version. | Both stores preserve SQL's three-valued logic. For example, `NOT (CustomKeywordField = 'x')` excludes a run with no value for the field. |
| Temporal supplies a default division only when the query omits it (`common/persistence/visibility/store/query/converter.go:201-232,507-509 @ v1.32.0`). | Tokeira applies the endpoint's archetype after conversion in `query_service.rs`. | A division predicate can narrow the result. It cannot make an activity appear in a workflow response or a workflow in an activity response. |
| `GROUP BY` is part of the converted query; the SQL list statement ignores it (`postgresql/query_converter.go:127-181`). | Same: the parser returns the group field; list ignores it, count uses it. | Direct match. |

**Top-level UNION.** Syntax and depth checks cover the entire statement
before conversion. A filter with a sum of 998 literals in either arm
reaches depth 1,000 and gives `max ast depth reached` (sqlparser v0.1.0
`ast.go:54-67,115-129,458-467`). A valid statement below that limit passes
the batch syntax check (`service/frontend/workflow_handler.go:5765-5771 @ v1.32.0`).

For visibility reads Tokeira reports the first outer `UNION` as
`INVALID_ARGUMENT` only after those checks succeed. For example,
`WorkflowId = 'a' UNION SELECT 1` reports a syntax error at position 50
near `'union'`. Temporal's type assertion to `*sqlparser.Select` yields
a nil pointer for a `*sqlparser.Union`. The converter reads `Limit`
through that pointer
(`common/persistence/visibility/store/query/converter.go:247-266 @ v1.32.0`).
The frontend recovers the panic as `INTERNAL` with
`runtime error: invalid memory address or nil pointer dereference`
(`service/frontend/workflow_handler.go:2729-2730,2866-2867 @ v1.32.0` and
`common/log/panic.go:15-27 @ v1.32.0`). Tokeira deliberately reports the
offending input because a recovered server panic is an implementation
failure and gives the caller no useful location. A `UNION` inside a
subquery follows the SQL grammar.

**A tracked image waits independently.** A failing apply leaves the
image in the projection log. Other runs and a later transition of that
run remain eligible. A new run failing at capacity slows the partition
so repeated scans during an outage preserve each tracked deadline.
[Projection passes](../projection-passes/design.md#image-retries)
defines the retry intervals, memory bound and ownership lifetime.
Temporal marks a task for its dead-letter queue by default after 70
unexpected failures (`service/history/queues/executable.go:367-384,613-620 @ v1.32.0`,
`common/dynamicconfig/constants.go:2860-2869 @ v1.32.0`). Tokeira logs
and counts that threshold once per retained history and keeps retrying.
The log is the only durable repair source. Removing an image without a
successful apply or a durable handoff could leave the run invisible.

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
- Arithmetic operands are consumed iteratively. A binary expression has the
  same SQL node type at every arithmetic precedence. Parentheses, calls,
  subqueries and unary operators share the nesting counter. A parsed
  `HAVING` or `LIKE ... ESCAPE` expression contributes no fields to resolution
  (`common/persistence/visibility/store/query/converter.go:257-324,401-435 @ v1.32.0`).
  A malformed clause still fails during parsing.
- The outer statement and subqueries share the final `ORDER BY`, `LIMIT`
  and lock syntax. `FOR UPDATE` and `LOCK IN SHARE MODE` never reach the
  store. For example, `WorkflowId = 'a' LOCK IN SHARE MODE` reads the same
  rows as `WorkflowId = 'a'` (sqlparser v0.1.0 `sql.y:333-345,2717-2728`,
  `common/persistence/visibility/store/query/converter.go:257-324 @ v1.32.0`).
- Each leading parenthesis around a SELECT must close immediately before
  a `UNION` to start a parenthesised left arm. This check selects the
  grammar to try. The parser still validates the entire arm. For example,
  `((SELECT 1) + 1)` is a scalar expression and a following `UNION` fails
  at that keyword. The parser reads flat unions and joins iteratively.
  It counts pending outer join conditions because the right side can
  itself contain joins without adding a nesting level. For example,
  `t LEFT JOIN u JOIN v ON a ON b` gives the first condition to the inner
  join and the second to the outer join (sqlparser v0.1.0
  `sql.y:364-382,1693-1705,1744-1778,1805-1855`).
- A rejected sign retains the SQL spelling of the entire operand, including
  calls, subqueries and `CASE` bodies. For example, `- CAST(1 AS CHAR)`
  prints as `-convert(1, char)` and `-(SELECT 1)` as `-(select 1 from dual)`.
  The parser marks tokens with the formatting decisions that depend on
  their role, checks pending `CASE` bodies inside the sign, and formats the
  outer sign in one pass over those tokens. This avoids building another
  recursive tree or formatting each nested sign separately
  (`common/persistence/visibility/store/query/converter.go:544-559 @ v1.32.0`,
  sqlparser v0.1.0 `sql.y:143-145,1670-1677,2175-2186,2211-2248,2325-2332`
  and `ast.go:325-331,2557-2559,2593-2600,2674-2686,2813-2820,2846-2848,2975-2987`).
- Bind variables and hex and bit literals keep the scanner value separately
  from the SQL spelling. For example, `x'AB'` supplies `AB` to the numeric
  reader and prints `X'AB'` when it fails. An incomplete exponent belongs
  to the number (`github.com/temporalio/sqlparser` v0.1.0
  `token.go:463-485,507-511,627-650,681-749`, `ast.go:2349-2362`).
- The scanner lowercases unquoted keywords and `dual`. All 201 spellings
  of non-reserved keywords can name fields, including `offset`. After a
  dot, the grammar also permits reserved keywords. Resolution strips
  backquotes from the formatted column. A diagnostic for a column on the
  right retains the quoting of each part. For example, `t.Select` resolves
  as `t.select` and prints as `` t.`select` `` (sqlparser v0.1.0
  `token.go:84-395,608-624`, `sql.y:2577-2590,2956-3199`,
  `common/persistence/visibility/store/query/converter.go:494,586-591 @ v1.32.0`).
- An `IS` suffix can follow a comparison, range, existence test or another
  `IS`. The parser reads the suffixes in a loop. The outermost `IS` needs
  only the preceding node's type when its operand is a condition, because
  conversion checks the column first. For example, `a BETWEEN b AND c IS TRUE`
  names `*sqlparser.RangeCond`. Signed operands retain the whole SQL spelling
  (sqlparser v0.1.0 `sql.y:132-136,1903-1937,1961-2036`,
  `common/persistence/visibility/store/query/converter.go:467-493,544-559 @ v1.32.0`).
- A table partition list consumes one nesting level. `DEFAULT` can stand
  inside parentheses and `SELECT NEXT VALUE FOR t` prints as
  `select next 1 values from t`. A CHAR character set prints without
  identifier quoting. A call to `db.rand()` omits its sort direction.
  System variables beginning with `@@` may contain dots or quote marks.
  The formatter tests the low 16 bits of each character when deciding
  whether to quote a name (sqlparser v0.1.0
  `sql.y:346-349,1707-1715,1936-1949,2483-2490,2625-2643`,
  `ast.go:1567-1569,1615-1624,2905-2916,3019-3024,3111-3124,3444-3472`,
  `token.go:887-893`). Error messages escape non-printable characters
  according to Unicode 15.0, including `\u200b` for a zero-width space
  (Go 1.26.8 `strconv/quote.go:64-114,518-558`).
- Output: a private syntax tree with field names and SQL spellings, literals tagged
  string/int/float/bool, signed literals kept as a sign over a literal, and the
  `GROUP BY`, `ORDER BY` and `LIMIT` clauses.
- Statement parsing returns the parser's own text. Only the visibility
  converter adds `malformed SQL query: ` to a parser error. Positions count
  from the start of the SQL statement (sqlparser v0.1.0 `token.go:434-441`).
  For example, empty parentheses fail at position 30 after
  `select * from table1 where ` and at position 29 after the batch prefix
  `select * from dummy where `. The batch frontend returns
  `invalid visibility query: syntax error at position 29`
  (`common/persistence/visibility/store/query/converter.go:238-249`,
  `common/sqlquery/query.go:14` and
  `service/frontend/workflow_handler.go:5765-5771 @ v1.32.0`).
- Parentheses parsed as `openb`, unary operators, `NOT` and `INTERVAL`
  share the nesting counter. This includes index hints and table lists.
  Type lengths, decimal precision and scale, and `USING` column lists use
  literal parentheses, which cost no level (sqlparser v0.1.0
  `sql.y:864-903,1693-1705,1762-1766,1877-1892`). The 200th level gives
  `max nesting level reached` (sqlparser
  v0.1.0 `sql.y:32-42,1918-1926,2187-2288,3204-3213`). A `CASE` expression
  does not increase that counter (`sql.y:2369-2372,2552-2575`). The parser
  pairs each `CASE` with its `END` and checks the bodies iteratively with
  the enclosing depth. It keeps the earliest syntax error.
- Syntax takes precedence over statement depth. After all clauses and
  `CASE` bodies parse, a path of 1,000 edges from the outer `Select` or `Union`
  gives `max ast depth reached` before conversion, even with a `LIMIT`.
  For example, `WorkflowId` under `WHERE` has depth four through
  `Select → Where → ColName → TableName → TableIdent`. Each `IS NULL`
  adds one edge. A literal in its place starts at depth two
  (sqlparser v0.1.0 `ast.go:44-67,112-129,333-347,1758-1764,1928-1936,2233-2241,2439-2448`,
  `go.mod:52 @ v1.32.0`,
  `common/persistence/visibility/store/query/converter.go:238-268 @ v1.32.0`).
- The parser keeps subtree heights on a heap stack. It combines children
  in SQL precedence order before balancing Boolean chains or dropping
  unsupported operands. A list takes its deepest item's height plus the
  wrappers the parser visits. For example, `IN (1)` visits both
  `ValTuple` and `Exprs`. A subquery visits the statement, its select
  list and each aliased expression. A `UNION` visits only its two arms.
  Its own sort and limit still need valid syntax
  (sqlparser v0.1.0 `ast.go:458-467,1494-1502,1550-1559,2019-2026,2482-2513`,
  `sql.y:132-145,333-383`).
- A deferred `CASE` leaves a slot for its body. The parser fills that slot
  and resolves dependent heights iteratively. A condition or result under
  `WHEN` adds two edges through `CaseExpr` and `When`. A base or `ELSE`
  expression adds one. For example, 499 nested `CASE WHEN 1 THEN`
  expressions around a literal reach depth 1,000
  (sqlparser v0.1.0 `ast.go:2989-3003,3045-3053`).
- Recursive frames carry pointers to values and a small error code. The
  parser formats the diagnostic at the outer boundary. It balances flat
  `AND` and `OR` chains while retaining left-to-right operand order so that
  conversion and disposal also fit on a worker stack.
- Both Boolean precedence levels share one expression frame. Conversion
  of an ORDER BY item runs after parsing that item, so an enclosing sort
  does not hold a full value on the stack during a nested sort.
- The parser and service fit the 1 MiB regression test stacks.
  Across 102 probes in the workspace debug profile on macOS arm64,
  the largest minimum stack requests measured in 1 KiB steps are
  673 KiB for Count and List on nested tuples and 561 KiB for batch
  syntax on nested tuples or parenthesised `CASE` expressions with `BETWEEN`.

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
passes registry errors through unchanged. A scalar tuple has a separate
execution error. For example, `HistoryLength BETWEEN (1,2) AND 3` fails at
execution, while a bad upper bound still fails conversion. A tuple member
is checked recursively before the operator is checked
(`common/persistence/visibility/store/query/converter.go:401-465,533-543 @ v1.32.0`).
PostgreSQL requires a string for Text. For KeywordList, it tests JSON
containment. A tuple inside `jsonb_build_array(('x','y'))` becomes an object
and cannot match a string. The compiler therefore drops record candidates
from KeywordList membership after validation. Equality against a record
becomes membership in an empty set. Its negation requires a present value
(`common/persistence/sql/sqlplugin/postgresql/query_converter.go:54-104,212-246 @ v1.32.0`).

The compiler records a `SqlFailure` for a scalar tuple and validates the remaining
expressions and clauses. A conversion refusal takes precedence. If conversion
succeeds, the query service keeps a possible `VisibilityQueryFailed` in
`PreparedQuery` while it decodes the list cursor. A malformed cursor takes
precedence over that failure. The service then reports the operation name
and SQL message without running invalid SQL or passing an empty filter to
a store. The edge returns `UNAVAILABLE`. The embedder receives the same
typed failure through `ComponentQueryError::Store`
(`common/persistence/visibility/store/sql/visibility_store.go:97-102,291-299,383-423,644-650,704-707 @ v1.32.0`).

The workflow and activity endpoints apply the SQL prefix only to an
unclassified failure executing the query. Scan and archived List share List's prefix.
Both grouped counts carry `CountExecutions` as context so the original
cause remains available. For workflows, a lone division absence test uses
the status rollup inside the store. The service can read the rollup
directly for activities. A persistence limit on either path returns
`RESOURCE_EXHAUSTED`. Invalid queries and cursors return `INVALID_ARGUMENT`
(`common/persistence/visibility/store/sql/visibility_store.go:97-102,291-299,373-380,420-422,644-650,704-707 @ v1.32.0`,
`common/persistence/visibility/visibility_manager_rate_limited.go:110-147 @ v1.32.0`,
`common/persistence/persistence_rate_limited_clients.go:24-28 @ v1.32.0`,
`service/frontend/workflow_handler.go:2756-2759,2884-2887 @ v1.32.0`,
`chasm/lib/activity/frontend.go:191-199,246-252 @ v1.32.0`).

A search attribute lookup can fail before the store executes the query.
The shared edge conversion unwraps `AttributeLookupError` so the batch
list and all public reads see the same typed cause. A provider error
keeps its message and any specific status. For example, a persistence
limit returns `RESOURCE_EXHAUSTED`. An unclassified registry failure
returns `UNAVAILABLE` without a list or count prefix
(`common/persistence/visibility/store/sql/visibility_store.go:259-262,373-376,610-613 @ v1.32.0`,
`common/persistence/sql/cluster_metadata.go:62-70 @ v1.32.0`,
`common/persistence/sql/common.go:128-137 @ v1.32.0`).

Temporal can serve a cached definition when persistence is unavailable
after the first successful load
(`common/searchattribute/manager.go:76-88,123-144 @ v1.32.0`).
Tokeira reads the namespace's registry directly. Its DSQL lookup has no
cached definition to fall back on. Returning the provider's error avoids
guessing an attribute's type or treating it as an unknown name.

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

The memory store tests consecutive windows, sharing the compiled alternatives
by literal. DSQL tests the [ordered cell](../projection-visibility/design.md)
at the published version. The keyed `EXISTS` binds the attribute ID and one
array of framed patterns for `LIKE ANY`. Testing the result inside the subquery
keeps absence out of both polarities. Even 70,000 alternatives use two binds.
For `IN`, separate integer and floating-point arrays preserve exact integers.
Scalar `NOT IN` requires `<> ALL` for each array. KeywordList tests whole
elements and counts hits on the current cells for negation.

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

**Validates: Requirements 1.2, 1.4, 2.4, 13.1–13.5, 13.13–13.18, 13.21**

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

*For any* query with multiple errors, the converter SHALL report the
first one in the order given in Requirement 1.5. For example, a missing
operand takes precedence over an excessive statement depth, which takes
precedence over `LIMIT`. Within `WHERE`, the leftmost failing comparison wins.

**Validates: Requirements 1.5, 2.9, 7.1–7.3, 13.6–13.7**

### Property 8: Three-valued negation

*For any* rows with generated absent fields and any accepted expression `e` (nested
`NOT`, `AND`, `OR` over every comparison form), the rows each store returns are exactly
those for which a three-valued (true / false / unknown) reference evaluator, with a
comparison on an absent field unknown, yields true. In particular `NOT p` returns the
rows where `p` is false, never those where it is unknown, and `!=`, `NOT IN`,
`NOT BETWEEN` and `NOT STARTS_WITH` never return a row with no value for the field.

**Validates: Requirements 4.6, 13.9**

### Property 10: Text matches any consecutive phrase

*For any* stored sequence and accepted query alternatives, equality selects a present value
exactly when at least one nonempty alternative occurs in order with no intervening
words. Repeated words require repeated positions. Inequality negates the entire
match for present values. Neither selects an absent field.

**Validates: Requirements 4.6, 13.8**
