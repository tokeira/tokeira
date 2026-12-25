# Bugfix Requirements Document

## Introduction

Temporal v1.31.0 bounds what a client or worker can send. Each payload field may hold at most 2 MiB (`limit.blobSize.error`; above `limit.blobSize.warn`, 512 KiB, it only logs), a memo at most 2 MiB (`limit.memoSize.error`), and search attributes at most 100 keys of 2 KiB each and 40 KiB in all (`common/dynamicconfig/constants.go:316-334, 807-820 @ v1.31.0`). Over a limit, a client call fails with `InvalidArgument`, and a worker's response becomes a non-retryable server failure.

Tokeira checks none of these limits when a request arrives. Only the gRPC layer's 4 MiB message cap bounds a payload. So payloads that v1.31.0 refuses, up to 4 MiB, reach the runtime and storage. There they are either stored, which v1.31.0 never does, or fail at DSQL's 1 MiB column limit with a storage error instead of v1.31.0's answer.

This spec covers the limits v1.31.0 applies when a request arrives. The limits on a workflow task's commands are in [workflow-task-command-limits](../workflow-task-command-limits/bugfix.md). Those on a run's history, state, history batches and buffered events are in [run-growth-limits](../run-growth-limits/bugfix.md); those on its signals and updates are in [signal-update-limits](../signal-update-limits/bugfix.md).

## Bug Analysis

### Current Behavior (Defect)

1.1 WHEN SignalWorkflowExecution or SignalWithStartWorkflowExecution carries a signal input over 2 MiB THEN the system accepts it

1.2 WHEN StartWorkflowExecution, SignalWithStartWorkflowExecution or the start in ExecuteMultiOperation carries a workflow input or a memo over 2 MiB THEN the system accepts it

1.3 WHEN a start carries more than 100 search attributes, a search attribute value over 2 KiB, or search attributes over 40 KiB in all THEN the system accepts them

1.4 WHEN QueryWorkflow carries query arguments over 2 MiB THEN the system accepts them

1.5 WHEN RespondActivityTaskCompleted carries a result over 2 MiB, or RespondActivityTaskCanceled carries details over 2 MiB, by task token or by id THEN the system records them

1.6 WHEN RespondActivityTaskFailed, by task token or by id, or RespondWorkflowTaskFailed carries a failure over 2 MiB THEN the system records it

1.7 WHEN RecordActivityTaskHeartbeat carries details over 2 MiB, by task token or by id THEN the system records them

1.8 WHEN RespondActivityTaskFailed carries last heartbeat details over 2 MiB, by task token or by id THEN the system records them

1.9 WHEN StartActivityExecution carries an input over 2 MiB or search attributes over their limits, or RequestCancelActivityExecution or TerminateActivityExecution carries a reason over 2 MiB THEN the system accepts them

### Expected Behavior (Correct)

2.1 WHEN a signal input is over the blob size limit THEN the system SHALL reject the call with `InvalidArgument` "Blob data size exceeds limit." (`service/frontend/workflow_handler.go:2237`; `service/history/api/signal_workflow_util.go:37 @ v1.31.0`)

2.2 WHEN a start's workflow input is over the blob size limit THEN the system SHALL reject the call with `InvalidArgument` "Blob data size exceeds limit.". WHEN its memo is over the memo size limit THEN it SHALL reject the call with `InvalidArgument` "Memo size exceeds limit." The input is checked first (`service/history/api/create_workflow_util.go:230-256 @ v1.31.0`).

2.3 WHEN a start's search attributes exceed the key, value or total limit THEN the system SHALL reject the call with `InvalidArgument` "number of search attributes N exceeds limit L", "search attribute NAME value size N exceeds size limit L" or "total size of search attributes N exceeds size limit L", checked in that order. A workflow start SHALL check them before its input and memo (`common/searchattribute/validator.go:60-75, 145-175`; `service/frontend/workflow_handler.go:6148-6153 @ v1.31.0`). On StartWorkflowExecution, SignalWithStartWorkflowExecution, the start operation of ExecuteMultiOperation and a standalone activity's start, the search attributes SHALL be checked as one sequence, the first fault reported (`service/frontend/workflow_handler.go:656-665, 2342`; `chasm/lib/activity/validator.go:248-271`; `common/searchattribute/mapper.go:173-207`; `common/searchattribute/validator.go:60-177 @ v1.31.0`): a key that is neither a system nor a predefined name and that the namespace has not registered, "Namespace NS has no mapping defined for search attribute NAME"; the key count; then per key, a system attribute or a predefined attribute reserved to the server, "NAME attribute can't be set in SearchAttributes", and a value that does not decode as the key's registered type, "invalid value for search attribute NAME of type TYPE: VALUE"; then the value and total sizes. A nil value SHALL be accepted for every type. A list SHALL be accepted for KeywordList, and a single string refused for it; for any other type an empty list or a list of one value SHALL be accepted and a longer list refused, as v1.31.0 does with a SQL visibility store (`common/persistence/visibility/defs.go:19-35`; `common/searchattribute/sadefs/encode_value.go:105-129 @ v1.31.0`). VALUE is the value as Go's `%v` prints it; for a nested value the text is close to, not equal to, v1.31.0's. A payload that does not decode SHALL be written as `value from <...>` holding its fields in the protobuf text form v1.32.0's `saPayload.String()` writes, each string and bytes field quoted as protobuf-go v1.36.11's text encoder quotes it (`common/searchattribute/validator.go:159, 179 @ v1.32.0`; `appendString`, `internal/encoding/text/encode.go:118-164` in `google.golang.org/protobuf` v1.36.11, `go.mod:85 @ v1.32.0`): a quote, a backslash, a line feed, a carriage return and a tab take a backslash, any other control character, delete and each byte that is not part of a well-formed UTF-8 character are `\x` and two lower-case hex digits, a character from U+0080 to U+009F is `\u` and four, and other text stands for itself. For example, metadata `k` holding the bytes `caf` `e9` is written `metadata:{key:"k" value:"caf\xe9"}`, and `café` as `"café"`. Go separates the fields with one or two spaces, chosen per build; Tokeira writes one. Go visits the keys in random order; Tokeira visits them sorted, which is one of v1.31.0's orders. A deployment whose registry knows nothing (the permissive default some tests use) SHALL refuse no custom key and check no custom attribute's type. The registry is read once per key that is neither a system nor a predefined name, stopping at the first unregistered key. A Datetime SHALL be read as Go's `time.Time` reads it from JSON under the Go 1.26.2 that v1.31.0 builds with, whose strict RFC 3339 checks are switched off, so that whatever `time.Parse(time.RFC3339, text)` accepts is accepted (`time/time.go:1604-1616`, `time/format_rfc3339.go:154-187`, `time/format.go:1072-1290, 1381-1392` in that toolchain): a four-digit year, a two-digit month and day, an upper-case `T`, an hour of one or two digits under 24, a two-digit minute and second under 60 (so a leap second is refused, with the invalid-value text; v1.31.0's text carries no parser wording), an optional fraction after a period or a comma, its digits beyond the ninth dropped, then an upper-case `Z` or a signed `HH:MM` offset of at most 24 hours and at most 60 minutes. A value whose offset is 24 hours or more, which RFC 3339 can't write, SHALL be kept as the same instant in UTC, so that it is stored, measured and written back to a client as RFC 3339 text; v1.31.0 keeps the offset. Tokeira SHALL refuse such a value, with the invalid-value text, where that instant falls in a year outside 0000 to 9999, which v1.31.0 accepts. The text between the quotes is parsed as it is, so a time written with a JSON escape SHALL be refused. Inside a JSON string, a byte that is not valid UTF-8 and an escape of a surrogate without its pair SHALL each be read as U+FFFD, as Go's `encoding/json` reads them, so such a Keyword, Text or KeywordList value is accepted. A payload of encoding `json/protobuf` holding exactly `null` SHALL be a nil value for every type, and holding anything else SHALL decode as no type (`go.temporal.io/sdk v1.41.1 converter/proto_json_payload_converter.go:136-166`). `-0` SHALL be accepted for Int as 0. The stored format is unchanged. A value SHALL be stored by its key's registered type, whatever type its payload metadata names (`common/searchattribute/sadefs/encode_value.go:39-69 @ v1.31.0`): a list of one value for a scalar type as that value; a JSON `null` in such a list as the type's zero value; a KeywordList given as a list holding one list as that list, and a `null` among its elements as the empty string. Where there is no registry, a custom value is typed by its payload metadata as before, the `type` metadata naming the type by its short name, such as `Keyword`, or its enum name, such as `INDEXED_VALUE_TYPE_KEYWORD`, compared byte for byte, as v1.32.0 reads it (`GetMetadataType`, `common/searchattribute/sadefs/util.go:14-20 @ v1.32.0`; `IndexedValueTypeFromString`, `enums/v1/common.go-helpers.pb.go:42-49` in `go.temporal.io/api` v1.63.5); any other name is read from the value's JSON shape.

2.4 WHEN QueryWorkflow's query arguments are over the blob size limit THEN the system SHALL reject the call with `InvalidArgument` "Blob data size exceeds limit." (`service/frontend/workflow_handler.go:3156 @ v1.31.0`)

2.5 WHEN an activity's completion result or cancellation details are over the blob size limit THEN the system SHALL fail the activity instead, with a non-retryable server failure "Complete result exceeds size limit." or "Cancel details exceed size limit.", and SHALL answer the call as succeeded (`service/frontend/workflow_handler.go:1603-1640, 1705-1735, 2012-2040, 2112-2145 @ v1.31.0`)

2.6 WHEN a failure in RespondActivityTaskFailed, RespondActivityTaskFailedById or RespondWorkflowTaskFailed exceeds the 2 MiB blob size limit THEN the system SHALL record a server failure with message `Failure exceeds size limit.` and `non_retryable` true. To form the cause, the system SHALL apply the `failure.Truncate` rule to the original failure with the full 512 KiB warning limit. The replacement can encode to more than 512 KiB. For example, an application failure of type `Boom` with only a 3 MiB ASCII message keeps 524,272 message bytes in the cause. For an activity, the response SHALL also list that server failure in its `failures` (`service/frontend/workflow_handler.go:1285-1302,1884-1900,2010-2026` and `common/failure/failure.go:48-90 @ v1.32.0`). See `v132-lifecycle-fidelity` [Requirement 26](../v132-lifecycle-fidelity/requirements.md#requirement-26-the-cause-of-an-oversized-failure-gets-the-full-limit) and [Property 28](../v132-lifecycle-fidelity/design.md#property-28-oversized-failures-keep-the-longest-prefixes-in-field-order).
Before checking size, RespondActivityTaskFailed by token rejects a non-application failure, then an overlong identity (`edge-failure-objects` Requirement 2.7). The by-ID call checks the IDs and identity first and does not restrict the failure kind (`api-conformance-activity-by-id` Requirement 1.8).

2.7 WHEN heartbeat details are over the blob size limit THEN the system SHALL fail the activity instead, with a non-retryable server failure "Heartbeat details exceed size limit.", and SHALL answer with `cancel_requested` true (`service/frontend/workflow_handler.go:1406-1435, 1510-1540 @ v1.31.0`)

2.8 WHEN RespondActivityTaskFailed's last heartbeat details are over the blob size limit THEN the system SHALL drop them, record the failure without them, and list a non-retryable server failure "Heartbeat details exceed size limit." in the response's `failures` (`service/frontend/workflow_handler.go:1804-1821, 1927-1944 @ v1.31.0`). The request checks named in 2.6 come first, so a response they refuse drops nothing and fails nothing.

2.9 WHEN StartActivityExecution's input is over the blob size limit THEN the system SHALL reject the call with `InvalidArgument` "input exceeds length limit", before its search attributes. WHEN a RequestCancelActivityExecution or TerminateActivityExecution reason is longer than the blob size limit THEN the system SHALL reject the call with `InvalidArgument` "reason exceeds length limit" (`chasm/lib/activity/validator.go:344-353, 402-412, 475-485 @ v1.31.0`).

2.10 THE system SHALL measure payloads, memos and failures by the encoded length of the field's message. For a search attribute, THE system SHALL measure the value by its payload data length and the total by Go's size of the search attribute map, counting both fields of every entry even for empty keys, empty payloads and empty metadata values (`common/searchattribute/validator.go:203-232 @ v1.32.0`). A size SHALL exceed a limit only when it is greater than the limit.

2.11 The checks SHALL apply alike to workflow activities and standalone activities, and above the warn limit the system SHALL only log.

2.12 The limits SHALL be v1.31.0's default values, given in the introduction, and SHALL be fixed: Tokeira offers no setting to change them.

### Unchanged Behavior (Regression Prevention)

3.1 WHEN every field of a request is within its limit THEN the system SHALL CONTINUE TO handle it as today

3.2 The gRPC 4 MiB receive limit, the HTTP API's 4 MiB body limit and the Nexus 2 MiB limits SHALL CONTINUE TO apply as today

3.3 The registered-key check SHALL CONTINUE TO apply to a workflow task's search attribute upserts as it does today. On a standalone activity's start it is replaced by the sequence of 2.3, which also applies to the three workflow starts

### Out of Scope

- Limits on a workflow task's commands, which v1.31.0 enforces by failing the task and terminating the run: [workflow-task-command-limits](../workflow-task-command-limits/bugfix.md).
- The limits on a run's buffered events, history, state and history batches, which [run-growth-limits](../run-growth-limits/bugfix.md) covers, and on its signals and updates, which [signal-update-limits](../signal-update-limits/bugfix.md) covers.
- Payloads between 1 and 2 MiB, which v1.31.0 accepts and which DSQL still can't store in one column.
- Registered-key checks on a workflow start. v1.31.0 rejects a key that isn't registered (`common/searchattribute/validator.go:101 @ v1.31.0`); Tokeira's workflow starts don't check, which is a separate gap.
