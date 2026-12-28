# Changelog

All notable user-facing changes to this project are documented here.

## 0.10.0 on 2026-12-28

### Added

* DeprecateNamespace now stores the deprecated state, which refuses new workflow starts while every other call continues, as in v1.32.0.
* Under overload the engine refuses new-run starts with RESOURCE_EXHAUSTED, judged from its own load signals. emergency.start_admission picks on, shadow or off.
* The engine reads the cluster's DSQL connection quota from Service Quotas, which needs servicequotas:GetServiceQuota, and assumes 10,000 until a read succeeds.
* When conversion failures stop a Nexus delivery, the error log lists the run, operation and up to 1,000 bytes of the last error. A counter tracks stops by namespace and method.
* Embedded hosts can inspect and repair visibility through the engine API, opening a stopped DSQL store without DynamoDB.
* RemoveSearchAttributes hides a name in its namespace. Workflow Describe and new visibility writes use the current type when the name is registered again.
* ListClusters reports the local cluster and history shard count. GetClusterInfo returns the configured cluster name instead of tokeira-local.
* The server and tkr offer hybrid post-quantum key exchange (X25519MLKEM768) on outbound TLS 1.3 connections and still connect to peers that choose classical key exchange.
* Schedule actions accept a priority, return it on describe and pass it to the workflows they start.
* The readiness answer of a node says how far an upgrade has got and what it waits for.
* Batch operations are stored and survive a restart. If the node that works one dies, another continues it within about 30 seconds, from its last finished page of targets.
* Schedules are stored durably. Any node serves and drives them, and if one dies another goes on within about 31 seconds. Each scheduled time still runs once.
* A node waits for a placement controller that supports its data version before taking shards.
* A node's readiness answer shows when 0.9.1 can no longer start on the store. Going back then takes a backup made before that, and what was written after the backup is lost.
* Controllers move shards to a new release while both serve. They begin when as many new nodes as old ones have run for 30 seconds, or when an old one stops in that time.
* tokeirad storage visibility-upgrade lists the runs whose Text values could not be restored and repairs them once their data is back, while nodes serve.
* The controller reports how many shards have moved to a new release.
* A controller records the end of an upgrade when every shard has moved and is serving, and no older node is left.
* Calls that are held back during an upgrade usually work within five seconds of its end, without a restart of the nodes.
* The metrics for Aurora DSQL conflicts and retries also count most reads that a client waits for, with the operation label "read". Listing and counting workflows isn't included.
* During an upgrade, signals, cancels, child starts and child results that waited for a shard are usually tried again within five seconds of its move.
* A server with runtime.successor prepares while the old one serves. It checks the claims every 250 ms when the store answers promptly and waits up to 5 seconds per check.
* A server that waits for the running one to stop listens and reports ready meanwhile, so a platform can then stop the old one.
* Stop 0.9.x yourself and allow at least 120 seconds. A worker poll can take 60 seconds and other calls can take longer. Shard recovery grows with the number of open runs.
* A standalone DSQL server hands over to a newer server that asks and serves again if nobody takes the claim within 10 seconds.
* Use `prepare_successor` and `take_over` for an embedded engine. As on a standalone server, allow one to three minutes offline. Each shard answers as soon as it recovers.

### Changed

* Eager activity execution is on by default, as in v1.32.0. Set policy.compatibility.enable_activity_eager_execution to false to turn it off.
* History page tokens now carry their run, so a client paging through history across an upgrade starts again from the first page.
* PauseWorkflowExecution answers the stock UNIMPLEMENTED rejection, as Temporal does by default; pause and unpause check field lengths before resolving the workflow.
* Task polls without a deadline are refused with INVALID_ARGUMENT "Context timeout is not set.", as in v1.32.0, so an in-process caller must send a grpc-timeout header.
* Task polls have no limit on their number by default. With emergency.cap_poll_admission set, a poll over it gets RESOURCE_EXHAUSTED at once. A cap of 0 is refused.
* During an upgrade, 0.9.1 nodes can read every workflow that this release writes. They leave out what 0.9.1 doesn't know, and new nodes show all of it.
* An idle task poll ends between 50 and 60 seconds after it began, its wait cut by a random amount for each poll, as in v1.32.0.
* NexusOperation and Activity links are accepted on start, signal, signal-with-start, cancel and terminate requests and recorded in history.
* A start that reuses a request ID its workflow's run already records, an update's included, is answered from that run and starts nothing, as in v1.32.0.
* An over-long workflow ID on a start, an update-with-start or a signal-with-start is refused with its length and the limit, as in v1.32.0.
* SignalWithStartWorkflowExecution checks its cron schedule first and words its signal name, workflow type and request ID refusals as v1.32.0 does.
* Starts, schedule actions, continue-as-new and child workflows refuse temporal-sys-per-ns- queues and temporal-sys-worker-controller-per-ns-tq.
* RespondActivityTaskFailedById records the last heartbeat details it carries, so the activity's retry starts from them, as in v1.32.0.
* During an upgrade, a 0.9.1 node shows payload metadata that isn't UTF-8 as altered text. A signal, child start or child result with it waits until the receiving shard has moved.
* The DSQL rate limiter table now also needs dynamodb:GetItem and dynamodb:BatchGetItem, and a node that has never read it starts, opens no connections and warns.
* A connection refused by DSQL now pauses every node's new connections until one probe connects, and the burst then reopens in steps.
* A batch reset now resets each workflow with a request ID derived from the job, workflow and run, so a repeated reset of one execution deduplicates, as in v1.32.0.
* A reset by run ID now succeeds when the current run was deleted, and its signal reapply stops at a deleted run of the continue-as-new chain, as in v1.32.0.
* A retried start whose request ID an accepted update of the run has reused now answers started = false with a request-ID link.
* Schedule requests are checked in v1.32.0's order, refusing an over-long schedule or workflow ID, an invalid interval duration and an over-limit payload.
* Schedule lists and counts accept every ScheduleId operator.
* Describing a schedule reports the catchup window in force.
* Visibility queries are read as v1.32.0's query converter reads them, accepting NOT, NOT IN, IS NOT NULL, <> and signed numbers, and refusals carry its invalid query texts.
* CountWorkflowExecutions accepts GROUP BY TemporalNamespaceDivision. Missing and empty divisions have separate counts, both labeled with the empty string.
* Standalone activities are enabled by default and support delayed first dispatch, with the execution time available in Describe and List.
* CountWorkers counts live workers matching a query. Both CountWorkers and ListWorkers exclude system workers unless include_system_workers is set.
* Restart workflow listings from the first page across an upgrade. A token issued for the previous sort order cannot resume the new order.
* Tokeira returns UNIMPLEMENTED for time-skipping requests, including empty configs, and rejects partial updates to the config as Temporal v1.32.0 does by default.
* Task queue statistics report recent add and dispatch rates and whether a rate limit delayed a ready task, as in Temporal v1.32.0.
* Each node now holds its fair share of the cluster's DSQL connections, within its open-file and memory limits, and connections move to the nodes that need them.
* Workflow starts refuse external callback URLs by default and allow up to 2,000 callbacks per execution. Nexus workers receive temporal://system for completion.
* History keeps the event group markers and user metadata of a worker's commands, and the number of a workflow task failure cause that Tokeira doesn't know.
* Nexus validates endpoints at workflow task completion, routes system signal-with-start to the node that owns the target workflow and keeps handler links on early completion.
* Servers that call external Nexus endpoints must set policy.nexus_completion.callback_url_template or those operations never start, even for synchronous calls.
* A one-time versioning override routes a workflow to its target until a task completes there. It also releases a pin to that same version.
* Workflow options updates reject partial override masks. Polls and completions reject incomplete VERSIONED pairs, fields over 480 bytes, __ prefixes and names with dots or colons.
* Nexus metrics count request errors and report operation outcomes, schedule-to-start, start-to-close and schedule-to-close latency with Temporal v1.32.0 labels.
* During an upgrade, a 0.9.1 node shows callbacks that were attached to an update as a change of the workflow's options that changes nothing.
* Workflow updates record each callback request once on acceptance and discard held requests when the server aborts a sent update.
* A child start keeps the versioning override of its command. A drained version goes back to draining by default when a workflow is started or moved with an override to it.
* During an upgrade from 0.9.x, a system Nexus call that an older node refuses is retried with backoff until it times out or the target workflow's shard has moved.
* A pinned workflow that declined a new version is told of it again after a later routing change of its task queue, even if that change names the same version.
* A namespace holds at most 100 worker deployments, as in v1.32.0. A new one beyond that is refused, also when several are created at the same time.
* Sticky polls can receive a suggestion to add pollers when tasks arrive faster than workers take them. Scaling compares rates at double precision and ignores anonymous pollers.
* Worker compute controller records use format version 2. An earlier build can read them but drops the last provider check result when it rewrites a record.
* With worker compute enabled, DescribeWorkerDeployment and ListWorkerDeployments show the last provider check time and any error. Restoring a configuration triggers a fresh check.
* The HTTP API limits each JSON response body to 64 MiB and returns HTTP 500 if rendering it would exceed the limit.
* Nodes serve while a background pass restores the missing Text values of a DSQL store from 0.9.x. Until it ends, Text matches as in 0.9.1.
* During an upgrade, a 0.9.1 node doesn't show the build that a workflow inherited or the last deployment version of its activities. New nodes keep and show both.
* History keeps the build of the worker that a workflow task or an activity ran on, even with worker versioning off. During an upgrade, a 0.9.1 node leaves it out.
* NUL is refused in stored names, IDs and text, after Temporal's own checks. A namespace name with NUL is not found. Search errors name the child, or the next run's type and queue.
* Bad priorities, run IDs, signal names, bad cancels and reused timer or activity IDs fail tasks. Activities need a queue. Close commands go last. Gone or closed runs are not found.
* RespondWorkflowTaskFailed refuses a build ID containing NUL when a workflow reset could assign that build from a speculative task's start event.
* Each time a schedule wakes, its missed-catchup count grows by all times missed since the last one that could run, as in v1.32.0.
* On clock-change days, schedule calendars and workflow cron run repeated times only on the first occurrence and move skipped times forward by the size of the gap.
* Tokeira's crates now require Rust 1.100 or newer.
* Back up the store and read docs/operations/upgrades.md before you upgrade. Schedules and running batch operations of 0.9.x end with their process, and no backup holds them.
* A batch operation runs five targets at a time and at most 50 a second, and ignores max_operations_per_second, as v1.32.0 does.
* Batch operations have no limit on their number. While a node is overloaded, those it works together start at most 50 attempts a second and take turns.
* The server refuses the SDK, CLI and UI versions that v1.32.0 doesn't support, a client version that can't be read, and clients that don't support this server.
* During a rolling upgrade a batch operation waits for workflows on nodes that can't apply its targets yet, and counts none of them as failures.
* Nodes and tkr schema setup add the new schema while 0.9.1 serves and can restart. Just before the first shard moves, a new node records it, and 0.9.1 can't start any more.
* A tokeirad without a controller and an embedded engine can no longer run on the same DSQL cluster at the same time.
* Save every schedule before the upgrade, prepare a copy with the guide's script, and create it again once the last 0.9.x process has stopped. Start batch operations only then, too.
* Every later DescribeSchedule and ListSchedules shows an accepted pause or update at once, on every node, even while the schedule is starting a workflow.
* ListSchedules returns schedules in the order of their IDs and ends a page early before it passes 4 MiB.
* Creating a DSQL store records its shard count, also in tkr schema setup. Servers must keep the count that was configured then.
* Until an upgrade from 0.9.1 finishes, delayed activity starts, search attribute removal, DeprecateNamespace and UpdateNamespace to deprecated or deleted answer UNAVAILABLE.
* Namespace changes stay readable to 0.9.1 nodes during an upgrade, so those nodes can still start and refresh their namespaces.
* During an upgrade from 0.9.1, a child workflow with its own versioning override starts only once a node that keeps the override owns its shard.
* New workflow starts are refused only under an overload that lasts five seconds or more, and never below ten starts a second on each server.
* Nodes learn at once when a shard moves to another node.
* A server without a controller recovers ten shards at a time, and tries a failed one again. Each answers as soon as it is recovered, which takes longer with more open runs.
* During an upgrade from 0.9.1, moving a ramp from unversioned workers to a build that lacks a task queue of the current version answers UNAVAILABLE until it finishes.
* During an upgrade from 0.9.1, worker deployment version calls that bring payload metadata which isn't UTF-8 text answer UNAVAILABLE until it finishes.
* On handover, a standalone server ends open worker polls at once and allows other calls up to 5 seconds to finish before it waits for store work.
* Startup refuses a DSQL store older than 0.9.0 or with unfinished conversions. Upgrade it to 0.9.1 first, which finishes them. Outbound recovery is done with 0.9.1's own commands.
* The fleet's shared count of DSQL connections corrects itself after a killed node or a lost answer from DynamoDB.
* A query that must wait for a workflow task is refused with RESOURCE_EXHAUSTED while the run has another that waits or is with a worker, as in Temporal v1.32.0.
* During an upgrade, a Nexus result with metadata that isn't UTF-8 waits for the caller's shard, or for the end if 0.9.x started the operation. Its callback shows as blocked.
* When a call to the store fails, most calls answer UNAVAILABLE and not INTERNAL, as in v1.32.0. A batch operation then waits, so a short outage fails none of its targets.
* Workflow tasks that pile up now reach the workers as fast as these take them, not at most 64 a second per task queue. Older tasks of a priority go first, as in Temporal.
* A failed embedded start on DSQL has its own error if a later release writes to the store while it starts or waits, or if the store belongs to another cluster.
* While the database is away, worker deployment calls answer RESOURCE_EXHAUSTED, as in v1.32.0, and not FAILED_PRECONDITION. Only a compute configuration's check answers UNAVAILABLE.
* During a standalone or embedded upgrade, service pauses until the first shard recovers. Allow 1 to 3 minutes from a clean stop of 0.9.x, or 6 to 8 after a kill.
* The history event of a workflow options update now names both the versioning override and the priority that hold after it, as in v1.32.0.
* An options update that sends a versioning override in the older fields now always writes its history event and is answered as sent, as in v1.32.0.
* With migration_policy = "validate_only", the first new node stops if the store needs preparation. Set it to "automatic" or run tkr schema setup --yes first.
* Tokeira now claims compatibility with Temporal server v1.32.0, and `GetSystemInfo` reports this version.
* A Nexus endpoint or callback address behind a redirect with status 307 or 308 must now name the final address. Starts and callbacks no longer follow such a redirect.

### Deprecated

* The DSQL connection settings and the controller's connection budget settings are now ignored, with one warning each at startup.

### Removed

* Removed the tokeirad storage outbound-recovery command.
* Removed the engine's public types BootstrapNexusEndpointConfig and BootstrapNexusEndpointTarget, which nothing used. Create Nexus endpoints with CreateNexusEndpoint.

### Fixed

* Internal errors from workflow starts now carry v1.32.0's masked message, and their details stay in the server log.
* Replacing a running workflow by start, signal-with-start, update-with-start or a child start now ends it and starts the new run in one commit, as in v1.32.0.
* Start, signal-with-start and update-with-start now refuse the two workflow ID policy pairs that v1.32.0 refuses.
* A child started under its own parent's workflow ID with terminate-if-running now waits while the parent runs, as in v1.32.0, instead of terminating it.
* Failing or cancelling an unstarted activity by ID now returns NotFound, and completing one by ID applies its start and completion together, as in v1.32.0.
* Signal-with-start now records its start request ID, so Describe lists it and a later start with that ID returns the same run, as in v1.32.0.
* An update that marks a namespace deleted no longer reclaims its workflows, and DeleteNamespace refuses a Nexus endpoint's target and restarts a repeated reclaim, as in v1.32.0.
* Every call checks the namespace state as v1.32.0 does, UpdateNamespace and Nexus HTTP dispatch included, with its typed invalid-state and already-exists errors.
* History pages read by workflow ID now stay on the first page's run after a continue-as-new, and page tokens are checked against the request's run ID, as in v1.32.0.
* A worker's response to an activity attempt that never started or was replaced is refused as not found, and a response by ID applies to the current attempt, as in v1.32.0.
* HTTP API error responses now always carry the error's typed details, and binary request headers may omit their base64 padding, as in v1.32.0.
* An eagerly started activity whose schedule-to-close and start-to-close timeouts are equal now times out schedule-to-close, as in v1.32.0.
* Workflow, activity and Nexus task polls whose deadline leaves less than two seconds are now refused with FAILED_PRECONDITION "Context timeout is too short.", as in v1.32.0.
* DescribeWorkflowExecution always returns the memo and search-attribute messages, empty when a run has none, as Temporal does; nil entries are still dropped.
* A continue-as-new, retry or cron successor of a run that closed during its first-task delay counts that run's time since start toward the minimum between runs, as in v1.32.0.
* Nexus task polls now wait until a second before the caller's deadline, for at most 50 to 60 seconds, and answer empty at once when a second or less remains, as in v1.32.0.
* Client and worker requests are now checked in v1.32.0's order, with its error texts and status codes.
* Due standalone activity and CHASM timers now fire up to 32 at once, so a burst of timeouts no longer fires late, one commit after another.
* A versioning override with auto_upgrade set to false is refused with INVALID_ARGUMENT, as in v1.32.0.
* HTTP API calls now take their deadline from the Grpc-Timeout header, read as v1.32.0 reads it, and a malformed value is refused with INVALID_ARGUMENT.
* Update-with-start leaves first_execution_run_id empty when it starts no run, and returns an update that had already completed without links, as in v1.32.0.
* Task polls without a task queue, or with an empty name, are refused with v1.32.0's messages, and a deadline that is too short is reported first, as in v1.32.0.
* HTTP API bytes path and query values now accept URL-safe base64, line breaks and non-zero trailing bits, as v1.32.0 accepts them.
* An error message truncated at 4000 bytes is truncated in grpc-status-details-bin too, so clients that read the status details see the same message, as in v1.32.0.
* An update that carries completion callbacks but no request id is refused with INVALID_ARGUMENT only after every other update check passes, as in v1.32.0.
* PauseWorkflowExecution and UnpauseWorkflowExecution without a workflow id answer INVALID_ARGUMENT with v1.32.0's message, after the field length checks.
* Update-with-start returns an update from a closed run only if that run completed it; otherwise the call goes to the start and the ID policies decide, as in v1.32.0.
* Update-with-start whose start request id started the workflow's closed run fails with UNAVAILABLE and aborts the update, unless that run completed the update, as in v1.32.0.
* The update request a worker receives carries the identity the caller sent, through UpdateWorkflowExecution and update-with-start, as in v1.32.0.
* Update-with-start for an update a closed run never completed checks its start, such as its pinned version, before the update's callbacks and deduplication, as in v1.32.0.
* The placement controller no longer stalls when another controller advances the routing generation first.
* An update's accepted history event records the request as admitted, and its completed event records the worker's identity, as in v1.32.0.
* A reset reapplies each accepted update with its whole request, as in v1.32.0.
* The update request a worker receives carries the caller's header, request id, completion callbacks and links, as in v1.32.0.
* A task poll over the emergency poll cap is refused before its deadline and task-queue checks, as in v1.32.0, and records no heartbeat or poller and claims no task.
* A gRPC call to a Temporal service that outlives its deadline ends with DEADLINE_EXCEEDED and the message context deadline exceeded.
* A worker's update response that has no meta or names another update fails the workflow task.
* An update acceptance without a request, on a run at its total update limit, answers the limit's error before not-found.
* The HTTP API reads and writes payload shorthand inside map fields, such as memo fields, header fields and search attributes.
* Payload metadata values keep their exact bytes, UTF-8 or not, through requests, history, storage and the HTTP API.
* Nexus calls quote message types as Temporal does, send json/plain payloads that carry other metadata whole as in v1.32.0, and keep non-ASCII UTF-8 headers.
* The HTTP API returns a payload whose encoding has no shorthand, such as binary/protobuf, in canonical form as Temporal does, instead of failing the response.
* DescribeWorkflowExecution now fills the deprecated versioning_info.version and the override's behavior and pinned_version fields, as in v1.32.0.
* A worker's update response without an outcome fails the workflow task with "outcome is not set" instead of being refused as an invalid request.
* A workflow task that schedules an activity on a reserved per-namespace task queue now fails, and so do such activity options updates and standalone starts.
* A RESOURCE_EXHAUSTED gRPC answer now carries the x-resource-exhausted-cause and x-resource-exhausted-scope response headers.
* A schedule's update time now moves only on an update, as in v1.32.0; a schedule triggered but never updated describes with no update time.
* A task poll that discards a stale task waits again for a fresh wait and jitter, bounded by the caller's deadline.
* A batch reset now passes its post_reset_operations and reapply settings to each workflow's reset, and an operation a reset refuses fails each reset, as in v1.32.0.
* DescribeWorkflowExecution now reports reset_run_id on the base run of a reset, naming the run it was reset into, as in v1.32.0.
* Schedule triggers and backfills now run on paused or exhausted schedules, also from the buffer, paused schedules record completed runs, and lists carry five recent actions.
* A buffered schedule action is no longer measured against the catchup window when the buffer releases it.
* Pause-on-failure pauses a schedule only for a failed or timed-out run, with v1.32.0's note; schedules follow continue-as-new and reset runs.
* Search attribute payloads accept enum type names, and invalid-value errors quote payload fields as Temporal does.
* The HTTP API writes binary/null, null data and mixed payload lists as Temporal does, reads shorthand list members, and fails undecodable data with Temporal's code and message.
* Nexus calls read content types as Go does, send unknown/nexus-content as headers and keep every Content-* header of a received result, as Temporal does.
* A Nexus completion delivered inside one Tokeira server reads its content headers as one sent over HTTP does, as Temporal reads them.
* DescribeSchedule now leaves out a scheduled workflow whose run has closed, as v1.32.0 does, instead of listing it as running until the next scheduler tick.
* A schedule calendar whose second, minute or hour is `*` or a stepped range now spans the whole field, as in v1.32.0, instead of matching only 0.
* A terminate batch sends its own reason, a cancel batch sends none, and an options batch whose options each update refuses now starts and fails each item, as v1.32.0 does.
* Batch operations report the workflow batch types, accept target executions, echo their selector, list up to 1000 jobs and retry failed items, as v1.32.0 does.
* Negated visibility filters no longer return runs that lack the field, so CustomKeywordField NOT STARTS_WITH 'x' now skips runs with no CustomKeywordField.
* A schedule with nothing left to do is now removed seven days after its last event, as in v1.32.0.
* ListSchedules and CountSchedules now refuse a query naming a search attribute the namespace has not registered with INVALID_ARGUMENT, as v1.32.0 does.
* A workflow whose Text search attribute is an empty string now has that value on DSQL, so TextField != 'a' returns it and IS NULL does not, as in v1.32.0.
* Standalone activity starts validate task queues, options, user metadata and callbacks in Temporal order and return the same timeout message as workflow activities.
* Standalone activity descriptions return requested heartbeat and failure details and the polling SDK, and failed outcomes report why retries stopped.
* Workflow visibility queries exclude runs with a division unless the query names it. Activity queries read the division as a decimal archetype ID.
* Workflow lists put open runs first and break time ties by ascending run ID. Visibility counts validate the full query and return statuses in enum order.
* Worker queries succeed when they name an unknown field. A worker is excluded if evaluation reaches that field, as in Temporal v1.32.0.
* Full workflow and activity pages return a token even at the end of the list. ListClosedWorkflowExecutions accepts the Canceled status filter.
* Standalone activities check admission before reporting a disabled service, keep dispatch deadlines across restarts and distinguish timeout outcomes from failed attempts.
* Standalone activities retry missing worker failures, limit stored retry failures and preserve the last failure when an activity times out after an upgrade.
* ListWorkflowExecutions uses the visibility maximum page size when the requested size is omitted, zero, negative or above the maximum.
* WorkerStatus filters use short names such as Running. WORKER_STATUS_RUNNING matches no workers. A whitespace-only worker query now fails as malformed.
* ListWorkers and CountWorkers reject overly deep filters as malformed, including 996 comparisons joined by OR or 200 nested parentheses, without crashing the server.
* Worker queries starting with WHERE or SELECT return a masked UNKNOWN error. LIMIT now returns INVALID_ARGUMENT with “operation is not supported: 'limit' clause”.
* Worker queries accept tabs and newlines and ignore ORDER BY. Doubled and backslash-escaped quotes compare with the backslash retained.
* Unary NOT, IN, LIKE, IS TRUE and operators used on the wrong type exclude workers that reach them. Worker queries accept <> for inequality and integer times in Unix nanoseconds.
* ResetWorkflowExecution refuses an unknown reapply type with INTERNAL instead of reapplying every eligible event.
* Workflow activities can heartbeat by task token while standalone activities are enabled.
* Standalone activities retry eligible worker failures, including server failures, heartbeat and start-to-close timeouts, and failures of unknown type.
* Tokeira returns "Task token not set on request." for a worker reply with an empty task token and "Error deserializing task token." for one with an unreadable token.
* Oversized failures on activity retries and worker replies keep the same cause text as Temporal, with the full size limit available to the cause.
* Namespace names over 1,000 bytes fail before authentication. Each node authorizes a named worker reply once under the original API before reading its task token.
* Workflow activities honor pause IDs and all-activity selectors and validate retry edits atomically.
* DescribeTaskQueue refuses statistics on non-root partitions. Polls and describes reject invalid worker-commands queues, and namespaces advertise poller autoscaling.
* StartBatchOperation checks visibility query syntax after selector and operation validation, including when the query contains only whitespace.
* Task queue describes report each selected version separately and split unversioned backlog by priority between current and ramping versions.
* Standalone activities report state size, links, heartbeat totals and retry policies, accept replies by ID after a retry and emit activity metrics.
* Paginated workflow task completions return FAILED_PRECONDITION without changing the run. FetchWorkerConfig and UpdateWorkerConfig name the disabled command.
* DescribeNamespace reports schedule support, 2 MiB limits for blobs and memos, and the 40 MiB workflow task completion limit.
* Time-skipping polls, batch starts and Update-with-Start authorize the requested API before looking up the namespace, so a denial reveals no namespace information.
* ListScheduleMatchingTimes returns an invalid argument error when a schedule excludes too many consecutive times, and the scheduler stops looking for the next action.
* Schedule search metrics count each warning or hard stop with the namespace and scheduler_backend=legacy, as in Temporal v1.32.0.
* A restarted node recovers its shards ten at a time and repairs each page of runs together, instead of one run after another, so it listens far sooner.
* Workflow options updates check an implied pin against each workflow’s task queue. Unknown pinned behaviors keep their number and supply no routing target.
* Workflow task completions reject missing deployment options, a mismatch with the started build or dropped versioning before looking up command targets or answering queries.
* Nexus callbacks check authorization before reading a workflow and can reach the current run after reset even when the original run has been deleted.
* Changing a workflow’s effective version or behavior clears sticky affinity and redirects a waiting workflow task to the new route.
* Standalone Nexus operation RPCs authorize the caller before checking the namespace and returning Temporal's disabled-operation error.
* A node handed several shards by the placement controller recovers them ten at a time instead of one after another.
* FetchWorkerConfig and UpdateWorkerConfig check caller permissions and the namespace before reporting that worker commands are disabled.
* Waiting activities follow their workflow when an options update or a completed workflow task moves it to another worker version.
* A busy client no longer loses its connection to ENHANCE_YOUR_CALM after a few hundred unread small requests, because h2 0.4.21 sizes that budget by the connection window.
* Workflow, activity and Nexus polls return v1.32.0's poller-scaling decision, which can now drop a poller and adds one only when backlog ages or tasks outpace dispatch.
* DescribeTaskQueue and DescribeWorkerDeploymentVersion report task add and dispatch rates per priority key, as v1.32.0 does, instead of zero.
* System Nexus calls time out before delivery below 1.5 seconds and retry transient failures within the call. Repeated invocations apply current conflict and reuse policies.
* Nexus operations respect request deadlines, retry with jitter and keep handler failures. During an upgrade, a 0.9.1 node shows a cancelled one with such a failure as failed.
* A task queue that a routing change doesn't reach keeps its ramp. Nexus tasks follow the endpoint's queue, for pinned callers too. DSQL holds no deployment record over 1 MiB.
* Nexus retries keep the last failure visible in Describe. Worker replies, callbacks and HTTP responses preserve opaque details and reject overly deep or large failures.
* Activity, Nexus and non-root workflow queues keep dispatching with the routing they last had while a read of it is slow or fails.
* Nexus records malformed worker replies as retryable calls, backs off on history conversion errors and checks for stale callbacks before converting their causes.
* Worker deployments keep separate deployment and version modifiers, report routing errors in Temporal's order and preserve routing times on unaffected versions.
* Nexus keeps conversion retries and worker replies under load, accepts start responses to cancel tasks and reports the first mistyped handler field.
* gRPC resource exhaustion headers use Temporal's short cause and scope names.
* Worker polls refused at a deployment's version or task queue limit now report WorkerDeploymentLimits and Namespace in the gRPC error detail and response headers.
* Nexus checks error fields in wire order, keeps conversion retries through lease renewal and limits discovery reads so parked operations cannot monopolize the driver.
* Worker polls wait five seconds on registration failures and enforce deployment and queue limits. Routing without pollers reports a masked internal error at version capacity.
* Shared queues select current and ramping builds independently. Completing a deployment transition requeues waiting activities even after a return to the original build.
* The server stops sending a Nexus operation for good once 70 answers to it couldn't be converted, also after a restart.
* Worker polls and version updates preserve a deployment's conflict token. Until an upgrade from 0.9.x is finished, each write of the deployment changes it, as in 0.9.1.
* Unpinned workflows can move to unversioned workers, for example after the current version of their worker deployment is unset.
* DescribeTaskQueue shows sticky worker versions and up to 1,000 recent pollers per queue. Scaling uses backlog age at match time. Rate limits no longer add empty priority entries.
* While a workflow moves to another Worker Deployment Version, its next workflow task follows current routing without waiting for the previous worker's sticky queue to time out.
* When a workflow continues as new, omitted timeouts carry over. The execution timeout limits the run, and the run timeout and 120-second maximum limit each workflow task.
* HTTP payload shorthand writes empty arrays in payload data as null and keeps an empty payload list as an array.
* HTTP JSON responses write message fields in declaration order and sort map and payload keys, including in typed error details.
* HTTP payload shorthand accepts 10,000 levels of JSON nesting and replaces invalid UTF-8 bytes and unpaired surrogates in strings with U+FFFD.
* HTTP payload shorthand rounds numbers to float64 and uses Temporal’s decimal and exponent formats, including negative zero.
* HTTP status JSON omits default fields and returns Temporal’s fixed HTTP 500 body with code 13 when an error detail cannot be written.
* HTTP JSON writes float and double fields and wrappers with the shortest digits for their declared precision, including 0.1 for a float task rate.
* Typed HTTP error details use the selected payload shorthand, so fields such as encodedAttributes can contain a JSON value or null.
* Nexus reads RFC 2231 content type parameters and preserves raw bytes in quoted message types.
* Nexus starts and completion callbacks retry invalid HTTP headers and report the field name in Describe without exposing the value.
* The HTTP API returns code 2 in the selected JSON format when encoding a successful RPC response fails.
* Nexus retries malformed synchronous Temporal payloads and rejects malformed completion bodies with HTTP 400.
* The HTTP API omits WWW-Authenticate from unauthenticated responses.
* Nexus HTTP requests preserve the first value of each content header in payload metadata, including bytes outside UTF-8.
* Nexus callbacks use the HTTP status and retry header when the error body exceeds 2 MiB, so a large HTTP 400 response no longer causes repeated delivery by default.
* Nexus reads media types and extended charset labels with Go's lowercase rules, so a dotted capital I in applİcation/json selects JSON.
* Nexus callback transport errors begin with Post "<url>" instead of nexus completion request failed and name the local frontend for embedded callbacks.
* Nexus callback delivery honors the retry behavior of a complete handler error, including when it differs from the HTTP status or retry header.
* Synchronous Nexus results keep their original body and binary metadata on HTTP/1.1 and HTTP/2, even when the listener has to omit an invalid header.
* Text search attributes match any query term in both visibility stores. Inequality matches present values that contain none of the terms.
* Visibility queries report SQL syntax and expression errors as Temporal does and ignore a valid trailing HAVING clause.
* Visibility queries compare lists as Temporal’s PostgreSQL store does and report scalar comparison errors after validating the query and page token.
* Deeply nested visibility queries and batch selectors return a result or an error without exhausting the worker stack.
* DSQL visibility queries accept large Text searches and IN lists without exceeding the database parameter limit.
* Visibility queries accept trailing lock clauses, recognize more subquery and expression forms, and show the full SQL operand in unary operator errors.
* Text searches match Unicode words and consecutive phrases in List and Count. A space separates alternatives and punctuation can join words into a phrase.
* DescribeWorkflowExecution reports assigned and inherited workflow build IDs and each pending activity’s last deployment version and build assignment across retries.
* Workflow task completion records the options name or legacy series and sets behavior to unspecified when non-versioned options accompany a legacy deployment.
* StartWorkflowExecution ignores eager worker deployment options for validation and routing, including when the first task starts inline.
* Polls check queue names and identity. Polls and completions reject missing sticky normal names when required, empty builds with use_versioning and legacy builds over 255 bytes.
* Visibility queries accept more SQL forms and preserve persistence limits. Database and registry failures return Unavailable. Isolated image failures retry independently.
* GetWorkflowExecutionHistory now shows the activity build flag and each task start's worker version stamp and redirect counter, as in v1.32.0.
* Visibility queries and batch selectors return “max ast depth reached” at depth 1,000, including in UNION arms, and recognize COLLATE after a parenthesized value.
* StartBatchOperation reports syntax and nesting errors directly after “invalid visibility query” without adding “malformed SQL query”.
* Inherited builds and stamps survive runs and resets, pending activities keep offered builds, tasks start only on the run's build, and a retry that moves build counts a redirect.
* Schedules search calendar times up to 2100, so a calendar that fires less than once a year shows its next times and one that never fires is removed after 7 idle days.
* A zero or negative schedule catchup window resolves to 10 seconds, as in the v1.32.0 default scheduler.
* A schedule's conflict token no longer moves when its workflows start or finish, so an update with the token describe returned succeeds while they run.
* ListSchedules gives a page size that is unset, below one or above 1,000 the maximum of 1,000 schedules.
* A structured schedule calendar field other than the year with no ranges now matches nothing, and an empty year matches every year.
* CreateSchedule and UpdateSchedule refuse out-of-range calendar fields, negative steps, over-long comments and sub-second intervals with the spec compiler's messages.
* A schedule with limited actions shows no more future action times than it has actions left.
* A schedule calendar's last time is in 2100 in its own zone and in UTC, and jitter may carry that last time into 2101.
* DescribeSchedule reports a state size of 0, and schedule queries read ScheduleNextActionTime and the two schedule counts as NULL, as the default scheduler does.
* CreateSchedule and UpdateSchedule refuse a schedule over the 2 MiB blob limit, and a time zone the server cannot load, with the default scheduler's messages.
* Searching for a schedule's next times no longer holds up other calls or due actions. A server runs at most one search per CPU at a time.
* A failed scheduled start uses a remaining action and records nothing, a patch that pauses and unpauses moves the conflict token twice, and a zero token is not checked.
* Calls read run IDs as Temporal does, upper-case URNs too. A batch run ID of only spaces is refused, not taken as the current run. Updates compare first run IDs as sent.
* Terminate, cancel, pause and unpause act on the run they name. Given a first execution run ID, terminate and cancel act on the current run and refuse a run from another chain.
* Describe and query of a run ID that names no run answer NotFound with the workflow and run IDs, as other calls do. DescribeMutableState checks its execution.
* CreateSchedule refuses with "Memo size exceeds limit." a schedule whose memo, with the list view the server adds, is over the 2 MiB memo limit.
* CreateSchedule and UpdateSchedule check search attributes before the schedule's size, and refuse time zone data that does not load, as the default scheduler does.
* Schedule queries accept ScheduleIdleCloseTime and read it as NULL, as for the default scheduler's schedules.
* Resets give refused child starts an outcome, reapply child events under NONE and keep child events and options flushed when terminating the base even with all types excluded.
* Schedule jitter uses the namespace, schedule ID and nominal time to select whole milliseconds as Temporal does, including when sizing the initial memo.
* Creating a schedule with limited actions and a negative remaining count returns an invalid argument error and creates no schedule.
* Schedule creates and updates check search attributes for the schedule and its action before payload sizes, and every search attribute size check counts empty fields as Go does.
* Workflow calls including query and history retry while a successor awaits publication. Signal-with-start and update-with-start recheck reuse when a run finishes.
* Schedules with jitter no longer lose starts. Before, a start whose jitter moved it beyond the next check, a second later, never ran.
* Workflow cron follows clock changes, matches either restricted day field and searches through the fifth following year before ending a run without a successor.
* Schedule calls don't wait for the workflows they start, and a start goes on if the caller disconnects. Only attempted starts spend an action.
* A child workflow starts immediately when its admitted cron schedule has no next occurrence at delivery.
* Schedule calendars and cron strings accept named months and weekdays, Sunday as 7, time zones and phased intervals, and return the compiled spec on describe and list.
* Schedule previews keep pending jittered times visible and stay fixed while paused.
* The placement controller declares a node lost when its heartbeats stop, even on an open connection, and moves a stopped node's bundles to a live node once their leases lapse.
* Workflow listings return an empty keyword list for `[[]]` and omit the key for an exact `[]`.
* Workflow task upserts, child starts, continue-as-new and scheduled starts reject search attribute values that do not match their registered types.
* When a Double becomes an Int, visibility keeps whole numbers in range and skips incompatible values so the workflow status and close time still update.
* In-memory visibility keeps runs up to date when an attribute arrives before its first registration and hides the value until a matching registration exists.
* Continue-as-new rejects unregistered search attributes even when their values are nil. A buffered signal takes precedence.
* Workflow task upserts report an unmapped search attribute before the key count error when both checks would fail.
* CreateSchedule reports an invalid schedule spec before an invalid action search attribute. UpdateSchedule checks the action first, then the spec and payload size.
* Payload, memo and failure size checks count empty map keys and values, including those in nested messages.
* CreateSchedule and UpdateSchedule check the schedule’s own search attributes against the namespace registry and enforce key and size limits.
* Upserting search attributes without a map or with no indexed fields fails the workflow task and identifies the missing field.
* Child starts and continue-as-new check mappings before timeouts. Negative backoff coefficients or attempt limits, retry interval overflow and invalid child priority fail the task.
* Child workflow starts reject missing or oversized workflow IDs and types, invalid cron expressions and cron schedules that never fire.
* Continue-as-new fails the workflow task when the workflow type exceeds 1,000 UTF-8 bytes, before checking the task queue.
* Workflow history, DescribeWorkflowExecution and DescribeSchedule preserve empty keyword lists so that sending them back keeps the key.
* DescribeSchedule supplies the registered type when a search attribute clear in the start action has no type metadata.
* Workflow tasks fail by default when a child start, external signal or cancellation targets another namespace.
* Scheduling an activity checks the task queue, required activity ID and type, retry policy and name lengths before priority and timeouts.
* Scheduling an activity applies the fairness key and weight encoded in its activity ID before validating priority.
* DescribeSchedule and ListSchedules hide internal fields and omit empty search attributes. Only DescribeSchedule omits an empty memo.
* External signals and cancellations report a missing workflow ID and excessive namespace or workflow ID lengths before an invalid run ID.
* Recent schedule actions report when the workflow start succeeded, including time spent waiting for a start permit.
* List and Count match TemporalReportedProblems after five consecutive workflow task failures or timeouts and stop matching after a successful task.
* Callback URL validation matches Temporal’s handling of spaces, escapes, hosts and ports and returns the full Go parse error for malformed URLs.
* Automatic schedule starts reject duplicate workflow IDs while triggers and backfills can reuse a closed workflow ID.
* Schedule updates check the conflict token at once. An accepted pause or update moves it at once too, so a describe always returns the token that the next update needs.
* Schedule triggers keep their requested times and run in the same overlap decision as due starts, even when another patch arrives.
* AllowAll schedule starts appear in recent actions without occupying the running slot or blocking a later non-overlapping start.
* Schedules process backfills against the updated calendar in bounded passes and report dropped starts when the buffer fills.
* Schedules decide the entire buffer before starting workflows, so a slow start or a permit wait cannot reorder the selected actions.
* Scheduled workflows, triggers and backfills use the nominal UTC second in RFC 3339 form for the workflow ID and the scheduled start search attribute.
* Each scheduled workflow starts with its own request time after waiting for earlier starts and its namespace permit.
* Schedule list and count queries match individual values in custom keyword lists and distinguish an empty list from a missing attribute.
* Worker listings, counts and descriptions include workers that send heartbeats to another node in the same namespace, including during rolling upgrades.
* Workflow history shows a zero run timeout for unlimited continue-as-new and child workflows while preserving omitted timeouts on fresh starts.
* Direct starts, signal-with-start, scheduled starts and child workflows cap the run timeout at the execution timeout.
* Scheduled workflows treat zero execution and run timeouts as unlimited so they do not time out immediately.
* DescribeTaskQueue now reports each poller's rate per second, which is the limit an activity worker sent or 100000, where it was always 0.
* The timeout failure of a started Nexus operation now carries the handler's operation token in place of the operation's request ID.
* Events that a reset reapplies to the new run now carry the principal of the caller that asked for the reset, as v1.32.0 does.
* A Nexus operation keeps its operation token when a later start event names none, so a cancellation still reaches the handler with it, as in v1.32.0.
* DescribeTaskQueue now lists the workers that poll a Nexus task queue, in both modes and by deployment version, as v1.32.0 does.
* DescribeTaskQueue and DescribeWorkerDeploymentVersion now report how fast Nexus tasks arrive and leave, and whether a rate limit holds them back.
* A reset now reapplies Nexus operation starts and outcomes recorded after the reset point, unless the request excludes Nexus, as v1.32.0 does.
* Poller scaling hints follow each version's share of the queue, as DescribeTaskQueue reports it. An unversioned worker gets no hint for work that goes to a version.
* Reusing a pending child's workflow ID no longer stalls the workflow task, and each start applies its own reuse policy at the target.
* External cancellation requests preserve the supplied reason in the sending workflow’s history and as the cancellation cause in the target’s history.
* Child-only signals and cancellation requests check that the sending workflow run is the target’s parent.
* DescribeWorkflowExecution returns all five fields for each pending child and preserves the list as it stood when the parent closed.
* A buffered schedule start begins as soon as the run before it closes on the same node, and within about a second if it closes on another.
* Schedule list and count honor custom ScheduleId and SchedulePaused and reject every literal type or operator mismatch with the Temporal v1.32.0 converter message.
* Schedule overlap cancellation and termination follow the latest run after continue-as-new and leave a reused workflow ID alone.
* Describing a schedule that lists a finished workflow requests an immediate refresh and returns without waiting for it.
* Workflow history and DescribeWorkflowExecution show zero execution and run timeouts as 0s across starts, retries and cron runs without creating deadlines.
* ListWorkers and CountWorkers skip SQL comments, short-circuit filters per worker and report the SQL position and nearby token for malformed or deeply nested filters.
* Nexus start, cancel and callback errors quote the peer’s HTTP/1 reason or Go’s HTTP/2 status text, including the space after an unknown code.
* Standalone activity lists, filters and counts use Temporal's namespace division. A 0.9.1 node that still serves during the upgrade finds no activity by it.
* Nexus endpoint validation reports missing schemes and malformed password escapes. POST errors use uppercase escapes for non-ASCII host names.
* Nexus results send one header per content field. Results and callbacks skip known protobuf fields with another wire type and deeply nested unknown groups.
* Workflow history records finite execution deadlines. Describe returns live deadlines and the selected run’s original start time. Older histories keep omitting the deadline.
* Schedule backfills include matches less than one millisecond before the requested start and set a one-second timer between passes when the first range allows all overlaps.
* Older clients that set time-skipping options receive UNIMPLEMENTED when the feature is disabled, as in Temporal, instead of an internal decoding error.
* Nexus endpoint creation and updates accept HTTP and HTTPS URLs with an empty host or an out-of-range port. Tokeira retries starts and cancellations without connecting.
* DescribeWorkflowExecution returns an activity’s priority both on the pending activity and in its options.
* Workflow starts and starts with an update preserve the supplied failure and last completion result in history and on the first workflow task.
* DescribeWorkflowExecution reports the current attempt’s scheduled time for a pending activity, including during retry backoff.
* DescribeWorkflowExecution reports the original retry expiration for a pending activity, even after a pause, reset or options update.
* DescribeWorkflowExecution reports the reset time on the run created by a workflow reset.
* DescribeNamespace with weak consistency reads only the local registry and returns not found for a namespace it has yet to observe.
* DescribeNamespace rejects requests that specify both a name and an identifier.
* Activity retries keep their original expiration after an options update or workflow reset, even when the schedule-to-close timer changes.
* A schedule catching up on a long gap no longer delays other schedules and holds at most 1,000 starts in memory.
* Schedules retry a start, cancel or terminate that fails, with one request ID, so a brief storage failure no longer loses a start.
* A repeated CreateSchedule, PatchSchedule or UpdateSchedule with the same request ID succeeds and changes nothing.
* CreateSchedule applies its initial patch with the create, so a schedule created with a pause cannot start an action first.
* Workflows started by a schedule record the scheduler's identity in their history, as Temporal's scheduler does.
* A waiting worker receives a new workflow only when the task queue routes that workflow to the worker's version, so old workers get no new runs after a cutover.
* A ramping version takes only its share of the workflow tasks and activities that already wait.
* DescribeNamespace checks authorization before reporting a missing namespace name and ID in either consistency mode.
* ResetActivity keeps the current non-retryable error types when restoring the original retry intervals, backoff coefficient and attempt limit.
* An activity stored without a retry policy ends on failure or timeout with RETRY_STATE_RETRY_POLICY_NOT_SET even when the workflow can retry.
* A workflow that updates its memo without naming any field now has its workflow task failed with Temporal's message, instead of recording an empty memo update.
* Namespace descriptions report workflow pause as available only when the server accepts pause calls, so clients no longer offer a pause that is always refused.
* The server's system information now reports support for heartbeat details on failed activities, schedules, memo updates and server-scaled deployments, as Temporal 1.32.0 does.
* DescribeTaskQueue refuses a reachability request for more than five build IDs, and a task queue whose name is empty or too long.
* An enhanced DescribeTaskQueue now says whether tasks can still reach the unversioned queue and each old-style build ID when the request asks for it.
* DescribeTaskQueue lists each worker with the version details it sent, versioned or not. Its enhanced mode refuses sticky queues and partition names.
* The result or heartbeat of a task that was running when its shard moved to another node is accepted there, once and from any node, as in v1.32.0.
* AddSearchAttributes rejects reserved names before writing. Existing custom attributes with reserved names outside the standard catalog can still be listed, searched and removed.
* WorkflowService and OperatorService authorize each call under its own method name before returning request errors or feature refusals.
* Worker replies for an unknown namespace return NOT_FOUND before checking the task token. Replies without a name still use the token first.
* PollWorkflowExecutionUpdate reports a missing update reference with the same message as Temporal.
* Workflow calls that require a namespace now report an empty name as invalid after authorization, before checking request fields.
* DescribeNamespace by ID requires cluster read access. Readers limited to one namespace must use its name instead.
* Updating or restoring activity options keeps the current non-retryable error types and leaves retries disabled for an activity without a retry policy.
* DescribeWorkflowExecution reports a blocked Nexus start or cancellation while its destination's circuit breaker is open or half open.
* Nexus starts, cancellations and workflow completion callbacks pause after six consecutive destination failures and resume after a successful probe.
* A batch operation now reaches workflows that other nodes own, instead of counting them as failures. It waits for those of a node that has just stopped.
* Where events record principals, those of a batch operation name the server and not the user who started the batch, as v1.32.0 does.
* Describe, list and stop of a batch operation work from every node. The list shows running batches first, then the latest finished ones, as v1.32.0 does.
* Stopping a batch operation ends it at once and reports it as failed. Stopping one that has already ended returns NOT_FOUND, as v1.32.0 does.
* Finished batch operations are deleted after the namespace's retention, and all of a namespace's batches are deleted with it.
* AddSearchAttributes reports the SQL field limit for a new attribute of type Unspecified and leaves the entire request unwritten.
* Worker replies naming a known namespace return NOT_FOUND if the task token identifies an unknown namespace.
* GetClusterInfo names the store in use, and gives v1.32.0's supported clients and failover numbers, as ListClusters does for the initial failover version.
* A Worker Deployment Version whose workers poll another node can no longer be deleted, and a query pinned to such a drained version is answered.
* An update message that can't be decoded fails the workflow task as in v1.32.0, and no longer hides the refusal of a command before it.
* AddSearchAttributes keeps the type of an existing alias and adds new names in the same request even when the requested type differs.
* ShutdownWorker releases the worker's sticky task queue on the node that serves it, so another worker gets a waiting workflow task without its timeout.
* Messages that no command names are processed after a command that closes the run, and namespaces answer v1.32.0's failover version and replication state.
* Only polls for a task type that is registered for a version keep it from deletion, and a deletion asks another node at most twice about its pollers.
* An update message of a type that no worker sends fails the workflow task with v1.32.0's message.
* A create, patch or update repeated after its schedule was deleted succeeds and changes nothing, as in v1.32.0. A repeated create no longer brings the schedule back.
* PatchSchedule answers NOT_FOUND for a schedule that does not exist. It answered INVALID_ARGUMENT.
* After a workflow moves to a new worker version, its activities stay with that version even if their task queue has not yet heard of the change.
* An activity is no longer offered over and over while its workflow moves to another worker version, which kept the database busy. It starts as soon as the move completes.
* A signal-with-start that loses a race to a run started with the same request ID now returns that run and never terminates or signals it again, as in v1.32.0.
* A workflow update whose worker sets an empty outcome now completes and returns that outcome instead of failing the worker's call, as in v1.32.0.
* A call that reaches a node without the run's shard now gets UNAVAILABLE, which SDKs retry, with v1.32.0's text and before the node reads the run. Some got ABORTED or INTERNAL.
* A node that meets stored data in a form from a newer release now asks the caller to retry with UNAVAILABLE, and passes over that run when it takes over a shard.
* A Worker Deployment Version that is polled for Nexus tasks only, on any node, can no longer be deleted.
* Describing a Worker Deployment Version shows the task rates and rate limits of all its task queues, also of those that another node serves.
* A signal-with-start on the system Nexus endpoint that loses a race now returns the winning run even when that run has closed or was followed by another, as in v1.32.0.
* A signal-with-start that keeps losing races now tries again until its deadline instead of failing after five attempts, as in v1.32.0.
* An update that a worker rejects without a failure now returns an empty failure instead of an invented message, as in v1.32.0.
* A node under a placement controller goes on sending heartbeats and serving while it takes shards, and one failed take no longer ends its controller stream.
* A start no longer creates a second run after another caller has created and closed one at the same moment; it applies its request ID and reuse policy to that run.
* A node that is told to stop releases its shards at once, while its open requests finish, so other nodes take them without waiting for the leases to lapse.
* A node connects to a placement controller again after every end of its stream, and a stopping controller ends the streams of its nodes at once.
* A versioned worker that polls a sticky queue for activities or Nexus tasks, or its own command queue, receives that queue's unversioned tasks.
* A worker that has shut down is remembered for thirty seconds. Before, each one stayed in memory until the server restarted.
* Waiting tasks follow a change of the current or ramping version at once, on every node. Before, a task that waited for one version could stay there.
* GetSystemInfo reports the Temporal server version that Tokeira matches instead of Tokeira's own version. GetClusterInfo still reports Tokeira's.
* A signal is delivered when its request ID equals the one that started the workflow or that another kind of request used; only a repeated signal is ignored.
* An Update-with-Start that starts a workflow on a worker already waiting for work now delivers the update with the first workflow task.
* Sticky queues are no longer added to a Worker Deployment Version's task queues. Those stored by an earlier release stay, count toward its limit and can block its deletion.
* A worker's rejection of an update that the workflow doesn't know now fails the workflow task unless it carries the update's request, as in v1.32.0. It was ignored before.
* DSQL nodes retry conflicts while waiting for index builds and starting together on a new store. Controllers retry lease reads during schema changes.
* The placement controller's gauge of draining nodes no longer counts a node that went away before its drain ended.
* A start that fails before it records its migrations no longer keeps the earlier release off the DSQL store. A node takes shards only once it can serve.
* On a stop, the timer scanner, the projectors and the namespace and task-queue policy refreshes give up a database read in progress. The scanner starts no further timer.
* If the embedded engine cannot release its DSQL migration claim, it warns and continues startup once it confirms the schema. The claim can remain held for up to six minutes.
* A node that stops because its routes contradict its configuration releases its shards first, so other nodes take them at once.
* A standalone activity that fails or times out keeps its full failure when a 0.9.1 node answers for it or writes it during an upgrade.
* A cancellation, a pause, an unpause and a start that attaches to a running workflow are carried out even if their request ID was used before, for example by a signal.
* A worker that rejects an update it has already accepted fails its workflow task, and the update stays accepted. The run used to drop the update.
* A start that keeps losing its workflow ID to other calls is tried eight times and then answers UNAVAILABLE. A start that attaches to a closing workflow follows its reuse policy.
* Storage operations no longer wait beside idle DSQL connections, and a node keeps its shards while their leases last, however busy its connections are.
* Callers waiting for an update or a buffered query are answered at once when the shard leaves their node, and an update applied elsewhere is no longer reported as rejected.
* A node gives up a lease call that the database never answers and asks again, so one lost connection no longer leaves a shard without an owner.
* From 0.10.0 on, standalone activities are kept apart by namespace.
* A worker's completion fails its workflow task if it answers an update again after rejecting it, or if it closes the workflow, answers an update and then rejects it, as in v1.32.0.
* An activity's options update, unpause and reset are carried out even if their request ID was used before.
* A closed run that a reset made refuses a signal that the reset only copied into it. It used to answer such a signal as a repeat.
* A signal, cancel, terminate, pause, query, update or activity call on a run that is deleted while the call is being handled answers NOT_FOUND instead of an internal error.
* A server stopped while it starts ends cleanly and frees its cluster, so the next one doesn't wait minutes. A claim it has just taken over from a crashed server still expires.
* A tokeirad that stops, by a signal or by itself, answers 503 on its readiness address at once, so a load balancer sends it no new clients while its open calls end.
* A starting node sends itself a Nexus callback only once it has the shard of the run that waits for it, so none uses up an attempt or delays other work.
* The outcome of a Nexus operation or cancel request is refused if its shard leaves the node meanwhile, instead of reported as recorded and lost.
* A Nexus completion can reach any node of a fleet. A node without the caller's shard asks the shard's owner and passes its answer on.
* Internal errors from standalone activity calls, and damaged values stored in parts, now carry v1.32.0's masked message. Their details stay in the server log.
* Workflow writes retry an Aurora DSQL conflict on any statement, such as one after a schema change, and no longer answer the client with INTERNAL.
* A start that loses its DSQL connection while it checks or prepares the schema looks again on another connection. It no longer fails when the work was already done.
* ResetWorkflowExecution retries an Aurora DSQL conflict, such as one after a schema change, and no longer answers the client with INTERNAL.
* The placement controller goes on placing shards when one of its calls to the store gets no answer.
* A worker's poll ends empty within a second when its task queue has moved to another node, so the worker polls again and reaches the new home.
* A node keeps at most 100 Nexus starts and 100 cancellations open for each namespace and endpoint, as v1.32.0 does. The others wait without using up an attempt.
* A Nexus task reaches a worker that polls at any node of a fleet, and the worker can answer at any node. It no longer times out because its caller is on another node.
* A worker sees the time that is left of a Nexus request over HTTP in the request-timeout and operation-timeout headers, as in v1.32.0, instead of the caller's values.
* A worker whose credential names one build can take Nexus operations without a timeout and attempts to start compute. Its poll failed with an internal error before.
* A Nexus cancel request of a workflow carries the operation token in the deprecated operation_id field as well, as in v1.32.0, for handlers that read only that field.
* In a cluster, schedules start, cancel and terminate every workflow. Before, such a request failed if another node owned the workflow.
* Schedules follow new time zone data within a day of an upgrade. A local time that has run doesn't run again, and one that was still to come isn't left out or counted as missed.
* A call that waits for an update accepted before its shard moved is woken by the outcome, and no longer reads the workflow's history 20 times a second.
* A workflow whose attempt to close failed takes signals and updates again once its shard has moved, also when the shard comes back to the same node.
* An update call that joins another whose admission fails answers UNAVAILABLE, so that clients retry it, instead of INTERNAL.
* When a query attempt ends, the queue releases its worker token. A malformed token returns InvalidArgument and an expired token returns NotFound.
* An update that a reset carried over is rejected when the worker ignores it, as any other update is, and its caller no longer waits in vain.
* An embedded engine that has ended, or whose start failed, no longer leaves idle tasks and its store in memory once the host has also dropped its endpoints.
* An update whose first caller leaves before it is admitted no longer keeps every later call with its ID waiting in vain.
* A child workflow shows the summary and details that its parent set for it, in its start event and when it is described.
* Describe, list, count, other reads and changes of search attributes retry an Aurora DSQL conflict, such as one after a schema change, and no longer answer with INTERNAL.
* A run that follows by continue-as-new, retry or cron no longer shows the summary and details that were set for the start of an earlier run.
* A standalone activity that DeleteActivityExecution deleted no longer shows in ListActivityExecutions and CountActivityExecutions.
* When a placement controller loses access to the store, nodes keep their routes and reconnect so they can learn about shards that moved.
* A worker that accepts an update without an accepted_request_message_id fails its workflow task, as in v1.32.0. The acceptance used to be recorded.
* After a restart, a refused reply to a speculative workflow task from before it answers NOT_FOUND and records nothing, instead of failing the task in history.
* When a ramp ends or moves to another version, a workflow whose first task on the ramp's version failed follows its task queue's routing again.
* A schedule in a time zone that the server doesn't know takes no scheduled actions and says so on describe, as the default scheduler does. Before, it ran in UTC.
* A schedule whose spec carries its own time zone data takes its times from that data. Before, the server checked and returned the data and went by the zone name.
* A write that loses every retry to other writes, or to a schema change, answers UNAVAILABLE instead of INTERNAL, so SDKs send the call again.
* On a worker deployment, a query that waited for a workflow task reaches a worker of the run's version once the task or the run ends. It used to time out.
* After a restart, a query no longer waits for an update's workflow task that was lost before a worker started it. It used to time out.
* An embedded engine that runs out of time before it records its migrations leaves the store open to the earlier release. The next start may have to wait for up to six minutes.
* A stop no longer waits for ever for the last in-memory snapshot. It gets 30 seconds, and if the disk is slower, the snapshot before it stays in place.
* Dropping an engine, or no longer waiting for its shutdown, now also calls off a snapshot that is being written. Before, a slow disk could later put it over a newer one.
* A query no longer times out when the workflow task it waits for ends as the query arrives, with a reply whose worker has hung up, or because the run timed out or was reset.
* A repeated update whose first request is rejected just then is admitted as a new update, as Temporal v1.32.0 does. It used to answer NOT_FOUND.
* An engine that stops no longer works through every due schedule, component timer and worker compute namespace first. It finishes only what is under way.
* An update that is sent again after its workflow's shard moved no longer waits without end if the workflow task that carries it was lost in the move.
* A call whose time ends just before the worker rejects its update answers with the stage ADMITTED, as in Temporal v1.32.0. It used to answer NOT_FOUND.
* A batch operation on a workflow listed without a run ID acts on its current run, resets and deletes a closed one too, and follows it to a new run, as v1.32.0 does.
* An update of one field of a workflow's priority, by a client or a batch operation, no longer undoes another client's change of another field made meanwhile.
* An in-memory server with many waiting workflow tasks goes on finishing work. Before, each search for a task held up every other request, for longer the more tasks waited.
* A server that has no DSQL connection yet at its start now waits up to 80 seconds more for one. It used to give up after one second.
* Shutting down an embedded engine also ends the namespace deletions and batch operations begun on it, instead of leaving them at work in the host process.
* A batch reset by build ID honours current_run_only. If the answer to a reset is lost, the next attempt repeats it for the same run, also when the target names no run ID.
* If the database is away when an activity reports its outcome to the engine component that started it, the outcome is delivered again later. It used to be lost.
* A start leaves one line in the log if the database or another node doesn't answer, or the server is at fault. A refused start leaves none, also for want of a database connection.
* An in-memory server with many stored workflows stands still for a sixth of the time when it needs more room for them, 0.13 seconds instead of 0.75 at 230,000 workflows.
* A fleet waits for a standalone server or embedded engine to release the store before taking shards. A crash costs up to six minutes of waiting and an orderly stop costs none.
* Schedules accept a versioning override in their action and return it on describe. The workflows that they start run without it, as in v1.32.0.
* `tkr schema setup` and preparation of an existing DSQL store start independent index builds together and validate them before publishing their migrations.
* Nodes preserve unreadable deployment data and return retryable errors for later stored forms and exhausted DSQL reads during upgrades.
* Repeated cancel and terminate calls on a standalone activity get Temporal 1.32's answers, and a cancel before pickup keeps its reason as details.
* Nexus endpoints are kept in the store. They outlive a restart, and every server of a fleet can use an endpoint as soon as it was created on any of them.
* If a worker goes away before its workflow task has started, a worker that may take the task now gets it at once. If the start was already saved, the task returns when it times out.
* On DSQL, Nexus operations scheduled before the upgrade finishes wait for missing endpoints until you recreate them or the operations time out. Describe shows them as blocked.
* Pausing a workflow that is already paused, or unpausing one that is not, is now refused with the error text of v1.32.0.
* A reset, alone or in a batch, now applies the priority that its options bring to the new run. It was dropped before.
* Deleting a running standalone activity terminates it first, so callers that wait for it on that server get its outcome or NOT_FOUND at once.
* A node can route from the readable part of a later worker deployment and refuses changes that would discard unreadable routing data.
* An in-memory server that recovers many open workflows holds up other requests far less. Before, reading each 100 of them took up to 1.6 seconds with 230,000 workflows.
* A completion callback has 10 seconds and is then retried, as in Temporal 1.32. A workflow's had 60 seconds before, and a standalone activity's had no limit.
* Describing a schedule returns its action as it was sent, down to fields left out or empty. An invalid retry policy makes each start fail, as in v1.32.0.
* A receiver of completion callbacks that doesn't answer no longer delays a server's start, the timeouts of other standalone activities, or calls that close or delete one.
* An older-style versioning override whose pinned version and deployment differ now pins to the pinned version, as in v1.32.0.
* Nexus operations go on calling the same endpoint when it is renamed or its name goes to another one. The scheduled event's endpoint_id holds the ID, and no longer the name.
* A task whose fairness weight is infinite now goes at once to the server that serves its queue. That server used to refuse it, and the task waited up to a second.
* A schedule can be created without an action, as in v1.32.0. It starts nothing until an update brings one.
* Startup names the index still waiting when the five-minute deadline for building indexes expires.
* A damaged history, run or standalone activity now returns UNAVAILABLE with the message “internal history service error”.
* Startup stops before claiming shards if another process holds the metrics address.
* A task whose fairness weight is not a number now reaches a worker even if its first delivery is lost. It used to be passed over for ever, and its workflow or activity stood still.
* A worker now sees the endpoint's name in each start and cancel request of a workflow's Nexus operation. It was empty before.
* The ID of a standalone activity can be used again as soon as the activity has closed. Until now it stayed taken while a completion callback was still to be delivered.
* An activity now starts if its retry policy's backoff coefficient is infinite or not a number. Every poll for it used to fail, so it never ran.
* Deleting a namespace now deletes its standalone activities too, as v1.32.0 does. Callbacks that they haven't sent by then are lost.
* A damaged workflow run no longer blocks recovery of its shard or hides other tasks on the queue. The log identifies the affected run.
* A strong DescribeNamespace read returns DATA_LOSS for a damaged namespace document, as in Temporal v1.32.0.
* What another node starts in a namespace just after its deletion is now deleted too. It could stay in the store after the namespace had gone.
* A failed workflow is now retried after the `next_retry_delay` that its failure asks for, up to the policy's maximum interval. It was ignored before.
* A workflow run that times out is no longer retried if its policy excludes `TemporalTimeout:StartToClose`, and its last event says why no retry follows.
* A poll for a standalone activity's outcome waits up to 29 seconds instead of 19, ends a second before the caller's deadline, and leaves the run ID out of an empty answer.
* A retry, cron or continue-as-new run now names itself as its original run, as in Temporal. SDKs showed the first run of the chain there.
* A parent workflow now gets the result of a child that was reset, and a child's start event names its first run. The parent waited forever before.
* A workflow that was reset no longer takes a child that an earlier run of its chain left behind for its own.
* Failed and cancelled Nexus operations send Temporal's failure body and completion headers. A local callback can still use the older form if only that form fits.
* A node on DSQL that runs short of open files or memory goes on serving with 50 connections, or as many as still fit, but at least five. A warning names the limit to raise.
* A connection that can't be accepted no longer ends the server for /metrics, /healthz and /readyz. It warns and goes on, so a platform doesn't restart a healthy process.
* A retry, cron or continue-as-new run that follows a child reset on 0.9.1 now names the first run of its chain, as in Temporal.
* If 0.9.1 reset a child and its new run is still stored, the parent now gets the result and its close policy applies. Describe shows the first run of children that 0.9.1 started.
* A damaged workflow run no longer fails calls that describe or list worker deployments or query pinned workflows. Until it is repaired, a draining version stays so.
* Without a free file, the listeners for clients and Nexus completions no longer keep a processor busy. They wait a moment after a failed accept, and warn at most once a minute.
* Queries that ask to reject a closed workflow return its status even when no worker has started the first workflow task.
* A repeated DeleteNamespace with a longer delay now keeps that delay even if it arrives as the namespace is about to be removed. The namespace could go at once.
* Workers returning after an outage skip queries whose callers timed out or disconnected while waiting.
* Waiting queries follow a workflow’s auto-upgrade to the new worker version while pinned workflows keep their version.
* A Nexus endpoint keeps a description that is present and empty, as in Temporal v1.32.0. It came back as an endpoint without a description.
* Without a maximum, an initial retry interval of about three years or more gets v1.32.0's default maximum in a standalone activity, and a schedule's start fails if that is invalid.
* Queries reach workers on another server even when the workflow is idle, and workers can return answers through any server.
* A damaged row of a workflow's outgoing signal, child start, cancellation or Nexus call no longer stops those of all other workflows on its shard.
* ListArchivedWorkflowExecutions now refuses every request, as Temporal does without visibility archival. It used to answer with records of the visibility store.
* A sticky worker keeps its query window after the caller times out. If the worker never answers, later queries use the normal queue once the cache clears.
* Workflow queries wait up to 30 seconds or your shorter deadline. Only a queue without a waiting worker or a recent poll returns FailedPrecondition one second early.
* A direct query returns NotFound for a deleted run or Unavailable for damaged state or history as soon as the server reads it. A worker that claims it gets an empty poll.
* During an upgrade, a workflow's Nexus callback waits for the upgrade to finish if only the new release can read its failure within the body limit.
* Nexus starts, cancels and callbacks follow redirects as Temporal does. A 307 or 308 no longer sends an operation's input, result or callback token to another address.
* If shutdown interrupts a sticky worker's query reply, the caller gets Unavailable and can retry.
* Disconnecting during termination does not cancel deletion. If termination commits but the server cannot confirm removal, a warning gives you the run ID to retry.
* When a 0.9.x node stops early in an upgrade, the others get its shards one at a time and once each. A repeated offer made such a node recover a shard again that it already served.
* An activity poll or a workflow reset that meets a shard on the move to another node gets UNAVAILABLE, which SDKs retry, instead of INTERNAL.
* Repeating a namespace deletion gives other nodes time to notice it even when both deletions have the same removal deadline.
* Before an upgrade moves shards, the controller gives another 0.9.x node a turn if the first keeps sending heartbeats without taking a free shard.
* A shard with a long backlog of signals, child starts or results to deliver no longer makes its server read the same rows again and again.
* Child workflows, signals and cancellations between workflows, and results to parents no longer wait up to 3.5 seconds each on a quiet server with many shards.

### Security

* serde_json 1.0.157 closes RUSTSEC-2026-0649 and RUSTSEC-2026-0650.
* aws-smithy-json 0.62.7 closes RUSTSEC-2026-0661.


















































## 0.9.1 on 2026-12-13

### Fixed

* Schedule, Worker Deployment and task-queue configuration calls are now authorized against their namespace before they act, over gRPC and the HTTP API, as in v1.31.0.

## 0.9.0 on 2026-12-06

### Added

* An application can serve its own CHASM components from nodes it builds with `NodeBuilder`, which starts, serves and drains as `tokeirad` does with its libraries registered.

### Changed

* tokeirad now retires each gRPC client connection after five minutes, as Temporal v1.31.0 does, and node-to-node calls retry once when a retiring connection cancels them unsent.
* tokeirad moves to tonic 0.14.9, so an HTTP/1 client that sends no request headers for 30 seconds is now disconnected.
* Namespaces registered at runtime lived only in memory before; register them again after upgrading, and they get new IDs.
* Upgrade with every node stopped and apply migrations V135 and V136; the default namespace keeps its ID.

### Fixed

* Activity and workflow retries now match v1.31.0 when the next attempt would start exactly at the expiration, after an activity timeout, and after an options update.
* Shutdown now stops a running visibility repair pass rather than spending its whole deadline and leaving the embedded owner claim to expire, and its error names each failed stage.
* Child workflows, continue-as-new runs and scheduled starts now fill unset retry policy fields with v1.31.0's defaults, so their retries back off as they do there.
* Workflow activities now retry and time out as they do in v1.31.0, honour a failure's requested retry delay, and refuse a worker's cancel unless cancellation was requested.
* Workflow activities now default and validate their retry policy as v1.31.0 does, so an invalid policy fails the workflow task with v1.31.0's message.
* Timeout failures now name the server as their source, and an activity's final timeout failure carries the previous attempt's failure as its cause.
* A namespace now keeps its description, owner email and data, which an update replaces or merges as v1.31.0 does, and Describe and List return them.
* A history long poll now waits 20 seconds in all rather than 20 after each wake, and ends a second before a sooner caller deadline with an empty page, as v1.31.0 does.
* A history long poll no longer misses an event that commits just before it starts to wait, which could hold its answer for up to 20 seconds.
* tokeirad now sets TCP_NODELAY and TCP keepalive on accepted connections and pings idle gRPC clients, as Temporal v1.31.0 does, so small replies no longer wait for a delayed ACK.
* Completing a workflow task that starts, signals or cancels a workflow in an unknown namespace now fails with NotFound and records nothing, as in v1.31.0.
* A namespace deletion now carries on after a restart, removing the namespace once its runs are gone and its delete delay has passed.
* Each namespace now gets a random ID when it is registered, as in v1.31.0, rather than one derived from its name.
* Namespaces are now stored durably and shared by every node, which loads them at startup and reloads them every 2 seconds, as v1.31.0 does.

### Security

* kube 4.2.1 closes RUSTSEC-2026-0600.
































## 0.8.0 on 2026-11-25

### Added

* Add `tokeira_dsql_operation_round_trips`, the round trips of each DSQL operation by cause and transaction outcome, and `tokeira_dsql_unattributed_statements_total`.
* `tkr image build` derives its build manifest twice and exports no image whose `tokeirad --version --json` differs from that manifest in any field.
* A component can set search attributes and user metadata on the standalone activities it starts, so a visibility query can find them.

### Changed

* Eager activity execution is now off by default. Set policy.compatibility.enable_activity_eager_execution to true to turn it on.
* A completion is no longer limited to three eager activities.
* A workflow task that only heartbeats now times out after 30 minutes without progress, and its worker receives NOT_FOUND.
* DSQL connections now begin `application_name` with `tokeira/<version>`, so Aurora DSQL Database Insights attributes their load and plans to Tokeira.
* DSQL refills now open up to eight connections at once, give up on a connection attempt after 30 seconds, and back off exponentially while connects fail.
* DSQL connections now share AWS credentials until shortly before they expire, instead of fetching credentials for each connection.
* DSQL connections now live 50 to 54 minutes instead of 10 to 12, so a fleet spends far less of the cluster's connection rate replacing them.
* Nodes now share DSQL's connection rate through one DynamoDB item, and keep creating connections at their budget share while DynamoDB is unreachable.
* A commit for a workflow that is not a child now makes one round trip fewer to Aurora DSQL.
* A commit to Aurora DSQL makes up to three round trips fewer, as it skips the dispatch and operation rows its run holds none of; an activity heartbeat takes six instead of nine.
* Due timers for runs on different lanes now fire concurrently, so a burst of due timers no longer fires one lane commit at a time.
* A commit that dispatches a sticky workflow task, or a task routed by worker deployments, no longer reads the run back from storage to route it.
* The activity timeout scanner reads each run once per reconciliation pass instead of once per open activity, so a run with many open activities costs one read per pass.
* An overloaded lane or workflow run now answers RESOURCE_EXHAUSTED at once instead of making the caller wait for room.
* Different runs on one lane now run concurrently, up to the node's commit capacity, and lanes report their in-flight activations and refusals.
* Workflow tasks, sticky ones included, are pushed to their task queue's home when scheduled, and a lost sticky task is sent again at once. Upgrade with every node stopped.
* Tokeira's crates now require Rust 1.99 or newer.
* `tkr image build`, the bundle build of `tkr deployment create` and the release train run on stock Dagger v1.0.0-beta.27 through tokeira-dagger-sdk 0.9.0.
* `tkr` refuses to open a Dagger session inside another one, and names the variables to unset.
* Embedded DSQL startup now names a held owner or migration lease, a required or incompatible schema, or a too-long ownership wait, and `EmbeddedEngineStartError` is non-exhaustive.

### Removed

* Nodes no longer lease DSQL connection slots, and platforms no longer provision that table; `infrastructure.dsql.conn_lease_table` still loads and is ignored with a warning.
* Remove `tokeira_runtime_lane_carry_overs_total`, which measures nothing now that runs on one lane run concurrently.
* Remove `tkr image push` and `tkr image mirror`.
* Remove `tkr ci`.

### Fixed

* On a node that owns many shards, outbound work, such as starting a child workflow, no longer waits many seconds to be picked up.
* On a cluster of more than one node, activity polls now reach the node that serves their task queue.
* The new workflow task that RespondWorkflowTaskCompleted returns is now started by the completion itself, so another worker's waiting poll can no longer take it first.
* Eager activities that RespondWorkflowTaskCompleted returns are now started by the completion itself, so another worker's waiting poll can no longer take them first.
* DescribeWorkflowExecution now includes the pending workflow task's original scheduled time.
* After a workflow task fails or times out while its workflow is paused, unpausing now schedules a new task with the correct attempt and history.
* When a workflow task is failed because too many events were buffered, its retry now takes the next attempt number, unless the task was on a sticky queue.
* Workflow task timeouts now fire at their deadline rather than up to a second late.
* Activity timeouts now fire at their deadline rather than up to a second late.
* Nexus operation timeouts and retries, completion callback retries, and newly started workflows' timeouts now fire at their deadline rather than up to a second late.
* Timers, start delays, standalone activity timeouts and activity retries now take effect at their time rather than up to a second late.
* With in-memory storage, timers started before a reset point that are still pending now fire in the reset's new run.
* A timer canceled and started again with the same id can no longer fire at the canceled timer's time.
* An activity that a worker started before the server had recorded the attempt now still times out on its heartbeat and start-to-close deadlines.
* An activity retried while its previous attempt was still heartbeating no longer times out before its new attempt starts.
* An activity timeout no longer closes or retries an attempt that started or heartbeated just before the timeout was applied.
* When no DSQL connection is free, requests now fail with `RESOURCE_EXHAUSTED`, which SDKs retry with backoff, instead of `INTERNAL`.
* A DSQL connection broken by a network, TLS or protocol failure is now discarded instead of being handed to a later request.
* Under load, requests no longer fail for want of a DSQL connection while an earlier request's connection is still on its way back to the reservoir.
* A node now holds no more DSQL connections than its target while all of them are in use, rather than opening more as they are checked out.
* A storage call now waits up to a second for a DSQL connection when none is ready, instead of failing at once with RESOURCE_EXHAUSTED.
* A node now starts serving with the DSQL connections it holds after its 30-second warmup, rather than failing to start.
* A node now keeps its last DSQL connection budget through a controller outage, instead of dropping to one connection when the budget expires.
* An activity start on Aurora DSQL reads only the history batch that holds its input, not a hundred, as each history read checks its run's preparation once per statement.
* Task polls now answer empty a second before the caller's deadline instead of running past it, and a task matched at the end of a poll still starts.
* Under controller-managed placement, a node whose shard lease has lapsed now stops starting writes at its lease deadline, so it no longer holds back the node taking over.
* Workflow task delivery now drops stale offers promptly when queue ownership changes and prevents one queue home from suppressing another's work.
* A started activity's start-to-close and heartbeat timeouts are no longer missed until a later full scan when its start, heartbeats and retries update tracking out of order.
* A partly ramped worker deployment now sends the same workflows to its ramping version as Temporal does, so some auto-upgrade workflows change version once after the upgrade.
* The release train installs a checksum-verified GitHub CLI 2.65.0 for its release-notes step, in place of a container image that cannot be pulled.
* An activity whose task queue is served by another node now reaches a polling worker promptly, instead of waiting for that node's next discovery pass.
* An activity whose workflow has requested its cancellation now ends on its next failure or timeout, as Temporal does, instead of being retried.
* Workflow rules checked when an activity attempt fails or times out now see that attempt, and a paused activity now stays paused when its retries are used up, as Temporal does.
* With standalone activities on, an activity poll now serves whichever of a standalone or workflow activity arrives first, as Temporal does, instead of waiting out its timeout.
* An embedded engine on DSQL that takes over after an unclean stop now keeps renewing its ownership while it waits, instead of shutting itself down soon after it starts.

### Security

* rustix 1.1.6 closes RUSTSEC-2026-0486.
* url 2.5.9 closes RUSTSEC-2026-0592.























## 0.7.0 on 2026-11-04

### Changed

* The DSQL schema drops the unused activity_state table and its three indexes; apply the migration with tkr schema setup.
* Projection metrics now describe passes, replacing the checkpoint and worker lag metrics, and the ProjectionCheckpointLag alert is now ProjectionLagHigh.
* A tokeirad without a placement controller now refuses to start while another holds its DSQL cluster, and after a crash its replacement waits up to six minutes.
* The first start after upgrading copies the visibility attribute index into a new layout before serving, taking longer the more attributes a cluster holds.
* The visibility projector now applies runs in different rollup stripes concurrently, so List and Count catch up sooner under load.
* Controller-managed clusters need a peer credential file on every node: generate one with tokeirad, stop every node, and set it in each node's configuration before restarting.
* An open run from an earlier release recovers its completed updates when it loads, unless it was reset before 0.6.0; until its next commit, each load rereads its history.
* Deliver activities through bounded queue-home discovery and fenced execution-owner starts, with durable request receipts for lost replies and complete acquisition repair.
* Upgrade with every node stopped: apply migrations V128–V132 and use TKW4/snapshot-8 capable binaries throughout.
* Remove BacklogConfig, RuntimeConfig.backlog and max_dispatch_reconciliations_per_scan settings.
* The legacy backlog table remains for bounded conditional disposal.
* Older binaries cannot read TKW4 state; rollback requires a compatible binary or restoration of the pre-upgrade database, not an in-place schema downgrade.
* Upgrade a DSQL database that holds runs with every writer stopped, then run `tokeirad storage outbound-recovery` plan and apply; see docs/operations/outbound-recovery-cutover.md.

### Fixed

* Visibility counts stay exact when an apply fails partway, and grouped counts no longer fail on DSQL.
* A workflow start no longer strands its first workflow task when its reserved poll meets other work or its deadline, or when the start's caller gives up.
* On DSQL, a run's state or history batch that encodes to more than 1 MiB is now stored in parts, so its commit, reads, reset and deletion succeed.
* List and Count no longer miss transitions or stop updating, and the projection log no longer grows without bound.
* A run's TemporalUsedWorkerDeploymentVersions list follows Temporal v1.31.0's rules from its next workflow task completion.
* Workflow dispatch repair now rejects stale owners after lease takeover or release while allowing compatible lease renewal.
* A run whose search attributes need thousands of index rows now appears in List and Count, instead of its visibility staying stale.
* On DSQL, a standalone activity's state or a worker invocation request that encodes to more than 1 MiB is now stored in parts, so its writes and reads succeed.
* An update to a paused, failing or closing workflow is refused as Temporal v1.31.0 refuses it, and a worker message for a completed update fails the workflow task.
* On DSQL, visibility images and memos over 1 MiB are now stored in parts, so commits, projection applies and visibility reads preserve the whole value.
* Continue-as-new, retry and cron successors are now written with their run’s close, so a crash or a drain no longer ends the chain.
* Workflow successors now preserve the correct metadata, failure and last-result fields, continue cron after exhausted retries, and honor minimum start delays.
* Workflow outbound work survives restarts and ownership changes; resets publish complete state, and oversized successors retain their execution chain.
* Validate timeouts and delays as Temporal does: refuse negative values and cap long ones at 100 years.
* A visibility read or write cancelled while starting its transaction no longer leaves that transaction open on a pooled connection.
* Deleting a workflow run on DSQL now removes all of its rows; earlier versions could leave part of its history behind.

### Security

* rustls 0.23.46 closes RUSTSEC-2026-0346, RUSTSEC-2026-0347, RUSTSEC-2026-0348 and RUSTSEC-2026-0349.
* rustls-webpki 0.103.16, webpki-roots 1.0.10 and webpki-root-certs 1.0.10 close RUSTSEC-2026-0381, RUSTSEC-2026-0382 and RUSTSEC-2026-0383.
* tokio 1.51.6 closes RUSTSEC-2026-0386, and ctutils 0.4.5 closes RUSTSEC-2026-0385.
* pulldown-cmark 0.13.5 closes RUSTSEC-2026-0414, and turning off connectrpc's unused zstd support closes RUSTSEC-2026-0391, -0398, -0403 and -0410.
* Update pulldown-cmark to 0.13.6 and ZIP to 9.0.4 for RustSec advisories, preserving the existing Dagger SDK session contract and removing obsolete ZIP exceptions.

























## 0.6.1 on 2026-10-12

### Changed

* YAML parsing now uses serde-saphyr, and Kubernetes clients use kube 4.2 while retaining the Kubernetes 1.33 API types.
* Workflow tasks now use durable discovery by default, with cross-node starts and replies replacing legacy workflow backlog delivery.

### Fixed

* DSQL defaults now use matching shard and bundle counts; configure both to the existing placement count because unequal values are rejected.

## 0.6.0 on 2026-10-11

### Added

* The runtime reports each lane's backlog as tokeira_runtime_lane_queue_depth and how often its runs interleave as tokeira_runtime_lane_carry_overs_total.
* tokeira_runtime_scanner_stale_deleted_total counts the due timer rows the scanner deleted because their run was gone.

### Changed

* tokeira-storage's RunRepository gains delete_due_timer_if_matches, and DueTimer carries the fire time it was read with.
* Shard recovery and worker-compute sampling read only runs that hold recoverable work, indexed by a new workflow_hot column (migrations V072 and V073).
* DSQL commits no longer copy each activity into the activity_state table, which nothing read; activities stay in run state, and run deletion still clears old rows.
* Upgrade with every node stopped.

### Fixed

* Workflow admission and task-token epochs now use execution homes, and startup repairs legacy reset placement before serving.
* A node that has lost an execution home's lease can no longer commit writes for that home; every write of a run now checks the lease in its own transaction.
* A runtime lane no longer deadlocks when its mailbox is full and another run's command waits behind the active run; lane commands keep arrival order.
* A run closed by its worker now deletes its pending timers, whose rows were rejected on every timer scan and could stop a shard's timers from firing.
* A closed run's activities no longer accept heartbeats or retry after a failure or timeout; their calls answer that the workflow execution already completed.
* The timer scanner deletes a due timer whose run has closed or no longer exists, so rows left by earlier releases stop blocking a shard's timers.
* DescribeWorkflowExecution now lists the pending activities of a terminated, timed-out or reset run, as Temporal does, instead of dropping them at the close.
* By-id activity calls on a closed workflow run now answer that the workflow execution already completed, even when the activity is gone or never started.
* Shard recovery on DSQL no longer fails binding its page sizes, elapses a delayed start instead of firing a timer, and skips timer rows the engine rejects.
* A shard takeover no longer times out an activity that is still heartbeating. Each heartbeat's time is stored with the run, and Describe reports last_heartbeat_time.
* A single node without a placement controller now runs the recovery sweep for each shard at startup, so pending workflow tasks and timeouts resume after a restart.
* On DSQL, demoting a task whose copy the durable backlog already holds no longer fails the grace scanner's whole batch on every retry; the stored copy is kept.
* A child workflow start that hits a transient error is now retried, as Temporal does, instead of being reported to its parent as failed, and so is its confirmation.
* Histories longer than 1,000 events on DSQL are no longer cut short, and GetWorkflowExecutionHistory and its reverse page at most 256 events, as Temporal does.
* Requests over Temporal's payload limits (2 MiB per payload or memo, 100 search attributes within 40 KiB) are refused, or recorded as server failures, as Temporal does.
* A workflow task's command over Temporal's payload limits now terminates the workflow, as Temporal does; too many search attributes or Nexus operations fail the task.
* A run over Temporal's history, history batch or state limits is now terminated, as Temporal does; buffered events and stored activity failures are bounded too.
* A run now refuses signals past 10,000 and updates past Temporal's in-flight, payload and total limits, answering each caller, and a signal's sender, as Temporal does.
* Workflow commits carry deployment-version projection history in run state, avoiding reads of prior projection images while preserving visibility output.
* Paused workflows no longer start queued tasks, stale offers cannot start a retried workflow-task attempt, and reset successors place their timers at the execution home immediately.
* The migration runner and `tkr schema setup` now retry a schema conflict and wait for index builds, as engine startup does.
* Sticky workflow-task schedule-to-start deadlines now survive shard recovery, even after sticky affinity is cleared, and a concurrent start keeps its timeout.
* After a restart, a client's retry of an update the run admitted is delivered and answered, no empty workflow tasks repeat, and updates a reset reapplied count as in flight.
* Building the Rust workspace no longer requires a system protoc installation. Temporal SDK and Tokeira API bindings use protox, matching the repository's protobuf generator.
* Recovery now scopes timeout and callback tracking to the current shard acquisition and preserves replacement entries during concurrent scans.
* Deletions, resets and backlog spills now stay within DSQL's transaction limits, and a reset no longer leaves two runs open when a start lands while it runs.
* Activity inputs and headers now live only in history, so a workflow with many large pending inputs keeps committing, and each start reads them from history.
* A signal to another workflow that names no namespace now reaches it in the sender's namespace, and the events resolving such signals and cancel requests name that namespace.
* A distributed tokeirad now refuses to start on a DSQL schema its release can't run on, and `tkr schema setup` now migrates Compose and ECS deployments.





























## 0.5.1 on 2026-10-02

### Fixed

* An event recorded while an update's speculative workflow task is in flight no longer reuses the task's event ids; child, Nexus, external-workflow and pause events now buffer.





## 0.5.0 on 2026-09-28

### Changed

* tokeira-proto's connect bindings regenerate on buffa 0.9; handlers take ServiceRequest or InboundStream, and stream items expose their zero-copy view through view().

### Security

* connectrpc 0.8.2 closes RUSTSEC-2026-0304 for the conformance control listener; ringbuf 0.5.2 closes RUSTSEC-2026-0293; chacha20 moves off the yanked 0.10.0 to 0.10.2.
* connectrpc 0.9.1 closes RUSTSEC-2026-0304 on the placement controller's membership stream; the workspace moves to one connectrpc 0.9 and buffa 0.9 line.

## 0.4.1 on 2026-09-19

### Added

* tokeira_engine::chasm now carries the Component derive, every contract a library names, namespace_id_for, and TypedEngine::reference to resolve a run by business id.

## 0.4.0 on 2026-09-17

### Added

* CHASM tasks carry stable names and task-owned codecs; libraries register typed pure and side-effect handlers and search-attribute definitions.
* Standalone activities persist completion callbacks and a deployment-version target and drive callback delivery through registered tasks, gated off.
* Standalone activities deliver completion callbacks over Nexus or into a staging component; versioned standalone tasks go only to scoped workers of the matching release.
* Embedders build the engine with extension CHASM libraries, executors and a clock behind the chasm-extensions feature; a config key gates standalone-activity callbacks.
* Embedded CHASM applications can list and count their component executions with scoped pagination and typed visibility attributes.

### Changed

* CHASM current-run pointers are keyed by archetype in a new table; legacy activity pointers are backfilled at engine start and the old table stays read-only.
* CHASM runs registered pure tasks, fences external outcomes, and rebuilds pending timers and effects from committed state on startup and periodic scans.
* Crate and readiness documentation describes the CHASM plane as an extension surface: registered libraries, typed handlers, the executors and rebuild scan, the archetype pointer.

### Fixed

* Standalone activity starts now commit atomically, preventing stranded runs and reporting state_transition_count as 1 immediately after start, matching Temporal v1.31.0.
* Concurrent starts fence the current-run pointer, so duplicate request IDs return one execution, and losing creates leave no orphaned nodes.
* The CHASM rebuild pass isolates an execution it cannot serve instead of stalling every other one; start refuses storage it cannot serve and names why.
* A scoped worker can claim a versioned standalone activity when the CHASM clock is a simulation clock; task-token provenance now expires on real time.
* Advance the DSQL schema contract to V071 so default-gate embedded startup installs and accepts the CHASM pointer and backfill tables.

### Security

* rustls 0.23.45 closes RUSTSEC-2026-0285 (TLS 1.3 handshake messages accepted across encryption levels); aws-lc-rs and rustls-webpki move with it.







## 0.3.1 on 2026-09-07

### Fixed

* Existing embedded DSQL now honors the configured database endpoint through wake refresh and reports the pool locator, enabling PrivateLink without new configuration fields.

## 0.3.0 on 2026-09-06

### Added

* Visibility queries resolve predicates against registered fields and validate literal types before execution; an absent or blank predicate matches every execution in scope.

### Changed

* Public storage signatures now use SQLx 0.9 types; the Aurora DSQL connector moves to 0.2.2 in the 0.3.0 release train.
* The gRPC edge, in-process endpoint, listeners, and generated bindings move to tonic 0.14, prost 0.14, and hyper 1; public message and status types change accordingly.

### Removed

* Regenerating the protobuf bindings no longer needs a system `protoc`; `proto-sync` compiles the vendored protos in pure Rust.

### Security

* Remove the legacy AWS HTTPS client and its four rustls-webpki and h2 advisory exceptions from the workspace.

## 0.2.0 on 2026-09-06

### Added

* Workflow-task started events and poll responses carry Temporal's continue-as-new advice (`suggest_continue_as_new`, its reasons, and the persisted history size).
* Embedded engines can attach a TCP listener after startup (`Engine::listen`) that serves the same Temporal gRPC services as the in-process endpoint.

### Changed

* The embedded engine's client seam moves to Temporal Rust SDK 1.0.0; embedding hosts should upgrade their SDK pins to match.
* AWS SDK clients in the published crates no longer enable the legacy rustls connector, and Postcard drops its unused heapless default; formats and behaviour are unchanged.
* Scoped worker credentials may describe their own namespace by exact name, so standard Temporal SDK Workers (Core-based Python, TypeScript, .NET, and Rust) start on the scoped credential alone; describing a namespace by ID, listing namespaces, and every namespace mutation stay denied.
* Describe reports the history size accounted at commit; state and history blobs gain versioned envelopes, so stores written by 0.1.2 must be recreated before upgrading.

## 0.1.2 on 2026-09-03

### Added

* Add a deterministic, resumable release engineering pipeline.

### Changed

* The embedded engine's client seam moves to Temporal Rust SDK 0.8.0; embedding hosts should upgrade their SDK pins to match.

### Fixed

* Bound Aurora DSQL connection-class pressure warnings: sustained permit contention warns at most once per minute per class instead of flooding the log.
* Validate a rendered configuration root standalone: artifact validators now live in the production validation module, and tkr validates an explicit rendered root without deployment admission.

