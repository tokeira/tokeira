# Changelog

All notable user-facing changes to this project are documented here.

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

