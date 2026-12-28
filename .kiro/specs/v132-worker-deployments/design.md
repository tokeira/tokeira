# Design Document: v132 Worker Deployments

## Overview

`1.32.0` changes Worker Versioning in five places a client can see: a one-time
override, an explicit child override, reactivation on by default with a revision-keyed
skip, a revision rule for target-change notification, and two request checks. It also
chooses a task queue's current and ramping version across deployments as `1.32.0`
does, and reports a version's compute status from a check of its compute provider.
This design maps each onto Tokeira's existing seams: the edge override translation,
the kernel's per-run versioning state, the runtime's child and start paths, the
single-document deployment registry, and the worker-compute controller.

## Architecture departures

Tokeira reaches `1.32.0`'s answers with a different mechanism in five places. Each is
stated so it is not mistaken for an oversight.

1. **No version or deployment workflows.** `1.32.0` keeps each deployment and version
   in an internal workflow and changes them by signal and update
   (`service/worker/workerdeployment/version_workflow.go`, `workflow.go @ v1.32.0`).
   Tokeira keeps one CAS-guarded document per deployment
   (`crates/tokeira-storage/src/dsql/worker_deployment_repository.rs:1-6`). So:
   - The registry checks status on each conditional write. This ensures one
     move to `DRAINING` per eligible period across processes. Each process
     suppresses repeated work only through the deployment generation
     that a successful attempt read or stored.
   - Demotion is part of the set-current or set-ramping transition. Both `1.32.0` paths
     (update-based by default, signal-based behind a key that is off) end in the same
     routing config and `DRAINING` status, which Tokeira commits at once.
   - A list page cannot hold two runs of one deployment, and deleting a version cannot
     meet a missing version workflow, so the deduplication and delete-missing fixes
     have no Tokeira counterpart. Requirement 10 pins both answers with tests.
2. **History is authority** (`AGENTS.md` §3). A one-time override is set by the
   existing `WorkflowExecutionOptionsUpdated` event and cleared as a consequence of
   `WorkflowTaskCompleted`; no new event kind is added, and replay derives the same
   state. A child override is recorded on the initiated event, as `1.32.0` records it.
3. **The kernel stays pure** (`AGENTS.md` §2). The kernel gains two override forms,
   one optional field on the child command and event, and a revision on the
   notification lineage. Every mutable observation (membership, routing revision,
   status) is resolved by the runtime and passed in, as the existing versioning
   transitions do.
4. **Storage** (`crates/tokeira-storage/AGENTS.md`). Run state, history batches and
   the deployment document are postcard blobs, which are positional
   (`crates/tokeira-storage/src/codec.rs:1-45`; `crates/tokeira-storage/src/dsql/codec.rs:58-72`).
   Routing revisions use state section 13. A history batch has section 27 for activity
   build flags set to true, task start stamps, nonzero redirect counters,
   child overrides, legacy build inheritance and nonzero routing revisions. Command annotations and
   Nexus cancellation failures share that section. The shared
   encoding rules are in `.kiro/specs/temporal-v1.32-compatibility/design.md`
   under Stored history across the delta specs. The worker-compute
   controller record, which is not run state, gains the provider check result as a
   value written after the record, under the record's own `format_version`
   (§ Compute status). No table, column or migration is added.
5. **Provider check in the controller.** `1.32.0` validates a compute configuration in
   a per-version controller workflow by calling the cloud provider's API for each
   group's provider type (`wci/workflow/activities.go:187-254`;
   `wci/workflow/compute_provider/aws_lambda.go:54-79`, for example). Tokeira asks a
   remote provider for capacity through a registered Nexus endpoint and runs no
   provider in-process, so its Provider_Check confirms what its controller needs: the
   endpoint is registered, and the provider and scaler are ones it can drive. The
   controller performs this check independently of admission so an operator can
   create the version and the endpoint in either order (§ Compute status).

## Dependencies and non-goals

- Owned elsewhere: `update_time` on the options response
  (`.kiro/specs/v132-lifecycle-fidelity/`); `time_skipping_config` on the options
  update (`.kiro/specs/v132-gated-surfaces/`).
- Not adopted: `matching.enableWorkerDeploymentVersionDemotionSignal`,
  `worker.reactivationSignalDedupCacheMaxSize`,
  `workercontroller.periodic_validation_interval_s`,
  `frontend.globalNamespaceWorkerDeploymentReadBurstRatio` (requirements § Contract
  Policy). Tokeira adds no configuration option.
- `.kiro/specs/worker-compute-controller/` defines the
  Provider_Check and the record's result (§ Compute status).
- Out of scope: the V1/V2 APIs beyond their Stock_Rejection (umbrella).

## Components and interfaces

### Overrides at the edge

`versioning_override_to_edge` in `crates/tokeira-edge/src/grpc/translate.rs`
reads the oneof first (`common/worker_versioning/worker_versioning.go:751-805 @ v1.32.0`).

```text
one_time { target: None }            -> INVALID_ARGUMENT "must provide target deployment
                                        version if override is one-time."
one_time { target: Some(v) }         -> VersioningOverride::OneTime { target: v }
pinned { behavior: PINNED, version: Some(v) } -> VersioningOverride::Pinned { version: v }
pinned { behavior: other ≠ 0, version: Some(v) }
                                     -> VersioningOverride::PinnedUnrecognised { version: v, behavior }
```

Membership applies to pins other than the deprecated deployment form, including
unrecognised pins, and to one-time targets. Only an Override_Target can trigger
reactivation (`common/worker_versioning/worker_versioning.go:654-689,807-840 @ v1.32.0`).

### Direct and batch options updates

Only an options update can fill an omitted version. Each workflow in a batch
receives that same update. For example, behavior 42 without a version can refer to
different versions on two runs. Starts, signal-with-start, update-with-start,
post-reset options and child commands use structural validation without inference.

The frontend validates mask paths, priority and time skipping. For every nonzero
pinned behavior without a version the edge preserves the number independently of
the mask. The runtime checks that the execution is running, then the implied-version
precondition, structural validity, membership and finally the merge, even for a
priority-only mask. The merge reports "error applying update_options: versioning_override
fields must be updated together" before "error applying update_options: versioning_override
doesn't support partial updates". A failed precondition wins over either merge fault.
For example, the mask `versioning_override.pinned` cannot hide an absent version
in the queue (`service/frontend/workflow_handler.go:7070-7115`,
`service/history/api/updateworkflowoptions/api.go:55-94,149-156,202-235`,
`service/worker/batcher/activities.go:780-791 @ v1.32.0`).

| Effective state for workflow w | Result for an omitted version |
|---|---|
| AutoUpgrade | FAILED_PRECONDITION "must specify a specific pinned override version because workflow with id w has behavior AutoUpgrade and is not yet pinned to any version" |
| Unspecified | The same refusal with "Unspecified" in place of "AutoUpgrade" |
| Pinned to d:b, present on q | The merge can set Pinned for PINNED or PinnedUnrecognised for any other nonzero behavior, retaining d:b and the supplied number |
| Pinned to d:b, absent from q | FAILED_PRECONDITION "Pinned version 'd:b' is not present in task queue 'q' of type 'Workflow'" |
| Pinned without an effective deployment | INVALID_ARGUMENT "must provide version if override is pinned." |

The runtime resolves an implied pin and checks membership before entering the
lane so a registry read cannot delay another run. The lane checks the run's
transition sequence on each attempt. A different sequence sends the original
request back for fresh inference and membership checks, bounded by the lane's
conflict retry limit. The commit fences a concurrent write after that check.
History records a concrete override including the original behavior number for
an unrecognised pin.

An override update compares the effective deployment and behavior before and
after the merge. A transition that still determines both values stays in place.
Replacing a start pin releases its exact start route even if both values stay
the same. For example, a one-time move to the same build must let the next
completion restore the worker's behavior. When either effective value changes,
the kernel clears the transition and sticky affinity. For a waiting normal task
it advances the delivery sequence once, even if priority also changes. The
replacement keeps its scheduled event and drops the sticky deadline. Publication and recovery use the committed
route. A started task can finish and a speculative task keeps its own timeout
(`service/history/workflow/util.go:180-225` and
`service/history/workflow/mutable_state_impl.go:5963-5965,6038-6075,9861-9892 @ v1.32.0`).

A change to merged workflow options refreshes every unstarted activity, even
when only priority changes. An unchanged request writes no event. A workflow
task completion refreshes the same activities when the effective deployment or
behavior changes or a deployment transition finishes. The kernel increments
each activity's stamp before applying any new schedule commands. A stale offer
cannot start. Publication and recovery derive the replacement from the committed
run, preserving the attempt and scheduled event. Paused activities wait for
unpause. Started activities keep their stamp and worker
(`service/history/api/updateworkflowoptions/api.go:158-167`,
`service/history/workflow/mutable_state_impl.go:5885-5892,6086,9825-9856`,
`service/history/workflow/workflow_task_state_machine.go:1341-1355,1382-1405`,
`service/history/transfer_queue_active_task_executor.go:254-263` and
`service/history/api/recordactivitytaskstarted/api.go:198-202 @ v1.32.0`).

A live completion shifts the current attempt's schedule by the workflow task's
schedule-to-close duration. For example, three seconds spent waiting for the
workflow task add three seconds to the schedule-to-start deadline. The original
schedule-to-close deadline stays fixed. Replay and options updates use zero
elapsed time (`service/history/workflow/workflow_task_state_machine.go:251-253,850-851`,
`service/history/workflow/mutable_state_impl.go:6086,9841-9843` and
`service/history/workflow/timer_sequence.go:317,351-354 @ v1.32.0`).

### Polls and completions

Only VERSIONED options require both a name and build ID. All three polls and a
completion report "Deployment name and build id must be set together." for either
empty field (`service/frontend/errors.go:57` and
`service/frontend/workflow_handler.go:6621-6635 @ v1.32.0`).

The runtime shares the completion version checks across ordinary replies and
pages. Task matching and the paused forced-task check take precedence. Missing
deployment, a wrong non-sticky legacy build and dropped versioning follow in
order, before pagination or command lookups. The run's assignment enables the
legacy check. The pending task records the build that received that attempt,
so a redirect from build a to build b requires b. A legacy target uses its build
and an empty deployment name. The edge asks the runtime to check before resolving
external command targets. An update acceptance alone needs no early run read
because looking up the admitted request cannot refuse the completion.
Continue-as-new checks the same image it uses for
registry lookups and the lane repeats the check on each attempt
(`service/history/workflow/workflow_task_state_machine.go:224-243` and
`service/history/api/respondworkflowtaskcompleted/api.go:202-283 @ v1.32.0`).

A version refusal preserves query and update waiters and records no workflow
task outcome. On a speculative task, a worker that drops its cache needs full
history. A best-effort fenced reset checks that the same speculative task is
still pending before clearing sticky affinity. It preserves the original error.
The edge delivers query results on a committed task failure, including a
heartbeat timeout. A dropped transient failure leaves the results pending
(`service/history/api/respondworkflowtaskcompleted/api.go:166-197,487-513,768-780,1159-1173 @ v1.32.0`).

### Per-run state in the kernel

The kernel stores the override in `crates/tokeira-kernel/src/state.rs`.

```rust
pub enum VersioningOverride {
    Pinned { version: WorkerDeploymentVersionRef },
    AutoUpgrade,
    /// Routes like a pin until a workflow task completes on `target`.
    OneTime { target: WorkerDeploymentVersionRef },
    /// A pin whose behavior value is neither UNSPECIFIED nor PINNED.
    PinnedUnrecognised { version: WorkerDeploymentVersionRef, behavior: i32 },
}
```

| Form | Effective behavior | Override_Target | Inherited by child | Inherited by CaN/retry/cron |
|------|--------------------|-----------------|--------------------|-----------------------------|
| `Pinned` | PINNED | `version` | when the queue matches | when the queue matches |
| `OneTime` | PINNED | `target` | when the queue matches | never |
| `PinnedUnrecognised` | PINNED | none | never | never |
| `AutoUpgrade` | AUTO_UPGRADE | none | never | never |

- `effective_deployment` uses an in-flight transition first, then an override
  target and finally the worker-reported version for a versioned run.
- `effective_behavior` gives an in-flight transition AutoUpgrade behavior.
  Otherwise the table applies (`service/history/workflow/util.go:180-225 @ v1.32.0`).
- `apply_wft_versioning` clears a matching `OneTime` before recording the
  reported behavior and version. Both execution and replay use the completion
  event's deployment name and build ID.
- A one-time target lives only in the override. Both a parked poll and normal
  delivery use it while pending. The start deployment and build fields stay as
  for an unoverridden start so the target cannot leak into later tasks or runs
  (`service/history/workflow/workflow_task_state_machine.go:1382-1390,1438-1447 @ v1.32.0`).
- `set_versioning_override` updates `worker_deployment_name` immediately
  for an override target (`service/history/workflow/mutable_state_impl.go:6027-6035 @ v1.32.0`).
- The visibility projection and its test oracle use the target for deployment,
  version and pinned behavior. A pin with no known target uses the reported
  deployment and has no deprecated behavior to project
  (`service/history/workflow/mutable_state_impl.go:9665-9702 @ v1.32.0`).

The edge carries either the translated override or its shape error on
`StartChildWorkflow`. Namespace resolution and search attribute lookup use the
child's target namespace. A lookup failure for the namespace leaves the workflow
task open. The kernel reports a shape error after child attribute checks and before
size limits (`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1156-1222`,
`service/history/api/command_attr_validator.go:458-546 @ v1.32.0`).
Only an accepted override reaches `StartChildWorkflowExecutionInitiatedV2` as
`Option<VersioningOverride>`. Legacy initiations have no override. For example, the
deprecated pin `d.b` becomes a pin to deployment `d`, build `b`. A missing one-time
target fails the workflow task with
`BadStartChildExecutionAttributes: must provide target deployment version if override is one-time.`
(`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1203-1206,1614-1621`,
`service/history/historybuilder/event_factory.go:876`,
`common/worker_versioning/worker_versioning.go:751-805,1150-1183 @ v1.32.0`).

### Target-change notification

The runtime sends the target and its routing revision together. A workflow
pinned to b1 can receive a task on b1 and learn that the queue routes to b2 at
revision 7. The selected current or ramping answer supplies its own revision.
An absent answer keeps zero even if another target has advanced. A
deployment without stored routes answers with its own revision, because no
change of it can still be on its way to a queue. With the revision of the
version that it names, a run that a ramp had taken would stay on the
ramp's build after the ramp has ended or moved.
Legacy assigned-build dispatch also uses zero. A modern directive takes
precedence over a retained build assignment
(`common/worker_versioning/worker_versioning.go:268-295,844-870,899-907,917-934,1039-1066`,
`service/matching/task_queue_partition_manager.go:2214-2229,2325-2349`,
`service/matching/task_queue_partition_manager.go:2156-2166,2198-2209` and
`service/history/api/recordworkflowtaskstarted/api.go:163-174 @ v1.32.0`).

Only a routing change advances the deployment revision. Repeating the same
target, ramp percentage if applicable and modifier returns the existing
token and previous values before checking the conflict token or manager.
A different modifier must pass both checks and changes only the identity
and token. For example,
if a pin declined C at revision 5, another operator setting C again leaves
the next task's notification flag false. Promoting the ramp, including a
ramp to unversioned workers, clears it in the same revision
(`service/worker/workerdeployment/workflow.go:795-824,895-938,964-965,1303-1320,1410-1447,1531-1532`
and `service/worker/workerdeployment/client.go:905-913,1022-1033 @ v1.32.0`).

#### Deployment modifiers and validation

A poll starts a deployment and its version with empty modifiers. Explicit
creation records the creator on the object created. For example, if Pat
creates a deployment and Sam creates a version, Describe reports Pat on
the deployment and Sam on the version. Metadata and compute updates record
their caller on the version alone. Routing and manager changes record the
caller on the deployment. A user deleting a version without an identity
gets a fresh request UUID. That UUID identifies the caller to the manager
check and becomes the deployment modifier on success. For example, after
that deletion, a caller with an empty identity setting the same current
version must pass the token check. Automatic eviction leaves the modifier
intact
(`service/worker/workerdeployment/client.go:1063-1070` and
`service/worker/workerdeployment/workflow.go:1182-1184,1213-1215,1305-1310 @ v1.32.0`).
Routing records the supplied identity even when it is empty
(`service/worker/workerdeployment/client.go:376-379,1207-1215,1429-1432,1537-1545,1604-1610,2033-2037`,
`service/worker/workerdeployment/workflow.go:627-635,650-663,881-885,964-965,1213-1215,1292-1294,1381-1385,1531-1532`
and `service/worker/workerdeployment/version_workflow.go:424,471-474 @ v1.32.0`).

Read the stored modifier as written, including on a deployment created by
an earlier build. The document cannot distinguish a first poller from a
later operator using that identity. Guessing would change which retries
succeed. For example, a record with modifier `worker` keeps it until a
deployment write replaces it. The existing identity and time fields suffice.
The decoder preserves the recorded routing times without trying to infer
when a version first took its role.

Explicit creation, a first poll and routing with `allow_no_pollers` check
the namespace limit before starting a deployment. At 100 deployments a
new name returns `RESOURCE_EXHAUSTED` with
`reached maximum deployments in namespace (100)`, cause
`WORKER_DEPLOYMENT_LIMITS` and scope `NAMESPACE`. An existing deployment
can still register a version. The check precedes the conditional write,
so concurrent starts under different names can both observe room
(`common/dynamicconfig/constants.go:1518-1522` and
`service/worker/workerdeployment/client.go:376-382,398-403,1184-1202,1521-1535,1566-1584 @ v1.32.0`).

Counting deployments needs only the keys up to the namespace limit.
DSQL limits the input to the count using the namespace prefix of the
primary key. The in-memory store counts matching keys up to the same
bound. Neither count reads deployment documents.

Matching checks the queue before asking the deployment to register a
worker. It uses the routing snapshot to count versions across deployments
for one queue family and type. At 200 versions it lets the deployment try
to evict a version. At 201 it refuses a new member. An existing member can
still poll (`common/dynamicconfig/constants.go:1528-1533`,
`common/worker_versioning/worker_versioning.go:401-417,462-476` and
`service/matching/physical_task_queue_manager.go:758-817 @ v1.32.0`).
Only conformance builds read an override for `matching.maxVersionsInTaskQueue`.
For example, with a limit of five, a sixth version can register and a
seventh receives `RESOURCE_EXHAUSTED` with `limit = 5`
(`tests/versioning_3_test.go:4538-4568,4575-4594 @ v1.32.0`).

**Decision on read partitions.** A root queue admits four registrations
at once for the same deployment, build and queue type. Each refusal holds
one permit for five seconds. For example, eight refused polls for `q`
finish four after five seconds and four after ten. An explicit partition
such as `/_sys/q/1` keeps a single permit under its own name.

Temporal spreads root polls across four read partitions by default. Each
partition has its own physical queue for that version. Four permits preserve
that refusal rate while keeping one broker queue and owner for the root.
Concurrent registrations can cost extra compare-and-swap retries on one
deployment. Each losing writer reloads the winning record and checks
membership again. A repeat succeeds without writing, and a new member
receives the configuration from the same record it changes
(`client/matching/client.go:419,440-454`,
`client/matching/loadbalancer.go:191-212,239-261`,
`common/dynamicconfig/constants.go:1356-1360`,
`common/dynamicconfig/shared_constants.go:9-11,48-51` and
`service/matching/task_queue_partition_manager.go:749-757,848,2026-2037 @ v1.32.0`).

Matching checks membership before waiting for a permit. The wait ends
at the jittered poll deadline or one second before the caller's deadline,
whichever comes first. For example, a queued poll with three seconds left
receives `DEADLINE_EXCEEDED` after two seconds. Without a caller deadline
matching still bounds the wait by the poll interval. The public frontend
rejects a poll missing its deadline with `INVALID_ARGUMENT` before matching
(`service/frontend/workflow_handler.go:1071-1077,1341-1347,6287-6289`,
`common/util.go:126,644-647,663-676`, `common/contextutil/deadline.go:25-38`,
`service/matching/matching_engine.go:3036-3050,3069` and
`service/matching/physical_task_queue_manager.go:41,758-800 @ v1.32.0`).

**Decision on cancellation during registration.** Temporal sleeps for
the full interval once a refusal hold starts. Tokeira releases the permit
if the request ends or the runtime shuts down, so a departed caller cannot
delay a live poll or keep shutdown waiting. For example, a three-second
RPC deadline ends an immediate hold after three seconds.

Shutdown cancels the permit wait and the hold. A queued poll is cancelled
even if the poll ahead of it registered the same member in the meantime.
Shutdown does not race either membership read or the registration write.
Each read has a 60-second matching timeout. The caller's deadline bounds
the write and can end a read earlier. A poll that finds its membership on
the first read needs no permit
(`service/matching/physical_task_queue_manager.go:52,758-786,802-838 @ v1.32.0`).

**Decision for concurrent starts with the same name.** At capacity Tokeira
checks the name again and always retries against a concurrent winner.
The retry needs no new slot and preserves idempotency even if the name
sorts beyond the counted keys. Temporal checks the name before counting
deployments in visibility. If two callers see the name as absent, the
second can hit the limit when the count includes the winner. If the count
misses the winner and admits the second create, the same request ID
succeeds and a different request ID returns `ALREADY_EXISTS`. Tokeira
applies that request ID check whenever it finds the winner
(`service/worker/workerdeployment/client.go:1184-1202,1253-1254,1521-1534,1566-1584`,
`service/worker/workerdeployment/util.go:269-270,424-432` and
`service/worker/workerdeployment/workflow.go:510-517 @ v1.32.0`).
For example, two creates of `z` with the same request ID return the
winner's token even when another start takes the namespace to 101 deployments.

Production uses 100. Conformance builds read `matching.maxDeployments`
on each admission attempt and report the limit used in the error. For
example, the versioning suite sets the limit to 1,000
(`tests/versioning_3_test.go:75-77 @ v1.32.0`).

The gRPC headers use Go's short strings for every typed resource
exhaustion error. For example, the deployment limit sends
`X-Resource-Exhausted-Cause` with `WorkerDeploymentLimits` and
`X-Resource-Exhausted-Scope` with `Namespace`. A start refused under load
sends `SystemOverloaded` and `System`. The trailers carry the numeric
cause and scope in `ResourceExhaustedFailure`
(`common/rpc/interceptor/frontend_service_error.go:16-20,40-50 @ v1.32.0`
and `enums/v1/failed_cause.pb.go:566-596,644-656` in go.temporal.io/api v1.63.5).

With `allow_no_pollers`, a missing deployment starts with unversioned
current, no ramp, an empty modifier and its own conflict token. The registry
creates that record conditionally before validating the update. A failed
update leaves the deployment in place. If another writer wins creation or
changes the record, the registry reloads it and repeats validation
(`service/worker/workerdeployment/client.go:859-879,978-995,1537-1554`,
`service/history/api/multioperation/api.go:344-376` and
`service/worker/workerdeployment/workflow.go:281-295,853-861,1358-1365 @ v1.32.0`).

An exact repeat succeeds even for a caller who is no longer the manager.
For other current and ramp requests, including unsets, the first applicable
answer wins.

| Condition | Answer |
|---|---|
| Supplied token differs | `FAILED_PRECONDITION` with `conflict token mismatch` |
| Requested ramp targets current, including unversioned current | `FAILED_PRECONDITION` naming the version already current |
| Named version is absent and creation is disabled | `NOT_FOUND` naming the build and deployment |
| Another identity manages the deployment | `FAILED_PRECONDITION` naming the manager and caller |

Clearing the ramp at zero has no target. Setting current to unversioned
needs no version record. Allowing creation skips only the missing version
error. Authorization precedes version creation, eviction and queue checks
(`service/frontend/workflow_handler.go:4084-4096,4129-4157`,
`service/worker/workerdeployment/workflow.go:796-823,869-886,1303-1319,1371-1395`
and `service/worker/workerdeployment/client.go:406-410,905-915,1022-1035 @ v1.32.0`).

A missing queue can prevent routing to a version after the version starts.
For example, if C serves a busy queue and the operator allows creation of
R, a rejected ramp to R keeps R and any eviction needed to admit it. The
routing revision, change times and deployment modifier stay unchanged.
The deployment summary shows R as `INACTIVE` and the version itself reports
`CREATED`. An explicit create always records a request ID. A created version
without one identifies a start by a routing request. The registry commits
the version under the same fence as a successful routing update. If a poll
wins that write, the retry checks the queues again before returning an error
(`service/frontend/workflow_handler.go:198-210`,
`service/worker/workerdeployment/workflow.go:650-657,678-693,869-888,946-965,1031-1049,1371-1406`,
`service/worker/workerdeployment/activities.go:293-300` and
`service/worker/workerdeployment/client.go:1431,1720-1724,1831-1845 @ v1.32.0`).

**List timing decision.** Tokeira lists the committed version immediately.
For example, if R is the newest version after a failed queue check,
`ListWorkerDeployments` shows R as latest while C stays current. Temporal
reads the latest summary from the visibility memo. Adding R does not
refresh that memo, and the failed check returns before the routing update
would refresh it. List can therefore show the previous version until a
later memo update reaches visibility. This lag is transient and has no
defined ordering against a caller's next List. Reading the same document
as Describe avoids inventing a delay or storing a second summary
(`service/worker/workerdeployment/client.go:729-743,760-785` and
`service/worker/workerdeployment/workflow.go:678-693,946-970,1031-1049,1371-1406,1531-1537,1795-1804,1832-1838 @ v1.32.0`).

Deletion by a non-manager succeeds for an absent version. A current or
ramping version returns `FAILED_PRECONDITION` with “cannot be deleted
since it is current or ramping”.
Any other existing version returns the manager mismatch before drainage
or poller checks. Setting the manager itself checks an exact repeat first,
then the token. Transfer needs no permission from the existing manager
(`service/worker/workerdeployment/workflow.go:1163-1206,1250-1258,1284-1299`
and `service/worker/workerdeployment/client.go:309-322,1102-1109 @ v1.32.0`).

#### Pollers of a version on other nodes

A poll is accepted only by the home of its task queue, and only that node
records it, in memory. That holds for workflow, activity and Nexus polls and
for sticky queues, whose names have homes of their own. The queues of one
version can therefore have their polls on several nodes, while any node can
serve a deletion.

The node that serves it checks what the deployment's record can tell it
first: the routing, the manager and the drainage. Then it reads its own
record of polls, and asks the homes of the version's other queues. It finds
them with the placement that also decides which node accepts a poll. The
question is one internal call, `FindPolledBuilds`, with the credentials,
limits and handlers of a workflow task offer. It reads memory and changes
nothing. It gives each queue with the types of task that the version
registered for it, since Temporal looks for pollers of those types only
(`service/worker/workerdeployment/version_activities.go:159-170 @ v1.32.0`).
One request holds up to 100 queues and 12 KiB of their names, so that the
largest version needs a few requests to one home. All homes are asked at the same
time, and together they have two seconds. Nothing is written when a worker
polls, and nodes exchange nothing until a deletion needs it.

No answer is not the same as no pollers. The deletion is refused with an
error that can be retried, as Temporal fails one whose describe call failed
(`service/worker/workerdeployment/version_workflow.go:665-692` and
`service/worker/workerdeployment/client.go:1099-1112 @ v1.32.0`). Temporal
retries the describe calls five times first and then returns `INTERNAL`.
Tokeira returns `UNAVAILABLE` at once, which clients retry by themselves.

The check runs inside the update that replaces the deployment's record, and
that can't wait for another node. An update that needs an answer refuses and
notes the question. The registry then asks, reads the record again and
validates again. A queue that a worker added in the meantime is a new
question. So a deletion is never decided on a record that has changed since.
The registry asks at most twice. The second time covers the new queue and
whatever got no answer the first time. If the record then holds yet another
queue, the deletion is refused as if a home hadn't answered. Otherwise,
workers that keep adding queues could hold it up without end.

A node that has just become a queue's home knows of no polls until a worker
polls it. A worker polls again when its long poll ends, which is within a
minute or so, and at once when its connection to the old home breaks. In that
time a version can be deleted although it has workers. Temporal has the same
gap, because the history belongs to the loaded queue
(`service/matching/poller_history.go:30-51 @ v1.32.0`). The version's next
poll registers it again.

A query pinned to a drained version has the same question for one queue. It
runs on the home of the run, which need not be the home of the queue. Without
an answer the query goes on, since a worker may be there to take it.

#### Deployment conflict tokens

A deployment token lets an operator detect another configuration change.
For example, Describe can return generation 7, two polls can commit at
8 and 9, and SetCurrent with token 7 can succeed and return token 10.

| Worker Deployment call | Conflict token in the request | Conflict token in the response |
|---|---|---|
| Create | None | Initial token or current token on a matching request ID |
| Describe | None | Current public token |
| SetCurrent, SetRamping, SetManager | Optional bytes, compared only after the exact repeat check | Existing token on a repeat, new token on a change |
| All other calls, including both deletes | None | None |

The fields are bytes in
`proto/upstream/temporal/api/workflowservice/v1/request_response.proto:2520,2573,2600,2630,2660,2694,2863,2873`.
Empty bytes omit the condition. Any unequal nonempty value, including an
unexpected length, gives `FAILED_PRECONDITION` with `conflict token mismatch`
on a non-repeat. SetManager compares the resolved manager identity.
Version deletion can change the last modifier without changing the token.
Propagation acknowledges a revision without issuing another token
(`service/worker/workerdeployment/workflow.go:188-238,796-804,1209-1217,1250-1256,1305-1310`
and `service/worker/workerdeployment/client.go:278-333,406-410,905-915,1022-1035 @ v1.32.0`).

**Decision on encoding.** Temporal marshals the workflow or routing
update time with Go's `Time.MarshalBinary` and compares the bytes for
equality (`service/worker/workerdeployment/workflow.go:294,548,802-804,964,1294,1531 @ v1.32.0`).
Tokeira uses the eight big-endian bytes of the generation assigned to
the last successful deployment configuration write. This keeps tokens
issued before upgrade valid and prevents reuse on a fast delete and
recreate even with a fixed clock. Clients treat both values as opaque.

`StoredWorkerDeployment.conflict_token` fences every conditional write
and remains the generation observed by reactivation. An absent
`public_conflict_token` means the same generation. Creation and successful
setter changes use that representation so the store can allocate the
generation at commit. Other writes carry the observed public token
forward, including a version start that survives a failed routing check.
Each retry reloads both values. Create and the setters return the result
of that attempt so a concurrent writer cannot replace the response token.

DSQL suffix version 2 holds eight token bytes and an optional version 1
routing table. Only an unreleased intermediate build requires an exact
version 1 payload. A separate token selects version 2. Without a separate
token, routes select version 1 and a record without routes has no suffix.
Embedded snapshots keep the tokens in a separate section 7 keyed by
deployment, so a reader of section 6 can keep the deliveries.
Without the suffix or the section, the public token is the record
generation.

Release 0.9.1 ignores the entire suffix, reconstructs routing from
deployment fields and drops the suffix when it writes the record. While a
store in use is upgraded, nodes of both releases write these records. This
release therefore writes no suffix until the upgrade is finished
(`.kiro/specs/online-upgrades/design.md`, shared data). Until then
nodes of both releases return the record generation as the token, and
every write of the record changes it.

#### Version routing times

Both Describe responses use the times of the version's own routing change.
Promotion sets current since, last current and routing change to the current
change time. A ramp takes its start from the ramp target change and its
routing change from the percentage change. A demotion clears both active
start times and uses the latest of the three routing times. Promotion of
the ramp displaces only the former current. The first activation survives
every subsequent change
(`service/worker/workerdeployment/workflow.go:899-929,1421-1459,1485-1496`,
`service/worker/workerdeployment/version_workflow.go:952-971,1005-1029`
and `service/worker/workerdeployment/client.go:1720-1728,1832-1844 @ v1.32.0`).

For example, starting a ramp to R, increasing it and clearing it leave
current C's promotion time intact. C also keeps its times when it delivers
a ramp to unversioned workers. Changing current from C to B leaves a
continuing ramp to R untouched
(`service/worker/workerdeployment/workflow.go:996-1005,1063-1098,1421-1430 @ v1.32.0`).

#### Routing received by a task queue

Each queue name and type keeps its last delivery within the deployment. For
example, a pin declines C at revision 6 while 10% of workflows go to
unversioned workers. Clearing the ramp delivers C at 7, so the next task
reports the change. Moving the ramp to R instead leaves queues served
only by C at 6, with the same 10% split and no repeat notification
(`service/history/workflow/workflow_task_state_machine.go:527-541,883-887`
and `service/worker/workerdeployment/workflow.go:989-1005,1063-1126 @ v1.32.0`).
This can happen when the caller permits missing queues or the queue has
no backlog or add rate
(`service/worker/workerdeployment/workflow.go:1031-1049` and
`service/worker/workerdeployment/client.go:1901-1923,1950-1954,1983-1992 @ v1.32.0`).

| Operation | Queues receiving the full configuration |
|---|---|
| First registration of a queue name and type on a build | That queue, even on an inactive build |
| Repeat poll or modifier change alone | None |
| Current changes | Previous and new current builds, with any promotion applied |
| Set a named ramp or change its percentage | New and previous named ramp builds |
| Set a ramp to unversioned workers or change its percentage | Current and any displaced named ramp build |
| Clear a ramp | Previous named ramp build, or current for an unversioned ramp |

The senders follow `service/worker/workerdeployment/workflow.go:728-741,895-941,989-1005,1063-1126,1433-1508`
and `service/worker/workerdeployment/version_workflow.go:190-219,774-794,1345-1369,1440-1466,1531-1552 @ v1.32.0`.
Drainage sends status alone. Deletion and eviction remove membership.
Only the last removal for that queue and type discards its configuration.
An empty deployment can be deleted with no queue records left
(`service/worker/workerdeployment/version_workflow.go:588-640,1200-1212`,
`service/worker/workerdeployment/version_activities.go:72-97`,
`service/matching/matching_engine.go:3857-3894` and
`service/worker/workerdeployment/workflow.go:764-787 @ v1.32.0`).

**Atomic delivery.** Temporal accepts a higher revision even when sends
arrive out of order (`service/matching/matching_engine.go:2314-2323 @ v1.32.0`).
Tokeira commits delivery in the deployment compare-and-swap. This avoids
a second durable work queue for propagation and invalidates the local routing cache
as soon as the change commits. If registration wins, a retried routing change
uses the new membership. If routing wins, registration retries with the
new configuration. Two senders for a shared queue carry the same revision
and contents. A failed write publishes neither change. The run's committed
history remains authoritative for each start and notification.

**Which delivery applies.** A queue uses its own type's record. For example,
when the workflow and activity queues share a name but only workflow workers
poll R, the activity queue keeps its 10% unversioned ramp when the workflow
queue starts ramping to R. Auto-upgrade and independent activities use the
activity queue's split. A pinned activity stays with its workflow's build
if that build serves the activity queue. Describe and backlog attribution
use the same typed record
(`proto/upstream/temporal/api/workflowservice/v1/request_response.proto:1213-1221`
and `service/matching/task_queue_partition_manager.go:1256-1282,1380-1409,2144-2165,2186-2239 @ v1.32.0`).

A successor requesting the ramping version goes to a named ramp even at
zero percent. An unversioned ramp still splits by workflow ID. At 10%,
`wf-1` goes to current and `wf-3` to unversioned. Sticky delivery, task
start and notification use the same target and revision. The directive
expires on the first successful completion
(`common/worker_versioning/worker_versioning.go:844-870,949-956`,
`service/history/workflow/mutable_state_impl.go:9805-9820` and
`service/matching/task_queue_partition_manager.go:2156-2172,2198-2209 @ v1.32.0`).

The selected routing revision and the dispatch revision serve different
purposes. For example, an unversioned ramp delivered at revision 6 gives a
pin an unversioned notification target at 6. Temporal returns 6 for the pin
but leaves `TaskDispatchRevisionNumber` at zero on an unpinned default
queue. Tokeira keeps the selected revision with the target internally so
the pin check cannot lose it. An auto-upgrade successor sends no notification,
and a transition to unversioned workers stores dispatch revision zero
(`service/matching/task_queue_partition_manager.go:2139,2156-2172,2198-2209,2214-2230,2263-2267,2349`,
`service/history/api/recordworkflowtaskstarted/api.go:163-174` and
`service/history/workflow/workflow_task_state_machine.go:509-518 @ v1.32.0`).

Nexus dispatch uses the endpoint's namespace and Nexus queue, even when
the caller is pinned. The workflow ID is empty. For a partial ramp the
threshold is a random number in [0, 1), compared directly with the percentage.
For example, a percentage of 10 selects the ramp for every Nexus request
(`service/matching/task_queue_partition_manager.go:1118-1128,2144-2165`
and `common/worker_versioning/worker_versioning.go:857-869,949-956 @ v1.32.0`).
The broker resolves the destination before exposing a task to a poller so
a failed read cannot leave a task without its response route.

**Routing reads.** All three queue types share a namespace listing for
one second after the read completes unless a local write or a notice of
another node's write invalidates it. For example, a two-second read of an
empty namespace serves workflow, activity and Nexus dispatch for the next
second. The interval is fixed so the history membership cache setting
cannot change routing propagation.
Concurrent requests share one current read per namespace. An applied
local write or deletion invalidates the listing and signals the Nexus
watcher. A failed conditional write does neither.

**Local writes.** A successful write clears the retry delay and detaches
the current read. The next lookup can start a shared read. A workflow
root caller and a Nexus watcher refreshing invalidated data wait for that
read. A non-root caller with a delivery takes a new result if it is ready
immediately. Otherwise it uses its last delivery, even if it started the
read. The pending read continues under its own one-minute matching
deadline. So does the read that a workflow root caller began, also when that
caller goes away: its worker can disconnect while others wait for the same
read. In Temporal the root loads its data itself and its callers only wait
(`service/matching/user_data_manager.go:171-177,237-256 @ v1.32.0`).
A registry with a shutdown handle cancels both on runtime shutdown. The
production runtime supplies that handle.

The workflow root is the workflow partition named for the queue family.
For example, workflow partition `/_sys/q/1` and the activity and Nexus
roots for `q` fetch from workflow queue `q`
(`common/tqid/task_queue_id.go:18-19,276-278,394-396,430-445`
and `service/matching/user_data_manager.go:164-176,258-275 @ v1.32.0`).

After a local promotion from C to R, a dispatch already reading C can finish
with C. A new workflow root caller needs a read started after promotion.
Non-root queues can use C immediately while that read runs. If a read of D
starts after the read of C but before promotion to R, it can still deliver D to
those partitions. The registry orders deliveries by read start so a late C
cannot replace D. A write cancels the earlier read's notification token.
The registry excludes cancelled answers from fresh results and the watcher
skips them when checking a refresh for redirects.

**Decision during storage outages.** Tokeira requires a complete namespace
listing to propagate a local write. Other nodes can change which deployments
serve the same queue. Patching one deployment into a cached listing could
therefore combine routing decisions that never held together. If storage
becomes unavailable after promotion, activity, Nexus and non-root workflow
queues can keep routing to C while the namespace stays active and C is the
latest delivery. Without a delivery from a read started after the local
write, the workflow root returns errors on timeout, failure and during the
retry delay. Durable work stays pending. The registry checks routing writes
against durable state. Workflow start captures the queue's routing from
one complete listing before lane submission. The lane checks the offered
task against the run and that same routing on every retry. A separate
read of the worker's deployment could miss a winner in another deployment.
Every workflow task start, including an unversioned run, and the check
for a redirected activity use the same workflow root snapshot as dispatch.
After a local registry write a hanging listing can delay these starts
for up to 60 seconds, subject to an earlier caller deadline.

In Temporal the workflow root is the only writer. It installs R in memory
under the lock used to read routing. Other partitions keep serving their
loaded data while fetching from a parent over a matching RPC. The loaded
root can send R without another successful storage read
(`service/matching/user_data_manager.go:164-176,193-214,258-275,314-350,464-471,517-520,560-576,595-625,861-865`
and `service/matching/task_queue_partition_manager.go:2144-2156,2451-2457 @ v1.32.0`).

**Decision for writes on other nodes.** Tokeira keeps the namespace scan
outside the lock so a slow refresh cannot stall every queue sharing the
listing. A write on another node invalidates this node's listing when its
notice arrives (see **Other nodes**). Until then, or if no notice arrives,
a workflow root caller here can still use C during another caller's
refresh or the one-second retry delay.
A root caller that starts a refresh waits for it and can time out.
Temporal's single workflow root sees its own writes and holds its lock
during a database refresh
(`service/matching/user_data_manager.go:193-203,420-437,464-471,517-520,560-576 @ v1.32.0`).

**Refresh and retry.** The registry logs each listing error once. Only
failure or cancellation of the current read starts a one-second delay.
For example, a read detached by promotion cannot delay the next read
or change its retry time. A zero budget passed to `wait_for_routing`
expires before any cache lookup or read. An outer timeout can still poll
the lookup once and cancel a read owned by the caller. Only a non-root
caller without a delivery owns its read. The reader publishes the retry
time before waking its callers so short deadlines cannot bypass the
delay. Matching shares partition initialization
(`service/matching/matching_engine.go:462-483,526-541` and
`service/matching/task_queue_partition_manager.go:236-247,487-493 @ v1.32.0`).
Between local writes Tokeira uses the same one-second interval after
successful and failed reads to bound namespace scans regardless of traffic.

The registry retains the latest delivery for five minutes after a lookup
or completion of a current read. A current load, a waiter on the registered
initializer or a reader holding that delivery also keeps the entry alive.
For example, traffic a minute apart keeps C available through repeated
failures. A completed initializer releases its reference to the
delivery so it cannot keep an idle namespace alive. The next routing
read sweeps idle entries at most once a second. With no traffic the cache
cannot grow.
Five minutes is matching's default idle timeout. Activity resets the timer
and expiry of the default queue unloads the partition
(`common/dynamicconfig/constants.go:1320-1324`,
`service/matching/physical_task_queue_manager.go:172-176,303,546-548,867-868`,
`service/matching/liveness.go:35-48` and
`service/matching/task_queue_partition_manager.go:1946-1955 @ v1.32.0`).

A failed first read cannot establish that a queue is unversioned.
A workflow root description returns the load error. Enhanced descriptions
also start at that root, even with an empty selection
(`service/frontend/workflow_handler.go:3373-3379` and
`service/matching/matching_engine.go:1438-1450,2037-2049 @ v1.32.0`).
Nexus HTTP requests and descriptions of activity queues, Nexus queues
and non-root workflow partitions wait for initial routing. For example,
a short request can time out while a longer one gets the next answer.
Matching loads the workflow root from storage and retries parent reads
for the other types
(`service/matching/user_data_manager.go:164-176,224-240,266-275,320-341,357-367,398-416`,
`service/matching/task_queue_partition_manager.go:236-247,487-493`,
`service/matching/matching_engine.go:462-475,1593-1602,2645-2653` and
`common/future/future_impl.go:42-55 @ v1.32.0`).
Tokeira leaves durable work pending for retry. Worker compute reports a
retryable transport failure. One waiter drives each shared initializer's
retry timer. If it leaves, another waiter can take over. The initializer
checks for any delivery before sleeping and wakes if a detached read
supplies one during the delay. For example, a description with half a
second left can use C without waiting a second for a retry.

**Deadlines.** Each routing wait is bounded by one minute and any earlier
caller deadline. A description with no caller deadline that exhausts the
minute returns `DeadlineExceeded` with “context deadline exceeded”.
Matching uses its regular call timeout for descriptions and Nexus
dispatch. The frontend passes through a description error
(`client/client_bean.go:242`, `client/matching/client.go:29-33,366-368,457-459`,
`client/matching/client_gen.go:193-210` and
`service/frontend/workflow_handler.go:3398-3404 @ v1.32.0`).
Without a timeout header the edge gives a Nexus HTTP request one minute
from dispatch. An HTTP lookup timeout returns HTTP 520, `UPSTREAM_TIMEOUT`,
with “request timeout” and no worker source
(`service/frontend/nexus_handler.go:450-455,669-674`,
`common/nexus/failure.go:415-422` and
`common/nexus/nexusrpc/server.go:158-159 @ v1.32.0`).

**Waiting Nexus tasks.** A live task stays available at its last destination
until a refresh shows that its queue's routing changed. For example, if C
has no poller and R becomes current, the same task can reach a poller on R
with the same token. A poller on C can take the task while a read is slow
or failing. Matching selects again on a data change and runs the add hooks
again (`service/matching/matcher_data.go:403-417` and
`service/matching/task_queue_partition_manager.go:1116-1156 @ v1.32.0`).

One watcher per namespace refreshes on invalidation or expiry even without
another request. The watcher waits at least one second after each attempt
before starting another so slow or failing storage cannot cause continuous
reads. Once that interval passes, it joins any read still replacing the
invalidated delivery and can move live tasks when the read succeeds.
It removes expired tasks it watches before reading and exits if that
check finds no live tasks to watch.
Only a changed revision or changed routing for this queue triggers a new
selection. An unrelated change leaves a random split alone. The broker
moves only waiting tasks and updates their authorization and private
response route under the same lock as handout.

For a named build, the first enqueue, a move to that build and a repeated
selection of that build each try to report no-poller demand once if no
worker is waiting and no named worker has polled that destination in
the last five seconds.
For example, changing a ramp from 10 to 20 can select R again. A poll
on R two seconds ago suppresses the signal. A poll on C does not.
A recent poll does not suppress a sync match
(`service/matching/task_queue_partition_manager.go:832-856,1116-1163`,
`service/matching/physical_task_queue_manager.go:646-654` and
`common/dynamicconfig/constants.go:1461-1465 @ v1.32.0`).
An enqueue reports demand at the destination chosen under the broker lock,
including any redirect applied before publication.

Neither a refresh nor a redirect extends the attempt deadline. A workflow's
Nexus start or cancellation keeps the earliest applicable operation deadline,
measured from scheduling or start
(`components/nexusoperations/executors.go:220-229,253,716-726 @ v1.32.0`).

A Nexus queue description returns its own routing.

**Waiting workflow and activity tasks.** Matching spools an unpinned task in
the task queue's one default backlog and selects its version when it
dispatches it, and again on every routing change
(`service/matching/task_queue_partition_manager.go:889-950,2236-2239,2460-2487 @ v1.32.0`).
Tokeira's broker parks a task under the version it routes to when it is
offered, so a routing change has to move the offers that already wait. Four
steps do that, and all of them use the function that routes a new task, so no
step can select differently: `routed_queue` for a workflow task and
`routed_activity_queue` for an activity.
- **On a change or a versioned poll.** A change of the current or ramping
  version, and every poll of a named version, compares the queue's routing
  with the routing that its waiting tasks were last checked against. An
  activity queue's routing includes the versions that have polled it, which
  decide where the activities of pinned runs go.
  If they differ, the runtime takes a list of those tasks under every
  version, reads their runs in the background and moves each task whose
  route changed. The move keeps the task's place in the delivery order, its
  age and its expiry, and wakes the polls it concerns. A moved activity also
  takes the revision of the new decision, which its start compares with the
  run's own. When routing changes again meanwhile, the later
  change takes its own list. The broker moves tasks only for the latest
  listing of the registry, so the earlier work stops at its next task and
  can't take one away from the later list.
- **When a task arrives soon after a change.** A node can read the routing
  just before a change, keep it for a second and offer a task by it. So a
  queue's home checks the route of each task that arrives in the first two
  seconds after the change. The caller doesn't wait for that check.
- **When a poll takes a workflow task.** The start reads the run and the
  routing anyway. If the task now routes elsewhere, the poll waits on. The
  node that owns the run offers the task there at once. When the owner is
  another node, that node first reads the stored routing again, because it may be
  the one that hasn't heard of the change. If the task has still moved, its
  refusal says so, and the poll's node offers the task by the new routing at once.
- **Discovery.** An offer lasts five seconds and discovery then routes the
  task again from its dispatch row, so a node that saw no poll and no change
  still corrects itself.

**Other nodes.** A task waits on the home of its queue, and any node can store
the change. In Temporal the deployment's workflow hands the change to each task
queue's root partition and repeats that until it succeeds, and the other
partitions wait for it there
(`service/matching/matching_engine.go:2200-2350` and
`service/matching/user_data_manager.go:294-350,579-663 @ v1.32.0`). Tokeira
stores the change first. The node then sends one small message, `FollowRouting`,
to every other node of the placement at the same time. The message names only the
namespace. A node that gets it drops the routing it had read, reads it again and
takes the first step above for every queue of the namespace that has waiting
tasks. A node without any reads it too, because it can own runs and offer their
tasks.

The message goes through the gate, credentials and limits of a workflow task
offer, so a node has half a second to answer. A slow read outlasts that: the
node's runtime owns it, and starts and polls that need the routing wait for it
instead of being refused. It ends when the database answers, after 60 seconds at
most, or when the node stops. A node whose half second ran out counts as told,
because it goes on by itself and another message would only start another read.
If its read then fails, it follows like a node that never heard of the change.
The message writes nothing, and one that comes twice or late does no harm.

The sender waits at most two seconds for a node that says nothing at all. It
tells such a node, or one that can't read the routing, again a second later,
three times in all. A node that never hears of the change reads the routing again
at its next poll of a named version, and discovery brings the tasks that wait
there to their version within about six seconds. A node of an earlier release
doesn't know the message and follows in the same way. Setting the current or
ramping version, deleting a version and the first poll of a version on a queue
send it. There is no timer and no extra commit.

A worker that caches a run is offered its tasks on its own queue. Matching
sends such a task back to the normal queue when the workflow's version differs
from the selected one, and leaves it alone when the run is pinned or no
version is selected
(`service/matching/task_queue_partition_manager.go:2168-2172,2214-2224,2263-2267 @ v1.32.0`).
The second step applies the same rule. A speculative task leaves the cache
without the cache's deadline. Its run's owner times it out after its schedule
to start limit wherever it waits, and schedules an ordinary task instead. The
run's normal queue can have its home on another node. The run's owner then
delivers the task there: its sweep of cached tasks makes the same check every
second.

An unchanged routing costs a versioned poll one comparison under the broker's
lock. A change costs one run read for each waiting task, one after another
and outside that lock, so it doesn't compete with starts for connections.

A start that finds a waiting poll follows the same routing: see the
`reserved-poll-handoff` spec.

**Stored fields and cost.** `StoredWorkerDeployment.queue_routing` maps a
`VersionTaskQueue` (family name and type) to one `StoredQueueRouting`.
The value holds current and ramp build IDs relative to the deployment,
current change time, ramp percentage and its change time, and one revision
(`proto/upstream/temporal/api/deployment/v1/message.proto:299-333`).
A missing ramp build with positive percentage means unversioned. A missing
current with no change time means no current answer. Named targets require
live membership. An explicit unversioned ramp can survive the loss of a
named current on that queue
(`common/worker_versioning/worker_versioning.go:401-419,899-907,917-934,1013-1048 @ v1.32.0`).

DSQL reads and writes the extra bytes in `worker_deployments.record_data`.
Storage adds no statements, rows or transactions to a registry mutation.
The prefix keeps its positional fields. The version 1 suffix is one
version byte followed by a postcard vector of distinct routing values
and a vector of unsigned 32-bit indices. The indices follow the sorted
union of membership keys, by name and then type. Zero means no delivery.
Other indices start at one in order of first use. No queue name appears
in the suffix. Deliveries with identical content share one value. Legacy
answers at the same revision can differ and keep separate values.
Snapshot section 6 has one version byte and a map from deployment keys
in sorted order to these same tables. Both layouts are frozen. No
migration is needed.

At maximum default membership, 100 versions with 100 distinct families
each and three types per family give 30,000 keys. With 31-byte queue
names, 24-byte build IDs and 100 different deliveries containing both
targets and both change times, the prefix takes 1,002,382 bytes. The
complete value with a separate token takes **1,040,533 bytes**, leaving **8,043 bytes** of
DSQL's 1,048,576 bytes
(`queue_routing_default_membership_limit_fits_one_dsql_value` in
`crates/tokeira-storage/src/dsql/worker_deployment_repository.rs`).
This is the longest uniform name that fits this maximum-cardinality
example. One more byte per name adds 30,000 bytes. Counts alone cannot
bound arbitrary names, distinct revisions or metadata. The store checks
the complete encoded value against `DSQL_MAX_VALUE_BYTES` before the
write. It accepts exactly the limit. Above it the transaction fails with
the deployment name, size, limit and advice to reduce metadata or split
queues across deployments.

The first write after the upgrade is finished records routing for every
existing queue membership. A deployment close to the limit can still be read but a write
that no longer fits fails with `FAILED_PRECONDITION`, including poll
registration and drainage refresh. For example, with a 38,151-byte suffix
a prefix of 1,010,425 bytes fits exactly and one more byte exceeds the
limit. The actual suffix depends on membership and distinct deliveries.
Tokeira rejects the whole write because omitting deliveries to fit would
change routing on queues that retained a different ramp. Reduce metadata
or split queues before upgrade when a deployment is near the limit.

**While a store in use is upgraded from release 0.9.1,** nodes of both
releases read and write deployment records. A registration or a drainage
refresh triggered by describe or list is a write too. No record has the
suffix in that time, so both releases take a queue's answer from the
deployment fields. A routing change that those fields can't hold is refused
with `UNAVAILABLE` (`.kiro/specs/online-upgrades/design.md`, shared data).
After the upgrade no node of 0.9.1 is left to drop a suffix, and only a
backup from before it leads back to 0.9.1.

An unknown suffix version warns once per process for each namespace
and deployment. The reader uses the same fallback as for absent data,
so a namespace listing can proceed. This build's next write replaces
the later build's data with its own. Snapshot restore skips an unknown
section version with a warning. Malformed known data fails the entire
namespace listing or snapshot restore and identifies the deployment when
the key is readable. Failing loudly avoids dispatching from a partial set
of deployments or silently changing a named target to unversioned.

Without a map, a queue that a version serves gets the deployment's own
configuration with the deployment's revision, as if every change had
reached every queue. An unversioned ramp applies on current's queues only.
One case differs from a map: a change isn't delivered to a queue that no
version in it serves. With a map, an activity on such a queue stays on the
build of its run. Without one it follows its queue.

The first write that stores a map freezes these answers before it changes
membership or routing. For a deployment with queues and a positive
revision that is expected once, at its first write after the upgrade is
finished, and an info line names the namespace, the deployment and the
number of queues. If a listing in this process has shown the deployment
with a map before, the map has been lost. Then the line is a warning, and
`tokeira_runtime_queue_routing_reseeds_total` rises by one. A queue may
have lost a retained ramp, but the missing data cannot establish whether
it had one. A process that has never listed the map can't tell a loss from
the expected change, so the info line says when it is expected.
A failed compare-and-swap logs and counts nothing.

For example, C is current at revision 5 and the first ramp to R starts at
10% at revision 6. With the default asynchronous propagation, R sends the
full configuration to its registered queues. Of the queues already registered,
one served by both versions sees C and R at 6. One served only by C keeps C at 5.
A queue served only by R sees R at 6 and an absent current answer at zero.
DescribeWorkerDeployment reports 6. With synchronous propagation, version
data carries no routing revision and the answers use zero
(`common/dynamicconfig/constants.go:1499-1503`,
`service/worker/workerdeployment/fx.go:26-36,123-127`,
`service/worker/workerdeployment/workflow.go:893-896,920-938,1057-1072`,
`service/worker/workerdeployment/version_workflow.go:913-933,1344-1373`,
`service/matching/matching_engine.go:2314-2323` and
`common/worker_versioning/worker_versioning.go:899-907,917-934,1013-1048 @ v1.32.0`).

#### Starts and successors

An inline, eager or synthetic reset start uses the current notification
setting and revision `-1`. When notification is enabled and the effective
behavior is versioned, a pending override clears both observations.
With notification enabled and no override, a pin already notified at revision 7
still reports the change inline. The kernel tests the flag after the ordered
decision (`service/history/workflow/workflow_task_state_machine.go:492-541,883-887`,
`service/history/api/respondworkflowtaskcompleted/api.go:624-635,751-762`,
`service/history/api/create_workflow_util.go:107-118` and
`service/history/ndc/workflow_resetter.go:601-613 @ v1.32.0`).

A continue-as-new successor declines a target only if it inherits the pin.
It takes the last notification and its revision, or the previous decline when
there is no notification. A retry or cron successor copies the decline from the
original started event into its own started event. Only a continued execution
with an inherited pin also keeps that decline in state. For example, a run
that switches to auto-upgrade and retries reports its original decline at
revision 7, but a later pin can notify at revision 7. An unversioned decline
has a revision even though its deployment version is absent
(`service/history/workflow/mutable_state_impl.go:2669-2683,2735,2852-2866,3148-3161`,
`service/history/workflow/retry.go:116-127,215-243,298-301` and
`service/history/historybuilder/event_factory.go:80-86 @ v1.32.0`).

A task start records its revision only when using zero instead would change
either lineage entry or the started flag. For example, an on-target answer
at revision 7 with no prior observations needs no revision. An inline or
synthetic reset start on that pin records one. For example, a signal arrives
while a worker on current build b1 is running a task pinned to b1. Taking the
next task inline records `-1` because zero would notify the workflow of an
unversioned target. A started task keeps that operand until its event can
be recorded, including across a restart. A failed attempt clears all
per-start target fields before retry. Section 13 is absent
when the two lineage revisions and the pending operand are zero.

### Child start in the runtime

The runtime chooses inheritance when it commits the child start seed. A conflict
reloads the parent and repeats the decision or uses the winning seed. The child start
reads the explicit override from the immutable initiated event
(`crates/tokeira-runtime/src/publisher/outbound/child.rs`).

A seed reserves the child's identity. Every attempt to create the child checks
membership, including a retry with a seed. An unavailable registry leaves the
operation pending because both storage backends install it after starting the lanes.
A bare runtime without a registry also keeps the child pending. Recovery cannot
distinguish that case from a production engine still starting up. A direct
request to a service built without a deployment adapter skips membership and
reactivation because that service dispatches unversioned. Both production
backends install the registry before serving requests.
Only a membership miss fails the start
(`service/history/api/startworkflow/api.go:138-142`,
`service/history/transfer_queue_active_task_executor.go:1113-1123 @ v1.32.0`).
If the chosen run already exists and its identity and parent match, Tokeira
confirms that creation and releases its first task. Repeating admission after
creation could strand an existing child when a successful reply is lost.

- With an explicit override the child inherits no versioning information. Every
  pin, including an unrecognised pin and a converted deprecated pin, and every
  one-time target needs membership in the child's workflow queue. For example,
  a pin with behavior 42 and a missing version produces
  `StartChildWorkflowExecutionFailed` with cause
  `START_CHILD_WORKFLOW_EXECUTION_FAILED_CAUSE_INVALID_VERSIONING_OVERRIDE`.
  A present version starts the child with behavior 42 but supplies no Override_Target
  (`service/history/transfer_queue_active_task_executor.go:949-966,1113-1123,1692-1717`,
  `common/worker_versioning/worker_versioning.go:654-689,821-829 @ v1.32.0`).
- With no explicit override, `child_versioning_from_state` and
  `resolve_child_versioning` apply the inheritance table above
  (`service/history/transfer_queue_active_task_executor.go:966-1023 @ v1.32.0`).

### Reactivation

Reactivation defaults to enabled. Only the conformance override can disable it.
The queue membership observation includes the status check, so an active or
draining target skips reactivation. A deprecated deployment pin skips membership
on a direct start. Its status is checked in the registry mutation
(`common/worker_versioning/worker_versioning.go:435-460,711-748,821-839 @ v1.32.0`).

The lane uses the committed options for both direct and batch updates. The
requested override supplies the eligibility check, even when the mask omits
it. An absent requested override permits reactivation. For example, changing
only priority on a run pinned to a drained version reactivates it. If another
writer clears the override first, the merge has no target. An unchanged
request does not commit and triggers no reactivation
(`service/history/api/updateworkflowoptions/api.go:85-125,174-188`,
`common/worker_versioning/worker_versioning.go:814-829 @ v1.32.0`).

A committed pin or one-time override can reactivate its target, including on a
child start. Auto-upgrade and an unrecognised pin have no target. After commit,
the runtime schedules a separate write. Child confirmation precedes that work.
A stalled write cannot delay the child's first task, an update wait or the
reply. The runtime logs failures and limits the write to the history signal's
30-second deadline. Shutdown cancels outstanding writes so shard release can
use the remaining shutdown budget. An abandoned attempt is lost, as a detached
signal can be lost when the process exits
(`service/history/api/worker_versioning_util.go:41-61`,
`service/worker/workerdeployment/client.go:2114`, `client/client_bean.go:60`,
`client/history/client_gen.go:1290-1302`, `client/history/client.go:33-34,287-289 @ v1.32.0`).

Shutdown cancels runtime tasks before draining RPCs, so a start that commits
during the drain abandons its attempt before the first read just like other
pending attempts, even though Temporal's detached signal would usually run
(`crates/tokeira-engine/src/lib.rs:1199-1205,1230-1242`,
`service/history/api/worker_versioning_util.go:56-61 @ v1.32.0`).

Temporal increments the version revision on status changes. After a successful
signal it suppresses repeats at that revision or below in the same process
and uses a deterministic request ID across processes
(`service/worker/workerdeployment/version_workflow.go:1200-1212,1343-1350`,
`service/worker/workerdeployment/client.go:2054-2123 @ v1.32.0`). Tokeira keeps
the status in one durable deployment document. A conditional write moves the
version to `DRAINING` only from `INACTIVE` or `DRAINED`. On conflict the registry
reloads and checks status again. This rule prevents duplicate moves across
processes (`service/worker/workerdeployment/version_workflow.go:161-182 @ v1.32.0`).

A start carries the deployment's repository generation through
commit. Expiry or replacement of a queue entry cannot change that observation.
For example, a cached answer can describe a drain at generation 7. If a
delayed read of the same queue observes another drain at generation 9,
reactivation at generation 8 covers only the first drain
(`service/history/api/startworkflow/api.go:138-142,206-224`,
`service/history/api/signalwithstartworkflow/api.go:73-94`,
`service/history/api/resetworkflow/api.go:205-211,278-289 @ v1.32.0`).

A successful attempt covers observations only through the generation
it stored, or the one it read if the status required no change. A failure or
timeout leaves eligibility intact. The registry shares one running attempt per
namespace, deployment and build in each process to avoid repeated reads during
a burst. A start that commits during the attempt can request a further check.
The same task checks again if the highest requested generation is newer than
the one it covered. A waiting request without a generation for the committed
target also gets a further check. For example, a priority-only update can
leave a pin in place without checking it. When the mask excludes a requested
override, Temporal passes the requested revision with the merged target
(`service/history/api/updateworkflowoptions/api.go:85-107,123-125 @ v1.32.0`).
Tokeira keeps the eligibility decision and checks the merged target again
because the requested generation can belong to another deployment. The
reservation outlives eviction and ends when the task finishes or is cancelled.

For example, a priority change reads `DRAINING` at generation 7. The deployment
then reaches `DRAINED` at generation 8 and a pinned start observes it. Even if
that start commits before the first attempt returns, the registry checks again
and moves the version to `DRAINING`. A separate timer could hide this drain.

Membership and eligibility share one read per queue so a burst of starts
does not multiply the load on the store. The cache holds up to 10,000 entries,
including negative answers and pending reads. Only completed answers enter
the expiry index. This keeps a slow read available to its waiters even after
the default one-second expiry. For example, 10,000 misses on different builds
cannot displace a pending read. If every slot is pending, a miss for another
queue reads the store without caching the result. This keeps the bound without
making admission wait for an unrelated queue. The last cancellation frees a
pending slot. On failure all waiters receive the same error and the next
admission can retry. A late failure cannot discard a replacement read.

The registry evicts the earliest expiry first, so expired answers go before
live ones and a single ordered index suffices even when all keys are distinct.
Temporal uses recency for capacity eviction
(`common/cache/lru.go:202-214,399-413`, `common/dynamicconfig/constants.go:3240-3258`,
`service/history/fx.go:504-518`, `common/worker_versioning/worker_versioning.go:711-748 @ v1.32.0`).

### Compute status

With worker compute enabled, the reconciler checks each version with a
nonempty configuration. A store sends a hint, and the one-minute catalog
sweep also checks for work so a lost hint costs at most one interval.
A missing result, a changed configuration digest or six hours since the
last check makes a check due. Removal stops checks and preserves the result.
Once the registry removes the last group, the reconciler records the empty
configuration's digest even if a restore has already committed. It matches
the version creation time and keeps the latest check's time and message.
On a revision conflict it reloads the controller and version within the
registry's retry bound. For example, if `main` returns before the reconciler
reads the version, the next hint or sweep still sees a changed digest.
If another node has already checked the restore, this can cause one extra check.

A failed write leaves a due check due. If an early explicit validation
cannot save its result, the reconciler tries to save the empty digest at
the same revision. A concurrent write or a successful write whose reply
was lost fences this retry. If storage remains unavailable, the previous
deadline governs the next sweep because only committed state survives
a restart. A failed check write does not prevent scaling on a hint or sweep.

Recording a removal is also best effort. The removal has already committed,
so if the digest write fails the registry logs a warning and returns success.
A hint or sweep that sees the empty configuration can still save its digest.
If the identical configuration returns before either sees it, the stored
digest still matches and the previous six-hour deadline applies.

The controller uses six hours from the last result so a restart can recover
the deadline from the controller record alone. The upstream controller arms
a periodic timer at startup, independent of explicit checks
(`wci/workflow/workflow.go:224-244`, `wci/client/config.go:86-90` in
`go.temporal.io/auto-scaled-workers@v0.2.0-1.32.0.158.0`).

`check_compute_providers(config, is_registered)` is a pure function beside
`validate_compute_config` (`worker_compute/config.rs:158`). It walks the groups in
ascending key order and returns the first failure's message, or success. `1.32.0`
walks a Go map, whose order is unspecified (`wci/workflow/activities.go:199`), so
Tokeira's answer is one of the answers `1.32.0` can give. `is_registered` asks the
`NexusEndpointRegistry` the delivery path already resolves against
(`worker_compute/provider.rs:104`). The reconciler shares that registry. The check makes no network call. Endpoint registration is what
Tokeira's controller needs before it can deliver a capacity request, and it is the one
fact the controller can establish without the provider's cooperation: the provider's
`details` are opaque to Tokeira and are judged only by the provider
(`.kiro/specs/worker-compute-controller/requirements.md`, § Existing `ComputeProvider`).

The reconciler reads controller revisions before loading deployment configurations.
A check therefore cannot replace a result committed while the configuration was
being read. `record_provider_check` compares the revision, including absence,
and advances it on success. A missing controller becomes inactive and holds no
slot. Admission copies the result from an inactive or capacity-limited record.
A decision works from a claimed record. A conflicting writer must read again.

Stores and validation requests that propose changes check shape alone. This lets
operators create a version and its endpoint in either order. The provider check
runs separately on a store. In v1.32.0 a provider error can reject the proposed
configuration (`wci/workflow/workflow.go:296-318,386-406`). A validation with
no changes always checks the stored configuration before replying, even just
after a sweep. On failure the caller gets `INVALID_ARGUMENT` and the summary
shows the error. With no prior configuration the caller gets `INVALID_ARGUMENT`
and the summary stays unchanged
(`wci/client/client.go:340-357`, `wci/workflow/workflow.go:313-328` and
`service/worker/workerdeployment/client.go:2148-2160 @ v1.32.0`).

**Read path.** `VersionView` (`deployment_registry.rs`) carries `provider_check:
Option<WorkerComputeProviderCheck>`. The registry's describe and list paths fill it
with one `load_provider_checks` query per deployment with summaries.
Describe requests every build. List requests only the distinct latest,
current and ramping builds on the returned page. Temporal copies these
results directly from deployment state
(`service/worker/workerdeployment/client.go:1830-1847` and
`service/worker/workerdeployment/workflow.go:1865-1881 @ v1.32.0`).
A failed read fails the request just like a failed registry read. Leaving
the field unset would report a checked version as never checked.
`worker_deployment_version_summary_from_edge`
(`crates/tokeira-edge/src/grpc/translate.rs`) maps it to
`ComputeStatus { provider_validation: { error_message, last_check_time } }`, and leaves
`compute_status` unset when it is `None`.

**Record change.** `WorkerComputeControllerRecord`
(`crates/tokeira-storage/src/worker_compute.rs`) carries

```rust
/// The last Provider_Check of the version's stored compute configuration.
pub struct WorkerComputeProviderCheck {
    pub version_create_time: OffsetDateTime,
    pub checked_at: OffsetDateTime,
    /// Empty when the check passed.
    pub error_message: String,
    /// The empty digest requests a check of any nonempty configuration.
    pub config_digest: ConfigurationFingerprint,
}
```

as `provider_check: Option<WorkerComputeProviderCheck>`.
Controller records survive deletion and eviction. Both summary reads and
the due check treat a result with a different version creation time as
absent. For example, a poller registering a deleted build gets a new
version with no status even if its configuration matches the old one
(`service/worker/workerdeployment/util.go:449-473 @ v1.32.0`).
`compute_config_digest(&ComputeConfig)` hashes every key, task list, provider
and scaler under its own domain string. Payload metadata, data and external
references all contribute. The message uses only the
group key and the provider type, endpoint name or scaler type. It excludes
the opaque payload.

**Stored format.** Format version 2 keeps the positional postcard record in
`record_data`. The codec appends the optional result separately so a version
1 record remains readable (`crates/tokeira-storage/src/dsql/codec.rs`).

```text
WorkerComputeControllerRecord (postcard)   provider_check is #[serde(skip)]
Option<WorkerComputeProviderCheck>         appended by a version 2 writer
```

The decoder treats version 1 as unchecked. For version 2 a present suffix
must decode fully. An unknown version fails with an error naming it. The
in-memory repository holds the record itself. The schema stays unchanged.

**While a store in use is upgraded,** a node of release 0.9.1 reads the
record with `postcard::from_bytes` and ignores the suffix. When it writes
the record, the result is gone. A version 2 record without a suffix
therefore means unchecked. The next sweep of this release checks each
nonempty configuration missing a result.

**Architecture.** `1.32.0` runs the check in a per-version controller workflow, signals
the version workflow with the result, and copies it into the deployment workflow's
summaries. Tokeira has no such workflows (§ Architecture departures, item 1). The
controller record is the one home, and both read paths take it from there. History is
not involved. The status is advisory, like the rest of the controller's state
(`worker_compute/mod.rs:1-6`), so no workflow transition depends on it. The kernel is
not touched.

### Conformance setup

No conformance RPC is added. The two corpus tests that install internal routing
revisions through `SyncDeploymentUserData` are skipped by name with the fork's existing
reason, "these topology mutations have no public API equivalent". The explicit child
override they reach is covered by Property 7 and a Tokeira integration test on public
paths. Tests that inject the matching hook for a rolled-back partition are skipped by
name: no public path can produce a stale partition in Tokeira.

### Task queues in several deployments

Each candidate comes from a delivery to the requested queue name and type.
For example, a 10% ramp delivered at 10:00 and adjusted to 20% at 12:00
wins over a different build's ramp delivered at 11:00. The first ramp's
percentage changed more recently even though its build has been ramping
longer.

Use the namespace snapshot shared by dispatch, registration and describe.
For each deployment, check the delivered targets against membership of the
requested queue name and type in that same snapshot. A named nonmember
contributes no candidate. Select current by `current_version_changed_time`
and ramp independently by `ramping_version_percentage_changed_time`.
Prefer a serving build for each choice. If none serves, use the most
recent delivery with an absent build for that choice. A nil ramp with
zero percentage clears the ramp. An implicit current has revision zero.
Each winner supplies its own revision and change time to dispatch,
notification, describe and backlog attribution
(`common/worker_versioning/worker_versioning.go:899-907,917-934,1013-1048 @ v1.32.0`).

**Decision on equal times.** For equally eligible targets with the same
change time, the first deployment in ascending name order wins. This keeps
dispatch, notification and backlog attribution consistent across readers.
Temporal retains the first candidate encountered in map iteration, whose
order is unspecified
(`common/worker_versioning/worker_versioning.go:1013-1036 @ v1.32.0`).

A pin decides which worker receives a task. Its notification still uses
the queue's selected target and revision, even if both winners are outside
the pinned deployment. When a different activity worker could start a
transition, the runtime checks the workflow queue's selection. For example,
an independent activity on deployment B cannot by itself move a workflow
whose queue selects A
(`service/matching/task_queue_partition_manager.go:2156-2172,2198-2209` and
`service/history/api/recordactivitytaskstarted/api.go:198-234,315-342 @ v1.32.0`).

### Moving to unversioned workers

Unsetting current lets an unpinned workflow move to unversioned workers.
For example, a workflow reports v1. After current is unset, an unversioned
worker starts its next task. Describe still shows v1 as the reported version
and shows the pending move separately.

An eager start supplies no deployment route. When a completion establishes
auto-upgrade behavior, later tasks follow the queue even if the run held an
exact route. For example, unsetting current lets a task reach unversioned
workers. A pinned run keeps its route. A legacy assignment keeps its build ID
(`service/history/api/create_workflow_util.go:105-118`,
`service/history/worker_versioning_util.go:200-211` and
`common/worker_versioning/worker_versioning.go:268-296 @ v1.32.0`).

| Target in the kernel and start commands | Effective deployment | Describe `version_transition` |
|---|---|---|
| No transition | Resolve the override and reported version | Absent |
| `Some(VersionTarget::Deployment(v))` | v | Structured version and `deployment.build` |
| `Some(VersionTarget::Unversioned)` | None | No structured version and `version = "__unversioned__"` |

The transition message and its deployment version have independent presence
(`proto/upstream/temporal/api/workflow/v1/message.proto:229,264-271`).
History clones the stored information. The frontend fills in the legacy
string on a present transition, including one without a version
(`service/history/api/describeworkflow/api.go:140`,
`service/frontend/workflow_handler.go:3335` and
`common/worker_versioning/worker_versioning.go:42,1124-1129,1210-1215 @ v1.32.0`).

A pending move uses auto-upgrade behavior. Matching can therefore send the
next task to a different worker if current changes again. A newer directive
wins over an older queue revision within the same named deployment. When
the queue selects unversioned workers, the default queue supplies dispatch
revision zero. A non-speculative start compares the actual poller with the
effective deployment and replaces the target after marking the task started.
This leaves that task running. A pin prevents the move
(`service/history/workflow/util.go:180-189,216-225`,
`service/matching/task_queue_partition_manager.go:2139,2156-2166,2214-2230,2263-2267,2355-2374`
and `service/history/api/recordworkflowtaskstarted/api.go:151-205 @ v1.32.0`).

The kernel leaves the replacement task's normal queue free of a deployment
and build ID. The run keeps the transition target and revision. Publication,
recovery and forwarded start validation each use
`resolve_workflow_task_target_version` with the routing data available at
that point. For example, a move to v2 at revision 5 can deliver to v3 at
revision 6 if current advances before publication. A start on v3 replaces
the pending target. Naming v2 on the delivery would bypass that lookup
(`service/history/workflow/mutable_state_impl.go:9861-9892`,
`service/history/transfer_queue_active_task_executor.go:325-337`,
`service/history/worker_versioning_util.go:200-211` and
`service/matching/task_queue_partition_manager.go:2355-2374 @ v1.32.0`).

Workflow and activity starts skip a move when the poller already matches
the effective deployment. A pending move counts as effective, even when
it targets unversioned workers. After checking for a pin, the kernel
rejects a redundant request with `DeploymentAlreadyEffective`, an internal
error. The edge returns `INTERNAL` for local and forwarded starts.
For example, a repeated request for v2 during a move to v2 cannot
replace its revision or invalidate another task
(`service/history/api/recordworkflowtaskstarted/api.go:180-195`,
`service/history/api/recordactivitytaskstarted/api.go:198-206` and
`service/history/workflow/mutable_state_impl.go:9741-9759 @ v1.32.0`).

A different activity worker can start the same move if the workflow queue
also selects that worker. Two absent versions match. An independent
unversioned activity leaves a workflow whose queue selects v1 on v1.
The runtime commits the move under the run's fence, clears sticky affinity,
replaces an unstarted normal task or schedules a missing task, and drops the
activity offer. Until the move ends, publication, eligibility and discovery
offer no activity of the run: all three take their offers from
`ActivityQueueOffer::from_state`, which has none for a run that is moving. An
offer that already waits is dropped when a poll takes it. Both refusals
correspond to `ActivityStartDuringTransition` in history and produce no
activity start for the worker
(`service/history/api/recordactivitytaskstarted/api.go:71-91,198-248`,
`service/history/workflow/mutable_state_impl.go:9741-9792,9861-9892`
and `service/matching/matching_engine.go:1067-1083 @ v1.32.0`).

Two things end the move and publish the activities again: a workflow task
completion by the target's worker, and an override that changes the run's
effective version or behavior. A workflow task that fails or times out, and a
move that changes its target, leave them held
(`service/history/workflow/workflow_task_state_machine.go:1337-1405` and
`service/history/workflow/mutable_state_impl.go:6038-6064,9735-9789 @ v1.32.0`).
The activities' dispatch rows stay throughout, so after a lost publication, a
restart or a change of owner, discovery offers them within one pass of the end
of the move.

The kernel applies a recorded completion before deciding sticky affinity.
The event can use the deprecated deployment to clear a matching transition.
For example, reporting only a deprecated v1 deployment finishes a move to
v1 and permits the worker's sticky queue. For any remaining move the
kernel compares the deployment name and build ID from versioned options
alone. Two absent deployments match, so the same worker can keep its
queue during a move to unversioned workers
(`common/worker_versioning/worker_versioning.go:234-242`,
`service/history/api/respondworkflowtaskcompleted/api.go:222,337-365` and
`service/history/workflow/workflow_task_state_machine.go:826-838,1336-1352 @ v1.32.0`).
An assigned legacy build also requires a matching worker stamp. Missing
sticky attributes clear affinity. A discarded speculative task and an
expired heartbeat use the same gate. For example, a worker sending v1 in
its options cannot restore its cache queue during a move to unversioned workers
(`service/history/api/respondworkflowtaskcompleted/api.go:221-232,317-365`,
`service/history/workflow/mutable_state_impl.go:9705-9720` and
`service/matching/task_queue_partition_manager.go:2214-2225,2263-2267 @ v1.32.0`).

Only completion on the latest target ends the transition. An unversioned
completion with unspecified behavior clears the reported deployment.
The kernel refreshes waiting activities even when the move returns to its
source. A snapshot carries the pending move. History records the completion,
so replay applies the worker's reported version and behavior without
inferring the poller from the queue's notification target
(`service/history/workflow/mutable_state_rebuilder.go:233-263`,
`service/history/workflow/workflow_task_state_machine.go:204-253,1337-1405`
and `service/history/workflow/mutable_state_impl.go:9825-9856 @ v1.32.0`).

Only the run that begins a move carries the transition. A child or
successor can inherit an effective version, but its start command and
history have no workflow-state section for a pending move. Serialization
fails if either carries an inherited move to unversioned workers. Otherwise
a commit could silently lose the move. Tag 11 is reserved for Nexus workflow state.
The positional version stays optional. An empty workflow-state section 12
marks a pending move to unversioned workers. A nonempty marker, a marker
without versioning information or a marker beside a named transition is
invalid. A node of release 0.9.1 ignores the marker and sees no pending
move. It can't lose the marker or start one of the run's activities during
the move, because the run's shard has moved to this release
(`.kiro/specs/online-upgrades/`). The workflow-state envelope, history
bytes and database schema stay unchanged.

## Existing criteria this spec changes

| Spec and criterion | New wording |
|--------------------|-------------|
| `worker-deployments` Req 1.1, 2.16 and the `CreateWorkerDeployment` error column for `deployment_name` | At the namespace limit, explicit creation and first poll registration of a new name return `RESOURCE_EXHAUSTED` and create nothing. Existing names still allow registration and idempotent create retries (`service/worker/workerdeployment/client.go:1194-1202,1525-1535 @ v1.32.0`). |
| `worker-deployments` Req 3.1, 3.4, 3.7, 4.1, 4.5, 4.8 and Property 5 | Only changes to current, ramp or percentage advance routing. A modifier-only write checks and replaces the token without changing routing or its timestamps (`service/worker/workerdeployment/workflow.go:895-897,964-965,1410-1412,1531-1532 @ v1.32.0`). |
| `worker-deployments` Property 6 | An exact repeat returns the existing token before conflict validation. A token mismatch rejects the update but keeps a deployment started for it (`service/worker/workerdeployment/workflow.go:796-804,1250-1258,1303-1310` and `service/history/api/multioperation/api.go:344-374 @ v1.32.0`). |
| `worker-deployments` Property 7 | A failed queue check preserves the version started by a current or ramp request and leaves routing unchanged (`service/worker/workerdeployment/workflow.go:869-888,946-965,1031-1049,1371-1406 @ v1.32.0`). |
| `worker-deployments` Req 7.5–7.7 and Property 10 | An exact current or ramp repeat succeeds even for a non-manager. Otherwise target errors precede manager checks. An exact manager repeat returns the existing token and the same manager. Other manager updates check the token and allow transfer by any caller (`service/worker/workerdeployment/workflow.go:796-824,1250-1258,1291-1299,1303-1320` and `service/worker/workerdeployment/client.go:309-322 @ v1.32.0`). |
| `worker-deployments` Req 12.1 and Property 15 | Deployment and version modifiers are independent. Deleting a version without an identity uses the request UUID for authorization and attribution (`service/worker/workerdeployment/client.go:1063-1070` and `service/worker/workerdeployment/workflow.go:1182-1184,1213-1215 @ v1.32.0`). |
| `worker-deployments` Req 12.4 and Property 16 | Rejection leaves successful starts intact. For example, a failed update with start can leave an empty deployment, and a failed queue check can leave a version (`service/history/api/multioperation/api.go:344-374` and `service/worker/workerdeployment/workflow.go:869-888,1031-1049,1371-1406 @ v1.32.0`). |
| `worker-deployments` Req 14.2 | The membership cache holds 10,000 entries. Waiters share a failed read and a new admission retries. |
| `worker-deployments` Req 14.3 | Reactivation defaults on for eligible starts, child starts, post-reset overrides and committed options changes. Options use the merged target and the request's eligibility. |
| `worker-deployments` Req 14.4 | One move per drain. A successful attempt covers observations only through the deployment generation it read or stored. |
| `worker-deployments` Req 14.5 | Adds `PinnedUnrecognised` and a deleted target to the no-change list. |
| `worker-deployments` Req 15.3 | An enabled pin reports the notification remaining after the revision decision. |
| `worker-deployments` Req 15.5 | An override suppresses the flag when notification is enabled and the effective behavior is versioned. |
| `worker-deployments` Req 15.6 | Under the same conditions an override clears both lineage entries. |
| `worker-deployments` Req 15.8 | A match at or above both revisions clears both entries and the flag. |
| `worker-deployments` Req 15.9 | A stale match preserves both entries and the flag follows the remaining notification. |
| `worker-deployments` Req 15.10 | Requirement 7.3 orders the decision by revision. |
| `worker-deployments` Req 15.11 | The lineage also records the Routing_Revision of each target. |
| `worker-deployments` Property 22 | Property 6 covers revision order and replay of the started flag and lineage. |
| `edge-worker-versioning-transport` one-time interim | The interim legacy-field reading of `one_time` is removed. |

## Correctness Properties

*A property is a characteristic that holds across all valid executions — the bridge
between the specification and a machine-checkable guarantee.*

### Property 1: One-time override lifecycle

*For any* run state, One_Time_Override target `t`, and sequence of workflow-task
completions on versions `v1…vn` with reported behaviors, the override stays Pending
exactly until the first `vi = t`; at that completion the run's behavior and version
equal the reported ones; before it, effective behavior is PINNED and effective
deployment is `t`; replaying the same events yields the same state.

**Validates: Requirements 2.1, 2.3, 2.4, 2.5**

### Property 2: Override inheritance table

*For any* parent state with each override form, and any child or successor task
queue with membership `m`, inheritance follows the table in § Per-run state: child
inheritance of `Pinned` and `OneTime` iff same queue or `m`; CaN, retry and cron
inherit `Pinned` only; an explicit child override replaces every inherited field.

**Validates: Requirements 2.7, 2.8, 3.3, 5.3, 5.5**

### Property 3: Override admission

*For any* `VersioningOverride` message (oneof form, behavior value, version presence,
deprecated fields), after any implied version is filled, the structural answer
equals the reference model of
`ValidateVersioningOverrideStructure` (`worker_versioning.go:751-805 @ v1.32.0`): the
same accept/refuse decision, the same text, and a stored form whose Override_Target
matches `GetOverrideTargetDeploymentVersion`.

**Validates: Requirements 1.1, 1.3, 3.1, 3.2, 5.1**

### Property 4: Partial mask refusal

*For any* valid mask over `WorkflowExecutionOptions` paths that reaches the
merge, the options update is refused
with the partial-update text iff some path has prefix `versioning_override.` and is
not one of the deprecated pair, and the deprecated pair rule is not violated; when
both faults apply, the pair rule's text is the answer.

**Validates: Requirements 4.1, 4.2, 4.3, 4.4**

### Property 5: Reactivation once per drained period

*For any* interleaving of status changes and concurrent writes targeting one version,
the number of moves to `DRAINING` equals the number of distinct periods in which the
version was `INACTIVE` or `DRAINED` and an eligible reactivation reached the
registry and succeeded. No write targeting a `CURRENT`, `RAMPING`, `DRAINING`
or deleted version moves it.

**Validates: Requirements 6.2, 6.3, 6.4**

### Property 6: Notification revision order

*For any* lineage (last-notified and declined targets with revisions), effective
version, behavior, override presence and incoming target with revision `r ∈ {-1} ∪ ℕ`,
the next lineage and the started flag equal the reference model of
`workflow_task_state_machine.go:491-541, 883-887 @ v1.32.0`. In particular an incoming
`-1` never changes the lineage unless an override is set, which clears it.

**Validates: Requirements 7.1, 7.3, 7.4**

### Property 7: Child override outcome

*For any* child start command with or without an override and any membership answer,
the outcome is exactly one of: a failed workflow task (malformed), a started child
carrying the override, a `StartChildWorkflowExecutionFailed` with the
invalid-override cause (target missing), or the inheritance outcome (no override).

**Validates: Requirements 5.1, 5.2, 5.3, 5.4**

### Property 8: Registry answers without per-version processes

*For any* sequence of create, delete and recreate operations on deployments and
versions, a listing returns each deployment name at most once, and deleting any
version recorded in a deployment removes it from that deployment's describe.

**Validates: Requirements 10.1, 10.2, 10.3**

### Property 9: Poll deployment options

*For any* deployment options that reach the options check, workflow,
activity and Nexus polls and workflow task completion SHALL report the
same first error in the table below. Only VERSIONED options require a
complete, valid pair.

**Validates: Requirements 8.1, 8.2, 19.5**

### Property 10: Current and ramping version across deployments

*For any* queue name and type and set of deliveries, the chosen current
SHALL be the serving build with the latest current change. The chosen
ramp SHALL be the serving ramp build with the latest percentage change.
For either choice without a serving build, the latest change for that
choice with no build supplies the answer. Renaming deployments changes
neither choice unless the relevant timestamps tie.

**Validates: Requirements 14.1, 14.2, 14.3**

### Property 11: Compute status

*For any* sequence of operations on one version: stores of compute configurations
(groups with or without a `nexus_endpoint`, with a `no-sync` or `rate-based` scaler,
in any key order), removals, validate requests with no changes, endpoint registrations
and deletions, sweeps, failed result writes and clock advances, the reported
`compute_status` equals a reference model. The model holds the last recorded check:
unset until the first, replaced by each check of a configuration with at least one
group when that check is due, and unchanged by a removal or a failed write.
A recorded removal makes even an identical restore due. If the removal
write fails and no hint or sweep sees the empty configuration, an identical
restore keeps the previous deadline. Each check's error message names the
first group in key order whose endpoint is
unregistered, whose provider names no endpoint, or whose scaler is `rate-based`, and
is empty when there is none.

**Validates: Requirements 11.1, 11.2, 11.3, 11.4, 11.5, 11.6, 11.7, 11.8, 11.9**

### Property 12: Task queue delivery

*For any* sequence of registrations, current and ramp changes, drainage,
deletion, eviction and reads of documents without queue records, each
queue name and type SHALL return the targets, split and revisions of a model
that copies deliveries only to the recipients in the table, checks live
membership and forgets a delivery with its last member.

**Validates: Requirements 16.1, 16.2, 16.3, 16.4, 16.5, 16.6, 16.7**

### Property 13: Public conflict tokens

*For any* setter, number of queue registrations and valid ramp percentage,
the public token SHALL survive registration, metadata changes, duplicate
creation and exact retries. A target, percentage or modifier change SHALL
replace it and a different request carrying the prior token SHALL fail
without writing. The runtime test interleaves these operations and compares
the token and stored record after each attempt.

**Validates: Requirements 17.1, 17.2, 17.3, 17.4**

### Property 14: Completing a replacement transition

*For any* named version and routing revision, after replacing a transition
between that version and unversioned workers in either direction, the
kernel SHALL reject a repeat of the new target without mutation, keep
the new target through a completion on the displaced
target and release waiting activities exactly once on the matching completion.

**Validates: Requirements 18.4, 18.6, 18.11**

### Property 15: Completion deployment fields

*For any* options mode, name, build and optional complete legacy pair, an
accepted completion SHALL choose its name independently of its version and
record UNSPECIFIED for explicit non-versioned options with a legacy pair.
**Validates: Requirements 19.5, 19.6, 19.7**

### Property 16: Activity assignments survive a reset

*For any* workflow build assignment and two activities scheduled with
opposite build flags, replay and reset SHALL preserve which activity
follows the workflow's current assignment or opted-in stamp. Only an
activity that selected an assigned build at schedule time reports the
workflow assignment in Describe.

**Validates: Requirements 19.3, 20.1, 20.5, 20.12**

### Property 17: Legacy build selection survives replay

*For any* assignment, original inherited ID, worker stamp, effective
behavior and command flag, live and rebuilt runs SHALL agree on the
inherited ID, assignment, most recent stamp and workflow task directive
for each continue-as-new, retry and cron start, including timeouts.

**Validates: Requirements 20.9, 20.10, 20.11**

### Property 18: Waiting tasks follow the routing

*For any* set of waiting workflow tasks and activities, and any sequence of
changes of the current or ramping version, each version's workers SHALL receive
exactly the tasks that the last change routes to that version, and no task SHALL
be lost or delivered twice.

**Validates: Requirements 16.18, 16.19, 16.20, 16.21**

## Worker information on start, completion and Describe

Describe reads the run's build assignment and inheritance independently of
the deployment and the worker stamp. For example, a deployment worker on
orders.a need not have a legacy build assignment. The engine takes these
values before filtering legacy-only versioning information
(`service/history/api/describeworkflow/api.go:136-141` and
`service/history/workflow/mutable_state_impl.go:3176-3181 @ v1.32.0`).

The inherited ID records the assignment at start independently of later
assignments. A worker stamp or BuildIds entry alone leaves the public
execution versioning information absent. For example, a successor that
inherits b reports b as assigned and inherited without reporting a
deployment.

Visibility uses the deployment name from the override target, then the
reported deployment version, then the run's worker deployment name.
For example, an unversioned completion naming orders sets
`TemporalWorkerDeployment` to orders without adding a version or behavior
(`service/history/workflow/mutable_state_impl.go:4061-4066,9665-9702` and
`service/history/workflow/workflow_task_state_machine.go:1323-1326,1358-1368 @ v1.32.0`).

Pending activities keep the last deployment and the build assignment apart
from the queue used for delivery. At schedule time a request to use an
assigned workflow build selects the workflow arm. A legacy versioned poll
can supply an independent build only for other activities. A deployment
poll supplies a version and no legacy stamp. A start with neither preserves
both values. An eager activity gets the workflow assignment and no deployment
(`service/history/api/recordactivitytaskstarted/api.go:187-193,260-264`,
`common/worker_versioning/worker_versioning.go:183-217,546-561,1185-1190`,
`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:591-611`
and `service/history/workflow/mutable_state_impl.go:4262-4272,4379-4382,4455-4472 @ v1.32.0`).
The activity keeps these observations in the same fenced write as its
start, including when a retry policy delays the start event. The response
uses the structured and dotted versions
and only the selected build arm. The two older message fields stay absent
(`service/history/workflow/activity.go:100-112 @ v1.32.0`).

The start translator discards eager deployment options. A workflow override
still controls the workflow's route. The eager first task bypasses Matching
and has no poller deployment or stamp and a routing revision of -1
(`service/history/api/startworkflow/api.go:133-159,254-274,814-865` and
`service/history/api/create_workflow_util.go:90-118 @ v1.32.0`).

Polls and workflow task completions check the same versioning fields.
The poll keeps the legacy flag and build length even if its route comes
from deployment options. For example, valid options cannot hide an
oversized capability build. Tokeira keeps the default of allowing worker
versioning on workflow APIs. It has no switch to disable it
(`service/frontend/workflow_handler.go:6600-6604` and
`common/dynamicconfig/constants.go:1164-1168 @ v1.32.0`).

After authorization and the poll deadline check, workflow polls check
identity and versioning before the queue. Activity and Nexus polls check
the queue first. Queue and identity lengths are limited to 1,000 bytes.
The poll queue cannot start with `/_sys/`. A sticky normal name may name
a partition and has the same 1,000-byte limit. Nexus accepts authorized
heartbeats between identity and versioning checks. A failed poll cannot
claim work. Completions check identity and versioning before command processing
(`service/frontend/workflow_handler.go:1071-1105,1218-1235,1341-1369,6287-6335`,
`common/tqid/task_queue_validator.go:87-120,136-148` and
`service/frontend/errors.go:32 @ v1.32.0`).

VERSIONED options share the workflow ID budget equally after reserving
the version workflow prefix and delimiter. Each identifier can occupy 480
UTF-8 bytes. The first matching row gives `INVALID_ARGUMENT`
(`service/frontend/workflow_handler.go:1218-1235,6600-6635`,
`service/frontend/errors.go:54-57`, `common/dynamicconfig/constants.go:494-506`
and `common/worker_versioning/worker_versioning.go:52-61,589-639 @ v1.32.0`).

| Condition | Message |
|---|---|
| Missing either field | Deployment name and build id must be set together. |
| Long name | size of WorkerDeploymentName larger than the maximum allowed |
| Dot in name | worker deployment name cannot contain '.' |
| Colon in name | worker deployment name cannot contain ':' |
| Reserved name prefix | `WorkerDeploymentName cannot start with '__'` |
| Long build | size of BuildID larger than the maximum allowed |
| Reserved build prefix | `BuildID cannot start with '__'` |

A sticky worker queue without a normal name gives `NormalName must be set on
sticky queue when UseVersioning is true or DeploymentOptions are set.` if
the capabilities or stamp enable versioning or options are present.
An empty build with `use_versioning` gives `WorkerVersionStamp must be present if
UseVersioning is true.` A capability or stamp build over 255 bytes gives `Build ID
exceeds configured limit.workerBuildIdSize, use a shorter build ID.` These
checks run in this order before the table and return `INVALID_ARGUMENT`
(`service/frontend/workflow_handler.go:6600-6618`,
`service/frontend/errors.go:54-57` and
`common/dynamicconfig/constants.go:500-506,1164-1168 @ v1.32.0`).

The completion event takes a nonempty options name in every mode and falls
back to the legacy series. VERSIONED options supply the version. Otherwise
only a complete legacy pair supplies it. Explicit non-versioned options
clear the behavior when a legacy deployment permits the completion, even
if its series is empty. For example, a legacy pair alone preserves PINNED,
while adding empty options produces UNSPECIFIED. The run takes the event's
name even when the behavior clears its deployment version
(`service/history/api/respondworkflowtaskcompleted/api.go:221-229`,
`common/worker_versioning/worker_versioning.go:234-259`,
`service/history/workflow/workflow_task_state_machine.go:812-839,1323-1338,1356-1380` and
`service/history/historybuilder/event_factory.go:166-180 @ v1.32.0`).

## Worker versions in history

History keeps each task's build information. For example, a workflow
assigned build a schedules two activities. One follows the workflow and
the other starts independently on build b. Replaying the events restores
the workflow choice on the first and the independent build b on the second.
The queue and deployment used for dispatch remain separate.

| Public history field | Source | Missing value |
|---|---|---|
| WorkflowExecutionStarted.source_version_stamp (29) | Opted-in stamp selected at start | absent |
| WorkflowExecutionStarted.inherited_build_id (32) | Selected build, independent of a stamp | empty |
| WorkflowExecutionContinuedAsNew.inherit_build_id (15) | Command field 15 even if nothing qualifies | false |
| StartChildWorkflowExecutionInitiated.inherit_build_id (19) | Command field 17 even with an override | false |
| ActivityTaskScheduled.use_workflow_build_id (13) | Each command's flag, even without an assignment | false |
| ActivityTaskStarted.worker_version (6) | Immediate start stamp or the stamp selected when a transient start becomes durable | absent |
| WorkflowTaskStarted.worker_version (6) | Poll or response responsible for the start | absent |
| Both starts' build_id_redirect_counter (7) | Legacy workflow redirect count for an assigned workflow or a dependent activity | zero |
| WorkflowTaskCompleted.worker_version (5) | Completion request, independently of binary checksum and deployment | absent |

These are observations of accepted requests. Reading a history page adds
no validation (`proto/upstream/temporal/api/history/v1/message.proto:88,121,285,334-355,461-490,780`
and `service/history/historybuilder/event_factory.go:76-79,136-149,166-179,234-251,264-275,500,875 @ v1.32.0`).

A bare build queue identifies a legacy versioned poller. An opted-out
poller's nonempty build travels separately from routing, including through
a reserved poll or a forwarded start. A named versioned deployment has
no poll stamp. Matching clears the build for version-set polls and for
legacy versioned polls on a sticky queue. For example, a versioned
build b on a sticky queue leaves the stamp absent. A worker reporting
b with versioning off still records b and false. Tokeira keeps the
dispatch coordinates and omits the versioned stamp only on the sticky
poll. A fallback to the normal queue uses that poll's stamp
(`service/matching/task_queue_partition_manager.go:762-798`,
`service/matching/matching_engine.go:775-783,1002-1010`,
`service/history/api/recordactivitytaskstarted/api.go:260-265`,
`service/history/api/recordworkflowtaskstarted/api.go:163-173` and
`common/worker_versioning/worker_versioning.go:546-561 @ v1.32.0`).
The default disables version-set and redirect rule writes. Initial
assignment leaves both counters at zero. An independent activity also
has a zero counter. A deployment revision never counts as a redirect
(`common/dynamicconfig/constants.go:1159-1173`,
`service/frontend/workflow_handler.go:5529-5531,5604-5606` and
`service/history/workflow/mutable_state_impl.go:3645-3679,4363-4377 @ v1.32.0`).

An immediate eager activity start has a stamp even for an empty workflow
build. A fabricated by-ID start has no poll stamp. A retry policy delays
the start until resolution, including when the service fabricates and
completes the start in one transition. A completion or terminal failure
supplies its own stamp, including an empty one. Otherwise a known versioned
build supplies the stamp. For example, if a previous attempt ran on
independently assigned build b, a by-ID completion before the next poll
records b and true. Cancellation and timeout use the same fallback
(`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:591-611`,
`service/history/api/respondactivitytaskcompleted/api.go:90-111` and
`service/history/workflow/mutable_state_impl.go:4312-4343,4387-4419,4495,4544,4598,4809 @ v1.32.0`).

**Legacy workflow builds.** A public root start supplies a build only
with a deployment (`crates/tokeira-edge/src/translate/to_internal.rs`,
`start_versioning`). That pair is not a legacy assignment. For example,
a pin to deployment d and build b cannot create a sticky poll on bare
build b or an activity following a legacy workflow build.

The two command flags record the request. The start records the result.
For example, a same-queue continue-as-new with the flag set and a first
completion reporting b with versioning enabled records true on the close,
a source stamp for b on the start and an empty inherited ID
(`proto/upstream/temporal/api/command/v1/message.proto:184,221`,
`proto/upstream/temporal/api/history/v1/message.proto:88,121,285,780` and
`service/history/historybuilder/event_factory.go:76-79,500,875 @ v1.32.0`).

An unassigned workflow cannot request inheritance across queues. After
queue defaulting and child override validation, before payload limits,
a different nonempty queue with the flag set fails the workflow task.
Continue-as-new uses `BadContinueAsNewAttributes` and
`ContinueAsNew with UseCompatibleVersion cannot run on different task queue.`
A child uses `BadStartChildExecutionAttributes` and
`StartChildWorkflowExecution with UseCompatibleVersion cannot run on different task queue.`
(`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1081-1087,1203-1214 @ v1.32.0`).

| Start | Legacy selection |
|---|---|
| Client start | No source stamp or inherited build |
| Continue-as-new | With the flag and unspecified effective behavior, take the assignment after completion or the latest opted-in stamp if unassigned. Otherwise take neither (`service/history/workflow/mutable_state_impl.go:2763-2790 @ v1.32.0`). |
| Child | Use the same rule at transfer. An explicit override suppresses both values (`service/history/transfer_queue_active_task_executor.go:949-979,1740-1744 @ v1.32.0`). |
| Retry and cron | Copy the ID from the predecessor's start. Only retry also takes the latest opted-in stamp when the assignment is empty and effective behavior unspecified (`service/history/workflow/retry.go:274-301 @ v1.32.0`). |
| Reset | Apply the copied prefix. A later assignment on the base cannot affect the fork (`service/history/workflow/mutable_state_rebuilder.go:156-173 @ v1.32.0`). |

The successor uses the committed close and the prepared start event.
For example, a command and a timeout both use the original inherited ID
even after reassignment
(`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1446-1477,1502-1537`
and `service/history/timer_queue_active_task_executor.go:728-761 @ v1.32.0`).
The child uses the parent state that wins the fenced write of its seed.
The seed freezes the stamp or a build with an empty deployment name.
The start request carries a bare build separately from a deployment pair
and the source stamp in the inherited worker information. The kernel
moves the stamp into its own start field.

Live start and replay apply that event identically. Assigning b clears
sticky affinity on a change and records `assigned:b` and `versioned:b`
for unspecified behavior. A source stamp alone records `versioned:b`.
Describe reads that stamp until the next completed workflow task replaces
it. An accepted versioned poll assigns its build
(`service/history/workflow/mutable_state_impl.go:2929-2944,3176-3202,3742-3751,3858-3900`
and `service/history/workflow/workflow_task_state_machine.go:224-243,1323-1326 @ v1.32.0`).

Deployment behavior takes precedence. Otherwise workflow tasks and queries
use an opted-in stamp when unassigned. The first task without an inherited
ID and its retries then follow assignment rules. Other tasks use the
assignment if present. For example, if the first attempt fails on b, the
retry and its buffered query go to b when the run inherited b. If only
the poll assigned b, the retry goes back to assignment rules
(`service/history/api/queryworkflow/api.go:154-178,190-198 @ v1.32.0`).
A build directive bypasses deployment routing and keeps dispatch revision
zero. An opt-out without versioned deployment options fails the prior
version check, after the attempt and wrong-build checks. For example, b
can retry a refused reply on the same task token with versioning enabled
(`common/worker_versioning/worker_versioning.go:174-179,268-297`,
`service/history/worker_versioning_util.go:200-211`,
`service/history/api/queryworkflow/api.go:338-348`,
`service/matching/task_queue_partition_manager.go:2214-2229,2278-2305,2325-2349`
and `service/history/api/respondworkflowtaskcompleted/api.go:231-243,263-272 @ v1.32.0`).

A speculative task follows the same start rule as any workflow task.
Once a workflow task has completed, a start on a build other than the
assignment is refused, as described below, so it never moves the
assignment. For example, a worker completes an unassigned run with an
opted-in stamp for b, and a poll on b then picks up the speculative task
for a new update. The start is refused, and the run keeps no assignment
and no new history
(`service/history/workflow/mutable_state_impl.go:3658-3669 @ v1.32.0`).
An update creates a speculative task whenever no workflow task is
pending, and unlike a signal it does not wait for the first task's
backoff. So during a start delay, a cron wait or a retry backoff, an
update's speculative task can start before any completion
(`service/history/api/updateworkflow/api.go:180-199` and
`service/history/api/signalworkflow/api.go:74-75 @ v1.32.0`). For
example, a retry successor whose source stamp opts in to b sends that
task to b (`common/worker_versioning/worker_versioning.go:286-288 @ v1.32.0`),
and the versioned start assigns b even though the speculative task leaves
no events. Temporal applies that start in memory and skips the write when
the completion adds no event or normal task
(`service/history/workflow/workflow_task_state_machine.go:224-243,590-622,742-779`,
`service/history/api/recordworkflowtaskstarted/api.go:180-182` and
`service/history/api/respondworkflowtaskcompleted/api.go:665-670 @ v1.32.0`).
Tokeira commits the assignment with the pending task, so the execution
owner can recover the accepted poll under the same fence after a
restart. A reset recovers only assignments recorded in its history
prefix, so it does not see this one.

Activity dispatch follows the schedule's choice on each attempt. A
compatible activity uses the current workflow assignment or, without an
assignment, the latest worker stamp if it opts in and names a build.
For example, on a workflow with only an opted-in stamp for b, a compatible
activity uses b at revision zero even when its queue has a current
deployment version. An independent activity uses that current version.
Without a deployment target or assignment rules the independent activity
goes to unversioned workers. Deployment behavior takes precedence.
Each offer of a new attempt resolves its build from the run, and each
retry takes a fresh directive when its timer fires
(`service/history/workflow/mutable_state_impl.go:4262-4272`,
`service/history/worker_versioning_util.go:213-236`,
`service/history/transfer_queue_active_task_executor.go:276`,
`service/history/timer_queue_active_task_executor.go:591-610` and
`service/matching/task_queue_partition_manager.go:2139,2214-2241,2278-2305,2338-2349 @ v1.32.0`).

An activity scheduled without a workflow assignment keeps where its
pending attempt was offered, a build or unversioned workers, and
redelivery applies redirect rules from there. For example, if the
opted-in stamp moves from b to c after publication, a restart or any
other broker rebuild, such as a queue-home move, offers the pending
attempt on b and the next retry on c. An attempt offered while the run
had no build stays on unversioned workers. Temporal does not reschedule
such a task when the stamp moves, and it rebuilds a spooled task's
directive from its backlog queue: the build's queue gives that build, and
the unversioned queue gives no directive. Redirect rule writes are
disabled by default
(`service/history/worker_versioning_util.go:227-236`,
`service/matching/task_queue_partition_manager.go:889-950,952-973,2290-2305,2338-2349`,
`common/dynamicconfig/constants.go:1169-1173` and
`service/frontend/workflow_handler.go:5604-5606 @ v1.32.0`).

An activity that follows the workflow's assignment never sees it move.
Once any workflow task has completed, Temporal refuses a workflow task
start whose build differs from the assignment unless matching supplies
redirect info, which only a redirect rule produces. The answer is
`ObsoleteDispatchBuildId`, "dispatch build ID is not the workflow's
current build ID", a `FAILED_PRECONDITION` that matching drops before it
reaches the worker, and the poll goes on
(`service/history/workflow/mutable_state_impl.go:3658-3669,9077-9079`,
`common/serviceerror/obsolete_dispatch_build_id.go:34-44`,
`service/matching/task_queue_partition_manager.go:581-587,921-929` and
`service/matching/matching_engine.go:809-819 @ v1.32.0`). Tokeira
refuses redirect rules, so the kernel refuses every such start with that
error, and the poll path drops the offer and keeps polling. A start before
any completion still assigns the run, and the run has no activities then
(`service/history/workflow/workflow_task_state_machine.go:224-241 @ v1.32.0`).
The refusal also covers a run without an assignment whose completion
recorded an opted-in stamp. Temporal sends that run's next workflow task
to the stamp's build and refuses its start there, so such a run goes on
only through its sticky queue, whose starts carry no build
(`common/worker_versioning/worker_versioning.go:286-288` and
`service/history/workflow/workflow_task_state_machine.go:651-657 @ v1.32.0`).
Temporal's first check refuses an unversioned start on an assigned run
after a completion. Tokeira never meets it: that run's normal tasks go
only to its build, whose polls carry that build's stamp, a sticky start
returns before the check, and an inline start uses the stamp of a
completion that already matched the task's build
(`service/history/workflow/mutable_state_impl.go:3652-3656`,
`common/worker_versioning/worker_versioning.go:286-292` and
`service/history/api/respondworkflowtaskcompleted/api.go:231-243,580-635 @ v1.32.0`).

A start away from an earlier assignment before the first completion
counts one redirect on its Started event. Before the first completion an
assigned run's retry goes to unversioned workers, unless the run
inherited its build, so an unversioned start of a retry whose first
attempt assigned the run records 1. A transient retry that starts on a
build other than the failed attempt's, including on an unversioned worker
after a versioned one, becomes a normal task: a Scheduled event keeps its
attempt count and schedule time, and the task starts as attempt 1. A
Started event written later, at completion, keeps the start's count.
Tokeira keeps no run-level counter, so a start on the assignment records
zero. Only a versioned start away from the assignment before any
completion would make it nonzero, and Tokeira offers no such task to
another build
(`common/worker_versioning/worker_versioning.go:286-292`,
`service/history/workflow/mutable_state_impl.go:3671-3679` and
`service/history/workflow/workflow_task_state_machine.go:113-118,204-243,644-685,1081-1085 @ v1.32.0`).
Tokeira deliberately departs from v1.32.0 on which Scheduled event a
conversion's start names. Tokeira's Started event, poll response and
completion name the Scheduled event the conversion wrote. v1.32.0
captures the ID before converting and builds the started task from that
captured ID, so all three keep the retry's provisional ID
(`service/history/workflow/workflow_task_state_machine.go:203-222,477,563,610-622,677-680`
and `service/history/api/recordworkflowtaskstarted/api.go:417 @ v1.32.0`).
The two IDs differ only when events arrived while the retry waited. In
that case v1.32.0 cannot rebuild its own history: the rebuild looks the
task up by the Started event's ID and fails with "unable to find workflow
task"
(`service/history/workflow/mutable_state_rebuilder.go:233-247` and
`service/history/workflow/workflow_task_state_machine.go:184-188,1217-1224 @ v1.32.0`).
Copying the ID would break Tokeira's replay and resets the same way.

Matching drops a refused task once
(`service/matching/matching_engine.go:809-819 @ v1.32.0`). A refusal
commits nothing in Tokeira, so the dispatch row stays as it was and each
discovery pass, about once a second, would offer the task to the same
queue again. The queue home's broker therefore remembers the refused task
incarnation with its queue, in memory only, and discovery skips it there.
The refusal cannot change while the incarnation lasts, since only a
completion or a start moves the build and either ends it. A commit that
publishes the task again still offers it. The memory keeps the 1024
latest refusals, and a restart forgets it; each forgotten entry costs one
more refused start. A forwarded start returns the refusal to the poller's
node, which owns the offer. A refused task never extends a poll: each
wait after one stops at the caller's deadline, or without one at the end
of the poll's first wait. v1.32.0's frontend requires a deadline, and
matching stops a poll when its context ends
(`service/frontend/workflow_handler.go:1071-1077`,
`common/util.go:663-677` and
`service/matching/matching_engine.go:691-696 @ v1.32.0`).

The run records where an attempt was offered only in the transition that
moves the build the attempt resolves to. While such attempts exist, only
a workflow task completion on a run without an assignment moves it,
because it records whatever stamp the worker reports
(`service/history/api/respondworkflowtaskcompleted/api.go:231-243 @ v1.32.0`).
The transition notes the pending attempts of activities scheduled without
a workflow assignment that are due by its time, before it changes
anything. If it moves the opted-in stamp they resolve to, each such
attempt whose run, activity, schedule, attempt and stamp it left
unchanged keeps the build it resolved to before, or unversioned workers
if the run had no build. An attempt still in backoff records nothing and
resolves afresh when it becomes due. The broker identifies an offer by
those same five values. The record leaves them unchanged, so live
publication, rediscovery and a rebuilt broker all name the same offer. A
start consumes the record. A control change that advances the stamp
withdraws it, so the replacement resolves its build afresh. Offers are
not rebuilt from history. A reset run starts without any, and its
attempts resolve from the new run.

The transition's time is the time the request was received, and
optimistic-concurrency retries reuse it. Two timing windows follow from
that, and both are orders Temporal can also produce, since its retry
timer task and the completion take the run's lock in either order
(`service/history/timer_queue_active_task_executor.go:591-610 @ v1.32.0`):

- An attempt due by that time but not yet published is recorded with
  the earlier build, and then published there. Temporal gives the same
  result when its timer task runs first.
- An attempt that falls due after that time but before the commit is
  published live on the earlier build from the run as read before the
  move, and is not recorded. A restart or other broker rebuild before it
  starts offers it on the new build, and its history then reads as
  Temporal's does when the completion runs first.

The guarantee is therefore exact for attempts due by the time the moving
request was received and best effort for the rest. Taking the time inside
the lane would only narrow the second window, since publication races the
commit anyway, and would change every event time the completion writes.

Neither delivery nor recovery writes anything for an offer. In an
unversioned run a retry costs the commit that schedules it, as before.
When the retry becomes due, the execution owner reads the run and the
workflow rules and publishes it without a write.
A run with legacy versioning pays the same. A recorded offer adds a few
bytes to the state write of the transition that moves the build, which
the run commits anyway. It stays in the run's section 17 until the attempt
starts or is replaced. An attempt recorded on build b that starts there
records b as the activity's own build, which stays in section 17 until the
activity closes. A run that moves from no build to a build records
unversioned workers this way, and it has an opted-in stamp from then on.
A workflow rule that pauses a due attempt still commits the pause.
Temporal likewise writes nothing for the retry of an activity that
follows the workflow's build or of an unversioned one
(`service/history/timer_queue_active_task_executor.go:603,627-631` and
`service/history/worker_versioning_util.go:31-34,235-236 @ v1.32.0`).

An unversioned workflow whose activity a Worker Deployment version
starts gets a section 17 in the commit that records that start, because
the activity's entry there notes the deployment. That commit writes
the run's state anyway, so the record costs a few bytes and no extra
write. It keeps a later transient start's stamp and Describe right if
section 14 is lost. Release 0.9.1 skips section 17 and would drop it on a
rewrite. It never writes such a run, because a run gets the section only on
a shard that has moved to this release, and such a shard never goes back.

A pending workflow task needs no such record. Its build follows the
assignment, inherited build and most recent stamp, which change only when
a workflow task starts, completes or is replaced.

The positional activity build field preserves the choice even if storage
discards section 14. Without a deployment, an absent build means the
activity is independent. A present empty ID means follow the workflow.
An empty ID cannot select a legacy worker, so this leaves nonempty build
overrides intact. For example, an activity scheduled before the workflow
has any build can retry on a later assignment without reconstructing
the choice from Describe.

For an activity following a legacy workflow build, Tokeira uses the
accepted start receipt to identify the build. A retry retires that
receipt so it cannot authorize a duplicate start. If a by-ID completion
fabricates the next start before a poll, there is no receipt and the
stamp is absent. Temporal keeps the last used build separately in
`UseWorkflowBuildIdInfo` (`service/history/workflow/mutable_state_impl.go:4319-4325,4460-4467 @ v1.32.0`).
Tokeira leaves the stamp absent because the current assignment can name
a different build from the last worker.

Inline workflow starts and starts materialized on completion or worker
failure omit a versioned stamp without an assigned build. The synthesized
poll suffix carries only a versioned build. A timeout, forced conversion
or reset provides no stamp
(`service/history/api/respondworkflowtaskcompleted/api.go:582-596,744-757,1131-1138`,
`service/history/api/respondworkflowtaskfailed/api.go:103-118`,
`service/history/ndc/workflow_resetter.go:601-613` and
`service/history/workflow/workflow_task_state_machine.go:789-805,914-924,987-998,1254-1277,1560-1570 @ v1.32.0`).

Replay uses the workflow assignment at schedule time. A versioned
workflow task start establishes an assignment. A completion stamp alone
does not. A nonempty versioned activity stamp records an independent
build only when the activity has no workflow assignment
(`service/history/workflow/workflow_task_state_machine.go:224-241`,
`service/history/workflow/mutable_state_rebuilder.go:311-330` and
`service/history/workflow/mutable_state_impl.go:4262-4272,4451-4472 @ v1.32.0`).

## Data models

The last column is about release 0.9.1, whose nodes serve beside this
release while a store in use is upgraded (`.kiro/specs/online-upgrades/`).
They read runs that this release wrote and never write one back, because
such a run's shard has moved and never goes back. So nothing that they skip
in a run is lost. Deployment and controller records belong to no shard, and
nodes of both releases write them.

| Stored data | Change | How existing blobs read | How release 0.9.1 reads new blobs |
|-------------|--------|-------------------------|--------------------------------------|
| Unversioned transition | Empty workflow-state section 12 | The positional version determines whether a transition exists | Skips section 12 and sees no transition |
| Deployment conflict token | Optional generation in DSQL suffix version 2 or snapshot section 7 | Use the record generation | Ignores the extension and drops it when it writes the record. So this release writes none until the upgrade is finished. |
| Task queue routing | Versioned map by name and type after the deployment record or in a snapshot extension | Start from the deployment fields and membership | As for the conflict token |
| Kernel `VersioningOverride` | variants `OneTime`, `PinnedUnrecognised` appended | No old blob holds them. | Reads a run with a substitute that routes in the same way: a pin to the one-time target, or for an unrecognised pin a pin to the version that the run is on. Section 20 holds the exact override, and section 23 that of an options event that waits in the buffer. |
| `PendingWorkflowTask.target_deployment_version` | an empty deployment name records the legacy build that received the attempt, independently of the run's assignment | an older task with `None` compares against the empty build ID | the same optional version field decodes unchanged |
| `run_intent.payload` | Only successor recipes use version 2 for the start notification setting and inherited revisions. Parent close, child result, child release and close batches keep their version 1 bytes. | The frozen v0.9.1 reader supplies enabled notifications and zero lineage revisions for a version 1 successor. | Accepts version 1 and refuses version 2. It never meets one, because only the owner of the run's shard reads the run's intents. |
| Embedded snapshot | Version 9 covers inherited builds, activity builds, buffered stamped activity starts, routing revisions and Nexus attempt data in live and retained runs, events in history or the audit with something that version 8 has no place for, and successor recipes. | Version 8 uses three-field events for history and the transition audit. Successors have enabled notifications and zero revisions. | A reader limited to version 8 rejects version 9 with `VersionMismatch` even before a stamped activity start flushes. |
| Execution starts, continue-as-new closes and child initiations | A source stamp, a present inherited ID and either true inheritance flag stand in section 27 of the batch. | Without the section there is no stamp, an empty ID and false flags. | Reads the event without them. |
| Child seed and successor request | The existing worker stamp carries the selected source. A bare build uses the seed's empty deployment name or the request's build without a deployment. | Absent values give no legacy inheritance. | Reads a child seed and its initiation. It would take a bare build for a deployment without a name, so the sender keeps such a start back until the child's shard has moved. It rejects a version 2 successor request. |
| Activity schedules and task starts | A true build flag, a worker stamp and a nonzero redirect counter stand in section 27 of the batch. The Go SDK defaults make this common even without versioning. | Without the section they are false, absent and zero. | Reads the event without them. |
| Buffered activity start | The state holds the start without its stamp, and section 25 the stamp and the counter, until it flushes. | Unstamped starts retain their bytes. | Reads the start without the stamp. |
| Inherited build | Section 17 and snapshot version 9 store the original build beside the positional run state. | Hot state without section 17 and snapshots through version 8 have no inherited build. | Reads the run and skips section 17. A reader limited to snapshot version 8 rejects version 9. |
| Own builds of a run without a deployment | Section 24 holds the run's legacy build, and the own build of each activity that is routed to another one. The positional state then has no build for the run, and for each such activity the build that it is routed to. | Without section 24 the positional builds are the own ones. | Derives the same work rows from the positional builds as this release, and skips section 24. |
| Pending activity builds | Section 17 and snapshot version 9 keep the workflow or independent assignment, whether a deployment has started the activity and where a pending offer stays after the run's build moved, a build or an explicit unversioned marker, in activity ID order. Each entry names its schedule event. A run with none of these has no entries. Section 17 is absent if the run has no inherited build either. Both stores refuse an offer on a started, independent or workflow-arm attempt before a commit as well as on read. | An absent entry means no assignment, deployment start or recorded offer. | Reads the run and skips section 17. A reader limited to snapshot version 8 rejects version 9. |
| Pending activity deployments | Section 14 supplies deployment identities for Describe, with an entry only for an activity a deployment worker started. | Missing observations omit the deployment version and dotted string. The assignment and history stamp survive. | Skips section 14. |
| Notification revisions | Section 13 holds the last notification, decline and pending start revisions. | A missing section means zero for each revision. Sections 10 and 11 hold update callbacks and Nexus attempts respectively. | Skips section 13. |
| Workflow task build | Section 15 holds the legacy build the current workflow task last started on and that start's redirect counter, written only when either is set. | No build and a zero counter. The workflow task in flight when a shard moves can have started on a build that release 0.9.1 didn't record. A retry on that build then gets its own Scheduled event, a retry that moves from a build to unversioned workers stays transient, and a Started event written later records zero. The history still replays: a retry that stays transient writes its events at completion, as any transient retry does, and reports its running attempt count instead of 1. A missing section cannot mean "unknown", because the writer omits it whenever the build and counter are empty, as on every unversioned run. | Skips section 15. |
| Workflow task start, execution start and continue-as-new close | Section 27 of the batch carries a task start's replay revision and the lineage revisions of execution versioning information. | Without the section they are zero. A recorded notification at zero survives replay even after a different decline at zero. | Reads the event without the revisions. |
| `StartChildWorkflowExecutionInitiatedV2` | Optional `versioning_override` in section 27 of the batch | Without the section there is no override. | Reads the event without the override. The sender keeps such a start back until the child's shard has moved. |
| `StartChildWorkflow` command | Optional override or validation error | Only the event is stored. | As for the event |
| `WorkerComputeControllerRecord` | `provider_check` written after the record; `format_version` `2` | version `1`: no result, so the check is due at once | Ignores the trailing result and drops it when it writes the record. The next sweep repeats the check. |

Of worker versioning, a batch has section 27 for a true build inheritance or
activity build flag, a present inherited build, a source stamp, a task start
stamp, a nonzero redirect counter, a nonzero lineage or task revision, an
explicit child override or an override of a kind that release 0.9.1 doesn't
have. The section also holds what other features add to an event, such as
command metadata, an update's request or payload metadata that isn't UTF-8
(`split` in `crates/tokeira-storage/src/codec/history_details.rs`).
A batch without a section keeps the bytes and the History Size that release
0.9.1 gives it.
The writer preserves even an explicitly empty inherited ID. For example,
a start with an empty ID round-trips through the section without assigning a build
(`service/history/workflow/mutable_state_impl.go:3176-3182 @ v1.32.0`).

The section names an event by its place in the batch and holds only what
that event has. For example, one section can hold the revision of a task
start and say of another event in the batch that its Nexus operation was
cancelled.

A run keeps its inherited build separately from its current assignment.
A poll can change the assignment without changing what the start event
recorded (`service/history/workflow/mutable_state_impl.go:3176-3180` and
`service/history/workflow/workflow_task_state_machine.go:224-243 @ v1.32.0`).
Every run keeps the TKW4 envelope, which release 0.9.1 reads. An inherited
build or pending activity build data adds section 17, with the optional
inherited build and then the activity build records. Nexus attempt data adds
section 11. For example, a run that inherits b and has a stopped Nexus
delivery has both. A reader refuses either section if it is empty or doesn't
fit the run. Snapshot version 9 places the inherited build and
activity build records after each run's shared fields.

A memory snapshot uses version 9 if any run has an inherited build or
activity build data, needs section 11 or 13 or buffers an activity start
with a stamp. A deleted run retained during purge selects version 9 for the
same data as a live one. An event in either history or the transition audit
with something that version 8 has no place for also selects version 9,
as does a successor recipe in an intent. Other snapshots use version 8.
Both event collections use the same layout. For example, a plain task start in a version 8 snapshot
has no annotation or revision fields. With a pending successor, the same
start has those fields in version 9. The successor embeds its notification
setting and inherited revisions without a separate version tag. Version 9
always includes the snapshot extension frame, even if empty, so a truncated
snapshot cannot silently lose a Nexus delivery stop.

Reactivation adds no stored data (§ Reactivation). The provider check result is
controller state, not run state or history, so the umbrella's rule for stored history
does not apply to it.

Storage checks all of section 14 before applying any activity observation.
Only Describe uses these observations. A transient start uses positional
build data and the accepted receipt to recover a missing terminal stamp.
Losing observations preserves history, routing and fencing. For example,
if one activity ID refers to a different schedule, storage discards the
entire section and loads the run with its inherited build. It logs the
run key, run ID and reason and increments `tokeira_storage_worker_observations_dropped_total`
once per affected load. Run identifiers stay in the warning to keep metric
cardinality bounded. Invalid extension framing still fails the load because
the reader cannot safely isolate the other sections.

**History and release 0.9.1.** Most runs that execute a workflow or activity
task on this release hold something that release 0.9.1 doesn't have. The Go SDK
reports a build on both polls and defaults `use_workflow_build_id` to true
on the workflow's own queue (`internal/internal_task_pollers.go:1150-1154,1407-1411`,
`internal/internal_event_handlers.go:780-784` and
`internal/worker_version_sets.go:365-377` in Go SDK v1.44.0).
For example, a first workflow task polled by build b with versioning off
already does. While a store in use is upgraded, a node of 0.9.1 needs the
history of a moved run when it is home to the run's task queue. So it can
read every batch, and sees the events without what it doesn't have
(`.kiro/specs/online-upgrades/design.md`). Only a backup from before the upgrade
leads back to 0.9.1.

A pending activity without its observations loses its last deployment
version and dotted string until its next deployment start. The positional
assignment distinguishes the two cases at schedule time. With a workflow
assignment the activity follows that assignment. Without one it uses
the older compatible version mechanism. A later start on b preserves the
workflow arm in the first case and records an independent build in the
second (`service/history/workflow/mutable_state_impl.go:4262-4272,4455-4472`
and `service/history/workflow/activity.go:106-112 @ v1.32.0`).

Routine inline and synthetic reset starts on a pinned run record a revision
too, when zero would notify the workflow of an unversioned target. Release
0.9.1 doesn't see it. In place of a one-time or unrecognised pinned override
it reads a pin, in history to the version that the override names, and in
state the substitute that routes in the same way.

A reader limited to version 8 cannot restore a version 9 snapshot. A controller
record keeps its provider check until a node of release 0.9.1 writes it. The
summary then reports `compute_status` unset until the next check.
