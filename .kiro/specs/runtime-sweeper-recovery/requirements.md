# Requirements Document: Sweeper and Recovery

## Workflow dispatch alignment

[Workflow-dispatch](../workflow-dispatch/requirements.md) Requirements 7–8 supersede
the workflow-only republish/read-only recovery assumptions and expired-affinity
cleanup described below. Its acquisition protocol repairs missing and stale rows
under the execution-home transaction fence, restores pending absolute sticky
deadlines even after affinity reset, and serves only after both walks and timeout
reconstruction succeed. The lease-fence prerequisite is explicit in its
[design](../workflow-dispatch/design.md); a separate epoch precheck is insufficient.
Activity and unrelated timeout recovery retain their existing contracts.

This is a planned replacement, not an implementation claim. The
[workflow-dispatch task plan](../workflow-dispatch/tasks.md) tracks its code and
verification; existing completion marks below retain their historical meaning.

## Introduction

This document captures the requirements for Feature 11 (Sweeper and Recovery) of the Tokeira runtime. The sweeper is the mechanism that reconstructs volatile delivery state from authoritative durable state after shard acquisition or runtime restart. It ensures no dispatchable work is lost when the in-memory broker, tracking states, or live-ready structures are discarded.

The feature covers four areas:

1. Post-failover reconstruction of dispatchable workflow tasks, activity tasks, and due timers from authoritative storage.
2. Reconstruction of volatile timeout tracking state (activity, workflow, Nexus) from authoritative storage.
3. Shard lease acquisition, epoch fencing on commits, and periodic lease renewal.
4. The ordered operational recovery sequence that gates command admission on sweep completion.

Additionally, this feature scopes all existing background scanners (timer, workflow timeout, activity timeout, Nexus timeout) to owned shards, replacing the current global-scan behavior.

The authoritative specifications are [010-history-as-authority](../../../docs/architecture/010-history-as-authority.md), [030-runtime-lanes](../../../docs/architecture/030-runtime-lanes.md), and [090-failover-and-recovery](../../../docs/architecture/090-failover-and-recovery.md).

Depends on: Feature 1 (Lane OCC Retry and Mailbox Coalescing), Feature 2 (Activity Pump), Feature 3 (Activity Heartbeat and Timeouts), Feature 4 (Timer Scanner), Feature 5 (Workflow Timeouts), Feature 9 (Nexus Operation Dispatch).

## Glossary

- **Sweeper**: A one-time scan executed after shard acquisition that discovers all pending dispatchable work from authoritative durable state and republishes it to the in-memory Broker and Activity_Broker.
- **Runtime**: The execution shell (`tokeira-runtime`) that orchestrates command routing, kernel invocation, storage commits, and derived-effect publication.
- **Shard_Epoch**: A monotonically increasing fencing token for shard ownership. Stale owners cannot commit transitions. Defined as `ShardEpoch(u64)` in `tokeira-types`.
- **Shard_Owner**: The runtime-local structure that tracks which shards the current node owns and their current epochs.
- **Lease_Renewer**: A periodic background task that renews the shard lease via `LeaseRepository::renew_bundle` to prevent lease expiry while the node is healthy.
- **Broker**: The in-memory workflow-task delivery subsystem (`InMemoryBroker`). Not authoritative — the Sweeper reconstructs its state from durable storage.
- **Activity_Broker**: The in-memory activity-task delivery subsystem (`InMemoryActivityBroker`). Not authoritative — the Sweeper reconstructs its state from durable storage.
- **Timer_Scanner**: Background task that scans `timer_bucket` for due timers and injects `TimerDue` commands into run actor mailboxes.
- **Workflow_Timeout_Scanner**: Background task that scans `WorkflowTimeoutTrackingState` for runs exceeding their configured execution or run timeout.
- **Activity_Timeout_Scanner**: Background task that scans `ActivityTrackingState` for activities exceeding their configured timeout thresholds.
- **Nexus_Timeout_Scanner**: Background task that scans `NexusTimeoutTrackingState` for Nexus operations exceeding their schedule-to-close timeout.
- **ActivityTrackingState**: Volatile in-memory state tracking started activities and their timeout-relevant timestamps. Must be reconstructed after restart.
- **WorkflowTimeoutTrackingState**: Volatile in-memory state tracking open runs with configured execution or run timeouts. Must be reconstructed after restart.
- **NexusTimeoutTrackingState**: Volatile in-memory state tracking pending Nexus operations with schedule-to-close timeouts. Must be reconstructed after restart.
- **Recovery_Sequence**: The ordered set of steps a runtime node follows when acquiring a shard: acquire lease, start control tasks, sweep, admit commands.
- **Sticky_Affinity**: A performance hint that routes workflow tasks back to the worker that last executed the run. Sticky claims have an expiry time.
- **QueueKey**: Composite key `(namespace_id, task_queue_name, task_kind, deployment, build_id)` used to route tasks to compatible workers.
- **CommitResult**: The outcome of a storage commit — Applied, Conflict, or Duplicate.
- **LeaseOutcome**: The outcome of a lease acquire or renew — Acquired, Renewed, or Rejected.
- **ShardId**: Routing and placement key that partitions the run space for non-overlapping assignment to runtime nodes.
- **InMemoryStore**: The development/test storage backend. Currently lacks shard-to-run assignment; this feature must address that gap.

## Requirements

---

### Requirement 1: Shard Lease Acquisition

**User Story:** As a Tokeira developer, I want the runtime to acquire shard leases with epoch fencing, so that only one runtime node owns a shard at a time and stale owners are prevented from committing.

#### Acceptance Criteria

1. WHEN a runtime node acquires a shard, THE Runtime SHALL call `LeaseRepository::try_acquire_bundle` with the shard identifier and the node's owner identity.
2. WHEN `try_acquire_bundle` returns `LeaseOutcome::Acquired` with a new epoch, THE Shard_Owner SHALL record the shard identifier and epoch as owned by the current node.
3. WHEN `try_acquire_bundle` returns `LeaseOutcome::Rejected`, THE Runtime SHALL NOT proceed with the recovery sequence for that shard.
4. THE Runtime SHALL include the current Shard_Epoch in all transition commits for runs belonging to that shard. This requires extending `RunRepository::commit_transition` to accept a `ShardEpoch` parameter alongside the existing `(run_key, transition)` arguments.
5. WHEN a commit is attempted with a Shard_Epoch that does not match the storage-side current epoch, THE storage layer SHALL reject the commit with `CommitResult::Conflict`.
6. THE `InMemoryStore` SHALL enforce epoch fencing in `commit_transition` by comparing the provided epoch against the shard's current lease epoch in `bundle_leases`.

---

### Requirement 2: Shard Lease Renewal

**User Story:** As a Tokeira developer, I want the runtime to periodically renew shard leases, so that owned shards are not lost due to lease expiry while the node is healthy.

#### Acceptance Criteria

1. WHEN a shard is acquired, THE Runtime SHALL start a Lease_Renewer background task for that shard.
2. THE Lease_Renewer SHALL periodically call `LeaseRepository::renew_bundle` with the shard identifier, owner identity, and current epoch.
3. WHEN `renew_bundle` returns `LeaseOutcome::Renewed`, THE Lease_Renewer SHALL continue renewing at the configured interval.
4. IF `renew_bundle` returns `LeaseOutcome::Rejected`, THEN THE Runtime SHALL stop accepting new commands for runs in that shard and drain in-flight work.
5. IF `renew_bundle` fails with a transient error, THEN THE Lease_Renewer SHALL retry with bounded backoff before declaring the lease lost.
6. THE Lease_Renewer SHALL use a `DbClass::Control` permit for lease renewal operations.

---

### Requirement 3: Shard Epoch on Task Tokens

**User Story:** As a worker author, I want the result of a task that was running when its shard moved to be accepted, so that a failover or an upgrade loses no work a worker has done.

#### Acceptance Criteria

1. WHEN a workflow task is started, THE Runtime SHALL set the `shard_epoch` field on the `WorkflowTaskToken` to the current epoch of the shard owning that run.
2. WHEN an activity task is started, THE Runtime SHALL set the `shard_epoch` field on the `ActivityTaskToken` to the current epoch of the shard owning that run.
3. WHEN a worker's reply (a completion, failure, cancellation or heartbeat) arrives at the node that owns the run's shard, THE Runtime SHALL decide it by the run's durable state alone, whatever `shard_epoch` its token carries. A reply to an attempt that timed out, was retried, was answered already or belongs to another start SHALL be refused as v1.32.0 refuses it (`service/history/api/activity_util.go:58-80`, `service/history/api/respondworkflowtaskcompleted/api.go:202-212`, `service/history/api/respondworkflowtaskfailed/api.go:61-69 @ v1.32.0`). One late reply is accepted all the same, as in v1.32.0: `ResetActivity`, and `UnpauseActivity` with a reset of the attempts, start an activity again at attempt 1 under the same scheduled event (`service/history/workflow/activity.go:319, 403 @ v1.32.0`). A late reply to the earlier attempt 1 then names the new one too. While the new one runs, the late reply is recorded as its reply, and the new one's own reply is refused.
4. THE Runtime SHALL fence the write of a reply with the lease of its present acquisition of the shard, never with the token's epoch.
5. WHEN a reply arrives at a node that doesn't hold the run's shard, or whose lease of it was withdrawn or has run out by its own clock, THE Runtime SHALL answer `NotShardOwner` before it judges the task, running or gone. THE Runtime SHALL do the same WHEN the reply's token carries a newer epoch than the lease the node holds the shard with: a later owner gave that token out, so the node has lost the shard without noticing (`service/history/api/consistency_checker.go:201-226 @ v1.32.0`). WHEN the reply would be accepted at a node that lost the shard without noticing or is still recovering it, THE Runtime SHALL change nothing and answer `NotShardOwner`. No node SHALL answer that a task was not found from anything but the stored state, read after the reply arrived. The edge answers `UNAVAILABLE`, `shard unavailable, please backoff and retry` (`common/rpc/interceptor/frontend_service_error.go:41-42 @ v1.32.0`).
6. WHEN a reply reaches a node other than the run's owner, THE edge SHALL pass it on to the owner, over one hop at most.
7. THE encoded task tokens SHALL keep the `shard_epoch` field, because release 0.9.1 can't decode a token without it and serves the same workers during an upgrade.
8. WHEN a completion answers a speculative workflow task that was running when its shard moved, THE Runtime SHALL accept it as any other. This is a deliberate choice: Tokeira stores the task with its run, while v1.32.0 keeps it only in memory and answers that it was not found (`docs/architecture/speculative-workflow-task.md:37, 98-101 @ v1.32.0`). The caller gets what v1.32.0 gives when no shard moves, and an update the worker has finished isn't thrown away. The update's caller SHALL get its outcome from the new owner, and history SHALL record its acceptance and its completion once.

Availability: while a shard has no active owner, replies to its runs are answered `UNAVAILABLE`. The worker's retry is accepted once an owner is active, so a move delays a reply. Two limits remain, and past them the worker's result is lost and the task runs again after its timeout:

- A worker sends a reply again only for as long as its SDK does. The Go SDK stops after one minute by default (`internal/internal_retry.go:14 @ go.temporal.io/sdk v1.44.0`), so a shard without an active owner for longer than that loses replies.
- During an upgrade, an owner that still runs 0.9.1 refuses a reply whose token carries another epoch than its own, with `INTERNAL` for an activity and `ABORTED` for a workflow task. A task that was running when its shard moved to such a node is therefore not saved, whichever node its reply reaches first. Only a move between two nodes of 0.9.1 can lose a task in this way: the upgrade moves each shard to a node of the new release once, and never back (`online-upgrades`).

---

### Requirement 4: Post-Failover Workflow Task Reconstruction

**User Story:** As a Tokeira developer, I want the sweeper to discover and republish pending workflow tasks after shard acquisition, so that scheduled-but-not-started workflow tasks are not lost when the broker's in-memory state is discarded.

#### Acceptance Criteria

1. WHEN a runtime node acquires a shard, THE Sweeper SHALL scan `workflow_hot` for runs in that shard that have a pending workflow task in the scheduled (not started) state.
2. WHEN a pending workflow task is discovered, THE Sweeper SHALL republish the task to the Broker using the run's QueueKey.
3. THE Sweeper SHALL use the existing `republish_queue` helper or an equivalent shard-scoped variant to batch-republish workflow tasks.
4. THE Sweeper SHALL use a `DbClass::Maintenance` permit for storage queries during the sweep.

---

### Requirement 5: Post-Failover Activity Task Reconstruction

**User Story:** As a Tokeira developer, I want the sweeper to discover and republish dispatchable activity tasks after shard acquisition, so that pending activities are not lost when the activity broker's in-memory state is discarded.

#### Acceptance Criteria

1. WHEN a runtime node acquires a shard, THE Sweeper SHALL find the dispatchable activity attempts belonging to runs in that shard in their due `activity_dispatch` rows, a page at a time.
2. WHEN a dispatchable activity task is discovered, THE Sweeper SHALL republish the task to the Activity_Broker using the activity's QueueKey.
3. THE Sweeper SHALL use the existing `republish_activity_queue` helper or an equivalent shard-scoped variant to batch-republish activity tasks.
4. THE Sweeper SHALL use a `DbClass::Maintenance` permit for storage queries during the sweep.

---

### Requirement 6: Post-Failover Timer Reconstruction

**User Story:** As a Tokeira developer, I want the sweeper to discover due timers after shard acquisition, so that timers that fired while the shard was unowned are processed promptly.

#### Acceptance Criteria

1. WHEN a runtime node acquires a shard, THE Sweeper SHALL scan `timer_bucket` for due timers belonging to runs in that shard.
2. WHEN a due timer is discovered, THE Sweeper SHALL inject into the appropriate run actor's lane mailbox the command the Timer_Scanner submits for it: `Command::WorkflowStartDelayElapsed` for the workflow start-delay timer, and `Command::TimerDue` for any other timer.
3. WHEN a `TimerDue` command is delivered for a timer that has already been canceled or fired, THE Kernel SHALL reject it as a harmless no-op.
4. THE Sweeper SHALL use a `DbClass::Maintenance` permit for storage queries during the sweep.
5. IF the Kernel rejects a due timer's command, THEN THE Sweeper SHALL continue with the remaining due timers; WHEN the rejection is because the run has closed or no longer exists, THE Sweeper SHALL delete that timer row if it still has the fire time that was read.

**Ground truth (criteria 2 and 5):** v1.31.0 fires the workflow start delay as a workflow backoff timer that schedules the first workflow task (`executeWorkflowBackoffTimerTask`), not as a user timer (`executeUserTimerTimeoutTask`) (`service/history/timer_queue_active_task_executor.go:137, 462 @ v1.31.0`). A `TimerDue` for the start delay would record a `TimerFired` for a timer the workflow never started. A timer task whose workflow has closed or is missing answers NotFound (`timer_queue_active_task_executor.go:154-157, 178-181`), and the queue completes such a task instead of retrying it, without holding up other tasks (`service/history/queues/executable.go:401 @ v1.31.0`).

---

### Requirement 7: Expired Sticky Claim Cleanup

> Replaced by [workflow-dispatch](../workflow-dispatch/requirements.md#requirement-7-recoverable-sticky-dispatch) Requirement 7. A sticky affinity has no expiry. The pending task has a deadline, and its timeout puts a new task on the normal queue.

**User Story:** As a Tokeira developer, I want the sweeper to identify and clear expired sticky claims, so that workflow tasks with stale sticky affinity are republished to the general task queue for any compatible worker.

#### Acceptance Criteria

1. THE Sweeper SHALL identify runs with sticky affinity where the sticky expiry timestamp has passed.
2. WHEN an expired sticky claim is found on a run with a pending workflow task in the scheduled state, THE Sweeper SHALL republish the task to the Broker without sticky preference.
3. THE Sweeper SHALL clear the expired sticky hint from the run's in-memory representation so subsequent dispatch does not attempt sticky routing to a stale worker.

---

### Requirement 8: Activity Timeout Tracking Reconstruction

**User Story:** As a Tokeira developer, I want the sweeper to reconstruct ActivityTrackingState after shard acquisition, so that the activity timeout scanner can detect timeouts for in-flight activities that were started before the failover.

#### Acceptance Criteria

1. WHEN a runtime node acquires a shard, THE Sweeper SHALL scan authoritative activity state for open activities belonging to runs in that shard.
2. FOR EACH open activity discovered, THE Sweeper SHALL insert an entry into ActivityTrackingState with the scheduling and start timestamps derived from authoritative state.
3. THE reconstructed ActivityTrackingState entries SHALL contain sufficient information for the Activity_Timeout_Scanner to evaluate schedule-to-close, schedule-to-start, start-to-close, and heartbeat timeouts.
4. THE durable `ActivityState` (in `tokeira-kernel`) SHALL be extended with `scheduled_at: OffsetDateTime` and `started_at: Option<OffsetDateTime>` fields so that the sweeper can reconstruct timeout tracking without replaying history. The kernel SHALL populate `scheduled_at` from the `happened_at` timestamp of the `ActivityTaskScheduled` history event. The runtime SHALL populate `started_at` via the existing activity-start OCC upsert (activity starts are runtime-side, not kernel events).
5. THE `ActivitySweepEntry` the Sweeper derives for each activity of an open run SHALL carry `original_scheduled_at` and `started_at` derived from the durable `ActivityState` fields added in criterion 4. The Sweeper derives it from the run's workflow state ([recovery-index](../recovery-index/requirements.md) Requirement 4).
6. WHEN reconstructing `ActivityTrackingEntry` from a sweep entry, THE Sweeper SHALL set `last_heartbeat_at` to the activity's persisted last heartbeat time ([activity-heartbeat-time](../activity-heartbeat-time/requirements.md) Requirement 5.3) and `cancel_requested` to `false`. Heartbeat timeout evaluation runs from the later of `started_at` and `last_heartbeat_at`, as Temporal's does (`timer_sequence.go:341-351 @ v1.31.0`). A takeover therefore neither times out an activity that heartbeated within its timeout nor misses one that stopped. `cancel_requested` needs no durable source here: the heartbeat response reads the durable `ActivityState.cancel_requested`, and the tracking flag only helps deliver it.

---

### Requirement 9: Workflow Timeout Tracking Reconstruction

**User Story:** As a Tokeira developer, I want the sweeper to reconstruct WorkflowTimeoutTrackingState after shard acquisition, so that the workflow timeout scanner can detect execution and run timeouts for workflows that were running before the failover.

#### Acceptance Criteria

1. WHEN a runtime node acquires a shard, THE Sweeper SHALL scan `workflow_hot` for open runs in that shard that have a configured `workflow_execution_timeout` or `workflow_run_timeout`.
2. FOR EACH qualifying run discovered, THE Sweeper SHALL insert an entry into WorkflowTimeoutTrackingState with the run's timeout configuration and start timestamps.
3. THE reconstructed WorkflowTimeoutTrackingState entries SHALL contain sufficient information for the Workflow_Timeout_Scanner to evaluate execution and run timeouts.

---

### Requirement 10: Nexus Timeout Tracking Reconstruction

**User Story:** As a Tokeira developer, I want the sweeper to reconstruct NexusTimeoutTrackingState after shard acquisition, so that the Nexus timeout scanner can detect timed-out Nexus operations that were pending before the failover.

#### Acceptance Criteria

1. WHEN a runtime node acquires a shard, THE Sweeper SHALL scan authoritative state for pending Nexus operations with a configured `schedule_to_close_timeout` belonging to runs in that shard.
2. FOR EACH qualifying Nexus operation discovered, THE Sweeper SHALL insert an entry into NexusTimeoutTrackingState with the operation's timeout configuration and scheduled timestamp.
3. THE reconstructed NexusTimeoutTrackingState entries SHALL contain sufficient information for the Nexus_Timeout_Scanner to evaluate schedule-to-close timeouts.
4. THE durable `PendingNexusOperation` (in `tokeira-kernel`) SHALL be extended with `schedule_to_close_timeout: Option<Duration>` and `scheduled_at: OffsetDateTime` fields so that the sweeper can reconstruct Nexus timeout tracking without replaying history. The kernel SHALL populate `scheduled_at` from the `happened_at` timestamp of the `NexusOperationScheduled` history event, and `schedule_to_close_timeout` from the command parameters.
5. THE `NexusSweepEntry` the Sweeper derives for each pending Nexus operation SHALL carry `schedule_to_close_timeout` and `scheduled_at` derived from the durable `PendingNexusOperation` fields added in criterion 4. The Sweeper derives it from the run's workflow state ([recovery-index](../recovery-index/requirements.md) Requirement 4).

---

### Requirement 11: Operational Recovery Sequence

**User Story:** As a Tokeira developer, I want shard acquisition to follow a strict ordered sequence, so that no commands are admitted before the sweeper has finished reconstructing dispatchable work and the runtime is in a consistent state.

#### Acceptance Criteria

1. WHEN a shard is acquired, THE Runtime SHALL follow this ordered sequence: (1) acquire lease and epoch, (2) start Lease_Renewer, (3) execute the Sweeper to rebuild dispatchable work and tracking state, (4) transition the shard to Active, (5) start shard-scoped scanners (Timer_Scanner, timeout scanners) only after the shard is Active, (6) load run actors on demand as commands arrive.
2. THE Runtime SHALL NOT admit new commands for a shard until the Sweeper has completed its initial scan for that shard.
3. THE Runtime SHALL NOT eagerly rehydrate all run actors after shard acquisition; run actors SHALL be loaded on demand when a command or due timer targets them.
4. WHEN the Sweeper completes its initial scan, THE Runtime SHALL transition the shard to an active state that accepts commands.
5. Shard-scoped background scanners (Timer_Scanner, Workflow_Timeout_Scanner, Activity_Timeout_Scanner, Nexus_Timeout_Scanner) SHALL NOT begin scanning for a shard until that shard has reached the Active state. This prevents scanners from injecting commands into lanes before the sweep has reconstructed the volatile state they depend on.
6. WHEN a node without a placement controller takes a shard's lease itself at boot (self-assignment), THE Runtime SHALL run steps (1), (3) and (4) of criterion 1 for that shard, and SHALL skip step (2): with no other node to fence, no Lease_Renewer runs. Being the only owner does not make the Sweeper unnecessary, because the previous process's offered tasks and tracking state ended with it. Temporal v1.32.0 likewise rebuilds a shard's pending work from its persisted task queues whenever the shard loads, including a single-node restart (`newQueueBase`, `service/history/queues/queue_base.go:105-134 @ v1.32.0`).
7. WHILE the Sweeper rebuilds a shard, THE Sweeper SHALL repair and track every run of one page of recovery candidates at once, and repair every run of one page of each home walk at once, so that one slow run holds back only its own page. Each run's repair is its own one-run transaction under the acquisition's fence, so the order in which a page's runs finish changes nothing.
8. WHEN a node without a placement controller takes its shards' leases at boot, THE Runtime SHALL recover up to ten shards at once. A Temporal v1.32.0 history host likewise acquires its shards ten at a time by default (`acquireShards`, `service/history/shard/controller_impl.go:443-457 @ v1.32.0` and `history.acquireShardConcurrency`, `common/dynamicconfig/constants.go:1939-1942 @ v1.32.0`).
9. IF a shard cannot be taken or recovered at boot on a node without a placement controller, THEN THE node SHALL release the shard's lease, go on taking and recovering the other shards, and try the failed shard again every 5 seconds until it is recovered or the node ends. Each shard SHALL answer as soon as it is recovered, whatever happens to the others.
10. WHEN a placement controller directs a node to acquire several shards, THE Runtime SHALL acquire and recover up to ten of them at once, as a boot does under criterion 8, and SHALL acquire a shard the directive names more than once only once.
11. IF one of a directive's acquisitions fails, THEN THE Runtime SHALL release that shard's lease, name the shard and the error to the controller in a heartbeat, and keep the stream. The directive's other acquisitions and releases SHALL go on, so that a failed shard costs only itself. The controller then offers the failed shard again (`online-upgrades`, Requirements 5.11 and 5.17).

---

### Requirement 12: Shard-Scoped Timer Scanning

**User Story:** As a Tokeira developer, I want the timer scanner to be scoped to owned shards, so that multiple runtime nodes do not duplicate timer work.

#### Acceptance Criteria

1. THE Timer_Scanner SHALL only scan timer buckets for runs belonging to shards owned by the current runtime node.
2. WHEN shard ownership changes (shard acquired or relinquished), THE Timer_Scanner SHALL adjust its scan scope to reflect the current set of owned shards.
3. THE Timer_Scanner SHALL accept a shard filter parameter in its storage query, or filter results client-side, to restrict scanning to owned shards.

---

### Requirement 13: Shard-Scoped Timeout Scanning

**User Story:** As a Tokeira developer, I want all timeout scanners (workflow, activity, Nexus) to be scoped to owned shards, so that timeout detection is partitioned across runtime nodes without duplication.

#### Acceptance Criteria

1. THE Workflow_Timeout_Scanner SHALL only evaluate timeout entries for runs belonging to shards owned by the current runtime node.
2. THE Activity_Timeout_Scanner SHALL only evaluate timeout entries for runs belonging to shards owned by the current runtime node.
3. THE Nexus_Timeout_Scanner SHALL only evaluate timeout entries for runs belonging to shards owned by the current runtime node.
4. WHEN a shard is relinquished, THE Runtime SHALL remove all tracking entries for runs in that shard from WorkflowTimeoutTrackingState, ActivityTrackingState, and NexusTimeoutTrackingState.

---

### Requirement 14: Shard Assignment for Runs in InMemoryStore

**User Story:** As a Tokeira developer, I want the InMemoryStore to support shard-to-run assignment, so that shard-scoped queries (list dispatchable tasks for a shard, list due timers for a shard) can be tested in the development store.

#### Acceptance Criteria

1. THE InMemoryStore SHALL maintain a mapping from RunKey to ShardId.
2. WHEN a run is created, THE InMemoryStore SHALL assign the run to a shard (deterministically derived from the RunKey or explicitly provided).
3. THE InMemoryStore SHALL support shard-filtered variants of `list_dispatchable_activity_tasks` and `list_due_timers`, and SHALL list a shard's recovery candidates ([recovery-index](../recovery-index/requirements.md) Requirement 6), from which the Sweeper derives a shard's dispatchable workflow tasks.
4. FROM a shard's recovery candidates THE Sweeper SHALL derive the open runs with timeout configuration for that shard.
5. FROM a shard's recovery candidates THE Sweeper SHALL derive the open activities for that shard.
6. FROM a shard's recovery candidates THE Sweeper SHALL derive the pending Nexus operations with timeouts for that shard.

---

### Requirement 15: Shard Relinquish and Drain

**User Story:** As a Tokeira developer, I want the runtime to cleanly relinquish a shard when the lease is lost, so that in-flight work drains gracefully and no new commands are accepted for that shard.

#### Acceptance Criteria

1. WHEN a shard lease is lost (renewal rejected or expired), THE Runtime SHALL immediately stop accepting new commands for runs in that shard.
2. WHEN a shard lease is lost, THE Runtime SHALL cancel the Lease_Renewer, and stop the shard-scoped Sweeper if it is still running.
3. WHEN a shard lease is lost, THE Runtime SHALL allow in-flight commands that have already been accepted to complete or fail naturally.
4. WHEN a shard lease is lost, THE Runtime SHALL remove all tracking entries for runs in that shard from WorkflowTimeoutTrackingState, ActivityTrackingState, and NexusTimeoutTrackingState.
5. THE Runtime SHALL NOT attempt to commit transitions for runs in a relinquished shard; the epoch fence in storage provides the safety backstop.
6. WHEN a shard leaves the node, because the node gives it up, learns that its lease is lost, lets the lease run out or ends, or WHEN the node takes the shard anew, THE Runtime SHALL forget every update it holds in memory for the shard's runs and answer the callers that wait for them at once. The caller of an accepted update SHALL get the stage that history records. Any other caller SHALL get `UNAVAILABLE`, `workflow update was aborted`; when it asks again, the owner admits the update or answers with its stored outcome (`service/history/workflow/context.go:145-157`, `service/history/workflow/update/update.go:210-240`, `service/history/workflow/update/errors_failures.go:12 @ v1.32.0`). No node SHALL report an update that another owner applied as rejected. This holds for a call that waits for an update accepted under an earlier owner as well. A caller whose update's outcome the node knows SHALL get the outcome. THE Runtime SHALL NOT wait for a commit that the store hasn't answered yet: the caller finds what it stored by asking again. This differs from v1.32.0, which lets such a commit answer its callers first, for up to two seconds (`service/history/workflow/cache/cache.go:112-125`, `common/dynamicconfig/constants.go:1958-1960 @ v1.32.0`).
7. WHEN a shard leaves the node or is taken anew, THE Runtime SHALL answer every buffered query of its runs at once with `UNAVAILABLE`, `buffered query cleared, please retry`, whether or not a workflow task has taken it (`service/history/workflow/query_registry.go:154-165`, `service/history/consts/const.go:89 @ v1.32.0`). A node that doesn't hold the shard SHALL refuse a query that it would have to buffer as `NotShardOwner`.
8. WHEN a shard leaves the node or is taken anew, THE Runtime SHALL forget which of its runs tried to close while they had events their worker hadn't seen. Such a run takes no signals or updates while its next workflow task runs, and that task may have ended at another owner. v1.32.0 keeps this in the run's memory, which goes with the shard (`workflowCloseAttempted`, `service/history/workflow/mutable_state_impl.go:195 @ v1.32.0`).
