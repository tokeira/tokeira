# Requirements Document: Activity Pump — Dispatch, Poll, Complete, Retry

## Introduction

This document captures the requirements for the Activity Pump subsystem of `tokeira-runtime` (Feature 2 in the runtime-complete-implementation master spec). The Activity Pump is responsible for activity task dispatch from committed transitions, activity task polling by workers, activity completion and failure handling, activity retry logic, and the activity task start transaction that records starts in authoritative state.

The Activity Pump parallels the existing workflow task delivery path (InMemoryBroker + poll_workflow_task + complete_workflow_task) but differs in two key ways:

1. Activity task starts are NOT history events. Unlike WorkflowTaskStarted (which is a kernel command producing a history event), ActivityTaskStarted in Temporal is recorded retroactively when the activity resolves. The runtime tracks activity starts in its own mutable state without going through the kernel.
2. Activity retry is a runtime concern. When an activity fails and the retry policy permits retry, the runtime re-dispatches the activity with an incremented attempt count rather than submitting an ActivityResolved command to the kernel.

This feature depends on Feature 1 (Lane OCC Retry and Mailbox Coalescing), which is already implemented. The lane's DispatchPublisher trait and RuntimeDispatchPublisher are in place, with EnqueueActivityTask currently logged as a stub.

## Glossary

- **Runtime**: The execution shell (`tokeira-runtime`) that orchestrates command routing, kernel invocation, storage commits, and derived-effect publication.
- **Activity_Broker**: The in-memory delivery subsystem for activity tasks, parallel to InMemoryBroker for workflow tasks. Matches published activity tasks with waiting activity pollers. Not authoritative — the sweeper can reconstruct its state from durable storage.
- **Activity_Task_Token**: An opaque token encoding (run_key, activity_id, schedule_event_id, attempt, shard_epoch) that uniquely identifies a started activity task attempt. Used by workers to complete or fail the activity.
- **Activity_State**: The per-activity mutable state tracked in WorkflowState.activities, containing activity_id, schedule_event_id, task_queue, attempt, and timeout configuration.
- **Retry_Policy**: Configuration governing activity retry behavior: initial_interval, backoff_coefficient, maximum_interval, maximum_attempts, and non_retryable_error_types.
- **QueueKey**: Composite key (namespace_id, task_queue_name, task_kind, deployment, build_id) used to route tasks to compatible workers.
- **DispatchOp**: A value emitted by the Kernel in a committed Transition telling the runtime what task delivery action to perform.
- **Lane**: A single-thread serial command processor that routes commands to the kernel, commits transitions, and publishes dispatch ops.
- **ActivityResolution**: The terminal outcome of an activity: Completed, Failed, TimedOut, or Canceled.
- **Shard_Epoch**: Monotonically increasing fencing token for shard ownership. An activity task token names the epoch its attempt started under, which decides no reply at the shard's owner (`runtime-sweeper-recovery` Requirement 3).
- **DispatchableActivityTask**: The storage-level representation of an activity task ready for dispatch, carrying run_key, queue, activity_id, schedule_event_id, and attempt.

## Requirements

---

### Requirement 0: Extend ActivityState with the Retry Policy

**User Story:** As a Tokeira developer, I want `ActivityState` to carry the activity's retry policy, so that the runtime can evaluate per-activity retry policy without requiring additional storage lookups. The activity's input and header live only in its ActivityTaskScheduled event, which a start reads ([activity-inputs-from-history](../activity-inputs-from-history/bugfix.md)).

#### Acceptance Criteria

1. THE `ActivityState` struct in `tokeira-kernel` SHALL hold no copy of the activity's input or header. It SHALL keep their positions in its stored layout as retired fields, written empty ([activity-inputs-from-history](../activity-inputs-from-history/bugfix.md) criteria 2.1 and 2.7).
2. THE `ActivityState` struct SHALL be extended with a `retry_policy: Option<RetryPolicy>` field that stores the per-activity retry policy from the `ScheduleActivity` workflow command.
3. THE `ScheduleActivity` workflow command in `tokeira-kernel` SHALL be extended with a `retry_policy: Option<RetryPolicy>` field.
4. THE kernel's `apply_workflow_command` handler for `ScheduleActivity` SHALL populate `ActivityState.retry_policy` from the command, and SHALL write the command's input and header only into the ActivityTaskScheduled event.
5. THE `DispatchableActivityTask` struct in `tokeira-storage` SHALL carry no input; the start that delivers the task reads it from the scheduled event.
6. THE `DispatchOp::EnqueueActivityTask` variant SHALL carry no input.
7. ALL existing code that constructs `ActivityState` SHALL populate `retry_policy`.

---

### Requirement 1: Activity Task Broker

**User Story:** As a Tokeira developer, I want an in-memory activity task broker parallel to the workflow task broker, so that activity tasks published from committed transitions can be matched with waiting activity worker pollers.

#### Acceptance Criteria

1. THE Runtime SHALL maintain an Activity_Broker that accepts published activity tasks and matches them with waiting activity pollers.
2. THE Activity_Broker SHALL key tasks and pollers by QueueKey (namespace_id, task_queue_name, activity task kind, deployment, build_id).
3. THE Activity_Broker SHALL support deduplication by the composite key (run_key, activity_id, attempt) to prevent duplicate dispatch of the same activity task attempt.
4. THE Activity_Broker SHALL support a notify/wake mechanism so that blocked pollers are woken when a new activity task is published.
5. WHEN an activity task is published with a (run_key, activity_id, attempt) triple that already exists in the Activity_Broker, THE Activity_Broker SHALL discard the duplicate silently.


### Requirement 2: Poll Activity Task Endpoint

**User Story:** As a Tokeira developer, I want a `poll_activity_task` method on TokeiraRuntime, so that activity workers can long-poll for activity tasks and receive them when available.

#### Acceptance Criteria

1. THE Runtime SHALL expose a `poll_activity_task` method that accepts a QueueKey, worker identity (WorkerIdentity), and timeout duration.
2. WHEN a compatible activity task is available in the Activity_Broker, THE Runtime SHALL return the task to the poller.
3. WHEN no compatible activity task is available within the timeout duration, THE Runtime SHALL return None.
4. WHEN an activity task is matched to a poller, THE Runtime SHALL perform an activity-task-start transaction that records the start in authoritative Activity_State before returning the task to the worker.
5. WHEN the activity-task-start transaction succeeds, THE Runtime SHALL return a started activity task containing the Activity_Task_Token and task metadata (run_key, activity_id, task_queue, attempt, input, timeout configuration) to the poller.
6. WHEN the activity-task-start transaction fails because the activity no longer exists in the run's Activity_State after reloading (e.g., the activity was canceled or the run closed), THE Runtime SHALL discard the matched task and return None to the poller.
7. WHEN the activity-task-start transaction fails due to an OCC conflict (the run state changed concurrently but the activity may still be pending), THE Runtime SHALL retry the start transaction with bounded retries (reload state, revalidate, re-commit). If retries exhaust and the activity is still present, THE Runtime SHALL re-publish the task to the Activity_Broker rather than silently dropping it.

### Requirement 3: Activity Task Start Transaction

**User Story:** As a Tokeira developer, I want activity task starts to be recorded in authoritative mutable state, so that stale completions and duplicate starts are rejected and the runtime can track which activities are currently running.

#### Acceptance Criteria

1. WHEN an activity task is matched to a poller, THE Runtime SHALL update the Activity_State for that activity to record the start (incrementing the started attempt or updating start metadata) without submitting a kernel command or producing a history event.
2. THE Activity_Task_Token SHALL encode run_key, activity_id, schedule_event_id, attempt, and shard_epoch as a structured value.
3. WHEN a completion or failure arrives with an Activity_Task_Token whose attempt does not match the current Activity_State attempt, THE Runtime SHALL reject the request.
4. WHEN a completion or failure arrives with an Activity_Task_Token whose activity_id is not present in the run's Activity_State, THE Runtime SHALL reject the request.
5. WHEN a completion or failure arrives with an Activity_Task_Token whose shard_epoch is older than the current shard epoch, THE Runtime SHALL decide it by the Activity_State alone, as criteria 3 and 4 do. A shard that moved while the attempt ran doesn't lose the attempt's result (`service/history/api/activity_util.go:58-80 @ v1.32.0`).
6. THE Runtime SHALL record the activity start by updating the Activity_State through a storage commit (updating the activity row in the same fenced transaction model used for run state), preserving the history-as-authority invariant that all durable state is explained by committed transitions.


### Requirement 4: Complete Activity Task Endpoint

**User Story:** As a Tokeira developer, I want a `complete_activity_task` method on TokeiraRuntime, so that workers can report successful activity completion and the result is delivered to the owning workflow run.

#### Acceptance Criteria

1. THE Runtime SHALL expose a `complete_activity_task` method that accepts an Activity_Task_Token and a result payload (Payloads).
2. WHEN the Activity_Task_Token is valid (activity_id exists, attempt matches), THE Runtime SHALL submit an `ActivityResolved` command with a Completed resolution carrying the result payload to the owning run via the Lane.
3. WHEN the Activity_Task_Token is stale (mismatched attempt or unknown activity_id), THE Runtime SHALL reject the completion and return an error without mutating any state.
4. THE `ActivityResolved` command SHALL carry the activity_id, the Completed resolution with the result payload, and the worker_identity from the token or request context.

### Requirement 5: Fail Activity Task Endpoint

**User Story:** As a Tokeira developer, I want a `fail_activity_task` method on TokeiraRuntime, so that workers can report activity failures and the runtime can decide whether to retry or resolve the activity as failed.

#### Acceptance Criteria

1. THE Runtime SHALL expose a `fail_activity_task` method that accepts an Activity_Task_Token, a failure message (String), and an optional list of non-retryable error type names.
2. WHEN the Activity_Task_Token is stale (mismatched attempt or unknown activity_id), THE Runtime SHALL reject the failure and return an error without mutating any state.
3. WHEN the Activity_Task_Token is valid, the durable activity cancellation bit is unset, and the Retry_Policy permits retry, THE Runtime SHALL re-dispatch the activity to the Activity_Broker with an incremented attempt count rather than submitting an ActivityResolved command.
4. WHEN the Activity_Task_Token is valid and retry processing ends without parking or retrying the attempt, THE Runtime SHALL submit an `ActivityResolved` command with a Failed resolution to the owning run via the Lane.
5. THE Runtime SHALL evaluate retry policy logic (maximum_attempts check, non_retryable_error_types check, backoff interval computation) outside the kernel, as a runtime concern.
6. WHEN the Retry_Policy has maximum_attempts set to 0, THE Runtime SHALL impose no attempt limit; cancellation, non-retryable failures, a nonpositive interval with zero maximum, and retry expiration SHALL still stop retries (`service/history/workflow/retry.go:100-107 @ v1.31.0`). Retry expiration SHALL stop a retry only when its next start, after capping the backoff at the maximum interval, is strictly after expiration; equality SHALL permit retry (`service/history/workflow/retry.go:105-112 @ v1.31.0`).
7. WHEN deciding a worker failure or activity timeout, THE Runtime SHALL check, in order: no retry policy (`RETRY_POLICY_NOT_SET`), the loaded activity's durable cancellation bit (`CANCEL_REQUESTED`), schedule-to-start or schedule-to-close timeout (`TIMEOUT`), failure retryability (`NON_RETRYABLE_FAILURE`), rules on the failed attempt if unpaused, pause (park with an incremented attempt and stamp and no eligibility time), maximum attempts, then retry expiration. A paused retryable attempt SHALL park even when its budget is spent (`service/history/workflow/mutable_state_impl.go:6243-6320`, `service/history/workflow/retry.go:96-111 @ v1.31.0`).
8. WHEN a retry reloads the activity before its fenced commit, THE Runtime SHALL recheck the durable cancellation bit after validating the attempt and schedule event; if it is set, THE Runtime SHALL resolve the original attempt through the caller's existing fenced terminal path with `CANCEL_REQUESTED`, retaining the worker failure or original timeout failure and timeout type (`service/history/api/respondactivitytaskfailed/api.go:105-118`, `service/history/timer_queue_active_task_executor.go:302-316 @ v1.31.0`). The volatile tracking flag SHALL remain a heartbeat delivery aid.


### Requirement 6: Activity Retry Policy Evaluation

**User Story:** As a Tokeira developer, I want the runtime to evaluate activity retry policy logic correctly, so that failed activities are retried according to their configured policy before being resolved as failed.

#### Acceptance Criteria

1. THE Runtime SHALL obtain the Retry_Policy for an activity from the activity's `ActivityState.retry_policy` field. This requires `ActivityState` to be extended with `retry_policy: Option<RetryPolicy>` as a prerequisite to this feature. If no per-activity retry policy is set, THE Runtime SHALL fall back to the workflow-level `WorkflowState.retry_policy`.
2. WHEN maximum_attempts is greater than 0 and the current attempt number is greater than or equal to maximum_attempts, THE Runtime SHALL consider the retry policy exhausted.
3. WHEN an activity failure is evaluated, THE Runtime SHALL classify only the outer failure: missing or unrecognized kinds retry; canceled and terminated failures do not; server failures honor their non-retryable flag; application failures honor that flag and exact type exclusions, including the empty string; timeout failures retry only for start-to-close and heartbeat, subject to `TemporalTimeout:<type>` exclusions (`service/history/workflow/retry.go:115-151 @ v1.31.0`). Schedule-to-start and schedule-to-close failures SHALL terminate with Timeout after the no-policy and cancellation checks, even when reported by a worker (`service/history/workflow/mutable_state_impl.go:6243-6269 @ v1.31.0`).
4. WHEN computing the next retry, THE Runtime SHALL use the policy interval and maximum unless the outer application failure supplies `next_retry_delay`, which SHALL replace both while preserving zero and negative durations (`service/history/workflow/retry.go:56-68`; `service/history/workflow/mutable_state_impl.go:6300-6317 @ v1.31.0`).
5. THE Runtime SHALL compute `initial_interval * backoff_coefficient^(attempt - 1)` in floating-point nanoseconds, taking the power by repeated squaring from the lowest bit as Go's `math.Pow` does for a whole exponent (`src/math/pow.go:131-156 @ go1.26.2`), truncate with saturation into `0..=i64::MAX` nanoseconds, and treat a missing or zero maximum as uncapped. A nonzero maximum SHALL replace a nonpositive interval or an interval above that maximum (`common/backoff/retry.go:183-185`; `service/history/workflow/retry.go:100-107 @ v1.31.0`). Saturating positive float overflow selects the architecture-dependent conversion used by the behaviour model. After the attempt limit check, a nonpositive interval with zero maximum SHALL end retry with Timeout (`service/history/workflow/retry.go:96-107 @ v1.31.0`).
6. WHEN re-dispatching a retried activity, THE Runtime SHALL publish the activity task to the Activity_Broker with the same queue key, run_key, activity_id, schedule_event_id, and the incremented attempt count.

### Requirement 7: Activity Dispatch Op Handling

**User Story:** As a Tokeira developer, I want the RuntimeDispatchPublisher to handle DispatchOp::EnqueueActivityTask from committed transitions, so that scheduled activities are delivered to the Activity_Broker for worker polling.

#### Acceptance Criteria

1. WHEN a committed transition contains a DispatchOp::EnqueueActivityTask, THE RuntimeDispatchPublisher SHALL publish the activity task to the Activity_Broker.
2. THE published activity task SHALL carry the queue key (QueueKey), run_key, activity_id, schedule_event_id, attempt, and timeout configuration (schedule_to_close_timeout, schedule_to_start_timeout, start_to_close_timeout, heartbeat_timeout) from the dispatch op.
3. THE RuntimeDispatchPublisher SHALL replace the current stub log statement for EnqueueActivityTask with a call to the Activity_Broker's publish method.
4. WHEN the Activity_Broker's `publish_activity_task` method returns an error, THE RuntimeDispatchPublisher SHALL log the error at warn level and continue processing remaining dispatch ops, consistent with the non-authoritative nature of the broker.


### Requirement 8: Activity Task Token Structure

**User Story:** As a Tokeira developer, I want a well-defined ActivityTaskToken type, so that activity completions and failures can be validated against authoritative state and stale tokens are rejected deterministically.

#### Acceptance Criteria

1. THE Activity_Task_Token SHALL be a structured type containing run_key (RunKey), activity_id (String), schedule_event_id (i64), attempt (u32), and shard_epoch (ShardEpoch).
2. THE Activity_Task_Token SHALL implement Clone, Debug, and PartialEq.
3. THE Activity_Task_Token SHALL be constructable from the fields available at activity-task-start time (run_key from the dispatchable task, activity_id and schedule_event_id from the Activity_State, attempt from the current attempt, shard_epoch from the current shard ownership).
4. THE Runtime SHALL use the Activity_Task_Token's activity_id, schedule_event_id and attempt to validate incoming completions and failures against the current Activity_State before processing them.

### Requirement 9: Activity Broker Sweep Support

**User Story:** As a Tokeira developer, I want the runtime to support republishing activity tasks from durable storage, so that the sweeper can reconstruct Activity_Broker state after restart or shard failover.

#### Acceptance Criteria

1. THE Runtime SHALL expose a `republish_activity_queue` method that reads dispatchable activity tasks from storage for a given QueueKey and publishes them to the Activity_Broker.
2. WHEN `republish_activity_queue` is called, THE Runtime SHALL call `storage.list_dispatchable_activity_tasks(queue, limit)` and publish each returned task to the Activity_Broker.
3. THE `republish_activity_queue` method SHALL return the count of tasks republished.
4. THE Activity_Broker's deduplication by (run_key, activity_id, attempt) SHALL ensure that republished tasks do not create duplicates if the task is already present in the broker.
