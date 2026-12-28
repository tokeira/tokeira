# Requirements Document: Kernel Complete Implementation

## Introduction

This document captures the full requirements for the Tokeira kernel (`tokeira-kernel`), the pure deterministic state machine at the center of the durable execution engine. The kernel answers one question: given a loaded run state and one validated command, what exact transition should happen next? It performs no I/O, uses no ambient time, and produces no side effects.

The authoritative specification is [docs/architecture/020-kernel.md](../../../docs/architecture/020-kernel.md).

The kernel checks the run and task before it applies workflow commands. [`.kiro/specs/v132-visibility-query-converter/`](../v132-visibility-query-converter/design.md) defines completion and command validation, failure causes and run selection. Unless a criterion describes an error, command effects below assume the checks pass, the completion commits and the run is eligible for any requested dispatch. A paused run is open but cannot start a workflow task.

**Dependency graph:**

- Feature 1 (Foundation + WFT lifecycle) — no dependencies
- Feature 2 (WFT failure/timeout recovery) — depends on Feature 1
- Feature 3 (Cancel and Terminate) — depends on Feature 1
- Feature 4 (ContinueAsNew + workflow timeout) — depends on Features 1, 3
- Feature 5 (Child workflows) — depends on Features 1, 3
- Feature 6 (External signals and cancel requests) — depends on Features 1, 3
- Feature 7 (Updates) — depends on Feature 1
- Feature 8 (Markers and execution options) — depends on Feature 1
- Feature 9 (Nexus operations) — depends on Features 1, 3
- Feature 10 (Reset) — depends on Features 1, 2, 3, 4

## Glossary

- **Kernel**: The pure deterministic state machine (`tokeira-kernel`) that processes commands against loaded run state and produces transitions. Performs no I/O.
- **Command**: A semantic mutation request delivered to the Kernel. Commands are either top-level (external or runtime-originated) or workflow commands (issued by worker code within a WorkflowTaskCompleted).
- **Transition**: The bounded, explicit description of what must be committed as a result of one `apply` call. Contains next_state, history events, dispatch ops, projection ops, activity/timer ops, and request dedupe ops.
- **Reject**: An enumerated error indicating the command is stale, invalid, duplicated, or impossible in the current state.
- **WorkflowState**: The compact, mutation-friendly summary of a single workflow run's durable state.
- **LoadedRun**: Either `Absent` (run does not exist) or `Existing(WorkflowState)`. Only `Start` accepts `Absent`.
- **TransitionBuilder**: Internal helper that assembles a Transition by taking ownership of WorkflowState, emitting events with contiguous IDs, and incrementing transition_seq exactly once on `finish()`.
- **PendingWorkflowTask**: The authoritative record that a WFT exists for the run, tracking logical_seq, scheduled/started event IDs, and attempt count.
- **StickyAffinity** records the worker identity, queue and schedule-to-start timeout accepted at completion.
- **DispatchOp**: A value emitted by the Kernel telling the runtime what task delivery action must follow from the committed transition.
- **ProjectionOp**: A semantic mutation emitted by the Kernel for the read-model plane (visibility).
- **RequestDedupeOp**: A request ID persisted in the same fenced commit as history to enable idempotent external command handling.
- **ActivityState**: Tracking record for an open activity in WorkflowState.
- **TimerState**: Tracking record for an open timer in WorkflowState.
- **ChildWorkflowState**: Tracking record for an open child workflow in WorkflowState.
- **PendingUpdate**: Tracking record for an accepted but not yet completed update in WorkflowState.
- **PendingExternalSignal**: Tracking record for an initiated but not yet resolved external signal in WorkflowState.
- **PendingExternalCancel**: Tracking record for an initiated but not yet resolved external cancel request in WorkflowState.
- **PendingNexusOperation**: Tracking record for a scheduled but not yet resolved Nexus operation in WorkflowState.
- **ParentClosePolicy**: Policy applied to open child workflows when the parent closes: Terminate, RequestCancel, or Abandon.
- **WFT**: Workflow Task — the unit of work dispatched to a worker for executing workflow code.
- **Event_ID**: User-visible monotonic position in workflow history, assigned by the Kernel at emit time.
- **Transition_Seq**: Internal fence/checkpoint number for committed state transitions, incremented exactly once per `apply` call.

## Requirements

---

## Feature 1: Kernel Foundation + WFT Lifecycle

### Requirement 1.1: Pure Deterministic State Machine Interface

**User Story:** As a Tokeira developer, I want the Kernel to expose a pure `apply(LoadedRun, Command) -> Result<Transition, Reject>` interface, so that correctness is easy to reason about, test, and formally model.

#### Acceptance Criteria

1. THE Kernel SHALL expose an `apply` method that accepts a LoadedRun and a Command and returns either a Transition or a Reject.
2. THE Kernel SHALL perform no I/O, use no ambient clock, and create no random values internally.
3. THE Kernel SHALL compute the full next WorkflowState (not a delta) in every Transition.
4. WHEN the Kernel produces a Transition, THE Transition SHALL carry an `expected_seq` equal to the WorkflowState's transition_seq at the start of processing.
5. WHEN the Kernel produces a state-changing transition, THE next transition sequence SHALL equal `expected_seq + 1`. An explicit no-op can return the input sequence.
6. WHEN the Kernel emits history events within a single Transition, THE Kernel SHALL assign contiguous Event_IDs starting from `last_event_id + 1`.
7. WHEN the Kernel emits history events, THE Transition's `next_state.last_event_id` SHALL equal the last emitted event's Event_ID.

### Requirement 1.2: Start Command

**User Story:** As a Tokeira developer, I want the Kernel to initialize a new workflow run from a Start command, so that workflow executions can be created.

#### Acceptance Criteria

1. WHEN a Start command is received with LoadedRun::Absent, THE Kernel SHALL initialize a WorkflowState with ExecutionStatus::Running, TransitionSeq::ZERO, last_event_id 0, empty entity maps, and identity fields from the request.
2. WHEN a Start command is received, THE Kernel SHALL emit a RequestDedupeOp for the request ID.
3. WHEN a Start command is received, THE Kernel SHALL emit a WorkflowExecutionStarted event carrying workflow type, task queue, input, memo, and search attributes.
4. WHEN a Start command is received, THE Kernel SHALL emit a ProjectionOp::UpsertExecution with Running status.
5. WHEN a Start command is received, THE Kernel SHALL schedule a workflow task by emitting WorkflowTaskScheduled, setting the pending WFT, and pushing a DispatchOp::EnqueueWorkflowTask.
6. WHEN a Start command is received with LoadedRun::Existing, THE Kernel SHALL reject with RunAlreadyExists.

### Requirement 1.3: Signal Command

**User Story:** As a Tokeira developer, I want the Kernel to record signals and trigger workflow tasks, so that external events can be delivered to running workflows.

#### Acceptance Criteria

1. WHEN a signal passes the open-run and signal count checks, THE Kernel SHALL record the request ID.
2. WHEN a signal is admitted, THE Kernel SHALL append or buffer `WorkflowExecutionSignaled` with its name, input, request ID and caller identity.
3. WHEN a Signal command is received and no WFT is pending, THE Kernel SHALL schedule a workflow task.
4. WHEN a Signal command is received and a WFT is already pending, THE Kernel SHALL NOT schedule a second workflow task.
5. WHEN a Signal command is received for a missing run, THE Kernel SHALL reject with MissingRun.
6. WHEN a Signal command is received for a closed run, THE Kernel SHALL reject with RunClosed.
7. WHEN a new signal reaches the per-execution signal limit, THE Kernel SHALL reject it with `SignalLimitExceeded`.

### Requirement 1.4: WorkflowTaskStarted Command

**User Story:** As a Tokeira developer, I want the Kernel to record when a worker begins executing a workflow task, so that task lifecycle is tracked accurately.

#### Acceptance Criteria

1. WHEN an ordinary pending task starts on its matching sequence, THE Kernel SHALL record `WorkflowTaskStarted` with the scheduled attempt, event ID and worker identity.
2. WHEN a task starts, THE Kernel SHALL set its pending started event ID even if the event is not yet materialized.
3. WHEN a task starts on its sticky queue, THE Kernel SHALL retain the affinity supplied at completion. A successful start outside that queue clears the preference.
4. WHEN a task start reaches a runnable workflow without a pending task, THE Kernel SHALL reject with `NoPendingWorkflowTask`.
5. WHEN a task start on a runnable workflow names a different sequence from the pending task, THE Kernel SHALL reject with `WorkflowTaskSeqMismatch`.
6. WHEN a task start matches the sequence of an already started task, THE Kernel SHALL reject with `WorkflowTaskAlreadyStarted`.
7. WHEN a task start targets a paused run, THE Kernel SHALL reject with `WorkflowPaused` before checking the pending task.

### Requirement 1.5: WorkflowTaskCompleted Command

**User Story:** As a Tokeira developer, I want the Kernel to process workflow task completions and apply workflow commands, so that workflow code can express intent through the state machine.

#### Acceptance Criteria

1. WHEN an ordinary started task completes successfully, THE Kernel SHALL record `WorkflowTaskCompleted` and clear that task. An eligible speculative task carrying only update rejections can be discarded without a completion event.
2. WHEN the task matches and the pause check passes, THE Kernel SHALL honor command sequence errors before checking the completion's stored text or processing commands in order. The first error stops processing.
3. IF a declared close command is followed by another command, THEN THE RPC SHALL return `InvalidArgument` without committing. For example, a close followed by a timer gives `invalid command sequence` even if the close lacks its attributes.
4. WHEN a successful completion forces a new task on a running workflow without a pending task, THE Kernel SHALL schedule one.
5. WHEN a WorkflowTaskCompleted command is received with no pending WFT, THE Kernel SHALL reject with NoPendingWorkflowTask.
6. WHEN a WorkflowTaskCompleted command is received and the pending WFT has no started_event_id, THE Kernel SHALL reject with WorkflowTaskNotStarted.
7. WHEN a started task has a different logical sequence from the completion token, THE Kernel SHALL reject with `WorkflowTaskSeqMismatch`.
8. WHEN the sequence matches a started task but the attempt or started event ID differs, THE Kernel SHALL reject with `WorkflowTaskTokenMismatch`.
9. WHEN a completion names a closed run or a stale task, THE RPC SHALL return `NotFound` with `Workflow task not found.` before reporting an invalid sequence or stored text. A missing run gives the lookup error with the workflow and run IDs when the token carries them.
10. WHEN a forced completion matches a paused run, THE Kernel SHALL reject it with `ForcedWorkflowTaskWhilePaused` before reporting a sequence error.
11. WHEN a declared type lacks its own attributes, THE task SHALL fail with the corresponding cause at that command's position. An unknown type instead fails sequence validation. A close with buffered events gives `UNHANDLED_COMMAND` before its attribute error.
12. WHEN command validation returns `InvalidCommandAttributes`, THE runtime SHALL discard the proposed completion and submit the corresponding task failure. The RPC answers `InvalidArgument` with the cause and message. For example, a duplicate timer on attempt one records the failure. A later attempt skips another failure for that cause.
13. WHEN a heartbeat expires, THE Kernel SHALL time out the task without recording a completion and THE RPC SHALL answer `NotFound` with `workflow task heartbeat timeout`, unless the sticky queue or identity the timeout would store contains NUL. In that case the RPC returns `InvalidArgument` without committing.

### Requirement 1.6: Workflow Commands — ScheduleActivity and StartTimer

**User Story:** As a Tokeira developer, I want the Kernel to schedule activities and start timers from workflow commands, so that workflows can perform external work and delay execution.

#### Acceptance Criteria

1. WHEN an activity schedule passes validation, THE Kernel SHALL record the schedule, upsert activity state and arrange dispatch unless paused.
2. IF an activity ID is open after the attribute, input size and pending count checks, THEN THE Kernel SHALL return `InvalidCommandAttributes` with `SCHEDULE_ACTIVITY_DUPLICATE_ID`.
3. WHEN a valid timer start has an unused ID, THE Kernel SHALL emit `TimerStarted`, create timer state and issue `TimerOp::Upsert`.
4. IF the timer ID is already open, THEN THE Kernel SHALL return `InvalidCommandAttributes` with `START_TIMER_DUPLICATE_ID` before checking for NUL. An empty wire ID gives `BAD_START_TIMER_ATTRIBUTES` during attribute validation.

### Requirement 1.7: Workflow Commands — CompleteWorkflow, FailWorkflow, UpsertMemo, UpsertSearchAttributes, RequestNewWorkflowTask

**User Story:** As a Tokeira developer, I want the Kernel to handle terminal workflow commands and metadata mutations, so that workflows can complete, fail, and update their metadata.

#### Acceptance Criteria

1. WHEN a CompleteWorkflow workflow command passes the buffered event and attribute checks, THE Kernel SHALL emit a WorkflowExecutionCompleted event and close the run with ExecutionStatus::Completed.
2. WHEN a FailWorkflow workflow command passes the buffered event and attribute checks, THE Kernel SHALL emit a WorkflowExecutionFailed event and close the run with ExecutionStatus::Failed.
3. WHEN an UpsertMemo workflow command is received, THE Kernel SHALL update the memo on WorkflowState and emit a ProjectionOp::UpsertExecution.
4. WHEN an UpsertSearchAttributes workflow command is received, THE Kernel SHALL update the search attributes on WorkflowState and emit a ProjectionOp::UpsertExecution.
5. WHEN a RequestNewWorkflowTask workflow command is received and the run is open with no pending WFT, THE Kernel SHALL schedule a workflow task.
6. WHEN a RequestNewWorkflowTask workflow command is received and a WFT is already pending, THE Kernel SHALL treat the command as a no-op.

### Requirement 1.8: ActivityResolved Command

**User Story:** As a Tokeira developer, I want the Kernel to process activity resolutions, so that workflow code can observe activity results.

#### Acceptance Criteria

1. WHEN an ActivityResolved command is received for an open activity with a Completed resolution, THE Kernel SHALL emit an ActivityTaskCompleted event.
2. WHEN an ActivityResolved command is received for an open activity with a Failed resolution, THE Kernel SHALL emit an ActivityTaskFailed event.
3. WHEN an ActivityResolved command is received, THE Kernel SHALL remove the activity from the activities map and push an ActivityOp::Delete.
4. WHEN an ActivityResolved command is received and no WFT is pending, THE Kernel SHALL schedule a workflow task.
5. WHEN an ActivityResolved command is received for an unknown activity_id, THE Kernel SHALL reject with UnknownActivity.
6. WHEN a known activity reports cancellation without a request, THE Kernel SHALL reject with `ActivityCancelNotRequested` before checking start state. A direct non-timeout response without a start gives `ActivityResponseBeforeStart`.

### Requirement 1.9: TimerDue Command

**User Story:** As a Tokeira developer, I want the Kernel to process timer firings, so that workflow code can observe timer expirations.

#### Acceptance Criteria

1. WHEN an open timer is due at millisecond precision, THE Kernel SHALL append or buffer `TimerFired`.
2. WHEN a TimerDue command is received, THE Kernel SHALL remove the timer from the timers map and push a TimerOp::Delete.
3. WHEN a TimerDue command is received and no WFT is pending, THE Kernel SHALL schedule a workflow task.
4. WHEN the timer ID is missing or its deadline falls in a later millisecond than the delivery time, THE Kernel SHALL reject `TimerDue` with `UnknownTimer`.

### Requirement 1.10: TransitionBuilder Mechanics

**User Story:** As a Tokeira developer, I want the TransitionBuilder to enforce structural invariants during transition assembly, so that every transition is well-formed.

#### Acceptance Criteria

1. THE TransitionBuilder SHALL take ownership of the current WorkflowState and a `now` timestamp on construction.
2. WHEN the TransitionBuilder emits an event, THE TransitionBuilder SHALL assign the next contiguous Event_ID starting from `last_event_id + 1`.
3. WHEN the run can take a workflow task, THE builder SHALL set the pending task and arrange dispatch with the current queue preference. A transient retry can defer writing the scheduled event until the task completes.
4. WHEN the TransitionBuilder's `close` is called, THE TransitionBuilder SHALL set terminal status, clear pending WFT, clear StickyAffinity, and emit a ProjectionOp::CloseExecution.
5. WHEN the TransitionBuilder's `finish` is called, THE TransitionBuilder SHALL increment transition_seq exactly once and return the assembled Transition.

### Requirement 1.11: At-Most-One-WFT Invariant

**User Story:** As a Tokeira developer, I want the Kernel to maintain at most one pending WFT at any time, so that wakeup amplification is prevented during signal floods.

#### Acceptance Criteria

1. THE Kernel SHALL maintain the invariant that at most one workflow task is pending at any time for a given run.
2. WHEN a command would normally trigger a WFT and a WFT is already pending, THE Kernel SHALL NOT schedule a second workflow task.
3. WHEN a Transition is produced, THE Transition's next_state SHALL contain at most one PendingWorkflowTask.

### Requirement 1.12: Request Deduplication

**User Story:** As a Tokeira developer, I want the Kernel to emit request dedupe ops for external commands, so that idempotent handling is possible across retries and partial failures.

#### Acceptance Criteria

1. WHEN a command carries a RequestContext (Start, Signal), THE Kernel SHALL emit a RequestDedupeOp containing the request_id.
2. WHEN processing `WorkflowTaskStarted`, an ordinary `WorkflowTaskCompleted`, `ActivityResolved` or `TimerDue`, THE Kernel SHALL omit request deduplication. A discarded speculative completion records a key derived from task sequence and attempt.

### Requirement 1.13: Reject Taxonomy — Foundation

**User Story:** As a Tokeira developer, I want the Kernel to produce precise, enumerated rejection reasons, so that the runtime can act on rejections programmatically.

#### Acceptance Criteria

1. THE Kernel SHALL reject with RunAlreadyExists when Start is called for an existing run.
2. WHEN a command requires an existing run and the run is absent, THE Kernel SHALL reject with `MissingRun`.
3. WHEN a command requires an open run and the run is closed, THE Kernel SHALL reject with `RunClosed`.
4. WHEN task start or completion reaches the pending task check and finds none, THE Kernel SHALL reject with `NoPendingWorkflowTask`.
5. WHEN a task start or completion reaches the sequence check and the sequence differs, THE Kernel SHALL reject with `WorkflowTaskSeqMismatch`.
6. WHEN a task start matches an already started task’s sequence, THE Kernel SHALL reject with `WorkflowTaskAlreadyStarted`.
7. WHEN the task sequence matches but the attempt or started event ID differs, THE Kernel SHALL reject the completion with `WorkflowTaskTokenMismatch`.
8. WHEN a validated activity schedule would reuse an open ID, THE Kernel SHALL return `InvalidCommandAttributes` with `SCHEDULE_ACTIVITY_DUPLICATE_ID`.
9. WHEN a validated timer start would reuse an open ID, THE Kernel SHALL return `InvalidCommandAttributes` with `START_TIMER_DUPLICATE_ID`.
10. THE Kernel SHALL reject with UnknownActivity when ActivityResolved references an unknown activity.
11. WHEN a timer is absent or not yet due at millisecond precision, THE Kernel SHALL reject `TimerDue` with `UnknownTimer`.
12. WHEN a direct kernel call reaches a command after a successful close, THE Kernel SHALL return `CommandsAfterClose` with its index. The public RPC detects this sequence before applying the commands.

### Requirement 1.14: Timeout Configuration on Start

**User Story:** As a Tokeira developer, I want the Kernel to record timeout configuration on WorkflowState at start time, so that the runtime can enforce workflow-level timeouts.

#### Acceptance Criteria

1. WHEN a Start command includes workflow_execution_timeout, workflow_run_timeout, or workflow_task_timeout, THE Kernel SHALL record those values on WorkflowState.
2. THE runtime SHALL deliver workflow and run timeouts. THE Kernel SHALL check for an expired workflow task heartbeat using the time supplied with the completion.

### Requirement 1.15: Retry Policy Recording on Start

**User Story:** As a Tokeira developer, I want the Kernel to record retry policy and attempt count on WorkflowState at start time, so that the runtime can make retry decisions on failure or timeout.

#### Acceptance Criteria

1. WHEN a Start command includes a retry_policy, THE Kernel SHALL record the retry_policy on WorkflowState.
2. WHEN a Start command includes an attempt count, THE Kernel SHALL record the attempt on WorkflowState.
3. THE Kernel SHALL NOT evaluate retry policy logic; retry decisions are a runtime concern.

---

## Feature 2: WFT Failure and Timeout Recovery

**Depends on:** Feature 1

### Requirement 2.1: WorkflowTaskFailed Command

**User Story:** As a Tokeira developer, I want the Kernel to handle workflow task failures, so that non-determinism errors and invalid commands can be recovered from via retry.

#### Acceptance Criteria

1. WHEN the first attempt of a matching started task fails, THE Kernel SHALL emit `WorkflowTaskFailed` with the task IDs, cause, details and identity. Transient retry failures do not add another such event.
2. WHEN processing a worker failure, THE Kernel SHALL retire the started attempt so its token cannot complete the retry.
3. WHEN a retry is due and the run can accept work, THE Kernel SHALL dispatch the replacement task.
4. WHEN a WorkflowTaskFailed command is received with no pending WFT, THE Kernel SHALL reject with NoPendingWorkflowTask.
5. WHEN a worker reports failure for an unstarted task, THE Kernel SHALL reject with `WorkflowTaskNotStarted`. Reset can supply a start for a scheduled task at the fork.

### Requirement 2.2: WorkflowTaskTimedOut Command

**User Story:** As a Tokeira developer, I want the Kernel to handle workflow task timeouts, so that unresponsive workers do not block workflow progress.

#### Acceptance Criteria

1. WHEN a matching first attempt exceeds start-to-close, THE Kernel SHALL record `WorkflowTaskTimedOut` with both task event IDs. A schedule-to-start timeout records no started event ID.
2. WHEN a task times out, THE Kernel SHALL retire that attempt.
3. WHEN a WorkflowTaskTimedOut command is received, THE Kernel SHALL clear StickyAffinity on the run state.
4. WHEN a task timeout requires redispatch and the run can accept work, THE Kernel SHALL schedule the next task without sticky preference.
5. WHEN a WorkflowTaskTimedOut command is received with no pending WFT, THE Kernel SHALL reject with NoPendingWorkflowTask.
6. WHEN a start-to-close timeout names an unstarted task, THE Kernel SHALL reject with `WorkflowTaskNotStarted`. A schedule-to-start timeout requires an unstarted task and gives `WorkflowTaskTokenMismatch` if it has started.

---

## Feature 3: Cancel and Terminate

**Depends on:** Feature 1

After execution validation, a nonempty run ID selects that run, and an empty one selects the current run. A nonempty first execution run ID selects the current run regardless of the run ID. The kernel checks closed status before comparing that first ID as sent. A mismatch on an open run gives `FirstExecutionRunMismatch` and the RPC answers `NotFound` (`service/history/api/requestcancelworkflow/api.go:31-61 @ v1.32.0`, `service/history/api/terminateworkflow/api.go:31-57 @ v1.32.0`).

### Requirement 3.1: Cancel Command (Top-Level)

**User Story:** As a Tokeira developer, I want the Kernel to record cancellation requests, so that workflows can be gracefully stopped with an opportunity for cleanup.

#### Acceptance Criteria

1. WHEN a matching open run receives its first cancel request from another run, THE Kernel SHALL record the request ID, which proves the delivery to that run. WHEN the request is a client's, THE Kernel SHALL record none, since criterion 8 answers a repeat.
2. WHEN cancellation is first requested, THE Kernel SHALL append or buffer `WorkflowExecutionCancelRequested` with the reason and any external initiator.
3. WHEN cancellation is first requested on a runnable workflow without a pending task, THE Kernel SHALL schedule one.
4. WHEN a Cancel command is received and a WFT is already pending, THE Kernel SHALL NOT schedule a second workflow task.
5. THE Kernel SHALL NOT close the run on Cancel; cancellation is a cooperative two-phase operation.
6. WHEN a Cancel command is received for a missing run, THE Kernel SHALL reject with MissingRun.
7. WHEN cancellation targets a closed run, THE call SHALL succeed without a cancellation event, even if the first execution run ID differs.
8. WHEN cancellation is already requested on an open run, THE Kernel SHALL compare the first execution run ID before treating the repeat request as a no-op.

### Requirement 3.2: Terminate Command (Top-Level)

**User Story:** As a Tokeira developer, I want the Kernel to immediately terminate a workflow run, so that hard-stop semantics are available without consulting the worker.

#### Acceptance Criteria

1. WHEN a termination passes the open-run and first execution run ID checks, THE Kernel SHALL record the request ID for deduplication.
2. WHEN a Terminate command is received, THE Kernel SHALL emit a WorkflowExecutionTerminated event carrying the reason, optional details, and caller identity.
3. WHEN a Terminate command is received, THE Kernel SHALL close the run with ExecutionStatus::Terminated (set terminal status, clear pending WFT, clear StickyAffinity).
4. WHEN a Terminate command is received, THE Kernel SHALL emit a ProjectionOp::CloseExecution with Terminated status.
5. WHEN a run is terminated, THE Kernel SHALL retain pending activities for Describe and SHALL NOT emit `ActivityOp::Delete` for them.
6. WHEN a Terminate command is received, THE Kernel SHALL clear the timers map and emit a TimerOp::Delete for each open timer.
7. WHEN a Terminate command is received and open child workflows exist, THE Kernel SHALL apply Parent Close Policy for each open child.
8. WHEN a Terminate command is received for a missing run, THE Kernel SHALL reject with MissingRun.
9. WHEN termination targets a closed run, THE Kernel SHALL reject with `RunClosed` before comparing the first execution run ID. The RPC returns `NotFound`.

### Requirement 3.3: CancelWorkflow Workflow Command

**User Story:** As a Tokeira developer, I want the Kernel to handle the CancelWorkflow workflow command, so that workflow code can confirm cancellation after cleanup.

#### Acceptance Criteria

1. WHEN a CancelWorkflow workflow command passes the buffered event and attribute checks, THE Kernel SHALL emit a WorkflowExecutionCanceled event.
2. WHEN a CancelWorkflow workflow command is received, THE Kernel SHALL close the run with ExecutionStatus::Canceled.

### Requirement 3.4: RequestCancelActivity Workflow Command

**User Story:** As a Tokeira developer, I want the Kernel to handle activity cancellation requests from workflow code, so that workflows can request cancellation of in-progress activities.

#### Acceptance Criteria

1. WHEN the first cancellation names a pending activity or one whose finish is buffered, THE Kernel SHALL record `ActivityTaskCancelRequested` for that scheduled event ID.
2. WHEN cancellation names a started activity, THE Kernel SHALL mark it pending cancellation. An unstarted activity is canceled and removed immediately. A buffered finish needs only the request event.
3. WHEN the started activity resolves as canceled, THE Kernel SHALL record `ActivityTaskCanceled` and delete the activity.
4. IF the wire scheduled event ID is nonpositive, the activity is missing without a buffered finish, or cancellation is already pending, THEN THE task SHALL fail with `BAD_REQUEST_CANCEL_ACTIVITY_ATTRIBUTES`.

### Requirement 3.5: CancelTimer Workflow Command

**User Story:** As a Tokeira developer, I want the Kernel to handle timer cancellation from workflow code, so that workflows can cancel pending timers.

#### Acceptance Criteria

1. WHEN a CancelTimer workflow command is received for an open timer, THE Kernel SHALL emit a TimerCanceled event.
2. WHEN canceling an open timer, THE Kernel SHALL remove the timer and issue `TimerOp::Delete`.
3. IF the fire is buffered, THEN THE Kernel SHALL replace it with `TimerCanceled`.
4. IF the wire timer ID is empty or the timer is missing with no buffered fire, THEN THE task SHALL fail with `BAD_CANCEL_TIMER_ATTRIBUTES`. An ID containing NUL gets the missing timer error.

### Requirement 3.6: Open Entity Cleanup on Terminal Close

**User Story:** As an operator, I want termination to remove timers and retain pending activity details so I can inspect the closed run.

#### Acceptance Criteria

1. WHEN the Kernel closes a run via Terminate, THE Kernel SHALL emit TimerOp::Delete for every open timer and SHALL NOT emit ActivityOp::Delete for any open activity.
2. WHEN the Kernel closes a run via Terminate, THE Kernel SHALL clear the timers map in next_state and keep every entry of the activities map.

### Requirement 3.7: ActivityResolved with Canceled and TimedOut Resolutions

**User Story:** As a Tokeira developer, I want the Kernel to handle all activity resolution types including Canceled and TimedOut, so that the full activity lifecycle is supported.

#### Acceptance Criteria

1. WHEN an ActivityResolved command is received with a TimedOut resolution, THE Kernel SHALL emit an ActivityTaskTimedOut event.
2. WHEN an ActivityResolved command is received with a Canceled resolution, THE Kernel SHALL emit an ActivityTaskCanceled event.

---

## Feature 4: ContinueAsNew and Workflow-Level Timeout

**Depends on:** Features 1, 3

### Requirement 4.1: ContinueAsNew Workflow Command

**User Story:** As a Tokeira developer, I want the Kernel to handle ContinueAsNew, so that workflows can checkpoint state into a successor run with fresh history.

#### Acceptance Criteria

1. WHEN a ContinueAsNew workflow command passes the buffered event and attribute checks, THE Kernel SHALL emit a WorkflowExecutionContinuedAsNew event carrying the new run ID, workflow type, task queue, input, memo, and search attributes.
2. WHEN a ContinueAsNew workflow command is received, THE Kernel SHALL close the current run with ExecutionStatus::ContinuedAsNew.
3. WHEN a ContinueAsNew workflow command is received, THE Kernel SHALL emit a ProjectionOp::CloseExecution with ContinuedAsNew status.
4. THE Kernel SHALL NOT create the successor run; the runtime reads the event, applies a Start command to an absent run, and commits both transitions together.

### Requirement 4.2: WorkflowExecutionTimedOut Command

**User Story:** As a Tokeira developer, I want the Kernel to handle workflow execution timeouts, so that workflows that exceed their configured timeout are terminated by the server.

#### Acceptance Criteria

1. WHEN a WorkflowExecutionTimedOut command is received for an open run, THE Kernel SHALL emit a WorkflowExecutionTimedOut event carrying the timeout type and retry state.
2. WHEN a WorkflowExecutionTimedOut command is received, THE Kernel SHALL close the run with ExecutionStatus::TimedOut.
3. WHEN a WorkflowExecutionTimedOut command is received, THE Kernel SHALL emit a ProjectionOp::CloseExecution with TimedOut status.
4. WHEN a WorkflowExecutionTimedOut command is received, THE Kernel SHALL clean up open entities (timers, children) and keep pending activities, using the same logic as Terminate.
5. WHEN a WorkflowExecutionTimedOut command is received and the workflow has a retry_policy, THE Kernel SHALL emit retry metadata (attempt count, retry state) for the runtime to decide whether to create a retry run.

### Requirement 4.3: Workflow-Level Retry Metadata Emission

**User Story:** As a Tokeira developer, I want the Kernel to emit retry metadata on failure and timeout, so that the runtime can make informed retry decisions.

#### Acceptance Criteria

1. WHEN a FailWorkflow command closes a run and the workflow has a retry_policy, THE Kernel SHALL emit the current attempt count and retry state in the WorkflowExecutionFailed event.
2. WHEN a WorkflowExecutionTimedOut command closes a run and the workflow has a retry_policy, THE Kernel SHALL emit the current attempt count and retry state in the WorkflowExecutionTimedOut event.
3. THE Kernel SHALL NOT evaluate retry policy logic (max attempts, non-retryable error types, backoff); retry decisions are a runtime concern.

---

## Feature 5: Child Workflows

**Depends on:** Features 1, 3

### Requirement 5.1: StartChildWorkflow Workflow Command

**User Story:** As a Tokeira developer, I want the Kernel to initiate child workflow executions from workflow commands, so that workflows can compose other workflows.

#### Acceptance Criteria

1. WHEN a child start passes validation, THE Kernel SHALL record its initiation.
2. WHEN the workflow ID is free, THE Kernel SHALL add an entry with the initiated event ID and close policy, without a run ID or started event ID.
3. WHEN the Kernel adds that entry, THE Kernel SHALL dispatch the child start.
4. WHEN a pending child holds the ID, THE Kernel SHALL preserve the entry and skip dispatch for the new initiation. If the parent stays open, it records or buffers `StartChildWorkflowExecutionFailed` with `WORKFLOW_ALREADY_EXISTS` after the completion's other events and requests a task if none is pending. A closing completion omits the failure.

### Requirement 5.2: ChildStartConfirmed Command

**User Story:** As a Tokeira developer, I want the Kernel to record child workflow start confirmations, so that the parent can track child lifecycle.

#### Acceptance Criteria

1. WHEN a matching unconfirmed child starts, THE Kernel SHALL record or buffer `ChildWorkflowExecutionStarted` and update the child entry with the event and run IDs.
2. WHEN a matching unconfirmed start fails, THE Kernel SHALL record or buffer the start failure and remove that entry.
3. WHEN a first confirmation arrives without a pending task, THE Kernel SHALL request a workflow task.
4. WHEN a ChildStartConfirmed command is received for an unknown child, THE Kernel SHALL reject with UnknownChild.
5. IF the initiation differs, THEN THE Kernel SHALL reject with `StaleChildConfirmation` before comparing confirmed runs. A repeat success for the same run is a no-op and a conflicting confirmation gives `ChildStartAlreadyConfirmed`.

### Requirement 5.3: ChildResolved Command

**User Story:** As a Tokeira developer, I want the Kernel to process child workflow resolutions, so that the parent workflow can observe child completion.

#### Acceptance Criteria

1. WHEN a ChildResolved command is received for a known open child, THE Kernel SHALL emit the appropriate event (ChildWorkflowExecutionCompleted, Failed, Canceled, Terminated, or TimedOut) based on the child's terminal status.
2. WHEN a ChildResolved command is received, THE Kernel SHALL remove the child from the open children map.
3. WHEN a ChildResolved command is received and no WFT is pending, THE Kernel SHALL schedule a workflow task.
4. WHEN a ChildResolved command is received for an unknown child, THE Kernel SHALL reject with UnknownChild.
5. IF a supplied result identity conflicts with the initiation or the confirmed or prepared first child run, THEN THE Kernel SHALL reject with `StaleChildResult` before removing the child.

### Requirement 5.4: Parent Close Policy

**User Story:** As a Tokeira developer, I want the Kernel to apply Parent Close Policy when a parent workflow closes, so that child workflows are handled according to the configured policy.

#### Acceptance Criteria

1. WHEN a parent workflow closes (via Terminate, TimedOut, Completed, Failed, Canceled, or ContinuedAsNew) and started children exist with ParentClosePolicy::Terminate, THE Kernel SHALL emit dispatch ops to terminate those children.
2. WHEN a parent workflow closes and started children exist with ParentClosePolicy::RequestCancel, THE Kernel SHALL emit dispatch ops to send cancel requests to those children.
3. WHEN a parent workflow closes and open children exist with ParentClosePolicy::Abandon, THE Kernel SHALL take no action for those children.
4. WHEN Parent Close Policy is applied, THE Kernel SHALL remove the affected children from the open children map in next_state.

---

## Feature 6: External Signals and Cancel Requests

**Depends on:** Features 1, 3

### Requirement 6.1: SignalExternalWorkflowExecution Workflow Command

**User Story:** As a Tokeira developer, I want the Kernel to initiate external workflow signals from workflow commands, so that workflows can signal other workflow executions.

#### Acceptance Criteria

1. WHEN a signal passes target and command validation, THE Kernel SHALL record `SignalExternalWorkflowExecutionInitiated`.
2. WHEN a SignalExternalWorkflowExecution workflow command is received, THE Kernel SHALL add a PendingExternalSignal entry to the pending external signals map tracking the initiated_event_id, target workflow ID, optional target run ID, and signal name.
3. WHEN a SignalExternalWorkflowExecution workflow command is received, THE Kernel SHALL push a DispatchOp::SignalExternalWorkflow.
4. WHEN validating a signal, THE server SHALL resolve the target namespace before its attributes, then check the workflow ID, optional run ID with `uuid.Validate`, and signal name in order. An invalid run ID or empty signal name fails the task with `BAD_SIGNAL_WORKFLOW_EXECUTION_ATTRIBUTES`.
5. WHEN the target namespace cannot be found, THE RPC SHALL return `NamespaceNotFound` without committing unless an earlier check failed. The pending signal limit and input size precede the target ID check for NUL.

### Requirement 6.2: ExternalSignalResolved Command

**User Story:** As a Tokeira developer, I want the Kernel to process external signal resolutions, so that workflow code can observe whether the signal was delivered.

#### Acceptance Criteria

1. WHEN an ExternalSignalResolved command is received with a success variant for a known pending external signal, THE Kernel SHALL emit an ExternalWorkflowExecutionSignaled event and remove the entry from the pending set.
2. WHEN an ExternalSignalResolved command is received with a failure variant, THE Kernel SHALL emit a SignalExternalWorkflowExecutionFailed event and remove the entry from the pending set.
3. WHEN an ExternalSignalResolved command is received and no WFT is pending, THE Kernel SHALL schedule a workflow task.
4. WHEN an ExternalSignalResolved command is received for an unknown pending signal, THE Kernel SHALL reject with UnknownExternalSignal.

### Requirement 6.3: RequestCancelExternalWorkflowExecution Workflow Command

**User Story:** As a Tokeira developer, I want the Kernel to initiate external workflow cancel requests from workflow commands, so that workflows can request cancellation of other workflow executions.

#### Acceptance Criteria

1. WHEN an external cancel passes validation, THE Kernel SHALL record `RequestCancelExternalWorkflowExecutionInitiated`.
2. WHEN a RequestCancelExternalWorkflowExecution workflow command is received, THE Kernel SHALL add a PendingExternalCancel entry to the pending external cancels map.
3. WHEN a RequestCancelExternalWorkflowExecution workflow command is received, THE Kernel SHALL push a DispatchOp::RequestCancelExternalWorkflow.
4. WHEN validating an external cancel, THE server SHALL check the target namespace, workflow ID and optional run ID in order. An invalid run ID or a cancel of a child initiated earlier in the same completion fails the task with `BAD_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_ATTRIBUTES`. The pending cancel limit precedes the target ID check for NUL.

### Requirement 6.4: ExternalCancelResolved Command

**User Story:** As a Tokeira developer, I want the Kernel to process external cancel resolutions, so that workflow code can observe whether the cancel request was delivered.

#### Acceptance Criteria

1. WHEN an ExternalCancelResolved command is received with a success variant for a known pending external cancel, THE Kernel SHALL emit an ExternalWorkflowExecutionCancelRequested event and remove the entry from the pending set.
2. WHEN an ExternalCancelResolved command is received with a failure variant, THE Kernel SHALL emit a RequestCancelExternalWorkflowExecutionFailed event and remove the entry from the pending set.
3. WHEN an ExternalCancelResolved command is received and no WFT is pending, THE Kernel SHALL schedule a workflow task.
4. WHEN an ExternalCancelResolved command is received for an unknown pending cancel, THE Kernel SHALL reject with UnknownExternalCancel.

---

## Feature 7: Updates

**Depends on:** Feature 1

### Requirement 7.1: Update Command (Top-Level)

**User Story:** As a caller, I want admission and acceptance to be distinguishable so I can tell when a worker has accepted my update.

#### Acceptance Criteria

1. WHEN an update passes run, duplicate and admission checks, THE Kernel SHALL record its request ID for deduplication. [`.kiro/specs/v132-lifecycle-fidelity/`](../v132-lifecycle-fidelity/requirements.md) specifies how update limits precede the check for callbacks without a request ID.
2. WHEN admitting an update, THE Kernel SHALL track its ID without emitting `WorkflowExecutionUpdateAccepted`.
3. WHEN the worker accepts the update, THE Kernel SHALL record acceptance and move the ID from admitted to pending.
4. WHEN admitting an update without a pending task, THE Kernel SHALL request a speculative workflow task.
5. WHEN an Update command is received and a WFT is already pending, THE Kernel SHALL NOT schedule a second workflow task.
6. WHEN an Update command is received for a missing run, THE Kernel SHALL reject with MissingRun.
7. WHEN an Update command is received for a closed run, THE Kernel SHALL reject with RunClosed.
8. IF the ID is already pending or already admitted without an eligible readmission, THEN THE Kernel SHALL reject the direct update with `DuplicateUpdateId` before applying the admission limits.

### Requirement 7.2: UpdateCompleted Workflow Command

**User Story:** As a Tokeira developer, I want the Kernel to record update completions from workflow code, so that update callers can receive results.

#### Acceptance Criteria

1. WHEN an UpdateCompleted workflow command is received for a known pending update, THE Kernel SHALL emit a WorkflowExecutionUpdateCompleted event.
2. WHEN an UpdateCompleted workflow command is received, THE Kernel SHALL remove the update from the pending updates map.
3. WHEN an UpdateCompleted workflow command is received for an unknown update_id, THE Kernel SHALL reject with UnknownUpdate.

### Requirement 7.3: UpdateRejected Workflow Command

**User Story:** As a Tokeira developer, I want the Kernel to record update rejections from workflow code, so that update callers can receive rejection reasons.

#### Acceptance Criteria

1. WHEN a worker rejects an update, THE Kernel SHALL leave the rejection out of workflow history.
2. WHEN a direct `UpdateRejected` command is applied, THE Kernel SHALL clear the ID from admitted and pending updates.
3. IF neither set contains the ID, THEN THE direct `UpdateRejected` command SHALL succeed without changing either set. The wire protocol checks the update message separately.

### Requirement 7.4: ProtocolMessage Workflow Command

**User Story:** As a workflow author, I want the worker’s update messages processed at their command positions so that acceptance and completion events appear in order.

#### Acceptance Criteria

1. WHEN a protocol command references a message, THE server SHALL process that message at the command position. A missing referenced message fails the task with `BAD_UPDATE_WORKFLOW_EXECUTION_MESSAGE`.
2. THE ProtocolMessage SHALL NOT emit a standalone history event; it is a sequencing directive.

---

## Feature 8: Markers and Execution Options

**Depends on:** Feature 1

### Requirement 8.1: RecordMarker Workflow Command

**User Story:** As a Tokeira developer, I want the Kernel to record opaque markers in history, so that SDKs can persist side effects, local activity results, and version markers for stable replay.

#### Acceptance Criteria

1. WHEN a RecordMarker workflow command is received within WorkflowTaskCompleted, THE Kernel SHALL emit a MarkerRecorded event carrying the marker name, details map, failure details, and header.
2. WHEN a RecordMarker workflow command is received, THE Kernel SHALL NOT modify WorkflowState beyond appending the history event.
3. WHEN a RecordMarker workflow command is received, THE Kernel SHALL NOT emit any dispatch ops or projection ops.

### Requirement 8.2: UpdateExecutionOptions Command (Top-Level)

**User Story:** As a Tokeira developer, I want the Kernel to handle execution option updates, so that operators can modify versioning overrides and completion callbacks on running workflows.

#### Acceptance Criteria

1. WHEN execution options change or attachments are recorded, THE Kernel SHALL emit no RequestDedupeOp. An unchanged request without attachments returns a no-op, and so does one that attaches a start's request ID which the run already records for a start or an update.
2. WHEN the request changes the run, THE Kernel SHALL record `WorkflowExecutionOptionsUpdated` with the applicable changes.
3. WHEN an UpdateExecutionOptions command is received, THE Kernel SHALL update the relevant fields (versioning_override, completion_callbacks) on WorkflowState.
4. WHEN an UpdateExecutionOptions command is received for a missing run, THE Kernel SHALL reject with MissingRun.
5. WHEN an UpdateExecutionOptions command is received for a closed run, THE Kernel SHALL reject with RunClosed.
6. WHEN resolving an implied pin, THE server SHALL check open status and the effective behavior before override validation, as specified in [`.kiro/specs/v132-worker-deployments/`](../v132-worker-deployments/requirements.md).

---

## Feature 9: Nexus Operations

**Depends on:** Features 1, 3

### Requirement 9.1: ScheduleNexusOperation Workflow Command

**User Story:** As a Tokeira developer, I want the Kernel to schedule Nexus operations from workflow commands, so that workflows can invoke cross-namespace services through typed contracts.

#### Acceptance Criteria

1. WHEN a schedule passes the command checks in [`.kiro/specs/v132-nexus/`](../v132-nexus/design.md), THE Kernel SHALL record `NexusOperationScheduled`.
2. WHEN the schedule succeeds, THE Kernel SHALL track the operation ID, scheduled event ID, endpoint, service and operation.
3. WHEN the schedule succeeds, THE Kernel SHALL dispatch the operation.
4. IF a direct schedule reuses a pending internal operation ID, THEN THE Kernel SHALL reject it with `DuplicateNexusOperationId`.

### Requirement 9.2: NexusOperationResolved Command

**User Story:** As a Tokeira developer, I want the Kernel to process Nexus operation resolutions, so that workflow code can observe Nexus operation results.

#### Acceptance Criteria

1. WHEN a first `Started` resolution passes the operation ID, scheduled event and delivery checks, THE Kernel SHALL record or buffer `NexusOperationStarted` and keep the operation pending.
2. WHEN a NexusOperationResolved command is received with a Completed variant, THE Kernel SHALL emit a NexusOperationCompleted event and remove the operation from the pending set.
3. WHEN a NexusOperationResolved command is received with a Failed variant, THE Kernel SHALL emit a NexusOperationFailed event and remove the operation from the pending set.
4. WHEN a NexusOperationResolved command is received with a Canceled variant, THE Kernel SHALL emit a NexusOperationCanceled event and remove the operation from the pending set.
5. WHEN a NexusOperationResolved command is received with a TimedOut variant, THE Kernel SHALL emit a NexusOperationTimedOut event and remove the operation from the pending set.
6. WHEN a NexusOperationResolved command results in a terminal resolution and no WFT is pending, THE Kernel SHALL schedule a workflow task.
7. WHEN a NexusOperationResolved command is received for an unknown operation, THE Kernel SHALL reject with UnknownNexusOperation.
8. WHEN a resolution matches the operation ID, THE Kernel SHALL check for `StaleNexusResolution` and then `StaleNexusAttempt` before rejecting a repeated start with `NexusOperationAlreadyStarted`.

### Requirement 9.3: CancelNexusOperation Workflow Command

**User Story:** As a Tokeira developer, I want the Kernel to handle Nexus operation cancellation requests from workflow commands, so that workflows can cancel pending Nexus operations.

#### Acceptance Criteria

1. WHEN the first cancel names a pending Nexus operation, THE Kernel SHALL record `NexusOperationCancelRequested`.
2. WHEN the operation is started, THE Kernel SHALL dispatch the cancellation. A request made before start waits for `Started`.
3. WHEN cancellation is pending, THE Kernel SHALL retain the operation until resolution or workflow close.
4. WHEN a cancel names an operation whose finish is buffered, THE Kernel SHALL record only the request without dispatch.
5. IF no pending operation or buffered finish matches, or a pending cancellation already exists, THEN THE task SHALL fail with `BAD_REQUEST_CANCEL_NEXUS_OPERATION_ATTRIBUTES`.

---

## Feature 10: Reset

**Depends on:** Features 1, 2, 3, 4

### Requirement 10.1: Reset Command (Top-Level)

**User Story:** As a Tokeira developer, I want the Kernel to handle workflow reset, so that operators can discard history after a chosen event and restart from that point.

#### Acceptance Criteria

1. WHEN applying a direct `Reset` command to an existing run with a valid fork, THE Kernel SHALL record the request ID.
2. WHEN applying that command, THE Kernel SHALL record `WorkflowTaskFailed` with `RESET_WORKFLOW` and the supplied fork event ID.
3. IF that run is open, THEN THE Kernel SHALL terminate it.
4. WHEN processing a reset RPC, THE runtime SHALL load the base history and use the kernel to replay the prefix and prepare the new run. Only a running current execution needs termination.
5. WHEN preparing the fork, THE Kernel SHALL match child events by workflow ID and initiation. After scheduling the new task it SHALL record `WORKFLOW_ALREADY_EXISTS` for each refused start in the prefix still missing its outcome.
6. IF the direct command's fork ID is nonpositive or exceeds the last event ID, THEN THE Kernel SHALL reject with `ResetConstraintViolation`. Preparing a fork also requires a prefix ending with a scheduled or started task.
7. WHEN the direct command has no base run, THE Kernel SHALL reject with `MissingRun`.
8. WHEN the base is closed, THE Kernel SHALL allow a valid reset without changing its terminal status.

---

## Cross-Cutting Requirements

### Requirement CC.1: Pending work limits

**User Story:** As a workflow author, I want a command that exceeds a pending limit to identify which limit I reached.

#### Acceptance Criteria

1. WHEN a command reaches an enabled pending limit for activities, children, external signals, external cancels or Nexus operations, THE Kernel SHALL return `InvalidCommandAttributes` with the corresponding limit cause.
2. THE Kernel SHALL use the limits supplied with the completion and evaluate counts at each command. Update admission checks its own limits.
3. WHEN checking the child limit, THE Kernel SHALL count starts in this completion that reuse a pending ID until their failures are recorded. For example, at the limit the next child command fails the task before checking its stored text for NUL.

### Requirement CC.2: Queries Are Outside the Kernel Boundary

**User Story:** As a Tokeira developer, I want queries to be handled entirely by the runtime, so that the Kernel remains focused on state transitions.

#### Acceptance Criteria

1. THE Kernel SHALL NOT process query commands; queries do not mutate state, produce history events, or create transitions.
2. THE Kernel SHALL NOT expose a query-handling interface.

### Requirement CC.3: Activity Retry and Heartbeat Are Runtime Concerns

**User Story:** As a Tokeira developer, I want activity retry and heartbeat to be handled by the runtime, so that the Kernel remains focused on single-transition correctness.

#### Acceptance Criteria

1. THE Kernel SHALL NOT retry activities; retry policy enforcement is a runtime concern.
2. THE Kernel SHALL NOT process heartbeat messages; heartbeat timeout detection is a runtime concern that results in an ActivityResolved command with TimedOut resolution.

### Requirement CC.4: Terminal State Absorption

**User Story:** As an operator, I want closed runs to stay closed when I retry a cancellation or reset a workflow.

#### Acceptance Criteria

1. WHEN a command requires an open run, THE Kernel SHALL reject a terminal run with `RunClosed`. Cancellation of a closed run succeeds without a new event. A closed run can serve as a reset base. Neither operation reopens it.
2. WHEN a run is closed within a transition, THE Kernel SHALL NOT schedule new workflow tasks, activities, or timers in the same transition after the close.

### Requirement CC.5: Reject Taxonomy — Full Set

**User Story:** As a Tokeira developer, I want the Kernel's Reject enum to cover all rejection reasons across all features, so that the runtime can handle every rejection programmatically.

#### Acceptance Criteria

1. THE Kernel SHALL distinguish these failures across command families.
   - `UnknownUpdate` for a direct `UpdateCompleted` without a pending update, `DuplicateUpdateId` for duplicate admission and `BadUpdateMessage` for an invalid protocol message.
   - UnknownChild for child resolution of unknown children (Feature 5)
   - UnknownExternalSignal for external signal resolution of unknown signals (Feature 6)
   - UnknownExternalCancel for external cancel resolution of unknown cancels (Feature 6)
   - UnknownNexusOperation for Nexus operation resolution of unknown operations (Feature 9)
   - `ChildStartAlreadyConfirmed` for a conflicting confirmation and `StaleChildResult` for an inconsistent result identity. A reused pending ID produces a child start outcome.
   - `DuplicateNexusOperationId` for a duplicate internal operation ID on a direct schedule.
   - ResetConstraintViolation for invalid reset parameters (Feature 10)
   - `InvalidCommandAttributes` carrying a `WorkflowTaskFailedCause` and optional message for command validation failures.

### Requirement CC.6: WorkflowState Target Shape

**User Story:** As a Tokeira developer, I want WorkflowState to evolve incrementally toward the target shape defined in the architecture doc, so that each feature adds only the fields it needs.

#### Acceptance Criteria

1. WHEN Feature 1 is implemented, THE WorkflowState SHALL include identity fields, lifecycle fields, WFT fields, sticky affinity, memo, search attributes, activities, timers, and timeout configuration.
2. THE WorkflowState SHALL track `cancel_requested` so a repeat request does not record a second cancellation event.
3. WHEN Feature 4 is implemented, THE WorkflowState SHALL include retry_policy, attempt, and cron_schedule fields.
4. WHEN Feature 5 is implemented, THE WorkflowState SHALL include a children map of ChildWorkflowState entries.
5. WHEN Feature 6 is implemented, THE WorkflowState SHALL include pending_external_signals and pending_external_cancels maps.
6. THE WorkflowState SHALL track admitted update IDs separately from pending accepted updates.
7. WHEN Feature 8 is implemented, THE WorkflowState SHALL include versioning_override and completion_callbacks fields.
8. WHEN Feature 9 is implemented, THE WorkflowState SHALL include a pending_nexus_operations map.

### Requirement CC.7: Dispatch Ops — Full Set

**User Story:** As a Tokeira developer, I want the Kernel to emit the full set of dispatch ops as features are implemented, so that the runtime knows what task delivery actions to perform.

#### Acceptance Criteria

1. THE Kernel SHALL emit EnqueueWorkflowTask dispatch ops for WFT scheduling (Feature 1).
2. THE Kernel SHALL emit EnqueueActivityTask dispatch ops for activity scheduling (Feature 1).
3. WHEN Feature 5 is implemented, THE Kernel SHALL emit StartChildWorkflow dispatch ops.
4. WHEN Feature 5 is implemented, THE Kernel SHALL emit dispatch ops for Parent Close Policy enforcement (TerminateChild, CancelChild).
5. WHEN Feature 6 is implemented, THE Kernel SHALL emit SignalExternalWorkflow and RequestCancelExternalWorkflow dispatch ops.
6. THE Kernel SHALL dispatch an accepted Nexus schedule and dispatch a pending cancellation once the operation has started.

### Requirement CC.8: Structural Invariants Across All Transitions

**User Story:** As a Tokeira developer, I want every Transition produced by the Kernel to satisfy structural invariants, so that correctness is verifiable by property tests.

#### Acceptance Criteria

1. FOR ALL Transitions produced by the Kernel, event IDs SHALL be contiguous within the transition.
2. FOR ALL state-changing kernel transitions, the transition sequence SHALL increment exactly once.
3. FOR ALL Transitions produced by the Kernel, next_state SHALL contain at most one PendingWorkflowTask.
4. FOR ALL Transitions where the run is closed, next_state SHALL NOT contain a PendingWorkflowTask.
5. FOR ALL Transitions where the run is closed, next_state SHALL have closed_at set.
6. FOR ALL transitions with emitted events, THE last event ID SHALL match the last emitted event. An event-free transition SHALL preserve the input event ID.
7. FOR ALL Transitions, every ActivityOp::Upsert SHALL have a corresponding entry in next_state.activities.
8. FOR ALL Transitions, every ActivityOp::Delete SHALL have no corresponding entry in next_state.activities.
9. FOR ALL Transitions, every TimerOp::Upsert SHALL have a corresponding entry in next_state.timers.
10. FOR ALL Transitions, every TimerOp::Delete SHALL have no corresponding entry in next_state.timers.
