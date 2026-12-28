# Pending children with the same workflow ID

## Introduction

A parent can ask to start the same workflow ID twice. For example, events
7 and 12 both request `invoice`. A start failure for 12 leaves 7 pending.
If 12 requests replacement, the parent can instead see 12 start and 7
terminate. Each event answers exactly one request.

Temporal server v1.32.0 defines the behaviour. The vendored Temporal API
v1.63.5 defines the fields. This contract covers command admission through
delivery, replay, reset, Describe and stored state. It uses the
[command checks](../v132-visibility-query-converter/design.md), the
[child lifecycle](../kernel-child-workflows/design.md), the
[outbound delivery contract](../outbound-dispatch-recovery/design.md)
and the in-process upgrade in `.kiro/specs/online-upgrades/`.

## Glossary

- **Initiation** means a parent's `StartChildWorkflowExecutionInitiated`
  event. Its event ID is unique within that parent run.
- **Pending child** means an initiation waiting for a start answer or
  waiting for its final outcome after a successful start.
- **Target** means a namespace and workflow ID. Its **current execution**
  is the run selected by the workflow ID at delivery.
- **Started** means `ChildWorkflowExecutionStarted` in the parent.
  The **first run** identifies the child's execution chain. The **final
  run** supplies its terminal event.
- **Fork** means the boundary of the history prefix copied into a reset
  run. The **original run** identifies a family of resets.
- A shard **has moved** when a node of this release has taken it. It never
  goes back to a node of release 0.9.1. Release 0.9.1 is the last one
  without this contract.

## Target state

Each pending initiation owns one entry and one start decision. Two
entries can name the same target even while only one run can be current
there. The command's reuse policy decides the outcome against that
target. Age does not delay replacement. Describe shows the children
pending when the parent closed, even after close work finishes. The
[design](design.md) specifies delivery order, reset and close safeguards
and the format for repeated IDs and the read-only copy at close. No
public API, SQL schema, configuration setting or compatibility pin changes.

## Evidence from current code

| Responsibility | Tokeira source | Temporal authority |
|---|---|---|
| Admission and identity | `crates/tokeira-kernel/src/state.rs:235-242,1562-1588`, `src/kernel.rs:7580-7582,7666-7710,7834-7872` in that crate | `service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:993-1008,1243-1263,1282-1296 @ v1.32.0`, `service/history/workflow/mutable_state_impl.go:6351-6413 @ v1.32.0` |
| Delivery and outcomes | `crates/tokeira-runtime/src/publisher/outbound/child.rs:23-51,213-241,375-465`, `crates/tokeira-kernel/src/kernel.rs:2994-3072,3085-3235` | `service/history/transfer_queue_active_task_executor.go:824-844,1095-1166,1374-1431,1697-1738 @ v1.32.0` |
| External targeting and Describe | `crates/tokeira-edge/src/grpc/translate.rs:5812-5822,7821-7832,7982-8004`, `crates/tokeira-engine/src/lib.rs:6174-6187` | `service/history/transfer_queue_active_task_executor.go:1620-1671 @ v1.32.0`, `service/history/api/describeworkflow/api.go:191-224 @ v1.32.0` |
| Parent close | `crates/tokeira-kernel/src/kernel.rs:5773-5794,10937-10970`, `crates/tokeira-storage/src/outbound.rs:433-466,577-626` | `service/history/workflow/mutable_state_impl.go:6386-6407,6451-6472 @ v1.32.0`, `service/history/transfer_queue_active_task_executor.go:1933-1994 @ v1.32.0` |
| Recovery and encoding | `crates/tokeira-runtime/src/runtime/reset.rs:120-173,259-289`, `crates/tokeira-storage/src/codec.rs:39-77,424-443,692-727`, `crates/tokeira-storage/src/memory.rs:1031-1077` | `service/history/ndc/workflow_resetter.go:1252-1346 @ v1.32.0`, `service/history/workflow/task_refresher.go:501-538 @ v1.32.0`. The byte format belongs to Tokeira. |

## Field policy

Paths below are relative to `proto/upstream/temporal/api/`. The table
covers the fields that select a child or travel with that selection.

| Surface and fields | Rule and invalid input | Recorded effect |
|---|---|---|
| Start in `command/v1/message.proto:194-227`, namespace, workflow ID, type (1–3), close policy (9), reuse policy (11) | Apply normal namespace and attribute validation. Default close to terminate and reuse to allow duplicate. A repeated workflow ID passes the ID check. | Preserve each target, type and effective policy on its own initiation (`history/v1/message.proto:748-798`). |
| Same command, queue, input, timeouts (4–8), control (10), retry, cron, header, memo, search attributes, build inheritance, priority, override (12–19) | Apply the normal field checks and defaults independently. A command error rejects the completion's effects. | Use only this command's attributes and its own inherited values when building its start and events. |
| Failure and Started in `history/v1/message.proto:799-826` | Select by initiated ID. Verify the workflow ID. Ignore obsolete deliveries. | Failure names the initiation, type and cause. Started names the initiation, first run, type and header. |
| Five terminal events in `history/v1/message.proto:827-895` | Check the initiation and chain. A mismatched outcome has no effect. | Name the initiation, its Started event and the final execution. Keep the terminal attributes for that event kind. |
| Cancel and signal in `command/v1/message.proto:106-137` | Resolve namespace and workflow ID with optional run ID. Validate the target before delivery. Child-only is cancel field 5 or signal field 6, default false. | Keep each operation's own initiation, target and child-only value (`history/v1/message.proto:643-659,687-706`). Preserve signal name, input, header and control under their command contracts. |
| External cancel reason, field 6 in `command/v1/message.proto:106-118` | Accept the string as supplied, including an empty string. | Record it in initiation field 6 and, on a new cancellation, target cause field 1 (`history/v1/message.proto:643-658,587-596`). |
| Pending children in `workflow/v1/message.proto:381-388` | One row per pending initiation, as of close for a closed parent. | Return `workflow_id` (1), `run_id` (2, first run or empty string before Started), `workflow_type_name` (3), `initiated_id` (4) and `parent_close_policy` (5). Describe makes no writes. |

## Requirements

### Requirement 1: Admit each initiation

**User Story** — As a workflow author, I want each valid start to reach
the target so that its reuse policy takes effect.

#### Acceptance Criteria

1. WHEN a valid child start commits, THE kernel SHALL record a distinct initiation even if another pending child has the same workflow ID.
2. WHILE the parent remains open, THE kernel SHALL keep each pending child under its own initiated event ID.
3. WHEN checking the pending limit, THE kernel SHALL count each outstanding initiation including earlier starts in this completion.
4. IF a positive limit is already reached, THEN THE server SHALL fail the workflow task with `PENDING_CHILD_WORKFLOWS_LIMIT_EXCEEDED` without committing partial commands.
5. WHEN a later cancel names a workflow ID initiated in the same completion, THE server SHALL fail the task with `BAD_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_ATTRIBUTES` after the normal target checks.
6. WHEN a signal names that ID, THE server SHALL apply ordinary signal validation without the same-completion cancel restriction.

### Requirement 2: Deliver the start independently

**User Story** — As a workflow author, I want a second start to meet
the execution running at delivery so that the result reflects its state.

#### Acceptance Criteria

1. WHEN an open parent commits an unanswered initiation, THE runtime SHALL derive one start operation identified by parent run and initiation.
2. WHEN delivering a distinct start, THE runtime SHALL apply the [reuse policy table](design.md#start-decision) to the latest execution in the target namespace.
3. WHEN a running child is replaced, THE runtime SHALL terminate that execution with the reason, details and identity in the design.
4. WHEN reuse or replacement is allowed, THE runtime SHALL permit it immediately, including at the same clock reading.
5. WHEN retrying a start, THE runtime SHALL reuse its committed request and run identity.
6. IF delivery has a transient or uncertain result, THEN THE runtime SHALL retry through bounded outbound discovery without recording a failure or holding a request, the parent lane or the shard.
7. WHEN the parent has closed, THE runtime SHALL suppress unstarted work and further parent history for that initiation.

### Requirement 3: Record the matching answer

**User Story** — As a worker, I want events linked to my commands so
that I can distinguish children with the same ID.

#### Acceptance Criteria

1. WHEN a start succeeds, THE parent SHALL record Started once for that initiation with the child's first run ID.
2. WHEN the target rejects the reuse or running conflict, THE parent SHALL record `StartChildWorkflowExecutionFailed` with `WORKFLOW_ALREADY_EXISTS` only for the rejected initiation.
3. WHEN a child chain ends, THE parent SHALL record its final outcome only against its own initiation and corresponding Started event.
4. IF a completion [verified against the original initiation and chain](design.md#reconnection-and-proof-of-delivery) arrives before confirmation, THEN THE parent SHALL record the missing Started before that outcome.
5. WHEN a start fails or a child finishes, THE kernel SHALL retire only the matching entry.
6. WHILE a workflow task is started, THE kernel SHALL buffer external child answers and wire their event references by initiation on flush.
7. WHEN an answer needs a workflow task, THE kernel SHALL schedule one only if the parent is runnable and has none pending.
8. IF an answer is duplicated, obsolete or ambiguous, THEN THE runtime SHALL leave the parent's history and other entries unchanged.
9. WHEN a child awaits its first task, THE runtime SHALL require proof for that initiation before releasing the task through start confirmation.

### Requirement 4: Address, inspect and close children

**User Story** — As an operator, I want each target and policy to be
visible so that I can tell which execution a request affects.

#### Acceptance Criteria

1. WHEN an external cancel or signal is delivered, THE runtime SHALL address the specified run or, for an empty run ID, the current execution.
2. WHEN a command specifies `child_workflow_only`, THE server SHALL preserve the flag through history, replay and delivery.
3. IF a child-only operation reaches the parent check and the target's parent workflow ID or run ID differs from the sender's, THEN THE server SHALL report `EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND` to the sender without changing the target.
4. WHEN listing pending children, THE server SHALL return every entry with all five fields in the field policy.
5. WHEN the parent closes, THE runtime SHALL derive each outstanding close obligation from that initiation's policy and verified chain.
6. WHEN the parent closes, THE kernel SHALL clear its active children without transferring them to a continue-as-new successor.
7. WHEN a parent closes, THE kernel SHALL record a read-only list with the five fields for each pending initiation, or an empty list if none are pending.
8. WHEN Describe selects a closed parent, THE server SHALL return exactly the entries pending at close, even after the children finish or the close intents retire.
9. THE recovery, delivery, reset and parent close paths SHALL never consult the Describe copy for work or child identity.
10. WHEN a workflow requests an external cancellation, THE server SHALL record the command's exact reason on its initiation, including an empty string.
11. WHEN local or peer delivery records a new cancellation request on a target whose shard has moved, THE server SHALL use that initiation's reason as the cause.

For example, a cancel with reason `invoice paid` puts `invoice paid` in
the sender's `reason` and the target's `cause`. A repeat leaves the first
cause intact (`service/history/historybuilder/event_factory.go:588-594,623-635 @ v1.32.0`,
`service/history/transfer_queue_active_task_executor.go:1620-1635 @ v1.32.0`,
`service/history/api/requestcancelworkflow/api.go:73-85 @ v1.32.0`).

### Requirement 5: Replay and reset

**User Story** — As an operator, I want recovery to preserve every
pending start so that a reset can reconnect or retry each one.

#### Acceptance Criteria

1. WHEN replaying a committed prefix and its durable buffer, THE kernel SHALL reconstruct the same child identities, links and outstanding answers as live execution.
2. WHEN resetting, THE server SHALL copy every pending initiation in the prefix and reapply each eligible matching child event at most once.
3. WHEN reapply ends, THE runtime SHALL regenerate start work for every still unanswered initiation without manufacturing an outcome.
4. WHEN a copied initiation finds a latest execution with the required parent workflow and original lineage, THE runtime SHALL reconnect it using the child's first run ID regardless of status, policy or original initiation number.
5. IF no related execution exists or the initiation is after the fork, THEN THE runtime SHALL use the ordinary start decision.
6. WHEN a reset reconnects several initiations to one chain, THE runtime SHALL retain the actual child relationship for release and result delivery.
7. IF a redirected result names an initiation that the reset run did not copy from the original parent, THEN THE runtime SHALL refuse the result without recording Started or an outcome, even when the event number and workflow ID match.
8. IF reapply encounters a terminal answer for a matching pending initiation without Started or a start failure for a matching initiation with Started, THEN THE server SHALL return `Internal` with the [masked operation error](design.md#reapply) and leave the store unchanged.
9. WHEN reapply encounters Started for an unknown initiation or one that already has Started, THE server SHALL skip it and continue checking the other answers.

### Requirement 6: Protect stored state across releases

**User Story** — As an operator, I want nodes of release 0.9.1 to read
every run while both releases serve, and no node to lose a pending child.

#### Acceptance Criteria

1. THE reader SHALL recover every supported workflow-ID-keyed entry by its stored initiation.
2. WHEN encoding a run, THE writer SHALL keep the TKW4 envelope and the layout that release 0.9.1 reads. It SHALL write the younger children of a repeated workflow ID in section 19 if and only if two active entries share an ID, and the Describe copy from close in section 18 if and only if the run carries one.
3. WHEN neither condition holds, THE writer SHALL preserve the run's encoding byte for byte.
4. WHEN snapshotting, THE store SHALL select version 10 exactly when a live or retained run has a repeated workflow ID or a Describe copy, and otherwise preserve the version 8 or 9 selection.
5. IF an envelope, section 18 or 19, or a snapshot is unsupported or inconsistent, THEN THE reader SHALL refuse it before serving or rewriting partial state.
6. WHILE nodes of both releases serve, THE server SHALL accept a start of a pending workflow ID for every parent whose shard has moved, whichever release owns the child's shard.
7. WHEN a node of this release takes a shard, THE node SHALL apply this contract to the shard's runs from the first command on, without a restart, a switch or an operator command.
8. THE store SHALL preserve the existing SQL keys and derive the same work from a decoded run as from the committed state.
9. IF a node of release 0.9.1 owns a child's shard and answers that child's start as obsolete because it sees only an older child of the same workflow ID, THEN THE sender SHALL record no answer, keep the start and try it again, until it is answered or the parent closes.
10. WHEN replaying committed history, THE kernel SHALL rebuild the same children whichever releases own the shards.
