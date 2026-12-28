# Design Document: Workflow Retry Chain (Kernel + Runtime + Edge)

## Overview

This feature adopts Temporal's **workflow-retry-on-failure** into tokeira: a run started with a
`RetryPolicy` that fails closes as `Failed` carrying `new_execution_run_id`, and the runtime starts an
attempt-N+1 successor run linked into a retry chain.

Requirements: [requirements.md](./requirements.md). **Blocked on Requirement 0** — the owner must accept
the two kernel-touching changes (a persisted event-schema field and a failure-close continuation input),
an Architectural change per the AGENTS classification because it alters state/event format and adds a new
observable successor run. **Requirement 0 accepted 2026-07-02 (owner); command shape = dedicated
`WorkflowTaskCompletedWithRetry`.** Implementation may proceed.

Ground truth is v1.31.0 (`TEMPORAL_SERVER_COMPAT`), read from the local `../temporal` checkout and the
vendored protos (AGENTS §8). Tokeira's implementation stays original — this adopts the observable
contract, not Temporal's Go structures.

### The gap in one picture

Tokeira today, FailWorkflow during WFT completion (`kernel.rs:3166`):

```
tokeira today                                v1.31.0 (required)
WorkflowExecutionFailed {                    WorkflowExecutionFailed {
  retry_state = InProgress                     retry_state = InProgress | MaximumAttemptsReached
                if retry_policy.is_some()                    | NonRetryableFailure | RetryPolicyNotSet
  // no new_execution_run_id field             new_execution_run_id = Some(R) when retrying, else None
}                                            }
// run closes; nothing else                  + attempt-N+1 successor run R starts (backoff-delayed WFT)
```

The retry outcome is hardcoded and no successor is started. This is why a retry test hangs: the corpus
helper reads the failed run, then polls for the successor run that never starts.

### Why the kernel pieces are minimal, and pure

The event-schema field has a direct in-kernel precedent: `WorkflowExecutionTimedOut` already carries
`new_execution_run_id: Option<RunId>` (`event.rs:130`). The failure-close continuation mirrors the
existing `CronContinuation` path (`Command::WorkflowTaskCompletedWithCron` +
`cron_continuation_for_completion`). Both changes are pure state-machine logic — the kernel *records* a
runtime-computed decision and *authors* the event; it performs no I/O, evaluates no backoff, and starts
no run. The retry *evaluation* (`retry.go` semantics) and *successor start* live in `tokeira-runtime`,
honouring kernel purity (AGENTS §2) and the "history is authority; dispatch/successor is a derived
effect" model.

### Ground-truth anchors

- FailWorkflow event authoring + successor id: `workflow_task_completed_handler.go:788-798 @ v1.31.0`.
- Retry decision + backoff: `service/history/workflow/retry.go:32-116`,
  `mutable_state_impl.go:1630-1649 @ v1.31.0`.
- Successor chain fields: `retry.go:307-310 @ v1.31.0`.
- Start-time defaults: `common/retrypolicy/retry_policy.go:32-67` via `workflow_handler.go:6600 @ v1.31.0`.
- CLOSE_EVENT chain-following: `service/history/api/get_history_util.go:556-616 @ v1.31.0`; corpus
  helper `tests/testcore/functional_test_base.go:588`.
- tokeira sites: `kernel.rs:3166` (FailWorkflow arm), `event.rs:548` (`WorkflowExecutionFailed`),
  `event.rs:130` (`WorkflowExecutionTimedOut` field precedent), `workflow_task.rs:469`
  (`cron_continuation_for_completion`), `lane.rs` (continue-as-new/cron successor block).

## Architecture

The original delivery below is refined by [atomic-successors](../atomic-successors/design.md)
for commit ordering and [successor-semantics](../successor-semantics/design.md) for
field sources and retry-to-cron selection. Successor creation is part of the
authoritative paired commit; dispatch remains a derived effect.

Changes span three planes; only the first two touch the kernel.

- **Kernel (Req 1.1, 1.2):** add the `new_execution_run_id` field; replace the hardcoded failure-close
  `retry_state` with a recorded `RetryContinuation` decision.
- **Runtime (Req 2.1, 2.2):** compute the `RetryContinuation` (from `workflow_retry`) and,
  on a committed Failed-with-retry close, start the successor run (mirroring the continue-as-new block).
- **Edge (Req 3.1, 3.2):** apply workflow retry-policy defaults at start; implement `FixFollowEvents` for
  CLOSE_EVENT-filtered reads (the piece that actually stops the corpus hang).

```mermaid
flowchart TD
    Worker -->|RespondWorkflowTaskCompleted with FailWorkflowExecution| RtCWT["runtime: complete_workflow_task"]
    RtCWT --> Eval["workflow_retry<br/>(retry.go semantics, mint successor id)"]
    Eval -->|retry| CmdR["failure-close command carrying<br/>RetryContinuation::Retry{run_id, backoff}"]
    Eval -->|terminal and no cron| CmdT["failure-close command carrying<br/>RetryContinuation::Terminal{retry_state}"]
    Eval -->|terminal with cron| CmdC["cron completion carrying evaluated retry state"]
    CmdR --> Kern["kernel: emit WorkflowExecutionFailed<br/>{retry_state, new_execution_run_id}"]
    CmdT --> Kern
    CmdC --> Kern
    Kern -->|new_execution_run_id present| Succ["runtime lane: build and apply selected retry or cron start"]
    Succ --> Pair["storage: fenced paired commit"]
    Kern -->|no successor| Commit["storage: fenced single-run close"]
    Commit --> Done["chain ends"]
    Client -->|GetHistory CLOSE_EVENT, no follows-next-run capability| Fix["edge: FixFollowEvents<br/>rewrite closing event -> synthetic ContinuedAsNew"]
```

## Components and Interfaces

### Kernel: `WorkflowExecutionFailed.new_execution_run_id` (Req 1.1)

Add `new_execution_run_id: Option<RunId>` (annotated `#[serde(default)]`) to the
`HistoryEventKind::WorkflowExecutionFailed` variant (`event.rs:548`), exactly mirroring
`WorkflowExecutionTimedOut` (`event.rs:130`). `Some` only when retry continues. `#[serde(default)]`
keeps prior transition-log records readable (they deserialize to `None`).

### Kernel: failure-close records a `RetryContinuation` (Req 1.2)

The failure-close arm (`kernel.rs:3166-3170`) stops hardcoding `retry_state`. It records the
runtime-supplied decision:

```
match retry_continuation {
    Retry { new_run_id, .. } =>
        emit WorkflowExecutionFailed { retry_state: InProgress,
                                       new_execution_run_id: Some(new_run_id), .. }
    Terminal { retry_state } =>   // MaximumAttemptsReached | NonRetryableFailure | Timeout | RetryPolicyNotSet
        emit WorkflowExecutionFailed { retry_state, new_execution_run_id: None, .. }
}
```

WHY comment to carry: the retry decision is computed in the runtime (backoff/expiration/non-retryable are
not pure kernel concerns and depend on wall-clock and policy evaluation); the kernel only records the
outcome and authors the event, so replay reconstructs the same close deterministically.

### Command shape (design decision)

Three viable shapes carry the `RetryContinuation` into the kernel:

- (a) A dedicated `Command::WorkflowTaskCompletedWithRetry { request, retry_continuation }` parallel to
  the existing `WorkflowTaskCompletedWithCron`.
- (b) A `retry_continuation` field added beside `cron_continuation` on a completion command.
- (c) A unified `CompletionContinuation { None, Cron(..), Retry(..) }` on a single
  `WorkflowTaskCompleted`, folding the existing cron variant into it.

**Decision (accepted 2026-07-02): (a) — a dedicated `WorkflowTaskCompletedWithRetry` command.** It
mirrors the blessed cron precedent exactly and leaves the working cron command untouched (smallest blast
radius) — the same reasoning the event-buffering spec used to justify a dedicated command over polluting
an existing path. **The runtime owns retry-vs-cron precedence**: it evaluates retry first (`retry.go`),
and only if retry does not apply does it consider cron, then selects the corresponding command. Because
the two are mutually exclusive per completion, the kernel never needs to see both. Option (c) (a unified
`CompletionContinuation` enum) was considered as a cleaner long-term consolidation but declined for this
landing to keep the cron path untouched; it remains available as a later refactor (tracked in Out of
Scope).

> Precedence WHY: a workflow may carry both a cron schedule and a retry policy; v1.31.0 evaluates retry
> before cron on failure. Keeping precedence in the runtime (which already computes both continuations)
> means the kernel records exactly one, and the mutual-exclusion invariant is a runtime property, not a
> kernel branch.

### Runtime: `workflow_retry` (Req 2.1)

Called when a WFT completion carries a `FailWorkflowExecution` command, and when a run reaches its
run timeout. Evaluates, per `service/history/workflow/retry.go:30-113` /
`service/history/workflow/mutable_state_impl.go:1763-1784 @ v1.32.0`:

1. failure type ∈ `NonRetryableErrorTypes` → `NonRetryableFailure`.
2. `MaximumAttempts > 0 && attempt >= MaximumAttempts` → `MaximumAttemptsReached`.
3. backoff = the application failure's `next_retry_delay` if it has one, otherwise
   `InitialInterval × Coefficient^(attempt-1)`; a `MaximumInterval` caps it and replaces one that is
   zero or negative. Still zero or negative → `Timeout`.
4. next-run start strictly after workflow-execution expiration → `Timeout`; equality permits retry. An unrepresentable next start remains after any representable expiration, rather than saturating into equality (`service/history/workflow/retry.go:108-111 @ v1.32.0`).
5. otherwise → a retry after that backoff.

The caller mints `new_run_id` for the close command. The backoff goes into the successor's start,
which commits with the close.

### Runtime: successor start (Req 2.2)

On a committed Failed close whose event carries `new_execution_run_id`, the lane starts the successor,
mirroring the continue-as-new / cron successor block in `lane.rs` (validated by the existing
`run_activation_submits_continue_as_new_successor_with_chain_fields` test):

- `workflow_id`, `workflow_type`, `task_queue`, `input`, `retry_policy`, timeouts: inherited.
- `attempt = predecessor.attempt + 1`; `continued_execution_run_id = Some(predecessor)`;
  `first_execution_run_id` / `first_run_started_at`: inherited; `continued_failure` = close failure.
- First WFT delayed by the computed backoff (successor starts in backoff state).
- If the successor start fails, the predecessor's committed Failed close is still returned (mirrors the
  existing "predecessor commit returned even when successor start fails" behaviour).

Idempotency (Req 5.1.3): the successor id is fixed by the predecessor's committed
`new_execution_run_id`, so a re-driven close does not mint a second successor.

### Edge: start-time `EnsureDefaults` (Req 3.1)

Apply v1.31.0 workflow retry-policy defaults at the start leg, start-child and continue-as-new
command translation, and both schedule firing paths: `InitialInterval` 1s,
`BackoffCoefficient` 2.0, `MaximumInterval` 100×`InitialInterval`, `MaximumAttempts` 0 (unlimited) unless
set (`service/history/api/command_attr_validator.go:442,516,566-578` and `common/retrypolicy/retry_policy.go:32-56 @ v1.31.0`). Child initiated history and successor started
history carry the normalized policy. Schedule create/update retains zero fields until firing
(`service/frontend/workflow_handler.go:3812-3861,4528-4532`;
`service/worker/scheduler/activities.go:67-74 @ v1.31.0`). Activity defaults are unchanged.

The edge does this for client starts and commands, on the policy as it was sent. The runtime does
it for a schedule's start, because the edge has no part in that. Both multiply the initial interval
in signed 64-bit nanoseconds and check what comes out, so a schedule never starts a run that a
direct start refuses. A property test compares the two for the same policy.

The three client starts (`StartWorkflowExecution`, signal-with-start, the multi-operation start) default
and then validate the policy with the activity path's two functions, through one thin wrapper that keeps
an absent policy absent (`service/frontend/workflow_handler.go:6594-6603`;
`common/retrypolicy/retry_policy.go:32-97 @ v1.31.0`). The start-child and continue-as-new command
translations use the same two functions.

### Edge: CLOSE_EVENT chain-following (Req 3.2)

`FixFollowEvents` (`get_history_util.go:556-616 @ v1.31.0`) rewrites the close event into a synthetic
`ContinuedAsNew` **only** for clients lacking the `FollowsNextRunID` capability. A capable client reads
`new_execution_run_id` off the real `WorkflowExecutionFailed` event (projected by the Phase-1 edge
serializer) and follows the chain to the started successor (Phase 2). The v1.31.0 corpus SDK is capable,
so the corpus follows the chain via the field — the earlier hang was the absent successor, not a missing
rewrite.

The legacy-client rewrite is **deferred**: tokeira's edge does not parse client `supported-features`, so
the `!FollowsNextRunID` guard cannot be evaluated, and an unconditional rewrite would be wrong for capable
clients (turning a `Failed` close into a `ContinuedAsNew`). It only affects pre-~Sept-2021 SDKs. Tracked
as a follow-up gated on edge client-capability plumbing.

## Data Models

- `HistoryEventKind::WorkflowExecutionFailed`: gains `new_execution_run_id: Option<RunId>`
  (`#[serde(default)]`).
- `RetryContinuation` (new runtime→kernel input): `Retry { new_run_id: RunId, backoff: Duration }` or
  `Terminal { retry_state: RetryState }`. Carried per the chosen command shape.
- No new `RetryState` variant (all required variants exist in `command.rs`).
- No `WorkflowState` field change: `retry_policy`, `attempt`, `first_execution_run_id`,
  `original_execution_run_id` already exist.

## Correctness Properties

*A property is a characteristic that should hold across all valid executions.*

- **P1 — Retry links a successor.** Retry-eligible FailWorkflow → `WorkflowExecutionFailed` with
  `InProgress` + `Some(new_execution_run_id)`. (Req 1.2, 4.2)
- **P2 — Max-attempts terminal without cron.** At `MaximumAttempts`, with no selected cron continuation → `MaximumAttemptsReached` + `None`. (Req 4.1)
- **P3 — Non-retryable terminal without cron.** Non-retryable type match, with no selected cron continuation → `NonRetryableFailure` + `None`. (Req 4.1)
- **P4 — No policy without cron unchanged.** `retry_policy == None`, with no selected cron continuation → `RetryPolicyNotSet` + `None`. (Req 1.2)
- **P5 — Successor chain fields.** Successor `StartRequest` carries `attempt = N+1`,
  `continued_execution_run_id = predecessor`, inherited first-run fields, backoff-delayed WFT. (Req 2.2)
- **P6 — Event round-trip.** `WorkflowExecutionFailed` round-trips with/without the field; absent field
  → `None`. (Req 1.1)
- **Golden G1 — three-run chain.** The `tests/workflow_test.go:1440 @ v1.31.0` chain.

**Validates: Requirements 1.1, 1.2, 2.2, 4.1, 4.2, 5.1, P1–P6, G1.**

## Error Handling

No new `Reject` variants. The failure-close continuation reuses the existing WFT-completed fencing and
rejects. Runtime retry evaluation is total (always yields a `RetryContinuation`).
A successor preparation/apply failure rejects the pair without closing the predecessor.
Only an explicit pair size refusal permits the existing separate-start fallback,
whose failure is logged after the predecessor has closed. `FixFollowEvents` is a read-path
projection and cannot mutate state.

## Testing Strategy

### Property-Based Tests (proptest, `tokeira-kernel` + `tokeira-runtime`)

P1–P6 above, tagged `// Feature: workflow-retry-chain, Property N`, generating open `WorkflowState` with
varied `RetryPolicy`/`attempt` and failure types.

### Golden Transition Test

G1: the three-run retry chain (`tests/workflow_test.go:1440 @ v1.31.0`), asserting each attempt's 5-event
history and the run-id linkage.

### Conformance

After Req 1–3 land, remove the `TestWorkflowRetry` and `TestWorkflowRetryFailures` entries from the
fork's skip registry (`tests/testcore/tokeira_conformance_skip.go`) and confirm both go GREEN in the
harness. Until then they remain classified skips (Req 0.5).

### Documentation (Requirement 0.4)

On acceptance, document the retry chain: the `WorkflowExecutionFailed.new_execution_run_id` field and the
continuation model in the kernel architecture doc, and the runtime successor/backoff behaviour. Part of
the change, not a follow-up (AGENTS §9).
