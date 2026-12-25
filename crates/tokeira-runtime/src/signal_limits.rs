//! The runtime's part in `signal-update-limits` for signals: answering a signal
//! the run refused as v1.31.0 answers it.
//!
//! The kernel refuses a signal to a closed run (`Reject::RunClosed`) and to a run
//! at the signal limit (`Reject::SignalLimitExceeded`), and the runtime refuses one
//! to a closing run. v1.31.0 checks a SignalWorkflowExecution's request id before
//! any of these (`service/history/api/signalworkflow/api.go:40-66 @ v1.31.0`), so a
//! repeat of a signal the run already applied succeeds. Tokeira's stores check
//! request ids only when they commit, after the kernel, so before a refusal stands
//! the caller asks whether the run applied a signal with the request id
//! ([`run_applied_signal`]).
//!
//! It asks the same when the store reports that the run holds the id, because the
//! stores keep one record for each id, whatever kind of request used it. If no
//! signal did, the caller submits the signal again, to be recorded under an id of
//! its own ([`signal_record_id`]).
//!
//! SignalWithStart's signal to a running run never asks: v1.31.0 checks its count
//! and closing before its request id (`signal_with_start_workflow.go:273-300 @
//! v1.31.0`).

use std::cmp::Ordering;

use anyhow::{Result, anyhow};
use tokeira_kernel::{HistoryEventKind, LoadedRun, Reject, WorkflowState};
use tokeira_storage::{HISTORY_READ_PAGE, RequestRecord, RunRepository};
use tokeira_types::{ExecutionRef, RequestId, RunKey, TransitionSeq, dsql_spread_uuid};

use crate::lane::KernelRejected;

/// Why the kernel refused a signal, when it is a refusal a duplicate answers
/// before.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SignalRefusal {
    /// The run had closed.
    RunClosed,
    /// The run had reached the signal limit.
    SignalLimit,
}

impl SignalRefusal {
    /// The refusal `error` carries, if it is one.
    pub(crate) fn of(error: &anyhow::Error) -> Option<Self> {
        match error.downcast_ref::<KernelRejected>()? {
            KernelRejected(Reject::RunClosed(_)) => Some(Self::RunClosed),
            KernelRejected(Reject::SignalLimitExceeded) => Some(Self::SignalLimit),
            _ => None,
        }
    }

    /// The cause a signal from another workflow fails with on its sender:
    /// v1.31.0's target answers a closed run `NotFound` and the signal limit
    /// `InvalidArgument`, which its transfer executor records as these
    /// (`transfer_queue_active_task_executor.go:708-736 @ v1.31.0`). The history
    /// serializer renders each name as its enum value.
    pub(crate) fn external_cause(self) -> &'static str {
        match self {
            Self::RunClosed => EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND,
            Self::SignalLimit => SIGNAL_COUNT_LIMIT_EXCEEDED,
        }
    }
}

/// `SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND`.
pub(crate) const EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND: &str =
    "EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND";

/// `SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_SIGNAL_COUNT_LIMIT_EXCEEDED`.
pub(crate) const SIGNAL_COUNT_LIMIT_EXCEEDED: &str = "SIGNAL_COUNT_LIMIT_EXCEEDED";

/// The ID under which the store records a signal whose own request ID its run
/// holds for another kind of request.
///
/// v1.32.0 keeps the request IDs of a run's signals in a set of their own
/// (`IsSignalRequested`, `service/history/workflow/mutable_state_impl.go:2511-2530
/// @ v1.32.0`). The stores keep one record for each request ID of a workflow, so a
/// signal that comes second needs an ID that no other request uses. The run key is
/// part of it, so a later run can't take the record over. The hash keeps a request
/// ID of any length within what a DSQL key may hold.
///
/// Only a node that knows this form looks for it. 0.9.1 reads request records by
/// the client's ID, and by run when it deletes a run with all its records.
pub(crate) fn signal_record_id(run_key: RunKey, request_id: &RequestId) -> RequestId {
    let hash = dsql_spread_uuid(&[
        b"signal-request",
        run_key.0.as_bytes(),
        request_id.0.as_bytes(),
    ]);
    RequestId(format!("signal-request:{hash}"))
}

/// Whether the run `run_key` holds `request_id` under [`signal_record_id`].
pub(crate) async fn run_holds_signal_record<R: RunRepository + ?Sized>(
    repo: &R,
    run_key: RunKey,
    execution: &ExecutionRef,
    request_id: &RequestId,
) -> Result<bool> {
    let record = repo
        .lookup_request_dedupe(execution, &signal_record_id(run_key, request_id))
        .await?;
    Ok(record.is_some_and(|record| record.run_key == run_key))
}

/// Whether the run `run_key` has already applied a signal with `request_id`.
/// `execution` names the workflow and no run. An empty ID is never a repeat.
///
/// Ask this outside the lane, once the store has answered
/// [`Duplicate`](tokeira_storage::CommitResult::Duplicate) or the run has refused
/// the signal. The answer costs at most 21 reads for a history of 51,200 events,
/// where a run ends for its length: two request records, the run, the first
/// event's transition, 16 steps of the search and one batch
/// ([`record_is_a_signals`]).
///
/// One case has no such bound. A later run that used the ID has taken over the
/// record of a closed run, and with it the place of the signal, so the closed
/// run's history is read from its start.
///
/// Fails with [`Reject::MissingRun`] when the run is deleted meanwhile, which is
/// what the lane answers for a run that is gone.
pub(crate) async fn run_applied_signal<R: RunRepository + ?Sized>(
    repo: &R,
    run_key: RunKey,
    execution: &ExecutionRef,
    request_id: &RequestId,
    closed: bool,
) -> Result<bool> {
    if request_id.0.is_empty() {
        return Ok(false);
    }
    if run_holds_signal_record(repo, run_key, execution, request_id).await? {
        return Ok(true);
    }
    let Some(record) = repo.lookup_request_dedupe(execution, request_id).await? else {
        return Ok(false);
    };
    if record.run_key == run_key {
        return record_is_a_signals(repo, &record).await;
    }
    if !closed {
        return Ok(false);
    }

    // The successor can reuse the ID and replace the workflow-wide receipt.
    // A retry pinned to the closed predecessor still succeeds on its own
    // signal (service/history/api/signalworkflow/api.go:42-57,87-90 and
    // service/history/workflow/mutable_state_impl.go:2511-2530 @ v1.32.0).
    // Only this collision needs history. The standard history page bounds
    // memory while searching an immutable, already closed stream.
    let mut cursor = 0;
    loop {
        let page = repo
            .read_history(run_key, cursor, HISTORY_READ_PAGE)
            .await?;
        for event in &page {
            if is_signal_with(&event.kind, request_id)
                && !came_with_a_reset(repo, run_key, event.event_id).await?
            {
                return Ok(true);
            }
        }
        if page.len() < HISTORY_READ_PAGE {
            // A deletion removes the state first and then the history, so the
            // history was whole if the state is still there.
            existing_run(repo, run_key).await?;
            return Ok(false);
        }
        cursor = page
            .last()
            .expect("a full history page contains events")
            .event_id;
    }
}

/// Whether `record` was written by a signal to its run, and not by another kind
/// of request with the same ID.
///
/// The record says in which transition the ID came. A signal's event is written in
/// that transition or, while a worker holds a workflow task, buffered. A task that
/// is held lets no other event into the history, and whatever ends it writes the
/// buffer in the same transition. So the signal's event is still in the buffer or
/// in the first batch at or after the record's transition, and if it is in neither
/// the ID is another request's. 0.9.1 buffers and writes by the same rule
/// (`should_buffer` and `flush_buffered`, `crates/tokeira-kernel/src/kernel.rs @
/// v0.9.1`), so this holds for its signals too.
///
/// The state is read before the history. A signal leaves the buffer only in the
/// commit that writes its event, so one of the two reads sees it.
///
/// No key leads from a transition to its batch, but transitions and event IDs rise
/// together, so a binary search over the event IDs finds it, each step one lookup
/// by the primary key. 65,535 events take 16 steps.
async fn record_is_a_signals<R: RunRepository + ?Sized>(
    repo: &R,
    record: &RequestRecord,
) -> Result<bool> {
    let run_key = record.run_key;
    let recorded_at = record.first_seen_transition_seq;
    let state = existing_run(repo, run_key).await?;
    if state
        .buffered_events
        .iter()
        .any(|event| is_signal_with(&event.kind, &record.request_id))
    {
        return Ok(true);
    }
    let first_batch = event_sequence(repo, run_key, 1).await?;
    let event_id = if first_batch >= recorded_at {
        // A reset writes its whole copied history in its own transition, with its
        // request's record. The copied signals aren't in v1.32.0's set, so this
        // record is the reset's, however long the copy is.
        if made_by_a_reset(&state) {
            return Ok(false);
        }
        1
    } else {
        // Every event up to `before` was written before the record. Every one from
        // `from` on, which may be the event that comes next, was written with it
        // or after it.
        let (mut before, mut from) = (1, state.last_event_id + 1);
        while from - before > 1 {
            let middle = before + (from - before) / 2;
            match event_sequence(repo, run_key, middle)
                .await?
                .cmp(&recorded_at)
            {
                Ordering::Less => before = middle,
                Ordering::Greater => from = middle,
                // One transition writes one batch.
                Ordering::Equal => {
                    from = middle;
                    break;
                }
            }
        }
        if from > state.last_event_id {
            return Ok(false);
        }
        from
    };
    let batch = repo.read_history_batch(run_key, event_id).await?;
    if batch.is_empty() {
        return Err(missing_event(repo, run_key, event_id).await);
    }
    Ok(batch
        .iter()
        .any(|event| is_signal_with(&event.kind, &record.request_id)))
}

/// Whether a reset made the run and put the event at `event_id` into it, as a copy
/// or by applying it again. A reset does both in the run's first transition.
///
/// Such a signal isn't in the run's set of request IDs. v1.32.0 adds an ID only
/// where a call delivers its signal, and not where it applies a signal's event to
/// rebuild a run (`service/history/api/signalworkflow/api.go:87-89`;
/// `service/history/workflow/mutable_state_rebuilder.go:517-522`;
/// `service/history/ndc/workflow_resetter.go:954-969 @ v1.32.0`).
async fn came_with_a_reset<R: RunRepository + ?Sized>(
    repo: &R,
    run_key: RunKey,
    event_id: i64,
) -> Result<bool> {
    Ok(made_by_a_reset(&existing_run(repo, run_key).await?)
        && event_sequence(repo, run_key, event_id).await?
            == event_sequence(repo, run_key, 1).await?)
}

fn made_by_a_reset(state: &WorkflowState) -> bool {
    state
        .outbound
        .as_ref()
        .is_some_and(|outbound| outbound.reset_request_id.is_some())
}

/// The run's state, or the lane's answer for a run that is gone.
async fn existing_run<R: RunRepository + ?Sized>(
    repo: &R,
    run_key: RunKey,
) -> Result<WorkflowState> {
    match repo.load_run(run_key).await? {
        LoadedRun::Existing(state) => Ok(state),
        LoadedRun::Absent => Err(KernelRejected(Reject::MissingRun).into()),
    }
}

/// The transition that wrote an event which the run's state says it has.
async fn event_sequence<R: RunRepository + ?Sized>(
    repo: &R,
    run_key: RunKey,
    event_id: i64,
) -> Result<TransitionSeq> {
    match repo.history_event_sequence(run_key, event_id).await? {
        Some(sequence) => Ok(sequence),
        None => Err(missing_event(repo, run_key, event_id).await),
    }
}

/// Why the run's history lacks an event that its state said it has. A deletion
/// removes the state before the history, so a run that still has its state is
/// damaged, and one without it gets the lane's answer for a missing run.
pub(crate) async fn missing_event<R: RunRepository + ?Sized>(
    repo: &R,
    run_key: RunKey,
    event_id: i64,
) -> anyhow::Error {
    match existing_run(repo, run_key).await {
        Ok(_) => anyhow!(
            "run {} has no event {event_id} in its history, though its state counts it",
            run_key.0
        ),
        Err(error) => error,
    }
}

fn is_signal_with(kind: &HistoryEventKind, request_id: &RequestId) -> bool {
    matches!(kind, HistoryEventKind::WorkflowExecutionSignaled { request_id: id, .. }
        if *id == request_id.0)
}
