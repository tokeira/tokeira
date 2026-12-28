//! Signal request-id projections committed with the signal's fenced transition.
//!
//! The conformance override controls recording, never response links. While it
//! is on, a buffered signal holds a buffered backlink until a flush gives it the
//! signal's real event id. While it is off nothing is recorded or resolved: a
//! backlink buffered while it was on stays buffered through a flush, and turning
//! it on cannot retroactively record an old buffer. A reset run records every
//! signal in its own events, copied and reapplied.

use anyhow::Result;
use tokeira_kernel::{
    Command, EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, HistoryEventKind, LoadedRun, RequestIdInfo,
    Transition, WorkflowState, WorkflowTaskFailedCause,
};
use tokeira_storage::RunRepository;

/// Whether signal backlinks are recorded and flushed ones resolved: only the
/// Temporal functional harness's build can turn this on.
pub(crate) fn enabled() -> bool {
    #[cfg(test)]
    if let Some(forced) = FORCED.get() {
        return forced;
    }
    #[cfg(feature = "conformance")]
    return crate::conformance::reads()
        .get_bool("history.enableCHASMSignalBacklinks")
        .unwrap_or(false);
    #[cfg(not(feature = "conformance"))]
    false
}

#[cfg(test)]
thread_local! {
    static FORCED: std::cell::Cell<Option<bool>> = const { std::cell::Cell::new(None) };
}

/// Fix [`enabled`] for the calling thread, so a test on a current-thread
/// runtime can drive a production path in either mode.
#[cfg(test)]
pub(crate) fn force(enabled: Option<bool>) {
    FORCED.set(enabled);
}

fn signal_request_id(kind: &HistoryEventKind) -> Option<&str> {
    match kind {
        HistoryEventKind::WorkflowExecutionSignaled { request_id, .. }
            if !request_id.is_empty() =>
        {
            Some(request_id)
        }
        _ => None,
    }
}

/// Whether `id` already has a signal backlink. A signal applied with a request
/// id that has one changes nothing: the first event keeps the entry
/// (`AddIncomingSignalEvent`, chasm/lib/workflow/workflow.go:270-288 @ v1.32.0).
fn has_backlink(state: &WorkflowState, id: &str) -> bool {
    state.request_id_infos.get(id).is_some_and(|info| {
        info.event_type == tokeira_proto::enums::EventType::WorkflowExecutionSignaled as i32
    })
}

/// Whether a signal applied with `id` records a backlink: the run has no entry for
/// `id`, or its start's.
///
/// v1.32.0 keeps the IDs of signals and those of starts and updates in two maps
/// (`AddIncomingSignalEvent`, chasm/lib/workflow/workflow.go:270-288;
/// `AttachRequestID`, service/history/workflow/mutable_state_impl.go:2584-2601
/// @ v1.32.0). A run here has one, and a later start is checked against it, so the
/// entry of an attached start or an update stays, and the signal has no backlink.
/// The start's own entry can give way, because the run's first event names its ID.
fn takes_backlink(state: &WorkflowState, id: &str) -> bool {
    state
        .request_id_infos
        .get(id)
        .is_none_or(|info| info.event_type == EVENT_TYPE_WORKFLOW_EXECUTION_STARTED)
}

fn signal_info(event_id: i64, buffered: bool) -> RequestIdInfo {
    RequestIdInfo {
        event_id,
        event_type: tokeira_proto::enums::EventType::WorkflowExecutionSignaled as i32,
        buffered,
    }
}

/// Augment the next state before the lane commits; never write a volatile side map.
///
/// `previous` is the image the command applied to, given whenever
/// [`enabled`] is true. Without it nothing is recorded or resolved.
pub(crate) async fn record<R: RunRepository + ?Sized>(
    repo: &R,
    previous: Option<&LoadedRun>,
    command: &Command,
    transition: &mut Transition,
) -> Result<()> {
    match previous {
        Some(previous) => record_with_mode(repo, previous, command, transition, true).await,
        None => Ok(()),
    }
}

/// Record the signals of a run created by the commit that carries all its
/// events: it has no earlier image and no buffer. A successor started at its
/// predecessor's close is one; a reset run is the other, whose transition
/// holds the copied prefix and the reapplied signals with the run's own event
/// ids. v1.32.0 records each as it applies the event while rebuilding
/// (service/history/workflow/mutable_state_impl.go:6156-6190 @ v1.32.0).
pub(crate) fn record_new_run(transition: &mut Transition) {
    record_transition(&LoadedRun::Absent, transition, enabled());
}

/// Record the signals of a transition applied to `previous` outside the lane,
/// before it joins a fenced commit. A reset closes the current run this way:
/// the close flushes the run's buffer, and while the override is on each
/// flushed signal's backlink takes its real event id, as v1.32.0's flush does
/// when a reset terminates the current run
/// (service/history/ndc/workflow_resetter.go:698-712;
/// service/history/workflow/mutable_state_impl.go:1136-1141, 8604-8644
/// @ v1.32.0).
pub(crate) fn record_applied(previous: &LoadedRun, transition: &mut Transition) {
    record_transition(previous, transition, enabled());
}

/// Apply an already-resolved recording policy to the fenced snapshot.
/// Keeping the policy explicit also permits deterministic lifecycle tests.
pub(crate) async fn record_with_mode<R: RunRepository + ?Sized>(
    repo: &R,
    previous: &LoadedRun,
    command: &Command,
    transition: &mut Transition,
    enabled: bool,
) -> Result<()> {
    // Copied signals precede the reset transition's newly emitted events, so
    // rebuild them from the successor's actual history prefix
    // (service/history/workflow/mutable_state_impl.go:6156-6186 @ v1.32.0).
    if enabled
        && matches!(command, Command::WorkflowTaskFailed(request)
        if request.failure_cause == WorkflowTaskFailedCause::ResetWorkflow)
        && let LoadedRun::Existing(state) = previous
    {
        let mut cursor = 0;
        loop {
            let page = repo.read_history(state.run_key, cursor, 512).await?;
            let Some(last) = page.last() else { break };
            let next = last.event_id;
            for event in page
                .iter()
                .take_while(|event| event.event_id <= state.last_event_id)
            {
                if let Some(id) = signal_request_id(&event.kind)
                    && takes_backlink(&transition.next_state, id)
                {
                    transition
                        .next_state
                        .request_id_infos
                        .insert(id.to_owned(), signal_info(event.event_id, false));
                }
            }
            if next >= state.last_event_id || next <= cursor {
                break;
            }
            cursor = next;
        }
    }
    record_transition(previous, transition, enabled);
    Ok(())
}

fn record_transition(previous: &LoadedRun, transition: &mut Transition, enabled: bool) {
    // With the override off v1.32.0 touches no backlink: applying a signal
    // records none and a flush resolves none, so a backlink recorded while the
    // override was on keeps its buffered marker, and describe still reports it
    // (service/history/workflow/mutable_state_impl.go:6174-6190, 8621-8643;
    // service/history/api/describeworkflow/api.go:295-307 @ v1.32.0).
    if !enabled {
        return;
    }
    let was_buffered = |id: &str| match previous {
        LoadedRun::Existing(state) => state
            .buffered_events
            .iter()
            .any(|event| signal_request_id(&event.kind) == Some(id)),
        LoadedRun::Absent => false,
    };
    for event in &transition.history_events {
        if let Some(id) = signal_request_id(&event.kind) {
            // A flush gives an already-recorded backlink its flushed event id
            // and is the only step that replaces an entry; a signal buffered
            // while the override was off has no backlink to resolve
            // (`UpdateIncomingSignalEvent`, chasm/lib/workflow/workflow.go:290-303
            // @ v1.32.0).
            let record = if was_buffered(id) {
                has_backlink(&transition.next_state, id)
            } else {
                takes_backlink(&transition.next_state, id)
            };
            if record {
                transition
                    .next_state
                    .request_id_infos
                    .insert(id.to_owned(), signal_info(event.event_id, false));
            }
        }
    }
    for event in &transition.next_state.buffered_events {
        if let Some(id) = signal_request_id(&event.kind)
            && !was_buffered(id)
            && takes_backlink(&transition.next_state, id)
        {
            transition
                .next_state
                .request_id_infos
                .insert(id.to_owned(), signal_info(0, true));
        }
    }
}
