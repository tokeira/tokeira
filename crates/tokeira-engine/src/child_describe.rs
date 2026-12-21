//! Reconstruct only the pending fields needed by Describe for older closed
//! runs. History through close is immutable, so independent page reads need
//! neither a lane nor a transaction spanning the request.

use anyhow::{Result, bail, ensure};
use std::collections::BTreeMap;
use tokeira_edge::translate::PendingChildDescription;
use tokeira_kernel::{HistoryEventKind as Event, WorkflowState};
use tokeira_storage::{HISTORY_READ_PAGE, RunRepository};

pub(super) async fn pending_children(
    repo: &impl RunRepository,
    state: &WorkflowState,
) -> Result<Vec<PendingChildDescription>> {
    if let Some(rows) = PendingChildDescription::from_state(state) {
        return Ok(rows);
    }
    let mut rows = BTreeMap::new();
    let mut cursor = 0;
    let key = state.run_key;
    // Bound the walk by the selected image. The open-run event limit fits
    // in 50 pages, but the closing batch can span additional pages. Never
    // return partial rows just because that batch crosses a page boundary.
    while cursor < state.last_event_id {
        let page = repo.read_history(key, cursor, HISTORY_READ_PAGE).await?;
        let short = page.len() < HISTORY_READ_PAGE;
        for event in page {
            ensure!(
                event.event_id == cursor + 1 && event.event_id <= state.last_event_id,
                "Describe found incomplete history for {key:?} after event {cursor}"
            );
            cursor = event.event_id;
            match event.kind {
                Event::StartChildWorkflowExecutionInitiated {
                    child_workflow_id,
                    workflow_type,
                    parent_close_policy,
                    ..
                }
                | Event::StartChildWorkflowExecutionInitiatedV2 {
                    child_workflow_id,
                    workflow_type,
                    parent_close_policy,
                    ..
                } => {
                    rows.insert(
                        cursor,
                        PendingChildDescription {
                            workflow_id: child_workflow_id.0,
                            workflow_type: workflow_type.0,
                            run_id: None,
                            initiated_event_id: cursor,
                            parent_close_policy,
                        },
                    );
                }
                Event::ChildWorkflowExecutionStarted {
                    initiated_event_id,
                    child_workflow_id,
                    child_run_id,
                    ..
                } => {
                    let Some(row) = rows
                        .get_mut(&initiated_event_id)
                        .filter(|row| row.workflow_id == child_workflow_id.0)
                    else {
                        bail!(
                            "Describe cannot find child initiation {initiated_event_id} for {key:?} at event {cursor}"
                        );
                    };
                    row.run_id = Some(child_run_id.0.to_string());
                }
                Event::StartChildWorkflowExecutionFailed {
                    initiated_event_id,
                    child_workflow_id,
                    ..
                }
                | Event::ChildWorkflowExecutionCompleted {
                    initiated_event_id,
                    child_workflow_id,
                    ..
                }
                | Event::ChildWorkflowExecutionFailed {
                    initiated_event_id,
                    child_workflow_id,
                    ..
                }
                | Event::ChildWorkflowExecutionCanceled {
                    initiated_event_id,
                    child_workflow_id,
                    ..
                }
                | Event::ChildWorkflowExecutionTerminated {
                    initiated_event_id,
                    child_workflow_id,
                    ..
                }
                | Event::ChildWorkflowExecutionTerminatedV2 {
                    initiated_event_id,
                    child_workflow_id,
                    ..
                }
                | Event::ChildWorkflowExecutionTimedOut {
                    initiated_event_id,
                    child_workflow_id,
                    ..
                }
                | Event::ChildWorkflowExecutionTimedOutV2 {
                    initiated_event_id,
                    child_workflow_id,
                    ..
                } => {
                    ensure!(
                        rows.remove(&initiated_event_id)
                            .is_some_and(|row| row.workflow_id == child_workflow_id.0),
                        "Describe cannot find child initiation {initiated_event_id} for {key:?} at event {cursor}"
                    );
                }
                Event::WorkflowExecutionCompleted { .. }
                | Event::WorkflowExecutionFailed { .. }
                | Event::WorkflowExecutionCanceled { .. }
                | Event::WorkflowExecutionTerminated { .. }
                | Event::WorkflowExecutionTimedOut { .. }
                | Event::WorkflowExecutionContinuedAsNew { .. } => {
                    return Ok(rows.into_values().collect());
                }
                _ => {}
            }
        }
        if short {
            break;
        }
        // Even a memory backend can return every page immediately. Give the
        // transport deadline and other requests a turn between pages.
        tokio::task::yield_now().await;
    }
    bail!("Describe found no close event for closed run {key:?} through event {cursor}")
}
