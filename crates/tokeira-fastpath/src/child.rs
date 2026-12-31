//! What the start of a child workflow is made from.
//!
//! In v1.32.0 a repeated start finds the child that it has started by its request ID. That one
//! follows from the parent's run and the event that asks for the child, and a describe of the
//! child shows it, so it is the same here. But a client can start another workflow with it. So
//! here the child's run ID follows from the parent's run and that event as well ([`child_run`]),
//! and only a run with that ID is the child. Nothing has to be written before the first attempt,
//! and whoever has only the parent knows where its child would be.

use anyhow::{Context as _, Result, bail};
use time::OffsetDateTime;
use tokeira_kernel::{
    ChildStartSeed, HistoryEvent, HistoryEventKind, StartRequest, WorkflowState, merge_priority,
};
use tokeira_runtime::child_start_request;
use tokeira_types::{RequestId, RunId, RunKey, dsql_spread_uuid};

/// The first run of the child that the run `parent` has asked for with its event `initiated`.
#[must_use]
pub(crate) fn child_run(parent: RunKey, initiated: i64) -> RunId {
    RunId(dsql_spread_uuid(&[
        b"fast-path-child",
        parent.0.as_bytes(),
        &initiated.to_be_bytes(),
    ]))
}

/// The start of the child that `parent` has asked for with `event`. It starts at `now`.
///
/// `namespace` is the name of the parent's namespace, which the child's first event shows.
///
/// # Errors
///
/// If `event` asks for no child, or for one that has started.
pub(crate) fn start_request(
    mut parent: WorkflowState,
    event: &HistoryEvent,
    namespace: Option<String>,
    now: OffsetDateTime,
) -> Result<StartRequest> {
    let HistoryEventKind::StartChildWorkflowExecutionInitiatedV2 { priority, .. } = &event.kind
    else {
        bail!("event {} asks for no child", event.event_id);
    };
    let seed = ChildStartSeed {
        child_run_id: child_run(parent.run_key, event.event_id),
        // `generateChildWorkflowRequestID`, `mutable_state_impl.go:6381-6384 @ v1.32.0`. The last
        // number is the event's version, which is 0 without replication.
        request_id: RequestId(format!("{}:{}:0", parent.run_id.0, event.event_id)),
        prepared_at: now,
        parent_namespace_name: namespace,
        root_workflow_id: Some(
            parent
                .root_workflow_id
                .clone()
                .unwrap_or_else(|| parent.workflow_id.clone()),
        ),
        root_run_id: Some(parent.root_run_id.unwrap_or(parent.run_id)),
        // `priorities.Merge`, `transfer_queue_active_task_executor.go:1110 @ v1.32.0`.
        effective_priority: merge_priority(parent.priority.as_ref(), priority.as_ref()),
        // Neither the parent nor a child that names a version is served here.
        versioning_info: None,
    };
    parent
        .outbound
        .as_mut()
        .context("the parent has no place for its children")?
        .child_seeds
        .insert(event.event_id, seed);
    child_start_request(&parent, event, now)
}
