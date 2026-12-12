//! Batch operation execution loop.
//!
//! A batch is finite work started by an edge request. The runtime owns the
//! persisted progress state, while this edge task owns visibility discovery and
//! the pre-validated dispatch context needed to mutate matching workflows.

use std::sync::{Arc, atomic::Ordering};

use tokeira_runtime::{
    BatchOperationParams, BatchOperationState, BatchOperationStore, BatchResetTarget, JobId,
    WorkflowExecutionRef,
};
use tokeira_types::NamespaceId;
use tokio_util::sync::CancellationToken;

use crate::{
    errors::{EdgeError, EdgeResult},
    translate::ListWorkflowExecutionsResponse,
    workflow_service::{BatchDispatchContext, BatchResetItem, WorkflowService},
};

const DEFAULT_RATE_LIMIT: f32 = 50.0;

pub async fn run_batch_operation(
    store: Arc<BatchOperationStore>,
    service: WorkflowService,
    dispatch_ctx: BatchDispatchContext,
    namespace_id: NamespaceId,
    job_id: JobId,
    cancellation_token: CancellationToken,
) {
    let clock = service.clock().clone();
    let result = run_batch_operation_inner(
        store.clone(),
        service,
        dispatch_ctx,
        namespace_id,
        job_id.clone(),
        cancellation_token,
    )
    .await;

    let state = if result.is_ok() {
        BatchOperationState::Completed
    } else {
        BatchOperationState::Failed
    };
    let _ = store.set_state(namespace_id, &job_id, state, Some(clock.now()));
}

async fn run_batch_operation_inner(
    store: Arc<BatchOperationStore>,
    service: WorkflowService,
    dispatch_ctx: BatchDispatchContext,
    namespace_id: NamespaceId,
    job_id: JobId,
    cancellation_token: CancellationToken,
) -> EdgeResult<()> {
    let entry = store
        .entry(namespace_id, &job_id)
        .map_err(|err| EdgeError::BadRequest(err.to_string()))?;
    let workflows = discover_workflows(&service, &dispatch_ctx, &entry).await?;
    entry
        .counters
        .total
        .store(workflows.len() as u64, Ordering::Relaxed);

    let sleep_duration = compute_sleep_duration(entry.max_operations_per_second);
    for workflow_ref in workflows {
        if cancellation_token.is_cancelled() {
            break;
        }
        let result = apply_operation(
            &service,
            &dispatch_ctx,
            &job_id,
            &workflow_ref,
            &entry.operation_params,
        )
        .await;
        match result {
            Ok(()) => {
                entry.counters.complete.fetch_add(1, Ordering::Relaxed);
            }
            Err(_) => {
                entry.counters.failure.fetch_add(1, Ordering::Relaxed);
            }
        }
        tokio::time::sleep(sleep_duration).await;
    }

    Ok(())
}

/// Derive the request id of one batch call from the job id and the fields
/// that identify the call's target, as the batcher does: the name-based
/// (version 5, SHA-1) UUID in the nil namespace of `job:part:part...`
/// (`service/worker/batcher/activities.go:605-615 @ v1.32.0`). The same job
/// and target always give the same id, so the server's request dedup
/// collapses a repeated call.
pub fn deterministic_request_id(job_id: &str, parts: &[&str]) -> String {
    let mut name = job_id.to_string();
    for part in parts {
        name.push(':');
        name.push_str(part);
    }
    // A version 5 UUID hashes the namespace bytes, all zero for the nil
    // namespace, followed by the name (RFC 9562 section 5.5).
    let mut input = Vec::with_capacity(16 + name.len());
    input.extend_from_slice(uuid::Uuid::nil().as_bytes());
    input.extend_from_slice(name.as_bytes());
    let digest = sha1(&input);
    let mut bytes = [0_u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    bytes[6] = (bytes[6] & 0x0f) | 0x50;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    uuid::Uuid::from_bytes(bytes).hyphenated().to_string()
}

/// SHA-1 (FIPS 180-4) of `message`. It exists only to derive the same
/// version 5 request ids as the batcher; no dependency in the lockfile gives
/// the edge SHA-1, and an id derivation needs none of its broken collision
/// resistance.
fn sha1(message: &[u8]) -> [u8; 20] {
    let mut state: [u32; 5] = [
        0x6745_2301,
        0xefcd_ab89,
        0x98ba_dcfe,
        0x1032_5476,
        0xc3d2_e1f0,
    ];
    let bit_length = (message.len() as u64).wrapping_mul(8);
    let mut padded = message.to_vec();
    padded.push(0x80);
    while padded.len() % 64 != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_length.to_be_bytes());
    for block in padded.as_chunks::<64>().0 {
        let mut schedule = [0_u32; 80];
        for (word, bytes) in schedule.iter_mut().zip(block.as_chunks::<4>().0) {
            *word = u32::from_be_bytes(*bytes);
        }
        for index in 16..80 {
            schedule[index] = (schedule[index - 3]
                ^ schedule[index - 8]
                ^ schedule[index - 14]
                ^ schedule[index - 16])
                .rotate_left(1);
        }
        let [mut a, mut b, mut c, mut d, mut e] = state;
        for (round, word) in schedule.iter().enumerate() {
            let (mix, constant) = match round {
                0..=19 => ((b & c) | (!b & d), 0x5a82_7999),
                20..=39 => (b ^ c ^ d, 0x6ed9_eba1),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8f1b_bcdc),
                _ => (b ^ c ^ d, 0xca62_c1d6),
            };
            let next = a
                .rotate_left(5)
                .wrapping_add(mix)
                .wrapping_add(e)
                .wrapping_add(constant)
                .wrapping_add(*word);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = next;
        }
        for (value, add) in state.iter_mut().zip([a, b, c, d, e]) {
            *value = value.wrapping_add(add);
        }
    }
    let mut digest = [0_u8; 20];
    for (chunk, value) in digest.as_chunks_mut::<4>().0.iter_mut().zip(state) {
        *chunk = value.to_be_bytes();
    }
    digest
}

async fn discover_workflows(
    service: &WorkflowService,
    dispatch_ctx: &BatchDispatchContext,
    entry: &tokeira_runtime::BatchOperationEntry,
) -> EdgeResult<Vec<WorkflowExecutionRef>> {
    if let Some(executions) = &entry.executions {
        return Ok(executions.clone());
    }

    let query = entry.visibility_query.clone().unwrap_or_default();
    let mut next_page_token = None;
    let mut workflows = Vec::new();
    loop {
        let page: ListWorkflowExecutionsResponse = service
            .list_workflows_batch_internal(dispatch_ctx, Some(query.clone()), next_page_token)
            .await?;
        workflows.extend(
            page.executions
                .into_iter()
                .map(|execution| WorkflowExecutionRef {
                    workflow_id: execution.workflow_id,
                    run_id: Some(execution.run_id.0.to_string()),
                }),
        );
        match page.next_page_token {
            Some(token) if !token.is_empty() => next_page_token = Some(token),
            _ => break,
        }
    }
    Ok(workflows)
}

async fn apply_operation(
    service: &WorkflowService,
    ctx: &BatchDispatchContext,
    job_id: &JobId,
    workflow_ref: &WorkflowExecutionRef,
    params: &BatchOperationParams,
) -> EdgeResult<()> {
    match params {
        BatchOperationParams::Terminate { details, identity } => {
            service
                .terminate_workflow_batch_internal(
                    ctx,
                    workflow_ref,
                    details.clone(),
                    identity.clone(),
                )
                .await
        }
        BatchOperationParams::Cancel { .. } => {
            service
                .cancel_workflow_batch_internal(ctx, workflow_ref)
                .await
        }
        BatchOperationParams::Signal {
            signal_name, input, ..
        } => {
            service
                .signal_workflow_batch_internal(
                    ctx,
                    workflow_ref,
                    signal_name.clone(),
                    input.clone().unwrap_or_default(),
                )
                .await
        }
        BatchOperationParams::Delete { identity } => {
            service
                .delete_workflow_batch_internal(ctx, workflow_ref, identity.clone())
                .await
        }
        BatchOperationParams::Reset {
            target,
            reason,
            post_reset_overrides,
            reapply_exclude_signal,
            reapply_exclude_update,
            identity: _,
        } => {
            let fork_event_id = service
                .resolve_reset_target_batch_internal(ctx, workflow_ref, target)
                .await?;
            // The batcher resets with an id derived from the job and the
            // listed execution, so a repeated reset of the same item
            // deduplicates against the first instead of resetting again
            // (`service/worker/batcher/activities.go:740-744 @ v1.32.0`).
            let request_id = deterministic_request_id(
                &job_id.0,
                &[
                    "reset",
                    &workflow_ref.workflow_id,
                    workflow_ref.run_id.as_deref().unwrap_or_default(),
                ],
            );
            service
                .reset_workflow_batch_internal(
                    ctx,
                    workflow_ref,
                    BatchResetItem {
                        fork_event_id,
                        reason: reason.clone(),
                        request_id,
                        reapply_exclude_signal: *reapply_exclude_signal,
                        reapply_exclude_update: *reapply_exclude_update,
                        post_reset_overrides: post_reset_overrides
                            .as_deref()
                            .map_err(|message| EdgeError::BadRequest(message.clone()))?,
                    },
                )
                .await
        }
        BatchOperationParams::UpdateWorkflowExecutionOptions {
            versioning_override,
            priority,
            ..
        } => {
            service
                .update_workflow_execution_options_batch_internal(
                    ctx,
                    workflow_ref,
                    versioning_override.clone(),
                    priority.clone(),
                )
                .await
        }
        BatchOperationParams::UnpauseActivity {
            target,
            reset_attempts,
            reset_heartbeat,
            jitter,
            ..
        } => {
            service
                .unpause_activity_batch_internal(
                    ctx,
                    workflow_ref,
                    target.clone(),
                    *reset_attempts,
                    *reset_heartbeat,
                    *jitter,
                )
                .await
        }
        BatchOperationParams::UpdateActivityOptions { patch, .. } => {
            service
                .update_activity_options_batch_internal(ctx, workflow_ref, patch.clone())
                .await
        }
    }
}

pub fn compute_sleep_duration(max_ops_per_second: f32) -> tokio::time::Duration {
    let rate = if max_ops_per_second > 0.0 {
        max_ops_per_second
    } else {
        DEFAULT_RATE_LIMIT
    };
    tokio::time::Duration::from_secs_f64(1.0 / f64::from(rate))
}

pub(crate) fn is_reset_target_event(kind: &tokeira_kernel::HistoryEventKind) -> bool {
    matches!(
        kind,
        tokeira_kernel::HistoryEventKind::WorkflowTaskCompleted { .. }
            | tokeira_kernel::HistoryEventKind::WorkflowTaskFailed { .. }
            | tokeira_kernel::HistoryEventKind::WorkflowTaskTimedOut { .. }
            | tokeira_kernel::HistoryEventKind::WorkflowTaskStarted { .. }
    )
}

pub(crate) fn resolve_reset_target_from_history(
    history: &[tokeira_kernel::HistoryEvent],
    target: &BatchResetTarget,
) -> EdgeResult<i64> {
    match target {
        BatchResetTarget::WorkflowTaskId(event_id) => {
            let event = history
                .iter()
                .find(|event| event.event_id == *event_id)
                .ok_or_else(|| {
                    EdgeError::BadRequest(format!("reset target event_id {} not found", event_id))
                })?;
            if is_reset_target_event(&event.kind) {
                Ok(*event_id)
            } else {
                Err(EdgeError::BadRequest(format!(
                    "reset target event_id {} must be a workflow task event",
                    event_id
                )))
            }
        }
        BatchResetTarget::FirstWorkflowTask => history
            .iter()
            .find(|event| is_reset_target_event(&event.kind))
            .map(|event| event.event_id)
            .ok_or_else(|| EdgeError::BadRequest("no workflow task event found".to_string())),
        BatchResetTarget::LastWorkflowTask => history
            .iter()
            .rev()
            .find(|event| is_reset_target_event(&event.kind))
            .map(|event| event.event_id)
            .ok_or_else(|| EdgeError::BadRequest("no workflow task event found".to_string())),
        BatchResetTarget::BuildId(_) => Err(EdgeError::BadRequest(
            "batch reset BuildId target is not supported yet".to_string(),
        )),
    }
}
