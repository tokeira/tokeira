//! Batch operation execution loop.
//!
//! A batch is finite work started by an edge request. The runtime owns the
//! persisted progress state, while this edge task owns visibility discovery and
//! the pre-validated dispatch context needed to mutate matching workflows.
//!
//! Each target is one item. An item is applied in attempts, as v1.32.0's
//! batcher applies a task (`service/worker/batcher/activities.go:886-930
//! @ v1.32.0`): every attempt waits for the batch's pacing, then calls the edge;
//! a call refused for load is retried inside the attempt with the timings of
//! the client v1.32.0 would have used; an attempt that still fails with a
//! retryable error is repeated in place, up to `ITEM_RETRY_LIMIT` times. The
//! item counts once, complete or failed, whatever the number of attempts. Every
//! attempt sends the same request ID, so a retried signal or reset whose
//! earlier outcome was lost is deduplicated by the run it targets: a signal
//! reuses the dispatch context and with it the job's one request ID, and a
//! reset derives its ID from the job and the item
//! ([`deterministic_request_id`]), which every attempt computes alike.
//!
//! The timings below are v1.32.0's fixed defaults, not configuration: a public
//! `StartBatchOperation` cannot change any of them.

use std::{
    future::Future,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use tokeira_runtime::{
    BatchOperationParams, BatchOperationState, BatchOperationStore, BatchProgressCounters,
    BatchResetTarget, JobId, WorkflowExecutionRef,
};
use tokeira_types::NamespaceId;
use tokio_util::sync::CancellationToken;

use crate::{
    errors::{EdgeError, EdgeResult},
    translate::ListWorkflowExecutionsResponse,
    workflow_service::{BatchDispatchContext, BatchResetItem, WorkflowService},
};

const DEFAULT_RATE_LIMIT: f32 = 50.0;

/// Retries of one item after its first attempt: the batcher's
/// `defaultAttemptsOnRetryableError`, which a public start never overrides
/// (`service/worker/batcher/workflow.go:24, 339-342`; the attempt counter
/// starts at 1 and is retried while it is at most 50, so an item has at most 51
/// attempts, `activities.go:125, 909 @ v1.32.0`).
pub(crate) const ITEM_RETRY_LIMIT: u32 = 50;

/// The bound on one attempt, pacing wait included: `defaultTaskTimeout`
/// (`service/worker/batcher/activities.go:45, 564-575, 634 @ v1.32.0`).
pub(crate) const ITEM_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(30);

/// The first wait of both clients: the Go SDK's
/// `retryServiceOperationInitialInterval`
/// (`go.temporal.io/sdk@v1.44.0/internal/internal_retry.go:12-16`) and the
/// server's `frontendClientRetryInitialInterval`
/// (`common/util.go:42-43 @ v1.32.0`).
pub(crate) const CLIENT_RETRY_INITIAL_INTERVAL: Duration = Duration::from_millis(200);

/// Calls the frontend client makes in all: one retry
/// (`frontendClientRetryMaxAttempts`, `common/util.go:42-43, 169-172
/// @ v1.32.0`).
const FRONTEND_CLIENT_MAX_ATTEMPTS: u32 = 2;

/// How an attempt's outcome moves its item on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AttemptVerdict {
    /// The operation applied, or the target no longer exists.
    Complete,
    /// The item may be tried again.
    Retryable,
    /// The item fails now.
    NonRetryable,
}

/// Classify one attempt's outcome as v1.32.0's batcher does.
///
/// A NOT_FOUND answer completes the item (`processTask`,
/// `service/worker/batcher/activities.go:962-984`); `common.IsNotFoundError`
/// matches only `*serviceerror.NotFound`, so a missing namespace is not one
/// (`common/util.go:404-407 @ v1.32.0`). Two errors are not retried: an
/// options update naming a pinned version absent from the task queue
/// (`isNonRetryableError`, `activities.go:848-860`;
/// `common/worker_versioning/worker_versioning.go:47`), and a reset by type
/// that finds no workflow task, which v1.32.0 raises as a non-retryable
/// application error (`activities.go:924-930, 1108-1111, 1149-1152
/// @ v1.32.0`). Every other error is retried, the options merge's
/// `INVALID_ARGUMENT` and every load refusal included.
pub(crate) fn classify(result: &EdgeResult<()>, params: &BatchOperationParams) -> AttemptVerdict {
    let Err(error) = result else {
        return AttemptVerdict::Complete;
    };
    let not_found = match error {
        EdgeError::NotFound(_)
        | EdgeError::WorkflowNotFound { .. }
        | EdgeError::ActivityNotFound { .. }
        | EdgeError::BatchOperationNotFound { .. } => true,
        EdgeError::ForwardedStatus(status) => status.code() == tonic::Code::NotFound,
        _ => false,
    };
    if not_found {
        return AttemptVerdict::Complete;
    }
    let message = error.to_string();
    let non_retryable = match params {
        BatchOperationParams::UpdateWorkflowExecutionOptions { .. } => {
            message.contains(PINNED_VERSION_NOT_IN_TASK_QUEUE)
        }
        BatchOperationParams::Reset {
            target: BatchResetTarget::FirstWorkflowTask | BatchResetTarget::LastWorkflowTask,
            ..
        } => message.contains(NO_WORKFLOW_TASK_FOUND),
        _ => false,
    };
    if non_retryable {
        AttemptVerdict::NonRetryable
    } else {
        AttemptVerdict::Retryable
    }
}

/// `ErrPinnedVersionNotInTaskQueueSubstring`
/// (`common/worker_versioning/worker_versioning.go:47 @ v1.32.0`).
const PINNED_VERSION_NOT_IN_TASK_QUEUE: &str = "is not present in task queue";

/// The text [`resolve_reset_target_from_history`] gives a reset by type that
/// finds no workflow task.
const NO_WORKFLOW_TASK_FOUND: &str = "no workflow task event found";

/// The client v1.32.0's batcher makes an item's call through, which decides how
/// that call is retried within one attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BatchClient {
    /// The Go SDK client, used for terminate and cancel
    /// (`service/worker/batcher/activities.go:682, 687 @ v1.32.0`).
    Sdk,
    /// The server's frontend client, used for every other operation
    /// (`common/resource/fx.go:292-299 @ v1.32.0`).
    Frontend,
}

impl BatchClient {
    pub(crate) fn for_params(params: &BatchOperationParams) -> Self {
        match params {
            BatchOperationParams::Terminate { .. } | BatchOperationParams::Cancel { .. } => {
                Self::Sdk
            }
            _ => Self::Frontend,
        }
    }

    /// Whether this client retries a call refused with `error`.
    ///
    /// The SDK retries any `RESOURCE_EXHAUSTED` and `UNAVAILABLE` answer, but
    /// not `INTERNAL`: v1.32.0 advertises `InternalErrorDifferentiation`, and
    /// the SDK then leaves `INTERNAL` out of its retries
    /// (`internal/common/retry/interceptor.go:105-110, 146-165`;
    /// `internal/internal_workflow_client.go:1607` at sdk v1.44.0;
    /// `service/frontend/workflow_handler.go:3488 @ v1.32.0`). The frontend
    /// client retries `INTERNAL`, `UNAVAILABLE` and a `RESOURCE_EXHAUSTED`
    /// answer scoped to the system (`IsServiceClientTransientError`,
    /// `common/util.go:204-209, 338-374 @ v1.32.0`); a refusal scoped to the
    /// namespace, such as a busy workflow, reaches the batcher at once.
    pub(crate) fn retries(self, error: &EdgeError) -> bool {
        match error {
            EdgeError::LaneOverloaded(_)
            | EdgeError::PersistenceLimitExceeded
            | EdgeError::ServiceUnavailable(_)
            | EdgeError::RemoteRouteUnsupported { .. } => true,
            EdgeError::ForwardedStatus(status) => match status.code() {
                tonic::Code::Unavailable => true,
                tonic::Code::Internal => self == Self::Frontend,
                tonic::Code::ResourceExhausted => self == Self::Sdk,
                _ => false,
            },
            EdgeError::Internal(_) => self == Self::Frontend,
            EdgeError::WorkflowBusy
            | EdgeError::WorkflowClosing
            | EdgeError::ResourceExhausted(_)
            | EdgeError::ConcurrentLimitExceeded(_) => self == Self::Sdk,
            _ => false,
        }
    }
}

/// The time source an item's waits read. Production reads tokio's clock, the
/// one the batch's pacing has always slept on; tests script it.
pub(crate) trait BatchClock {
    /// Time since an arbitrary fixed origin.
    fn now(&self) -> Duration;
    /// Wait for `duration`.
    fn sleep(&self, duration: Duration) -> impl Future<Output = ()> + Send;
}

/// [`BatchClock`] over tokio's clock.
#[derive(Debug)]
pub(crate) struct TokioBatchClock {
    origin: tokio::time::Instant,
}

impl Default for TokioBatchClock {
    fn default() -> Self {
        Self {
            origin: tokio::time::Instant::now(),
        }
    }
}

impl BatchClock for TokioBatchClock {
    fn now(&self) -> Duration {
        self.origin.elapsed()
    }

    fn sleep(&self, duration: Duration) -> impl Future<Output = ()> + Send {
        tokio::time::sleep(duration)
    }
}

/// Make one attempt's call, retrying a load refusal as `client` would, until
/// the call succeeds, fails otherwise, or the next wait would reach `deadline`.
///
/// The SDK waits 200 ms × 2ⁿ before its n-th retry, never longer than one tenth
/// of the time the call had left when it began nor shorter than 200 ms, and
/// gives up once the attempt's deadline passes
/// (`createDynamicServiceRetryPolicy`, `internal/internal_retry.go:12-41`;
/// `internal/internal_utils.go:101-103`; `internal/common/retry/interceptor.go:114-145`
/// at sdk v1.44.0; the retrier numbers its first retry 1,
/// `go-grpc-middleware/v2@v2.3.3/interceptors/retry/retry.go:38-39, 255-259`).
/// The frontend client retries once after 200 ms. The SDK also spreads each
/// wait by up to 20% at random (`interceptor.go:32`); Tokeira leaves that out,
/// since it moves retries in time and changes no outcome. A call already in
/// flight at the deadline is never cut short: an edge call commits or refuses
/// as a whole.
pub(crate) async fn call_with_client_retry<C, F, Fut>(
    client: BatchClient,
    deadline: Duration,
    clock: &C,
    mut call: F,
) -> EdgeResult<()>
where
    C: BatchClock,
    F: FnMut() -> Fut,
    Fut: Future<Output = EdgeResult<()>>,
{
    let longest_wait =
        (deadline.saturating_sub(clock.now()) / 10).max(CLIENT_RETRY_INITIAL_INTERVAL);
    let mut retries: u32 = 0;
    loop {
        let result = call().await;
        match &result {
            Err(error) if client.retries(error) => {}
            _ => return result,
        }
        retries += 1;
        let wait = match client {
            BatchClient::Sdk => CLIENT_RETRY_INITIAL_INTERVAL
                .saturating_mul(2u32.saturating_pow(retries))
                .min(longest_wait),
            BatchClient::Frontend if retries < FRONTEND_CLIENT_MAX_ATTEMPTS => {
                CLIENT_RETRY_INITIAL_INTERVAL
            }
            BatchClient::Frontend => return result,
        };
        if clock.now().saturating_add(wait) >= deadline {
            return result;
        }
        clock.sleep(wait).await;
    }
}

/// How one item ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ItemOutcome {
    Complete,
    Failed,
}

/// Apply one item in attempts until it completes, fails without retry, spends
/// [`ITEM_RETRY_LIMIT`], or the batch is stopped while it is retrying.
///
/// Each attempt waits for `pacing` inside its own [`ITEM_ATTEMPT_TIMEOUT`], as
/// v1.32.0's attempt waits on the batch rate limiter inside its bounded context
/// (`service/worker/batcher/activities.go:634, 962-969 @ v1.32.0`). A batch
/// stopped mid-item ends that item as a failure, as v1.32.0 stops retrying
/// once its context is done (`activities.go:909`).
pub(crate) async fn run_item<C, F, Fut>(
    params: &BatchOperationParams,
    clock: &C,
    pacing: Duration,
    cancellation_token: &CancellationToken,
    mut attempt: F,
) -> ItemOutcome
where
    C: BatchClock,
    F: FnMut() -> Fut,
    Fut: Future<Output = EdgeResult<()>>,
{
    let client = BatchClient::for_params(params);
    let mut retries: u32 = 0;
    loop {
        let deadline = clock.now().saturating_add(ITEM_ATTEMPT_TIMEOUT);
        clock.sleep(pacing).await;
        let result = call_with_client_retry(client, deadline, clock, &mut attempt).await;
        match classify(&result, params) {
            AttemptVerdict::Complete => return ItemOutcome::Complete,
            AttemptVerdict::Retryable
                if retries < ITEM_RETRY_LIMIT && !cancellation_token.is_cancelled() =>
            {
                retries += 1;
            }
            AttemptVerdict::Retryable | AttemptVerdict::NonRetryable => {
                return ItemOutcome::Failed;
            }
        }
    }
}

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

    let pacing = compute_sleep_duration(entry.max_operations_per_second);
    let (service, dispatch_ctx, job_id, entry) = (&service, &dispatch_ctx, &job_id, &entry);
    run_items(
        workflows,
        &entry.operation_params,
        &TokioBatchClock::default(),
        pacing,
        &cancellation_token,
        &entry.counters,
        move |workflow_ref: WorkflowExecutionRef| async move {
            apply_operation(service, dispatch_ctx, job_id, &workflow_ref, entry).await
        },
    )
    .await;

    Ok(())
}

/// Apply every item in order and count each once. Items not reached before the
/// batch is stopped are not counted.
pub(crate) async fn run_items<C, T, F, Fut>(
    items: Vec<T>,
    params: &BatchOperationParams,
    clock: &C,
    pacing: Duration,
    cancellation_token: &CancellationToken,
    counters: &BatchProgressCounters,
    mut apply: F,
) where
    C: BatchClock,
    T: Clone,
    F: FnMut(T) -> Fut,
    Fut: Future<Output = EdgeResult<()>>,
{
    for item in items {
        if cancellation_token.is_cancelled() {
            break;
        }
        let outcome = run_item(params, clock, pacing, cancellation_token, || {
            apply(item.clone())
        })
        .await;
        let counter = match outcome {
            ItemOutcome::Complete => &counters.complete,
            ItemOutcome::Failed => &counters.failure,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }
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
    entry: &tokeira_runtime::BatchOperationEntry,
) -> EdgeResult<()> {
    match &entry.operation_params {
        BatchOperationParams::Terminate { details, identity } => {
            service
                .terminate_workflow_batch_internal(
                    ctx,
                    workflow_ref,
                    details.clone(),
                    identity.clone(),
                    entry.reason.clone(),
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
            reapply_exclusions,
            identity: _,
        } => {
            let fork_event_id = service
                .resolve_reset_target_batch_internal(ctx, workflow_ref, target)
                .await?;
            // The batcher resolves the target before the reset RPC checks
            // the type. INTERNAL also keeps the frontend client's retry
            // behavior (service/worker/batcher/activities.go:718-750,
            // service/frontend/workflow_handler.go:2405-2414, common/util.go:338-364 @ v1.32.0).
            let (reapply_exclude_signal, reapply_exclude_update, reapply_exclude_all) =
                reapply_exclusions
                    .as_ref()
                    .map_err(|message| EdgeError::Internal(message.clone()))?;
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
                        reapply_exclude_all: *reapply_exclude_all,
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
            faults,
            ..
        } => {
            service
                .update_workflow_execution_options_batch_internal(
                    ctx,
                    workflow_ref,
                    versioning_override.clone(),
                    priority.clone(),
                    faults,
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
        BatchOperationParams::ResetActivity {
            target,
            reset_heartbeat,
            keep_paused,
            jitter,
            restore_original_options,
            ..
        } => {
            service
                .reset_activity_batch_internal(
                    ctx,
                    workflow_ref,
                    tokeira_runtime::ResetActivitiesRequest {
                        target: target.clone(),
                        reset_heartbeat: *reset_heartbeat,
                        keep_paused: *keep_paused,
                        jitter: *jitter,
                        restore_original_options: *restore_original_options,
                        request: crate::workflow_service::batch_request_context(ctx),
                        now: service.clock().now(),
                    },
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

#[cfg(test)]
mod tests {
    use std::sync::{
        Mutex,
        atomic::{AtomicU64, AtomicUsize},
    };

    use proptest::prelude::*;
    use tokeira_runtime::BatchOptionsFaults;

    use super::*;

    #[derive(Debug, Default)]
    struct ScriptedClock {
        now: Mutex<Duration>,
        waits: Mutex<Vec<Duration>>,
    }

    impl BatchClock for ScriptedClock {
        fn now(&self) -> Duration {
            *self.now.lock().expect("clock lock")
        }

        fn sleep(&self, duration: Duration) -> impl Future<Output = ()> + Send {
            *self.now.lock().expect("clock lock") += duration;
            self.waits.lock().expect("clock lock").push(duration);
            std::future::ready(())
        }
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Outcome {
        Ok,
        NotFound,
        Busy,
        Overloaded,
        Internal,
        Other,
        PinnedAbsent,
    }

    fn answer(outcome: Outcome) -> EdgeResult<()> {
        match outcome {
            Outcome::Ok => Ok(()),
            Outcome::NotFound => Err(EdgeError::WorkflowNotFound {
                namespace: "default".to_owned(),
                workflow_id: "wf".to_owned(),
            }),
            Outcome::Busy => Err(EdgeError::WorkflowBusy),
            Outcome::Overloaded => Err(EdgeError::LaneOverloaded("lane full".to_owned())),
            Outcome::Internal => Err(EdgeError::Internal("store failed".to_owned())),
            Outcome::Other => Err(EdgeError::BadRequest(
                "error applying update_options: versioning_override fields must be updated together"
                    .to_owned(),
            )),
            Outcome::PinnedAbsent => Err(EdgeError::BadRequest(
                "Pinned version 'd:b' is not present in task queue 'q' of type 'Workflow'"
                    .to_owned(),
            )),
        }
    }

    fn signal() -> BatchOperationParams {
        BatchOperationParams::Signal {
            signal_name: "s".to_owned(),
            input: None,
            identity: "op".to_owned(),
        }
    }

    fn update_options() -> BatchOperationParams {
        BatchOperationParams::UpdateWorkflowExecutionOptions {
            identity: "op".to_owned(),
            versioning_override: tokeira_kernel::VersioningOverrideChange::Unchanged,
            priority: tokeira_runtime::BatchPriorityChange::Unchanged,
            faults: BatchOptionsFaults::default(),
        }
    }

    fn block_on<F: Future>(future: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime")
            .block_on(future)
    }

    #[test]
    fn classify_follows_the_batcher() {
        let reset_by_type = BatchOperationParams::Reset {
            identity: "op".to_owned(),
            target: BatchResetTarget::LastWorkflowTask,
            reason: "r".to_owned(),
            post_reset_overrides: Ok(Vec::new()),
            reapply_exclusions: Ok((false, false, false)),
        };
        let no_task = Err(EdgeError::BadRequest(NO_WORKFLOW_TASK_FOUND.to_owned()));
        assert_eq!(
            classify(&no_task, &reset_by_type),
            AttemptVerdict::NonRetryable
        );
        assert_eq!(classify(&no_task, &signal()), AttemptVerdict::Retryable);
        let pinned = answer(Outcome::PinnedAbsent);
        assert_eq!(
            classify(&pinned, &update_options()),
            AttemptVerdict::NonRetryable
        );
        assert_eq!(classify(&pinned, &signal()), AttemptVerdict::Retryable);
        assert_eq!(
            classify(&answer(Outcome::NotFound), &signal()),
            AttemptVerdict::Complete
        );
        assert_eq!(
            classify(&Err(EdgeError::NotFound("closed".to_owned())), &signal()),
            AttemptVerdict::Complete
        );
        assert_eq!(
            classify(
                &Err(EdgeError::NamespaceNotFound("gone".to_owned())),
                &signal()
            ),
            AttemptVerdict::Retryable
        );
        assert_eq!(
            classify(&answer(Outcome::Other), &update_options()),
            AttemptVerdict::Retryable
        );
    }

    /// A terminate refused as busy for five seconds succeeds within one
    /// attempt: the SDK waits 400 ms, 800 ms, 1.6 s, then its longest wait of
    /// one tenth of the 30 s it began with.
    #[test]
    fn a_busy_terminate_is_retried_inside_one_attempt() {
        let clock = ScriptedClock::default();
        let calls = AtomicUsize::new(0);
        let result = block_on(call_with_client_retry(
            BatchClient::Sdk,
            ITEM_ATTEMPT_TIMEOUT,
            &clock,
            || {
                calls.fetch_add(1, Ordering::Relaxed);
                let busy = clock.now() < Duration::from_secs(5);
                std::future::ready(if busy {
                    Err(EdgeError::WorkflowBusy)
                } else {
                    Ok(())
                })
            },
        ));
        assert!(result.is_ok());
        assert_eq!(calls.load(Ordering::Relaxed), 5);
        assert_eq!(
            *clock.waits.lock().expect("clock lock"),
            [400, 800, 1600, 3000].map(Duration::from_millis)
        );
    }

    /// An `INTERNAL` answer is retried by the frontend client and not by the
    /// SDK, which v1.32.0's `InternalErrorDifferentiation` capability switches
    /// off.
    #[test]
    fn only_the_frontend_client_retries_an_internal_answer() {
        for (client, expected_calls) in [(BatchClient::Frontend, 2), (BatchClient::Sdk, 1)] {
            let clock = ScriptedClock::default();
            let calls = AtomicUsize::new(0);
            let result = block_on(call_with_client_retry(
                client,
                ITEM_ATTEMPT_TIMEOUT,
                &clock,
                || {
                    let call = calls.fetch_add(1, Ordering::Relaxed);
                    std::future::ready(if call == 0 {
                        answer(Outcome::Internal)
                    } else {
                        Ok(())
                    })
                },
            ));
            assert_eq!(calls.load(Ordering::Relaxed), expected_calls, "{client:?}");
            assert_eq!(
                result.is_ok(),
                client == BatchClient::Frontend,
                "{client:?}"
            );
        }
    }

    /// The model of both clients, written from the v1.32.0 and SDK sources:
    /// the instants of each call and the outcome the attempt ends with.
    fn reference_client(
        client: BatchClient,
        start: Duration,
        deadline: Duration,
        script: &[Outcome],
    ) -> (Vec<Duration>, Outcome) {
        let longest = (deadline.saturating_sub(start) / 10).max(Duration::from_millis(200));
        let mut now = start;
        let mut calls = Vec::new();
        for (index, outcome) in script
            .iter()
            .copied()
            .chain(std::iter::repeat(Outcome::Ok))
            .enumerate()
        {
            calls.push(now);
            let retried = match outcome {
                Outcome::Overloaded => true,
                Outcome::Busy => client == BatchClient::Sdk,
                Outcome::Internal => client == BatchClient::Frontend,
                _ => false,
            };
            if !retried {
                return (calls, outcome);
            }
            let retry = index as u32 + 1;
            let wait = match client {
                BatchClient::Sdk => Duration::from_millis(200)
                    .saturating_mul(2u32.saturating_pow(retry))
                    .min(longest),
                BatchClient::Frontend if retry < 2 => Duration::from_millis(200),
                BatchClient::Frontend => return (calls, outcome),
            };
            if now + wait >= deadline {
                return (calls, outcome);
            }
            now += wait;
        }
        unreachable!("the script ends in success")
    }

    fn arb_call_outcome() -> impl Strategy<Value = Outcome> {
        prop_oneof![
            4 => Just(Outcome::Busy),
            4 => Just(Outcome::Overloaded),
            2 => Just(Outcome::Internal),
            1 => Just(Outcome::Other),
            1 => Just(Outcome::Ok),
        ]
    }

    // Feature: v132-batch-operations-and-workers, Property 5a: retries inside an attempt follow the client timings
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]
        #[test]
        fn property_retries_inside_an_attempt_follow_the_client_timings(
            sdk in any::<bool>(),
            start_ms in 0u64..40_000,
            pacing_ms in 0u64..2_000,
            script in proptest::collection::vec(arb_call_outcome(), 0..40),
        ) {
            let client = if sdk { BatchClient::Sdk } else { BatchClient::Frontend };
            let clock = ScriptedClock::default();
            *clock.now.lock().expect("clock lock") = Duration::from_millis(start_ms);
            let deadline = clock.now() + ITEM_ATTEMPT_TIMEOUT;
            block_on(clock.sleep(Duration::from_millis(pacing_ms)));
            let call_start = clock.now();
            let instants = Mutex::new(Vec::new());
            let index = AtomicUsize::new(0);
            let result = block_on(call_with_client_retry(client, deadline, &clock, || {
                instants.lock().expect("lock").push(clock.now());
                let next = index.fetch_add(1, Ordering::Relaxed);
                std::future::ready(answer(script.get(next).copied().unwrap_or(Outcome::Ok)))
            }));
            let (expected_calls, expected_outcome) =
                reference_client(client, call_start, deadline, &script);
            let instants = instants.into_inner().expect("lock");
            prop_assert_eq!(&instants, &expected_calls);
            prop_assert!(instants.iter().all(|instant| *instant < deadline));
            prop_assert_eq!(result.is_ok(), expected_outcome == Outcome::Ok);
        }
    }

    /// One item's attempt outcomes: a prefix, then one outcome repeated.
    #[derive(Clone, Debug)]
    struct ItemScript {
        prefix: Vec<Outcome>,
        rest: Outcome,
    }

    impl ItemScript {
        fn attempt(&self, index: usize) -> Outcome {
            self.prefix.get(index).copied().unwrap_or(self.rest)
        }
    }

    fn arb_attempt_outcome() -> impl Strategy<Value = Outcome> {
        prop_oneof![
            Just(Outcome::Ok),
            Just(Outcome::NotFound),
            Just(Outcome::Busy),
            Just(Outcome::Other),
            Just(Outcome::PinnedAbsent),
        ]
    }

    fn arb_item() -> impl Strategy<Value = ItemScript> {
        (
            proptest::collection::vec(arb_attempt_outcome(), 0..6),
            arb_attempt_outcome(),
        )
            .prop_map(|(prefix, rest)| ItemScript { prefix, rest })
    }

    /// The counts v1.32.0's batcher reaches for the same attempt outcomes,
    /// with the batch stopped as call `stop_after` returns.
    fn reference_counts(
        items: &[ItemScript],
        options: bool,
        stop_after: Option<usize>,
    ) -> (u64, u64) {
        let (mut complete, mut failure, mut calls, mut stopped) = (0, 0, 0usize, false);
        for item in items {
            if stopped {
                break;
            }
            let mut attempt = 0;
            loop {
                let outcome = item.attempt(attempt);
                calls += 1;
                stopped |= stop_after == Some(calls);
                let retryable = match outcome {
                    Outcome::Ok | Outcome::NotFound => {
                        complete += 1;
                        break;
                    }
                    Outcome::PinnedAbsent => !options,
                    _ => true,
                };
                if retryable && attempt < 50 && !stopped {
                    attempt += 1;
                } else {
                    failure += 1;
                    break;
                }
            }
        }
        (complete, failure)
    }

    // Feature: v132-batch-operations-and-workers, Property 5: item counts follow the attempt outcomes
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]
        #[test]
        fn property_item_counts_follow_the_attempt_outcomes(
            items in proptest::collection::vec(arb_item(), 0..8),
            options in any::<bool>(),
            stop_after in proptest::option::of(1usize..300),
        ) {
            let params = if options { update_options() } else { signal() };
            let clock = ScriptedClock::default();
            let token = CancellationToken::new();
            let counters = BatchProgressCounters {
                total: AtomicU64::new(items.len() as u64),
                ..Default::default()
            };
            let calls = AtomicUsize::new(0);
            let attempts: Vec<AtomicUsize> = items.iter().map(|_| AtomicUsize::new(0)).collect();
            block_on(run_items(
                (0..items.len()).collect(),
                &params,
                &clock,
                Duration::from_millis(20),
                &token,
                &counters,
                |index: usize| {
                    let attempt = attempts[index].fetch_add(1, Ordering::Relaxed);
                    let call = calls.fetch_add(1, Ordering::Relaxed) + 1;
                    if stop_after == Some(call) {
                        token.cancel();
                    }
                    std::future::ready(answer(items[index].attempt(attempt)))
                },
            ));
            let complete = counters.complete.load(Ordering::Relaxed);
            let failure = counters.failure.load(Ordering::Relaxed);
            prop_assert_eq!((complete, failure), reference_counts(&items, options, stop_after));
            prop_assert!(complete + failure <= items.len() as u64);
            if stop_after.is_none_or(|stop| stop > calls.load(Ordering::Relaxed)) {
                prop_assert_eq!(complete + failure, items.len() as u64);
            }
            prop_assert!(attempts.iter().all(|attempt| attempt.load(Ordering::Relaxed) <= 51));
            // Every attempt is paced.
            prop_assert_eq!(
                clock.waits.lock().expect("clock lock").len(),
                calls.load(Ordering::Relaxed)
            );
        }
    }

    /// An options batch whose merge refuses spends every attempt on each item
    /// and counts each item once as a failure.
    #[test]
    fn an_options_batch_the_merge_refuses_fails_each_item_after_51_attempts() {
        let clock = ScriptedClock::default();
        let token = CancellationToken::new();
        let counters = BatchProgressCounters::default();
        let calls = AtomicUsize::new(0);
        block_on(run_items(
            vec![(); 3],
            &update_options(),
            &clock,
            Duration::ZERO,
            &token,
            &counters,
            |()| {
                calls.fetch_add(1, Ordering::Relaxed);
                std::future::ready(answer(Outcome::Other))
            },
        ));
        assert_eq!(calls.load(Ordering::Relaxed), 3 * 51);
        assert_eq!(counters.failure.load(Ordering::Relaxed), 3);
        assert_eq!(counters.complete.load(Ordering::Relaxed), 0);
    }
}
