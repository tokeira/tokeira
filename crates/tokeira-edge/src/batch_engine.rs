//! Batch operations: applying one operation to many workflows.
//!
//! A batch is a record in the store ([`tokeira_storage::BatchOperationRepository`]).
//! One node at a time works it, under a lease, and any node can start, stop, describe
//! and list it.
//!
//! - `host` is a node's part: it starts batches, takes over those whose node
//!   stopped, and deletes old ones.
//! - `job` works one batch, page by page.
//! - `pace` says when an attempt may begin.
//! - `list` orders a namespace's batches.
//! - This file applies one target.
//!
//! Each target is one item. An item is applied in attempts, as v1.32.0's
//! batcher applies a task (`service/worker/batcher/activities.go:886-930
//! @ v1.32.0`): every attempt waits for the batch's pace, then calls the edge;
//! a call refused for load is retried inside the attempt with the timings of
//! the client v1.32.0 would have used; an attempt that still fails with a
//! retryable error is repeated in place, up to `ITEM_RETRY_LIMIT` times. The
//! item counts once, complete or failed, whatever the number of attempts. Every
//! attempt sends the same request ID, also after another node has taken the batch
//! over; `target_request_id` says what a repeated call does.
//!
//! The timings below are v1.32.0's fixed defaults, not configuration: a public
//! `StartBatchOperation` cannot change any of them.

use std::{future::Future, time::Duration};

use tokeira_runtime::{
    BatchOperationParams, BatchOperationType, BatchResetTarget, WorkflowExecutionRef,
};
use tokeira_types::RequestId;
use tokio::time::Instant;
use uuid::Uuid;

mod host;
mod job;
mod list;
mod pace;
#[cfg(test)]
mod tests;

pub use host::{BatchHost, BatchTargetError, BatchTargetForwarder, ForwardedBatchTarget};
pub(crate) use host::{BatchStopOutcome, LoadedBatch, store_error};
use pace::BatchPace;

use crate::{
    errors::{EdgeError, EdgeResult},
    routing::SHARD_UNAVAILABLE,
    translate::batch::StartBatchOperationRequest,
    workflow_service::{BatchDispatchContext, BatchResetItem, WorkflowService},
};

/// Retries of one item after its first attempt: the batcher's
/// `defaultAttemptsOnRetryableError`, which a public start never overrides
/// (`service/worker/batcher/workflow.go:24, 339-342`; the attempt counter
/// starts at 1 and is retried while it is at most 50, so an item has at most 51
/// attempts, `activities.go:125, 909 @ v1.32.0`).
pub(crate) const ITEM_RETRY_LIMIT: u32 = 50;

/// The bound on one attempt, the wait for the batch's own pace included:
/// `defaultTaskTimeout` (`service/worker/batcher/activities.go:45, 564-575, 634
/// @ v1.32.0`).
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
    /// namespace, such as a busy workflow, reaches the batcher at once. Both
    /// retry a call that nothing answered ([`EdgeError::is_passing_outage`]).
    pub(crate) fn retries(self, error: &EdgeError) -> bool {
        match error {
            EdgeError::LaneOverloaded(_)
            | EdgeError::PersistenceLimitExceeded
            | EdgeError::ServiceUnavailable(_)
            | EdgeError::StoreUnavailable(_)
            | EdgeError::RemoteRouteUnsupported { .. }
            | EdgeError::NotShardOwner { .. } => true,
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

impl EdgeError {
    /// Whether nothing answered for a batch's target: its shard has no owner, its owner
    /// can't be reached or has closed its store, or the database didn't answer.
    ///
    /// When a node dies, its shards belong to nobody until their leases lapse, 30 seconds
    /// after the last renewal, and a database that changes over is away for seconds. The
    /// frontend client's one retry would spend all 51 attempts in about 10 seconds, and
    /// every workflow that the outage touches would count as a failure. So an attempt goes
    /// on asking, with the SDK's waits, whatever the operation. v1.32.0 also gives such a
    /// call longer: its history client, its frontend and the batcher's client each repeat
    /// it (`common/util.go:42-53, 338-374 @ v1.32.0`).
    pub(crate) fn is_passing_outage(&self) -> bool {
        match self {
            EdgeError::RemoteRouteUnsupported { .. }
            | EdgeError::NotShardOwner { .. }
            | EdgeError::StoreUnavailable(_) => true,
            // The router's answer while no node is known to hold the shard.
            EdgeError::ServiceUnavailable(message) => message == SHARD_UNAVAILABLE,
            _ => false,
        }
    }
}

/// Make one attempt's call, retrying a load refusal as `client` would, until
/// the call succeeds, fails otherwise, or the next wait would reach `deadline`.
/// `None` if the batch ended here first. A node that doesn't know the call ends the
/// attempt at once.
///
/// `call` answers `None` if it sent nothing, because the lease no longer allowed it. It
/// is then made again as soon as the lease does.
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
///
/// `call` receives the attempt's deadline, for a call that leaves this node.
async fn call_with_client_retry<F, Fut>(
    client: BatchClient,
    mut deadline: Instant,
    pace: &BatchPace,
    mut call: F,
) -> Option<Result<(), BatchTargetError>>
where
    F: FnMut(Instant) -> Fut,
    Fut: Future<Output = Option<Result<(), BatchTargetError>>>,
{
    let longest_wait = (deadline.saturating_duration_since(Instant::now()) / 10)
        .max(CLIENT_RETRY_INITIAL_INTERVAL);
    let mut retries: u32 = 0;
    loop {
        let asked = Instant::now();
        if !pace.wait_to_send().await {
            return None;
        }
        // A node that may not send for a while, because its lease was not renewed in
        // time, holds that against no target.
        deadline += asked.elapsed();
        let Some(result) = call(deadline).await else {
            continue;
        };
        let passing = match &result {
            Err(BatchTargetError::Failed(error)) if client.retries(error) => {
                error.is_passing_outage()
            }
            _ => return Some(result),
        };
        retries += 1;
        let wait = if passing || client == BatchClient::Sdk {
            CLIENT_RETRY_INITIAL_INTERVAL
                .saturating_mul(2u32.saturating_pow(retries))
                .min(longest_wait)
        } else if retries < FRONTEND_CLIENT_MAX_ATTEMPTS {
            CLIENT_RETRY_INITIAL_INTERVAL
        } else {
            return Some(result);
        };
        if Instant::now() + wait >= deadline {
            return Some(result);
        }
        pace.unless_ended(tokio::time::sleep(wait)).await?;
    }
}

/// How one item ended, or why it hasn't yet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ItemOutcome {
    Complete,
    Failed,
    /// The node that owns the target's workflow doesn't know the call. The item gives up
    /// its place and is looked at again later, with the `retries` it had used before.
    Waits {
        retries: u32,
    },
}

/// Apply one item in attempts until it completes, fails without retry, spends
/// [`ITEM_RETRY_LIMIT`] or has to wait for another node. `retries` are those it used
/// before such a wait. `None` if this node had to let go of the batch first. The item
/// then counts for nothing here, and a node that takes the batch over begins it again.
///
/// Each attempt waits for the batch's own pace inside its [`ITEM_ATTEMPT_TIMEOUT`],
/// as v1.32.0's attempt waits on the batch rate limiter inside its bounded context
/// (`service/worker/batcher/activities.go:634, 962-969 @ v1.32.0`). The wait for
/// the pace that a node's batches share comes before it.
async fn run_item<F, Fut>(
    params: &BatchOperationParams,
    pace: &BatchPace,
    mut retries: u32,
    mut attempt: F,
) -> Option<ItemOutcome>
where
    F: FnMut(Instant) -> Fut,
    Fut: Future<Output = Option<Result<(), BatchTargetError>>>,
{
    let client = BatchClient::for_params(params);
    loop {
        if !pace.wait_to_begin().await {
            return None;
        }
        let deadline = Instant::now() + ITEM_ATTEMPT_TIMEOUT;
        if !pace.wait_for_own_turn().await {
            return None;
        }
        let result = match call_with_client_retry(client, deadline, pace, &mut attempt).await? {
            Ok(()) => Ok(()),
            Err(BatchTargetError::Failed(error)) => Err(error),
            Err(BatchTargetError::UnknownCall) => return Some(ItemOutcome::Waits { retries }),
            // The owner is known and didn't act, as one that is too busy.
            Err(error @ BatchTargetError::CredentialRefused(_)) => {
                Err(EdgeError::ServiceUnavailable(error.to_string()))
            }
        };
        match classify(&result, params) {
            AttemptVerdict::Complete => return Some(ItemOutcome::Complete),
            AttemptVerdict::Retryable if retries < ITEM_RETRY_LIMIT => retries += 1,
            // A call can fail because this node shuts down, and that is no target's end. If
            // it counted, the last page of a batch could be recorded as finished, and no
            // other node would go on with it.
            AttemptVerdict::Retryable => {
                return pace
                    .unless_ended(std::future::ready(ItemOutcome::Failed))
                    .await;
            }
            AttemptVerdict::NonRetryable => return Some(ItemOutcome::Failed),
        }
    }
}

/// The request ID that every attempt at `target` shares.
///
/// The batcher derives those of a signal and a reset from the job ID
/// (`service/worker/batcher/activities.go:698-699, 740-744 @ v1.32.0`), and Tokeira
/// derives the same ones. It gives the other operations none. A call to the edge needs
/// one here, so they get one that only this life of the job has, and a new job with an
/// old ID shares none.
///
/// A call is repeated when the answer to the first was lost, or when another node works
/// its page again. What the second does is what it does in v1.32.0:
///
/// - Each run applies a signal once. A terminate, a cancel or a delete finds nothing left
///   to do.
/// - A reset is recognised only while the run that it made is the workflow's current one
///   (`service/history/api/resetworkflow/api.go:87-100, 125-132 @ v1.32.0`). A reset by
///   query can also list the runs that its own resets made. Their IDs are new, so they are
///   reset too.
/// - A change to a workflow's options or to its activities is carried out again, whatever
///   its ID (`activities.go:753-840 @ v1.32.0`).
/// - A target without a run ID is the current run, so the second call reaches one that
///   started in between. A reset by build ID is the exception: `target` then names the run
///   that the first call found (`BatchJob::send`).
fn target_request_id(
    request: &StartBatchOperationRequest,
    incarnation: Uuid,
    target: &WorkflowExecutionRef,
) -> RequestId {
    let workflow = target.workflow_id.as_str();
    let run = target.run_id.as_deref().unwrap_or_default();
    let incarnation = incarnation.hyphenated().to_string();
    let job = request.job_id.0.as_str();
    let own = |operation| deterministic_request_id(&incarnation, &[operation, workflow, run]);
    RequestId(match &request.operation_params {
        BatchOperationParams::Signal { signal_name, .. } => {
            deterministic_request_id(job, &["signal", workflow, run, signal_name])
        }
        BatchOperationParams::Reset { .. } => {
            deterministic_request_id(job, &["reset", workflow, run])
        }
        BatchOperationParams::Terminate { .. } => own("terminate"),
        BatchOperationParams::Cancel { .. } => own("cancel"),
        BatchOperationParams::Delete { .. } => own("delete"),
        BatchOperationParams::UpdateWorkflowExecutionOptions { .. } => own("update_options"),
        BatchOperationParams::UnpauseActivity { .. } => own("unpause_activity"),
        BatchOperationParams::ResetActivity { .. } => own("reset_activity"),
        BatchOperationParams::UpdateActivityOptions { .. } => own("update_activity_options"),
    })
}

/// The visibility query that finds a batch's targets. `None` for a batch that lists
/// them.
///
/// The batcher adds a filter to the caller's query, so that an operation on open
/// workflows never lists closed ones; a deletion and a reset take both
/// (`adjustQueryBatchTypeEnum`, `service/worker/batcher/activities.go:41, 530-549`).
/// An unpause by activity type first narrows it to the workflows with such an
/// activity paused (`buildUnpauseActivityVisibilityQuery`,
/// `service/frontend/workflow_handler.go:5850-5861, 5933-5966 @ v1.32.0`). Describe
/// still shows the query that the caller gave.
fn target_query(request: &StartBatchOperationRequest) -> Option<String> {
    let query = request.visibility_query.as_deref()?;
    let narrowed = match &request.operation_params {
        BatchOperationParams::UnpauseActivity {
            target: tokeira_kernel::ActivityControlTarget::Type(activity_type),
            ..
        } => {
            let paused = quoted(&format!("property:activityType={activity_type}"));
            format!("TemporalPauseInfo = {paused} AND ({query})")
        }
        _ => query.to_owned(),
    };
    Some(match request.operation_type {
        BatchOperationType::Delete | BatchOperationType::Reset => narrowed,
        _ => format!("({narrowed}) AND (ExecutionStatus='Running' OR ExecutionStatus='Paused')"),
    })
}

/// `text` as a string of the query language.
fn quoted(text: &str) -> String {
    format!("'{}'", text.replace('\\', r"\\").replace('\'', r"\'"))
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

/// Apply a batch's operation to `target` on this node, which has to own the workflow.
async fn apply_operation(
    service: &WorkflowService,
    ctx: &BatchDispatchContext,
    request: &StartBatchOperationRequest,
    workflow_ref: &WorkflowExecutionRef,
) -> EdgeResult<()> {
    match &request.operation_params {
        BatchOperationParams::Terminate { details, identity } => {
            service
                .terminate_workflow_batch_internal(
                    ctx,
                    workflow_ref,
                    details.clone(),
                    identity.clone(),
                    request.reason.clone(),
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
            post_reset_updates,
            reapply_exclusions,
            identity: _,
        } => {
            let (fork_event_id, base) = service
                .resolve_reset_target_batch_internal(ctx, workflow_ref, target)
                .await?;
            // The batcher resolves the target before the reset RPC checks
            // the type. INTERNAL also keeps the frontend client's retry
            // behavior (service/worker/batcher/activities.go:718-750,
            // service/frontend/workflow_handler.go:2405-2414, common/util.go:338-364 @ v1.32.0).
            let reapply_exclusions = reapply_exclusions
                .as_ref()
                .map_err(|message| EdgeError::Internal(message.clone()))?;
            service
                .reset_workflow_batch_internal(
                    ctx,
                    &base,
                    BatchResetItem {
                        fork_event_id,
                        reason: reason.clone(),
                        reapply_exclusions: *reapply_exclusions,
                        post_reset_updates: post_reset_updates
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
            let now = service.clock().now();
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
                        request: ctx.request(now),
                        now,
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
        BatchResetTarget::BuildId { .. } => Err(EdgeError::BadRequest(
            "batch reset BuildId target is not supported yet".to_string(),
        )),
    }
}
