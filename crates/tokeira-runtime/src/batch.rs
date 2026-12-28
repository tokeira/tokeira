//! What a batch operation does, in the engine's own types.
//!
//! The edge crate executes batches, because it needs visibility and the
//! transport-facing workflow operations, and the storage crate keeps their records.
//! These types stay independent of generated proto and edge authentication types.

use std::sync::Arc;
use time::{Duration, OffsetDateTime};
use tokeira_kernel::{
    ActivityControlTarget, ActivityRetryPolicyPatch, FieldChange, PostResetOptions, PriorityPatch,
    VersioningOverride, VersioningOverrideChange,
};
pub use tokeira_storage::{BatchOperationState, BatchOperationType};
use tokeira_types::{NamespaceId, Payloads, TaskQueueName};
use tokio::sync::OwnedSemaphorePermit;

tokio::task_local! {
    pub(crate) static BATCH_TARGET_PERMIT: Arc<OwnedSemaphorePermit>;
}

/// Keep the receiving server's handler place until both the forwarded call
/// and any deletion it starts have ended. Local batches already await each
/// deletion in their own worker, even when the batch stops.
pub async fn scope_batch_target<F: Future>(permit: OwnedSemaphorePermit, call: F) -> F::Output {
    BATCH_TARGET_PERMIT.scope(Arc::new(permit), call).await
}

/// The caller's name for a batch, unique within its namespace.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct JobId(pub String);

#[derive(Clone, Debug, PartialEq)]
pub enum BatchOperationParams {
    Terminate {
        details: Option<Payloads>,
        identity: String,
    },
    Cancel {
        identity: String,
    },
    Signal {
        signal_name: String,
        input: Option<Payloads>,
        identity: String,
    },
    Delete {
        identity: String,
    },
    Reset {
        identity: String,
        target: BatchResetTarget,
        reason: String,
        /// Options updates applied to each reset run, in request order, as a direct
        /// reset with the same `post_reset_operations` applies them. An
        /// operation any reset would refuse is kept as its refusal message:
        /// the batch still starts and each workflow's reset fails with it, as
        /// each reset the batcher sends fails
        /// (`service/worker/batcher/activities.go:739-750 @ v1.32.0`).
        post_reset_updates: Result<Vec<PostResetUpdate>, String>,
        /// What each reset leaves out of its reapply, or its INTERNAL refusal.
        /// The batcher forwards the selected reapply type to each reset, so an
        /// unknown value fails the item after target resolution
        /// (service/worker/batcher/activities.go:718-750 @ v1.32.0).
        reapply_exclusions: Result<ResetReapplyExclusions, String>,
    },
    /// Workflow-execution options mutation carried by a batch.
    UpdateWorkflowExecutionOptions {
        /// Client identity recorded on each workflow mutation.
        identity: String,
        /// Validated versioning-override change selected by the update mask.
        versioning_override: VersioningOverrideChange,
        /// Validated Priority mutation selected by the update mask. Each run
        /// merges it into its own Priority.
        priority: FieldChange<PriorityPatch>,
        /// Faults the single-workflow options update would raise for these
        /// options and this mask. A start checks only that the options and the
        /// mask are present, so each item meets these faults through its own
        /// update, in the order that update checks them
        /// (`service/worker/batcher/workflow.go:246-252`;
        /// `service/worker/batcher/activities.go:780-791 @ v1.32.0`).
        faults: BatchOptionsFaults,
    },
    /// Workflow-scoped activity-unpause parameters carried by a batch.
    UnpauseActivity {
        /// Client identity recorded on each workflow mutation.
        identity: String,
        /// Activity type/all selector; batch activity operations do not admit ids.
        target: ActivityControlTarget,
        /// Whether unpause resets the attempt counter.
        reset_attempts: bool,
        /// Whether unpause clears heartbeat details.
        reset_heartbeat: bool,
        /// Maximum randomized redispatch delay.
        jitter: Option<Duration>,
    },
    /// Each workflow receives its own reset with the same selector and controls.
    ResetActivity {
        /// Caller recorded on each workflow mutation.
        identity: String,
        /// Batch resets admit a type or every pending activity.
        target: ActivityControlTarget,
        /// Clear progress on the next attempt.
        reset_heartbeat: bool,
        /// Preserve an existing pause through the reset.
        keep_paused: bool,
        /// Bound on randomized dispatch delay.
        jitter: Option<Duration>,
        /// Restore the options recorded at schedule time.
        restore_original_options: bool,
    },
    /// Workflow-scoped activity-options patch carried by a batch.
    UpdateActivityOptions {
        /// Client identity recorded on each workflow mutation.
        identity: String,
        /// Fully validated patch, without per-run request context.
        patch: BatchActivityOptionsPatch,
    },
}

/// The kinds of event a reset doesn't reapply to its new run
/// (`GetResetReapplyExcludeTypes`,
/// service/history/api/resetworkflow/api.go:233-259 @ v1.32.0).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ResetReapplyExclusions {
    /// Leave signals out.
    pub signal: bool,
    /// Leave updates out.
    pub update: bool,
    /// Leave Nexus operation events out.
    pub nexus: bool,
    /// Every type is excluded, so the reset reads neither the rest of the base
    /// nor any later run. Events flushed when it terminates the current run are
    /// still read
    /// (service/history/ndc/workflow_resetter.go:179-203,730-734,1380-1391
    /// @ v1.32.0).
    pub all: bool,
}

/// One options update that a reset applies to its new run. A client's reset carries it,
/// and so does each reset of a batch, for which it is translated once.
#[derive(Clone, Debug, PartialEq)]
pub struct PostResetUpdate {
    /// What the update mask selects.
    pub options: PostResetOptions,
    /// The override of the request, even if the mask leaves it out. A reset checks and
    /// reactivates its version all the same
    /// (service/history/api/resetworkflow/api.go:79-84, 206-212, 272-301 @ v1.32.0).
    pub requested_override: Option<VersioningOverride>,
    /// Whether that version must be present in the base run's task queue.
    /// The kernel override cannot tell a pin from one asked for with the
    /// deprecated deployment form, which the membership check skips, so the
    /// edge records the answer when it translates the request.
    pub checks_membership: bool,
}

/// Checks held until each batch item runs. The queue and implied version
/// can differ between workflows even when the mask selects only priority
/// (service/worker/batcher/activities.go:780-791 @ v1.32.0).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BatchOptionsFaults {
    /// A fault the frontend raises before it looks up the workflow: a mask
    /// path that is not a path of the options message, or a malformed
    /// priority.
    pub request: Option<String>,
    /// The requested override's own fault, which history raises once it has
    /// found the workflow open.
    pub versioning_override: Option<String>,
    /// The version checked even if the mask leaves the override alone.
    pub membership: Option<tokeira_kernel::WorkerDeploymentVersionRef>,
    /// A missing pin version depends on the individual run, even when
    /// the mask names only priority.
    pub implied_pinned: Option<i32>,
    /// The merge fault follows the run-dependent checks.
    pub merge: Option<String>,
}

impl BatchOptionsFaults {
    /// An empty check set permits a no-op without further validation.
    pub fn is_empty(&self) -> bool {
        self.request.is_none()
            && self.versioning_override.is_none()
            && self.merge.is_none()
            && self.implied_pinned.is_none()
            && self.membership.is_none()
    }
}

impl BatchOperationParams {
    pub fn identity(&self) -> &str {
        match self {
            BatchOperationParams::Terminate { identity, .. }
            | BatchOperationParams::Cancel { identity }
            | BatchOperationParams::Signal { identity, .. }
            | BatchOperationParams::Delete { identity }
            | BatchOperationParams::Reset { identity, .. }
            | BatchOperationParams::UpdateWorkflowExecutionOptions { identity, .. }
            | BatchOperationParams::UnpauseActivity { identity, .. }
            | BatchOperationParams::ResetActivity { identity, .. }
            | BatchOperationParams::UpdateActivityOptions { identity, .. } => identity,
        }
    }
}

/// Validated activity-options mutation shared by every workflow in a batch.
///
/// Request identity and admission time are deliberately absent: the edge adds the
/// request context of each target when it dispatches it, with a request ID that no
/// other batch shares, so two batches can't collide in a workflow's
/// request-deduplication window.
#[derive(Clone, Debug, PartialEq)]
pub struct BatchActivityOptionsPatch {
    /// Pending activities selected by type or all.
    pub target: ActivityControlTarget,
    /// New task queue, if selected by the field mask.
    pub task_queue: FieldChange<TaskQueueName>,
    /// New schedule-to-close timeout, if selected.
    pub schedule_to_close_timeout: FieldChange<Option<Duration>>,
    /// New schedule-to-start timeout, if selected.
    pub schedule_to_start_timeout: FieldChange<Option<Duration>>,
    /// New start-to-close timeout, if selected.
    pub start_to_close_timeout: FieldChange<Option<Duration>>,
    /// New heartbeat timeout, if selected.
    pub heartbeat_timeout: FieldChange<Option<Duration>>,
    /// Retry-policy field-mask patch.
    pub retry_policy: ActivityRetryPolicyPatch,
    /// Raw per-activity Priority field-mask intent.
    pub priority: tokeira_kernel::ActivityPriorityPatch,
    /// Whether every selected activity restores its first-schedule options.
    pub restore_original_options: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BatchResetTarget {
    WorkflowTaskId(i64),
    FirstWorkflowTask,
    LastWorkflowTask,
    /// The first workflow task that a worker of `build_id` completed.
    BuildId {
        build_id: String,
        /// Refuse a task of another run than the target names. A target that names no run
        /// is then always refused, as v1.32.0 compares the two IDs as they are
        /// (`service/worker/batcher/activities.go:1178-1180 @ v1.32.0`).
        current_run_only: bool,
    },
}

/// One target of a batch, as its request or visibility names it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkflowExecutionRef {
    /// The workflow.
    pub workflow_id: String,
    /// The run, or `None` for whichever run is current when the target is reached.
    pub run_id: Option<String>,
}

/// What describe shows of a batch.
#[derive(Clone, Debug, PartialEq)]
pub struct BatchOperationSnapshot {
    pub job_id: JobId,
    pub namespace_id: NamespaceId,
    pub operation_type: BatchOperationType,
    pub state: BatchOperationState,
    pub start_time: OffsetDateTime,
    pub close_time: Option<OffsetDateTime>,
    pub total_operation_count: u64,
    pub complete_operation_count: u64,
    pub failure_operation_count: u64,
    pub identity: String,
    pub reason: String,
    /// The query the batch was started with, echoed by describe.
    pub visibility_query: Option<String>,
    /// The executions the batch was started with, in request order, echoed by
    /// describe. Both execution selectors land here: every target of a
    /// workflow batch is a workflow, so the echo is rebuilt from the refs.
    pub executions: Option<Vec<WorkflowExecutionRef>>,
}

/// What a list shows of a batch.
#[derive(Clone, Debug, PartialEq)]
pub struct BatchOperationInfo {
    pub job_id: JobId,
    /// Reported on every listed batch, as describe reports it.
    pub operation_type: BatchOperationType,
    pub state: BatchOperationState,
    pub start_time: OffsetDateTime,
    pub close_time: Option<OffsetDateTime>,
}
