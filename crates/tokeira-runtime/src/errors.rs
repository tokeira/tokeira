//! Runtime error types.
//!
//! Error types raised by the authoritative runtime when a request cannot be
//! served from local authoritative state. These sit at the runtime boundary: the
//! edge translates them into the appropriate public status codes. They are kept
//! distinct from kernel rejections (which describe *semantic* refusals) — these
//! include *placement* and *resolution* failures (ownership or missing state),
//! and the committed heartbeat-timeout outcome whose public response is an error.

use std::sync::RwLock;

use thiserror::Error;
use tokeira_kernel::limits::RunLimitExceeded;
use tokeira_storage::{LeaseFenceLost, PersistenceCapacityExhausted, StorageClosed};
use tokeira_types::{BundleId, IncarnationId, RunKey, ShardEpoch};

use crate::shard::ShardOwner;

/// History bounds a service status before a caller prefixes the error type.
/// Internal calls must respect the same byte limit as network replies
/// (common/dynamicconfig/constants.go:3561-3564, service/history/fx.go:248-257
/// and common/rpc/interceptor/service_error_interceptor.go:54-63 @ v1.32.0).
pub const MAX_SERVICE_ERROR_MESSAGE_BYTES: usize = 4_000;

/// A heartbeat-only completion committed its timeout and successor. This is an
/// error response after durable success, never a pre-commit rejection
/// (respondworkflowtaskcompleted/api.go:768-774 @ v1.32.0).
#[derive(Clone, Debug, Error)]
#[error("workflow task heartbeat timeout")]
pub struct WorkflowTaskHeartbeatTimedOut;

/// What a start answers, as `UNAVAILABLE`, once it has lost the workflow's current
/// run in every round it may take. It has started nothing.
pub const START_LOST: &str =
    "another call changed the workflow's current run each time this start was tried";

/// The current run moved or its reservation awaits publication. Only an
/// effect-free attempt may retry, preserving an explicit successor ID
/// (service/history/api/consistency_checker.go:255-272 @ v1.32.0).
#[derive(Clone, Debug, Error)]
#[error("unable to locate current workflow execution")]
pub struct CurrentRunChanged;

/// Atomic reset publication lost its captured base/current snapshot. No partial
/// reset was exposed; retrying must load the current execution again.
#[derive(Clone, Debug, Error)]
#[error("reset publication conflicted with another workflow transition; retry the reset")]
pub struct ResetPublicationConflict;

/// Runtime rejected a mutation because the local node is not the active bundle owner.
///
/// Surfaced when a request reaches a node that does not currently hold the
/// bundle's lease. The carried epoch and owner let the edge/caller route to the
/// correct node instead of retrying blindly.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
#[error(
    "not shard owner for bundle {bundle_id:?}: current_epoch={current_epoch:?}, current_owner={current_owner_node_id:?}"
)]
pub struct NotShardOwner {
    /// Bundle whose ownership was asserted.
    pub bundle_id: BundleId,
    /// Epoch the local node observed for the bundle.
    pub current_epoch: ShardEpoch,
    /// Owning node if known; `None` when the local node simply knows it is not
    /// the owner but cannot name who is.
    pub current_owner_node_id: Option<IncarnationId>,
}

impl NotShardOwner {
    /// Construct the error for the local-node case, where the owning node is
    /// unknown (`current_owner_node_id` is `None`) — the local node knows only
    /// that it does not own the bundle at `current_epoch`.
    pub fn local(bundle_id: BundleId, current_epoch: ShardEpoch) -> Self {
        Self {
            bundle_id,
            current_epoch,
            current_owner_node_id: None,
        }
    }
}

/// End a write whose fence was lost (`bundle-lease-fence`): the error becomes
/// [`NotShardOwner`], which no lane retries, carrying the epoch the lease now
/// holds, and the home's acquisition at the fence's epoch is cancelled, as a
/// lost renewal cancels it, so the home admits nothing more. Any other error
/// passes through.
pub(crate) fn lease_loss(error: anyhow::Error, owner: &RwLock<ShardOwner>) -> anyhow::Error {
    let Some(lost) = error.downcast_ref::<LeaseFenceLost>() else {
        return error;
    };
    tracing::warn!(
        home = ?lost.home,
        epoch = ?lost.epoch,
        found = ?lost.found,
        "a write found its execution home's lease lost"
    );
    owner
        .read()
        .expect("shard owner lock poisoned")
        .cancel_lost_acquisition(lost.home, lost.epoch);
    let current_epoch = lost.found.as_ref().map_or(lost.epoch, |(_, epoch)| *epoch);
    NotShardOwner::local(lost.home, current_epoch).into()
}

/// Whether the store may hold what one transaction with this answer wrote. It certainly
/// holds nothing if the fence was lost, the run is over a growth limit, or no connection
/// was to be had: a transaction that ends with one of these is never committed, even if
/// it had written something by then. Any other error can come after the commit, for
/// example because the connection broke before the answer arrived. An `Ok` counts as
/// written.
pub(crate) fn may_be_written<T>(answer: &anyhow::Result<T>) -> bool {
    let Err(error) = answer else {
        return true;
    };
    !(error.is::<LeaseFenceLost>()
        || error.is::<RunLimitExceeded>()
        || error.is::<PersistenceCapacityExhausted>()
        || error.is::<StorageClosed>())
}

/// The exact workflow run selected for deletion no longer exists.
///
/// This is distinct from a generic storage failure so the edge can preserve
/// Temporal's typed NOT_FOUND response even when the run disappears between
/// initial request resolution and runtime admission.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
#[error("workflow run not found for deletion: {run_key:?}")]
pub struct WorkflowDeletionNotFound {
    /// Stable run key that was selected before the race.
    pub run_key: RunKey,
}

/// A worker-presented activity task token failed revalidation against
/// authoritative state: the run or activity is gone, or the token's identity
/// (`schedule_event_id`, `attempt`) no longer matches the live activity.
///
/// This is the typed form of v1.32.0's `ErrActivityTaskNotFound` — the edge
/// maps it to the fixed NotFound message `"invalid activityID or activity
/// already timed out or invoking workflow is completed"`
/// (`service/history/consts/const.go:44-45` +
/// `IsActivityTaskNotFoundForToken`, `service/history/api/activity_util.go:58`
/// @ v1.32.0) regardless of `reason`, which exists for diagnostics only.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
#[error("activity task not found: {reason}")]
pub struct ActivityTaskNotFound {
    /// Which revalidation check failed (diagnostic detail; never on the wire).
    pub reason: &'static str,
    /// Why the task was not found, for a caller that can act on it.
    pub cause: ActivityTaskNotFoundCause,
}

/// Why an activity task was not found.
///
/// A response by ID names no attempt, so one refused because the attempt
/// changed applies to the attempt that is current instead; a response by token
/// is refused either way (`service/history/api/activity_util.go:58-79 @ v1.32.0`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActivityTaskNotFoundCause {
    /// The activity exists, and its current attempt is not the one named.
    AttemptChanged,
    /// Any other reason: the run or activity is gone, or the attempt has not started.
    Other,
}

/// Runtime could not construct an activity task token from authoritative state.
///
/// Each variant marks a distinct point where token resolution failed against the
/// run's current state, so callers can distinguish "never existed" from "not yet
/// started" rather than collapsing both into a generic error.
#[derive(Debug, Error)]
pub enum ActivityTokenResolutionError {
    /// No run exists for the given key.
    #[error("run not found while resolving activity token: {run_key:?}")]
    RunNotFound { run_key: RunKey },

    /// The run is closed. v1.32.0 refuses a by-id call on a closed run before
    /// it looks the activity up, so this holds whether or not the activity
    /// exists or has started; the edge renders it as `ErrWorkflowCompleted`.
    #[error("run is closed while resolving activity token: {run_key:?}")]
    RunClosed { run_key: RunKey },

    /// The run exists but has no activity with this id.
    #[error("activity not found while resolving activity token: {run_key:?}/{activity_id}")]
    ActivityNotFound {
        run_key: RunKey,
        activity_id: String,
    },

    /// The activity exists but has not started, so no token can be minted yet.
    #[error("activity has not started while resolving activity token: {run_key:?}/{activity_id}")]
    ActivityNotStarted {
        run_key: RunKey,
        activity_id: String,
    },

    /// Any other failure while resolving, kept as the error it is. The edge
    /// answers a home that another node holds ([`NotShardOwner`]), an unknown
    /// stored form, a closed store or one that didn't answer as retryable
    /// (`common/persistence/sql/execution.go:229 @ v1.32.0` answers
    /// `UNAVAILABLE`), which it could not tell from this error's text.
    #[error(transparent)]
    Runtime(#[from] anyhow::Error),
}

/// A malformed override or mask after resolving the current pin
/// (service/history/api/updateworkflowoptions/api.go:81-91,154-156 @ v1.32.0).
#[derive(Clone, Debug, Error, PartialEq, Eq)]
#[error("{0}")]
pub struct InvalidWorkflowOptions(pub String);

/// A refusal before the workflow task or any of its commands can commit.
/// Versioning errors precede the disabled gate even on a final page
/// (service/history/api/respondworkflowtaskcompleted/api.go:221-283,833-840 @ v1.32.0).
#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum WorkflowTaskPageError {
    /// The worker supplied a behavior without a versioned deployment.
    #[error(
        "versioning behavior cannot be specified without deployment options being set with versioned mode"
    )]
    MissingDeployment,
    /// The non-sticky task was dispatched to another legacy build.
    #[error("this workflow task was dispatched to Build ID {expected}, not {actual}")]
    WrongBuild {
        /// Legacy build that received the task.
        expected: String,
        /// Build in the completion's worker stamp.
        actual: String,
    },
    /// A legacy versioned run cannot revert to an unversioned worker.
    #[error("Workflow using versioning must continue to use versioning.")]
    VersioningRequired,
    /// The name is the admitted namespace, including when inferred from the token.
    #[error("workflow task completion pagination is disabled for this namespace {0}")]
    Disabled(String),
}

/// A workflow-task completion carried an invalid command: the workflow task
/// was failed with the command's cause (already persisted) and the completion
/// call errors with INVALID_ARGUMENT carrying `message`
/// ("Mutable state was already persisted … although error is returned",
/// respondworkflowtaskcompleted/api.go:776-779 @ v1.32.0).
#[derive(Clone, Debug, Error, PartialEq, Eq)]
#[error("{message}")]
pub struct InvalidWorkflowCommand {
    /// Buffered query answers are deliverable only after the task failure commits.
    pub task_failed: bool,
    /// The v1.32.0 `wtFailedCause.Message()` — e.g. "UnhandledCommand".
    pub message: String,
}

/// Signal admission rejected because the workflow already ATTEMPTED to close
/// (a close command bounced off buffered events with `UnhandledCommand`) and
/// a started workflow task is in flight retrying that close — v1.32.0's
/// `consts.ErrWorkflowClosing`: RESOURCE_EXHAUSTED with cause BUSY_WORKFLOW,
/// scope NAMESPACE, and this exact message
/// (`IsWorkflowCloseAttempted() && HasStartedWorkflowTask()`,
/// signal_workflow_util.go:63-70 + consts/const.go:62-67 @ v1.32.0).
#[derive(Clone, Debug, Error, PartialEq, Eq)]
#[error("workflow operation can not be applied because workflow is closing")]
pub struct WorkflowClosing;

/// A submit refused because its run already holds its share of its lane's
/// pending commands: the run produces work faster than its own commits retire
/// it. v1.32.0 answers the same condition, a caller that cannot get a busy
/// execution's lock in time, with `ErrResourceExhaustedBusyWorkflow`:
/// RESOURCE_EXHAUSTED with cause BUSY_WORKFLOW, scope NAMESPACE, and this exact
/// message (`service/history/consts/const.go @ v1.32.0`).
///
/// Nothing about the run changed, so the caller may retry after a backoff.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
#[error("Workflow is busy.")]
pub struct WorkflowBusy;

/// A submit refused because its lane holds its whole budget of pending
/// commands across its runs. The shape is v1.32.0's `ErrCacheFull` for a host
/// cache full of locked executions: RESOURCE_EXHAUSTED with cause
/// SYSTEM_OVERLOADED and scope SYSTEM (`common/cache/lru.go @ v1.32.0`). The
/// message is Tokeira's own, saying what to do next.
///
/// Nothing about the run changed, so the caller may retry after a backoff.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
#[error("The server is at capacity for this workflow; retry after a backoff.")]
pub struct LaneOverloaded;

impl From<crate::lane::LaneRefusal> for anyhow::Error {
    fn from(refusal: crate::lane::LaneRefusal) -> Self {
        match refusal {
            crate::lane::LaneRefusal::RunShareFull => WorkflowBusy.into(),
            crate::lane::LaneRefusal::LaneBudgetFull => LaneOverloaded.into(),
        }
    }
}

/// Query or update admission rejected because the workflow cannot take it right
/// now — v1.32.0's `serviceerror.WorkflowNotReady` (gRPC FAILED_PRECONDITION
/// with a `WorkflowNotReadyFailure` detail). The message is one of the three
/// pre-dispatch guard messages from `queryworkflow/api.go:116-143 @ v1.32.0`,
/// asserted verbatim by the corpus, or [`UPDATE_WORKFLOW_TASK_FAILING`] or
/// [`UPDATE_WORKFLOW_TASK_FAILED`].
#[derive(Clone, Debug, Error, PartialEq, Eq)]
#[error("{message}")]
pub struct WorkflowNotReady {
    pub message: &'static str,
}

/// The message of the [`WorkflowNotReady`] an update request gets when its
/// running workflow's task keeps failing (`updateworkflow/api.go:132-143 @
/// v1.32.0`).
pub const UPDATE_WORKFLOW_TASK_FAILING: &str =
    "Unable to perform workflow execution update due to Workflow Task in failed state.";

/// The message of the [`WorkflowNotReady`] that ends the wait for an update when the
/// server fails the workflow task that has brought it to the worker
/// (`workflowTaskFailErr`, `update/errors_failures.go:14 @ v1.32.0`).
pub const UPDATE_WORKFLOW_TASK_FAILED: &str =
    "Unable to perform workflow execution update due to unexpected workflow task failure.";

/// An update request carries completion callbacks and no request id: v1.32.0's
/// `InvalidArgument` with this exact message, from the last of a new update's
/// request checks (`update/validation.go:47-69 @ v1.32.0`) or from attaching to
/// a known one (`update/update.go:384-395 @ v1.32.0`).
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
#[error("{}", tokeira_kernel::UPDATE_CALLBACKS_WITHOUT_REQUEST_ID)]
pub struct UpdateCallbacksWithoutRequestId;

/// An update request reached a paused workflow — v1.32.0's
/// `serviceerror.FailedPrecondition` with this exact message
/// (`updateworkflow/api.go:128-130 @ v1.32.0`).
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
#[error("Workflow is paused. Cannot update the workflow.")]
pub struct UpdatePaused;

/// A closed pinned workflow targets a drained Worker Deployment Version whose
/// workflow task queue has no pollers capable of answering a query.
///
/// v1.32.0 rejects this before dispatch with FAILED_PRECONDITION instead of
/// leaving the query to time out (`ErrBlackholedQuery` and
/// `checkQueryBlackholed`, `service/matching/{physical_task_queue_manager,
/// task_queue_partition_manager}.go @ v1.32.0`).
#[derive(Clone, Debug, Error, PartialEq, Eq)]
#[error(
    "You are trying to query a closed Workflow that is PINNED to Worker Deployment Version {version}, but {version} is drained and has no pollers to answer the query. Immediately: You can re-deploy Workers in this Deployment Version to take those queries, or you can workflow update-options to change your workflow to AUTO_UPGRADE. For the future: In your infrastructure, consider waiting longer after the last queried timestamp as reported in Describe Deployment before you sunset Workers. Or mark this workflow as AUTO_UPGRADE."
)]
pub struct BlackholedQuery {
    /// Build identifier rendered by v1.32.0's current deployment-data format.
    pub version: String,
}

/// Matching saw no worker on the selected queue before the final second
/// (service/matching/matcher.go:50, service/matching/pri_matcher.go:452-479 @ v1.32.0).
#[derive(Clone, Debug, Error, PartialEq, Eq)]
#[error("no poller seen for task queue recently, worker may be down")]
pub struct NoRecentQueryPoller;

/// A query waited out its deadline without any worker answering — the
/// frontend rewrites context-deadline errors to
/// `DeadlineExceeded("query timed out before a worker could process it")`
/// (`workflow_handler.go:3286-3288 @ v1.32.0`).
#[derive(Clone, Debug, Error, PartialEq, Eq)]
#[error("query timed out before a worker could process it")]
pub struct QueryTimedOut;

/// A query could not be buffered because the run's consistent-query buffer is
/// at capacity — v1.32.0's `consts.ErrConsistentQueryBufferExceeded`:
/// RESOURCE_EXHAUSTED with cause BUSY_WORKFLOW, scope NAMESPACE, and this
/// exact message (queryworkflow/api.go:191-194 + consts/const.go:72-77
/// @ v1.32.0; buffer capacity `history.MaxBufferedQueryCount` default 1,
/// constants.go:2748-2751). The corpus asserts type and message
/// (`TestSpeculativeWorkflowTask_QueryFailureClearsWFContext`).
#[derive(Clone, Debug, Error, PartialEq, Eq)]
#[error(
    "consistent query buffer is full, this may be caused by too many queries and workflow not \
     able to process query fast enough"
)]
pub struct ConsistentQueryBufferExceeded;

/// A pre-accepted (admitted/sent) update was aborted because its run closed
/// with no successor — v1.32.0's `update.AbortedByWorkflowClosingErr`, a
/// gRPC NotFound with this exact message (errors_failures.go:10-35 +
/// abort_reason.go:25-121 @ v1.32.0).
#[derive(Clone, Debug, Error, PartialEq, Eq)]
#[error("workflow update was aborted by closing workflow")]
pub struct UpdateAbortedByClosingWorkflow;

/// The run's shard left this node while the caller of an update that wasn't yet
/// accepted waited. It answers UNAVAILABLE with this exact message, so the
/// caller asks again and the next owner decides the update: v1.32.0's
/// `update.AbortedByServerErr`
/// (service/history/workflow/update/errors_failures.go:12,
/// service/history/workflow/update/update.go:238-240 @ v1.32.0).
#[derive(Clone, Debug, Error, PartialEq, Eq)]
#[error("workflow update was aborted")]
pub struct UpdateAbortedByServer;

/// An admitted query lost its run to deletion. Keep
/// the resolved ID even if the request left it blank and a successor exists
/// (common/persistence/execution_manager.go:474-481 @ v1.32.0).
#[derive(Clone, Debug, Error)]
#[error("queried workflow run no longer exists")]
pub struct QueriedRunNotFound(pub tokeira_types::RunId);

/// Losing a waiter on shard loss or shutdown asks the caller to
/// retry with v1.32.0's `consts.ErrBufferedQueryCleared`
/// (service/history/consts/const.go:89,
/// service/history/workflow/query_registry.go:154-165 @ v1.32.0).
#[derive(Clone, Debug, Error, PartialEq, Eq)]
#[error("buffered query cleared, please retry")]
pub struct BufferedQueryCleared;

/// A second closing abort exhausted the one server-side update-with-start retry.
/// The wire code is ABORTED with the original closing-abort message
/// (`service/history/api/multioperation/api.go:154-158 @ v1.32.0`).
#[derive(Clone, Debug, Error, PartialEq, Eq)]
#[error("workflow update was aborted by closing workflow")]
pub struct UpdateWithStartRetryExhausted;

/// A worker completion referenced an update the server does not know and the
/// message carried no resurrect payload. The workflow task was already failed
/// with cause `BadUpdateWorkflowExecutionMessage`; the completion call
/// surfaces NotFound with the exact message "update {id} wasn't found on the
/// server. This is most likely a transient error which will be resolved
/// automatically by retries" (`handleMessage`,
/// workflow_task_completed_handler.go:422 @ v1.32.0; spec speculative-wft
/// Req 6.2 / K5). Distinct from [`InvalidWorkflowCommand`], whose bad-message
/// siblings map to INVALID_ARGUMENT.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
#[error("{message}")]
pub struct UpdateMessageNotFound {
    /// A repeated transient failure can be dropped without committing the task.
    pub task_failed: bool,
    /// The v1.32.0 causeErr rendering, returned verbatim on the wire.
    pub message: String,
}

/// Runtime could not resolve a requested workflow update.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum UpdateLifecycleError {
    /// No update lifecycle state exists for the requested run and update id.
    #[error("update not found while resolving lifecycle: {run_key:?}/{update_id}")]
    UpdateNotFound { run_key: RunKey, update_id: String },
}
