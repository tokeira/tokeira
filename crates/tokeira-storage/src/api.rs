//! Durable persistence contract (`RunRepository`) for the runtime and kernel.
//!
//! The interfaces here are intentionally semantic — callers talk in terms of
//! runs, history, timers, backlog, and leases rather than tables or SQL. This
//! keeps the rest of the workspace honest while allowing different backends to
//! materialise the same guarantees in very different physical layouts.
//!
//! Writes use an optimistic concurrency model: `commit_transition` checks the
//! caller's `TransitionSeq` against the durable value and returns `Conflict` on
//! mismatch, so the runtime can reload and retry without distributed locks.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;
use time::OffsetDateTime;
use tokeira_clock::look_times::LOOK_AHEAD;
use tokeira_kernel::{
    ActivityOp, CurrentRunSeen, DispatchOp, HistoryEvent, LoadedRun, RequestIdInfo, RetiredField,
    TimerOp, Transition, WorkflowState,
    state::{
        NexusOperationCancellationState, Priority, VersioningBehavior, VersioningOverride,
        WorkerDeploymentVersionRef,
    },
};
use tokeira_types::{
    ArchetypeId, BuildId as RuntimeBuildId, DeploymentId, EventPrincipal, ExecutionRef,
    ExecutionStatus, GenerationCounter, IncarnationId, Memo, NamespaceId, Payload, Payloads,
    QueueKey, RequestId, RunId, RunKey, SearchAttrValue, SearchAttributes, ShardEpoch, ShardId,
    TaskKind, TaskQueueName, TransitionSeq, VisibilityLifecycleState, WorkerIdentity,
    WorkerTaskOrigin, WorkflowId, WorkflowRuleRecord, WorkflowType, data_version::DataVersion,
};
use uuid::Uuid;

use crate::{
    ClaimHolder, FailedTake, NodeSighting, SightingWrite, StoreWakes, UpgradeRows,
    recovery_index::{RecoveryCursor, RecoveryPage},
    workflow_dispatch::{WorkflowDiscoveryRange, WorkflowDispatchPage, WorkflowDispatchPosition},
};
#[cfg(any(feature = "dsql", feature = "test-support"))]
use crate::{
    codec::{RunDecodeError, skip_unreadable_run},
    recovery_index::row_state,
};

const WORKER_TASK_PROVENANCE_DIGEST_DOMAIN: &[u8] = b"tokeira-worker-task-provenance-v1\0";

/// Compute the durable provenance key for exact public task-token bytes.
///
/// The digest is an index key, not a signature. Authorization comes from the
/// server-side provenance row, which a caller cannot create by changing token
/// bytes.
#[must_use]
pub fn worker_task_token_digest(token: &[u8]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(WORKER_TASK_PROVENANCE_DIGEST_DOMAIN);
    hasher.update(token);
    hasher.finalize().into()
}

/// Server-authored authorization evidence for one public Worker task token.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerTaskProvenance {
    /// Domain-separated digest of the exact public token bytes.
    pub token_digest: [u8; 32],
    /// Exact final task origin observed after routing and task start.
    pub origin: WorkerTaskOrigin,
    /// Existing task deadline after which this row grants no authority.
    pub expires_at: OffsetDateTime,
    /// Edge insertion time retained only for diagnostics.
    pub created_at: OffsetDateTime,
}

/// Result of idempotently inserting one provenance record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProvenancePut {
    /// No row previously existed for the digest.
    Inserted,
    /// An exact equal row already existed.
    AlreadyPresent,
}

/// Durable provenance repository failure.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum WorkerTaskProvenanceError {
    /// Storage could not be reached or complete the operation.
    #[error("Worker task provenance storage unavailable: {message}")]
    Unavailable {
        /// Backend diagnostic without token or credential material.
        message: String,
    },
    /// The same cryptographic digest identified different record contents.
    #[error("Worker task provenance digest conflict")]
    DigestConflict,
    /// Durable row contents could not be decoded safely.
    #[error("Worker task provenance row is corrupt: {message}")]
    Corrupt {
        /// Bounded row-shape diagnostic without stored values.
        message: String,
    },
}

/// Durable authorization-evidence repository for scoped Worker task tokens.
///
/// This store never starts or completes work. Runtime fencing and task
/// correlation remain mandatory after any successful lookup.
#[async_trait]
pub trait WorkerTaskProvenanceStore: Send + Sync {
    /// Insert one record, accepting an exact duplicate idempotently.
    async fn put(
        &self,
        record: WorkerTaskProvenance,
    ) -> Result<ProvenancePut, WorkerTaskProvenanceError>;

    /// Load one non-expired record by exact token digest.
    async fn get(
        &self,
        token_digest: [u8; 32],
    ) -> Result<Option<WorkerTaskProvenance>, WorkerTaskProvenanceError>;

    /// Idempotently delete one record.
    async fn delete(&self, token_digest: [u8; 32]) -> Result<(), WorkerTaskProvenanceError>;

    /// Delete at most `limit` records expired at or before `now`.
    async fn delete_expired(
        &self,
        now: OffsetDateTime,
        limit: usize,
    ) -> Result<usize, WorkerTaskProvenanceError>;
}

/// Write result from persisting one authoritative
/// run transition.
///
/// See [`RunRepository::commit_transition`] for the
/// commit protocol and OCC fencing semantics.
#[derive(Clone, Debug, PartialEq)]
pub enum CommitResult {
    /// Transition was durably applied; contains the
    /// new authoritative workflow state.
    Applied { new_state: WorkflowState },
    /// OCC fence check failed — the durable
    /// `transition_seq` has moved past the expected
    /// value. The runtime should reload and retry.
    Conflict { reason: String },
    /// A start was refused for the workflow's current run: one that is open, or
    /// a closed one that the start's caller didn't see
    /// ([`tokeira_kernel::CurrentRunSeen`]). Unlike
    /// [`Conflict`](Self::Conflict) — a transient OCC/CAS collision the runtime
    /// retries — the same start would be refused again: the runtime applies the
    /// request's ID and its conflict or reuse policy to that run. This is an
    /// internal commit outcome; it MUST NOT reach a client.
    CurrentExecutionConflict {
        /// Run that currently owns the `(namespace, workflow_id)` pointer.
        existing_run_key: RunKey,
        /// Whether that run was open in the refusing transaction.
        existing_open: bool,
        /// The incumbent's request-id → authoring-event map, for the
        /// already-started error detail (`WorkflowExecutionInfo.request_ids @
        /// v1.32.0`). The DSQL store leaves it empty; read the run instead.
        request_ids: Vec<(String, RequestIdInfo)>,
    },
    /// The run already holds a record of one of the commit's request IDs, and
    /// nothing was written. The record doesn't say which kind of request used
    /// the ID.
    Duplicate,
}

/// Outcome of committing a close and its successor in one transaction.
/// Every outcome except `Applied` leaves both runs and the current pointer unchanged.
#[derive(Clone, Debug, PartialEq)]
pub enum PairCommitResult {
    /// Both write sets committed; these are the authoritative folded states.
    Applied {
        /// The closed predecessor.
        closing_state: WorkflowState,
        /// The newly started successor.
        successor_state: WorkflowState,
    },
    /// A sequence, successor-absence, pointer, or serialization check failed.
    Conflict { reason: String },
    /// A request was already committed for its run.
    Duplicate,
    /// DSQL refused the transaction with a recognized size/row-count message
    /// and SQLSTATE 54000, writing nothing. Other 54000 errors are not size refusals.
    /// This is the only outcome that permits a separate close/start fallback.
    SizeRefused,
}

/// Reject malformed pairs before a backend acquires its transaction.
pub(crate) fn validate_transition_pair(
    run_key: RunKey,
    closing: &Transition,
    successor_run_key: RunKey,
    successor: &Transition,
) -> Result<()> {
    let old = &closing.next_state;
    let new = &successor.next_state;
    if run_key != old.run_key
        || successor_run_key != new.run_key
        || run_key == successor_run_key
        || old.run_id == new.run_id
        || old.namespace_id != new.namespace_id
        || old.workflow_id != new.workflow_id
        || old.status.is_open()
        || !new.status.is_open()
        || closing.expected_seq == TransitionSeq::ZERO
        || successor.expected_seq != TransitionSeq::ZERO
    {
        return Err(anyhow!("invalid closing-run/successor transition pair"));
    }
    Ok(())
}

/// Inputs to one authoritative workflow-run deletion.
///
/// Deletion is operational cleanup rather than a kernel transition, but it is
/// fenced by the same per-run sequence used for normal commits. `deleted_at` is
/// supplied by the runtime so projection output remains deterministic in tests
/// and storage never invents request time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeleteRunRequest {
    /// Durable transition sequence observed immediately before deletion.
    pub expected_seq: TransitionSeq,
    /// Admission time recorded on the deletion visibility tombstone.
    pub deleted_at: OffsetDateTime,
}

/// Result of attempting an authoritative workflow-run deletion.
#[derive(Clone, Debug, PartialEq)]
pub enum DeleteRunResult {
    /// The run was purged and the returned tombstone was durably appended to
    /// the projection log in the same semantic write.
    Deleted {
        /// Versioned deletion image for synchronous and background projection.
        tombstone: ProjectionRecord,
    },
    /// The target run did not exist when the fenced deletion was admitted.
    NotFound,
    /// The sequence fence no longer matched durable state.
    Conflict {
        /// Diagnostic reason; callers reload the same run and retry.
        reason: String,
    },
}

/// The lease that admitted a write of a run's authoritative state: the run's
/// execution home, the node that owned it, and the epoch of that ownership
/// (`bundle-lease-fence`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExecutionHomeFence {
    /// The execution home whose lease admitted the write.
    pub home: ShardId,
    /// The owner the lease named when it admitted the write.
    pub owner: String,
    /// The lease's epoch when it admitted the write.
    pub epoch: ShardEpoch,
}

/// How a write of a run's authoritative state is fenced (`bundle-lease-fence`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WriteFence {
    /// No lease read, for a node that assigns itself every execution home.
    Unfenced,
    /// Commit only while the home's lease still names this owner at this
    /// epoch, read in the write's own transaction.
    Lease(ExecutionHomeFence),
}

impl WriteFence {
    /// The fence's epoch, or zero when unfenced, for diagnostics.
    pub fn epoch(&self) -> ShardEpoch {
        match self {
            Self::Unfenced => ShardEpoch::ZERO,
            Self::Lease(fence) => fence.epoch,
        }
    }

    /// Fail unless a lease fence is for `home`, the execution home of the run
    /// it fences.
    pub fn ensure_home(&self, home: ShardId) -> Result<()> {
        match self {
            Self::Lease(fence) if fence.home != home => Err(anyhow!(
                "a fence for execution home {:?} can't fence a write at {home:?}",
                fence.home
            )),
            _ => Ok(()),
        }
    }
}

/// A fenced write found that the execution home's lease no longer names its
/// owner at its epoch. The write changed nothing, and no caller retries it: the
/// node has lost the home (`bundle-lease-fence`).
#[derive(Clone, Debug, Error, PartialEq, Eq)]
#[error("lost the lease of execution home {home:?} at epoch {epoch:?}; the lease holds {found:?}")]
pub struct LeaseFenceLost {
    /// The execution home the write was fenced by.
    pub home: ShardId,
    /// The epoch the write was admitted under.
    pub epoch: ShardEpoch,
    /// The stored owner and epoch, or `None` for a missing row. A marked
    /// release names [`crate::lease::RELEASED_OWNER`].
    pub found: Option<(String, ShardEpoch)>,
}

/// Every database connection this node holds was in use when the operation
/// asked for one, so the operation did not run and changed nothing. The caller
/// may retry after a backoff.
///
/// Temporal v1.32.0 answers spent persistence capacity with RESOURCE_EXHAUSTED,
/// cause PERSISTENCE_LIMIT, scope SYSTEM
/// (`common/persistence/persistence_rate_limited_clients.go @ v1.32.0`), and its
/// frontend passes that status through to the client; the edge maps this error
/// to the same status.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
#[error("no database connection is free for this operation; retry after a backoff")]
pub struct PersistenceCapacityExhausted;

/// A write gave up because the store refused each of its tries. Another write to
/// the same data came first, or the schema changed under it, as while a new
/// release adds a table. It changed nothing, so its caller may send it again.
///
/// Temporal answers a write whose condition fails with UNAVAILABLE, which an SDK
/// sends again (`service/history/handler.go:2291-2294` and
/// `service/history/chasm_engine.go:1314-1325 @ v1.32.0`). The edge maps this
/// error to the same status.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
#[error("{write} OCC retry exhausted")]
pub struct ConflictsExhausted {
    /// The write that gave up, as the log names it.
    pub write: &'static str,
}

impl ConflictsExhausted {
    /// Whether `error` says that a write lost every try, also below the context
    /// that outer layers add.
    ///
    /// DSQL's own refusal counts too (SQLSTATE 40001). A write that the store
    /// repeats passes it on after the last try, and so does a single statement
    /// that nobody repeats. In both cases the transaction was aborted.
    #[must_use]
    pub fn in_chain(error: &anyhow::Error) -> bool {
        error
            .chain()
            .any(|cause| cause.is::<Self>() || is_dsql_conflict(cause))
    }
}

#[cfg(feature = "dsql")]
fn is_dsql_conflict(cause: &(dyn std::error::Error + 'static)) -> bool {
    cause
        .downcast_ref()
        .is_some_and(crate::dsql::DsqlRunRepository::is_serialization_failure)
}

#[cfg(not(feature = "dsql"))]
fn is_dsql_conflict(_cause: &(dyn std::error::Error + 'static)) -> bool {
    false
}

/// This node lets nothing more reach its store: it is stopping, or it no longer
/// holds the claim to the store. The operation did not run and changed nothing,
/// and another node, or the next process, can serve it.
///
/// The edge answers it with UNAVAILABLE, on which a client tries again. An
/// untyped error would end as INTERNAL, which tells the caller of a call that
/// arrived during a stop that something is broken.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
#[error("this node has closed its connection to the store; try again")]
pub struct StorageClosed;

/// What a run's bulk-write record says is happening to the run's rows.
///
/// A record names a run whose rows are written or removed across several
/// transactions (`bounded-bulk-writes`). A run has mutable state or a record,
/// never both, so no lookup finds a run while it has a record.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum BulkWritePhase {
    /// A reset's successor is being written. Every transaction of the
    /// materialization checks that the record still says this, and its final
    /// transaction removes the record as it makes the successor visible.
    Materializing,
    /// The run's remaining rows are being removed, after a deletion's first
    /// transaction or an abandoned materialization. The transaction that
    /// removes the run's last history rows removes the record.
    Purging,
}

impl BulkWritePhase {
    /// The `run_bulk_write.phase` value DSQL stores.
    #[must_use]
    pub const fn to_db_smallint(self) -> i16 {
        match self {
            Self::Materializing => 1,
            Self::Purging => 2,
        }
    }

    /// Decode a stored phase. DSQL has no `CHECK` constraint, so the
    /// application rejects any other value.
    pub fn from_db_smallint(value: i16) -> Result<Self> {
        match value {
            1 => Ok(Self::Materializing),
            2 => Ok(Self::Purging),
            other => Err(anyhow!("unknown run_bulk_write phase {other}")),
        }
    }
}

/// One run's bulk-write record.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunBulkWrite {
    /// The run whose rows are being written or removed.
    pub run_key: RunKey,
    /// The run's execution home, whose owner runs the write and finds the
    /// record again after a takeover.
    pub shard_id: ShardId,
    /// What is happening to the run's rows.
    pub phase: BulkWritePhase,
}

/// A backlog spill that stopped at a transaction that failed.
///
/// A spill writes its entries in order, in transactions within the budgets of
/// [`crate::write_budget`]. The entries of the transactions before the failed
/// one are stored and the rest aren't, so the caller keeps only the rest
/// (`runtime-durable-backlog` criterion 3.7).
#[derive(Debug, Error)]
#[error("stored {persisted} backlog entries, then a transaction failed")]
pub struct BacklogPersistError {
    /// How many of the entries, counted from the first, are stored.
    pub persisted: usize,
    /// Why the next transaction failed.
    #[source]
    pub source: anyhow::Error,
}

/// Why the kernel rejected a due timer, which decides whether its row may go.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StaleTimer {
    /// The run has closed, so the timer can never fire.
    RunClosed,
    /// The run doesn't exist. Its row is kept while the run is being
    /// materialized, or once it exists, since a reset's successor holds timer
    /// rows before its final transaction makes it visible (`bounded-bulk-writes`).
    RunMissing,
}

/// Encoded byte length for Worker Deployment conflict tokens.
pub const CONFLICT_TOKEN_BYTES: usize = 8;

/// Namespace-scoped Worker Deployment name.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct DeploymentName(pub String);

/// Worker Deployment Version build identifier.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct BuildId(pub String);

/// Storage key for a Worker Deployment registry record.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct DeploymentKey {
    /// Namespace that owns the deployment.
    pub namespace_id: NamespaceId,
    /// Deployment name unique within the namespace.
    pub deployment_name: DeploymentName,
}

/// Proto-shaped reference to one Worker Deployment Version.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct WorkerDeploymentVersionKey {
    /// Deployment that owns the version.
    pub deployment_name: DeploymentName,
    /// Build identifier unique within the deployment.
    pub build_id: BuildId,
}

/// Opaque optimistic-concurrency token for Worker Deployment records.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ConflictToken(pub [u8; CONFLICT_TOKEN_BYTES]);

impl ConflictToken {
    /// Encode a monotonic generation as an opaque token.
    pub fn from_generation(generation: u64) -> Self {
        Self(generation.to_be_bytes())
    }

    /// Decode the monotonic generation carried by this token.
    pub fn generation(self) -> u64 {
        u64::from_be_bytes(self.0)
    }
}

/// CAS write result for Worker Deployment registry records.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeploymentCasResult {
    /// The write was applied and a fresh token was assigned.
    Applied { token: ConflictToken },
    /// The expected token did not match the stored token.
    Conflict,
    /// The existing-record operation targeted a missing record.
    NotFound,
    /// The create operation targeted an existing record.
    AlreadyExists,
}

/// Task category whose live queue policy is stored independently.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum StoredTaskQueueConfigKind {
    /// Workflow task queue.
    Workflow,
    /// Activity task queue.
    Activity,
    /// Nexus worker task queue.
    Nexus,
}

/// Durable identity of one task-queue policy record.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct StoredTaskQueueConfigKey {
    /// Namespace containing the task queue.
    pub namespace_id: NamespaceId,
    /// Logical task-queue name.
    pub task_queue: TaskQueueName,
    /// Independently configured task category.
    pub kind: StoredTaskQueueConfigKind,
}

/// Audit metadata retained with a rate-limit update or explicit unset.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredTaskQueueConfigMetadata {
    /// Caller-supplied reason.
    pub reason: String,
    /// Identity that issued the update.
    pub update_identity: String,
    /// Time the update was accepted.
    pub update_time: OffsetDateTime,
}

/// Complete durable policy for one task queue.
///
/// This control-plane record is not workflow state and never enters history.
/// Its revision fences concurrent public API updates while the runtime cache
/// remains disposable and reconstructible.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StoredTaskQueueConfig {
    /// Namespace containing the task queue.
    pub namespace_id: NamespaceId,
    /// Logical task-queue name.
    pub task_queue: TaskQueueName,
    /// Independently configured task category.
    pub kind: StoredTaskQueueConfigKind,
    /// Monotonic repository-assigned revision, starting at one.
    pub revision: u64,
    /// Optional total dispatch rate in tasks per second.
    pub queue_rate_limit: Option<f32>,
    /// Metadata for the latest total-rate update or explicit unset.
    pub queue_rate_limit_metadata: Option<StoredTaskQueueConfigMetadata>,
    /// Optional default rate for each fairness key.
    pub fairness_key_rate_limit_default: Option<f32>,
    /// Metadata for the latest per-key-rate update or explicit unset.
    pub fairness_key_rate_limit_metadata: Option<StoredTaskQueueConfigMetadata>,
    /// Complete fairness-key weight override map.
    pub fairness_weight_overrides: BTreeMap<String, f32>,
}

impl StoredTaskQueueConfig {
    /// Return the durable identity of this record.
    #[must_use]
    pub fn key(&self) -> StoredTaskQueueConfigKey {
        StoredTaskQueueConfigKey {
            namespace_id: self.namespace_id,
            task_queue: self.task_queue.clone(),
            kind: self.kind,
        }
    }
}

/// Result of conditionally writing a task-queue policy record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TaskQueueConfigCasResult {
    /// The write applied at the returned repository-assigned revision.
    Applied {
        /// Fresh durable revision.
        revision: u64,
    },
    /// The expected revision did not match durable state.
    Conflict,
}

/// Durable repository for public task-queue policy.
#[async_trait]
pub trait TaskQueueConfigRepository: Send + Sync {
    /// Load one policy record by its complete identity.
    async fn load_task_queue_config(
        &self,
        key: &StoredTaskQueueConfigKey,
    ) -> Result<Option<StoredTaskQueueConfig>>;

    /// Conditionally create or replace one complete record.
    ///
    /// `None` is the create fence and requires no current record. `Some(n)`
    /// requires revision `n`. The repository assigns `1` or `n + 1` and ignores
    /// the candidate's incoming revision so stale caller metadata cannot choose
    /// a durable fence.
    async fn compare_and_swap_task_queue_config(
        &self,
        record: StoredTaskQueueConfig,
        expected_revision: Option<u64>,
    ) -> Result<TaskQueueConfigCasResult>;

    /// List every record in deterministic key order for startup hydration.
    async fn list_all_task_queue_configs(&self) -> Result<Vec<StoredTaskQueueConfig>>;
}

/// Atomic result of creating a namespace Workflow Rule.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WorkflowRuleCreateResult {
    /// The rule was stored, possibly after capacity-driven expiration eviction.
    Created,
    /// The namespace already contains the requested rule id.
    AlreadyExists,
    /// No capacity was available after applying v1.32.0's eviction rule.
    LimitExceeded,
}

/// Atomic result of deleting a namespace Workflow Rule.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkflowRuleDeleteResult {
    /// The named rule was removed.
    Deleted,
    /// The namespace did not contain the named rule.
    NotFound,
}

/// Stored form of `RoutingConfigUpdateState`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum RoutingConfigUpdateState {
    /// No routing propagation state has been assigned yet.
    #[default]
    Unspecified,
    /// Routing propagation is still in progress.
    InProgress,
    /// Routing propagation has completed.
    Completed,
}

/// Stored form of `WorkerDeploymentVersionStatus`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum WorkerDeploymentVersionStatus {
    /// No version status has been assigned yet.
    #[default]
    Unspecified,
    /// Version exists but is not current, ramping, or draining.
    Inactive,
    /// Version is the deployment current version.
    Current,
    /// Version is the deployment ramping version.
    Ramping,
    /// Version is draining open pinned workflows.
    Draining,
    /// Version has drained open pinned workflows.
    Drained,
    /// Version was explicitly created before pollers appeared.
    Created,
}

/// Stored form of `VersionDrainageStatus`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum VersionDrainageStatus {
    /// No drainage status has been assigned yet.
    #[default]
    Unspecified,
    /// Version still has open pinned workflows.
    Draining,
    /// Version no longer has open pinned workflows.
    Drained,
}

/// Stored form of `TaskQueueType`. The variant order is frozen in queue routing keys.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum DeploymentTaskQueueType {
    /// No task queue type has been assigned yet.
    #[default]
    Unspecified,
    /// Workflow task queue.
    Workflow,
    /// Activity task queue.
    Activity,
    /// Nexus task queue.
    Nexus,
}

/// Task queue ever polled by a Worker Deployment Version. Its positional
/// layout and ordering are frozen because routing indexes the sorted membership.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct VersionTaskQueue {
    /// Task queue name.
    pub name: String,
    /// Task queue type.
    pub task_queue_type: DeploymentTaskQueueType,
}

/// Stored form of `ComputeProvider`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ComputeProvider {
    /// Implementation-specific provider type.
    pub provider_type: String,
    /// Opaque provider-specific configuration.
    pub details: Option<Payload>,
    /// Optional Nexus endpoint for remote providers.
    pub nexus_endpoint: String,
}

/// Stored form of `ComputeScaler`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ComputeScaler {
    /// Implementation-specific scaler type.
    pub scaler_type: String,
    /// Opaque scaler-specific configuration.
    pub details: Option<Payload>,
}

/// Stored form of `ComputeConfigScalingGroup`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ComputeConfigScalingGroup {
    /// Task queue types served by this scaling group.
    pub task_queue_types: Vec<DeploymentTaskQueueType>,
    /// Worker lifecycle provider instructions.
    pub provider: Option<ComputeProvider>,
    /// Worker lifecycle scaling instructions.
    pub scaler: Option<ComputeScaler>,
}

/// Stored form of `ComputeConfig`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ComputeConfig {
    /// Scaling groups keyed by caller-supplied group id.
    pub scaling_groups: BTreeMap<String, ComputeConfigScalingGroup>,
}

/// Stored form of `VersionMetadata`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionMetadata {
    /// User-defined opaque metadata values.
    pub entries: BTreeMap<String, Payload>,
}

/// Stored form of `RoutingConfig`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StoredRoutingConfig {
    /// Current version for auto-upgrade traffic; absent means unversioned.
    pub current_version: Option<WorkerDeploymentVersionKey>,
    /// Ramping version; absent means unversioned workers.
    pub ramping_version: Option<WorkerDeploymentVersionKey>,
    /// Percentage of eligible traffic shifted to the ramping version.
    pub ramping_version_percentage: f32,
    /// Whether the ramp targets unversioned workers (nil ramping version) at a
    /// non-zero percentage. Distinguishes "ramping to unversioned" from "no ramp":
    /// both leave `ramping_version` nil, but v1.32.0 renders the deprecated
    /// `ramping_version` string as `__unversioned__` only for the former
    /// (`ExternalWorkerDeploymentVersionToStringV31` of nil, gated on a real ramp).
    #[serde(default)]
    pub ramping_to_unversioned: bool,
    /// Last current-version change time.
    pub current_version_changed_time: Option<OffsetDateTime>,
    /// Last ramping-version change time.
    pub ramping_version_changed_time: Option<OffsetDateTime>,
    /// Last ramping percentage change time.
    pub ramping_version_percentage_changed_time: Option<OffsetDateTime>,
    /// Monotonic routing revision.
    pub revision_number: i64,
    /// Revision at which `current_version` last changed.
    ///
    /// Dispatch compares this target-specific revision with inherited
    /// AutoUpgrade source state so a later ramp update cannot make an older
    /// Current target appear newer (`chooseTargetQueueByFlag`,
    /// `task_queue_partition_manager.go:2355-2372 @ v1.32.0`).
    #[serde(default)]
    pub current_version_revision_number: i64,
    /// Revision at which the ramping Version or percentage last changed.
    ///
    /// Kept separately from the aggregate revision for the same no-bounce
    /// comparison as `current_version_revision_number`.
    #[serde(default)]
    pub ramping_version_revision_number: i64,
}

impl Default for StoredRoutingConfig {
    fn default() -> Self {
        Self {
            current_version: None,
            ramping_version: None,
            ramping_version_percentage: 0.0,
            ramping_to_unversioned: false,
            current_version_changed_time: None,
            ramping_version_changed_time: None,
            ramping_version_percentage_changed_time: None,
            revision_number: 0,
            current_version_revision_number: 0,
            ramping_version_revision_number: 0,
        }
    }
}

/// Stored form of `VersionDrainageInfo`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrainageInfo {
    /// Drainage lifecycle status.
    pub status: VersionDrainageStatus,
    /// Last status change time.
    pub last_changed_time: OffsetDateTime,
    /// Last drainage check time.
    pub last_checked_time: OffsetDateTime,
}

/// Stored Worker Deployment Version record.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StoredVersion {
    /// Build id of this version within its deployment.
    pub build_id: BuildId,
    /// Version lifecycle status.
    pub status: WorkerDeploymentVersionStatus,
    /// Version creation time.
    pub create_time: OffsetDateTime,
    /// Last current/ramping/ramp-percentage change time for this version.
    pub routing_changed_time: Option<OffsetDateTime>,
    /// Time this version most recently became current.
    pub current_since_time: Option<OffsetDateTime>,
    /// Time this version most recently became ramping.
    pub ramping_since_time: Option<OffsetDateTime>,
    /// First time this version became current or ramping.
    pub first_activation_time: Option<OffsetDateTime>,
    /// Last time this version became current.
    pub last_current_time: Option<OffsetDateTime>,
    /// Last time this version stopped being current or ramping.
    pub last_deactivation_time: Option<OffsetDateTime>,
    /// Current ramp percentage for this version.
    pub ramp_percentage: f32,
    /// Drainage information, absent while current or ramping.
    pub drainage_info: Option<DrainageInfo>,
    /// User-defined version metadata.
    pub metadata: VersionMetadata,
    /// Worker compute configuration.
    pub compute_config: ComputeConfig,
    /// Identity of the last caller that modified this version.
    pub last_modifier_identity: String,
    /// Task queues ever polled by this version.
    pub polled_task_queues: BTreeSet<VersionTaskQueue>,
    /// Create-version request ids accepted for this version.
    pub create_request_ids: BTreeSet<String>,
    /// Compute-config update request ids accepted for this version.
    #[serde(default)]
    pub compute_config_request_ids: BTreeSet<String>,
}

/// The suffix and snapshot section use a single byte before the payload so
/// an older reader can skip an unknown layout without decoding its fields.
pub(crate) const QUEUE_ROUTING_VERSION: u8 = 1;

/// The parts of a delivered routing configuration used by matching. Build IDs
/// are relative to the enclosing deployment. A named build may not serve this
/// queue, which is distinct from an explicit unversioned target.
/// The version 1 postcard layout is frozen. Changes require a new version.
/// common/worker_versioning/worker_versioning.go:1013-1048 @ v1.32.0
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct StoredQueueRouting {
    /// One revision covers both targets, including a percentage-only update.
    pub revision_number: i64,
    /// Absent for an unversioned current or a deployment with no current yet.
    pub current: Option<BuildId>,
    /// Distinguishes an explicit move to unversioned from no current answer.
    pub current_changed_time: Option<OffsetDateTime>,
    /// A named ramp at zero still participates in explicit ramp selection.
    pub ramping: Option<BuildId>,
    /// A nonzero share with no ramping build routes to unversioned workers.
    pub ramp_percentage: f32,
    /// Matching compares the last percentage change even on a ramp move.
    pub ramp_percentage_changed_time: Option<OffsetDateTime>,
}

/// Frozen version 1 payload shared by DSQL and the snapshot extension.
/// Each slot corresponds to a key in the sorted union of the prefix's
/// memberships. Zero means no delivery. Postcard encodes small indices in
/// one byte even when the deployment contains thousands of memberships.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct QueueRoutingTable {
    values: Vec<StoredQueueRouting>,
    indices: Vec<u32>,
}

impl QueueRoutingTable {
    fn members(record: &StoredWorkerDeployment) -> BTreeSet<&VersionTaskQueue> {
        record
            .versions
            .values()
            .flat_map(|v| &v.polled_task_queues)
            .collect()
    }

    /// Refuse orphaned deliveries instead of silently losing them on rewrite.
    pub(crate) fn pack(record: &StoredWorkerDeployment) -> Result<Self> {
        let mut values = Vec::new();
        let mut by_revision = BTreeMap::<i64, Vec<usize>>::new();
        let mut indices = Vec::new();
        let mut found = 0;
        for queue in Self::members(record) {
            let Some(route) = record.queue_routing.get(queue) else {
                indices.push(0);
                continue;
            };
            found += 1;
            // The two senders of a revision agree. Legacy recovery can
            // infer different answers at the same revision, so compare
            // the complete value before sharing its slot.
            let candidates = by_revision.entry(route.revision_number).or_default();
            let index = candidates
                .iter()
                .copied()
                .find(|&i| values[i] == *route)
                .unwrap_or_else(|| {
                    let i = values.len();
                    candidates.push(i);
                    values.push(route.clone());
                    i
                });
            indices.push(u32::try_from(index + 1)?);
        }
        if found != record.queue_routing.len() {
            return Err(anyhow!(
                "queue routing without membership in deployment {}",
                record.name.0
            ));
        }
        Ok(Self { values, indices })
    }

    /// Require exactly one slot per member and first-use order. A truncated
    /// table must never turn a named target into an unversioned answer.
    pub(crate) fn unpack(
        self,
        record: &StoredWorkerDeployment,
    ) -> Option<BTreeMap<VersionTaskQueue, StoredQueueRouting>> {
        let members = Self::members(record);
        if self.indices.len() != members.len() {
            return None;
        }
        let mut routes = BTreeMap::new();
        let mut used = 0;
        for (queue, index) in members.into_iter().zip(self.indices) {
            if index == 0 {
                continue;
            }
            let i = index as usize - 1;
            if i > used {
                return None;
            }
            used = used.max(i + 1);
            routes.insert(queue.clone(), self.values.get(i)?.clone());
        }
        (used == self.values.len() && used > 0).then_some(routes)
    }
}

/// A deployment that has outgrown one stored value. The caller can change that, for
/// example with less metadata, whereas a record that can't be read is the server's fault.
#[derive(Debug, Error)]
#[error("{0}")]
pub struct DeploymentTooLarge(pub(crate) String);

/// Stored Worker Deployment registry record. Its positional layout is frozen
/// because earlier readers also decode it inside a sequence in snapshots.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StoredWorkerDeployment {
    /// Namespace that owns this deployment.
    pub namespace_id: NamespaceId,
    /// Deployment name unique within the namespace.
    pub name: DeploymentName,
    /// Deployment creation time.
    pub create_time: OffsetDateTime,
    /// Routing configuration and revision.
    pub routing_config: StoredRoutingConfig,
    /// Last delivery by queue family and type. Postcard is positional and this
    /// record is nested in snapshots. The registry codec and the snapshot
    /// extension each carry the map outside the original positional fields.
    /// An empty map on a deployment with queues denotes legacy data.
    #[serde(skip)]
    pub queue_routing: BTreeMap<VersionTaskQueue, StoredQueueRouting>,
    /// Identity of the last caller that modified deployment-level configuration.
    pub last_modifier_identity: String,
    /// Manager identity, absent when unset.
    pub manager_identity: Option<String>,
    /// Routing propagation state reported to callers.
    pub routing_config_update_state: RoutingConfigUpdateState,
    /// Versions keyed by build id so one CAS write covers routing and version state.
    pub versions: BTreeMap<BuildId, StoredVersion>,
    /// Repository generation for CAS and version reactivation. Every write advances it.
    pub conflict_token: ConflictToken,
    /// Generation of the last deployment configuration change, when distinct
    /// from the repository generation. The codec and snapshot extension keep
    /// this outside the positional record so earlier records use their own token.
    #[serde(skip)]
    pub public_conflict_token: Option<ConflictToken>,
    /// Create-deployment request ids accepted for this deployment.
    pub create_request_ids: BTreeSet<String>,
}

impl StoredWorkerDeployment {
    /// Token for deployment clients. Creation and configuration changes use
    /// the generation assigned at commit, as do records without an extension.
    pub fn public_conflict_token(&self) -> ConflictToken {
        self.public_conflict_token.unwrap_or(self.conflict_token)
    }
}

#[async_trait]
pub trait WorkerDeploymentRepository: Send + Sync {
    /// Load a deployment registry record by namespace/name.
    async fn load_deployment(&self, key: &DeploymentKey) -> Result<Option<StoredWorkerDeployment>>;

    /// Conditionally write a deployment registry record.
    ///
    /// `expected == None` is the create path and requires the record to be absent.
    /// `expected == Some(token)` requires the stored token to match before applying.
    async fn put_deployment(
        &self,
        record: StoredWorkerDeployment,
        expected: Option<ConflictToken>,
    ) -> Result<DeploymentCasResult>;

    /// Delete a deployment registry record only if its token matches `expected`.
    async fn delete_deployment(
        &self,
        key: &DeploymentKey,
        expected: ConflictToken,
    ) -> Result<DeploymentCasResult>;

    /// Return the number of deployments in the namespace, capped at `limit`.
    /// Admission needs only the keys, even when version metadata is large.
    /// The count reserves no name or slot for a later conditional write.
    async fn count_deployments(&self, namespace_id: NamespaceId, limit: usize) -> Result<usize>;

    /// List deployment records in deterministic name order after an optional cursor.
    async fn list_deployments(
        &self,
        namespace_id: NamespaceId,
        after: Option<&DeploymentName>,
        limit: usize,
    ) -> Result<Vec<StoredWorkerDeployment>>;

    /// Load every deployment record for restart recovery.
    async fn list_all_for_namespace(
        &self,
        namespace_id: NamespaceId,
    ) -> Result<Vec<StoredWorkerDeployment>>;
}

/// Durable request-dedupe record.
///
/// Lookup keys include namespace, workflow id, and request id, so a retry can
/// find the run that first committed it after the current-run pointer advances.
/// An explicitly supplied run id must also match the stored run; workflow scope
/// does not allow deduplication against a different requested run.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RequestRecord {
    /// Namespace that owns this workflow.
    pub namespace_id: NamespaceId,
    /// Workflow-scoped identifier for dedupe lookup.
    pub workflow_id: WorkflowId,
    /// Run that first committed this request.
    pub run_id: RunId,
    /// Durable storage key for the owning run.
    pub run_key: RunKey,
    /// The external request id being deduplicated.
    pub request_id: RequestId,
    /// Transition that first persisted this request.
    pub first_seen_transition_seq: TransitionSeq,
    /// Internal source identity, persisted atomically with destination dedupe.
    /// Retention keeps this evidence while that source operation remains owed.
    pub outbound_origin: Option<tokeira_kernel::OutboundOrigin>,
}

/// Development/test view of one persisted transition.
///
/// The in-memory store retains history and derived operations together so
/// semantic checks can inspect an entire transition. DSQL reconstructs history
/// from persisted batches and returns empty derived-operation vectors; those
/// vectors are not a production record of the work a transition produced.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct TransitionAuditRecord {
    /// Durable storage key for the run.
    pub run_key: RunKey,
    /// Monotonic sequence assigned to this transition.
    pub transition_seq: TransitionSeq,
    /// History events appended by this transition.
    pub history_events: Vec<HistoryEvent>,
    /// Activity side-table mutations.
    pub activity_ops: Vec<ActivityOp>,
    /// Timer bucket mutations.
    pub timer_ops: Vec<TimerOp>,
    /// Dispatch queue operations (enqueue tasks).
    pub dispatch_ops: Vec<DispatchOp>,
}

/// One authoritative history event paired with its server-computed attribution.
///
/// Attribution is physically stored as a batch-aligned sidecar so the existing
/// positional `HistoryEvent` postcard encoding remains stable. The repository
/// exposes the logical pair to prevent callers from accidentally losing that
/// association while paging or reversing history.
#[derive(Clone, Debug, PartialEq)]
pub struct AttributedHistoryEvent {
    /// Authoritative kernel history event.
    pub event: HistoryEvent,
    /// Authenticated caller that authored the event, if propagation was active.
    pub principal: Option<EventPrincipal>,
}

/// Persisted per-run history statistics returned beside the loaded state.
///
/// `history_size_bytes` is the store's own encoded size of every history batch
/// committed for the run, maintained in the commit that writes each batch. It
/// is the single number the continue-as-new advice, `DescribeWorkflowExecution`,
/// and the visibility `HistorySizeBytes` attribute all read
/// (`ExecutionStats.HistorySize` in `mutable_state_impl.go:7134-7140 @ v1.32.0`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunHistoryStats {
    /// Encoded bytes of committed history, `0` for a run with no batch yet.
    pub history_size_bytes: i64,
}

/// Events per page when [`RunRepository::read_history_to_end`] or
/// [`RunRepository::read_attributed_history_to_end`] reads a run's history.
pub const HISTORY_READ_PAGE: usize = 1024;

/// A published run and any successor promised by its committed close.
/// Both keys come from one snapshot so publication cannot fall between them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RunLookup {
    /// The readable run. For a named reservation this is its predecessor.
    pub published: RunKey,
    /// An unpublished successor, present only if the lookup targets it.
    pub reserved: Option<RunKey>,
}

impl RunLookup {
    /// Compare a lease against this identity. A reserved key cannot be loaded yet.
    pub fn current(self) -> RunKey {
        self.reserved.unwrap_or(self.published)
    }
}

/// Query surface the runtime needs from storage.
///
/// The interface is intentionally shaped around semantics rather than a
/// particular SQL schema. That keeps the rest of the workspace honest: callers
/// ask for "resolve this execution reference" or "read history", not "query
/// table X with join Y".
#[async_trait]
pub trait RunRepository: Send + Sync {
    /// Resolve immutable metadata for a test-only write receipt without allocating
    /// an operation key or invoking a scheduling hook. Unknown metadata stays
    /// explicitly missing; instrumentation never substitutes a backend result.
    #[cfg(feature = "test-support")]
    async fn witness_participants(
        &self,
        _target: &crate::test_hooks::RunWriteTarget,
    ) -> Option<Vec<RunKey>> {
        None
    }

    /// The most commits this repository can ever run at once, or `None` when
    /// it has no commit budget.
    ///
    /// For DSQL this is the `Commit` class allocation at the reservoir's
    /// configured target. A controller budget can lower the live allocation
    /// below it but never raise it above, so the value is fixed for the
    /// repository's life. The runtime sizes its node-wide activation slots
    /// from it; every commit still takes a live permit.
    fn commit_concurrency_ceiling(&self) -> Option<usize> {
        None
    }

    /// What tells this process's background loops of the rows that are written through this
    /// repository.
    ///
    /// It has no default. A repository around another one that forgot to pass it on would show
    /// only as work that is found a minute late.
    fn wakes(&self) -> Arc<StoreWakes>;

    /// Discover published generations still owed local timeout reconstruction.
    /// This durable handoff covers a lost publication reply after intent retirement.
    /// Rows that can't be decoded are left out as in
    /// [`read_operation_page`](Self::read_operation_page).
    async fn read_published_preparations(
        &self,
        home: tokeira_types::ShardId,
        bound: crate::ScanBound<uuid::Uuid>,
        after: Option<uuid::Uuid>,
        limit: usize,
    ) -> anyhow::Result<crate::OutboundPage<uuid::Uuid, crate::PreparationToken>> {
        let _ = (home, bound, after, limit);
        Err(anyhow!("published preparation discovery is unsupported"))
    }

    /// After reconstruction, reclaim manifest parts in bounded fenced pages.
    /// Keep compact generation/request proof until the published run is purged.
    async fn complete_run_preparation(
        &self,
        token: crate::PreparationToken,
        fence: crate::WriteFence,
    ) -> anyhow::Result<bool> {
        let _ = (token, fence);
        Err(anyhow!("publication completion is unsupported"))
    }

    /// After a recognized atomic-pair size refusal, close the predecessor and
    /// atomically retain its complete frozen successor plus a workflow pointer
    /// reservation. A failed smaller commit must expose none of these writes.
    async fn commit_successor_fallback(
        &self,
        run: tokeira_types::RunKey,
        closing: tokeira_kernel::Transition,
        start: Box<tokeira_kernel::StartRequest>,
        fence: crate::WriteFence,
    ) -> anyhow::Result<crate::CommitResult> {
        let _ = (run, closing, start, fence);
        Err(anyhow!(
            "successor fallback is unsupported by this repository"
        ))
    }

    /// Load the selected identity before rebuilding an interrupted reset upload.
    async fn find_run_preparation(
        &self,
        request_key: &str,
    ) -> Result<Option<crate::PreparationToken>> {
        let _ = request_key;
        Err(anyhow!(
            "run preparation lookup is unsupported by this repository"
        ))
    }

    /// Stage an immutable complete publication in bounded invisible pages. A
    /// repeated request selects its original manifest and target identity.
    async fn prepare_run_publication(
        &self,
        preparation: Box<crate::RunPreparation>,
        fence: WriteFence,
    ) -> Result<crate::PreparationToken> {
        let _ = (preparation, fence);
        Err(anyhow!("run preparation is unsupported by this repository"))
    }

    /// Atomically publish all participants after checking the original fence,
    /// sequences, pointer and preparation generation.
    async fn publish_prepared_run(
        &self,
        token: crate::PreparationToken,
        fence: WriteFence,
    ) -> Result<crate::PublicationResult> {
        let _ = (token, fence);
        Err(anyhow!("run preparation is unsupported by this repository"))
    }

    /// Purge only this unpublished generation; a published or newer generation
    /// is never deleted by an old cleanup attempt.
    async fn abandon_prepared_run(
        &self,
        token: crate::PreparationToken,
        fence: WriteFence,
    ) -> Result<bool> {
        let _ = (token, fence);
        Err(anyhow!("run preparation is unsupported by this repository"))
    }

    /// Bounded source-operation discovery within one home and kind. `Capture`
    /// fixes a finite upper key; subsequent pages retain it despite new inserts.
    /// An absent implementation is an error, never an empty successful sweep.
    ///
    /// A page with fewer rows than `limit` is the scan's last. A row that can't be
    /// decoded is logged and left out, and the page is filled from the rows behind
    /// it, so that it stops no other run's work.
    async fn read_operation_page(
        &self,
        home: ShardId,
        kind: tokeira_kernel::OperationKind,
        bound: crate::ScanBound<tokeira_kernel::OperationKey>,
        after: Option<tokeira_kernel::OperationKey>,
        limit: usize,
    ) -> Result<crate::OutboundPage<tokeira_kernel::OperationKey, crate::OperationRow>> {
        let _ = (home, kind, bound, after, limit);
        Err(anyhow!("outbound operation discovery is not implemented"))
    }

    /// Bounded immutable-intent discovery. Retired intents are never recreated.
    /// Rows that can't be decoded are left out as in
    /// [`read_operation_page`](Self::read_operation_page).
    async fn read_intent_page(
        &self,
        home: ShardId,
        bound: crate::ScanBound<crate::IntentKey>,
        after: Option<crate::IntentKey>,
        limit: usize,
    ) -> Result<crate::OutboundPage<crate::IntentKey, crate::IntentDescriptor>> {
        let _ = (home, bound, after, limit);
        Err(anyhow!("outbound intent discovery is not implemented"))
    }

    /// Read one immutable obligation for hydration or verified remote delivery.
    async fn load_intent(&self, key: crate::IntentKey) -> Result<Option<crate::IntentRow>> {
        let _ = key;
        Err(anyhow!("outbound intent reads are not implemented"))
    }

    /// Replace a run's operation index under the captured home fence. Never
    /// constructs close intents, including when a closed run is repaired.
    async fn reconcile_outbound_run(
        &self,
        home: ShardId,
        run: RunKey,
        fence: WriteFence,
    ) -> Result<()> {
        let _ = (home, run, fence);
        Err(anyhow!("outbound reconciliation is not implemented"))
    }

    /// Expand one close batch page atomically under the original source fence.
    /// Returns false without writes if the exact batch key is already gone.
    /// Rejects nested batches with `RecoveryError::InvalidIdentity`.
    async fn expand_close_batch(&self, key: crate::IntentKey, fence: WriteFence) -> Result<bool>;

    /// Retire only the exact verified obligation under its original source fence.
    /// Returns false for an already-retired key; that is idempotent success.
    async fn retire_intent(
        &self,
        proof: crate::IntentRetirement,
        fence: WriteFence,
    ) -> Result<bool> {
        let _ = (proof, fence);
        Err(anyhow!("outbound intent retirement is not implemented"))
    }

    /// Internal recovery read including a logically deleted source retained for
    /// close obligations or lineage proof. Never use this for a public lookup.
    async fn load_outbound_source(&self, run: RunKey) -> Result<LoadedRun> {
        self.load_run(run).await
    }

    /// Destination commit with source-incarnation validation in the SAME storage
    /// transaction as its effect/dedupe. A hydrate-before-submit check is insufficient.
    async fn commit_outbound_transition(
        &self,
        run: RunKey,
        transition: Transition,
        guard: crate::DeliveryGuard,
        source_fence: WriteFence,
        fence: WriteFence,
    ) -> Result<CommitResult> {
        let _ = (run, transition, guard, source_fence, fence);
        Err(anyhow!(
            "guarded outbound destination commits are not implemented"
        ))
    }

    /// Commit a closed run and its new successor with one execution-home fence.
    ///
    /// Both transitions must belong to the same workflow, with distinct keys.
    /// The successor must be absent and its expected sequence zero. The current
    /// pointer must still name `run_key`, whether open or closed. Backends check
    /// the fence before run state and write both sets or neither. Implementations
    /// must never emulate this by calling `commit_transition` twice.
    async fn commit_transition_pair(
        &self,
        run_key: RunKey,
        closing: Transition,
        successor_run_key: RunKey,
        successor: Transition,
        fence: WriteFence,
    ) -> Result<PairCommitResult> {
        let _ = (run_key, closing, successor_run_key, successor, fence);
        Err(anyhow!(
            "atomic successor commits are not implemented by this repository"
        ))
    }
    /// Atomically replace a destination while validating its outbound source.
    ///
    /// The pair has the same requirements as `commit_transition_pair`; source
    /// authority and its fence are checked in the transaction publishing both runs.
    /// Both dedupe records retain the operation provenance. An exact redelivery is
    /// duplicate even after confirmation retires the source operation. A refused
    /// guard, stale fence, moved pointer or size refusal publishes neither run.
    async fn commit_outbound_transition_pair(
        &self,
        run_key: RunKey,
        closing: Transition,
        successor_run_key: RunKey,
        successor: Transition,
        guard: crate::DeliveryGuard,
        source_fence: WriteFence,
        fence: WriteFence,
    ) -> Result<PairCommitResult> {
        let _ = (
            run_key,
            closing,
            successor_run_key,
            successor,
            guard,
            source_fence,
            fence,
        );
        Err(anyhow!(
            "guarded atomic successor commits are not implemented by this repository"
        ))
    }

    /// Whether an empty repository can activate a seeded home without any
    /// reconstruction. False is the conservative answer for persistent stores
    /// and wrappers; true requires checking all recovery and dispatch state.
    fn recovery_is_empty(&self) -> bool {
        false
    }

    /// Resolve an execution reference to a concrete durable run key.
    ///
    /// Semantics:
    /// - when `execution.run_id` is `None`, return the current open run if one
    ///   exists;
    /// - when `execution.run_id` is `Some`, return that specific run if known,
    ///   even if it is closed.
    async fn resolve_execution(&self, execution: &ExecutionRef) -> Result<Option<RunKey>>;

    /// Resolve the latest known run for a workflow, whether open or closed.
    ///
    /// This is used by workflow-id reuse/conflict resolution paths that need
    /// to distinguish "no run has ever existed" from "the last run is closed".
    async fn find_latest_run(
        &self,
        namespace_id: NamespaceId,
        workflow_id: &WorkflowId,
    ) -> Result<Option<RunKey>>;

    /// Resolve the latest run (open or closed) or a specific run in one snapshot.
    /// An explicit ID matches only that published run or its own reservation.
    /// Checking the reservation separately could miss a successor that publishes
    /// and closes again between reads, falsely reporting an unknown ID.
    async fn lookup_run(
        &self,
        namespace_id: NamespaceId,
        workflow_id: &WorkflowId,
        run_id: Option<RunId>,
    ) -> Result<Option<RunLookup>>;

    /// List every authoritative run owned by `namespace_id`.
    ///
    /// Namespace reclaim must not trust visibility because projection lag or a
    /// missing visibility row could otherwise strand mutable state. Implementations
    /// therefore enumerate their authoritative hot-state records and return keys in
    /// deterministic UUID order.
    async fn list_runs_for_namespace(&self, namespace_id: NamespaceId) -> Result<Vec<RunKey>>;

    /// Load the full durable state for a run, or
    /// [`LoadedRun::Absent`] if the key is unknown.
    ///
    /// Authoritative stores return an accumulator ready for a later commit. A
    /// legacy run is seeded from its latest projection in the same snapshot;
    /// invalid seed data fails the load. Seeding changes only the returned copy,
    /// so the latest image remains necessary until readiness is persisted and
    /// writers that discard the extension have been excluded.
    ///
    /// An open run written before completed-update ids were stored may also
    /// require reading its whole history in the same snapshot to recover those
    /// ids. Recovery changes only the returned state until its next commit.
    async fn load_run(&self, run_key: RunKey) -> Result<LoadedRun>;

    /// The namespace and workflow id a stored run belongs to, or `None` for an
    /// unknown key.
    ///
    /// A task token carries only its run's key, but the run's shard follows from
    /// these two values. This read is how a node learns whether a run is its own
    /// before it reads the run: it neither fetches nor decodes state or history,
    /// so it works for a stored form this build doesn't know, and a run's
    /// identity never changes, so its answer can't be out of date.
    ///
    /// Every implementation provides it. A default built on
    /// [`load_run`](Self::load_run) would let a wrapper load the run unnoticed.
    async fn load_run_identity(&self, run_key: RunKey)
    -> Result<Option<(NamespaceId, WorkflowId)>>;

    /// Validate a same-request activity start replay without another transition.
    ///
    /// The observed run lineage, sequence, activity and start receipt must still
    /// match authority. The lease check and observation validation share one
    /// serializable transaction (or memory-store lock). A missing or changed run
    /// returns false, including an OCC conflict during validation; a fence already
    /// lost when checked is an error. No history, row or sequence changes.
    async fn validate_activity_start_observation(
        &self,
        observed: &WorkflowState,
        activity_id: &str,
        home: ShardId,
        fence: WriteFence,
    ) -> Result<bool>;

    /// Load the run and its persisted history statistics from one snapshot.
    ///
    /// The authoritative stores read the statistic with the state so the value
    /// handed to a workflow-task start is the one the same commit path
    /// maintains. Legacy accumulator seeding can require additional reads in a
    /// read-only transaction and has the same guarantees as [`Self::load_run`].
    /// Wrappers must forward this method explicitly; the default
    /// exists for test doubles and reports a zero statistic.
    async fn load_run_with_stats(&self, run_key: RunKey) -> Result<(LoadedRun, RunHistoryStats)> {
        Ok((self.load_run(run_key).await?, RunHistoryStats::default()))
    }

    /// Read the authoritative history stream after a known event id.
    ///
    /// Returns the events after `after_event_id` in order, at most `limit` of
    /// them, and fewer than `limit` only when no more events exist: a short page
    /// means the end. No implementation substitutes a smaller limit
    /// (`history-pagination` criterion 2.1). A caller that needs every event
    /// uses [`Self::read_history_to_end`].
    async fn read_history(
        &self,
        run_key: RunKey,
        after_event_id: i64,
        limit: usize,
    ) -> Result<Vec<HistoryEvent>>;

    /// Read every event after `after_event_id`, in pages of
    /// [`HISTORY_READ_PAGE`] events until a short page (`history-pagination`
    /// criterion 2.2).
    async fn read_history_to_end(
        &self,
        run_key: RunKey,
        after_event_id: i64,
    ) -> Result<Vec<HistoryEvent>> {
        let mut events = Vec::new();
        let mut cursor = after_event_id;
        loop {
            let page = self
                .read_history(run_key, cursor, HISTORY_READ_PAGE)
                .await?;
            let short = page.len() < HISTORY_READ_PAGE;
            if let Some(last) = page.last() {
                cursor = last.event_id;
            }
            events.extend(page);
            if short {
                return Ok(events);
            }
        }
    }

    /// Read the one event with id `event_id`, or none when the run's history
    /// doesn't hold it.
    ///
    /// An activity start reads its ActivityTaskScheduled event with this, for the
    /// input and header that live only there (`activity-inputs-from-history`
    /// criterion 2.3). The default reads one event with [`Self::read_history`], so
    /// it is correct on any store. The DSQL store overrides it with one lookup that
    /// returns only the batch holding the event, and wrappers must forward it
    /// explicitly so they don't fall back to the general read.
    async fn read_history_event(
        &self,
        run_key: RunKey,
        event_id: i64,
    ) -> Result<Option<HistoryEvent>> {
        Ok(self
            .read_history(run_key, event_id.saturating_sub(1), 1)
            .await?
            .into_iter()
            .next()
            .filter(|event| event.event_id == event_id))
    }

    /// Find the committed transition containing an event in one batch lookup.
    /// A reset copies its entire prefix in its creation transition. A store
    /// without this lookup must fail closed instead of guessing the fork.
    async fn history_event_sequence(
        &self,
        run_key: RunKey,
        event_id: i64,
    ) -> Result<Option<TransitionSeq>> {
        anyhow::bail!("history sequence unavailable for event {event_id} of {run_key:?}")
    }

    /// Read the one batch that holds an event: every event that its transition
    /// wrote. Empty when the run's history doesn't hold the event.
    ///
    /// Only a reset's transition has more than one batch, those of the prefix it
    /// copies. The read costs one batch wherever it lies, unlike
    /// [`Self::read_history`], which can walk the batches before it. A store
    /// without this lookup must fail closed, so wrappers forward it.
    async fn read_history_batch(
        &self,
        run_key: RunKey,
        event_id: i64,
    ) -> Result<Vec<HistoryEvent>> {
        anyhow::bail!("history batch unavailable for event {event_id} of {run_key:?}")
    }

    /// Read authoritative history with durable event attribution.
    ///
    /// Implementations predating attribution may rely on this default, which
    /// treats every event as principal-absent. Durable production backends
    /// override it to decode the batch sidecar atomically with the event blob.
    async fn read_attributed_history(
        &self,
        run_key: RunKey,
        after_event_id: i64,
        limit: usize,
    ) -> Result<Vec<AttributedHistoryEvent>> {
        Ok(self
            .read_history(run_key, after_event_id, limit)
            .await?
            .into_iter()
            .map(|event| AttributedHistoryEvent {
                event,
                principal: None,
            })
            .collect())
    }

    /// Read every attributed event after `after_event_id`, in pages of
    /// [`HISTORY_READ_PAGE`] events until a short page (`history-pagination`
    /// criterion 2.2).
    async fn read_attributed_history_to_end(
        &self,
        run_key: RunKey,
        after_event_id: i64,
    ) -> Result<Vec<AttributedHistoryEvent>> {
        let mut events = Vec::new();
        let mut cursor = after_event_id;
        loop {
            let page = self
                .read_attributed_history(run_key, cursor, HISTORY_READ_PAGE)
                .await?;
            let short = page.len() < HISTORY_READ_PAGE;
            if let Some(last) = page.last() {
                cursor = last.event.event_id;
            }
            events.extend(page);
            if short {
                return Ok(events);
            }
        }
    }

    /// Lookup request dedupe state for a workflow execution reference.
    async fn lookup_request_dedupe(
        &self,
        execution: &ExecutionRef,
        request_id: &RequestId,
    ) -> Result<Option<RequestRecord>>;

    /// Read a run's persisted transitions for inspection.
    ///
    /// The in-memory store retains history and derived operations together for
    /// semantic checks. DSQL reconstructs these records from history batches and
    /// leaves the derived-operation vectors empty; callers must not treat those
    /// empty vectors as proof that a transition produced no derived work.
    async fn read_transition_audit(&self, run_key: RunKey) -> Result<Vec<TransitionAuditRecord>>;

    /// Return whether any open execution is pinned to the given Worker
    /// Deployment Version, or may be, because a run of the namespace can't be read.
    /// One damaged run then keeps the version from being drained, and fails no call.
    async fn has_open_pinned_workflows(
        &self,
        _namespace_id: NamespaceId,
        _version: &WorkerDeploymentVersionKey,
    ) -> Result<bool> {
        Ok(false)
    }

    /// Return whether an exact Deployment-Version task queue has authoritative task
    /// pressure since `rate_window_start`.
    ///
    /// v1.32.0 protects a current/ramping change only when a target-missing queue has
    /// backlog or non-zero recent add-rate (`isTaskQueueExpectedInNewVersion`,
    /// `service/worker/workerdeployment/client.go:1926-1993 @ v1.32.0`). Tokeira
    /// derives both signals from durable dispatch state rather than its disposable
    /// brokers: currently dispatchable tasks are backlog, while recently committed
    /// enqueue effects are the add-rate window.
    ///
    /// The workflow scan skips runs this node cannot read. A task in a later
    /// form can therefore hide a backlog from the current or ramping version
    /// check once its enqueue has fallen outside the rate window.
    async fn has_deployment_task_queue_pressure(
        &self,
        namespace_id: NamespaceId,
        version: &WorkerDeploymentVersionKey,
        task_queue: &VersionTaskQueue,
        rate_window_start: OffsetDateTime,
    ) -> Result<bool> {
        let task_kind = match task_queue.task_queue_type {
            DeploymentTaskQueueType::Workflow => TaskKind::Workflow,
            DeploymentTaskQueueType::Activity => TaskKind::Activity,
            // Nexus queue resolution passes through endpoint state after the kernel
            // emits its durable operation effect, so no exact physical QueueKey is
            // available at this repository boundary.
            DeploymentTaskQueueType::Nexus | DeploymentTaskQueueType::Unspecified => {
                return Ok(false);
            }
        };
        let queue = QueueKey {
            namespace_id,
            task_queue: TaskQueueName(task_queue.name.clone()),
            task_kind,
            deployment: Some(DeploymentId(version.deployment_name.0.clone())),
            build_id: Some(RuntimeBuildId(version.build_id.0.clone())),
        };

        let has_backlog = match task_kind {
            TaskKind::Workflow => !self
                .list_dispatchable_workflow_tasks(&queue, 1)
                .await?
                .is_empty(),
            // Drainage counts a future-eligible retry as pending work, so this
            // deliberately uses the all-row inspection query, not the due-only
            // delivery query.
            TaskKind::Activity => !self
                .list_all_dispatchable_activity_tasks(&queue, 1)
                .await?
                .is_empty(),
        };
        if has_backlog {
            return Ok(true);
        }

        for run_key in self.list_runs_for_namespace(namespace_id).await? {
            for audit in self.read_transition_audit(run_key).await? {
                let happened_at = audit
                    .history_events
                    .iter()
                    .map(|event| event.happened_at)
                    .max();
                let recently_committed = happened_at.is_some_and(|at| at >= rate_window_start);
                if !recently_committed {
                    continue;
                }
                if audit.dispatch_ops.iter().any(|operation| match operation {
                    DispatchOp::EnqueueWorkflowTask { queue: added, .. } => {
                        task_kind == TaskKind::Workflow && added == &queue
                    }
                    DispatchOp::EnqueueActivityTask { queue: added, .. } => {
                        task_kind == TaskKind::Activity && added == &queue
                    }
                    _ => false,
                }) {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    /// Atomically create a durable namespace Workflow Rule.
    ///
    /// When the namespace is at `max_rules`, the implementation first evicts the stored rule with
    /// the earliest non-null expiration time, matching namespace configuration behavior in
    /// `service/frontend/namespace_handler.go @ v1.32.0`.
    async fn create_workflow_rule(
        &self,
        _namespace_id: NamespaceId,
        _rule: WorkflowRuleRecord,
        _max_rules: usize,
    ) -> Result<WorkflowRuleCreateResult> {
        Err(anyhow!("workflow rule storage is not supported"))
    }

    /// Load one durable namespace Workflow Rule without applying expiration filtering.
    async fn get_workflow_rule(
        &self,
        _namespace_id: NamespaceId,
        _rule_id: &str,
    ) -> Result<Option<WorkflowRuleRecord>> {
        Ok(None)
    }

    /// Delete one durable namespace Workflow Rule atomically.
    async fn delete_workflow_rule(
        &self,
        _namespace_id: NamespaceId,
        _rule_id: &str,
    ) -> Result<WorkflowRuleDeleteResult> {
        Ok(WorkflowRuleDeleteResult::NotFound)
    }

    /// List every durable Workflow Rule for a namespace in stable id order.
    ///
    /// Expired records remain visible until explicit deletion or capacity eviction.
    async fn list_workflow_rules(
        &self,
        _namespace_id: NamespaceId,
    ) -> Result<Vec<WorkflowRuleRecord>> {
        Ok(Vec::new())
    }

    /// Atomically persist a kernel-produced transition.
    ///
    /// The implementation must check `transition.expected_seq`
    /// against the durable `transition_seq` and return
    /// [`CommitResult::Conflict`] on mismatch (OCC fence).
    /// See the [storage architecture docs](../../docs/crates/storage.md)
    /// for the full fenced-commit model.
    ///
    /// A successful implementation must persist the post-transition state
    /// together with history and derived side effects as one semantic unit, or
    /// fail without partially exposing the result.
    ///
    /// An otherwise applying transition must carry a ready projection
    /// accumulator, initialized by a fresh constructor or [`Self::load_run`].
    /// Commits never read a preceding image to repair unseeded input. The
    /// [`CommitResult::Applied`] state includes the folded observations and is
    /// the state callers must retain for subsequent transitions.
    ///
    /// With [`WriteFence::Lease`] the implementation reads the execution home's
    /// lease in the commit's own transaction and, unless the lease still names
    /// the fence's owner at its epoch, changes nothing and fails with
    /// [`LeaseFenceLost`] (`bundle-lease-fence`).
    async fn commit_transition(
        &self,
        run_key: RunKey,
        transition: Transition,
        fence: WriteFence,
    ) -> Result<CommitResult>;

    /// Atomically persist a transition fenced by the caller-resolved
    /// execution-home bundle.
    ///
    /// This is the placement-aware form used by runtime/edge paths. The legacy
    /// [`RunRepository::commit_transition`] entry point remains for tests and
    /// pre-placement callers, but production routing must carry the bundle that
    /// was resolved from `(namespace_id, workflow_id)`.
    /// Accumulator admission, fencing and returned-state guarantees are
    /// identical to [`Self::commit_transition`].
    async fn commit_transition_for_bundle(
        &self,
        run_key: RunKey,
        execution_home_bundle: ShardId,
        transition: Transition,
        fence: WriteFence,
    ) -> Result<CommitResult>;

    /// Make one closed run unreachable, under OCC and execution-home shard
    /// fencing, and record it for purging.
    ///
    /// In one transaction, a successful implementation appends the returned
    /// deletion tombstone, removes the current pointer (only when it still names
    /// this run), the run's mutable state and its workflow dispatch row, and
    /// records the run with phase [`BulkWritePhase::Purging`]. From that commit
    /// on no lookup finds the run. [`Self::purge_run`] removes its remaining
    /// rows, which can outnumber what one transaction may change
    /// (`bounded-bulk-writes`). A sequence mismatch returns
    /// [`DeleteRunResult::Conflict`]. The transaction is fenced as
    /// [`Self::commit_transition`] is, and a lost fence fails with
    /// [`LeaseFenceLost`]. Neither changes anything.
    async fn delete_run_for_bundle(
        &self,
        run_key: RunKey,
        execution_home_bundle: ShardId,
        request: DeleteRunRequest,
        fence: WriteFence,
    ) -> Result<DeleteRunResult>;

    /// Materialize a reset successor by copying the base run's committed
    /// history before `fork_event_id` and deriving the successor state by
    /// replaying it.
    ///
    /// The copy is written in transactions within the budgets of
    /// [`crate::write_budget`], behind a [`BulkWritePhase::Materializing`]
    /// record, before a final transaction makes the successor visible and
    /// current and removes the record (`bounded-bulk-writes`). That transaction
    /// moves the current pointer only while it names `expected_current`, the
    /// run it named when the reset was admitted, open or closed, or is absent
    /// when that is `None`; otherwise the call fails. A failed call can leave
    /// the record and the rows written so far: the caller hands the successor
    /// to [`Self::purge_run`]. Every transaction that writes is fenced as
    /// [`Self::commit_transition`] is (`bundle-lease-fence`).
    async fn materialize_reset_successor(
        &self,
        base_run_key: RunKey,
        fork_event_id: i64,
        successor_run_id: RunId,
        expected_current: Option<RunKey>,
        fence: WriteFence,
    ) -> Result<()>;

    /// Switch a run's [`BulkWritePhase::Materializing`] record to
    /// [`BulkWritePhase::Purging`], which every later transaction of the
    /// materialization sees, so none of them changes anything.
    ///
    /// A record that is already purging, or none, is left as it is. Callers
    /// pass only a materialization that will never finish: one whose attempt
    /// failed, or one found when a shard is taken over. A takeover's recovery
    /// passes its fence, so a node that has lost the home switches nothing; a
    /// purge's own switch is unfenced (`bundle-lease-fence`).
    async fn abandon_materialization(&self, run_key: RunKey, fence: WriteFence) -> Result<()>;

    /// Remove the remaining rows of a run that has a bulk-write record.
    ///
    /// A `Materializing` record is first abandoned, as
    /// [`Self::abandon_materialization`] does. The rows go table by table, in
    /// transactions within the budgets of [`crate::write_budget`]: history after
    /// every row derived from it, then any parts of the run's values a store
    /// keeps apart, and the record with the last rows. A run without a record
    /// is left untouched. Every transaction is safe to repeat and to run beside
    /// another purge of the same run, so a purge that stops early is finished by
    /// any later one.
    async fn purge_run(&self, run_key: RunKey) -> Result<()>;

    /// List up to `limit` bulk-write records of one execution home, in run-key
    /// order, after `after`.
    async fn list_run_bulk_writes(
        &self,
        shard_id: ShardId,
        after: Option<RunKey>,
        limit: usize,
    ) -> Result<Vec<RunBulkWrite>>;

    /// Read one fixed-cutoff queue-family page without claiming or mutating work.
    /// Per-row payload errors retain their position; SQL/key errors fail the page.
    async fn list_activity_dispatch_page(
        &self,
        range: &crate::ActivityDiscoveryRange,
        cutoff: OffsetDateTime,
        after: Option<crate::ActivityDispatchPosition>,
        limit: std::num::NonZeroU32,
    ) -> Result<crate::ActivityDispatchPage>;

    /// Enumerate every physical activity slot for a home, including legacy/orphan rows.
    async fn list_activity_dispatch_home_page(
        &self,
        home: ShardId,
        after: Option<crate::ActivityHomePosition>,
        limit: std::num::NonZeroU32,
    ) -> Result<crate::ActivityHomePage>;

    /// Read a bounded normal-queue range across every execution home.
    ///
    /// This never claims or deletes rows. The continuation is the last examined
    /// position, including rows later rejected by raw-coordinate matching and rows
    /// that can't be decoded, which the page leaves out.
    async fn list_workflow_dispatch_page(
        &self,
        range: &WorkflowDiscoveryRange,
        after: Option<WorkflowDispatchPosition>,
        limit: std::num::NonZeroU32,
    ) -> Result<WorkflowDispatchPage>;

    /// Read sticky intent for one execution home in strict run-key order.
    ///
    /// At most 64 keys and their payloads are read from one snapshot. This
    /// neither claims rows nor changes ordinary non-sticky discovery. Advance
    /// from `last_examined` even when all candidates are refused; restart from
    /// the head after exhaustion to revisit inserts behind the cursor. A row that
    /// can't be decoded is left out.
    async fn list_sticky_workflow_dispatch(
        &self,
        _home: ShardId,
        _after: Option<RunKey>,
        _limit: std::num::NonZeroU32,
    ) -> Result<crate::StickyWorkflowDispatchPage> {
        anyhow::bail!("sticky workflow dispatch pages are not implemented by this repository")
    }

    /// Enumerate every derived key for one execution home, including sticky rows.
    /// The caller owns this pass-local continuation; no database cursor survives.
    async fn list_workflow_dispatch_for_home(
        &self,
        home: ShardId,
        after: Option<RunKey>,
        limit: std::num::NonZeroU32,
    ) -> Result<Vec<RunKey>>;

    /// Repair one derived row from an authoritative read in the same transaction.
    ///
    /// The caller must hold this execution home non-serving and exclude every
    /// authoritative writer for the whole acquisition. The captured acquisition
    /// fence is validated inside this transaction, including orphan removal.
    /// Ownership loss is terminal; retries must retain the original fence.
    /// A home mismatch or corrupt state fails without changing authoritative data.
    /// A serialization error requires retrying the entire call with fresh local
    /// acquisition validation; no decoded state may be reused across attempts.
    async fn reconcile_workflow_dispatch_run(
        &self,
        _home: ShardId,
        _run_key: RunKey,
        _fence: WriteFence,
    ) -> Result<()> {
        anyhow::bail!("workflow dispatch repair is not implemented by this repository")
    }

    /// Repair at most 64 activity slots and 4 MiB from fresh transaction-local
    /// authority, under the captured execution-home fence. The caller must hold
    /// the home non-serving and exclude authoritative writers for the entire
    /// acquisition. A changed run sequence restarts the wanted phase; an absent
    /// run permits only observed-home cleanup. No history or sequence is changed.
    async fn reconcile_activity_dispatch_page(
        &self,
        _home: ShardId,
        _run_key: RunKey,
        _after: Option<crate::ActivityRepairCursor>,
        _fence: WriteFence,
    ) -> Result<crate::ActivityRepairPage> {
        anyhow::bail!("activity dispatch repair is not implemented by this repository")
    }

    /// Return workflow tasks that are scheduled but not
    /// yet started for the given queue, up to `limit`.
    async fn list_dispatchable_workflow_tasks(
        &self,
        queue: &QueueKey,
        limit: usize,
    ) -> Result<Vec<DispatchableWorkflowTask>>;

    /// Return activity tasks whose durable eligibility time (`dispatch_at`)
    /// is at or before `now` for the given queue, up to `limit`, in
    /// `(dispatch_at, insertion)` order.
    ///
    /// This is the DELIVERY query: a retry attempt inside its backoff window
    /// is durably present but deliberately not returned, mirroring v1.32.0
    /// where the retry reaches matching only when its durable retry timer
    /// fires (`GenerateActivityRetryTasks` → `executeActivityRetryTimerTask`,
    /// timer_queue_active_task_executor.go:527-625 @ v1.32.0).
    async fn list_due_dispatchable_activity_tasks(
        &self,
        queue: &QueueKey,
        now: OffsetDateTime,
        limit: usize,
    ) -> Result<Vec<DispatchableActivityTask>>;

    /// Return every activity dispatch row for the queue regardless of
    /// eligibility time, up to `limit`.
    ///
    /// Inspection/drainage only — a future-eligible retry still counts as
    /// undrained pending work. NEVER use this for delivery; delivery goes
    /// through [`RunRepository::list_due_dispatchable_activity_tasks`].
    async fn list_all_dispatchable_activity_tasks(
        &self,
        queue: &QueueKey,
        limit: usize,
    ) -> Result<Vec<DispatchableActivityTask>>;

    /// Durably persist unmatched tasks to the dispatch backlog for later retry.
    ///
    /// The entries are written in order, in transactions within the budgets of
    /// [`crate::write_budget`]. An entry whose backlog identity is stored keeps
    /// the stored row. The call stops at the first transaction that fails and
    /// reports how many entries the transactions before it stored.
    async fn persist_to_backlog(
        &self,
        entries: Vec<BacklogEntry>,
    ) -> std::result::Result<(), BacklogPersistError>;

    /// Remove and return up to `limit` backlog entries for the given queue in
    /// ascending [`DeliveryOrder`].
    async fn drain_backlog(&self, queue: &QueueKey, limit: usize) -> Result<Vec<BacklogEntry>>;

    /// Dispose at most 64 physical legacy workflow/activity copies after checking
    /// canonical coverage in the same transaction. Activity coverage is per slot.
    /// Missing runs owe no activity work; corrupt/unknown copies defer and advance
    /// the cursor. Query failures abort the page. The historical method name is
    /// retained for repository adapters; neither task kind is delivered here.
    async fn dispose_workflow_backlog_page(
        &self,
        _after: Option<Uuid>,
    ) -> Result<crate::WorkflowBacklogDisposal> {
        Ok(crate::WorkflowBacklogDisposal {
            exhausted: true,
            ..Default::default()
        })
    }

    /// Snapshot durable backlog counts and oldest schedule time by priority band.
    async fn backlog_stats_by_priority(
        &self,
        _queue: &QueueKey,
    ) -> Result<BTreeMap<i16, BacklogBandStats>> {
        Ok(BTreeMap::new())
    }

    /// Enumerate exact-version durable backlog queue identities.
    ///
    /// This low-frequency advisory scan lets capacity sampling recover queue
    /// discovery after process-local broker/counter loss. Implementations that
    /// predate worker compute may return an empty set.
    async fn list_versioned_backlog_queue_keys(&self) -> Result<Vec<QueueKey>> {
        Ok(Vec::new())
    }

    /// Return timers whose `fire_at` is at or before
    /// `now`, up to `limit`.
    async fn list_due_timers(&self, now: OffsetDateTime, limit: usize) -> Result<Vec<DueTimer>>;

    // ── Shard-filtered sweep queries ────────────────────

    /// List a page of `shard_id`'s recovery candidates: runs whose stored state
    /// holds work the recovery sweep rebuilds
    /// ([`recovery_needed`](crate::recovery_needed)), with their
    /// decoded states, in run-key order within each phase of the listing.
    ///
    /// `cursor`, from a previous page, resumes strictly after that page; the
    /// page's `next` is `None` once the listing is complete. A DSQL store also
    /// returns rows written before the flag existed, first, so recovery stays
    /// complete without a backfill (recovery-index Requirements 2 and 3).
    async fn list_recovery_candidates_for_shard(
        &self,
        shard_id: ShardId,
        cursor: Option<&RecoveryCursor>,
        limit: usize,
    ) -> Result<RecoveryPage>;

    /// List activity dispatch rows due at `now` for a specific shard, ordered
    /// by `dispatch_at` and then by a stable per-row key, carrying each row's
    /// durable eligibility time so reconciliation can identify the exact row
    /// version it observed (see
    /// [`RunRepository::delete_activity_dispatch_if_matches`]).
    ///
    /// `after`, a row an earlier call returned, resumes the listing strictly
    /// after it, so a caller can page through every due row even while it
    /// prunes some of them.
    ///
    /// Due-only for the same reason as the queue variant: recovery and
    /// reconciliation must not surface a retry before its backoff elapses.
    async fn list_due_dispatchable_activity_tasks_for_shard(
        &self,
        shard_id: ShardId,
        now: OffsetDateTime,
        after: Option<&DueActivityDispatch>,
        limit: usize,
    ) -> Result<Vec<DueActivityDispatch>>;

    /// Delete one activity dispatch row, but only if the durable row still
    /// matches the exact version `candidate` was observed at.
    ///
    /// This is the reconciler's cleanup for rows proven permanently stale
    /// against authoritative run state. The version comparison (schedule
    /// event, attempt, stamp, routing revision, and eligibility time) makes
    /// the delete a no-op when a concurrent retry/options transition has
    /// already replaced the row with a newer live dispatch — every such
    /// transition changes at least one compared field. Returns whether a row
    /// was removed.
    async fn delete_activity_dispatch_if_matches(
        &self,
        candidate: &ActivityDispatchIdentity,
    ) -> Result<bool>;

    /// List due timers for a specific shard, ordered by
    /// `(fire_at, run_key, timer_id)`.
    ///
    /// `after`, a timer an earlier call returned, resumes the listing strictly
    /// after it, so a caller can page through every due timer even while some
    /// of them are fired or deleted.
    ///
    /// How much this reads doesn't depend on how many timers are due later. Of those that are
    /// due it reads up to `limit`, and also any that it leaves out on the way because their
    /// run isn't published yet.
    async fn list_due_timers_for_shard(
        &self,
        shard_id: ShardId,
        now: OffsetDateTime,
        after: Option<&DueTimer>,
        limit: usize,
    ) -> Result<DueTimers>;

    /// Delete one due timer row, but only if the durable row is still the one
    /// `timer` was read as: the same run, timer id and fire time.
    ///
    /// This is the timer scanner's cleanup for a row the kernel rejected
    /// because its run has closed or doesn't exist, so it can never fire.
    /// Matching the fire time makes the delete a no-op when the row has been
    /// replaced by a later timer that reuses the id. For
    /// [`StaleTimer::RunMissing`] the row is kept when, in the delete's own
    /// transaction, the run has mutable state or a
    /// [`BulkWritePhase::Materializing`] record. Returns whether a row was
    /// removed.
    async fn delete_due_timer_if_matches(
        &self,
        timer: &DueTimer,
        reason: StaleTimer,
    ) -> Result<bool>;

    // TODO(storage): add archival-eligibility sweeps and namespace-scoped run
    // pagination; list_runs_for_namespace still loads the whole namespace.
}

/// A workflow task that is ready for dispatch to a
/// worker. Produced by [`RunRepository::list_dispatchable_workflow_tasks`].
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DispatchableWorkflowTask {
    /// Durable storage key for the owning run.
    pub run_key: RunKey,
    /// Task queue this task belongs to.
    pub queue: QueueKey,
    /// Monotonic sequence within the run's workflow
    /// task chain.
    pub logical_seq: tokeira_types::LogicalTaskSeq,
    /// Worker that holds sticky cache affinity, if any.
    pub sticky_preferred: Option<WorkerIdentity>,
    /// Fully resolved normal destination used when the sticky worker is absent.
    pub normal_queue: Option<QueueKey>,
    /// Schedule-to-start deadline of this pending sticky task.
    ///
    /// This derives from `PendingWorkflowTask`, not from the run's affinity.
    pub sticky_deadline: Option<OffsetDateTime>,
    /// Workflow Priority metadata used by runtime delivery policy.
    pub priority: Option<Priority>,
    /// Runtime-assigned delivery order, preserved across durable backlog parking.
    ///
    /// `None` means this is a fresh or recovery-derived publication and the
    /// receiving broker must assign an order.
    pub order: Option<DeliveryOrder>,
}

impl PartialEq for DispatchableWorkflowTask {
    fn eq(&self, other: &Self) -> bool {
        self.run_key == other.run_key
            && self.queue == other.queue
            && self.logical_seq == other.logical_seq
            && self.sticky_preferred == other.sticky_preferred
            && self.normal_queue == other.normal_queue
            && self.sticky_deadline == other.sticky_deadline
            && self.priority == other.priority
        // Delivery order is disposable queue policy, not logical task identity.
    }
}

/// Derive one workflow-task delivery envelope from committed run state.
///
/// The preferred sticky queue and normal fallback are disposable delivery
/// choices only. The pending task's own deadline is surfaced for timeout
/// fencing; no read mutates or expires the run's durable sticky affinity.
/// Recovery and legacy listings also deliver stored speculative tasks. Only
/// `derive_workflow_dispatch` excludes them from the durable dispatch table;
/// applying that exclusion here would strand work after losing the broker.
pub(crate) fn dispatchable_workflow_task(
    state: &WorkflowState,
) -> Option<DispatchableWorkflowTask> {
    if state.status != ExecutionStatus::Running {
        return None;
    }
    let pending = state.pending_workflow_task.as_ref()?;
    if pending.started_event_id.is_some() {
        return None;
    }

    let normal_queue = QueueKey {
        namespace_id: state.namespace_id,
        task_queue: state.task_queue.clone(),
        task_kind: TaskKind::Workflow,
        deployment: state.deployment.clone(),
        build_id: state.build_id.clone(),
    };
    let real_sticky = crate::workflow_dispatch::recoverable_sticky(state);
    let (queue, fallback, sticky_preferred, sticky_deadline) = if let Some(sticky) = real_sticky {
        (
            QueueKey {
                task_queue: sticky.sticky_queue.clone(),
                ..normal_queue.clone()
            },
            Some(normal_queue),
            Some(sticky.worker_identity.clone()),
            pending.schedule_to_start_deadline,
        )
    } else {
        (normal_queue, None, None, pending.schedule_to_start_deadline)
    };

    Some(DispatchableWorkflowTask {
        run_key: state.run_key,
        queue,
        logical_seq: pending.logical_seq,
        sticky_preferred,
        normal_queue: fallback,
        sticky_deadline,
        priority: state.priority.clone(),
        order: None,
    })
}

/// An activity task that is ready for dispatch to a
/// worker. Produced by [`RunRepository::list_due_dispatchable_activity_tasks`].
///
/// It carries no input or header. The start that delivers it reads them from the
/// activity's ActivityTaskScheduled event, `schedule_event_id`
/// (`activity-inputs-from-history`).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DispatchableActivityTask {
    /// Durable storage key for the owning run.
    pub run_key: RunKey,
    /// Task queue this activity is assigned to.
    pub queue: QueueKey,
    /// Application-level activity identifier.
    pub activity_id: String,
    /// History event id that scheduled this activity.
    pub schedule_event_id: i64,
    /// Current retry attempt (starts at 1).
    pub attempt: u32,
    /// Worker Deployment routing revision stamped when this activity was dispatched.
    ///
    /// Activity start compares this dispatch-time value against the live WFT
    /// target revision. Persisting the stamp keeps backlog replay from
    /// reinterpreting an old dispatch under a newer routing config.
    pub dispatch_revision: i64,
    /// Activity stamp captured when this task was dispatched.
    ///
    /// Activity start drops the task when this no longer equals the live
    /// activity stamp, fencing an offer that a later pause/unpause/reset/options
    /// update has superseded.
    pub stamp: u64,
    /// Effective Priority after field-wise workflow/activity inheritance.
    pub priority: Option<Priority>,
    /// Runtime-assigned delivery order, preserved across durable backlog parking.
    pub order: Option<DeliveryOrder>,
}

/// One due activity dispatch row: the deliverable task plus the durable
/// eligibility time the row was observed with.
///
/// `dispatch_at` completes the row-version identity reconciliation needs for
/// conditional stale cleanup; it is not part of the worker-facing task.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DueActivityDispatch {
    /// The deliverable task exactly as the broker would publish it.
    pub task: DispatchableActivityTask,
    /// The row's durable eligibility time at observation.
    pub dispatch_at: OffsetDateTime,
}

impl DueActivityDispatch {
    /// The exact row version this observation corresponds to, for
    /// [`RunRepository::delete_activity_dispatch_if_matches`].
    pub fn identity(&self) -> ActivityDispatchIdentity {
        ActivityDispatchIdentity {
            run_key: self.task.run_key,
            activity_id: self.task.activity_id.clone(),
            schedule_event_id: self.task.schedule_event_id,
            attempt: self.task.attempt,
            stamp: self.task.stamp,
            dispatch_revision: self.task.dispatch_revision,
            dispatch_at: self.dispatch_at,
        }
    }
}

/// The observed version of one activity dispatch row.
///
/// Every field participates in the conditional-delete comparison: a
/// retry/options/routing transition that replaces the row changes at least
/// one of them, so deleting "if matches" can never remove a newer live row.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ActivityDispatchIdentity {
    /// Durable storage key for the owning run.
    pub run_key: RunKey,
    /// Application-level activity identifier.
    pub activity_id: String,
    /// History event id that scheduled this activity.
    pub schedule_event_id: i64,
    /// Attempt the row was written for.
    pub attempt: u32,
    /// Activity stamp the row was written with.
    pub stamp: u64,
    /// Worker Deployment routing revision stamped on the row.
    pub dispatch_revision: i64,
    /// Durable eligibility time stamped on the row.
    pub dispatch_at: OffsetDateTime,
}

impl PartialEq for DispatchableActivityTask {
    fn eq(&self, other: &Self) -> bool {
        self.run_key == other.run_key
            && self.queue == other.queue
            && self.activity_id == other.activity_id
            && self.schedule_event_id == other.schedule_event_id
            && self.attempt == other.attempt
            && self.dispatch_revision == other.dispatch_revision
            && self.stamp == other.stamp
            && self.priority == other.priority
        // Delivery order is disposable queue policy, not logical task identity.
    }
}

/// Durable payload stored for one backlog task.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum BacklogPayload {
    /// Workflow backlog entry keyed by logical workflow-task sequence.
    Workflow {
        /// Monotonic workflow-task sequence.
        logical_seq: tokeira_types::LogicalTaskSeq,
    },
    /// Activity backlog entry carrying the activity's dispatch identity.
    Activity {
        /// Application-level activity identifier.
        activity_id: String,
        /// The position of the input in the stored layout. A new entry writes it
        /// empty, and an entry an earlier release wrote with an input still decodes:
        /// the input is dropped, and the start reads it from the scheduled event
        /// (`activity-inputs-from-history`).
        retired_input: RetiredField<Payloads>,
        /// History event id that scheduled this activity.
        schedule_event_id: i64,
        /// Current retry attempt.
        attempt: u32,
        /// Worker Deployment routing revision stamped when this activity was dispatched.
        ///
        /// Defaults to zero for backlog rows written before Worker Deployment
        /// routing began stamping activity tasks; zero can never be "ahead" of
        /// a real routing revision, so legacy entries do not spuriously start
        /// workflow deployment transitions.
        #[serde(default)]
        dispatch_revision: i64,
        /// Activity stamp captured when this task was dispatched, carried so a
        /// grace-demoted offer is still fenced at start against a superseding
        /// mutation. Defaults to zero for backlog rows written before stamping.
        #[serde(default)]
        stamp: u64,
    },
}

/// Reconstructible ordering assigned to one dispatch before it enters a broker.
///
/// This value is delivery policy, not workflow authority. Storage preserves and
/// indexes it but never chooses a priority band or advances a fairness frontier.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct DeliveryOrder {
    /// Effective priority band, where a lower value is served first.
    pub priority_key: i16,
    /// Weighted-fair scheduling pass within the priority band.
    pub fair_pass: i64,
    /// Stable FIFO tie assigned by the queue-home runtime.
    pub insertion_tie: u64,
}

impl Default for DeliveryOrder {
    fn default() -> Self {
        Self {
            priority_key: 3,
            fair_pass: 0,
            insertion_tie: 0,
        }
    }
}

/// A single entry in the durable dispatch backlog.
///
/// Retained for decoding and bounded disposal during the stopped-cluster cutover.
/// Runtime delivery uses canonical dispatch discovery and never writes this table.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BacklogEntry {
    /// Durable storage key for the owning run.
    pub run_key: RunKey,
    /// Task queue this entry targets.
    pub queue: QueueKey,
    /// Serialized task payload.
    pub payload: BacklogPayload,
    /// Effective task priority retained across broker demotion and rehydration.
    pub priority: Option<Priority>,
    /// Original broker publish time used for backlog age.
    pub scheduled_at: OffsetDateTime,
    /// Runtime-assigned delivery ordering retained by storage without reinterpretation.
    pub order: DeliveryOrder,
}

impl BacklogEntry {
    /// This entry's backlog identity: see [`BacklogIdentity`].
    pub(crate) fn identity(&self) -> BacklogIdentity {
        let task = match &self.payload {
            BacklogPayload::Workflow { logical_seq } => BacklogTask::Workflow(*logical_seq),
            BacklogPayload::Activity {
                activity_id,
                attempt,
                stamp,
                ..
            } => BacklogTask::Activity {
                activity_id: activity_id.clone(),
                attempt: *attempt,
                stamp: *stamp,
            },
        };
        BacklogIdentity {
            queue: self.queue.clone(),
            run_key: self.run_key,
            task,
        }
    }
}

/// What makes two backlog entries the same task: the queue, the run, and the logical
/// task. Delivery order, priority, timestamps and the rest of the payload are not part
/// of it.
///
/// DSQL derives a row's `key` from the same fields, so both stores agree on duplicates:
/// persisting an entry whose identity is already stored keeps the stored entry
/// (`runtime-durable-backlog` criterion 3.8).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct BacklogIdentity {
    queue: QueueKey,
    run_key: RunKey,
    task: BacklogTask,
}

/// The logical task inside a [`BacklogIdentity`].
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum BacklogTask {
    /// A workflow task, by its sequence.
    Workflow(tokeira_types::LogicalTaskSeq),
    /// An activity task, by its id, attempt and stamp.
    Activity {
        activity_id: String,
        attempt: u32,
        stamp: u64,
    },
}

/// Durable backlog observation for one effective priority band.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BacklogBandStats {
    /// Number of rows in the band.
    pub count: usize,
    /// Oldest original broker schedule time in the band.
    pub oldest_scheduled_at: OffsetDateTime,
}

/// Policy for handling a start-workflow request when
/// a current execution already exists for the same
/// `(namespace, workflow_id)`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum CurrentExecutionConflictPolicy {
    /// Reject the new start if an open execution
    /// already exists (default).
    #[default]
    Reject,
    /// Allow the new start only after the existing
    /// execution has closed.
    AllowAfterClose,
}

/// Whether the start of `proposed` is refused for `current`, the workflow's
/// current run in the committing transaction. Both stores ask this.
///
/// v1.32.0 refuses a new run while the workflow has any current run, open or
/// closed, except the closed run that the new one names as its predecessor
/// (`common/persistence/sql/execution.go:108-165 @ v1.32.0`). A start whose
/// caller looked at no run (`seen` is `None`) is refused only for an open one.
/// When no current run is recorded there is nothing to refuse for: the run that
/// the caller saw has been deleted, and a second look would find none.
pub(crate) fn current_run_refuses(
    seen: Option<CurrentRunSeen>,
    proposed: RunKey,
    current: RunKey,
    open: bool,
) -> bool {
    current != proposed && (open || seen.is_some_and(|seen| seen != CurrentRunSeen::Run(current)))
}

/// A timer whose `fire_at` deadline has been reached.
#[derive(Clone, Debug, PartialEq)]
pub struct DueTimer {
    /// Durable storage key for the owning run.
    pub run_key: RunKey,
    /// Application-level timer identifier.
    pub timer_id: String,
    /// The fire time the row was read with; with the run and timer id it
    /// names the exact row, so a conditional delete spares a replacement.
    pub fire_at: OffsetDateTime,
}

/// A look at a shard's timers.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct DueTimers {
    /// Those that are due, or a page of them.
    pub found: Vec<DueTimer>,
    /// When the first timer that isn't due yet comes due, if that is within [`LOOK_AHEAD`].
    /// Only a look that begins at the first timer asks for it.
    ///
    /// It can belong to a run that is still being written in parts. The look at that time
    /// then doesn't find it, because such a run's timers are left out until it is published.
    pub next: Option<OffsetDateTime>,
}

/// The last time that a look for what is due at `now` reports as that of the next work.
pub(crate) fn look_ahead(now: OffsetDateTime) -> OffsetDateTime {
    let ahead = time::Duration::try_from(LOOK_AHEAD);
    now.saturating_add(ahead.expect("a few minutes are in range"))
}

/// Sweep entry for reconstructing workflow timeout tracking
/// after shard acquisition.
#[derive(Clone, Debug, PartialEq)]
pub struct WorkflowTimeoutSweepEntry {
    /// Durable storage key for the run.
    pub run_key: RunKey,
    /// Maximum wall-clock time for the execution chain.
    pub workflow_execution_timeout: Option<time::Duration>,
    /// Maximum wall-clock time for a single run.
    pub workflow_run_timeout: Option<time::Duration>,
    /// When this run started.
    pub started_at: OffsetDateTime,
    /// First-workflow-task backoff, so the run-timeout anchor
    /// (`started_at + workflow_start_delay`) survives shard recovery.
    pub workflow_start_delay: Option<time::Duration>,
    /// When the first run in the chain started.
    pub first_run_started_at: Option<OffsetDateTime>,
    /// Whether the run has a retry policy configured.
    pub has_retry_policy: bool,
}

/// Sweep entry for reconstructing workflow-task timeout
/// tracking after shard acquisition.
#[derive(Clone, Debug, PartialEq)]
pub struct WftTimeoutSweepEntry {
    /// Durable storage key for the owning run.
    pub run_key: RunKey,
    /// Logical workflow-task sequence currently in progress.
    pub logical_seq: tokeira_types::LogicalTaskSeq,
    /// History event ID that recorded worker pickup.
    pub started_event_id: i64,
    /// Wall-clock time when the workflow task was started.
    pub started_at: time::OffsetDateTime,
    /// Timeout configured for this workflow task attempt.
    pub workflow_task_timeout: time::Duration,
}

/// Sweep entry for reconstructing activity timeout tracking
/// after shard acquisition.
#[derive(Clone, Debug, PartialEq)]
pub struct ActivitySweepEntry {
    /// Durable storage key for the owning run.
    pub run_key: RunKey,
    /// Application-level activity identifier.
    pub activity_id: String,
    /// History event ID of the schedule event.
    pub schedule_event_id: i64,
    /// Current retry attempt (1-based).
    pub attempt: u32,
    /// When the activity was originally scheduled.
    pub original_scheduled_at: OffsetDateTime,
    /// When the CURRENT attempt became (or becomes) dispatchable.
    ///
    /// The schedule-to-start anchor for retries: attempt N's
    /// schedule-to-start clock runs from its own dispatch time, not from the
    /// original schedule (`original_scheduled_at` stays the schedule-to-close
    /// anchor spanning the whole retry chain, retry.go:108-110 @ v1.32.0).
    pub current_attempt_scheduled_at: Option<OffsetDateTime>,
    /// When the activity was started (None if not yet
    /// started).
    pub started_at: Option<OffsetDateTime>,
    /// When the activity's progress was last recorded, which the Sweep
    /// restores into activity tracking (activity-heartbeat-time,
    /// Requirement 5.3).
    pub last_heartbeat_at: Option<OffsetDateTime>,
    /// Maximum time from schedule to completion.
    pub schedule_to_close_timeout: Option<time::Duration>,
    /// Maximum time from schedule to worker pickup.
    pub schedule_to_start_timeout: Option<time::Duration>,
    /// Maximum time from worker pickup to completion.
    pub start_to_close_timeout: Option<time::Duration>,
    /// Maximum time between heartbeats.
    pub heartbeat_timeout: Option<time::Duration>,
}

/// Sweep entry for reconstructing Nexus timeout tracking
/// after shard acquisition.
///
/// Only Nexus operations with at least one timeout configured
/// (schedule-to-close, schedule-to-start, or start-to-close)
/// are included — operations without any timeout do not need
/// timeout tracking reconstruction. The entry is a pure anchor:
/// the scanner reloads the durable `PendingNexusOperation` to
/// read the actual deadlines and the started state, so the
/// timeout values are intentionally not carried here.
#[derive(Clone, Debug, PartialEq)]
pub struct NexusSweepEntry {
    /// Durable storage key for the owning run.
    pub run_key: RunKey,
    /// Nexus operation identifier.
    pub operation_id: String,
    /// History event ID of the scheduled event.
    pub scheduled_event_id: i64,
    /// When the operation was scheduled.
    pub scheduled_at: OffsetDateTime,
}

/// One authoritative pending Nexus delivery available for exact-version backlog
/// reconstruction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReconstructibleNexusDelivery {
    /// Durable owner used for stable diagnostics and deduplication.
    pub run_key: RunKey,
    /// Operation identifier within the run.
    pub operation_id: String,
    /// Endpoint name resolved through runtime's current endpoint registry.
    pub endpoint: String,
    /// Effective Deployment Version from the committed run snapshot.
    pub version: WorkerDeploymentVersionRef,
}

/// Derive advisory Nexus backlog candidates from one committed run snapshot.
///
/// Scheduled work is included even when it may already be in flight: the sampler
/// deliberately prefers a conservative capacity hint after disposable broker loss.
/// Backing-off work appears only once its durable retry deadline is due.
/// A stopped delivery needs no worker capacity even though Describe still
/// shows the operation as pending.
#[must_use]
pub fn reconstructible_nexus_deliveries(
    state: &WorkflowState,
    now: OffsetDateTime,
) -> Vec<ReconstructibleNexusDelivery> {
    if !state.status.is_open() {
        return Vec::new();
    }
    let Some(version) = state.effective_deployment().cloned() else {
        return Vec::new();
    };

    state
        .pending_nexus_operations
        .values()
        .filter(|operation| !operation.delivery_stopped)
        .filter(|operation| {
            if !operation.started {
                return operation.next_attempt_at.is_none_or(|due| due <= now);
            }
            operation
                .cancellation
                .as_ref()
                .is_some_and(|cancellation| match cancellation.state {
                    NexusOperationCancellationState::Scheduled => true,
                    NexusOperationCancellationState::BackingOff => {
                        cancellation.next_attempt_at.is_some_and(|due| due <= now)
                    }
                    NexusOperationCancellationState::Unspecified
                    | NexusOperationCancellationState::Succeeded
                    | NexusOperationCancellationState::Failed => false,
                })
        })
        .map(|operation| ReconstructibleNexusDelivery {
            run_key: state.run_key,
            operation_id: operation.operation_id.clone(),
            endpoint: operation.endpoint.clone(),
            version: version.clone(),
        })
        .collect()
}

/// A *pending* (`Scheduled` or `BackingOff`) completion callback that the
/// completion-callback retry scanner must re-watch after a shard takeover. Produced by
/// [`recovery_entries`](crate::recovery_entries). Like
/// [`NexusSweepEntry`] this is only an index seed: the durable `CompletionCallback`
/// remains the authority for the callback's current state and `next_attempt_at`, re-read
/// at scan time. Both non-terminal states are included so a callback whose first attempt
/// was lost mid-flight (process crash after `Scheduled` committed but before the attempt
/// was recorded) is re-driven on recovery — mirroring v1.32.0's `RegenerateTasks`, which
/// re-issues an invocation task for `CALLBACK_STATE_SCHEDULED` and a backoff task for
/// `CALLBACK_STATE_BACKING_OFF` (`components/callbacks/statemachine.go:76-96 @ v1.32.0`).
#[derive(Clone, Debug, PartialEq)]
pub struct CompletionCallbackSweepEntry {
    /// Durable storage key for the owning run.
    pub run_key: RunKey,
    /// Index into the run's `completion_callbacks`.
    pub callback_index: usize,
}

pub fn workflow_is_open_and_pinned_to_version(
    state: &WorkflowState,
    namespace_id: NamespaceId,
    version: &WorkerDeploymentVersionKey,
) -> bool {
    if !state.status.is_open() || state.namespace_id != namespace_id {
        return false;
    }
    state.effective_behavior() == VersioningBehavior::Pinned
        && state.effective_deployment().is_some_and(|effective| {
            effective.deployment_name == version.deployment_name.0
                && effective.build_id == version.build_id.0
        })
}

/// Whether a drainage check must take the run in a row for one that is open and pinned
/// to `version`. `state_data` is what the row holds, or `None` if the run was deleted
/// since the check read the row.
///
/// A run that can't be read may be such a run, and a version is never called drained in
/// doubt. So the version stays DRAINING, and the log names the run that keeps it there.
/// The same holds for a state of another namespace than its row's, `namespace_id`: a run
/// never changes its namespace, so the state isn't the one that this run had.
/// v1.32.0 also logs a failed check and leaves the version as it is
/// (`refreshDrainageInfo` in
/// `service/worker/workerdeployment/version_workflow.go @ v1.32.0`).
#[cfg(any(feature = "dsql", feature = "test-support"))]
pub(crate) fn may_be_open_and_pinned_to_version(
    run_key: RunKey,
    state_data: Result<Option<Vec<u8>>>,
    namespace_id: NamespaceId,
    version: &WorkerDeploymentVersionKey,
) -> Result<bool> {
    let pinned = row_state(run_key, state_data).and_then(|state| {
        let Some(state) = state else {
            return Ok(false);
        };
        RunDecodeError::unless(
            state.namespace_id == namespace_id,
            run_key,
            "its state belongs to another namespace",
        )?;
        Ok(workflow_is_open_and_pinned_to_version(
            &state,
            namespace_id,
            version,
        ))
    });
    match pinned {
        Ok(pinned) => Ok(pinned),
        Err(error) if skip_unreadable_run(run_key, "drainage check", &error) => Ok(true),
        Err(error) => Err(error),
    }
}

/// The projection log as projectors see it (`projection-passes`).
///
/// Every commit adds a complete post-transition visibility image of its run, and
/// nothing rewrites one. A projector reads a partition a page at a time, in
/// `(run_key, transition_seq)` order, and deletes exactly the images it read once
/// their runs' visibility rows are at least as new. Run keys are hashes, so
/// commits arrive in no key order: a reader holds its position for one pass only,
/// and the next pass starts at the head again, where any late image waits.
#[async_trait]
pub trait ProjectionLog: Send + Sync {
    /// Read at most `limit` images of the partition after `after`, or from its head
    /// when `after` is `None`, in `(run_key, transition_seq)` order.
    async fn read_page(
        &self,
        partition_id: u32,
        fanout: u16,
        after: Option<ProjectionImageKey>,
        limit: usize,
    ) -> Result<ProjectionPage>;

    /// Delete exactly the named images of the partition, and return how many went.
    /// A key that is already gone deletes nothing.
    ///
    /// The in-memory store keeps the latest image of a run whose stored state is
    /// unseeded, whatever it is asked: that image seeds the run's accumulator at its
    /// next load (`projection-passes` criterion 2.4). On DSQL the load seeds from the
    /// newer of the image and the applied visibility value instead.
    async fn delete_images(
        &self,
        partition_id: u32,
        fanout: u16,
        keys: &[ProjectionImageKey],
    ) -> Result<u64>;
}

/// One row in the projection log, grouping all
/// projection ops from a single transition.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ProjectionContext {
    /// Execution archetype for the shared visibility row.
    ///
    /// Workflow transitions use [`ArchetypeId::WORKFLOW`]. CHASM components use
    /// registry-assigned non-zero ids so the projection plane never relies on a
    /// nullable workflow discriminator.
    #[serde(default = "workflow_archetype_id")]
    pub archetype_id: ArchetypeId,
    /// Namespace owning the workflow execution.
    pub namespace_id: NamespaceId,
    /// Generic business identifier for the archetype.
    ///
    /// This mirrors `workflow_id` for workflow records. Activity and other
    /// CHASM archetypes use their own stable execution id here, allowing the
    /// shared current table to serve heterogeneous list/count APIs.
    #[serde(default)]
    pub business_id: String,
    /// Projection producer authority fence.
    ///
    /// The existing workflow producer starts at zero. A future authority
    /// migration must bump this value so stale producers cannot overwrite rows
    /// from the new owner of the same execution.
    #[serde(default)]
    pub authority_epoch: i64,
    /// Generic status keyword interpreted by the row's archetype.
    #[serde(default)]
    pub status_keyword: String,
    /// Generic open/closed/deleted lifecycle discriminator.
    #[serde(default = "open_lifecycle_state")]
    pub lifecycle_state: VisibilityLifecycleState,
    /// Workflow identifier visible to operators and SDKs.
    pub workflow_id: WorkflowId,
    /// Run identifier visible through the Temporal compatibility surface.
    pub run_id: RunId,
    /// Workflow type used by visibility filters and aggregations.
    pub workflow_type: WorkflowType,
    /// Primary workflow task queue at the time of the transition.
    pub task_queue: TaskQueueName,
    /// Execution status after the transition.
    pub execution_status: ExecutionStatus,
    /// Workflow start timestamp.
    pub start_time: OffsetDateTime,
    /// Last-update timestamp represented by this projection context.
    #[serde(default = "unix_epoch")]
    pub update_time: OffsetDateTime,
    /// Scheduled execution timestamp when distinct from start time.
    pub execution_time: Option<OffsetDateTime>,
    /// Close timestamp for terminal transitions.
    pub close_time: Option<OffsetDateTime>,
    /// Durable history length after the transition.
    pub history_length: i64,
    /// Closed-run duration in nanoseconds, matching Temporal's integer
    /// visibility representation of `ExecutionDuration`.
    #[serde(default)]
    pub execution_duration: Option<i64>,
    /// Number of state transitions after this transition.
    pub state_transition_count: i64,
    /// Generic transition counter for archetype-neutral visibility.
    #[serde(default)]
    pub transition_count: i64,
    /// Persisted History Size after the transition: the store's own encoded
    /// bytes of every committed history batch, maintained at commit and shared
    /// with `DescribeWorkflowExecution` and the continue-as-new advice.
    #[serde(default)]
    pub history_size_bytes: i64,
    /// Parent workflow ID for child executions.
    #[serde(default)]
    pub parent_workflow_id: Option<WorkflowId>,
    /// Parent run ID for child executions.
    #[serde(default)]
    pub parent_run_id: Option<RunId>,
    /// Canonical root workflow ID for this execution.
    #[serde(default)]
    pub root_workflow_id: Option<WorkflowId>,
    /// Canonical root run ID for this execution.
    #[serde(default)]
    pub root_run_id: Option<RunId>,
    /// Search-attribute generation pointer for snapshot application.
    #[serde(default)]
    pub search_attr_generation: u64,
    /// Full memo image after the transition.
    ///
    /// The old projection contract emitted incremental memo patches. Snapshots
    /// carry the complete image so applying a later version does not depend on
    /// seeing every earlier delta in order.
    #[serde(default)]
    pub memo: Memo,
    /// Full search-attribute image after the transition.
    ///
    /// The sink writes this image as one generation. That makes projection
    /// retries and out-of-order delivery idempotent because the newest snapshot
    /// replaces the visible generation instead of incrementally folding patches.
    #[serde(default)]
    pub search_attributes: SearchAttributes,
}

fn workflow_archetype_id() -> ArchetypeId {
    ArchetypeId::WORKFLOW
}

fn open_lifecycle_state() -> VisibilityLifecycleState {
    VisibilityLifecycleState::Open
}

fn unix_epoch() -> OffsetDateTime {
    OffsetDateTime::UNIX_EPOCH
}

/// Invalid projection readiness or inconsistent legacy seed data.
#[derive(Debug, Error)]
pub(crate) enum ProjectionAccumulatorError {
    /// A commit bypassed the load boundary that seeds legacy state.
    #[error("run {} has an unseeded projection accumulator; load it through the repository before committing", run_key.0)]
    Unseeded { run_key: RunKey },
    /// The image cannot belong to the same storage snapshot as this run.
    #[error("invalid projection accumulator seed for run {}: {defect}", run_key.0)]
    InvalidSeed {
        run_key: RunKey,
        defect: &'static str,
    },
}

/// Prepare the complete image a commit writes, from its local state copy.
///
/// The kernel's workflow task completions keep the run's used-versions list, and
/// the image only copies it: `TemporalUsedWorkerDeploymentVersions` is the list
/// while it isn't empty, and nothing adds the attribute while it is
/// (`used-deployment-versions` criterion 2.5). No client can set the attribute, so
/// a run's own search attributes never hold it. An unseeded run is refused before
/// anything is written.
///
/// A store outside this crate that applies its images through the projection sink
/// itself builds them here too, so that the same state gives the same record.
pub fn prepare_workflow_projection(
    state: &WorkflowState,
    history_size_bytes: i64,
) -> Result<ProjectionContext> {
    let used_versions = state.used_worker_deployment_versions.as_ref().ok_or(
        ProjectionAccumulatorError::Unseeded {
            run_key: state.run_key,
        },
    )?;
    let mut context = projection_context(
        state,
        if state.status.is_open() {
            VisibilityLifecycleState::Open
        } else {
            VisibilityLifecycleState::Closed
        },
        state.closed_at.unwrap_or(state.started_at),
        false,
        history_size_bytes,
    )?;
    if !used_versions.is_empty() {
        context.search_attributes.0.insert(
            "TemporalUsedWorkerDeploymentVersions".to_owned(),
            SearchAttrValue::KeywordList(used_versions.clone()),
        );
    }
    Ok(context)
}

/// Seed only an unseeded local copy, validating the image before marking it ready.
///
/// Callers must read state and image in one snapshot. Older images are legitimate
/// predecessors; an image ahead of the state indicates corruption, not an empty seed.
pub(crate) fn seed_workflow_projection_accumulator(
    state: &mut WorkflowState,
    previous: Option<&ProjectionRecord>,
) -> Result<()> {
    if state.used_worker_deployment_versions.is_some() {
        return Ok(());
    }
    let mut versions = Vec::new();
    if let Some(record) = previous {
        reject_seed_defect(state, seed_image_defect(state, record))?;
        if let Some(SearchAttrValue::KeywordList(values)) = record
            .context
            .search_attributes
            .0
            .get("TemporalUsedWorkerDeploymentVersions")
        {
            versions.clone_from(values);
        }
    }
    state.used_worker_deployment_versions = Some(versions);
    Ok(())
}

/// A run's applied `TemporalUsedWorkerDeploymentVersions` value, from its visibility
/// row, read in the same snapshot as its state.
#[cfg(any(feature = "dsql", test))]
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct AppliedProjectionSeed {
    pub(crate) workflow_id: WorkflowId,
    pub(crate) run_id: RunId,
    pub(crate) authority_epoch: i64,
    pub(crate) transition_seq: TransitionSeq,
    /// The applied attribute, or `None` when the row carries none.
    pub(crate) versions: Option<SearchAttrValue>,
}

/// Seed only an unseeded local copy from the newer of its latest image and its
/// applied value (`projection-passes` criterion 2.4).
///
/// Once the projector deletes a run's applied images, its visibility row is the
/// durable copy of the newest one's list: an image goes only after the row is at
/// least as new as it, and the visibility store keeps keyword lists verbatim. An
/// image left under an earlier partition count is never deleted, so taking the
/// newer of the two stops it seeding once the run's newest image is gone. Both are
/// validated as an image always was.
#[cfg(any(feature = "dsql", test))]
pub(crate) fn seed_workflow_projection_accumulator_from_newer(
    state: &mut WorkflowState,
    image: Option<&ProjectionRecord>,
    applied: Option<&AppliedProjectionSeed>,
) -> Result<()> {
    if state.used_worker_deployment_versions.is_some() {
        return Ok(());
    }
    let Some(applied) = applied else {
        return seed_workflow_projection_accumulator(state, image);
    };
    let defect = if applied.workflow_id != state.workflow_id || applied.run_id != state.run_id {
        Some("visibility row belongs to another run")
    } else if applied.transition_seq > state.transition_seq {
        Some("visibility row sequence is newer than the loaded state")
    } else {
        None
    };
    reject_seed_defect(state, defect)?;
    if let Some(record) = image {
        reject_seed_defect(state, seed_image_defect(state, record))?;
        if (record.context.authority_epoch, record.transition_seq)
            >= (applied.authority_epoch, applied.transition_seq)
        {
            return seed_workflow_projection_accumulator(state, image);
        }
    }
    let versions = match &applied.versions {
        Some(SearchAttrValue::KeywordList(values)) => values.clone(),
        _ => Vec::new(),
    };
    state.used_worker_deployment_versions = Some(versions);
    Ok(())
}

fn seed_image_defect(state: &WorkflowState, record: &ProjectionRecord) -> Option<&'static str> {
    if record.run_key != state.run_key
        || record.context.namespace_id != state.namespace_id
        || record.context.workflow_id != state.workflow_id
        || record.context.run_id != state.run_id
    {
        Some("image belongs to another run")
    } else if record.transition_seq > state.transition_seq {
        Some("image sequence is newer than the loaded state")
    } else {
        None
    }
}

fn reject_seed_defect(state: &WorkflowState, defect: Option<&'static str>) -> Result<()> {
    match defect {
        Some(defect) => Err(ProjectionAccumulatorError::InvalidSeed {
            run_key: state.run_key,
            defect,
        }
        .into()),
        None => Ok(()),
    }
}

/// Build the non-queryable high-water visibility image for a deleted run.
///
/// Identity and ordering fields survive so an older delayed projection cannot
/// recreate the row. User memo and search attributes are deliberately erased.
pub(crate) fn deleted_workflow_projection_context(
    state: &WorkflowState,
    deleted_at: OffsetDateTime,
    history_size_bytes: i64,
) -> Result<ProjectionContext> {
    projection_context(
        state,
        VisibilityLifecycleState::Deleted,
        deleted_at,
        true,
        history_size_bytes,
    )
}

fn projection_context(
    state: &WorkflowState,
    lifecycle_state: VisibilityLifecycleState,
    update_time: OffsetDateTime,
    redact_user_data: bool,
    history_size_bytes: i64,
) -> Result<ProjectionContext> {
    let transition_count = i64::try_from(state.transition_seq.0).map_err(|_| {
        anyhow!(
            "workflow transition sequence {} exceeds visibility i64 range",
            state.transition_seq.0
        )
    })?;
    let execution_duration = state
        .closed_at
        .map(|closed_at| (closed_at - state.started_at).whole_nanoseconds() as i64);
    let search_attributes = if redact_user_data {
        SearchAttributes::default()
    } else {
        let mut search_attributes = state.search_attributes.clone();
        crate::reported_problems::apply_reported_problem_search_attribute(
            &mut search_attributes,
            crate::reported_problems::reported_problem_from_state(state),
        );
        if let Some(info) = state.versioning_info.as_ref() {
            let mut build_ids = info.build_id_search_attributes.clone();
            build_ids.retain(|value| !value.starts_with("pinned:"));
            if state.effective_behavior() == VersioningBehavior::Pinned
                && let Some(version) = state.effective_deployment()
                && !version.deployment_name.is_empty()
                && !version.build_id.is_empty()
            {
                // v1.32.0 replaces any prior pinned reachability tag with the
                // effective pinned version and puts it first
                // (`addBuildIdToLoadedSearchAttribute`,
                // mutable_state_impl.go @ v1.32.0). This is visibility state,
                // so deriving it here avoids mutating authoritative history.
                build_ids.insert(
                    0,
                    format!("pinned:{}:{}", version.deployment_name, version.build_id),
                );
            }
            if !build_ids.is_empty() {
                // BuildIds is server-managed visibility state, not a user SA and
                // not part of continue-as-new inheritance. Project it from the
                // history-derived per-run summary (`updateBuildIdsAndDeploymentSearchAttributes`,
                // mutable_state_impl.go @ v1.32.0).
                search_attributes.0.insert(
                    "BuildIds".to_owned(),
                    SearchAttrValue::KeywordList(build_ids),
                );
            }
        }
        // Visibility uses the override target or the reported version, never
        // a pending transition. An unversioned worker can still report a name
        // when there is no versioning record to project.
        // service/history/workflow/mutable_state_impl.go:4061-4066,9665-9702 @ v1.32.0
        let info = state.versioning_info.as_ref();
        let version = state
            .versioning_override()
            .and_then(VersioningOverride::target)
            .or_else(|| info.and_then(|info| info.deployment_version.as_ref()));
        let deployment = version
            .map(|version| version.deployment_name.as_str())
            .or(state.worker_deployment_name.as_deref());
        if let Some(deployment) = deployment.filter(|value| !value.is_empty()) {
            search_attributes.0.insert(
                "TemporalWorkerDeployment".to_owned(),
                SearchAttrValue::Keyword(deployment.to_owned()),
            );
        }
        if let Some(version) = version
            .filter(|version| !version.deployment_name.is_empty() && !version.build_id.is_empty())
        {
            search_attributes.0.insert(
                "TemporalWorkerDeploymentVersion".to_owned(),
                SearchAttrValue::Keyword(format!(
                    "{}:{}",
                    version.deployment_name, version.build_id
                )),
            );
        }
        let behavior = info.and_then(|info| match info.versioning_override.as_ref() {
            Some(VersioningOverride::Pinned { .. } | VersioningOverride::OneTime { .. }) => {
                Some("Pinned")
            }
            // An unknown pin has no target or deprecated behavior to index.
            Some(VersioningOverride::PinnedUnrecognised { .. }) => None,
            Some(VersioningOverride::AutoUpgrade) => Some("AutoUpgrade"),
            None => match info.behavior {
                VersioningBehavior::Pinned => Some("Pinned"),
                VersioningBehavior::AutoUpgrade => Some("AutoUpgrade"),
                VersioningBehavior::Unspecified => None,
            },
        });
        if let Some(behavior) = behavior {
            search_attributes.0.insert(
                "TemporalWorkflowVersioningBehavior".to_owned(),
                SearchAttrValue::Keyword(behavior.to_owned()),
            );
        }
        let mut pause_entries = Vec::new();
        if let Some(pause) = state.pause_info.as_ref() {
            pause_entries.push(format!("Workflow:{}", state.workflow_id.0));
            if !pause.reason.is_empty() {
                pause_entries.push(format!("Reason:{}", pause.reason));
            }
        }
        let paused_activity_types = state
            .activities
            .values()
            .filter(|activity| activity.pause_info.is_some())
            .map(|activity| activity.activity_type.as_str())
            .collect::<BTreeSet<_>>();
        pause_entries.extend(
            paused_activity_types
                .into_iter()
                .map(|activity_type| format!("property:activityType={activity_type}")),
        );
        if !pause_entries.is_empty() {
            // Temporal regenerates this server-managed KeywordList from the
            // current workflow/activity pause state on every mutation; batch
            // activity operations discover targets through the same visibility
            // attribute (`buildTemporalPauseInfoEntries`,
            // mutable_state_impl.go:6955-6999 @ v1.32.0).
            search_attributes.0.insert(
                "TemporalPauseInfo".to_owned(),
                SearchAttrValue::KeywordList(pause_entries),
            );
        } else {
            search_attributes.0.remove("TemporalPauseInfo");
        }
        if state.external_payload_count > 0 {
            search_attributes.0.insert(
                "TemporalExternalPayloadCount".to_owned(),
                SearchAttrValue::Int(state.external_payload_count),
            );
            search_attributes.0.insert(
                "TemporalExternalPayloadSizeBytes".to_owned(),
                SearchAttrValue::Int(state.external_payload_size_bytes),
            );
        }
        search_attributes
    };

    Ok(ProjectionContext {
        archetype_id: ArchetypeId::WORKFLOW,
        namespace_id: state.namespace_id,
        business_id: state.workflow_id.0.clone(),
        // The workflow producer does not yet carry a namespace failover
        // version. Transition sequence therefore remains its monotonic fence.
        authority_epoch: 0,
        status_keyword: format!("{:?}", state.status),
        lifecycle_state,
        workflow_id: state.workflow_id.clone(),
        run_id: state.run_id,
        workflow_type: state.workflow_type.clone(),
        task_queue: state.task_queue.clone(),
        execution_status: state.status,
        start_time: state.started_at,
        update_time,
        // v1.32.0 derives ExecutionTime from start plus first-WFT backoff
        // (`mutable_state_impl.go:3061 @ v1.32.0`).
        execution_time: Some(state.started_at + state.workflow_start_delay.unwrap_or_default()),
        close_time: state.closed_at,
        history_length: state.last_event_id,
        execution_duration,
        state_transition_count: transition_count,
        transition_count,
        // The persisted History Size at this transition, so the visibility
        // attribute equals what the workflow was told and what Describe reports.
        history_size_bytes,
        parent_workflow_id: state.parent_workflow_id.clone(),
        parent_run_id: state.parent_run_id,
        root_workflow_id: state
            .root_workflow_id
            .clone()
            .or_else(|| Some(state.workflow_id.clone())),
        root_run_id: state.root_run_id.or(Some(state.run_id)),
        search_attr_generation: state.transition_seq.0,
        memo: if redact_user_data {
            Memo::default()
        } else {
            state.memo.clone()
        },
        search_attributes,
    })
}

/// One row in the projection log, carrying the complete visibility image for a transition.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ProjectionRecord {
    /// Hash-based partition for fan-out distribution.
    pub partition_id: u32,
    /// Fanout factor (typically 1 for the dev store).
    pub fanout: u16,
    /// Durable storage key for the source run.
    pub run_key: RunKey,
    /// Transition that produced this snapshot.
    pub transition_seq: tokeira_types::TransitionSeq,
    /// Execution metadata snapshot for visibility sinks.
    ///
    /// Projection consumers intentionally receive a full post-transition image
    /// rather than kernel delta operations. That makes the visibility plane
    /// idempotent under retry and out-of-order delivery: newer versions replace
    /// older images instead of replaying a partial patch stream.
    pub context: ProjectionContext,
}

impl ProjectionRecord {
    /// The image's place in its partition of the projection log.
    pub fn key(&self) -> ProjectionImageKey {
        ProjectionImageKey {
            run_key: self.run_key,
            transition_seq: self.transition_seq,
        }
    }
}

/// An image's place in its partition of the projection log, which orders images by
/// run key, then by transition.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ProjectionImageKey {
    /// The run the image belongs to.
    pub run_key: RunKey,
    /// The transition that produced the image.
    pub transition_seq: tokeira_types::TransitionSeq,
}

/// A page of one partition's images, returned by [`ProjectionLog::read_page`].
#[derive(Clone, Debug, PartialEq)]
pub struct ProjectionPage {
    /// The images, in `(run_key, transition_seq)` order.
    pub images: Vec<ProjectionRecord>,
    /// When the page's oldest image was written, where the log records it: DSQL's
    /// `created_at`. The in-memory log records no time.
    pub oldest_written_at: Option<time::OffsetDateTime>,
}

/// Lease repository for shard or bundle ownership.
///
/// Leases are epoch-fenced: a successful acquire or
/// renew returns the current epoch, and a stale epoch
/// causes rejection. See the
/// [storage docs](../../docs/crates/storage.md) for
/// the fenced-lease model.
#[async_trait]
pub trait LeaseRepository: Send + Sync {
    /// Publish prepared migrations before the first shard moves. A wrapper
    /// must forward this step so a backend can fence previous writers.
    async fn prepare_to_take(&self) -> Result<()>;

    /// Duration granted by a successful acquire or renewal. `None` denotes a
    /// non-expiring local lease, as in the memory backend. Runtime admission may
    /// use the request start plus this duration as a conservative local deadline.
    ///
    /// Required, with no default, because the runtime is usually built on a
    /// wrapper around the backend rather than on the backend itself. A default
    /// `None` let a wrapper that forgot to forward this silently turn an
    /// expiring lease into a non-expiring one: the fence still refused the
    /// lapsed owner's writes, but the owner kept starting commits past its
    /// lease, and on DSQL each fenced commit that lands first aborts the
    /// takeover's. Every implementer, wrapper or backend, states its answer.
    fn bundle_lease_duration(&self) -> Option<time::Duration>;

    /// Attempt to acquire ownership of `bundle`.
    ///
    /// Returns [`LeaseOutcome::Acquired`] on success,
    /// or [`LeaseOutcome::Rejected`] if another owner
    /// already holds the lease.
    async fn try_acquire_bundle(
        &self,
        bundle: ShardId,
        owner: String,
        node_endpoint: String,
    ) -> Result<LeaseOutcome>;
    /// Renew an existing lease for `bundle` at the
    /// given `epoch`. Fails if the epoch is stale.
    ///
    /// `deadline` is when the lease the caller holds ends. A backend that
    /// shares a pool of connections waits for one until then, because giving
    /// up earlier would lose the shard while there was still time to keep it.
    /// Once the store has been asked, it has
    /// [`RENEWAL_ANSWER`](crate::lease::RENEWAL_ANSWER) to answer, and a
    /// renewal without an answer fails with
    /// [`RenewalUnanswered`](crate::lease::RenewalUnanswered), so that the
    /// caller can ask again while the lease lasts.
    ///
    /// `None` states no deadline, and the renewal then gives up as soon as the
    /// backend's other operations would. A backend without connections has
    /// none to wait for.
    async fn renew_bundle(
        &self,
        bundle: ShardId,
        owner: String,
        epoch: ShardEpoch,
        node_endpoint: String,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<LeaseOutcome>;

    /// List all bundle leases known to the repository.
    async fn list_bundle_leases(&self) -> Result<Vec<BundleLease>>;

    /// Release ownership with epoch-checked compare-and-swap semantics.
    async fn relinquish_bundle(
        &self,
        bundle: ShardId,
        owner: String,
        epoch: ShardEpoch,
    ) -> Result<LeaseOutcome>;
}

/// Current persisted bundle lease row.
#[derive(Clone, Debug, PartialEq)]
pub struct BundleLease {
    /// The shard whose writes this lease fences.
    pub bundle_id: ShardId,
    /// Even a free lease can name an owner. Use [`Self::is_free`] for placement.
    pub owner_node_id: Option<String>,
    /// Changes of ownership invalidate writes under earlier epochs.
    pub epoch: ShardEpoch,
    /// Real expiry, from `held_until` when present and `lease_expiry` otherwise.
    pub lease_until: OffsetDateTime,
    /// Minimum data version for a take. Unversioned rows read as zero.
    pub data_version: DataVersion,
    /// A missing endpoint never supplies a route.
    pub node_endpoint: Option<String>,
}

impl BundleLease {
    /// Whether the lease records a version that excludes unversioned nodes.
    pub fn is_marked(&self) -> bool {
        self.data_version != DataVersion::default()
    }

    /// A release is explicit. A lapsed holder can still renew until a take
    /// changes its epoch, so placement must not infer release from its clock.
    pub fn is_free(&self) -> bool {
        self.owner_node_id.is_none() || self.lease_until == crate::lease::FREE_SINCE
    }
}

/// What an attempt to record the finished upgrade found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FinishWrite {
    /// This caller's write set the time.
    Recorded,
    /// It was set before, and stays as it was.
    AlreadyFinished,
}

/// Repository for controller coordination state.
///
/// Check [`UpgradeRows::prepared`] with [`Self::upgrade_rows`] before
/// calling [`Self::record_sighting`], [`Self::clear_take_failures`] or
/// [`Self::forget_old_sightings`]. All three need the prepared tables.
#[async_trait]
pub trait ControlRepository: Send + Sync {
    /// Read leases and upgrade progress at one store time, including before preparation.
    async fn upgrade_rows(&self) -> Result<UpgradeRows>;

    /// The same exclusion as the placement snapshot, including the wait
    /// after expiry. A node needs only these two rows after an upgrade.
    async fn placement_claim(&self) -> Result<Option<ClaimHolder>> {
        Ok(self.upgrade_rows().await?.claim)
    }

    /// Whether the upgrade to this release's data version or to a later one is finished, as
    /// [`UpgradeRows::finished`] says. A process running alone needs nothing else of the
    /// snapshot, which grows with the shards. The migrations must be prepared.
    async fn upgrade_finished(&self) -> Result<bool> {
        Ok(self.upgrade_rows().await?.finished)
    }

    /// Record the end of the upgrade to this release's data version once.
    /// A controller must first satisfy [`crate::finish_wait`], its startup
    /// delay, a minute of uninterrupted shard service and its local contact check. A process running alone must hold
    /// its claim and have every shard marked and serving. Retrying after
    /// a lost reply preserves the first time, whoever recorded it.
    async fn record_upgrade_finished(&self) -> Result<FinishWrite>;

    /// Replace absolute capacity and commit failures even when a newer stream won.
    /// Serialize each stream's reports in order, including retries. Within a
    /// stream the latest heartbeat time survives, but the last write replaces
    /// the offers and free places even when it carries an older heartbeat.
    /// An older node has no stream number. Allow 500 ms of variation when
    /// dating one heartbeat. Further behind the latest contact, a close
    /// is refused and a refresh preserves the stored stream flag.
    async fn record_sighting(
        &self,
        sighting: &NodeSighting,
        failures: &[FailedTake],
    ) -> Result<SightingWrite>;

    /// A report of service clears failures only while the reporting node owns the lease.
    /// Repeat if a concurrent failure still appears in the next snapshot.
    async fn clear_take_failures(&self, shard: ShardId, owner: IncarnationId) -> Result<()>;

    /// Retire silent nodes separately so competing cleanups cannot abort an offer.
    async fn forget_old_sightings(&self) -> Result<()>;

    /// Advance the singleton routing generation row with CAS protection.
    async fn advance_generation(
        &self,
        expected: GenerationCounter,
    ) -> Result<GenerationAdvanceResult>;

    /// Read the current routing generation.
    async fn current_generation(&self) -> Result<GenerationCounter>;
}

/// Result of a generation-counter CAS attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GenerationAdvanceResult {
    Advanced(GenerationCounter),
    Conflict(GenerationCounter),
}

/// Outcome of a lease acquire or renew attempt.
#[derive(Clone, Debug, PartialEq)]
pub enum LeaseOutcome {
    /// Lease successfully acquired at this epoch.
    Acquired { epoch: ShardEpoch },
    /// Lease successfully renewed at this epoch.
    Renewed { epoch: ShardEpoch },
    /// Lease is held by another owner; includes the
    /// current owner and epoch for diagnostics.
    Rejected {
        current_owner: String,
        current_epoch: ShardEpoch,
    },
}

/// What a storage operation is for, which decides whose turn it is when every
/// connection the node holds is in use.
///
/// No connection belongs to a class: an operation of any class takes a free
/// connection at once. Only when none is free do operations wait, each in its
/// class's line, and the classes then take turns at each connection that frees,
/// in the order below. `Projection` sits out every second round while others
/// wait.
///
/// A call that a client waits for takes only `Read` and `Commit`.
///
/// See [060-connection-management](../../docs/architecture/060-connection-management.md).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DbClass {
    /// Keeping what this node owns: shard leases and the owner claim, which end
    /// if their renewal waits too long, and the cluster's generation and schema.
    Control,
    /// Writes that a client waits for: a run's transition, an activity's
    /// visibility row, a deletion, a registration.
    Commit,
    /// Reads that a client waits for: a run, its history, a list or a count.
    Read,
    /// The projectors and the scan that repairs missed visibility rows. No client
    /// waits for them, and what they have not applied yet stays in their log.
    Projection,
    /// Work of the node's own: recovering a shard, delivering a closed run's
    /// effects to other runs, and deleting what has expired.
    Maintenance,
}

/// Connection admission shared by repository implementations.
///
/// The in-memory director returns a no-op permit. The DSQL director enforces
/// class admission and checks out a reservoir connection; its associated permit
/// owns that connection until drop.
#[async_trait]
pub trait ConnectionDirector: Send + Sync {
    /// Permit type returned by this director.
    type Permit: Send;

    /// Acquire a connection permit for the given work
    /// class. Blocks until a permit is available.
    async fn acquire(&self, class: DbClass) -> Result<Self::Permit>;
}

/// No-op connection permit used by the in-memory director.
///
/// It retains the work class for the shared repository interface but owns no
/// connection. DSQL uses its own permit type to hold the checked-out session
/// and release its admission budget on drop.
#[derive(Debug)]
pub struct DbPermit {
    /// The work class this permit was issued for.
    pub class: DbClass,
}

/// The future a forwarding commit method returns: the inner method's boxed
/// future, not a future of its own that awaits it. A debug build gives every
/// forwarding future a polling frame that copies the transitions, so each layer
/// of `Arc` or of forwarding would add one such frame to every commit's stack.
pub(crate) type ForwardedCommit<'a, T> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<T>> + Send + 'a>>;

#[async_trait]
impl<T> RunRepository for std::sync::Arc<T>
where
    T: RunRepository + ?Sized,
{
    #[cfg(feature = "test-support")]
    async fn witness_participants(
        &self,
        target: &crate::test_hooks::RunWriteTarget,
    ) -> Option<Vec<RunKey>> {
        (**self).witness_participants(target).await
    }

    async fn read_history_to_end(
        &self,
        run_key: RunKey,
        after_event_id: i64,
    ) -> Result<Vec<HistoryEvent>> {
        (**self).read_history_to_end(run_key, after_event_id).await
    }

    async fn read_attributed_history_to_end(
        &self,
        run_key: RunKey,
        after_event_id: i64,
    ) -> Result<Vec<AttributedHistoryEvent>> {
        (**self)
            .read_attributed_history_to_end(run_key, after_event_id)
            .await
    }

    async fn has_deployment_task_queue_pressure(
        &self,
        namespace_id: NamespaceId,
        version: &WorkerDeploymentVersionKey,
        task_queue: &VersionTaskQueue,
        rate_window_start: OffsetDateTime,
    ) -> Result<bool> {
        (**self)
            .has_deployment_task_queue_pressure(
                namespace_id,
                version,
                task_queue,
                rate_window_start,
            )
            .await
    }

    fn commit_concurrency_ceiling(&self) -> Option<usize> {
        (**self).commit_concurrency_ceiling()
    }

    fn wakes(&self) -> Arc<StoreWakes> {
        (**self).wakes()
    }

    async fn read_published_preparations(
        &self,
        home: tokeira_types::ShardId,
        bound: crate::ScanBound<uuid::Uuid>,
        after: Option<uuid::Uuid>,
        limit: usize,
    ) -> anyhow::Result<crate::OutboundPage<uuid::Uuid, crate::PreparationToken>> {
        (**self)
            .read_published_preparations(home, bound, after, limit)
            .await
    }

    async fn complete_run_preparation(
        &self,
        token: crate::PreparationToken,
        fence: crate::WriteFence,
    ) -> anyhow::Result<bool> {
        (**self).complete_run_preparation(token, fence).await
    }

    fn commit_successor_fallback<'life0, 'async_trait>(
        &'life0 self,
        run: tokeira_types::RunKey,
        closing: tokeira_kernel::Transition,
        start: Box<tokeira_kernel::StartRequest>,
        fence: crate::WriteFence,
    ) -> ForwardedCommit<'async_trait, crate::CommitResult>
    where
        'life0: 'async_trait,
        Self: 'async_trait,
    {
        (**self).commit_successor_fallback(run, closing, start, fence)
    }

    async fn find_run_preparation(
        &self,
        request_key: &str,
    ) -> Result<Option<crate::PreparationToken>> {
        (**self).find_run_preparation(request_key).await
    }

    async fn prepare_run_publication(
        &self,
        preparation: Box<crate::RunPreparation>,
        fence: WriteFence,
    ) -> Result<crate::PreparationToken> {
        (**self).prepare_run_publication(preparation, fence).await
    }

    async fn publish_prepared_run(
        &self,
        token: crate::PreparationToken,
        fence: WriteFence,
    ) -> Result<crate::PublicationResult> {
        (**self).publish_prepared_run(token, fence).await
    }

    async fn abandon_prepared_run(
        &self,
        token: crate::PreparationToken,
        fence: WriteFence,
    ) -> Result<bool> {
        (**self).abandon_prepared_run(token, fence).await
    }

    async fn read_operation_page(
        &self,
        home: tokeira_types::ShardId,
        kind: tokeira_kernel::OperationKind,
        bound: crate::ScanBound<tokeira_kernel::OperationKey>,
        after: Option<tokeira_kernel::OperationKey>,
        limit: usize,
    ) -> anyhow::Result<crate::OutboundPage<tokeira_kernel::OperationKey, crate::OperationRow>>
    {
        (**self)
            .read_operation_page(home, kind, bound, after, limit)
            .await
    }
    async fn read_intent_page(
        &self,
        home: tokeira_types::ShardId,
        bound: crate::ScanBound<crate::IntentKey>,
        after: Option<crate::IntentKey>,
        limit: usize,
    ) -> anyhow::Result<crate::OutboundPage<crate::IntentKey, crate::IntentDescriptor>> {
        (**self).read_intent_page(home, bound, after, limit).await
    }
    async fn load_intent(&self, key: crate::IntentKey) -> anyhow::Result<Option<crate::IntentRow>> {
        (**self).load_intent(key).await
    }
    async fn reconcile_outbound_run(
        &self,
        home: tokeira_types::ShardId,
        run: tokeira_types::RunKey,
        fence: crate::WriteFence,
    ) -> anyhow::Result<()> {
        (**self).reconcile_outbound_run(home, run, fence).await
    }
    async fn expand_close_batch(
        &self,
        key: crate::IntentKey,
        fence: crate::WriteFence,
    ) -> anyhow::Result<bool> {
        (**self).expand_close_batch(key, fence).await
    }
    async fn retire_intent(
        &self,
        proof: crate::IntentRetirement,
        fence: crate::WriteFence,
    ) -> anyhow::Result<bool> {
        (**self).retire_intent(proof, fence).await
    }
    async fn load_outbound_source(
        &self,
        run: tokeira_types::RunKey,
    ) -> anyhow::Result<tokeira_kernel::LoadedRun> {
        (**self).load_outbound_source(run).await
    }

    fn commit_outbound_transition<'life0, 'async_trait>(
        &'life0 self,
        run: tokeira_types::RunKey,
        transition: tokeira_kernel::Transition,
        guard: crate::DeliveryGuard,
        source_fence: crate::WriteFence,
        fence: crate::WriteFence,
    ) -> ForwardedCommit<'async_trait, crate::CommitResult>
    where
        'life0: 'async_trait,
        Self: 'async_trait,
    {
        (**self).commit_outbound_transition(run, transition, guard, source_fence, fence)
    }

    fn commit_transition_pair<'life0, 'async_trait>(
        &'life0 self,
        run_key: RunKey,
        closing: Transition,
        successor_run_key: RunKey,
        successor: Transition,
        fence: WriteFence,
    ) -> ForwardedCommit<'async_trait, PairCommitResult>
    where
        'life0: 'async_trait,
        Self: 'async_trait,
    {
        (**self).commit_transition_pair(run_key, closing, successor_run_key, successor, fence)
    }
    fn commit_outbound_transition_pair<'life0, 'async_trait>(
        &'life0 self,
        run_key: RunKey,
        closing: Transition,
        successor_run_key: RunKey,
        successor: Transition,
        guard: crate::DeliveryGuard,
        source_fence: WriteFence,
        fence: WriteFence,
    ) -> ForwardedCommit<'async_trait, PairCommitResult>
    where
        'life0: 'async_trait,
        Self: 'async_trait,
    {
        (**self).commit_outbound_transition_pair(
            run_key,
            closing,
            successor_run_key,
            successor,
            guard,
            source_fence,
            fence,
        )
    }
    fn recovery_is_empty(&self) -> bool {
        (**self).recovery_is_empty()
    }

    async fn resolve_execution(&self, execution: &ExecutionRef) -> Result<Option<RunKey>> {
        (**self).resolve_execution(execution).await
    }

    async fn find_latest_run(
        &self,
        namespace_id: NamespaceId,
        workflow_id: &WorkflowId,
    ) -> Result<Option<RunKey>> {
        (**self).find_latest_run(namespace_id, workflow_id).await
    }

    async fn lookup_run(
        &self,
        namespace_id: NamespaceId,
        workflow_id: &WorkflowId,
        run_id: Option<RunId>,
    ) -> Result<Option<RunLookup>> {
        (**self).lookup_run(namespace_id, workflow_id, run_id).await
    }

    async fn list_runs_for_namespace(&self, namespace_id: NamespaceId) -> Result<Vec<RunKey>> {
        (**self).list_runs_for_namespace(namespace_id).await
    }

    async fn load_run(&self, run_key: RunKey) -> Result<LoadedRun> {
        (**self).load_run(run_key).await
    }

    async fn load_run_identity(
        &self,
        run_key: RunKey,
    ) -> Result<Option<(NamespaceId, WorkflowId)>> {
        (**self).load_run_identity(run_key).await
    }

    async fn validate_activity_start_observation(
        &self,
        observed: &WorkflowState,
        activity_id: &str,
        home: ShardId,
        fence: WriteFence,
    ) -> Result<bool> {
        (**self)
            .validate_activity_start_observation(observed, activity_id, home, fence)
            .await
    }

    async fn load_run_with_stats(&self, run_key: RunKey) -> Result<(LoadedRun, RunHistoryStats)> {
        (**self).load_run_with_stats(run_key).await
    }

    async fn read_history(
        &self,
        run_key: RunKey,
        after_event_id: i64,
        limit: usize,
    ) -> Result<Vec<HistoryEvent>> {
        (**self).read_history(run_key, after_event_id, limit).await
    }

    async fn history_event_sequence(
        &self,
        run_key: RunKey,
        event_id: i64,
    ) -> Result<Option<tokeira_types::TransitionSeq>> {
        (**self).history_event_sequence(run_key, event_id).await
    }

    async fn read_history_event(
        &self,
        run_key: RunKey,
        event_id: i64,
    ) -> Result<Option<HistoryEvent>> {
        (**self).read_history_event(run_key, event_id).await
    }

    async fn read_history_batch(
        &self,
        run_key: RunKey,
        event_id: i64,
    ) -> Result<Vec<HistoryEvent>> {
        (**self).read_history_batch(run_key, event_id).await
    }

    async fn read_attributed_history(
        &self,
        run_key: RunKey,
        after_event_id: i64,
        limit: usize,
    ) -> Result<Vec<AttributedHistoryEvent>> {
        (**self)
            .read_attributed_history(run_key, after_event_id, limit)
            .await
    }

    async fn lookup_request_dedupe(
        &self,
        execution: &ExecutionRef,
        request_id: &RequestId,
    ) -> Result<Option<RequestRecord>> {
        (**self).lookup_request_dedupe(execution, request_id).await
    }

    async fn read_transition_audit(&self, run_key: RunKey) -> Result<Vec<TransitionAuditRecord>> {
        (**self).read_transition_audit(run_key).await
    }

    async fn has_open_pinned_workflows(
        &self,
        namespace_id: NamespaceId,
        version: &WorkerDeploymentVersionKey,
    ) -> Result<bool> {
        (**self)
            .has_open_pinned_workflows(namespace_id, version)
            .await
    }

    async fn create_workflow_rule(
        &self,
        namespace_id: NamespaceId,
        rule: WorkflowRuleRecord,
        max_rules: usize,
    ) -> Result<WorkflowRuleCreateResult> {
        (**self)
            .create_workflow_rule(namespace_id, rule, max_rules)
            .await
    }

    async fn get_workflow_rule(
        &self,
        namespace_id: NamespaceId,
        rule_id: &str,
    ) -> Result<Option<WorkflowRuleRecord>> {
        (**self).get_workflow_rule(namespace_id, rule_id).await
    }

    async fn delete_workflow_rule(
        &self,
        namespace_id: NamespaceId,
        rule_id: &str,
    ) -> Result<WorkflowRuleDeleteResult> {
        (**self).delete_workflow_rule(namespace_id, rule_id).await
    }

    async fn list_workflow_rules(
        &self,
        namespace_id: NamespaceId,
    ) -> Result<Vec<WorkflowRuleRecord>> {
        (**self).list_workflow_rules(namespace_id).await
    }

    async fn commit_transition(
        &self,
        run_key: RunKey,
        transition: Transition,
        fence: WriteFence,
    ) -> Result<CommitResult> {
        (**self).commit_transition(run_key, transition, fence).await
    }

    fn commit_transition_for_bundle<'life0, 'async_trait>(
        &'life0 self,
        run_key: RunKey,
        execution_home_bundle: ShardId,
        transition: Transition,
        fence: WriteFence,
    ) -> ForwardedCommit<'async_trait, CommitResult>
    where
        'life0: 'async_trait,
        Self: 'async_trait,
    {
        (**self).commit_transition_for_bundle(run_key, execution_home_bundle, transition, fence)
    }

    async fn delete_run_for_bundle(
        &self,
        run_key: RunKey,
        execution_home_bundle: ShardId,
        request: DeleteRunRequest,
        fence: WriteFence,
    ) -> Result<DeleteRunResult> {
        (**self)
            .delete_run_for_bundle(run_key, execution_home_bundle, request, fence)
            .await
    }

    async fn materialize_reset_successor(
        &self,
        base_run_key: RunKey,
        fork_event_id: i64,
        successor_run_id: RunId,
        expected_current: Option<RunKey>,
        fence: WriteFence,
    ) -> Result<()> {
        (**self)
            .materialize_reset_successor(
                base_run_key,
                fork_event_id,
                successor_run_id,
                expected_current,
                fence,
            )
            .await
    }

    async fn abandon_materialization(&self, run_key: RunKey, fence: WriteFence) -> Result<()> {
        (**self).abandon_materialization(run_key, fence).await
    }

    async fn purge_run(&self, run_key: RunKey) -> Result<()> {
        (**self).purge_run(run_key).await
    }

    async fn list_run_bulk_writes(
        &self,
        shard_id: ShardId,
        after: Option<RunKey>,
        limit: usize,
    ) -> Result<Vec<RunBulkWrite>> {
        (**self).list_run_bulk_writes(shard_id, after, limit).await
    }

    async fn list_dispatchable_workflow_tasks(
        &self,
        queue: &QueueKey,
        limit: usize,
    ) -> Result<Vec<DispatchableWorkflowTask>> {
        (**self)
            .list_dispatchable_workflow_tasks(queue, limit)
            .await
    }

    async fn reconcile_workflow_dispatch_run(
        &self,
        home: ShardId,
        run_key: RunKey,
        fence: WriteFence,
    ) -> Result<()> {
        self.as_ref()
            .reconcile_workflow_dispatch_run(home, run_key, fence)
            .await
    }

    async fn reconcile_activity_dispatch_page(
        &self,
        home: ShardId,
        run_key: RunKey,
        after: Option<crate::ActivityRepairCursor>,
        fence: WriteFence,
    ) -> Result<crate::ActivityRepairPage> {
        self.as_ref()
            .reconcile_activity_dispatch_page(home, run_key, after, fence)
            .await
    }

    /// Read one fixed-cutoff queue-family page without claiming or mutating work.
    /// Per-row payload errors retain their position; SQL/key errors fail the page.
    async fn list_activity_dispatch_page(
        &self,
        range: &crate::ActivityDiscoveryRange,
        cutoff: time::OffsetDateTime,
        after: Option<crate::ActivityDispatchPosition>,
        limit: std::num::NonZeroU32,
    ) -> Result<crate::ActivityDispatchPage> {
        (**self)
            .list_activity_dispatch_page(range, cutoff, after, limit)
            .await
    }

    /// Enumerate every physical activity slot for a home, including legacy/orphan rows.
    async fn list_activity_dispatch_home_page(
        &self,
        home: tokeira_types::ShardId,
        after: Option<crate::ActivityHomePosition>,
        limit: std::num::NonZeroU32,
    ) -> Result<crate::ActivityHomePage> {
        (**self)
            .list_activity_dispatch_home_page(home, after, limit)
            .await
    }

    async fn list_workflow_dispatch_page(
        &self,
        range: &WorkflowDiscoveryRange,
        after: Option<WorkflowDispatchPosition>,
        limit: std::num::NonZeroU32,
    ) -> Result<WorkflowDispatchPage> {
        (**self)
            .list_workflow_dispatch_page(range, after, limit)
            .await
    }

    async fn list_workflow_dispatch_for_home(
        &self,
        home: ShardId,
        after: Option<RunKey>,
        limit: std::num::NonZeroU32,
    ) -> Result<Vec<RunKey>> {
        (**self)
            .list_workflow_dispatch_for_home(home, after, limit)
            .await
    }

    async fn list_sticky_workflow_dispatch(
        &self,
        home: ShardId,
        after: Option<RunKey>,
        limit: std::num::NonZeroU32,
    ) -> Result<crate::StickyWorkflowDispatchPage> {
        (**self)
            .list_sticky_workflow_dispatch(home, after, limit)
            .await
    }

    async fn list_due_dispatchable_activity_tasks(
        &self,
        queue: &QueueKey,
        now: OffsetDateTime,
        limit: usize,
    ) -> Result<Vec<DispatchableActivityTask>> {
        (**self)
            .list_due_dispatchable_activity_tasks(queue, now, limit)
            .await
    }

    async fn list_all_dispatchable_activity_tasks(
        &self,
        queue: &QueueKey,
        limit: usize,
    ) -> Result<Vec<DispatchableActivityTask>> {
        (**self)
            .list_all_dispatchable_activity_tasks(queue, limit)
            .await
    }

    async fn delete_activity_dispatch_if_matches(
        &self,
        candidate: &ActivityDispatchIdentity,
    ) -> Result<bool> {
        (**self)
            .delete_activity_dispatch_if_matches(candidate)
            .await
    }

    async fn persist_to_backlog(
        &self,
        entries: Vec<BacklogEntry>,
    ) -> std::result::Result<(), BacklogPersistError> {
        (**self).persist_to_backlog(entries).await
    }

    async fn drain_backlog(&self, queue: &QueueKey, limit: usize) -> Result<Vec<BacklogEntry>> {
        (**self).drain_backlog(queue, limit).await
    }

    async fn dispose_workflow_backlog_page(
        &self,
        after: Option<Uuid>,
    ) -> Result<crate::WorkflowBacklogDisposal> {
        (**self).dispose_workflow_backlog_page(after).await
    }

    async fn backlog_stats_by_priority(
        &self,
        queue: &QueueKey,
    ) -> Result<BTreeMap<i16, BacklogBandStats>> {
        (**self).backlog_stats_by_priority(queue).await
    }

    async fn list_versioned_backlog_queue_keys(&self) -> Result<Vec<QueueKey>> {
        (**self).list_versioned_backlog_queue_keys().await
    }

    async fn list_due_timers(&self, now: OffsetDateTime, limit: usize) -> Result<Vec<DueTimer>> {
        (**self).list_due_timers(now, limit).await
    }

    async fn list_recovery_candidates_for_shard(
        &self,
        shard_id: ShardId,
        cursor: Option<&RecoveryCursor>,
        limit: usize,
    ) -> Result<RecoveryPage> {
        (**self)
            .list_recovery_candidates_for_shard(shard_id, cursor, limit)
            .await
    }

    async fn list_due_dispatchable_activity_tasks_for_shard(
        &self,
        shard_id: ShardId,
        now: OffsetDateTime,
        after: Option<&DueActivityDispatch>,
        limit: usize,
    ) -> Result<Vec<DueActivityDispatch>> {
        (**self)
            .list_due_dispatchable_activity_tasks_for_shard(shard_id, now, after, limit)
            .await
    }

    async fn list_due_timers_for_shard(
        &self,
        shard_id: ShardId,
        now: OffsetDateTime,
        after: Option<&DueTimer>,
        limit: usize,
    ) -> Result<DueTimers> {
        (**self)
            .list_due_timers_for_shard(shard_id, now, after, limit)
            .await
    }

    async fn delete_due_timer_if_matches(
        &self,
        timer: &DueTimer,
        reason: StaleTimer,
    ) -> Result<bool> {
        (**self).delete_due_timer_if_matches(timer, reason).await
    }
}

#[async_trait]
impl<T> WorkerDeploymentRepository for std::sync::Arc<T>
where
    T: WorkerDeploymentRepository + ?Sized,
{
    async fn load_deployment(&self, key: &DeploymentKey) -> Result<Option<StoredWorkerDeployment>> {
        (**self).load_deployment(key).await
    }

    async fn put_deployment(
        &self,
        record: StoredWorkerDeployment,
        expected: Option<ConflictToken>,
    ) -> Result<DeploymentCasResult> {
        (**self).put_deployment(record, expected).await
    }

    async fn delete_deployment(
        &self,
        key: &DeploymentKey,
        expected: ConflictToken,
    ) -> Result<DeploymentCasResult> {
        (**self).delete_deployment(key, expected).await
    }

    async fn list_deployments(
        &self,
        namespace_id: NamespaceId,
        after: Option<&DeploymentName>,
        limit: usize,
    ) -> Result<Vec<StoredWorkerDeployment>> {
        (**self).list_deployments(namespace_id, after, limit).await
    }

    async fn count_deployments(&self, namespace_id: NamespaceId, limit: usize) -> Result<usize> {
        (**self).count_deployments(namespace_id, limit).await
    }

    async fn list_all_for_namespace(
        &self,
        namespace_id: NamespaceId,
    ) -> Result<Vec<StoredWorkerDeployment>> {
        (**self).list_all_for_namespace(namespace_id).await
    }
}

#[async_trait]
impl<T> ProjectionLog for std::sync::Arc<T>
where
    T: ProjectionLog + ?Sized,
{
    async fn read_page(
        &self,
        partition_id: u32,
        fanout: u16,
        after: Option<ProjectionImageKey>,
        limit: usize,
    ) -> Result<ProjectionPage> {
        (**self).read_page(partition_id, fanout, after, limit).await
    }

    async fn delete_images(
        &self,
        partition_id: u32,
        fanout: u16,
        keys: &[ProjectionImageKey],
    ) -> Result<u64> {
        (**self).delete_images(partition_id, fanout, keys).await
    }
}

#[async_trait]
impl<T> LeaseRepository for std::sync::Arc<T>
where
    T: LeaseRepository + ?Sized,
{
    async fn prepare_to_take(&self) -> Result<()> {
        self.as_ref().prepare_to_take().await
    }

    fn bundle_lease_duration(&self) -> Option<time::Duration> {
        self.as_ref().bundle_lease_duration()
    }

    async fn try_acquire_bundle(
        &self,
        bundle: ShardId,
        owner: String,
        node_endpoint: String,
    ) -> Result<LeaseOutcome> {
        (**self)
            .try_acquire_bundle(bundle, owner, node_endpoint)
            .await
    }

    async fn renew_bundle(
        &self,
        bundle: ShardId,
        owner: String,
        epoch: ShardEpoch,
        node_endpoint: String,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<LeaseOutcome> {
        (**self)
            .renew_bundle(bundle, owner, epoch, node_endpoint, deadline)
            .await
    }

    async fn list_bundle_leases(&self) -> Result<Vec<BundleLease>> {
        (**self).list_bundle_leases().await
    }

    async fn relinquish_bundle(
        &self,
        bundle: ShardId,
        owner: String,
        epoch: ShardEpoch,
    ) -> Result<LeaseOutcome> {
        (**self).relinquish_bundle(bundle, owner, epoch).await
    }
}

#[async_trait]
impl<T> ControlRepository for std::sync::Arc<T>
where
    T: ControlRepository + ?Sized,
{
    async fn upgrade_rows(&self) -> Result<UpgradeRows> {
        (**self).upgrade_rows().await
    }

    async fn placement_claim(&self) -> Result<Option<ClaimHolder>> {
        (**self).placement_claim().await
    }

    async fn upgrade_finished(&self) -> Result<bool> {
        (**self).upgrade_finished().await
    }

    async fn record_upgrade_finished(&self) -> Result<FinishWrite> {
        (**self).record_upgrade_finished().await
    }

    async fn record_sighting(
        &self,
        sighting: &NodeSighting,
        failures: &[FailedTake],
    ) -> Result<SightingWrite> {
        (**self).record_sighting(sighting, failures).await
    }

    async fn clear_take_failures(&self, shard: ShardId, owner: IncarnationId) -> Result<()> {
        (**self).clear_take_failures(shard, owner).await
    }

    async fn forget_old_sightings(&self) -> Result<()> {
        (**self).forget_old_sightings().await
    }

    async fn advance_generation(
        &self,
        expected: GenerationCounter,
    ) -> Result<GenerationAdvanceResult> {
        (**self).advance_generation(expected).await
    }

    async fn current_generation(&self) -> Result<GenerationCounter> {
        (**self).current_generation().await
    }
}

#[async_trait]
impl<T> ConnectionDirector for std::sync::Arc<T>
where
    T: ConnectionDirector + ?Sized,
{
    type Permit = T::Permit;

    async fn acquire(&self, class: DbClass) -> Result<Self::Permit> {
        (**self).acquire(class).await
    }
}
