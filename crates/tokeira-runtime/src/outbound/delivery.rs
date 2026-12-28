//! Reference-only destination admission shared by local and authenticated peer
//! delivery. Transport observations never retire work or authorize source writes.

use std::{collections::BTreeSet, sync::Arc};

use anyhow::Result;
use async_trait::async_trait;
use tokeira_storage::{DeliveryGuard, RequestRecord, RunRepository, WriteFence};
use tokeira_types::{
    ExecutionRef, NamespaceId, RequestId, RunId, RunKey, ShardId, TransitionSeq, WorkflowId,
};
use tokio::sync::watch;
use tonic::Code;

use crate::signal_limits::signal_record_id;

/// Narrow phase selector; each phase has one persisted source recipe.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeliveryPhase {
    /// Create the run selected by the committed child seed.
    ChildStart,
    /// Apply the accepted TerminateIfRunning policy before child creation.
    ChildReplace,
    /// Release the confirmed child's first task.
    ChildRelease,
    /// Deliver an initiated external signal or cancellation.
    External,
    /// Apply one committed parent-close action.
    ParentClose,
    /// Resolve the exact parent initiation from a terminal child.
    ChildResult,
    /// Execute the scheduled system operation at its workflow's home.
    SystemNexus {
        /// Stable for retransmissions of one invocation, fresh on rediscovery.
        call_id: uuid::Uuid,
    },
}

impl DeliveryPhase {
    /// Each system invocation gets a new identity. Transport resends reuse it.
    pub fn system_call_id(self) -> Option<uuid::Uuid> {
        match self {
            Self::SystemNexus { call_id } => Some(call_id),
            _ => None,
        }
    }
}

/// A service answer, kept separate from a peer transport failure. The
/// caller's clock and operation deadline determine whether it can retry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SystemNexusFailure {
    /// History service status, before applying the operation retry policy.
    pub code: Code,
    /// Typed service error including its Temporal error name.
    pub message: String,
    /// Only a system-wide limit permits a throttled history client retry
    /// (common/util.go:204-209,338-345 @ v1.32.0).
    pub system_resource_exhausted: bool,
}

impl SystemNexusFailure {
    /// Classify the history service code before considering the caller's
    /// deadline (common/util.go:766-790 @ v1.32.0).
    pub fn retryable(&self) -> bool {
        matches!(
            self.code,
            Code::Cancelled
                | Code::Unknown
                | Code::Unavailable
                | Code::DeadlineExceeded
                | Code::ResourceExhausted
                | Code::Aborted
                | Code::Internal
        )
    }
}

/// A successful read returned a record that cannot prove this request.
/// Keep it distinct from a failed read so the source can charge the refusal
/// to the attempt and the receiver cannot mistake corruption for absence.
#[derive(Debug, thiserror::Error)]
#[error("system Nexus request identity mismatch")]
pub(crate) struct SystemRequestMismatch;

/// Temporal recognizes a signal by request id on the selected running
/// execution, even if a client sent it first. The origin answers a separate
/// question, whether this attempt committed an effect under its source guard
/// (service/history/api/signalwithstartworkflow/signal_with_start_workflow.go:41-66,333-339 @ v1.32.0).
///
/// When a client had already used the operation's id for another kind of request to
/// the run, the operation's signal has a record of its own there
/// (`crate::signal_limits::signal_record_id`), and that record is the answer. An
/// operation never needs one beside a record that carries an origin, because that
/// record is an operation's own.
pub(crate) async fn system_request_record<R: RunRepository>(
    repo: &R,
    namespace_id: NamespaceId,
    workflow_id: &WorkflowId,
    request_id: &RequestId,
) -> Result<Option<RequestRecord>> {
    let execution = ExecutionRef {
        namespace_id,
        workflow_id: workflow_id.clone(),
        run_id: None,
    };
    let Some(record) = identified_record(repo, &execution, request_id).await? else {
        return Ok(None);
    };
    if record.outbound_origin.is_some() {
        return Ok(Some(record));
    }
    let own = signal_record_id(record.run_key, request_id);
    let signal = identified_record(repo, &execution, &own).await?;
    Ok(Some(signal.unwrap_or(record)))
}

/// The record of `request_id`, refused unless it is about what was asked for.
async fn identified_record<R: RunRepository>(
    repo: &R,
    execution: &ExecutionRef,
    request_id: &RequestId,
) -> Result<Option<RequestRecord>> {
    let record = repo.lookup_request_dedupe(execution, request_id).await?;
    if let Some(record) = &record {
        anyhow::ensure!(
            record.namespace_id == execution.namespace_id
                && record.workflow_id == execution.workflow_id
                && &record.request_id == request_id
                && record.first_seen_transition_seq.0 > 0,
            SystemRequestMismatch
        );
    }
    Ok(record)
}

/// An applied effect must carry this pending attempt's source guard.
/// The origin alone cannot distinguish two calls on the same attempt.
pub(crate) fn committed_by_attempt(record: &RequestRecord, authority: DeliveryGuard) -> bool {
    record
        .outbound_origin
        .is_some_and(|origin| Some(origin.incarnation) == authority.operation())
}

/// A failed save re-executes the invocation and may need another new run
/// (components/nexusoperations/executors.go:411-423 and
/// service/history/api/signalwithstartworkflow/signal_with_start_workflow.go:41-75,86-96 @ v1.32.0).
/// Bind the proposal to the committed operation and a fresh call UUID so
/// only retransmissions of the same call contend for the same start.
/// The operation UUID stays the signal request id across all calls.
pub(crate) fn system_run_id(
    operation_id: &str,
    attempt: u32,
    call_id: uuid::Uuid,
) -> Result<RunId> {
    let id = operation_id.parse::<uuid::Uuid>()?;
    Ok(RunId(tokeira_types::dsql_spread_uuid(&[
        b"system-nexus-run",
        id.as_bytes(),
        &attempt.to_be_bytes(),
        call_id.as_bytes(),
    ])))
}

/// Authority passed only to the handler of a hydrated system operation.
/// The proposed run is fixed even when policy selects an existing execution.
#[derive(Debug)]
pub struct SystemNexusDelivery {
    pub(crate) proposed: RunKey,
    pub(crate) run_id: RunId,
    pub(crate) request_id: RequestId,
    pub(crate) submission: crate::lane::OutboundSubmission,
}

/// Bounded identifiers pointing at committed authority. No workflow payload or
/// caller-authored command may cross the internal delivery endpoint.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutboundDeliveryReference {
    /// Exact operation incarnation or immutable close intent.
    pub authority: DeliveryGuard,
    /// Original source lease, rechecked inside the destination transaction.
    pub source_fence: WriteFence,
    /// Phase must agree with the stored operation/intent kind.
    pub phase: DeliveryPhase,
    /// Selected destination; hydration verifies its identity and relationship.
    pub destination: RunKey,
    /// Placement hint, checked against the hydrated identity.
    pub destination_home: ShardId,
    /// The receiver must know every form of this release that the recipe
    /// holds. An owner that still runs 0.9.1 would do the work without them,
    /// and the loss would stay. The flag travels as a phase number that such
    /// an owner declines before it reads or writes anything. A receiver of
    /// this release does the same work with it and without it. Only a child's
    /// start, its replacement, its result, and an external signal or
    /// cancellation can carry it.
    pub exact: bool,
}

/// Definitive external-operation refusals; transport failures are never causes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OutboundTerminalCause {
    /// The selected execution does not exist.
    MissingExecution,
    /// A signal selected a closed execution.
    ClosedExecution,
    /// The target has reached its accepted signal limit.
    SignalLimit,
}

/// Small peer response, verified by the source before resolving its obligation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OutboundDeliveryOutcome {
    /// Destination transaction committed against the supplied source authority.
    Applied {
        /// Execution identity, checked against the selected destination.
        run_id: RunId,
        /// Committed destination sequence, checked against reloaded state.
        seq: TransitionSeq,
    },
    /// The target verified the selected request under both delivery fences.
    DuplicateVerified {
        /// Execution that already holds this request id.
        run_id: RunId,
        /// A sequence at which the execution held the id: the first one, unless
        /// the execution holds it without a request record.
        seq: TransitionSeq,
    },
    /// System service error to classify on the caller, independently of transport.
    SystemFailure(SystemNexusFailure),
    /// A typed, phase-specific destination refusal.
    Terminal(OutboundTerminalCause),
    /// The committed reference no longer describes pending work.
    Obsolete,
    /// Placement or acquisition changed; rediscover before retrying.
    NotOwner,
    /// No definitive outcome; the durable source obligation remains pending.
    Retryable,
    /// The owner didn't know the phase of an exact reference, so it runs an
    /// older release. It did nothing. The transport concludes this from the
    /// refusal, and no receiver sends it.
    OlderReceiver,
}

/// The work waits for its shard to move, and is never refused for this reason.
/// The driver retries it as it does any failure, so the obligation stays
/// stored until an owner of this release takes it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error(
    "the owner of shard {} runs an older release and can't take this work without a loss; \
     it is tried again when the shard has moved", .0.0
)]
pub(crate) struct ReceiverIsOlder(pub(crate) ShardId);

/// Which shard a failed delivery waits for. Its owner couldn't be reached or had
/// given the shard up, couldn't read what the sender stored, or runs an older
/// release. All of that can end when the shard moves.
///
/// It is context on the error, so whoever asks the error for its own type still
/// finds it. Only a delivery to another node gets it: a failure of this node has
/// nothing to do with where the shards are.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the delivery to shard {} failed", .0.0)]
pub(crate) struct WaitsForShard(pub(crate) ShardId);

impl WaitsForShard {
    pub(crate) fn after(self, error: impl Into<anyhow::Error>) -> anyhow::Error {
        error.into().context(self)
    }
}

/// What has to happen before work can go out that a node of 0.9.1 would alter
/// or refuse for good.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum UpgradeWait {
    /// This shard moves to this release.
    Shard(ShardId),
    /// The upgrade ends. For work that doesn't say which shard it needs, or that
    /// any older node would refuse.
    Finish,
}

/// The shards that have yet to move to this release, or `None` while no upgrade
/// is known.
///
/// Work that waits for one of them can't be done before it has moved, and its
/// tries lie up to 64 seconds apart by then. Whoever follows the upgrade says
/// here what it has seen. The outbound driver then tries that work at once when
/// a shard has left the set. A Nexus callback that an older node would alter or
/// refuse isn't even tried before that.
///
/// Clones share one set. Without anybody who sets it, the driver goes by its
/// ordinary waits, and no callback is kept back.
#[derive(Clone, Debug, Default)]
pub struct UnmovedShards(Arc<watch::Sender<Option<BTreeSet<ShardId>>>>);

impl UnmovedShards {
    /// Replace the set. A shard that has just lost its older owner still belongs
    /// to it until its next owner has it: between the two nobody takes the work.
    /// `None` says that the upgrade is finished.
    pub fn set(&self, shards: Option<BTreeSet<ShardId>>) {
        self.0.send_if_modified(|known| {
            let news = *known != shards;
            *known = shards;
            news
        });
    }

    /// The set as it was last given.
    #[must_use]
    pub fn get(&self) -> Option<BTreeSet<ShardId>> {
        self.0.borrow().clone()
    }

    /// Whether what `wait` names is still to come. Without a known upgrade
    /// nothing is.
    pub(crate) fn awaits(&self, wait: UpgradeWait) -> bool {
        self.0.borrow().as_ref().is_some_and(|unmoved| match wait {
            UpgradeWait::Shard(shard) => unmoved.contains(&shard),
            UpgradeWait::Finish => true,
        })
    }

    pub(crate) fn subscribe(&self) -> watch::Receiver<Option<BTreeSet<ShardId>>> {
        self.0.subscribe()
    }
}

/// Bounded transport installed only by peer-enabled bootstrap. Implementations
/// route from current placement and never forward receiver-supplied URLs.
#[async_trait]
pub trait OutboundDeliveryTransport: Send + Sync + std::fmt::Debug {
    /// A system call supplies its own request timeout, already capped by
    /// the caller. Other phases use the ordinary peer deadline.
    async fn deliver(
        &self,
        reference: OutboundDeliveryReference,
        remaining: Option<std::time::Duration>,
    ) -> Result<OutboundDeliveryOutcome>;
}
