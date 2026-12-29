//! The standalone-activity edge bridge: public `*ActivityExecution` operations
//! translated to CHASM engine calls, gated by `activity.enableStandalone`.
//!
//! This is the thin translation seam (`crates/tokeira-edge/AGENTS.md`): it admits
//! and validates requests, applies the per-namespace enable gate, drives the CHASM
//! [`ChasmEngine`] (the durable semantics live there and in `tokeira-chasm-activity`),
//! and maps [`ChasmError`] to the edge's [`EdgeError`]. It does **not** implement
//! activity semantics.
//!
//! Standalone activities default to enabled (chasm/lib/activity/config.go:11-15 @ v1.32.0).
//! An explicit opt-out refuses calls before validation with "Standalone activity is disabled"
//! (chasm/lib/activity/frontend.go:41,97-100 @ v1.32.0).
//!
//! ## Surface
//!
//! - Public frontend operations: [`start`](ActivityBridge::start),
//!   [`describe`](ActivityBridge::describe), [`poll`](ActivityBridge::poll),
//!   [`request_cancel`](ActivityBridge::request_cancel),
//!   [`terminate`](ActivityBridge::terminate), [`delete`](ActivityBridge::delete).
//! - Worker-facing lifecycle drivers (used by the end-to-end tests and the
//!   `scenarios` exerciser to advance an activity the way a polling worker would):
//!   [`record_started`](ActivityBridge::record_started),
//!   [`record_completed`](ActivityBridge::record_completed),
//!   [`record_failed`](ActivityBridge::record_failed).

#[cfg(any(test, feature = "test-support"))]
use tokeira_storage::test_hooks::{Rediscovery, ResourceKey};

use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

use prost::Message as _;
use tokeira_chasm::{
    BusinessIdPolicy, ChasmError, Component as _, ComponentRef, DeploymentVersionTarget,
    ExecutionKey, VersionedTransition,
};
use tokeira_chasm_activity::{
    ActivityCallback, ActivityConfig, ActivityEvent, ActivityExecution, ActivityRequest,
    ActivityState, ActivityStatus, CallbackSpec, RetryOutcome, due_callback_retries, due_timeout,
    next_callback_retry_deadline, next_timeout_deadline, retry_decision, timeout_event,
    validate_and_normalize,
};
use tokeira_proto::{
    common::{Payload, Payloads},
    enums::TimeoutType,
    failure::{Failure, failure::FailureInfo},
};
use tokeira_runtime::{
    StartLimit, StartRefusedForLoad,
    admission::StartCall,
    chasm::{CallbackSender, ChasmEngine, Engine, PollRequest, TimeoutEvaluator, TypedEngine},
    nexus::NexusNamespaceResolver,
};
use tokeira_storage::{SharedForms, SharedFormsHandle, UpgradeNotFinished};
use tokeira_types::{ArchetypeId, NamespaceId};
use tokio_util::sync::CancellationToken;

use crate::{
    chasm_executors::ActivityDispatchExecutor,
    errors::{CONFLICTS_EXHAUSTED, EdgeError, EdgeResult},
};

/// A standalone activity's run ID, as v1.32.0's history reads it before it
/// loads the execution: every CHASM call reaches the history cache, which
/// refuses an ID google/uuid's `Validate` does not take, even one the
/// activity validators' `Parse` let through
/// (service/history/chasm_engine.go:1179-1230;
/// service/history/api/consistency_checker.go:175-196,275-290;
/// service/history/workflow/cache/cache.go:224-235,435-437 @ v1.32.0).
/// An accepted ID takes the standard form an execution key carries, as
/// [`crate::workflow_service::validated_run_id`] explains.
pub(crate) fn standalone_run_id(run_id: &str) -> EdgeResult<String> {
    crate::workflow_service::validated_run_id(
        run_id,
        crate::workflow_service::HISTORY_INVALID_RUN_ID,
    )
    .map(|run_id| run_id.0.to_string())
}

/// Temporal's namespace-scoped standalone-activity admission setting.
///
/// The default is true (chasm/lib/activity/config.go:11-15 @ v1.32.0).
#[cfg(feature = "conformance")]
const STANDALONE_ACTIVITIES_KEY: &str = "activity.enableStandalone";
#[cfg(feature = "conformance")]
const ACTIVITY_LONG_POLL_TIMEOUT_KEY: &str = "activity.longPollTimeout";
#[cfg(feature = "conformance")]
const ACTIVITY_LONG_POLL_BUFFER_KEY: &str = "activity.longPollBuffer";

#[cfg(not(feature = "conformance"))]
fn standalone_activities_enabled(configured: bool) -> bool {
    configured
}

#[cfg(feature = "conformance")]
fn standalone_activities_enabled(configured: bool) -> bool {
    // The override is compiled out of production. Reading it live is required
    // because the functional corpus applies the namespace setting after the
    // out-of-process server has started.
    crate::conformance::overrides::reads()
        .get_bool(STANDALONE_ACTIVITIES_KEY)
        .unwrap_or(configured)
}

#[cfg(not(feature = "conformance"))]
fn activity_long_poll_timeout(configured: std::time::Duration) -> std::time::Duration {
    configured
}

#[cfg(feature = "conformance")]
fn activity_long_poll_timeout(configured: std::time::Duration) -> std::time::Duration {
    crate::conformance::overrides::reads()
        .get_duration(ACTIVITY_LONG_POLL_TIMEOUT_KEY)
        .unwrap_or(configured)
}

#[cfg(not(feature = "conformance"))]
fn activity_long_poll_buffer(configured: std::time::Duration) -> std::time::Duration {
    configured
}

#[cfg(feature = "conformance")]
fn activity_long_poll_buffer(configured: std::time::Duration) -> std::time::Duration {
    crate::conformance::overrides::reads()
        .get_duration(ACTIVITY_LONG_POLL_BUFFER_KEY)
        .unwrap_or(configured)
}

/// Attributes for starting a standalone activity (the edge-domain form the gRPC
/// handler translates the proto request into).
#[derive(Debug, Clone)]
pub struct StartActivity {
    /// Validated encoded Link messages, including duplicates.
    pub links: Vec<Vec<u8>>,
    /// Reused runs accept links only with this explicit request.
    pub attach_links: bool,
    /// Completion callbacks and links requested together must commit together.
    pub attach_callbacks: bool,
    /// Capped delay before the first dispatch. Preserve an explicit zero on Describe.
    pub start_delay_nanos: Option<i64>,
    /// Validated completion destinations; Internal destinations are authored by executors.
    pub callbacks: Vec<CallbackSpec>,
    /// Exact worker release for internally staged work; public starts leave it absent.
    pub version_target: Option<DeploymentVersionTarget>,
    /// Namespace id (UUID string for DSQL; any string for the in-memory store).
    pub namespace_id: String,
    /// Application-level activity id (the execution's business id).
    pub activity_id: String,
    /// Run id naming this instance (UUID string; the handler generates it).
    pub run_id: String,
    /// Activity type name.
    pub activity_type: String,
    /// User-defined task queue (required).
    pub task_queue: String,
    /// Serialized activity input payload.
    pub input: Vec<u8>,
    /// Requested schedule-to-start timeout in nanoseconds (`0` = unset).
    pub schedule_to_start_nanos: i64,
    /// Requested schedule-to-close timeout in nanoseconds (`0` = unset).
    pub schedule_to_close_nanos: i64,
    /// Requested start-to-close timeout in nanoseconds (`0` = unset).
    pub start_to_close_nanos: i64,
    /// Requested heartbeat timeout in nanoseconds (`0` = unset).
    pub heartbeat_nanos: i64,
    /// Enclosing run timeout in nanoseconds (`0` = unset); the cap for the above.
    pub run_timeout_nanos: i64,
    /// Originating request id, if supplied.
    pub request_id: Option<String>,
    /// Business-id reuse/conflict policy mapped from the request's
    /// `ActivityIdReusePolicy`/`ActivityIdConflictPolicy` (`handler.go:21-27 @
    /// v1.32.0`). Governs whether a new Start may supersede the current run.
    pub policy: BusinessIdPolicy,
    /// Encoded `Header` from the Start request (opaque; echoed on describe). Empty
    /// when unset.
    pub header: Vec<u8>,
    /// Encoded `RetryPolicy` from the Start request (opaque; echoed on describe).
    /// Empty when unset.
    pub retry_policy: Vec<u8>,
    /// Retry-policy initial interval in nanoseconds, with Temporal's defaults already
    /// applied at the edge (`retrypolicy.EnsureDefaults @ v1.32.0`: `1s` when unset).
    /// Folded out of `retry_policy` so the pure retry decision stays proto-free.
    pub retry_initial_interval_nanos: i64,
    /// Retry-policy backoff coefficient, defaulted to `2.0` when unset.
    pub retry_backoff_coefficient: f64,
    /// Retry-policy maximum interval cap in nanoseconds, defaulted to
    /// `100 × initial_interval` when unset (`0` would mean "no cap", but the default
    /// is always applied here).
    pub retry_maximum_interval_nanos: i64,
    /// Retry-policy maximum attempts (`0` = unlimited). The retry bound the pure
    /// decision enforces.
    pub maximum_attempts: i32,
    /// Encoded `Priority` from the Start request (opaque; echoed on describe). Empty
    /// when unset.
    pub priority: Vec<u8>,
    /// Encoded `SearchAttributes` from the Start request (opaque; echoed on
    /// describe). Empty when unset.
    pub search_attributes: Vec<u8>,
    /// Encoded `UserMetadata` from the Start request (opaque; echoed on describe).
    /// Empty when unset.
    pub user_metadata: Vec<u8>,
}

/// Outcome of [`ActivityBridge::start`].
///
/// `started` mirrors the targeted release's `StartActivityExecutionResponse.started`
/// (`result.Created` @ v1.32.0): `true` when a fresh run was created and scheduled,
/// `false` when the reuse/conflict policy (`UseExisting`) or request-id idempotency
/// returned an already-live run.
#[derive(Debug, Clone)]
pub struct StartActivityOutcome {
    /// Reference to the created — or existing — activity run.
    pub reference: ComponentRef,
    /// Whether a new run was created (vs an existing run returned).
    pub started: bool,
}

/// A read view of an activity execution (the source for `Describe`/`Poll`
/// responses).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ActivityDescription {
    /// Persisted node bytes before applying any response field masks.
    pub state_size_bytes: i64,
    /// All accepted heartbeats, regardless of detail disclosure.
    pub total_heartbeat_count: i64,
    /// Encoded execution links in attachment order.
    pub links: Vec<Vec<u8>>,
    /// Delay supplied at creation, absent for an immediate start without a delay.
    pub start_delay_nanos: Option<i64>,
    /// First dispatch remains fixed across retries.
    pub execution_time_nanos: i64,
    /// Worker client name at the most recent pickup, empty if absent.
    pub sdk_name: String,
    /// Worker client version at the most recent pickup, empty if absent.
    pub sdk_version: String,
    /// Terminal retry decision or the unspecified wire value for older executions.
    pub retry_state: i32,
    /// Persisted callback state in attach order; the wire gate controls disclosure.
    pub callbacks: Vec<ActivityCallback>,
    /// Current status.
    pub status: ActivityStatus,
    /// Current attempt.
    pub attempt: i32,
    /// Activity type name.
    pub activity_type: String,
    /// Task queue the activity is scheduled on.
    pub task_queue: String,
    /// Serialized activity input (the encoded `Payloads` envelope).
    pub input: Vec<u8>,
    /// Result payload (set once completed).
    pub result: Vec<u8>,
    /// Failure message (set on a terminal failure).
    pub failure: String,
    /// Explicit terminal failure, also used for the attempt on legacy records.
    pub failure_payload: Vec<u8>,
    /// A present empty payload means the schedule expired without a failed attempt.
    pub attempt_failure_payload: Option<Vec<u8>>,
    /// Schedule-to-close timeout in nanoseconds (`0` = unset).
    pub schedule_to_close_nanos: i64,
    /// Schedule-to-start timeout in nanoseconds (`0` = unset).
    pub schedule_to_start_nanos: i64,
    /// Start-to-close timeout in nanoseconds (`0` = unset).
    pub start_to_close_nanos: i64,
    /// Heartbeat timeout in nanoseconds (`0` = unset).
    pub heartbeat_nanos: i64,
    /// Original schedule time before any delay or backoff.
    pub scheduled_time_nanos: i64,
    /// Scheduled time of the current attempt, including retry backoff.
    pub attempt_scheduled_time_nanos: i64,
    /// Last started time in Unix nanoseconds (`0` = not started).
    pub started_time_nanos: i64,
    /// Identity of the worker that polled/started the current attempt (empty until
    /// pickup) — `DescribeActivityExecution.info.last_worker_identity`.
    pub worker_identity: String,
    /// Close time in Unix nanoseconds (`0` = not closed) — `info.close_time`.
    pub close_time_nanos: i64,
    /// Encoded `Header` echoed on `info.header` (empty when unset).
    pub header: Vec<u8>,
    /// Encoded `RetryPolicy` echoed on `info.retry_policy` (empty when unset).
    pub retry_policy: Vec<u8>,
    /// Encoded `Priority` echoed on `info.priority` (empty when unset).
    pub priority: Vec<u8>,
    /// Encoded `SearchAttributes` echoed on `info.search_attributes` (empty when
    /// unset).
    pub search_attributes: Vec<u8>,
    /// Encoded `UserMetadata` echoed on `info.user_metadata` (empty when unset).
    pub user_metadata: Vec<u8>,
    /// The execution clock, used as the caller's long-poll token.
    pub execution_vt: VersionedTransition,
    /// Encoded `Payloads` of the worker's last heartbeat details (empty when none) —
    /// echoed on `info.heartbeat_details`.
    pub heartbeat_details: Vec<u8>,
    /// The cancel request's `request_id` (empty until cancel requested) — the
    /// idempotency/conflict key for a repeated `RequestCancelActivityExecution`.
    pub cancel_request_id: String,
    /// The cancel request's reason (empty until cancel requested) — echoed on
    /// `info.canceled_reason`.
    pub cancel_reason: String,
    /// Identity of the client that requested cancellation.
    pub cancel_identity: String,
    /// Encoded cancellation acknowledgement details.
    pub canceled_details: Vec<u8>,
    /// The terminate request's `request_id` (empty until terminated) — the
    /// idempotency/conflict key for a repeated `TerminateActivityExecution`.
    pub terminate_request_id: String,
    /// Identity of the client that terminated the activity.
    pub terminate_identity: String,
    /// Completion time of the previous attempt.
    pub last_attempt_complete_time_nanos: i64,
    /// Backoff interval selected for the current retry.
    pub current_retry_interval_nanos: i64,
}

/// A worker-facing activity task: the dispatched attempt a polling worker receives,
/// already marked `Started` (the bridge records the start before returning, the way
/// matching + `RecordActivityTaskStarted` do server-side).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PolledActivityTask {
    /// Normalized RetryPolicy bytes from the same attempt as the worker token.
    pub retry_policy: Vec<u8>,
    /// Exact release admitted for this task, if internally targeted.
    pub version_target: Option<DeploymentVersionTarget>,
    /// Opaque token the worker echoes back on completion/failure; encodes the
    /// execution key and the attempt stamp it was issued for.
    pub task_token: Vec<u8>,
    /// Application-level activity id.
    pub activity_id: String,
    /// Run id of the dispatched instance.
    pub run_id: String,
    /// Activity type name.
    pub activity_type: String,
    /// Serialized activity input (the encoded `Payloads` envelope start carried).
    pub input: Vec<u8>,
    /// The attempt number this task is for (1-based).
    pub attempt: i32,
    /// Schedule-to-close timeout in nanoseconds (`0` = unset) — echoed on the poll
    /// response so the worker sees the same timeouts it started with
    /// (`activity_standalone_test.go:528`).
    pub schedule_to_close_nanos: i64,
    /// Start-to-close timeout in nanoseconds (`0` = unset) — `poll.start_to_close_timeout`.
    pub start_to_close_nanos: i64,
    /// Heartbeat timeout in nanoseconds (`0` = unset) — `poll.heartbeat_timeout`.
    pub heartbeat_nanos: i64,
    /// Schedule time in Unix nanoseconds — `poll.scheduled_time`.
    pub scheduled_time_nanos: i64,
    /// Scheduled time of this attempt, including retry backoff.
    pub attempt_scheduled_time_nanos: i64,
    /// Started time in Unix nanoseconds (the pickup time recorded by this poll) —
    /// `poll.started_time`.
    pub started_time_nanos: i64,
    /// Encoded `Priority` from the Start request (empty when unset) — `poll.priority`.
    pub priority: Vec<u8>,
    /// Encoded `Header` from the Start request (empty when unset) — `poll.header`.
    pub header: Vec<u8>,
    /// Encoded `Payloads` of the prior attempt's last heartbeat details (empty when
    /// none) — `poll.heartbeat_details`, so a retried attempt sees them.
    pub heartbeat_details: Vec<u8>,
}

/// Workers echo opaque tokens. The conformance corpus also round-trips them
/// through Temporal's Go serializer to swap the component reference across
/// namespaces (tests/activity_standalone_test.go:1387-1395 @ v1.32.0). Keep
/// the identity fields wire-compatible and Tokeira's extensions independent.
#[derive(Debug, Clone)]
pub(crate) struct ActivityTaskToken {
    stamp: i64,
    /// Server-authored release target; provenance authorizes scoped token use.
    version_target: Option<DeploymentVersionTarget>,
    /// Top-level `Task.namespace_id` (field 1) — the namespace-validator
    /// interceptor's check (`errTaskTokenNamespaceMismatch`,
    /// `common/rpc/interceptor/namespace_validator.go:361 @ v1.32.0`). Issued equal
    /// to the component ref's namespace; the corpus tampers them apart.
    namespace_id: String,
    /// The component ref's namespace (`ChasmComponentRef.namespace_id`) — the
    /// `validateActivityTaskToken` check (chasm/lib/activity/activity.go:2072 @ v1.32.0). The
    /// activity is addressed by the ref, so this is also the addressed namespace.
    ref_namespace_id: String,
    /// The addressed activity id (`ChasmComponentRef.business_id`); also the id in
    /// the `NotFound "activity not found for ID: <id>"` message (the engine's
    /// `convertNotFoundError` uses `ref.BusinessID`, service/history/chasm_engine.go:1353 @ v1.32.0).
    activity_id: String,
    /// Run id of the dispatched instance (`ChasmComponentRef.run_id`).
    run_id: String,
    /// Zero addresses the current attempt for a by-ID reply.
    attempt: i32,
}

impl ActivityTaskToken {
    fn encode(
        key: &ExecutionKey,
        attempt: i32,
        stamp: i64,
        archetype_id: u32,
        version_target: Option<DeploymentVersionTarget>,
    ) -> Vec<u8> {
        let component_ref = ProtoComponentRef {
            namespace_id: key.namespace_id.clone(),
            business_id: key.business_id.clone(),
            run_id: key.run_id.clone(),
            archetype_id,
        }
        .encode_to_vec();
        ProtoTaskToken {
            namespace_id: key.namespace_id.clone(),
            run_id: key.run_id.clone(),
            attempt,
            activity_id: key.business_id.clone(),
            component_ref,
            version_target,
            stamp,
        }
        .encode_to_vec()
    }

    /// Direct bridge callers already selected the standalone path, so an
    /// unrecognized token is an error here.
    fn decode(bytes: &[u8]) -> EdgeResult<Self> {
        Self::from_worker_reply(bytes)
            .ok_or_else(|| EdgeError::BadRequest("malformed activity task token".to_owned()))
    }

    /// Only a recognizable component reference diverts a reply from the
    /// workflow activity codec, even when standalone execution is disabled
    /// (service/frontend/workflow_handler.go:1445-1458 @ v1.32.0).
    pub(crate) fn from_worker_reply(bytes: &[u8]) -> Option<Self> {
        let (task, component_ref) = Self::decode_proto(bytes)?;
        Some(Self {
            stamp: task.stamp,
            namespace_id: task.namespace_id,
            ref_namespace_id: component_ref.namespace_id,
            activity_id: component_ref.business_id,
            run_id: component_ref.run_id,
            attempt: task.attempt,
            version_target: task.version_target,
        })
    }

    /// Parse the wire bytes into the `Task` and its embedded `ChasmComponentRef`,
    /// or `None` if the bytes are not a standalone-activity token. A standalone
    /// token is positively keyed on a present, well-formed `component_ref` with a
    /// namespace and business id (mirrors Temporal's `len(GetComponentRef()) > 0`
    /// routing, `service/frontend/workflow_handler.go:1456 @ v1.32.0`); this is what
    /// distinguishes it from the workflow-activity token sharing the same RPC.
    fn decode_proto(bytes: &[u8]) -> Option<(ProtoTaskToken, ProtoComponentRef)> {
        let task = ProtoTaskToken::decode(bytes).ok()?;
        if task.component_ref.is_empty() {
            return None;
        }
        let component_ref = ProtoComponentRef::decode(task.component_ref.as_slice()).ok()?;
        if component_ref.namespace_id.is_empty() || component_ref.business_id.is_empty() {
            return None;
        }
        Some((task, component_ref))
    }

    /// Only the outer namespace can fill in an omitted name
    /// (common/rpc/interceptor/namespace_validator.go:143-150,341-352 @ v1.32.0).
    /// The bridge checks the component's namespace independently.
    pub(crate) fn namespace_id(&self) -> &str {
        &self.namespace_id
    }

    fn check_namespace(&self, request_namespace_id: &str) -> EdgeResult<()> {
        // The interceptor checks the outer namespace before the handler
        // consults the switch. The component reference belongs to the handler
        // (common/rpc/interceptor/namespace_validator.go:244-249,355-363 and
        // service/frontend/workflow_handler.go:1445-1458 @ v1.32.0).
        if self.namespace_id != request_namespace_id {
            return Err(EdgeError::BadRequest(
                "Operation requested with a token from a different namespace.".to_owned(),
            ));
        }
        Ok(())
    }

    fn execution_key(&self) -> ExecutionKey {
        ExecutionKey::new(
            self.ref_namespace_id.clone(),
            self.activity_id.clone(),
            self.run_id.clone(),
        )
    }
}

/// Standalone tokens share Temporal's Task identity fields through tag 14.
/// Workflow activity tokens use a separate JSON envelope.
#[derive(Clone, PartialEq, ::prost::Message)]
struct ProtoTaskToken {
    #[prost(string, tag = "1")]
    namespace_id: String,
    #[prost(string, tag = "3")]
    run_id: String,
    #[prost(int32, tag = "5")]
    attempt: i32,
    #[prost(string, tag = "6")]
    activity_id: String,
    #[prost(bytes = "vec", tag = "14")]
    component_ref: Vec<u8>,
    /// Older Tokeira readers expect a message here, so a varint would make
    /// even an untargeted poll unreadable during a rolling upgrade.
    #[prost(message, optional, tag = "15")]
    version_target: Option<DeploymentVersionTarget>,
    /// Tokeira owns tag 50000, far above Temporal's sequential Task fields
    /// (1–15 in proto/internal/temporal/server/api/token/v1/message.proto:39-56
    /// @ v1.32.0) and outside protobuf's reserved range. Old readers skip it.
    /// Zero preserves unstamped replies. Keep the full durable stamp width.
    #[prost(int64, tag = "50000")]
    stamp: i64,
}

/// Minimal mirror of `temporal.server.api.persistence.v1.ChasmComponentRef`
/// (`chasm.proto @ v1.32.0`), the value of the task token's `component_ref`. Only
/// the identity fields are carried; the namespace is what `validateActivityTaskToken`
/// checks, and `archetype_id` keeps the ref faithful to what `ComponentRef.Serialize`
/// emits (`chasm/ref.go:150-159 @ v1.32.0`).
#[derive(Clone, PartialEq, ::prost::Message)]
struct ProtoComponentRef {
    #[prost(string, tag = "1")]
    namespace_id: String,
    #[prost(string, tag = "2")]
    business_id: String,
    #[prost(string, tag = "3")]
    run_id: String,
    #[prost(uint32, tag = "4")]
    archetype_id: u32,
}

/// One queued dispatch: the execution to run, the attempt stamp it was scheduled
/// for, and the time it becomes pollable (`None` = immediately). A worker poll reaps
/// stale entries (stamp/status no longer current) and skips not-yet-due entries
/// (a backoff-delayed retry dispatch) rather than dispatching them.
#[derive(Debug, Clone)]
pub(crate) struct DispatchEntry {
    /// Durable execution identity used to reload and fence pickup.
    pub(crate) key: ExecutionKey,
    /// Only the corresponding still-scheduled attempt may be served.
    pub(crate) stamp: i64,
    /// Exact scoped release; absent targets admit only unscoped workers.
    pub(crate) target: Option<DeploymentVersionTarget>,
    /// Start delay and retry backoff both defer matching until this absolute time.
    /// An immediate first attempt has no deadline (chasm/lib/activity/statemachine.go:76-83 @ v1.32.0).
    pub(crate) fire_at: Option<i64>,
}

/// Owned diagnostic of a queued standalone activity. This is disposable derived
/// state, never authority: the durable outbox and pickup fence decide validity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActivityDispatchSnapshot {
    /// Queue containing the entry, in the namespace of `key`.
    pub task_queue: String,
    /// Durable execution identity consulted at pickup.
    pub key: ExecutionKey,
    /// Attempt fence captured by dispatch.
    pub stamp: i64,
    /// Exact worker release, or an unscoped entry when absent.
    pub target: Option<DeploymentVersionTarget>,
    /// Earliest pollable CHASM time; absent means immediately eligible.
    pub fire_at: Option<i64>,
}

/// Disposable matching queues populated by [`ActivityDispatchExecutor`]. Durable
/// outboxes reconstruct them after loss; pickup still checks the committed attempt.
#[derive(Debug, Default)]
pub struct ActivityDispatchQueue {
    #[cfg(any(test, feature = "test-support"))]
    hint_gate: Option<Arc<dyn tokeira_storage::test_hooks::HintGate>>,
    state: Mutex<DispatchQueueState>,
    dispatch_available: Arc<tokio::sync::Notify>,
}

#[derive(Debug, Default)]
struct DispatchQueueState {
    /// Keyed by namespace ID and task queue name, the pair that tells matching's
    /// queues apart (`PartitionKey`, common/tqid/task_queue_id.go:107-115 @ v1.32.0).
    /// The namespace is always the one of the entry's execution.
    queues: HashMap<(String, String), VecDeque<DispatchEntry>>,
    seen: HashSet<(ExecutionKey, i64)>,
}

// Dispatch hints name an execution as the runtime's CHASM hints do.
#[cfg(any(test, feature = "test-support"))]
fn execution_hint_resource(key: &ExecutionKey) -> ResourceKey {
    ResourceKey::Named {
        domain: "chasm-execution".into(),
        key: format!("{}/{}/{}", key.namespace_id, key.business_id, key.run_id),
    }
}

impl ActivityDispatchQueue {
    /// Attach the stack's notification gate before sharing this registry.
    #[cfg(any(test, feature = "test-support"))]
    pub fn with_hint_gate(
        mut self,
        gate: Option<Arc<dyn tokeira_storage::test_hooks::HintGate>>,
    ) -> Self {
        self.hint_gate = gate;
        self
    }

    /// Construct an empty queue.
    pub fn new() -> Self {
        Self::default()
    }

    /// Copy the disposable derived queue state without mutating it or notifying
    /// pollers. Entries are ordered by namespace ID, queue name, then their FIFO
    /// position; the copy is a point-in-time diagnostic and conveys no authority
    /// to execute.
    pub fn snapshot(&self) -> Vec<ActivityDispatchSnapshot> {
        let state = self
            .state
            .lock()
            .expect("activity dispatch queue lock poisoned");
        let mut queues: Vec<_> = state.queues.iter().collect();
        queues.sort_by_key(|(queue, _)| *queue);
        queues
            .into_iter()
            .flat_map(|((_, name), queue)| {
                queue.iter().map(|entry| ActivityDispatchSnapshot {
                    task_queue: name.clone(),
                    key: entry.key.clone(),
                    stamp: entry.stamp,
                    target: entry.target.clone(),
                    fire_at: entry.fire_at,
                })
            })
            .collect()
    }

    /// Rebuild can skip the component read for a known attempt. A concurrent
    /// miss is harmless because enqueue checks again under the queue lock.
    pub(crate) fn contains_attempt(&self, key: &ExecutionKey, stamp: i64) -> bool {
        self.state
            .lock()
            .is_ok_and(|state| state.seen.contains(&(key.clone(), stamp)))
    }

    /// Put a dispatch on the `task_queue` of its execution's namespace.
    pub(crate) fn enqueue(&self, task_queue: String, entry: DispatchEntry) {
        if let Ok(mut state) = self.state.lock() {
            // The set and queue share a lock: a concurrent rebuild cannot insert
            // the same committed attempt between the check and enqueue.
            if !state.seen.insert((entry.key.clone(), entry.stamp)) {
                return;
            }
            #[cfg(any(test, feature = "test-support"))]
            let hint_key = self
                .hint_gate
                .as_ref()
                .map(|_| execution_hint_resource(&entry.key));
            state
                .queues
                .entry((entry.key.namespace_id.clone(), task_queue))
                .or_default()
                .push_back(entry);
            // A single wake can select the wrong release and strand matching work.
            // All waiters recheck the version predicate under the queue lock.
            tokeira_storage::notify_hint!(
                self.hint_gate.as_ref(),
                self.dispatch_available,
                notify_waiters,
                "chasm_activity_dispatch",
                ResourceKey::Named {
                    domain: "component".into(),
                    key: "chasm_activity_dispatch".into()
                },
                vec![hint_key.expect("gate retained execution")],
                Rediscovery::Recheck("ActivityBridge::poll_activity_task (next poll)".into()),
            );
        }
    }

    /// Release all volatile entries for an execution observed terminal or deleted.
    /// A future explicit enqueue is permitted; its durable attempt fence still
    /// governs whether the bridge may serve it.
    pub fn forget(&self, key: &ExecutionKey) {
        if let Ok(mut state) = self.state.lock() {
            state.seen.retain(|(seen, _)| seen != key);
            for queue in state.queues.values_mut() {
                queue.retain(|entry| &entry.key != key);
            }
        }
    }

    // A failed pickup has not delivered work. Keep its queue slot retryable even
    // though rebuilds dedupe the attempt, otherwise a transient read/commit error
    // could strand a pending effect until process restart.
    fn retry_pickup(&self, task_queue: &str, entry: DispatchEntry) {
        if let Ok(mut state) = self.state.lock()
            && state.seen.contains(&(entry.key.clone(), entry.stamp))
        {
            #[cfg(any(test, feature = "test-support"))]
            let hint_key = self
                .hint_gate
                .as_ref()
                .map(|_| execution_hint_resource(&entry.key));
            state
                .queues
                .entry((entry.key.namespace_id.clone(), task_queue.to_owned()))
                .or_default()
                .push_front(entry);
            tokeira_storage::notify_hint!(
                self.hint_gate.as_ref(),
                self.dispatch_available,
                notify_waiters,
                "chasm_activity_dispatch",
                ResourceKey::Named {
                    domain: "component".into(),
                    key: "chasm_activity_dispatch".into()
                },
                vec![hint_key.expect("gate retained execution")],
                Rediscovery::Recheck("ActivityBridge::poll_activity_task (next poll)".into()),
            );
        }
    }

    /// Pop the first dispatch on the namespace's `task_queue` that is due at `now`
    /// (its `fire_at` is unset or `<= now`), preserving order for the rest. A not-yet-due retry
    /// dispatch is left in place (skipped, not removed) so a later poll past its
    /// backoff observes it; this is the pull-side of the backoff-delayed dispatch
    /// (Stage 3.2), so the runtime sweeper does not need to "release" delayed
    /// dispatches separately.
    fn dequeue_due(
        &self,
        namespace_id: &str,
        task_queue: &str,
        now: i64,
        admitted: Option<&DeploymentVersionTarget>,
    ) -> Option<DispatchEntry> {
        let mut state = self.state.lock().ok()?;
        let queue = state
            .queues
            .get_mut(&(namespace_id.to_owned(), task_queue.to_owned()))?;
        let pos = queue.iter().position(|entry| {
            entry.target.as_ref() == admitted && entry.fire_at.is_none_or(|at| at <= now)
        })?;
        queue.remove(pos)
    }

    fn has_pollable_activity(
        &self,
        namespace_id: &str,
        task_queue: &str,
        now: i64,
        admitted: Option<&DeploymentVersionTarget>,
    ) -> bool {
        self.state.lock().is_ok_and(|state| {
            state
                .queues
                .get(&(namespace_id.to_owned(), task_queue.to_owned()))
                .is_some_and(|queue| {
                    queue.iter().any(|entry| {
                        entry.target.as_ref() == admitted
                            && entry.fire_at.is_none_or(|at| at <= now)
                    })
                })
        })
    }

    /// Return the earliest delayed dispatch deadline on the namespace's `task_queue`.
    fn next_due_at(
        &self,
        namespace_id: &str,
        task_queue: &str,
        admitted: Option<&DeploymentVersionTarget>,
    ) -> Option<i64> {
        let state = self.state.lock().ok()?;
        state
            .queues
            .get(&(namespace_id.to_owned(), task_queue.to_owned()))?
            .iter()
            .filter(|entry| entry.target.as_ref() == admitted)
            .filter_map(|entry| entry.fire_at)
            .min()
    }
}

/// How many executions the deletion of a namespace lists at a time.
pub(crate) const DELETION_PAGE: usize = 100;

/// The standalone-activity bridge over a CHASM engine.
pub struct ActivityBridge {
    engine: Arc<ChasmEngine>,
    config: ActivityConfig,
    max_id_length: usize,
    archetype_id: u32,
    dispatch_executor: Option<Arc<ActivityDispatchExecutor>>,
    callback_sender: Option<CallbackSender>,
    namespace_resolver: Option<Arc<dyn NexusNamespaceResolver>>,
    /// Start admission that follows load, asked by a client's
    /// `StartActivityExecution` that is about to create an execution. `None`
    /// when `emergency.start_admission` is `off`.
    start_limit: Option<Arc<StartLimit>>,
    /// Nodes of both releases work on every activity until an upgrade is
    /// finished, so a start asks what it may store.
    shared_forms: SharedFormsHandle,
}

impl std::fmt::Debug for ActivityBridge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ActivityBridge")
            .field("enabled", &self.config.enable_standalone)
            .field("max_id_length", &self.max_id_length)
            .finish_non_exhaustive()
    }
}

impl ActivityBridge {
    /// Build a bridge over `engine` (whose registry must include the `activity`
    /// library) with the given config and id-length limit.
    pub fn new(engine: Arc<ChasmEngine>, config: ActivityConfig, max_id_length: usize) -> Self {
        let archetype_id = engine
            .registry()
            .archetype_id(ActivityExecution::FQN)
            .unwrap_or(0);
        Self {
            engine,
            config,
            max_id_length,
            archetype_id,
            dispatch_executor: None,
            callback_sender: None,
            namespace_resolver: None,
            start_limit: None,
            shared_forms: SharedFormsHandle::new(SharedForms::Current),
        }
    }

    /// Follow the process's answer about an upgrade. Without it the bridge
    /// takes the store for one that no earlier release shares, so a node that
    /// serves a durable store always gives its own.
    pub fn with_shared_forms(mut self, shared_forms: SharedFormsHandle) -> Self {
        self.shared_forms = shared_forms;
        self
    }

    /// Share the workflow scanner's live namespace lookup so a rename also
    /// changes the labels of activities that were already scheduled.
    pub fn with_namespace_resolver(mut self, resolver: Arc<dyn NexusNamespaceResolver>) -> Self {
        self.namespace_resolver = Some(resolver);
        self
    }

    // Resolve only after commit. A missing namespace or failed lookup must
    // never fail a pickup or timer, or leak a UUID into the name label.
    async fn metric_namespace(&self, key: &ExecutionKey) -> Option<String> {
        let resolver = self.namespace_resolver.as_ref()?;
        let id = NamespaceId(key.namespace_id.parse().ok()?);
        resolver.name_for_id(id).await.ok().flatten()
    }

    /// Attach the start limit that a client's start asks where it is about to
    /// create an execution.
    pub fn with_start_limit(mut self, limit: Option<Arc<StartLimit>>) -> Self {
        self.start_limit = limit;
        self
    }

    /// Attach the executor registered with this engine's multiplexer, so polls
    /// drain precisely the queue receiving its committed dispatches.
    pub fn with_dispatch_executor(mut self, executor: Arc<ActivityDispatchExecutor>) -> Self {
        self.dispatch_executor = Some(executor);
        self
    }

    /// Attach the sender that this engine's callbacks are handed to. A deletion lets
    /// it read the activity first.
    pub fn with_callback_sender(mut self, sender: CallbackSender) -> Self {
        self.callback_sender = Some(sender);
        self
    }

    /// Whether the v1.32.0 completion callback wire surface is exposed.
    pub fn callbacks_enabled(&self) -> bool {
        self.config.enable_callbacks
    }

    /// Whether standalone activities are enabled.
    pub fn is_enabled(&self) -> bool {
        standalone_activities_enabled(self.config.enable_standalone)
    }

    /// The configured max length for user-supplied ids (activity id, run id),
    /// used by the edge admission validators. Mirrors v1.32.0's
    /// `MaxIDLengthLimit` (`chasm/lib/activity/validator.go @ v1.32.0`).
    pub fn max_id_length(&self) -> usize {
        self.max_id_length
    }

    /// The longest that a call waits for an activity's outcome or next state before it
    /// answers empty ([`ActivityConfig::long_poll_timeout`]). The only place that says
    /// so: the engine's own wait has no end.
    pub fn long_poll_timeout(&self) -> std::time::Duration {
        activity_long_poll_timeout(self.config.long_poll_timeout)
    }

    /// How long before the caller's deadline such a call answers empty
    /// ([`ActivityConfig::long_poll_buffer`]).
    pub fn long_poll_buffer(&self) -> std::time::Duration {
        activity_long_poll_buffer(self.config.long_poll_buffer)
    }

    /// The registry-assigned archetype id for the activity component. The
    /// visibility plane is archetype-neutral, so the edge supplies this to scope
    /// `ListActivityExecutions`/`CountActivityExecutions` to activities (Req 13.1).
    pub fn archetype_id(&self) -> ArchetypeId {
        ArchetypeId(self.archetype_id)
    }

    /// Recognizes a standalone component reference without checking whether
    /// its attempt is still live. Worker admission retains the decoded token
    /// so the handler can skip this separate probe.
    pub fn owns_task_token(&self, task_token: &[u8]) -> bool {
        ActivityTaskToken::decode_proto(task_token).is_some()
    }

    /// Oversized heartbeats enter failure handling, where the namespace and
    /// switch errors must precede failure validation too
    /// (service/frontend/workflow_handler.go:1838-1857 @ v1.32.0).
    pub(crate) fn admit_failure_token(
        &self,
        token: &ActivityTaskToken,
        namespace_id: &str,
    ) -> EdgeResult<()> {
        token.check_namespace(namespace_id)?;
        self.ensure_enabled()
    }

    /// The enable gate (Requirement 11.10): when off, every operation is rejected
    /// with the targeted-release `Unimplemented` status.
    pub(crate) fn ensure_enabled(&self) -> EdgeResult<()> {
        if self.is_enabled() {
            Ok(())
        } else {
            Err(EdgeError::Unimplemented(
                "Standalone activity is disabled".to_owned(),
            ))
        }
    }

    /// Start (and schedule) a standalone activity, returning a fresh reference to
    /// the scheduled execution (Requirement 11.8). Validates and normalizes the
    /// request first (Requirement 11.9), then atomically creates the root, attaches
    /// callbacks and schedules dispatch/timers. An idempotent repeat reuses the run.
    ///
    /// Where the start would create an execution it first asks the start limit
    /// for a place, and without one answers [`EdgeError::StartRefusedForLoad`]
    /// having written nothing.
    pub async fn start(&self, req: StartActivity) -> EdgeResult<StartActivityOutcome> {
        self.ensure_enabled()?;
        start_activity(
            &self.engine,
            &self.config,
            self.max_id_length,
            self.start_limit.as_deref(),
            self.shared_forms.get(),
            req,
        )
        .await
    }

    /// Describe an activity execution (Requirement 11.8).
    pub async fn describe(&self, key: ExecutionKey) -> EdgeResult<ActivityDescription> {
        self.ensure_enabled()?;
        let snapshot = self
            .engine
            .read_component(&key)
            .await
            .map_err(|e| map_activity_not_found(e, &key))?;
        let description = description_from(
            snapshot.data,
            snapshot.execution_vt,
            snapshot.state_size_bytes,
        )?;
        if description.status.is_terminal() {
            self.forget_dispatch(&key);
        }
        Ok(description)
    }

    /// Monotonic long-poll: resolve when the activity's VT advances past `since`
    /// (Requirement 11.8, 6.5). The caller ends the wait by dropping it.
    pub async fn poll(
        &self,
        key: ExecutionKey,
        since: VersionedTransition,
    ) -> EdgeResult<ActivityDescription> {
        self.ensure_enabled()?;
        let read = self
            .engine
            .poll_component(PollRequest {
                key: key.clone(),
                since,
            })
            .await
            .map_err(|error| map_activity_not_found(error, &key))?;
        let description = description_from(read.data, read.execution_vt, read.state_size_bytes)?;
        if description.status.is_terminal() {
            self.forget_dispatch(&key);
        }
        Ok(description)
    }

    /// Resolve once the activity has closed, whatever else happens to it before
    /// (`PollActivityExecution`, `chasm/lib/activity/handler.go:275-285 @ v1.32.0`).
    /// The caller ends the wait by dropping it.
    pub async fn poll_outcome(&self, key: ExecutionKey) -> EdgeResult<ActivityDescription> {
        let mut seen = self.describe(key.clone()).await?;
        while !seen.status.is_terminal() {
            seen = self.poll(key.clone(), seen.execution_vt).await?;
        }
        Ok(seen)
    }

    /// Request cancellation of an activity (Requirement 11.8), deciding as
    /// `handleCancellationRequested` does
    /// (`chasm/lib/activity/activity.go:947-999 @ v1.32.0`):
    ///
    /// - The request the activity already recorded succeeds again, whatever the
    ///   activity's status is by now. A client repeats a call whose answer it never
    ///   got, and the activity can close in between.
    /// - Any other request is `FailedPrecondition` on a closed activity, and on one
    ///   whose cancellation was requested before. An empty `request_id` names no
    ///   request, so it is never taken for a repeat of one with an ID.
    /// - Otherwise the request is recorded. An activity that no worker holds closes
    ///   in the same commit, with the request's reason as the canceled details.
    pub async fn request_cancel(
        &self,
        key: ExecutionKey,
        identity: String,
        request_id: String,
        reason: String,
    ) -> EdgeResult<()> {
        self.client_command(&key, |activity, ctx| {
            let state = activity
                .activity_state()
                .ok_or(ChasmError::ExecutionNotFound)?;
            let status = state.status();
            let requested = status == ActivityStatus::CancelRequested;
            // Release 0.9.1 recorded the request and closed the activity in two
            // commits. If the second one failed, no worker can pick the activity up
            // any more, and the client's repeat is what closes it.
            let half_canceled = requested && state.started_time_nanos == 0;
            // That release also recorded requests without an ID. No client can name
            // such a request again, so any later one stands for it.
            let nameless = requested && state.cancel_request_id.is_empty();
            if nameless || (!request_id.is_empty() && state.cancel_request_id == request_id) {
                if !half_canceled {
                    return Ok(None);
                }
            } else if status.is_terminal() {
                // The variants carry the names that v1.32.0's enum prints.
                return Err(ChasmError::FailedPrecondition(format!(
                    "activity is in terminal state {status:?}"
                )));
            } else if requested {
                return Err(ChasmError::FailedPrecondition(format!(
                    "cancellation already requested with request ID {}",
                    state.cancel_request_id
                )));
            }
            activity.apply(
                ActivityEvent::CancelRequested {
                    identity: identity.clone(),
                    request_id: request_id.clone(),
                    reason: reason.clone(),
                },
                ctx,
            )?;
            if status == ActivityStatus::Scheduled || half_canceled {
                let details = text_details(&reason);
                activity.apply(ActivityEvent::Canceled { details }, ctx)?;
            }
            Ok(Some(()))
        })
        .await?;
        Ok(())
    }

    /// Terminate an activity (Requirement 11.8), deciding as `Terminate` does
    /// (`chasm/lib/activity/activity.go:694-720 @ v1.32.0`): the request that
    /// terminated the activity succeeds again, and any other request on a closed
    /// activity is `FailedPrecondition`. Only a termination is compared by its ID.
    /// An activity closed in another way gives the state machine's own refusal
    /// (`chasm/statemachine.go:14,71 @ v1.32.0`).
    pub async fn terminate(
        &self,
        key: ExecutionKey,
        reason: String,
        request_id: String,
        identity: String,
    ) -> EdgeResult<()> {
        let terminated = self
            .client_command(&key, |activity, ctx| {
                let state = activity
                    .activity_state()
                    .ok_or(ChasmError::ExecutionNotFound)?;
                let status = state.status();
                if status == ActivityStatus::Terminated {
                    if state.terminate_request_id == request_id {
                        return Ok(None);
                    }
                    return Err(ChasmError::FailedPrecondition(format!(
                        "already terminated with request ID {}",
                        state.terminate_request_id
                    )));
                }
                if status.is_terminal() {
                    return Err(ChasmError::FailedPrecondition(format!(
                        "invalid transition from {status:?}"
                    )));
                }
                let labels = (state.task_queue.clone(), state.activity_type.clone());
                activity.apply(
                    ActivityEvent::Terminated {
                        reason: reason.clone(),
                        identity: identity.clone(),
                        request_id: request_id.clone(),
                    },
                    ctx,
                )?;
                Ok(Some(labels))
            })
            .await?;
        self.record_terminated(&key, terminated).await;
        Ok(())
    }

    /// Count a committed termination, given the activity's task queue and type.
    async fn record_terminated(&self, key: &ExecutionKey, terminated: Option<(String, String)>) {
        if let Some((queue, activity)) = terminated
            && let Some(namespace) = self.metric_namespace(key).await
        {
            tokeira_runtime::ActivityMetrics::standalone(&namespace, &queue, &activity)
                .terminated();
        }
    }

    /// Resolve the current run for `activity_id` in `namespace_id` — the run a bare-id
    /// (empty `run_id`) request addresses (`activity-executions-first-class` Req 1).
    /// `None` when there is no current run for the id. Authoritative (engine
    /// current-run pointer), never the visibility projection.
    pub async fn current_run(
        &self,
        namespace_id: &str,
        activity_id: &str,
    ) -> EdgeResult<Option<String>> {
        self.ensure_enabled()?;
        Ok(self
            .engine
            .current_run(namespace_id, self.archetype_id, activity_id)
            .await
            .map_err(map_chasm_err)?
            .map(|current| current.run_id))
    }

    /// Delete an activity execution, its visibility record first. A missing activity
    /// is `NotFound`. An open one is terminated before that, so whoever waits for it
    /// gets its outcome or `NotFound` (`chasm/lib/activity/handler.go:296-317`,
    /// `service/history/chasm_engine.go:583-611 @ v1.32.0`).
    ///
    /// v1.32.0 commits the termination together with a task that deletes later.
    /// Here they are two commits. If the second one fails, so does the call, and its
    /// repeat finds a closed activity and deletes it.
    pub async fn delete(&self, key: ExecutionKey) -> EdgeResult<()> {
        let terminated = self
            .client_command(&key, |activity, ctx| {
                let state = activity
                    .activity_state()
                    .ok_or(ChasmError::ExecutionNotFound)?;
                if state.status().is_terminal() {
                    return Ok(None);
                }
                let labels = (state.task_queue.clone(), state.activity_type.clone());
                activity.apply(
                    ActivityEvent::Terminated {
                        reason: "Delete activity execution".to_owned(),
                        identity: String::new(),
                        request_id: String::new(),
                    },
                    ctx,
                )?;
                Ok(Some(labels))
            })
            .await?;
        if terminated.is_some() {
            self.record_terminated(&key, terminated).await;
            // The commit woke the calls that poll this activity. Let them begin to read
            // its outcome before the delete begins. A poll that still comes too late
            // gets `NotFound` at once, as it does when v1.32.0's delete task wins.
            tokio::task::yield_now().await;
        }
        // In v1.32.0 the task that deletes and those that send the callbacks run side by
        // side. A callback that has read the activity goes out once, and its result is
        // kept nowhere. One that comes too late, or is due again later, is lost
        // (chasm/lib/callback/tasks.go:118-150,
        // service/history/transfer_queue_task_executor_base.go:213-289 @ v1.32.0). It is
        // the same here, but a callback that can go out at once gets the time to read:
        // a Nexus operation whose callback is lost waits until its own timeout.
        if let Some(callbacks) = &self.callback_sender {
            callbacks.taken_up(&key).await;
        }
        self.engine
            .delete_execution(&key)
            .await
            .map_err(map_chasm_err)?;
        self.forget_dispatch(&key);
        Ok(())
    }

    /// Delete the executions of a namespace that is being deleted, open and closed and
    /// of every archetype, and say how many this pass has deleted. The switch for
    /// standalone activities doesn't matter: one from before it was turned off goes too.
    ///
    /// Each execution goes at once. An open one isn't terminated first, and nothing
    /// waits for a callback: one that hasn't been sent is lost with its execution. It is
    /// the same in v1.32.0, which removes what it has stored of the execution and starts
    /// no task (`service/worker/deletenamespace/deleteexecutions/activities.go:189-215`,
    /// `service/history/api/forcedeleteworkflowexecution/api.go`,
    /// `common/dynamicconfig/constants.go:1175 @ v1.32.0`).
    ///
    /// One that can't be deleted doesn't keep the others, but the pass then fails, so
    /// the namespace stays until it is gone. Once `stopping` is cancelled no further one
    /// is begun, and the answer comes early.
    pub async fn delete_namespace(
        &self,
        namespace_id: NamespaceId,
        stopping: &CancellationToken,
    ) -> anyhow::Result<usize> {
        let namespace_id = namespace_id.0.to_string();
        let (mut deleted, mut failure) = (0, None);
        let mut after: Option<ExecutionKey> = None;
        loop {
            let listing =
                self.engine
                    .namespace_executions(&namespace_id, after.as_ref(), DELETION_PAGE);
            let Some(page) = stopping.run_until_cancelled(listing).await else {
                return Ok(deleted);
            };
            let page = page?;
            let Some(last) = page.last() else {
                break;
            };
            after = Some(last.clone());
            for key in &page {
                // Only between two executions: a write that was cut off could still
                // commit after this node has given up its claim on the store.
                if stopping.is_cancelled() {
                    return Ok(deleted);
                }
                match self.engine.delete_execution(key).await {
                    Ok(()) => {
                        self.forget_dispatch(key);
                        deleted += 1;
                    }
                    Err(error) => {
                        // The caller only knows the namespace.
                        tracing::warn!(
                            %error,
                            namespace_id,
                            business_id = %key.business_id,
                            run_id = %key.run_id,
                            "an execution could not be deleted, and its namespace stays until it is"
                        );
                        failure.get_or_insert(error);
                    }
                }
            }
        }
        match failure {
            Some(error) => Err(error.into()),
            None => Ok(deleted),
        }
    }

    /// Worker-facing: record that a worker started the activity attempt. Used by
    /// the end-to-end tests and the `scenarios` exerciser to advance the lifecycle
    /// the way a polling worker's `RecordActivityTaskStarted` would.
    pub async fn record_started(
        &self,
        key: ExecutionKey,
        started_time_nanos: i64,
        identity: String,
    ) -> EdgeResult<()> {
        self.apply_event(
            key,
            ActivityEvent::Started {
                sdk_name: None,
                sdk_version: None,
                started_time_nanos,
                identity,
            },
        )
        .await
    }

    /// Compare future dispatch times with the same clock that scheduled them.
    pub(crate) fn now(&self) -> i64 {
        self.engine.now()
    }

    /// Worker-facing: record successful completion.
    pub async fn record_completed(
        &self,
        key: ExecutionKey,
        result: Vec<u8>,
        identity: String,
    ) -> EdgeResult<()> {
        self.apply_event(key, ActivityEvent::Completed { result, identity })
            .await
    }

    /// Worker-facing: record a terminal failure. `failure` is the message (for
    /// `info.last_failure` and the quick outcome message); `failure_payload` is the
    /// full encoded `Failure` proto so the describe outcome round-trips it exactly;
    /// `last_heartbeat_details` is the encoded `Payloads` of the worker's last
    /// heartbeat (empty when none), recorded so describe echoes them on
    /// `info.heartbeat_details` (`activity.go:629-632 @ v1.32.0`).
    pub async fn record_failed(
        &self,
        key: ExecutionKey,
        failure: String,
        failure_payload: Vec<u8>,
        last_heartbeat_details: Vec<u8>,
        identity: String,
    ) -> EdgeResult<()> {
        self.ensure_enabled()?;
        // The key names an execution this bridge holds, not a caller's text,
        // so the run ID check that by-ID calls make does not apply.
        let token = self
            .run_token(&key.namespace_id, &key.business_id, &key.run_id)
            .await?;
        self.respond_activity_task_failed(
            &token,
            &key.namespace_id,
            failure,
            failure_payload,
            (!last_heartbeat_details.is_empty()).then_some(last_heartbeat_details),
            identity,
        )
        .await
    }

    /// Worker-facing: record a heartbeat for the attempt named by `task_token`,
    /// returning whether cancellation has been requested
    /// (`RecordActivityTaskHeartbeat.cancel_requested`). The details are recorded
    /// onto the activity status-preservingly so a later describe (and, once retry
    /// re-dispatch lands, the next attempt) observes them. The token is validated
    /// inside the same fenced update as the terminal responses: a stale token on a
    /// completed/superseded activity is `NotFound "activity not found for ID: <id>"`,
    /// and a cross-namespace token is the same `InvalidArgument` the responds use.
    pub async fn record_heartbeat(
        &self,
        task_token: &[u8],
        request_namespace_id: &str,
        details: Vec<u8>,
    ) -> EdgeResult<bool> {
        self.record_heartbeat_decoded(
            &ActivityTaskToken::decode(task_token)?,
            request_namespace_id,
            details,
        )
        .await
    }

    /// Return the cancellation flag from the same update that accepts the heartbeat
    /// (chasm/lib/activity/activity.go:1714-1741 @ v1.32.0).
    pub(crate) async fn record_heartbeat_decoded(
        &self,
        token: &ActivityTaskToken,
        request_namespace_id: &str,
        details: Vec<u8>,
    ) -> EdgeResult<bool> {
        self.worker_update(token, request_namespace_id, |_, _| {
            ActivityEvent::Heartbeat {
                details: details.clone(),
            }
        })
        .await
    }

    /// Worker poll: hand the next dispatched attempt on `task_queue` to a worker,
    /// recording its start first (the way matching + `RecordActivityTaskStarted`
    /// do server-side). Returns `None` when the queue is empty.
    ///
    /// `namespace_id` is the namespace that admission resolved for the caller.
    /// Queues of the same name in other namespaces are never read.
    ///
    /// Stale entries are reaped, not dispatched: a queued dispatch whose attempt
    /// has advanced, that already left `Scheduled`, or whose execution was deleted
    /// is skipped (validate-then-drop, Requirement 11.7). Pickup is awaited through
    /// its durable start; callers must not race this future against another claim
    /// or a wait deadline.
    pub async fn poll_activity_task(
        &self,
        namespace_id: &str,
        task_queue: &str,
        worker_identity: &str,
        admitted: Option<&DeploymentVersionTarget>,
    ) -> EdgeResult<Option<PolledActivityTask>> {
        self.poll_activity_task_with_headers(
            namespace_id,
            task_queue,
            worker_identity,
            admitted,
            &http::HeaderMap::new(),
        )
        .await
    }

    /// Both immediate and waiting polls must record the SDK on the fenced pickup
    /// (chasm/lib/activity/statemachine.go:148-151 @ v1.32.0).
    pub(crate) async fn poll_activity_task_with_headers(
        &self,
        namespace_id: &str,
        task_queue: &str,
        worker_identity: &str,
        admitted: Option<&DeploymentVersionTarget>,
        headers: &http::HeaderMap,
    ) -> EdgeResult<Option<PolledActivityTask>> {
        self.ensure_enabled()?;
        let queue = self
            .dispatch_executor
            .as_ref()
            .map(|executor| executor.queue())
            .ok_or_else(|| {
                EdgeError::Internal("activity dispatch queue not attached".to_owned())
            })?;
        // Pull only dispatches that are due now: a backoff-delayed retry dispatch is
        // skipped until its release time, so a worker cannot pick up the next attempt
        // before its backoff elapses (Stage 3.2).
        let now = self.engine.now();
        while let Some(entry) = queue.dequeue_due(namespace_id, task_queue, now, admitted) {
            let snapshot = match self.engine.read_component(&entry.key).await {
                Ok(snapshot) => snapshot,
                // A deleted execution leaves a dangling dispatch; drop and continue.
                Err(ChasmError::ExecutionNotFound) => {
                    queue.forget(&entry.key);
                    continue;
                }
                Err(error) => {
                    queue.retry_pickup(task_queue, entry);
                    return Err(map_chasm_err(error));
                }
            };
            let Some(bytes) = snapshot.data else { continue };
            let state = match ActivityState::decode(bytes.as_slice()) {
                Ok(state) => state,
                Err(error) => {
                    queue.retry_pickup(task_queue, entry);
                    return Err(EdgeError::history_data_loss(&error));
                }
            };
            // Only dispatch the exact attempt the task was scheduled for, and only
            // while still awaiting pickup; anything else is a superseded dispatch.
            if state.status().is_terminal() {
                queue.forget(&entry.key);
            }
            if state.stamp != entry.stamp || state.status() != ActivityStatus::Scheduled {
                continue;
            }
            // Record the start before returning, so the lifecycle advances on
            // pickup even if the worker never responds (the start-to-close timer
            // then fences the lost attempt).
            let started_at = self.engine.now();
            let header = |key: &str| {
                headers
                    .get(key)
                    .and_then(|value| value.to_str().ok())
                    .map(str::to_owned)
            };
            if let Err(error) = self
                .apply_event(
                    entry.key.clone(),
                    ActivityEvent::Started {
                        started_time_nanos: started_at,
                        identity: worker_identity.to_owned(),
                        sdk_name: header("client-name"),
                        sdk_version: header("client-version"),
                    },
                )
                .await
            {
                queue.retry_pickup(task_queue, entry);
                return Err(error);
            }
            let wait = started_at
                .saturating_sub(state.attempt_scheduled_time_nanos)
                .max(0);
            if let Some(name) = self.metric_namespace(&entry.key).await {
                tokeira_runtime::record_activity_pickup(
                    &name,
                    &state.task_queue,
                    std::time::Duration::from_nanos(wait as u64),
                );
            }
            let task_token = ActivityTaskToken::encode(
                &entry.key,
                state.attempt,
                state.stamp,
                self.archetype_id,
                state.version_target.clone(),
            );
            return Ok(Some(PolledActivityTask {
                retry_policy: state.retry_policy,
                version_target: state.version_target,
                task_token,
                activity_id: state.activity_id,
                run_id: entry.key.run_id.clone(),
                activity_type: state.activity_type,
                input: state.input,
                attempt: state.attempt,
                schedule_to_close_nanos: state.schedule_to_close_nanos,
                start_to_close_nanos: state.start_to_close_nanos,
                heartbeat_nanos: state.heartbeat_nanos,
                scheduled_time_nanos: state.scheduled_time_nanos,
                attempt_scheduled_time_nanos: state.attempt_scheduled_time_nanos,
                // The pickup time this poll just recorded (state was read pre-start,
                // so use the time passed into the transition).
                started_time_nanos: started_at,
                priority: state.priority,
                header: state.header,
                heartbeat_details: state.last_heartbeat_details,
            }));
        }
        Ok(None)
    }

    /// Wait for a due dispatch for this namespace's queue and admitted target
    /// without claiming it. Every dispatch wakes every waiter, and a waiter goes
    /// back to waiting unless its own queue has work.
    ///
    /// The shared activity poll may cancel this wait, but never a pickup. Rechecking
    /// after registration closes the empty-check/enqueue race, including a queue's
    /// first dispatch. Both start delay and retry backoff use the CHASM clock.
    pub(crate) async fn wait_for_pollable_activity(
        &self,
        namespace_id: &str,
        task_queue: &str,
        admitted: Option<&DeploymentVersionTarget>,
    ) -> EdgeResult<()> {
        let queue = self
            .dispatch_executor
            .as_ref()
            .map(|executor| executor.queue())
            .ok_or_else(|| {
                EdgeError::Internal("activity dispatch queue not attached".to_owned())
            })?;
        loop {
            let dispatch_available = queue.dispatch_available.notified();
            tokio::pin!(dispatch_available);
            dispatch_available.as_mut().enable();
            if queue.has_pollable_activity(namespace_id, task_queue, self.engine.now(), admitted) {
                return Ok(());
            }
            if let Some(due_at) = queue.next_due_at(namespace_id, task_queue, admitted) {
                let remaining = due_at.saturating_sub(self.engine.now());
                if remaining <= 0 {
                    return Ok(());
                }
                tokio::select! {
                    _ = &mut dispatch_available => {},
                    _ = tokio::time::sleep(std::time::Duration::from_nanos(
                        u64::try_from(remaining).unwrap_or(u64::MAX),
                    )) => {},
                }
            } else {
                dispatch_available.await;
            }
        }
    }

    /// Worker-facing: complete the activity attempt named by `task_token`.
    pub async fn respond_activity_task_completed(
        &self,
        task_token: &[u8],
        request_namespace_id: &str,
        result: Vec<u8>,
        identity: String,
    ) -> EdgeResult<()> {
        self.respond_activity_task_completed_decoded(
            &ActivityTaskToken::decode(task_token)?,
            request_namespace_id,
            result,
            identity,
        )
        .await
    }

    /// Only a by-ID reply (attempt zero) may complete an activity before pickup
    /// (chasm/lib/activity/activity.go:590-592,2046-2054 @ v1.32.0).
    pub(crate) async fn respond_activity_task_completed_decoded(
        &self,
        token: &ActivityTaskToken,
        request_namespace_id: &str,
        result: Vec<u8>,
        identity: String,
    ) -> EdgeResult<()> {
        self.worker_update(token, request_namespace_id, |_, _| {
            if token.attempt == 0 {
                ActivityEvent::CompletedById {
                    result: result.clone(),
                    identity: identity.clone(),
                }
            } else {
                ActivityEvent::Completed {
                    result: result.clone(),
                    identity: identity.clone(),
                }
            }
        })
        .await
        .map(|_| ())
    }

    /// Worker-facing: fail the activity attempt named by `task_token`. `failure` is
    /// the message; `failure_payload` is the full encoded `Failure` proto (so the
    /// describe outcome round-trips the structured failure, not just the message);
    /// `last_heartbeat_details` is the encoded `Payloads` of the worker's last
    /// heartbeat. A present empty message counts as a checkpoint.
    pub async fn respond_activity_task_failed(
        &self,
        task_token: &[u8],
        request_namespace_id: &str,
        failure: String,
        failure_payload: Vec<u8>,
        last_heartbeat_details: Option<Vec<u8>>,
        identity: String,
    ) -> EdgeResult<()> {
        self.respond_activity_task_failed_decoded(
            &ActivityTaskToken::decode(task_token)?,
            request_namespace_id,
            failure,
            failure_payload,
            last_heartbeat_details,
            identity,
        )
        .await
    }

    /// Even empty details count as a heartbeat when the field is present
    /// (chasm/lib/activity/activity.go:629-635 @ v1.32.0).
    pub(crate) async fn respond_activity_task_failed_decoded(
        &self,
        token: &ActivityTaskToken,
        request_namespace_id: &str,
        failure: String,
        failure_payload: Vec<u8>,
        last_heartbeat_details: Option<Vec<u8>>,
        identity: String,
    ) -> EdgeResult<()> {
        // Classify the full failure against the committed attempt before
        // truncating what a retry retains (chasm/lib/activity/activity.go:626-653,1374-1378 @ v1.32.0).
        self.worker_update(token, request_namespace_id, |state, now| {
            let (retryable, override_nanos) =
                classify_worker_failure(&failure_payload, &state.retry_policy);
            // Cancellation wins over a non-retryable failure, which itself
            // wins over an exhausted budget (chasm/lib/activity/activity.go:1430-1441 @ v1.32.0).
            let decision = if retryable || state.status() == ActivityStatus::CancelRequested {
                retry_decision(state, now, override_nanos)
            } else {
                RetryOutcome::Terminal(tokeira_proto::enums::RetryState::NonRetryableFailure)
            };
            match decision {
                RetryOutcome::Reschedule(interval) => {
                    let retained = tokeira_runtime::retained_activity_failure(
                        tokeira_types::Payload::new(failure_payload.clone()),
                    );
                    // The message is stored separately too. Keep it in sync
                    // without decoding the common, unchanged payload again.
                    let message = if retained.data == failure_payload {
                        failure.clone()
                    } else {
                        tokeira_proto::conversions::common::payload_to_failure(&retained).message
                    };
                    ActivityEvent::Rescheduled {
                        failure_payload: retained.data,
                        failure: message,
                        identity: identity.clone(),
                        last_heartbeat_details: last_heartbeat_details.clone(),
                        interval_nanos: interval,
                    }
                }
                RetryOutcome::Terminal(retry_state) => ActivityEvent::Failed {
                    retry_state,
                    failure: failure.clone(),
                    failure_payload: failure_payload.clone(),
                    identity: identity.clone(),
                    last_heartbeat_details: last_heartbeat_details.clone(),
                },
            }
        })
        .await
        .map(|_| ())
    }

    /// Acknowledgment requires an outstanding cancellation on the issuing attempt.
    pub async fn respond_activity_task_canceled(
        &self,
        task_token: &[u8],
        request_namespace_id: &str,
        details: Vec<u8>,
    ) -> EdgeResult<()> {
        self.respond_activity_task_canceled_decoded(
            &ActivityTaskToken::decode(task_token)?,
            request_namespace_id,
            details,
        )
        .await
    }

    /// Only the attempt with a pending cancellation can acknowledge it
    /// (chasm/lib/activity/activity.go:670-675 @ v1.32.0).
    pub(crate) async fn respond_activity_task_canceled_decoded(
        &self,
        token: &ActivityTaskToken,
        request_namespace_id: &str,
        details: Vec<u8>,
    ) -> EdgeResult<()> {
        self.worker_update(token, request_namespace_id, |_, _| {
            ActivityEvent::Canceled {
                details: details.clone(),
            }
        })
        .await
        .map(|_| ())
    }

    // The zero sentinel leaves the live attempt to the fenced mutation.
    // service/frontend/workflow_handler.go:1549,1747,1958,2162 and
    // chasm/lib/activity/activity.go:76,2046-2061 @ v1.32.0.
    //
    // The frontend puts the run ID in the token unchecked; history validates
    // it as it loads the execution (service/history/handler.go:277,404,455,506;
    // service/history/chasm_engine.go:1179-1230 @ v1.32.0).
    async fn by_id_token(
        &self,
        namespace_id: &str,
        activity_id: &str,
        run_id: &str,
    ) -> EdgeResult<Vec<u8>> {
        self.ensure_enabled()?;
        let run_id = if run_id.is_empty() {
            String::new()
        } else {
            standalone_run_id(run_id)?
        };
        self.run_token(namespace_id, activity_id, &run_id).await
    }

    /// The by-ID task token for `run_id` as given, or for the activity's
    /// current run when it is empty.
    async fn run_token(
        &self,
        namespace_id: &str,
        activity_id: &str,
        run_id: &str,
    ) -> EdgeResult<Vec<u8>> {
        let resolved_run = if run_id.is_empty() {
            self.current_run(namespace_id, activity_id)
                .await?
                .ok_or_else(|| {
                    EdgeError::NotFound(format!("activity not found for ID: {activity_id}"))
                })?
        } else {
            run_id.to_owned()
        };
        let key = ExecutionKey::new(namespace_id, activity_id, resolved_run);
        Ok(ActivityTaskToken::encode(
            &key,
            0,
            0,
            self.archetype_id,
            None,
        ))
    }

    /// By-ID completion can supply a result even before the first pickup.
    pub async fn complete_by_id(
        &self,
        namespace_id: &str,
        activity_id: &str,
        run_id: &str,
        result: Vec<u8>,
        identity: String,
    ) -> EdgeResult<()> {
        let token = self.by_id_token(namespace_id, activity_id, run_id).await?;
        self.respond_activity_task_completed(&token, namespace_id, result, identity)
            .await
    }

    /// Fail a standalone activity addressed by id (the `RespondActivityTaskFailed
    /// ById` path). `failure` is the message; `failure_payload` is the full encoded
    /// `Failure` proto so the describe outcome round-trips the structured failure;
    /// `last_heartbeat_details` is the encoded `Payloads` of the worker's last
    /// heartbeat. Omit it to preserve prior progress.
    pub async fn fail_by_id(
        &self,
        namespace_id: &str,
        activity_id: &str,
        run_id: &str,
        failure: String,
        failure_payload: Vec<u8>,
        last_heartbeat_details: Option<Vec<u8>>,
        identity: String,
    ) -> EdgeResult<()> {
        let token = self.by_id_token(namespace_id, activity_id, run_id).await?;
        self.respond_activity_task_failed(
            &token,
            namespace_id,
            failure,
            failure_payload,
            last_heartbeat_details,
            identity,
        )
        .await
    }

    /// Acknowledge cancellation of a standalone activity addressed by id (the
    /// `RespondActivityTaskCanceledById` path).
    pub async fn cancel_by_id(
        &self,
        namespace_id: &str,
        activity_id: &str,
        run_id: &str,
        details: Vec<u8>,
    ) -> EdgeResult<()> {
        let token = self.by_id_token(namespace_id, activity_id, run_id).await?;
        self.respond_activity_task_canceled(&token, namespace_id, details)
            .await
    }

    /// Record a heartbeat for a standalone activity addressed by id (the
    /// `RecordActivityTaskHeartbeatById` path), returning `cancel_requested`.
    /// Synthesizes the by-id token and reuses the by-token heartbeat path; see
    /// `by_id_token` for the v1.32.0 fidelity notes.
    pub async fn heartbeat_by_id(
        &self,
        namespace_id: &str,
        activity_id: &str,
        run_id: &str,
        details: Vec<u8>,
    ) -> EdgeResult<bool> {
        let token = self.by_id_token(namespace_id, activity_id, run_id).await?;
        self.record_heartbeat(&token, namespace_id, details).await
    }

    /// Encode the describe long-poll token: a serialized `ComponentRef` to the
    /// activity root carrying the execution key and the current execution VT — the
    /// shape `ctx.Ref(a)` produces in v1.32.0 (`chasm/lib/activity/activity.go:1916`).
    /// The embedded VT is the point a follow-on long-poll resumes waiting from; the
    /// embedded key is what [`decode_describe_token`](Self::decode_describe_token)
    /// validates the request against. This is deliberately NOT a bare
    /// `VersionedTransition`: a bare clock cannot be validated against the requested
    /// execution, which is what `LongPollTokenFromWrongExecution` /
    /// `LongPollTokenFromDifferentNamespace` require (`activity_standalone_test.go:4417,4457`).
    pub fn encode_describe_token(
        &self,
        key: &ExecutionKey,
        execution_vt: VersionedTransition,
    ) -> Vec<u8> {
        // A root-component ref carries an empty `component_path`, the only input that
        // could make `encode` fail (empty path segment). With no segments it cannot
        // fail, so the `unwrap_or_default` is unreachable rather than a swallowed
        // error path.
        ComponentRef::new(
            key.clone(),
            self.archetype_id,
            execution_vt,
            Vec::new(),
            VersionedTransition::default(),
        )
        .encode()
        .unwrap_or_default()
    }

    /// Decode and validate a describe long-poll token against the requested
    /// execution, returning the execution VT to resume the wait from. Mirrors the
    /// two `chasm.ExecutionStateChanged` failure modes
    /// (`chasm/lib/activity/handler.go:225-228 @ v1.32.0`):
    /// - bytes that are not a well-formed `ComponentRef` → `InvalidArgument
    ///   "invalid long poll token"` (`ErrMalformedComponentRef`);
    /// - a ref whose execution key names a different execution than the request →
    ///   `InvalidArgument "long poll token does not match execution"`
    ///   (`ErrInvalidComponentRef`) — the cross-execution / cross-namespace token
    ///   reuse guard.
    pub fn decode_describe_token(
        &self,
        token: &[u8],
        expected: &ExecutionKey,
    ) -> EdgeResult<VersionedTransition> {
        let reference = ComponentRef::decode(token)
            .map_err(|_| EdgeError::BadRequest("invalid long poll token".to_owned()))?;
        if &reference.execution_key != expected {
            return Err(EdgeError::BadRequest(
                "long poll token does not match execution".to_owned(),
            ));
        }
        Ok(reference.execution_versioned_transition)
    }

    // The attempt can change after admission. Recheck the decoded token's attempt and
    // stamp on every CAS retry (chasm/lib/activity/activity.go:2040-2076 @ v1.32.0).
    async fn worker_update(
        &self,
        token: &ActivityTaskToken,
        namespace: &str,
        event: impl Fn(&ActivityState, i64) -> ActivityEvent,
    ) -> EdgeResult<bool> {
        token.check_namespace(namespace)?;
        self.ensure_enabled()?;
        if token.ref_namespace_id != namespace {
            return Err(EdgeError::BadRequest(
                "token does not match namespace".to_owned(),
            ));
        }
        let key = token.execution_key();
        let reference = self.activity_ref(key.clone());
        let typed = TypedEngine::<ActivityExecution>::new(self.engine.clone());
        let (cancel_requested, committed) = typed.update(&reference, |activity, ctx| {
            let state = activity.activity_state().ok_or(ChasmError::ExecutionNotFound)?;
            if state.status().is_terminal()
                || (token.attempt != 0 && state.attempt != token.attempt)
                || (token.stamp != 0 && state.stamp != 0 && token.stamp != state.stamp)
                || token.version_target.as_ref().is_some_and(|target| Some(target) != state.version_target.as_ref())
            {
                return Err(ChasmError::ExecutionNotFound);
            }
            let event = event(state, ctx.now_unix_nanos());
            let cancel_requested = state.status() == ActivityStatus::CancelRequested;
            if !matches!(state.status(), ActivityStatus::Started | ActivityStatus::CancelRequested)
                && !matches!(event, ActivityEvent::CompletedById { .. })
            {
                return Err(ChasmError::ExecutionNotFound);
            }
            // A valid token alone cannot authorize worker cancellation
            // (chasm/lib/activity/activity.go:670-675 and service/history/consts/const.go:49 @ v1.32.0).
            if matches!(event, ActivityEvent::Canceled { .. }) && !cancel_requested {
                return Err(ChasmError::Validation("unable to mark activity as canceled without activity being request canceled first".into()));
            }
            activity.apply(event, ctx)?;
            Ok(cancel_requested)
        }).await.map_err(|error| match error {
            ChasmError::ExecutionClosed => map_activity_not_found(ChasmError::ExecutionNotFound, &key),
            other => map_activity_not_found(other, &key),
        })?;
        if committed.closed {
            self.forget_dispatch(&key);
        }
        Ok(cancel_requested)
    }

    fn forget_dispatch(&self, key: &ExecutionKey) {
        if let Some(executor) = &self.dispatch_executor {
            executor.queue().forget(key);
        }
    }

    /// Decide a client's command on the live state and apply it in one fenced
    /// commit. `None` answers the call without a commit.
    async fn client_command<R>(
        &self,
        key: &ExecutionKey,
        decide: impl Fn(
            &mut ActivityExecution,
            &mut dyn tokeira_chasm::MutableContext,
        ) -> Result<Option<R>, ChasmError>,
    ) -> EdgeResult<Option<R>> {
        self.ensure_enabled()?;
        let reference = self.activity_ref(key.clone());
        let typed = TypedEngine::<ActivityExecution>::new(self.engine.clone());
        let mut result = typed.update_if(&reference, &decide).await;
        if matches!(result, Err(ChasmError::ExecutionClosed)) {
            // The activity closed after the read, and the engine refuses the write
            // before it compares versions. The closed state holds the answer, and it
            // no longer changes, so deciding once more is enough.
            result = typed.update_if(&reference, &decide).await;
        }
        let applied = result.map_err(|error| map_activity_not_found(error, key))?;
        Ok(applied.map(|(returned, committed)| {
            if committed.closed {
                self.forget_dispatch(key);
            }
            returned
        }))
    }

    /// Drive one activity event through a fenced transition.
    async fn apply_event(&self, key: ExecutionKey, event: ActivityEvent) -> EdgeResult<()> {
        self.ensure_enabled()?;
        let reference = self.activity_ref(key);
        let typed = TypedEngine::<ActivityExecution>::new(self.engine.clone());
        // `update` reads the live state by execution key; the closure is the only
        // place the event is applied, and it may re-run on a fenced conflict.
        let ((), committed) = typed
            .update(&reference, move |activity, ctx| {
                activity.apply(event.clone(), ctx)
            })
            .await
            .map_err(map_chasm_err)?;
        if committed.closed {
            self.forget_dispatch(&reference.execution_key);
        }
        Ok(())
    }

    /// Build a reference addressing an activity execution by key. `update`/`read`
    /// consult only the execution key, so the VT fields are placeholders.
    fn activity_ref(&self, key: ExecutionKey) -> ComponentRef {
        ComponentRef::new(
            key,
            self.archetype_id,
            VersionedTransition::default(),
            Vec::new(),
            VersionedTransition::default(),
        )
    }

    /// Read the live [`ActivityState`] for `key` and its version, or `None` if the
    /// execution does not exist (a deleted/never-created activity). Shared by the timeout
    /// sweeper path. An execution without data reads as an empty state, which has no
    /// deadline.
    async fn load_state(
        &self,
        key: &ExecutionKey,
    ) -> EdgeResult<Option<(VersionedTransition, ActivityState)>> {
        match self.engine.read_component(key).await {
            Ok(snapshot) => {
                let state = ActivityState::decode(snapshot.data.unwrap_or_default().as_slice())
                    .map_err(|e| EdgeError::history_data_loss(&e))?;
                if state.status().is_terminal() {
                    self.forget_dispatch(key);
                }
                Ok(Some((snapshot.execution_vt, state)))
            }
            Err(ChasmError::ExecutionNotFound) => {
                self.forget_dispatch(key);
                Ok(None)
            }
            Err(error) => Err(map_chasm_err(error)),
        }
    }

    /// Fire due activity timeouts and callback retries, returning their next
    /// deadline (`None` when no deadline remains) with the version of the state that
    /// it was read from, or `None` when the execution is gone. This is the edge
    /// half of the runtime timer sweeper (`chasm-activity-timeouts-and-retry`): it
    /// re-derives the due timeout from durable state (history is authority; the armed
    /// timer is a derived hint), then applies it under one fenced transition with
    /// schedule-to-close precedence:
    ///
    /// - schedule-to-start / schedule-to-close → `TimedOut` directly (these never
    ///   retry — `activity_tasks.go` `scheduleToStart`/`scheduleToClose` `Execute @
    ///   v1.32.0` apply `TransitionTimedOut`);
    /// - start-to-close / heartbeat → `tryReschedule` first, falling back to
    ///   `TimedOut` when no retry is possible (`startToClose`/`heartbeat` `Execute @
    ///   v1.32.0`).
    ///
    /// The decision is recomputed inside the closure against committed state, so a
    /// timeout that is no longer due (a heartbeat raced in, the attempt advanced) is a
    /// validate-then-drop no-op. The fenced update is issued only when a timeout is
    /// or callback retry is due, so a not-due sweep does not churn the execution's VT.
    pub async fn evaluate_timeouts(
        &self,
        key: &ExecutionKey,
        now: i64,
    ) -> EdgeResult<Option<(VersionedTransition, Option<i64>)>> {
        self.ensure_enabled()?;
        let Some((version, state)) = self.load_state(key).await? else {
            return Ok(None);
        };
        // Nothing due yet: re-arm to the earliest future deadline without a commit.
        if due_timeout(&state, now).is_none() && due_callback_retries(&state, now).is_empty() {
            return Ok(Some((version, activity_and_callback_deadline(&state))));
        }

        let reference = self.activity_ref(key.clone());
        let typed = TypedEngine::<ActivityExecution>::new(self.engine.clone());
        let (timeout, committed) = typed
            .update(&reference, move |activity, ctx| {
                let state = activity.activity_state().cloned().unwrap_or_default();
                let now = ctx.now_unix_nanos();
                // Public activity completion does not end callback delivery. Apply
                // due retries in attach order, under the same fence as timeout work.
                for id in due_callback_retries(&state, now) {
                    activity.apply(ActivityEvent::CallbackRetryDue { id }, ctx)?;
                }
                // Re-derive against committed state; a raced advance makes this a
                // no-op (validate-then-drop) rather than a wrong timeout.
                let Some(timeout_type) = due_timeout(&state, now) else {
                    return Ok(None);
                };
                let event = timeout_event(&state, timeout_type, now);
                let terminal_age = matches!(event, ActivityEvent::TimedOut { .. }).then(|| {
                    std::time::Duration::from_nanos(
                        now.saturating_sub(state.scheduled_time_nanos).max(0) as u64,
                    )
                });
                activity.apply(event, ctx)?;
                Ok(Some((state, timeout_type, terminal_age)))
            })
            .await
            .map_err(map_chasm_err)?;
        // Only the successful CAS contributes. Callback work can keep a
        // terminal activity's root open, so committed.closed is not the test
        // (chasm/lib/activity/activity_tasks.go:205-220,293-302 @ v1.32.0).
        if let Some((state, kind, age)) = timeout
            && let Some(namespace) = self.metric_namespace(key).await
        {
            tokeira_runtime::ActivityMetrics::standalone(
                &namespace,
                &state.task_queue,
                &state.activity_type,
            )
            .timed_out(kind.as_str(), age);
        }
        if committed.closed {
            self.forget_dispatch(&reference.execution_key);
        }

        // Re-arm to the post-transition next deadline (a retry's new attempt, or
        // `None` once terminal). The state can be newer than the commit above, and then
        // its version has to say so.
        let next = self.load_state(key).await?;
        Ok(next.map(|(version, state)| (version, activity_and_callback_deadline(&state))))
    }
}

/// The retry policy of an activity that a component starts, with its gaps filled. For no
/// policy it is the default one, which Describe also shows for an execution without one.
/// Tokeira uses the release defaults as constants rather than dynamic configuration
/// (`common/retrypolicy/retry_policy.go:74-100 @ v1.32.0`).
///
/// Nothing checks such a policy. So the default maximum saturates here. A client's start
/// lets the product wrap and then refuses a negative one, and unchecked that one would
/// retry at once, without end (`crate::grpc::translate::standalone_activity_options`).
pub(crate) fn defaulted_retry_policy(
    policy: Option<&tokeira_proto::common::RetryPolicy>,
) -> tokeira_proto::common::RetryPolicy {
    // EnsureDefaults: InitialInterval 1s, BackoffCoefficient 2.0, MaximumInterval
    // 100 × InitialInterval, MaximumAttempts 0 (unlimited).
    let mut normalized = policy.cloned().unwrap_or_default();
    if retry_duration_nanos(normalized.initial_interval.as_ref()) == 0 {
        normalized.initial_interval = Some(prost_types::Duration {
            seconds: 1,
            nanos: 0,
        });
    }
    if normalized.backoff_coefficient == 0.0 {
        normalized.backoff_coefficient = 2.0;
    }
    if retry_duration_nanos(normalized.maximum_interval.as_ref()) == 0 {
        // DefaultDefaultRetrySettings.MaximumIntervalCoefficient = 100.
        let maximum =
            retry_duration_nanos(normalized.initial_interval.as_ref()).saturating_mul(100);
        normalized.maximum_interval = Some(prost_types::Duration {
            seconds: maximum / 1_000_000_000,
            nanos: (maximum % 1_000_000_000) as i32,
        });
    }
    if normalized.maximum_attempts != 1 {
        for duration in [
            &mut normalized.initial_interval,
            &mut normalized.maximum_interval,
        ] {
            if let Some(value) = duration.as_mut()
                && let Ok(capped) =
                    crate::grpc::translate::validate_and_cap_proto_duration(Some(value))
            {
                *value = tokeira_proto::conversions::common::to_proto_duration(capped);
            }
        }
    }
    normalized
}

fn retry_duration_nanos(duration: Option<&prost_types::Duration>) -> i64 {
    duration.map_or(0, |value| {
        value
            .seconds
            .saturating_mul(1_000_000_000)
            .saturating_add(i64::from(value.nanos))
    })
}

/// Fold the normalized policy exactly once for both wire and executor starts.
pub(crate) fn retry_policy_fields(
    policy: &tokeira_proto::common::RetryPolicy,
) -> (i64, f64, i64, i32) {
    (
        retry_duration_nanos(policy.initial_interval.as_ref()),
        policy.backoff_coefficient,
        retry_duration_nanos(policy.maximum_interval.as_ref()),
        policy.maximum_attempts,
    )
}

/// Shared admission and creation path for public starts and staged activity tasks.
///
/// `start_limit` is set only for a client's `StartActivityExecution`; a staged
/// task is the engine's own start and never asks it.
pub(crate) async fn start_activity(
    engine: &Arc<ChasmEngine>,
    config: &ActivityConfig,
    max_id_length: usize,
    start_limit: Option<&StartLimit>,
    shared_forms: SharedForms,
    req: StartActivity,
) -> EdgeResult<StartActivityOutcome> {
    let normalized = validate_and_normalize(&ActivityRequest {
        callbacks: req.callbacks.clone(),
        version_target: req.version_target.clone(),
        activity_id: req.activity_id.clone(),
        activity_type: req.activity_type.clone(),
        task_queue: req.task_queue.clone(),
        schedule_to_start_nanos: req.schedule_to_start_nanos,
        schedule_to_close_nanos: req.schedule_to_close_nanos,
        start_to_close_nanos: req.start_to_close_nanos,
        heartbeat_nanos: req.heartbeat_nanos,
        run_timeout_nanos: req.run_timeout_nanos,
        max_id_length,
    })
    .map_err(map_chasm_err)?;
    // 0.9.1 waits for the delay, but counts the schedule-to-close timeout from
    // the request (`crates/tokeira-chasm-activity/src/timeouts.rs @ v0.9.1`).
    // On a node of 0.9.1, and on every node once one has written the activity
    // back without its delay, the timeout is short by the delay. One that isn't
    // longer than the delay is over before the activity could start. Checked
    // here, next to the write, so that no start misses it.
    if shared_forms == SharedForms::Previous && req.start_delay_nanos.is_some_and(|delay| delay > 0)
    {
        return Err(UpgradeNotFinished.into());
    }

    let key = ExecutionKey::new(
        req.namespace_id.clone(),
        req.activity_id.clone(),
        req.run_id.clone(),
    );
    let state = ActivityState {
        start_delay_nanos: req.start_delay_nanos,
        version_target: req.version_target,
        activity_id: req.activity_id,
        activity_type: req.activity_type,
        task_queue: req.task_queue,
        input: req.input,
        schedule_to_start_nanos: normalized.schedule_to_start_nanos,
        schedule_to_close_nanos: normalized.schedule_to_close_nanos,
        start_to_close_nanos: normalized.start_to_close_nanos,
        heartbeat_nanos: normalized.heartbeat_nanos,
        header: req.header,
        retry_policy: req.retry_policy,
        retry_initial_interval_nanos: req.retry_initial_interval_nanos,
        retry_backoff_coefficient: req.retry_backoff_coefficient,
        retry_maximum_interval_nanos: req.retry_maximum_interval_nanos,
        maximum_attempts: req.maximum_attempts,
        priority: req.priority,
        search_attributes: req.search_attributes,
        user_metadata: req.user_metadata,
        ..ActivityState::default()
    };

    let typed = TypedEngine::<ActivityExecution>::new(engine.clone());
    let request_id = req.request_id.clone().unwrap_or_default();
    // The per-request limit cannot bound accumulated links across starts
    // (common/dynamicconfig/constants.go:1110-1119 @ v1.32.0).
    const MAX_LINKS: i64 = 2_000;
    #[cfg(feature = "conformance")]
    let limit = crate::conformance::overrides::reads()
        .get_i64("chasm.maxLinksPerComponent")
        .unwrap_or(MAX_LINKS);
    #[cfg(not(feature = "conformance"))]
    let limit = MAX_LINKS;
    let attach = |activity: &mut ActivityExecution,
                  ctx: &mut dyn tokeira_chasm::MutableContext,
                  creating: bool| {
        let callbacks = (creating || req.attach_callbacks) && !req.callbacks.is_empty();
        if callbacks {
            activity.apply(
                ActivityEvent::CallbacksAttached {
                    request_id: request_id.clone(),
                    callbacks: req.callbacks.clone(),
                    max_callbacks: config.max_callbacks_per_execution,
                },
                ctx,
            )?;
        }
        let links = (creating || req.attach_links)
            && activity.attach_links(&request_id, &req.links, limit)?;
        Ok::<_, ChasmError>(callbacks || links)
    };
    let create = &attach;
    // The CHASM engine runs the initializer only once the business-id policy has
    // decided to create the execution, and before anything is written, so the
    // start limit is asked there. A fenced create re-runs the initializer, and
    // the place the call already holds stays taken: it asks once. `refused`
    // tells the abort the limit caused apart from the engine's own errors.
    let admitted = AtomicBool::new(start_limit.is_none());
    let refused = AtomicBool::new(false);
    let (admitted, refused) = (&admitted, &refused);
    // The handler schedules inside StartExecution, not in a later commit
    // (`chasm/lib/activity/handler.go @ v1.32.0`). An attach
    // rejection aborts creation; idempotent starts never reapply this initializer.
    let outcome = typed
        .start_with(
            key,
            state,
            req.request_id,
            req.policy,
            move |activity, ctx| {
                if let Some(limit) = start_limit
                    && !admitted.load(Ordering::Relaxed)
                {
                    if let Err(refusal) = limit.admit(StartCall::StartActivityExecution) {
                        refused.store(true, Ordering::Relaxed);
                        return Err(ChasmError::FailedPrecondition(refusal.to_string()));
                    }
                    admitted.store(true, Ordering::Relaxed);
                }
                create(activity, ctx, true)?;
                activity.apply(ActivityEvent::Scheduled, ctx)
            },
        )
        .await
        .map_err(|error| {
            if refused.load(Ordering::Relaxed) {
                EdgeError::StartRefusedForLoad(StartRefusedForLoad.to_string())
            } else {
                map_chasm_err(error)
            }
        })?;
    // Apply conflict options to the resolved run, even if a different run
    // becomes current during this call. Recheck request id and capacity on
    // each fenced retry (chasm/lib/activity/handler.go:133-164 @ v1.32.0).
    if !outcome.created
        && ((req.attach_links && !req.links.is_empty())
            || (req.attach_callbacks && !req.callbacks.is_empty()))
    {
        typed
            .update_if(&outcome.reference, |activity, ctx| {
                Ok(attach(activity, ctx, false)?.then_some(()))
            })
            .await
            .map_err(|error| match error {
                ChasmError::ExecutionClosed => {
                    EdgeError::FailedPrecondition("cannot attach links to a closed activity".into())
                }
                other => map_chasm_err(other),
            })?;
    }
    Ok(StartActivityOutcome {
        reference: outcome.reference,
        started: outcome.created,
    })
}

fn activity_and_callback_deadline(state: &ActivityState) -> Option<i64> {
    next_timeout_deadline(state)
        .into_iter()
        .chain(next_callback_retry_deadline(state))
        .min()
}

/// Decode an activity snapshot into an [`ActivityDescription`].
fn description_from(
    data: Option<Vec<u8>>,
    execution_vt: VersionedTransition,
    state_size_bytes: i64,
) -> EdgeResult<ActivityDescription> {
    let bytes =
        data.ok_or_else(|| EdgeError::NotFound("activity execution not found".to_owned()))?;
    let state =
        ActivityState::decode(bytes.as_slice()).map_err(|e| EdgeError::history_data_loss(&e))?;
    Ok(ActivityDescription {
        state_size_bytes,
        total_heartbeat_count: state.total_heartbeat_count,
        status: state.status(),
        execution_time_nanos: state.first_dispatch_nanos(),
        links: state
            .request_links
            .into_iter()
            .flat_map(|entry| entry.links)
            .collect(),
        start_delay_nanos: state.start_delay_nanos,
        sdk_name: state.sdk_name.unwrap_or_default(),
        sdk_version: state.sdk_version.unwrap_or_default(),
        retry_state: state.retry_state.unwrap_or_default(),
        callbacks: state.callbacks,
        attempt: state.attempt,
        activity_type: state.activity_type,
        task_queue: state.task_queue,
        input: state.input,
        result: state.result,
        failure: state.failure,
        failure_payload: state.failure_payload,
        attempt_failure_payload: state.attempt_failure_payload,
        schedule_to_close_nanos: state.schedule_to_close_nanos,
        schedule_to_start_nanos: state.schedule_to_start_nanos,
        start_to_close_nanos: state.start_to_close_nanos,
        heartbeat_nanos: state.heartbeat_nanos,
        scheduled_time_nanos: state.scheduled_time_nanos,
        attempt_scheduled_time_nanos: state.attempt_scheduled_time_nanos,
        started_time_nanos: state.started_time_nanos,
        worker_identity: state.last_worker_identity,
        close_time_nanos: state.close_time_nanos,
        header: state.header,
        retry_policy: state.retry_policy,
        priority: state.priority,
        search_attributes: state.search_attributes,
        user_metadata: state.user_metadata,
        execution_vt,
        heartbeat_details: state.last_heartbeat_details,
        cancel_request_id: state.cancel_request_id,
        cancel_reason: state.cancel_reason,
        cancel_identity: state.cancel_identity,
        canceled_details: state.canceled_details,
        terminate_request_id: state.terminate_request_id,
        terminate_identity: state.terminate_identity,
        last_attempt_complete_time_nanos: state.last_attempt_complete_time_nanos,
        current_retry_interval_nanos: state.current_retry_interval_nanos,
    })
}

/// Encode a client's text as the one payload that `payload.EncodeString` makes
/// (`common/payload/payload.go:20-24 @ v1.32.0`), so an SDK decodes it as a string.
/// Go's JSON also escapes the characters that serde_json leaves alone below
/// (`encoding/json/encode.go` in Go 1.26.8), and the outcome must be the same bytes.
/// Empty text still gives a payload.
fn text_details(text: &str) -> Vec<u8> {
    let mut data = serde_json::Value::from(text).to_string();
    for (plain, escaped) in [
        ('&', "\\u0026"),
        ('<', "\\u003c"),
        ('>', "\\u003e"),
        ('\u{2028}', "\\u2028"),
        ('\u{2029}', "\\u2029"),
    ] {
        if data.contains(plain) {
            data = data.replace(plain, escaped);
        }
    }
    Payloads {
        payloads: vec![Payload {
            metadata: [("encoding".to_owned(), b"json/plain".to_vec())].into(),
            data: data.into_bytes(),
            ..Default::default()
        }],
    }
    .encode_to_vec()
}

/// Both by-ID and polled tokens refer to the activity by business ID. CHASM
/// names that ID even for a missing attempt inside the update
/// (service/history/chasm_engine.go:520-528,1335-1355 @ v1.32.0).
fn map_activity_not_found(error: ChasmError, key: &ExecutionKey) -> EdgeError {
    match error {
        ChasmError::ExecutionNotFound => {
            EdgeError::NotFound(format!("activity not found for ID: {}", key.business_id))
        }
        other => map_chasm_err(other),
    }
}

fn map_chasm_err(error: ChasmError) -> EdgeError {
    match error {
        ChasmError::Validation(message) => EdgeError::BadRequest(message),
        ChasmError::FailedPrecondition(message) => EdgeError::FailedPrecondition(message),
        ChasmError::ExecutionNotFound => {
            EdgeError::NotFound("activity execution not found".to_owned())
        }
        ChasmError::ExecutionClosed => {
            EdgeError::FailedPrecondition("activity execution is closed".to_owned())
        }
        ChasmError::BusinessIdConflict(message) => EdgeError::AlreadyExists(message),
        // Surface the targeted release's typed ActivityExecutionAlreadyStarted: the
        // edge encodes code AlreadyExists + the ActivityExecutionAlreadyStartedFailure
        // detail (RunId/StartRequestId) so the SDK's ErrorAs recovers it
        // (`chasm/lib/activity/handler.go:117 @ v1.32.0`).
        ChasmError::BusinessIdAlreadyStarted {
            run_id,
            request_id,
            message,
        } => EdgeError::ActivityExecutionAlreadyStarted {
            message,
            run_id,
            start_request_id: request_id,
        },
        ChasmError::Unsupported(message) => EdgeError::Unimplemented(message),
        ChasmError::IllegalTransition { from, event } => EdgeError::FailedPrecondition(format!(
            "illegal activity transition: {event} from {from}"
        )),
        ChasmError::StaleStamp => {
            EdgeError::FailedPrecondition("activity attempt superseded".to_owned())
        }
        ChasmError::StaleReference => {
            EdgeError::FailedPrecondition("stale activity reference".to_owned())
        }
        // v1.32.0 answers a failed write condition with UNAVAILABLE
        // (service/history/chasm_engine.go:1314-1325 @ v1.32.0).
        ChasmError::RetriesExhausted { .. } | ChasmError::StoreConflict(_) => {
            tracing::warn!(%error, "a standalone activity's call met a conflict in all of its tries");
            EdgeError::ServiceUnavailable(CONFLICTS_EXHAUSTED.to_owned())
        }
        // The engine classifies decode failures before erasing their types.
        // Other internal failures can name a run too and must stay masked.
        ChasmError::Internal(message) => {
            crate::workflow_service::masked_internal_error(&message, "standalone activity")
        }
        ChasmError::Unavailable(message) => EdgeError::ServiceUnavailable(message),
        ChasmError::StoreUnavailable(message) => EdgeError::StoreUnavailable(message),
        ChasmError::StoreAtCapacity => EdgeError::PersistenceLimitExceeded,
        // `ChasmError` is `#[non_exhaustive]`; surface any future variant safely.
        other => EdgeError::Internal(format!("unexpected chasm error: {other}")),
    }
}

/// Standalone failures use the outer failure kind, including synthetic
/// failures accepted by ID. A wrapper does not inherit its cause's decision
/// (chasm/lib/activity/activity.go:626-643 and
/// common/retrypolicy/retry_policy.go:21-63 @ v1.32.0).
fn classify_worker_failure(failure_payload: &[u8], retry_policy_bytes: &[u8]) -> (bool, i64) {
    let Ok(failure) = Failure::decode(failure_payload) else {
        return (false, 0);
    };
    let excluded = |name: &str| {
        tokeira_proto::common::RetryPolicy::decode(retry_policy_bytes)
            .is_ok_and(|policy| policy.non_retryable_error_types.iter().any(|t| t == name))
    };
    match failure.failure_info {
        Some(FailureInfo::TerminatedFailureInfo(_) | FailureInfo::CanceledFailureInfo(_)) => {
            (false, 0)
        }
        Some(FailureInfo::TimeoutFailureInfo(info)) => {
            let name = match info.timeout_type() {
                TimeoutType::StartToClose => "TemporalTimeout:StartToClose",
                TimeoutType::Heartbeat => "TemporalTimeout:Heartbeat",
                _ => return (false, 0),
            };
            (!excluded(name), 0)
        }
        Some(FailureInfo::ServerFailureInfo(info)) => (!info.non_retryable, 0),
        Some(FailureInfo::ApplicationFailureInfo(info)) => {
            if info.non_retryable || excluded(&info.r#type) {
                return (false, 0);
            }
            let delay = info
                .next_retry_delay
                .map(|d| {
                    d.seconds
                        .saturating_mul(1_000_000_000)
                        .saturating_add(i64::from(d.nanos))
                })
                .unwrap_or_default();
            (true, delay)
        }
        // A nil failure decodes as an empty proto, with the same default
        // decision as an unknown failure or a wrapper.
        _ => (true, 0),
    }
}

/// The bridge is the runtime sweeper's [`TimeoutEvaluator`]: it owns the activity
/// timeout semantics (over the pure crate), so the runtime fires timers without
/// depending on the edge. Delegates to the inherent
/// [`evaluate_timeouts`](ActivityBridge::evaluate_timeouts).
#[async_trait::async_trait]
impl TimeoutEvaluator for ActivityBridge {
    async fn evaluate_timeouts(
        &self,
        key: &ExecutionKey,
        now: i64,
    ) -> anyhow::Result<Option<(VersionedTransition, Option<i64>)>> {
        ActivityBridge::evaluate_timeouts(self, key, now)
            .await
            .map_err(|e| anyhow::anyhow!("evaluate activity timeouts: {e}"))
    }
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn dispatch_snapshot_is_owned_ordered_and_observational() {
        let queue = ActivityDispatchQueue::new();
        for (namespace, name, id) in [
            ("ns-2", "a", "fourth"),
            ("ns-1", "z", "third"),
            ("ns-1", "a", "second"),
            ("ns-1", "a", "first"),
        ] {
            queue.enqueue(
                name.into(),
                DispatchEntry {
                    key: ExecutionKey::new(namespace, id, "run"),
                    stamp: 1,
                    target: None,
                    fire_at: Some(42),
                },
            );
        }
        let mut notified = Box::pin(queue.dispatch_available.notified());
        notified.as_mut().enable();
        let snapshot = queue.snapshot();
        assert_eq!(
            snapshot
                .iter()
                .map(|entry| (entry.task_queue.as_str(), entry.key.business_id.as_str()))
                .collect::<Vec<_>>(),
            vec![
                ("a", "second"),
                ("a", "first"),
                ("z", "third"),
                ("a", "fourth")
            ]
        );
        assert_eq!(queue.snapshot(), snapshot);
        tokio::select! {
            biased;
            _ = &mut notified => panic!("snapshot must not wake pollers"),
            _ = std::future::ready(()) => {}
        }
        let mut detached = snapshot.clone();
        detached[0].key.business_id = "mutated copy".into();
        assert_eq!(queue.snapshot(), snapshot);
        for entry in snapshot {
            let picked = queue
                .dequeue_due(&entry.key.namespace_id, &entry.task_queue, 42, None)
                .unwrap();
            assert_eq!(picked.key, entry.key);
            assert_eq!(picked.stamp, entry.stamp);
            assert_eq!(picked.fire_at, entry.fire_at);
            assert_eq!(picked.target, entry.target);
        }
        assert!(queue.snapshot().is_empty());
    }

    mod extension_properties;
    mod worker_failure;
    use super::*;
    use std::sync::atomic::AtomicI64;
    use tokeira_chasm::{DispatchableTask, Library, Registry};

    #[test]
    fn a_damaged_activity_fails_the_call_without_naming_the_run() {
        let error = description_from(Some(vec![0xff]), VersionedTransition::default(), 1)
            .expect_err("truncated activity");
        let status = tonic::Status::from(error);
        assert_eq!(status.code(), tonic::Code::Unavailable);
        assert_eq!(status.message(), "internal history service error");
    }

    #[test]
    fn a_transition_that_lost_every_try_is_unavailable() {
        for error in [
            ChasmError::RetriesExhausted { attempts: 16 },
            ChasmError::StoreConflict("load execution: run-7".to_owned()),
        ] {
            let status = tonic::Status::from(map_chasm_err(error));
            assert_eq!(status.code(), tonic::Code::Unavailable);
            assert_eq!(status.message(), CONFLICTS_EXHAUSTED);
        }
    }

    #[test]
    fn dispatch_queue_dedupes_until_forget_and_preserves_failed_pickups() {
        let queue = ActivityDispatchQueue::new();
        let entry = DispatchEntry {
            key: ExecutionKey::new("ns", "id", "run"),
            stamp: 1,
            fire_at: None,
            target: None,
        };
        queue.enqueue("q".into(), entry.clone());
        queue.enqueue("q".into(), entry.clone());
        let popped = queue.dequeue_due("ns", "q", 0, None).unwrap();
        assert!(queue.dequeue_due("ns", "q", 0, None).is_none());
        queue.enqueue("q".into(), entry.clone());
        assert!(queue.dequeue_due("ns", "q", 0, None).is_none());
        queue.retry_pickup("q", popped);
        assert!(queue.dequeue_due("ns", "q", 0, None).is_some());
        queue.forget(&entry.key);
        queue.enqueue("q".into(), entry.clone());
        assert!(queue.dequeue_due("ns", "q", 0, None).is_some());
        queue.enqueue(
            "q".into(),
            DispatchEntry {
                stamp: 2,
                ..entry.clone()
            },
        );
        queue.forget(&entry.key);
        assert!(queue.dequeue_due("ns", "q", 0, None).is_none());
    }

    use tokeira_chasm_activity::ActivityLibrary;
    use tokeira_projection::{
        CountActivityExecutionsRequest, InMemoryVisibilityStore, ListActivityExecutionsRequest,
        VisibilityApi, VisibilityQueryService, VisibilitySink as ProjStoreSink,
    };
    use tokeira_runtime::chasm::{
        ChasmEngineConfig, ChasmTimerSweeper, CollectingDispatchSink, CollectingVisibilitySink,
        DispatchMultiplexer, DispatchSink, ProjectionVisibilitySink,
    };
    use tokeira_storage::{
        ChasmNodeRepository, InMemoryChasmNodeStore,
        test_hooks::{
            StoreCall, StoreCompletion, StoreDecision, StoreFault, StoreHook, TaskKey, in_task,
            repository::HookedRepository,
        },
    };

    const SEC: i64 = 1_000_000_000;
    #[cfg(feature = "conformance")]
    static CONFORMANCE_OVERRIDE_TEST_LOCK: tokio::sync::Mutex<()> =
        tokio::sync::Mutex::const_new(());

    fn engine() -> Arc<ChasmEngine> {
        engine_on(Arc::new(InMemoryChasmNodeStore::new()))
    }

    fn engine_on(store: Arc<dyn ChasmNodeRepository>) -> Arc<ChasmEngine> {
        let mut builder = Registry::builder();
        ActivityLibrary::register(&mut builder).expect("register activity library");
        let registry = Arc::new(builder.build());
        Arc::new(ChasmEngine::new(
            store,
            registry,
            Arc::new(CollectingDispatchSink::default()),
            Arc::new(CollectingVisibilitySink::default()),
        ))
    }

    #[tokio::test]
    async fn standalone_deadline_preserves_earlier_schedule_to_start_type() {
        let engine = engine();
        let bridge = Arc::new(ActivityBridge::new(
            engine.clone(),
            ActivityConfig {
                enable_standalone: true,
                ..Default::default()
            },
            1000,
        ));
        let mut request = start_request();
        request.schedule_to_start_nanos = 200_000_000;
        request.schedule_to_close_nanos = 250_000_000;
        let key = key_of(&request);
        let reference = bridge.start(request).await.unwrap().reference;
        let cancel = tokio_util::sync::CancellationToken::new();
        let sweeper = tokeira_runtime::chasm::ChasmTimerSweeper::new(engine)
            .with_evaluator(bridge.archetype_id, bridge.clone());
        let wait = async {
            let result = tokio::time::timeout(
                std::time::Duration::from_secs(3),
                bridge.poll(key, reference.execution_versioned_transition),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(result.status, ActivityStatus::TimedOut);
            assert!(
                result.failure.contains("ScheduleToStart"),
                "{}",
                result.failure
            );
            cancel.cancel();
        };
        tokio::join!(
            sweeper.run(std::time::Duration::from_secs(3600), cancel.clone()),
            wait
        );
    }

    /// Gives the next attempt that is handed out to a worker of another node at once, and
    /// lets the clock go on by a second before.
    #[derive(Default)]
    struct TakenElsewhere(Mutex<Option<ActivityBridge>>, Arc<AtomicI64>);
    #[async_trait::async_trait]
    impl DispatchSink for TakenElsewhere {
        async fn dispatch(
            &self,
            key: &ExecutionKey,
            _: Vec<DispatchableTask>,
        ) -> anyhow::Result<()> {
            let node = self.0.lock().unwrap().take();
            if let Some(node) = node {
                let started = self.1.fetch_add(SEC, Ordering::SeqCst) + SEC;
                node.record_started(key.clone(), started, "worker".into())
                    .await
                    .unwrap();
            }
            Ok(())
        }
    }

    // A sweep times an attempt out and hands out the next one. A worker takes that before
    // the sweep reads the next deadline, and the answer to the worker's commit is late.
    // Nothing but the sweep can time the new attempt then. A second node on the same store
    // stands for the late answer here, because the first one never hears of its commits.
    #[tokio::test]
    async fn a_sweep_times_an_attempt_that_began_while_it_ran() {
        let store: Arc<dyn ChasmNodeRepository> = Arc::new(InMemoryChasmNodeStore::new());
        let clock = Arc::new(AtomicI64::new(100 * SEC));
        let node = |dispatch: Arc<dyn DispatchSink>| {
            let mut registry = Registry::builder();
            ActivityLibrary::register(&mut registry).unwrap();
            let clock = clock.clone();
            let engine = ChasmEngine::new(
                store.clone(),
                Arc::new(registry.build()),
                dispatch,
                Arc::new(CollectingVisibilitySink::default()),
            )
            .with_clock(Arc::new(move || clock.load(Ordering::SeqCst)));
            let config = ActivityConfig {
                enable_standalone: true,
                ..Default::default()
            };
            ActivityBridge::new(Arc::new(engine), config, 1000)
        };
        let dispatch = Arc::new(TakenElsewhere(Mutex::default(), clock.clone()));
        let bridge = Arc::new(node(dispatch.clone()));
        let sweeper = ChasmTimerSweeper::new(bridge.engine.clone())
            .with_evaluator(bridge.archetype_id, bridge.clone());

        let mut request = start_request();
        request.schedule_to_start_nanos = 6 * SEC;
        request.schedule_to_close_nanos = 6 * SEC;
        request.start_to_close_nanos = SEC;
        request.maximum_attempts = 3;
        let key = key_of(&request);
        bridge.start(request).await.unwrap();
        bridge
            .record_started(key.clone(), bridge.now(), "worker".into())
            .await
            .unwrap();

        *dispatch.0.lock().unwrap() = Some(node(Arc::new(CollectingDispatchSink::default())));
        clock.store(101 * SEC, Ordering::SeqCst);
        assert_eq!(sweeper.sweep_once().await, 1);
        let second = bridge.describe(key.clone()).await.unwrap();
        assert_eq!(second.status, ActivityStatus::Started);
        assert_eq!((second.attempt, bridge.now()), (2, 102 * SEC));

        // The third attempt comes two seconds after the timeout. If that fired at 104, the
        // third would come too late for the activity, which ends at 106.
        clock.store(103 * SEC, Ordering::SeqCst);
        sweeper.sweep_once().await;
        let third = bridge.describe(key).await.unwrap();
        assert_eq!(third.status, ActivityStatus::Scheduled);
        assert_eq!(third.attempt, 3);
    }

    fn bridge(enabled: bool) -> ActivityBridge {
        ActivityBridge::new(
            engine(),
            ActivityConfig {
                enable_standalone: enabled,
                ..ActivityConfig::default()
            },
            1000,
        )
    }

    fn start_request() -> StartActivity {
        StartActivity {
            links: Vec::new(),
            attach_links: false,
            attach_callbacks: false,
            start_delay_nanos: None,
            callbacks: Vec::new(),
            version_target: None,
            namespace_id: uuid::Uuid::new_v4().to_string(),
            activity_id: "act-1".to_owned(),
            run_id: uuid::Uuid::new_v4().to_string(),
            activity_type: "PaymentActivity".to_owned(),
            task_queue: "payments".to_owned(),
            input: vec![1, 2, 3],
            schedule_to_start_nanos: 0,
            schedule_to_close_nanos: 0,
            start_to_close_nanos: 10 * SEC,
            heartbeat_nanos: 0,
            run_timeout_nanos: 0,
            request_id: Some("req-1".to_owned()),
            policy: BusinessIdPolicy::default(),
            header: Vec::new(),
            retry_policy: Vec::new(),
            retry_initial_interval_nanos: SEC,
            retry_backoff_coefficient: 2.0,
            retry_maximum_interval_nanos: 100 * SEC,
            maximum_attempts: 0,
            priority: Vec::new(),
            search_attributes: Vec::new(),
            user_metadata: Vec::new(),
        }
    }

    /// Build a Start sharing a business id (`namespace_id` + `activity_id`) with a
    /// fresh run id, so repeated calls collide on the current-run pointer the way
    /// the id reuse/conflict matrix expects.
    fn start_with(
        namespace_id: &str,
        activity_id: &str,
        request_id: &str,
        policy: BusinessIdPolicy,
    ) -> StartActivity {
        StartActivity {
            links: Vec::new(),
            attach_links: false,
            attach_callbacks: false,
            start_delay_nanos: None,
            callbacks: Vec::new(),
            version_target: None,
            namespace_id: namespace_id.to_owned(),
            activity_id: activity_id.to_owned(),
            run_id: uuid::Uuid::new_v4().to_string(),
            activity_type: "PaymentActivity".to_owned(),
            task_queue: "payments".to_owned(),
            input: vec![1, 2, 3],
            schedule_to_start_nanos: 0,
            schedule_to_close_nanos: 0,
            start_to_close_nanos: 10 * SEC,
            heartbeat_nanos: 0,
            run_timeout_nanos: 0,
            request_id: Some(request_id.to_owned()),
            policy,
            header: Vec::new(),
            retry_policy: Vec::new(),
            retry_initial_interval_nanos: SEC,
            retry_backoff_coefficient: 2.0,
            retry_maximum_interval_nanos: 100 * SEC,
            maximum_attempts: 0,
            priority: Vec::new(),
            search_attributes: Vec::new(),
            user_metadata: Vec::new(),
        }
    }

    // Feature: activity-executions-first-class, task 1.3 (conflict policy, live run):
    // Fail rejects a second Start with AlreadyStarted naming the current run; the
    // same request id is idempotent; UseExisting returns the live run without
    // creating one. Ground truth: chasm_engine.go:1021-1052 + activity_standalone_test.go
    // TestIDConflictPolicy @ v1.32.0.
    #[tokio::test]
    async fn conflict_policy_against_live_run() {
        use tokeira_chasm::{BusinessIdConflictPolicy, BusinessIdReusePolicy};
        let bridge = bridge(true);
        let ns = uuid::Uuid::new_v4().to_string();
        let first = bridge
            .start(start_with(
                &ns,
                "act-c",
                "req-first",
                BusinessIdPolicy::default(),
            ))
            .await
            .expect("first start");
        assert!(first.started);
        let first_run = first.reference.execution_key.run_id.clone();

        // Default conflict policy is Fail: a different-request-id Start is rejected.
        let err = bridge
            .start(start_with(
                &ns,
                "act-c",
                "req-other",
                BusinessIdPolicy::default(),
            ))
            .await
            .expect_err("Fail must reject a live run");
        assert!(
            matches!(err, EdgeError::ActivityExecutionAlreadyStarted { .. }),
            "got {err:?}"
        );

        // Same request id as the current run is idempotent: existing run, not started.
        let same = bridge
            .start(start_with(
                &ns,
                "act-c",
                "req-first",
                BusinessIdPolicy::default(),
            ))
            .await
            .expect("same request id returns existing");
        assert!(!same.started);
        assert_eq!(same.reference.execution_key.run_id, first_run);

        // UseExisting returns the live run without creating a new one.
        let use_existing = bridge
            .start(start_with(
                &ns,
                "act-c",
                "req-use",
                BusinessIdPolicy {
                    reuse: BusinessIdReusePolicy::AllowDuplicate,
                    conflict: BusinessIdConflictPolicy::UseExisting,
                },
            ))
            .await
            .expect("UseExisting returns existing");
        assert!(!use_existing.started);
        assert_eq!(use_existing.reference.execution_key.run_id, first_run);
    }

    /// Set `limit` with `places` left for all the time the clock reaches in a
    /// test. An overload that starts far ahead of the clock sets it there, and
    /// a bucket earns nothing before the time it was filled.
    fn leave_places(limit: &tokeira_runtime::StartLimit, places: usize) {
        const BURST: usize = 10;
        let call = StartCall::StartActivityExecution;
        let overloaded = [tokeira_runtime::admission::SignalReading {
            signal: "activation_wait",
            value: Some(1.0),
            target: Some(0.5),
        }];
        let mut now = std::time::Duration::from_secs(1_000_000_000);
        for _ in 0..5 {
            now += std::time::Duration::from_secs(1);
            for _ in 0..BURST {
                limit.admit_at(now, call).expect("an open limit admits");
            }
            limit.tick_at(now, &overloaded);
        }
        assert_eq!(limit.limit(), Some(10.0));
        for _ in places..BURST {
            limit.admit_at(now, call).expect("a set limit's burst");
        }
    }

    // Feature: load-driven-admission: a start refused for load writes nothing
    // and answers the overloaded refusal.
    #[tokio::test]
    async fn a_start_refused_for_load_creates_no_execution() {
        let limit = Arc::new(tokeira_runtime::StartLimit::new(true));
        leave_places(&limit, 0);
        let bridge = bridge(true).with_start_limit(Some(limit));
        let ns = uuid::Uuid::new_v4().to_string();
        let request = start_with(&ns, "act-load", "req-load", BusinessIdPolicy::default());
        let key = ExecutionKey::new(ns.clone(), "act-load".to_owned(), request.run_id.clone());
        let error = bridge
            .start(request)
            .await
            .expect_err("the start is refused");
        assert!(
            matches!(
                &error,
                EdgeError::StartRefusedForLoad(message)
                    if message == "The server is at capacity; retry the start after a backoff."
            ),
            "got {error:?}"
        );
        assert!(matches!(
            bridge.describe(key).await,
            Err(EdgeError::NotFound(_))
        ));
    }

    // Feature: load-driven-admission: a start that returns an existing
    // execution creates nothing, so it never asks the limit.
    #[tokio::test]
    async fn a_start_that_returns_an_existing_execution_is_not_counted() {
        use tokeira_chasm::{BusinessIdConflictPolicy, BusinessIdReusePolicy};
        let limit = Arc::new(tokeira_runtime::StartLimit::new(true));
        let bridge = bridge(true).with_start_limit(Some(Arc::clone(&limit)));
        let ns = uuid::Uuid::new_v4().to_string();
        let first = bridge
            .start(start_with(
                &ns,
                "act-k",
                "req-first",
                BusinessIdPolicy::default(),
            ))
            .await
            .expect("an open limit admits the first start");
        assert!(first.started);
        leave_places(&limit, 0);

        let same = bridge
            .start(start_with(
                &ns,
                "act-k",
                "req-first",
                BusinessIdPolicy::default(),
            ))
            .await
            .expect("the same request id returns the execution");
        assert!(!same.started);
        let use_existing = bridge
            .start(start_with(
                &ns,
                "act-k",
                "req-use",
                BusinessIdPolicy {
                    reuse: BusinessIdReusePolicy::AllowDuplicate,
                    conflict: BusinessIdConflictPolicy::UseExisting,
                },
            ))
            .await
            .expect("UseExisting returns the execution");
        assert!(!use_existing.started);
        assert!(matches!(
            bridge
                .start(start_with(
                    &ns,
                    "act-other",
                    "req-new",
                    BusinessIdPolicy::default()
                ))
                .await,
            Err(EdgeError::StartRefusedForLoad(_))
        ));
    }

    /// Loses the fence of the next creates, as a rival's create would.
    #[derive(Debug)]
    struct LoseCreates(std::sync::atomic::AtomicU32);

    #[async_trait::async_trait]
    impl StoreHook for LoseCreates {
        async fn before(&self, call: &StoreCall) -> StoreDecision {
            let lost = call.method == "persist_new_execution"
                && self
                    .0
                    .try_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                        left.checked_sub(1)
                    })
                    .is_ok();
            if lost {
                StoreDecision::Fault(StoreFault::SerializationConflict)
            } else {
                StoreDecision::Apply
            }
        }

        fn after(&self, _call: &StoreCall, _completion: &StoreCompletion) {}

        fn synchronous(&self, _call: &StoreCall, _completion: &StoreCompletion) {}
    }

    // Feature: load-driven-admission, Property 16: A call takes one place
    #[tokio::test]
    async fn a_create_takes_one_place_however_often_its_fence_is_lost() {
        let attempts = ChasmEngineConfig::default().max_commit_retries;
        for lost in 0..=attempts {
            let store = HookedRepository::new(
                Arc::new(InMemoryChasmNodeStore::new()),
                Arc::new(LoseCreates(lost.into())),
            );
            let limit = Arc::new(tokeira_runtime::StartLimit::new(true));
            leave_places(&limit, 1);
            let bridge = ActivityBridge::new(
                engine_on(Arc::new(store)),
                ActivityConfig {
                    enable_standalone: true,
                    ..ActivityConfig::default()
                },
                1000,
            )
            .with_start_limit(Some(limit));
            let start = |id: &str| {
                let namespace = uuid::Uuid::new_v4().to_string();
                let request = start_with(&namespace, id, "request", BusinessIdPolicy::default());
                in_task(TaskKey::root("start"), bridge.start(request))
            };
            let answer = start("act-fenced").await;
            if lost < attempts {
                assert!(answer.expect("the call holds its place").started, "{lost}");
            } else {
                let error = answer.expect_err("the last attempt is lost too");
                assert!(
                    matches!(error, EdgeError::ServiceUnavailable(_)),
                    "got {error:?}"
                );
            }
            let next = start("act-next").await.expect_err("no place is left");
            assert!(
                matches!(next, EdgeError::StartRefusedForLoad(_)),
                "{lost} lost: {next:?}"
            );
        }
    }

    // Feature: activity-executions-first-class, task 1.3 (reuse policy, terminal run):
    // against a completed run, RejectDuplicate rejects while AllowDuplicate creates a
    // fresh run. Ground truth: chasm_engine.go:1070-1097 + TestIDReusePolicy @ v1.32.0.
    #[tokio::test]
    async fn reuse_policy_against_terminal_run() {
        use tokeira_chasm::{BusinessIdConflictPolicy, BusinessIdReusePolicy};
        let bridge = bridge(true);
        let ns = uuid::Uuid::new_v4().to_string();
        let first = start_with(&ns, "act-r", "req-1", BusinessIdPolicy::default());
        let key = key_of(&first);
        let first_run = bridge.start(first).await.expect("start").reference;
        bridge
            .record_started(key.clone(), SEC, "worker-1".to_owned())
            .await
            .expect("started");
        bridge
            .record_completed(key.clone(), vec![9, 9], "worker-1".to_owned())
            .await
            .expect("completed");

        // RejectDuplicate against a terminal run is rejected.
        let err = bridge
            .start(start_with(
                &ns,
                "act-r",
                "req-2",
                BusinessIdPolicy {
                    reuse: BusinessIdReusePolicy::RejectDuplicate,
                    conflict: BusinessIdConflictPolicy::Fail,
                },
            ))
            .await
            .expect_err("RejectDuplicate must reject a terminal run");
        assert!(
            matches!(err, EdgeError::ActivityExecutionAlreadyStarted { .. }),
            "got {err:?}"
        );

        // AllowDuplicate (the default) creates a fresh run.
        let again = bridge
            .start(start_with(
                &ns,
                "act-r",
                "req-3",
                BusinessIdPolicy::default(),
            ))
            .await
            .expect("AllowDuplicate creates a new run");
        assert!(again.started);
        assert_ne!(
            again.reference.execution_key.run_id,
            first_run.execution_key.run_id
        );
    }

    fn key_of(req: &StartActivity) -> ExecutionKey {
        ExecutionKey::new(
            req.namespace_id.clone(),
            req.activity_id.clone(),
            req.run_id.clone(),
        )
    }

    #[tokio::test]
    async fn gate_off_returns_unimplemented() {
        #[cfg(feature = "conformance")]
        let _override_guard = CONFORMANCE_OVERRIDE_TEST_LOCK.lock().await;
        #[cfg(feature = "conformance")]
        {
            crate::conformance::overrides::install_registry_reads();
            tokeira_conformance::overrides().clear(STANDALONE_ACTIVITIES_KEY);
        }
        let bridge = bridge(false);
        let err = bridge.start(start_request()).await.unwrap_err();
        assert!(
            matches!(err, EdgeError::Unimplemented(ref m) if m == "Standalone activity is disabled")
        );
    }

    #[cfg(feature = "conformance")]
    proptest::proptest! {
        // Feature: v132-standalone-activities, Property 10: the switch under overrides
        // Each read sees the last set since a clear or the configured value.
        #[test]
        fn standalone_switch_under_overrides(operations in proptest::collection::vec(0u8..4, 1..80)) {
            tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
                let _guard = CONFORMANCE_OVERRIDE_TEST_LOCK.lock().await;
                crate::conformance::overrides::install_registry_reads();
                let overrides = tokeira_conformance::overrides();
                for configured in [true, false] {
                    let activity = bridge(configured);
                    overrides.clear(STANDALONE_ACTIVITIES_KEY);
                    let mut expected = configured;
                    assert_eq!(activity.is_enabled(), expected);
                    for &operation in &operations {
                        match operation {
                            0 | 1 => {
                                expected = operation == 1;
                                overrides.set(STANDALONE_ACTIVITIES_KEY, tokeira_conformance::OverrideValue::Bool(expected)).unwrap();
                            }
                            2 => {
                                overrides.clear(STANDALONE_ACTIVITIES_KEY);
                                expected = configured;
                            }
                            _ => {}
                        }
                        assert_eq!(activity.is_enabled(), expected);
                    }
                    overrides.clear(STANDALONE_ACTIVITIES_KEY);
                }
            });
        }
    }

    #[cfg(feature = "conformance")]
    #[tokio::test]
    async fn conformance_overrides_control_activity_policy_live() {
        let _override_guard = CONFORMANCE_OVERRIDE_TEST_LOCK.lock().await;
        crate::conformance::overrides::install_registry_reads();
        let overrides = tokeira_conformance::overrides();
        overrides.clear(STANDALONE_ACTIVITIES_KEY);
        overrides.clear(ACTIVITY_LONG_POLL_TIMEOUT_KEY);
        overrides.clear(ACTIVITY_LONG_POLL_BUFFER_KEY);
        let bridge = bridge(false);
        assert!(!bridge.is_enabled());
        assert_eq!(
            bridge.long_poll_timeout(),
            std::time::Duration::from_secs(29)
        );
        assert_eq!(bridge.long_poll_buffer(), std::time::Duration::from_secs(1));

        overrides
            .set(
                STANDALONE_ACTIVITIES_KEY,
                tokeira_conformance::OverrideValue::Bool(true),
            )
            .expect("standalone-activity override is wired");
        overrides
            .set(
                ACTIVITY_LONG_POLL_TIMEOUT_KEY,
                tokeira_conformance::OverrideValue::Duration(std::time::Duration::from_millis(10)),
            )
            .expect("activity long-poll timeout override is wired");
        overrides
            .set(
                ACTIVITY_LONG_POLL_BUFFER_KEY,
                tokeira_conformance::OverrideValue::Duration(std::time::Duration::from_secs(29)),
            )
            .expect("activity long-poll buffer override is wired");
        assert!(bridge.is_enabled());
        assert_eq!(
            bridge.long_poll_timeout(),
            std::time::Duration::from_millis(10)
        );
        assert_eq!(
            bridge.long_poll_buffer(),
            std::time::Duration::from_secs(29)
        );

        overrides.clear(STANDALONE_ACTIVITIES_KEY);
        overrides.clear(ACTIVITY_LONG_POLL_TIMEOUT_KEY);
        overrides.clear(ACTIVITY_LONG_POLL_BUFFER_KEY);
        assert!(!bridge.is_enabled());
    }

    #[tokio::test]
    async fn start_then_describe_is_scheduled() {
        let bridge = bridge(true);
        let req = start_request();
        let key = key_of(&req);
        bridge.start(req).await.expect("start");

        let described = bridge.describe(key).await.expect("describe");
        assert_eq!(described.status, ActivityStatus::Scheduled);
        assert_eq!(described.attempt, 1);
    }

    /// A bridge whose engine publishes to the store that the returned query service
    /// reads, as in the tokeirad bootstrap (apps/tokeirad/src/lib.rs).
    fn listed_bridge() -> (
        ActivityBridge,
        VisibilityQueryService<InMemoryVisibilityStore>,
    ) {
        let store = InMemoryVisibilityStore::default();
        let chasm_sink = Arc::new(ProjectionVisibilitySink::new(
            Arc::new(ProjStoreSink::new(store.clone())),
            1,
        ));
        let mut builder = Registry::builder();
        ActivityLibrary::register(&mut builder).expect("register activity library");
        let registry = Arc::new(builder.build());
        let engine = Arc::new(ChasmEngine::new(
            Arc::new(InMemoryChasmNodeStore::new()),
            registry,
            Arc::new(CollectingDispatchSink::default()),
            chasm_sink,
        ));
        let bridge = ActivityBridge::new(
            engine,
            ActivityConfig {
                enable_standalone: true,
                ..ActivityConfig::default()
            },
            1000,
        );
        (bridge, VisibilityQueryService::new(store))
    }

    // DeleteActivityExecution removes the visibility record too, whether the activity
    // is running or closed (service/history/visibility_queue_task_executor.go:319 @
    // v1.32.0).
    #[tokio::test]
    async fn a_deleted_activity_leaves_lists_and_counts() {
        let (bridge, query) = listed_bridge();
        let namespace = uuid::Uuid::new_v4().to_string();
        let mut keys = Vec::new();
        for id in ["running", "closed", "kept"] {
            let start = start_with(&namespace, id, id, BusinessIdPolicy::default());
            keys.push(key_of(&start));
            bridge.start(start).await.expect("start");
        }
        let worker = || "worker-1".to_owned();
        let closed = &keys[1];
        bridge
            .record_started(closed.clone(), SEC, worker())
            .await
            .expect("started");
        bridge
            .record_completed(closed.clone(), Vec::new(), worker())
            .await
            .expect("completed");

        let shown = async || {
            let list = ListActivityExecutionsRequest {
                namespace: namespace.clone(),
                query: None,
                page_size: 10,
                next_page_token: None,
            };
            let count = CountActivityExecutionsRequest {
                namespace: namespace.clone(),
                query: None,
            };
            let archetype = bridge.archetype_id();
            let list = query.list_activities(archetype, list).await.expect("list");
            let count = query
                .count_activities(archetype, count)
                .await
                .expect("count");
            (list.executions.len(), count.total_count)
        };
        assert_eq!(shown().await, (3, 3));
        bridge.delete(keys[0].clone()).await.expect("delete");
        assert_eq!(shown().await, (2, 2));
        bridge.delete(keys[1].clone()).await.expect("delete");
        assert_eq!(shown().await, (1, 1));
        assert!(matches!(
            bridge.delete(keys[1].clone()).await,
            Err(EdgeError::NotFound(_))
        ));
    }

    #[tokio::test]
    async fn start_indexes_activity_for_count_by_activity_id() {
        // Repro for TestCountActivityExecutions/CountByActivityId: a started activity
        // must be queryable by `ActivityId = '<id>'` (the chasm business-id alias,
        // `WithBusinessIDAlias("ActivityId")`, `chasm/lib/activity/library.go:67 @
        // v1.32.0`).
        let (bridge, query) = listed_bridge();
        let namespace_id = uuid::Uuid::new_v4().to_string();
        let mut req = start_request();
        req.namespace_id = namespace_id.clone();
        req.activity_id = "count-act".to_owned();
        bridge.start(req).await.expect("start");

        let resp = query
            .count_activities(
                bridge.archetype_id(),
                CountActivityExecutionsRequest {
                    namespace: namespace_id,
                    query: Some("ActivityId = 'count-act'".to_owned()),
                },
            )
            .await
            .expect("count");
        assert_eq!(
            resp.total_count, 1,
            "a started activity must be counted by ActivityId"
        );
    }

    #[tokio::test]
    async fn describe_token_round_trips_and_validates_execution() {
        // The describe long-poll token is a serialized ComponentRef (key + VT). A
        // round-trip returns the embedded VT; a token for a different execution is
        // rejected "long poll token does not match execution", and malformed bytes
        // are rejected "invalid long poll token" — the two
        // `chasm.ExecutionStateChanged` failure modes (handler.go:225-228 @ v1.32.0,
        // activity_standalone_test.go:4417/4457/4378).
        let bridge = bridge(true);
        let key = ExecutionKey::new(
            uuid::Uuid::new_v4().to_string(),
            "act-1".to_owned(),
            uuid::Uuid::new_v4().to_string(),
        );
        let vt = tokeira_chasm::VersionedTransition::new(3, 7);
        let token = bridge.encode_describe_token(&key, vt);
        assert!(!token.is_empty(), "token for a real execution is non-empty");
        assert_eq!(
            bridge.decode_describe_token(&token, &key).expect("valid"),
            vt,
            "round-trips the embedded execution VT"
        );

        let other = ExecutionKey::new(
            uuid::Uuid::new_v4().to_string(),
            "act-2".to_owned(),
            uuid::Uuid::new_v4().to_string(),
        );
        match bridge.decode_describe_token(&token, &other) {
            Err(EdgeError::BadRequest(m)) => {
                assert_eq!(m, "long poll token does not match execution")
            }
            other => panic!("expected mismatch BadRequest, got {other:?}"),
        }

        match bridge.decode_describe_token(b"invalid-token", &key) {
            Err(EdgeError::BadRequest(m)) => assert_eq!(m, "invalid long poll token"),
            other => panic!("expected malformed BadRequest, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn fail_with_heartbeat_details_is_echoed_on_describe() {
        // RespondActivityTaskFailed.LastHeartbeatDetails is recorded onto the activity
        // and echoed on info.heartbeat_details (activity.go:629-632,338
        // @ v1.32.0; activity_standalone_test.go:9825). A fail without details leaves
        // the field empty (the `details != nil` guard).
        let bridge = bridge(true);
        let mut req = start_request();
        req.maximum_attempts = 1;
        let key = key_of(&req);
        bridge.start(req).await.expect("start");
        bridge
            .record_started(key.clone(), 5 * SEC, "worker-1".to_owned())
            .await
            .expect("started");

        let details = vec![1, 2, 3, 4];
        bridge
            .record_failed(
                key.clone(),
                "boom".to_owned(),
                Vec::new(),
                details.clone(),
                "worker-1".to_owned(),
            )
            .await
            .expect("failed");

        let described = bridge.describe(key).await.expect("describe");
        assert_eq!(described.status, ActivityStatus::Failed);
        assert_eq!(
            described.heartbeat_details, details,
            "the worker's last heartbeat details are echoed on describe"
        );

        // A separate failure without details must not surface phantom heartbeat data.
        let req2 = start_with(
            &uuid::Uuid::new_v4().to_string(),
            "no-hb",
            "req-no-hb",
            BusinessIdPolicy::default(),
        );
        let key2 = key_of(&req2);
        bridge.start(req2).await.expect("start");
        bridge
            .record_started(key2.clone(), 5 * SEC, "worker-1".to_owned())
            .await
            .expect("started");
        bridge
            .record_failed(
                key2.clone(),
                "boom".to_owned(),
                Vec::new(),
                Vec::new(),
                "worker-1".to_owned(),
            )
            .await
            .expect("failed");
        assert!(
            bridge
                .describe(key2)
                .await
                .expect("describe")
                .heartbeat_details
                .is_empty(),
            "no heartbeat details supplied → field stays empty"
        );
    }

    #[tokio::test]
    async fn start_carries_describe_echo_fields() {
        // The Start request's header / retry policy / priority / search attributes /
        // user metadata are stored opaque and returned verbatim by describe (Req 5):
        // DescribeActivityExecution must echo them (activity_standalone_test.go:4100).
        let bridge = bridge(true);
        let mut req = start_request();
        req.header = vec![1, 2, 3];
        req.retry_policy = vec![4, 5];
        req.priority = vec![6];
        req.search_attributes = vec![7, 8, 9, 10];
        req.user_metadata = vec![11, 12];
        let key = key_of(&req);
        bridge.start(req).await.expect("start");

        let described = bridge.describe(key).await.expect("describe");
        assert_eq!(described.header, vec![1, 2, 3]);
        assert_eq!(described.retry_policy, vec![4, 5]);
        assert_eq!(described.priority, vec![6]);
        assert_eq!(described.search_attributes, vec![7, 8, 9, 10]);
        assert_eq!(described.user_metadata, vec![11, 12]);
    }

    #[tokio::test]
    async fn full_lifecycle_start_started_completed() {
        let bridge = bridge(true);
        let req = start_request();
        let key = key_of(&req);
        bridge.start(req).await.expect("start");

        bridge
            .record_started(key.clone(), 5 * SEC, "worker-1".to_owned())
            .await
            .expect("started");
        assert_eq!(
            bridge.describe(key.clone()).await.unwrap().status,
            ActivityStatus::Started
        );

        bridge
            .record_completed(key.clone(), vec![9, 9], "worker-1".to_owned())
            .await
            .expect("completed");
        let done = bridge.describe(key).await.unwrap();
        assert_eq!(done.status, ActivityStatus::Completed);
        assert_eq!(done.result, vec![9, 9]);
    }

    #[tokio::test]
    async fn terminate_then_describe_is_terminated() {
        let bridge = bridge(true);
        let req = start_request();
        let key = key_of(&req);
        bridge.start(req).await.expect("start");
        bridge
            .terminate(
                key.clone(),
                "operator stop".to_owned(),
                String::new(),
                "operator".to_owned(),
            )
            .await
            .expect("terminate");
        assert_eq!(
            bridge.describe(key).await.unwrap().status,
            ActivityStatus::Terminated
        );
    }

    #[tokio::test]
    async fn poll_resolves_after_advance_and_delete_removes() {
        let bridge = bridge(true);
        let req = start_request();
        let key = key_of(&req);
        let scheduled_ref = bridge.start(req).await.expect("start").reference;
        let since = scheduled_ref.execution_versioned_transition;

        // Advance (start), then a poll since the scheduled VT resolves.
        bridge
            .record_started(key.clone(), SEC, "worker-1".to_owned())
            .await
            .expect("started");
        let polled = bridge.poll(key.clone(), since).await.expect("poll");
        assert_eq!(polled.status, ActivityStatus::Started);

        bridge.delete(key.clone()).await.expect("delete");
        // Describe and a repeat delete on the now-missing activity both surface the
        // v1.32.0 NotFound message that names the activity id (map_activity_not_found),
        // and a delete on a missing activity is a NotFound, not a silent no-op.
        let describe_err = bridge.describe(key.clone()).await.unwrap_err();
        assert!(
            matches!(&describe_err, EdgeError::NotFound(msg) if msg.contains("activity not found for ID")),
            "describe after delete: {describe_err:?}"
        );
        let delete_err = bridge.delete(key).await.unwrap_err();
        assert!(
            matches!(&delete_err, EdgeError::NotFound(msg) if msg.contains("activity not found for ID")),
            "delete on missing: {delete_err:?}"
        );
    }

    #[tokio::test]
    async fn current_run_resolves_bare_id_then_clears_on_delete() {
        // Stage 1 (activity-executions-first-class Req 1): the current-run pointer is
        // set on start, resolves a bare id (empty run_id) to the started run, and is
        // cleared when the current run is deleted (read-your-write).
        let bridge = bridge(true);
        let req = start_request();
        let key = key_of(&req);
        bridge.start(req).await.expect("start");

        let resolved = bridge
            .current_run(&key.namespace_id, &key.business_id)
            .await
            .expect("current_run");
        assert_eq!(resolved.as_deref(), Some(key.run_id.as_str()));

        bridge.delete(key.clone()).await.expect("delete");
        let after = bridge
            .current_run(&key.namespace_id, &key.business_id)
            .await
            .expect("current_run after delete");
        assert_eq!(
            after, None,
            "pointer must clear when the current run is deleted"
        );
    }

    /// A bridge whose engine routes dispatch tasks into a shared
    /// [`ActivityDispatchQueue`], enabling the worker poll/respond path.
    fn worker_bridge() -> ActivityBridge {
        let mut builder = Registry::builder();
        ActivityLibrary::register(&mut builder).expect("register activity library");
        let registry = Arc::new(builder.build());
        let queue = Arc::new(ActivityDispatchQueue::new());
        let mux = Arc::new(DispatchMultiplexer::default());
        let engine = Arc::new(ChasmEngine::new(
            Arc::new(InMemoryChasmNodeStore::new()),
            registry,
            mux.clone(),
            Arc::new(CollectingVisibilitySink::default()),
        ));
        let executor = Arc::new(ActivityDispatchExecutor::new(
            Arc::downgrade(&engine),
            queue,
        ));
        mux.register(executor.clone()).unwrap();
        ActivityBridge::new(
            engine,
            ActivityConfig {
                enable_standalone: true,
                ..ActivityConfig::default()
            },
            1000,
        )
        .with_dispatch_executor(executor)
    }

    #[tokio::test]
    async fn worker_tokens_fence_the_stamp_with_and_without_a_target() {
        for target in [
            None,
            Some(DeploymentVersionTarget {
                deployment_name: "payments".into(),
                build_id: "v1".into(),
            }),
        ] {
            let bridge = worker_bridge();
            let mut req = start_request();
            req.version_target = target.clone();
            let key = key_of(&req);
            let queue = req.task_queue.clone();
            bridge.start(req).await.unwrap();
            let task = bridge
                .poll_activity_task(&key.namespace_id, &queue, "worker", target.as_ref())
                .await
                .unwrap()
                .unwrap();
            let mut wire = ProtoTaskToken::decode(task.task_token.as_slice()).unwrap();
            assert_eq!(wire.version_target, target);
            assert_eq!(wire.stamp, 1);
            wire.stamp += 1;
            let error = bridge
                .respond_activity_task_completed(
                    &wire.encode_to_vec(),
                    &key.namespace_id,
                    vec![],
                    "worker".into(),
                )
                .await
                .unwrap_err();
            assert!(matches!(error, EdgeError::NotFound(message)
                if message == format!("activity not found for ID: {}", key.business_id)));
            bridge
                .respond_activity_task_completed(
                    &task.task_token,
                    &key.namespace_id,
                    vec![],
                    "worker".into(),
                )
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn worker_accepts_an_unstamped_token_from_an_older_poll() {
        let bridge = worker_bridge();
        let req = start_request();
        let key = key_of(&req);
        let queue = req.task_queue.clone();
        bridge.start(req).await.unwrap();
        let task = bridge
            .poll_activity_task(&key.namespace_id, &queue, "worker", None)
            .await
            .unwrap()
            .unwrap();
        let legacy = task.task_token.strip_suffix(b"\x80\xb5\x18\x01").unwrap();
        assert_eq!(ActivityTaskToken::decode(legacy).unwrap().stamp, 0);
        bridge
            .respond_activity_task_completed(legacy, &key.namespace_id, vec![], "worker".into())
            .await
            .unwrap();
        assert_eq!(
            bridge.describe(key).await.unwrap().status,
            ActivityStatus::Completed
        );
    }

    #[test]
    fn frozen_targeted_token_keeps_its_target_and_skips_unknown_fields() {
        let old = b"\x0a\x01n\x1a\x01r\x28\x01\x32\x01a\x72\x0b\x0a\x01n\x12\x01a\x1a\x01r\x20\x01\x7a\x06\x0a\x01d\x12\x01b";
        let key = ExecutionKey::new("n", "a", "r");
        let target = Some(DeploymentVersionTarget {
            deployment_name: "d".into(),
            build_id: "b".into(),
        });
        let legacy = ActivityTaskToken::decode(old).unwrap();
        assert_eq!(legacy.execution_key(), key);
        assert_eq!(legacy.version_target, target);
        assert_eq!(legacy.attempt, 1);
        assert_eq!(legacy.stamp, 0);
        let mut new = ActivityTaskToken::encode(&key, 1, 7, 1, target.clone());
        assert_eq!(new, [old.as_slice(), b"\x80\xb5\x18\x07"].concat());
        new.extend_from_slice(b"\x88\xb5\x18\x01");
        let decoded = ActivityTaskToken::decode(&new).unwrap();
        assert_eq!(decoded.execution_key(), key);
        assert_eq!(decoded.version_target, target);
        assert_eq!(decoded.stamp, 7);
    }

    #[tokio::test]
    async fn worker_poll_respond_completes_activity() {
        let bridge = worker_bridge();
        let req = start_request();
        let key = key_of(&req);
        let namespace = req.namespace_id.clone();
        let task_queue = req.task_queue.clone();
        bridge.start(req).await.expect("start");

        // The committed dispatch task is queued; a worker poll picks it up, which
        // records the start (Scheduled → Started) before returning the task.
        let task = bridge
            .poll_activity_task(&namespace, &task_queue, "worker-1", None)
            .await
            .expect("poll")
            .expect("a queued task");
        assert_eq!(task.activity_type, "PaymentActivity");
        assert_eq!(task.attempt, 1);
        assert_eq!(
            bridge.describe(key.clone()).await.unwrap().status,
            ActivityStatus::Started
        );

        bridge
            .respond_activity_task_completed(
                &task.task_token,
                &key.namespace_id,
                vec![7, 7],
                "worker-1".to_owned(),
            )
            .await
            .expect("complete");
        let done = bridge.describe(key).await.unwrap();
        assert_eq!(done.status, ActivityStatus::Completed);
        assert_eq!(done.result, vec![7, 7]);

        // The queue is drained — a second poll finds nothing.
        assert!(
            bridge
                .poll_activity_task(&namespace, &task_queue, "worker-1", None)
                .await
                .expect("poll empty")
                .is_none()
        );
    }

    #[tokio::test]
    async fn worker_respond_after_terminal_is_rejected() {
        let bridge = worker_bridge();
        let req = start_request();
        let key = key_of(&req);
        let namespace = req.namespace_id.clone();
        let task_queue = req.task_queue.clone();
        bridge.start(req).await.expect("start");

        let task = bridge
            .poll_activity_task(&namespace, &task_queue, "worker-1", None)
            .await
            .expect("poll")
            .expect("a queued task");

        // Terminate the activity (now terminal); a late worker completion for the
        // dispatched attempt must be rejected, not applied — `Completed` is illegal
        // from `Terminated`.
        let namespace_id = key.namespace_id.clone();
        bridge
            .terminate(
                key,
                "operator stop".to_owned(),
                String::new(),
                "operator".to_owned(),
            )
            .await
            .expect("terminate");
        // A response to a terminal activity is rejected NotFound — the attempt the
        // token named no longer exists (token validation, v1.32.0).
        let err = bridge
            .respond_activity_task_completed(
                &task.task_token,
                &namespace_id,
                vec![1],
                "worker-1".to_owned(),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, EdgeError::NotFound(_)));
    }

    #[tokio::test]
    async fn worker_poll_empty_queue_returns_none() {
        let bridge = worker_bridge();
        assert!(
            bridge
                .poll_activity_task("namespace", "idle-queue", "worker-1", None)
                .await
                .expect("poll")
                .is_none()
        );
    }

    #[tokio::test]
    async fn worker_heartbeat_records_details_and_reports_cancel_requested() {
        // RecordActivityTaskHeartbeat records details (status-preserving) and reports
        // cancel_requested once a cancel is pending (activity_standalone_test.go:5644,
        // 5663). Poll to Started, heartbeat (false + details echoed), request cancel,
        // heartbeat again (true).
        let bridge = worker_bridge();
        let req = start_request();
        let key = key_of(&req);
        let namespace = req.namespace_id.clone();
        let task_queue = req.task_queue.clone();
        bridge.start(req).await.expect("start");

        let task = bridge
            .poll_activity_task(&namespace, &task_queue, "worker-1", None)
            .await
            .expect("poll")
            .expect("a queued task");

        let details = vec![5, 6, 7];
        let cancel_requested = bridge
            .record_heartbeat(&task.task_token, &key.namespace_id, details.clone())
            .await
            .expect("heartbeat");
        assert!(!cancel_requested, "no cancel pending before RequestCancel");
        assert_eq!(
            bridge
                .describe(key.clone())
                .await
                .unwrap()
                .heartbeat_details,
            details,
            "heartbeat details are recorded onto the activity"
        );

        bridge
            .request_cancel(
                key.clone(),
                "operator".to_owned(),
                String::new(),
                String::new(),
            )
            .await
            .expect("request cancel");
        let cancel_requested = bridge
            .record_heartbeat(&task.task_token, &key.namespace_id, details.clone())
            .await
            .expect("heartbeat after cancel");
        assert!(
            cancel_requested,
            "cancel_requested is true once a cancel is pending"
        );
    }

    #[tokio::test]
    async fn cancel_while_scheduled_is_immediate() {
        // A cancel on a still-SCHEDULED activity (no worker holds it) drives it
        // straight to CANCELED (chasm/lib/activity/activity.go:979-997 @ v1.32.0).
        let bridge = bridge(true);
        let req = start_request();
        let key = key_of(&req);
        bridge.start(req).await.expect("start");
        bridge
            .request_cancel(
                key.clone(),
                "op".to_owned(),
                "rid-1".to_owned(),
                "because".to_owned(),
            )
            .await
            .expect("cancel");
        assert_eq!(
            bridge.describe(key).await.unwrap().status,
            ActivityStatus::Canceled
        );
    }

    #[tokio::test]
    async fn cancel_request_id_dedup() {
        // Repeated cancel: same request_id is an idempotent no-op; a different one is
        // FailedPrecondition (chasm/lib/activity/activity.go:954-967 @ v1.32.0). Poll to
        // Started so the first cancel marks CANCEL_REQUESTED rather than cancelling
        // immediately.
        let bridge = worker_bridge();
        let req = start_request();
        let key = key_of(&req);
        let namespace = req.namespace_id.clone();
        let task_queue = req.task_queue.clone();
        bridge.start(req).await.expect("start");
        bridge
            .poll_activity_task(&namespace, &task_queue, "w", None)
            .await
            .expect("poll")
            .expect("task");
        bridge
            .request_cancel(
                key.clone(),
                "op".to_owned(),
                "rid-1".to_owned(),
                "r".to_owned(),
            )
            .await
            .expect("first cancel");
        bridge
            .request_cancel(
                key.clone(),
                "op".to_owned(),
                "rid-1".to_owned(),
                "r".to_owned(),
            )
            .await
            .expect("same request id is idempotent");
        match bridge
            .request_cancel(
                key.clone(),
                "op".to_owned(),
                "rid-2".to_owned(),
                "r".to_owned(),
            )
            .await
        {
            Err(EdgeError::FailedPrecondition(m)) => {
                assert_eq!(m, "cancellation already requested with request ID rid-1")
            }
            other => panic!("expected FailedPrecondition, got {other:?}"),
        }
        assert_eq!(bridge.describe(key).await.unwrap().cancel_reason, "r");
    }

    #[tokio::test]
    async fn terminate_request_id_dedup() {
        // Repeated terminate: same request_id is an idempotent no-op; a different one
        // is FailedPrecondition (chasm/lib/activity/activity.go:698-709 @ v1.32.0).
        let bridge = bridge(true);
        let req = start_request();
        let key = key_of(&req);
        bridge.start(req).await.expect("start");
        bridge
            .terminate(
                key.clone(),
                "stop".to_owned(),
                "t-1".to_owned(),
                "operator".to_owned(),
            )
            .await
            .expect("terminate");
        bridge
            .terminate(
                key.clone(),
                "stop".to_owned(),
                "t-1".to_owned(),
                "operator".to_owned(),
            )
            .await
            .expect("same request id is idempotent");
        match bridge
            .terminate(
                key.clone(),
                "stop".to_owned(),
                "t-2".to_owned(),
                "operator".to_owned(),
            )
            .await
        {
            Err(EdgeError::FailedPrecondition(m)) => {
                assert_eq!(m, "already terminated with request ID t-1")
            }
            other => panic!("expected FailedPrecondition, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn heartbeat_by_id_records_details_on_current_run() {
        // RecordActivityTaskHeartbeatById resolves the run by id (attempt-1 token) and
        // records details, returning cancel_requested (activity_standalone_test.go:6102).
        let bridge = worker_bridge();
        let req = start_request();
        let key = key_of(&req);
        let namespace = req.namespace_id.clone();
        let task_queue = req.task_queue.clone();
        bridge.start(req).await.expect("start");
        bridge
            .poll_activity_task(&namespace, &task_queue, "worker-1", None)
            .await
            .expect("poll")
            .expect("a queued task");

        let details = vec![8, 9];
        let cancel_requested = bridge
            .heartbeat_by_id(
                &key.namespace_id,
                &key.business_id,
                &key.run_id,
                details.clone(),
            )
            .await
            .expect("heartbeat by id");
        assert!(!cancel_requested);
        assert_eq!(
            bridge.describe(key).await.unwrap().heartbeat_details,
            details
        );
    }

    #[tokio::test]
    async fn polled_task_carries_timeouts_and_times() {
        // The dispatched task echoes the started activity's timeouts and times so the
        // worker can honor them (activity_standalone_test.go:524-531).
        let bridge = worker_bridge();
        let mut req = start_request();
        req.start_to_close_nanos = 7 * SEC;
        req.priority = vec![1, 2];
        req.header = vec![3, 4];
        let namespace = req.namespace_id.clone();
        let task_queue = req.task_queue.clone();
        bridge.start(req).await.expect("start");
        let task = bridge
            .poll_activity_task(&namespace, &task_queue, "w", None)
            .await
            .expect("poll")
            .expect("task");
        assert_eq!(task.start_to_close_nanos, 7 * SEC);
        assert!(task.scheduled_time_nanos > 0, "scheduled time is set");
        assert!(
            task.started_time_nanos > 0,
            "started time is the pickup time"
        );
        assert_eq!(task.priority, vec![1, 2]);
        assert_eq!(task.header, vec![3, 4]);
        assert!(
            task.heartbeat_details.is_empty(),
            "no prior heartbeat on the first attempt"
        );
    }

    #[tokio::test]
    async fn worker_heartbeat_on_terminal_activity_is_not_found() {
        // A heartbeat with a stale token (the activity already completed) is the same
        // NotFound the terminal responses give (activity_standalone_test.go:5379).
        let bridge = worker_bridge();
        let req = start_request();
        let key = key_of(&req);
        let namespace = req.namespace_id.clone();
        let task_queue = req.task_queue.clone();
        bridge.start(req).await.expect("start");
        let task = bridge
            .poll_activity_task(&namespace, &task_queue, "worker-1", None)
            .await
            .expect("poll")
            .expect("a queued task");
        bridge
            .respond_activity_task_completed(
                &task.task_token,
                &key.namespace_id,
                Vec::new(),
                "worker-1".to_owned(),
            )
            .await
            .expect("complete");
        match bridge
            .record_heartbeat(&task.task_token, &key.namespace_id, vec![1])
            .await
        {
            Err(EdgeError::NotFound(m)) => {
                assert_eq!(m, format!("activity not found for ID: {}", key.business_id))
            }
            other => panic!("expected NotFound, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn worker_respond_canceled_acknowledges_cancel_request() {
        // RespondActivityTaskCanceled drives CANCEL_REQUESTED → CANCELED
        // (`TransitionCanceled`, legal only from CANCEL_REQUESTED, `statemachine.go:355
        // @ v1.32.0`): poll to Started, request cancel, then the worker acknowledges.
        let bridge = worker_bridge();
        let req = start_request();
        let key = key_of(&req);
        let namespace = req.namespace_id.clone();
        let task_queue = req.task_queue.clone();
        bridge.start(req).await.expect("start");

        let task = bridge
            .poll_activity_task(&namespace, &task_queue, "worker-1", None)
            .await
            .expect("poll")
            .expect("a queued task");
        bridge
            .request_cancel(
                key.clone(),
                "operator".to_owned(),
                String::new(),
                String::new(),
            )
            .await
            .expect("request cancel");

        bridge
            .respond_activity_task_canceled(&task.task_token, &key.namespace_id, Vec::new())
            .await
            .expect("canceled");
        assert_eq!(
            bridge.describe(key).await.unwrap().status,
            ActivityStatus::Canceled
        );
    }

    #[tokio::test]
    async fn worker_respond_canceled_with_stale_token_is_rejected() {
        // The cancel respond path shares `worker_update`: a token for an attempt
        // that already resolved (here, completed) is NotFound — the attempt the
        // token named no longer exists (`TestCancel/StaleToken @ v1.32.0`).
        let bridge = worker_bridge();
        let req = start_request();
        let key = key_of(&req);
        let namespace = req.namespace_id.clone();
        let task_queue = req.task_queue.clone();
        bridge.start(req).await.expect("start");

        let task = bridge
            .poll_activity_task(&namespace, &task_queue, "worker-1", None)
            .await
            .expect("poll")
            .expect("a queued task");
        bridge
            .respond_activity_task_completed(
                &task.task_token,
                &key.namespace_id,
                vec![1],
                "worker-1".to_owned(),
            )
            .await
            .expect("complete");

        let err = bridge
            .respond_activity_task_canceled(&task.task_token, &key.namespace_id, Vec::new())
            .await
            .unwrap_err();
        assert!(matches!(err, EdgeError::NotFound(_)));
    }

    async fn assert_worker_namespace_refusal(
        bridge: &ActivityBridge,
        token: &[u8],
        namespace: &str,
        expected: &str,
    ) {
        for error in [
            bridge
                .respond_activity_task_completed(token, namespace, vec![1], "worker-1".into())
                .await
                .unwrap_err(),
            bridge
                .respond_activity_task_failed(
                    token,
                    namespace,
                    "failed".into(),
                    vec![],
                    None,
                    "worker-1".into(),
                )
                .await
                .unwrap_err(),
            bridge
                .respond_activity_task_canceled(token, namespace, vec![])
                .await
                .unwrap_err(),
            bridge
                .record_heartbeat(token, namespace, vec![])
                .await
                .unwrap_err(),
        ] {
            assert!(
                matches!(&error, EdgeError::BadRequest(message) if message == expected),
                "{error:?}"
            );
        }
    }

    #[tokio::test]
    async fn worker_respond_token_from_other_namespace_is_rejected() {
        let bridge = worker_bridge();
        let req = start_request();
        let namespace = req.namespace_id.clone();
        let task_queue = req.task_queue.clone();
        bridge.start(req).await.expect("start");

        let task = bridge
            .poll_activity_task(&namespace, &task_queue, "worker-1", None)
            .await
            .expect("poll")
            .expect("a queued task");

        // The outer namespace check precedes the component lookup
        // (common/rpc/interceptor/namespace_validator.go:39,355-363 @ v1.32.0).
        assert_worker_namespace_refusal(
            &bridge,
            &task.task_token,
            "some-other-namespace",
            "Operation requested with a token from a different namespace.",
        )
        .await;
    }

    #[tokio::test]
    async fn worker_token_component_ref_tamper_is_rejected() {
        let bridge = worker_bridge();
        let req = start_request();
        let key = key_of(&req);
        let namespace = req.namespace_id.clone();
        let task_queue = req.task_queue.clone();
        bridge.start(req).await.expect("start");

        let task = bridge
            .poll_activity_task(&namespace, &task_queue, "worker-1", None)
            .await
            .expect("poll")
            .expect("a queued task");

        let mut wire = ProtoTaskToken::decode(task.task_token.as_slice()).expect("decode Task");
        assert_eq!(wire.namespace_id, key.namespace_id);
        let mut component_ref =
            ProtoComponentRef::decode(wire.component_ref.as_slice()).expect("decode ref");
        assert_eq!(component_ref.namespace_id, key.namespace_id);
        assert_eq!(component_ref.business_id, key.business_id);

        // Keep the outer namespace intact to reach the independent component check
        // (chasm/lib/activity/activity.go:2064-2074 @ v1.32.0).
        component_ref.namespace_id = "tampered-namespace".to_owned();
        wire.component_ref = component_ref.encode_to_vec();
        let tampered = wire.encode_to_vec();

        assert_worker_namespace_refusal(
            &bridge,
            &tampered,
            &key.namespace_id,
            "token does not match namespace",
        )
        .await;
    }
}

#[cfg(test)]
mod hint_tests {
    use super::*;
    use tokeira_storage::test_hooks::{Hint, HintDelivery, HintGate, TaskKey, in_task};

    #[derive(Debug, Default)]
    struct Gate(std::sync::Mutex<Vec<(Hint, HintDelivery)>>);
    impl HintGate for Gate {
        fn send(&self, hint: Hint, delivery: HintDelivery) {
            self.0.lock().unwrap().push((hint, delivery));
        }
    }

    #[tokio::test]
    async fn chasm_dispatch_hints_name_the_execution_on_enqueue_and_retry() {
        let gate = Arc::new(Gate::default());
        let queue = ActivityDispatchQueue::new().with_hint_gate(Some(gate.clone()));
        let key = ExecutionKey::new("ns", "activity", "run");
        in_task(TaskKey::root("dispatch"), async {
            queue.enqueue(
                "queue".into(),
                DispatchEntry {
                    key: key.clone(),
                    stamp: 1,
                    target: None,
                    fire_at: None,
                },
            );
            let entry = queue.dequeue_due("ns", "queue", 0, None).unwrap();
            queue.retry_pickup("queue", entry);
        })
        .await;
        let hints = gate.0.lock().unwrap();
        assert_eq!(hints.len(), 2);
        for (occurrence, (hint, _)) in hints.iter().enumerate() {
            assert_eq!(hint.kind, "chasm_activity_dispatch");
            assert_eq!(hint.occurrence, Some(occurrence as u64));
            assert_eq!(
                hint.work,
                vec![ResourceKey::Named {
                    domain: "chasm-execution".into(),
                    key: "ns/activity/run".into()
                }]
            );
        }
        assert_eq!(queue.dequeue_due("ns", "queue", 0, None).unwrap().key, key);
    }
}
