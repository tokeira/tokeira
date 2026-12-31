//! Nexus operation types, endpoint registry, and timeout scanning.
//!
//! Contains the HTTP client trait for Nexus operations, the targets of calls,
//! a node's view of the stored endpoints (`endpoints`), timeout tracking state,
//! and the background scanner that detects timed-out Nexus operations.

#[cfg(any(test, feature = "test-support"))]
use tokeira_storage::test_hooks::{HintGate, Rediscovery, ResourceKey};

use tokeira_kernel::deadline_after;

use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    fmt::{self, Write as _},
    sync::{Arc, Mutex, OnceLock, RwLock},
};

use anyhow::{Result, anyhow, bail};
use async_trait::async_trait;
/// The type of the trace headers that a [`NexusHttpClient`] gets.
pub use opentelemetry::KeyValue;
use prost::Message;
use serde::{Deserialize, Serialize};
use time::{Duration, OffsetDateTime};
use tokeira_clock::Clock;
use tokeira_kernel::{
    Command, Link, LoadedRun, NexusOperationResolvedRequest, NexusResolution, NexusTimeoutType,
    PendingNexusOperation, WorkerDeploymentVersionRef,
};
use tokeira_proto::{conversions::common::failure_to_payload, failure as failure_proto};
use tokeira_storage::{DeploymentTaskQueueType, RunRepository, StoredRoutingConfig};
pub use tokeira_storage::{
    NexusEndpointPage, NexusEndpointRecord, NexusEndpointSpec, NexusEndpointSpecTarget,
    NexusEndpointStore, NexusEndpointStoreError,
};
use tokeira_types::{
    BuildId, DeploymentId, ExternalPayloadDetail, NamespaceId, Payload, Payloads, RunKey, ShardId,
    TaskQueueName, WorkerComputeTaskType, WorkerIdentity, WorkerTaskClass, WorkerTaskOrigin,
    execution_home_bundle,
};
use tokio::sync::{Mutex as AsyncMutex, Notify, oneshot};
use tokio_util::sync::CancellationToken;

use crate::{
    DispatchEligibility, DispatchRateLimits, EffectivePriority, InMemoryTaskQueueConfigStore,
    ROUTING_CACHE_TTL, RoutingSnapshot, TaskQueueConfigKey, TaskQueueConfigKind,
    TaskQueueConfigStore, UnmovedShards,
    denied_workers::DeniedWorkers,
    lane::LaneHandle,
    metrics as runtime_metrics,
    outbound::delivery::UpgradeWait,
    runtime::queue_stats::{PolledVersion, Versions},
    scanner::pick_lane_for_run_key,
    shard::ShardOwner,
};

mod dispatch;
pub(crate) use dispatch::{Fleet, NexusDeliveryState, SEND_AGAIN};
pub use dispatch::{
    NexusCallEnd, NexusHomeRefusal, NexusQueueHold, NexusTaskHome, NexusTaskPeers, NexusWindowEnd,
    NexusWorkerAnswer, RelayedNexusLease, RelayedNexusTask,
};
mod endpoints;
pub use endpoints::{NexusEndpointLookupError, NexusEndpointRegistry};
mod places;
pub(crate) use places::{NoPlace, WorkerCallPlace, WorkerCallPlaces};

/// Currently-supported completion-callback token envelope version. Mirrors
/// `TokenVersion = 1` (`common/nexus/callback_token.go:17 @ v1.32.0`); `decode`
/// rejects any other value (the version check is the token's only validation —
/// it is opaque + version-checked, not signed).
pub const COMPLETION_TOKEN_VERSION: u8 = 1;

/// HTTP header carrying the completion-callback token on the outbound
/// `StartOperation` request and on the inbound completion `POST`. Verbatim from
/// `CallbackTokenHeader = "Temporal-Callback-Token"`
/// (`common/nexus/callback_token.go:19 @ v1.32.0`).
pub const TEMPORAL_CALLBACK_TOKEN_HEADER: &str = "Temporal-Callback-Token";

/// A returned token must fit the same byte bound as an asynchronous
/// completion (components/nexusoperations/config.go:61-67 @ v1.32.0).
pub const MAX_NEXUS_OPERATION_TOKEN_LENGTH: usize = 4096;

/// HTTP header carrying the handler-issued operation token on a completion callback.
/// The receiver uses it to record a missing started event when completion beats the
/// async-start response (`nexus.HeaderOperationToken`,
/// `common/nexus/nexusrpc/completion.go @ v1.32.0`).
pub const NEXUS_OPERATION_TOKEN_HEADER: &str = "Nexus-Operation-Token";

/// HTTP header carrying the terminal operation state (`succeeded`/`failed`/`canceled`)
/// on a completion `POST`. Verbatim from `headerOperationState = "nexus-operation-state"`
/// (`common/nexus/nexusrpc/api.go:23 @ v1.32.0`). The firing client sets it; the inbound
/// `/nexus/callback` server reads it to select the resolution shape.
pub const NEXUS_OPERATION_STATE_HEADER: &str = "nexus-operation-state";

/// Worker handlers receive this exact URL so a backing workflow can register
/// the callback without knowing the listener address (common/nexus/constants.go:5
/// and components/nexusoperations/executors.go:124-141 @ v1.32.0).
pub const SYSTEM_CALLBACK_URL: &str = "temporal://system";

/// Local completion path for [`SYSTEM_CALLBACK_URL`]. A single listener
/// resolves the originator from the token, so the path needs no namespace
/// (chasm/lib/callback/request.go:98-102 @ v1.32.0).
pub const NEXUS_CALLBACK_PATH: &str = "/nexus/callback";

/// A single invocation can spend at most the destination request timeout,
/// even on an operation with no deadline (components/nexusoperations/config.go:15-19
/// and chasm/lib/nexusoperation/config.go:68-72 @ v1.32.0).
pub const NEXUS_REQUEST_TIMEOUT: Duration = Duration::seconds(10);
/// The namespace minimum applies before selecting HTTP or history
/// (components/nexusoperations/config.go:21-26 and
/// chasm/lib/nexusoperation/task_handler_base.go:116-122 @ v1.32.0).
pub(crate) const NEXUS_MIN_REQUEST_TIMEOUT: Duration = Duration::milliseconds(1500);

/// Default Nexus invocation retry policy
/// (`components/nexusoperations/config.go:122-132,189-196 @ v1.32.0`).
/// `NewExponentialRetryPolicy(initialInterval=1s).WithMaximumInterval(1h)
/// .WithExpirationInterval(NoInterval)`. The standard exponential coefficient is 2.0.
/// Retries are bounded only by schedule-to-close (the timeout scanner owns that cap),
/// not by an expiration interval.
pub const NEXUS_RETRY_INITIAL_INTERVAL: Duration = Duration::seconds(1);
/// Maximum backoff between Nexus StartOperation/CancelOperation attempts.
pub const NEXUS_RETRY_MAXIMUM_INTERVAL: Duration = Duration::hours(1);
/// Exponential backoff coefficient for Nexus operation retries.
pub const NEXUS_RETRY_BACKOFF_COEFFICIENT: f64 = 2.0;

/// Schedule the next attempt from the failure time. The operation timer
/// remains authoritative even when it will fire before the retry. The first
/// failure has zero prior attempts (components/nexusoperations/statemachine.go:276-288,626-638
/// and components/nexusoperations/config.go:189-196 @ v1.32.0).
pub fn nexus_backoff_at(
    identities: &dyn tokeira_types::IdentitySource,
    failed_attempts: u32,
    now: OffsetDateTime,
) -> OffsetDateTime {
    let factor =
        NEXUS_RETRY_BACKOFF_COEFFICIENT.powi(i32::try_from(failed_attempts).unwrap_or(i32::MAX));
    let interval = (NEXUS_RETRY_INITIAL_INTERVAL.as_seconds_f64() * factor)
        .min(NEXUS_RETRY_MAXIMUM_INTERVAL.as_seconds_f64());
    // The configured bounds are whole seconds. Sample a whole nanosecond
    // in [80%, 100%) after capping (common/backoff/retrypolicy.go:153-184 @ v1.32.0).
    let window = interval as u64 * 200_000_000;
    deadline_after(
        now,
        Duration::nanoseconds((4 * window + jitter(identities, window)) as i64),
    )
}

fn jitter(identities: &dyn tokeira_types::IdentitySource, window: u64) -> u64 {
    // A v4 UUID has 62 random low bits. Drop the incomplete final window
    // so all offsets are equally likely, including at the one-hour cap.
    const RANGE: u64 = 1 << 62;
    loop {
        let value = identities.next_uuid().as_u64_pair().1 & (RANGE - 1);
        if value < RANGE - RANGE % window {
            return value % window;
        }
    }
}

/// How often a call can bring an answer that history can't take, before the
/// delivery stops.
///
/// With stock settings Temporal marks the task for the DLQ after 70
/// unexpected errors and attempts the write on the next execution
/// (service/history/queues/executable.go:574-581,613-623,367-384,402-421
/// and common/dynamicconfig/constants.go:2860-2869 @ v1.32.0). Conversion
/// leaves history unchanged. Whoever makes the calls has the counter in memory
/// and commits only the final stop to the pending operation.
pub const MAX_CONVERSION_FAILURES: u32 = 70;

/// The pause before the next call, after so many answers that history couldn't
/// take.
///
/// The queue starts at one and increments before Nack. The scheduler
/// accepts immediate submissions through attempt ten. Later attempts use
/// the incremented count, including those early submissions, in the exponent
/// (service/history/queues/executable.go:94-98,244,574,723-739,795-840,
/// common/util.go:69-71,250-256 and common/backoff/retrypolicy.go:153-184 @ v1.32.0).
pub fn conversion_retry_delay(
    identities: &dyn tokeira_types::IdentitySource,
    failures: u32,
) -> std::time::Duration {
    if failures < 10 {
        return std::time::Duration::ZERO;
    }
    let interval = (1e9 * 1.1_f64.powf(f64::from(failures))).min(180e9);
    let draw = jitter(identities, (interval * 0.2) as u64);
    std::time::Duration::from_nanos((interval * 0.8) as u64 + draw)
}

/// Resolve [`SYSTEM_CALLBACK_URL`] at delivery time. The listener base may
/// include a trailing slash and is never exposed to a worker handler.
pub fn system_callback_post_url(base: &str) -> String {
    format!("{}{}", base.trim_end_matches('/'), NEXUS_CALLBACK_PATH)
}

#[derive(Clone, Debug, PartialEq)]
pub enum NexusStartResult {
    SyncCompleted {
        result: Payloads,
        /// Links the handler returned on the sync-success response.
        links: Vec<Link>,
    },
    /// An unsuccessful operation retains the original failure because a
    /// compatibility wrapper can designate its cause as the actual failure
    /// (components/nexusoperations/completion.go:55-82 @ v1.32.0).
    SyncFailed {
        /// The typed operation failure or its unwrapped legacy cause.
        failure: NexusHttpFailureBody,
    },
    /// A cancellation reported synchronously is a terminal operation
    /// outcome (components/nexusoperations/completion.go:90-105 @ v1.32.0).
    SyncCanceled {
        /// The original failure supplies the cancellation message, stack and cause.
        failure: NexusHttpFailureBody,
    },
    AsyncAccepted {
        /// Handler-issued token identifying the running operation.
        operation_token: String,
        /// Links the handler returned on the async-start response.
        links: Vec<Link>,
    },
    /// A handler can reject a request without resolving the operation.
    /// Retryable errors retain the direct handler failure in attempt state
    /// (components/nexusoperations/executors.go:543-576 @ v1.32.0).
    HandlerError {
        /// The Nexus `HandlerErrorType` (e.g. `BAD_REQUEST`, `INTERNAL`), mapped from the
        /// HTTP status.
        error_type: String,
        /// The decoded `nexus.Failure` body, when the handler returned one. Used to
        /// rehydrate the caller's `NexusOperationError -> HandlerError -> ApplicationError`
        /// chain; `None` when the body was absent or not a JSON Nexus failure.
        failure: Option<NexusHttpFailureBody>,
        /// Explicit retry behavior takes precedence over the handler type.
        retryable: bool,
    },
}

/// Classified result of one External-endpoint `CancelOperation` call.
///
/// Transport failures remain the trait's outer `Err` and are retryable. HTTP
/// responses are returned here so the runtime can durably record success,
/// retryable backoff, or terminal failure without making the kernel understand
/// HTTP statuses or headers.
#[derive(Clone, Debug, PartialEq)]
pub enum NexusCancelResult {
    /// The handler acknowledged the cancellation request with `202 Accepted`.
    Succeeded,
    /// A mapped Nexus handler error.
    HandlerError {
        /// Nexus handler-error type derived from the status.
        error_type: String,
        /// Decoded Nexus failure body when present.
        failure: Option<NexusHttpFailureBody>,
        /// Status/header-derived retry decision.
        retryable: bool,
    },
    /// An HTTP status outside the Nexus handler-error mapping. v1.32.0 treats
    /// this as a retryable unexpected-response call error.
    UnexpectedResponse {
        /// Diagnostic error text retained in attempt state.
        message: String,
    },
}

/// A handler can send a typed failure or an older, untyped cause. Preserve
/// the nested message and retry override through classification so a retry
/// and a terminal resolution report the same cause
/// (common/nexus/nexusrpc/client.go:98-134 @ v1.32.0).
#[derive(Clone, Debug, PartialEq, Default, Deserialize)]
pub struct NexusHttpFailureBody {
    /// Empty for a synthesized status wrapper, whose cause owns the message.
    #[serde(default)]
    pub message: String,
    /// Preserved separately from the handler message on typed failures.
    #[serde(default, rename = "stackTrace")]
    pub stack_trace: String,
    /// Even an empty map selects the generic failure conversion
    /// (common/nexus/failure.go:198,261-278 @ v1.32.0).
    pub metadata: Option<std::collections::BTreeMap<String, String>>,
    /// The SDK's json.RawMessage distinguishes explicit null from omission
    /// (nexus/api.go:22-23 in Nexus SDK Go v0.6.0).
    #[serde(default, deserialize_with = "present_details")]
    pub details: Option<serde_json::Value>,
    /// Keep an opaque HTTP value's spelling when a typed interpretation
    /// would reorder its keys or change a number.
    #[serde(skip)]
    pub(crate) raw_details: Option<String>,
    /// A typed handler may wrap another Nexus failure.
    pub cause: Option<Box<NexusHttpFailureBody>>,
}

fn present_details<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<serde_json::Value>, D::Error> {
    serde_json::Value::deserialize(deserializer).map(Some)
}

impl NexusHttpFailureBody {
    pub(crate) fn metadata_value(&self, key: &str) -> Option<&str> {
        self.metadata.as_ref()?.get(key).map(String::as_str)
    }
}

/// Resolves a namespace id to its human-readable name for the runtime publisher.
///
/// The publisher holds only namespace ids — never names (tokeira namespace ids are a
/// non-invertible function of the name) — and needs a name twice: to tag the outbound
/// metric of a caller-side StartOperation against an *External* endpoint with the
/// originator's namespace, and to name the target namespace in the event that resolves an
/// external signal or cancel request whose command named none. The edge owns the name
/// registry, so the bootstrap injects an implementation backed by the namespace cache;
/// when absent (e.g. unit harnesses) the outbound metric simply omits the request rather
/// than tagging it with an unresolved namespace, and the resolving event keeps an empty
/// name.
#[async_trait]
pub trait NexusNamespaceResolver: Send + Sync {
    /// A successful absence is definitive; lookup errors remain retryable and
    /// must never author a namespace-not-found workflow event.
    async fn name_for_id(&self, namespace_id: NamespaceId) -> Result<Option<String>>;
}

/// External handlers need both the address and the opaque token. The
/// scheduled-event link identifies the caller independently of that token.
#[derive(Debug)]
pub struct NexusStartCallback {
    /// Fully expanded URL on the caller's frontend.
    pub url: String,
    /// Forwarded verbatim when the handler completes asynchronously.
    pub token: String,
    /// Link back to the scheduled event on the originating run.
    pub link: Link,
}

/// The cancellation failure and timeout counter both use TimeoutType.String()
/// (components/nexusoperations/executors.go:45-47,502-510 @ v1.32.0 and
/// enums/v1/workflow.pb.go:726-735 in API v1.63.5).
pub fn nexus_timeout_name(kind: NexusTimeoutType) -> &'static str {
    match kind {
        NexusTimeoutType::ScheduleToClose => "ScheduleToClose",
        NexusTimeoutType::ScheduleToStart => "ScheduleToStart",
        NexusTimeoutType::StartToClose => "StartToClose",
    }
}

/// Each attempt gets a fresh copy of the scheduled headers so computed
/// deadlines never become caller overrides on retry or cancellation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NexusRequestOptions {
    /// Remaining request budget, already checked against the minimum.
    pub request: std::time::Duration,
    /// Lowercase keys, including any Operation-Timeout for this attempt.
    pub headers: BTreeMap<String, String>,
}

/// Transport errors are retryable. Keep them distinct from terminal
/// operation errors such as an oversized response body
/// (components/nexusoperations/executors.go:545-576 @ v1.32.0).
#[derive(Debug, thiserror::Error)]
pub enum NexusTransportError {
    /// The HTTP request expired before the response was complete.
    #[error("{0}")]
    Deadline(String),
    /// A request could not be sent or its response could not be read.
    #[error("{0}")]
    Request(String),
}

#[async_trait]
pub trait NexusHttpClient: Send + Sync {
    /// Start a Nexus operation on an External endpoint over HTTP.
    ///
    /// `operation_id` is tokeira's per-operation identifier, sent as the
    /// `Nexus-Request-Id` for handler-side idempotency. The returned
    /// [`NexusStartResult`] is mapped to a `NexusResolution` by the publisher.
    async fn start_operation(
        &self,
        address: &str,
        operation_id: &str,
        service: &str,
        operation: &str,
        input: &Payloads,
        schedule_to_close_timeout: Option<Duration>,
        trace_headers: &[KeyValue],
    ) -> Result<NexusStartResult>;

    /// Send a workflow start with its callback. Clients without callback
    /// transport must fail explicitly to avoid stranding an asynchronous start.
    async fn start_with_callback(
        &self,
        _address: &str,
        _pending: &PendingNexusOperation,
        _callback: &NexusStartCallback,
        _timeouts: NexusRequestOptions,
        _trace_headers: &[KeyValue],
    ) -> Result<NexusStartResult> {
        bail!("Nexus client does not support asynchronous external operations")
    }

    /// Cancel a started Nexus operation on an External endpoint.
    ///
    /// The cancel URL is `{address}/{service}/{operation}/cancel`, so the
    /// operation **name** (not tokeira's operation id) is required — the caller
    /// resolves it from the pending operation. `operation_token` is sent as the
    /// `Nexus-Operation-Token` header (`common/nexus/nexusrpc/handle.go:25-34 @ v1.32.0`).
    async fn cancel_operation(
        &self,
        address: &str,
        service: &str,
        operation: &str,
        operation_token: &str,
        timeouts: NexusRequestOptions,
        trace_headers: &[KeyValue],
    ) -> Result<NexusCancelResult>;
}

#[derive(Clone, Debug, PartialEq)]
pub enum EndpointTarget {
    External {
        address: String,
    },
    Worker {
        namespace_id: NamespaceId,
        task_queue: TaskQueueName,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub struct NexusEndpointConfig {
    /// The store's ID of the endpoint. It stays when an operator renames it.
    pub id: String,
    /// Its name now, which a worker hears with each call.
    pub name: String,
    pub target: EndpointTarget,
}

/// The system endpoint shares the workflow service's request conversion and
/// signal-with-start path. Only a committed caller operation can invoke it.
#[async_trait]
pub trait SystemNexusHandler: Send + Sync {
    /// Decode the admitted operation to derive its placement without taking
    /// a workflow id from a peer.
    fn target(
        &self,
        namespace: &str,
        pending: &PendingNexusOperation,
    ) -> Result<tokeira_types::WorkflowId, crate::SystemNexusFailure>;

    /// Apply only at the target home, carrying the source guard to the lane.
    /// Return the effective run and whether this call created it.
    async fn execute(
        &self,
        namespace_id: NamespaceId,
        caller: Link,
        pending: &PendingNexusOperation,
        delivery: crate::SystemNexusDelivery,
    ) -> Result<(tokeira_types::RunId, bool), crate::OutboundDeliveryOutcome>;

    /// Build the linked result or classify the service answer at the source.
    fn resolve(
        &self,
        namespace: &str,
        pending: &PendingNexusOperation,
        answer: Result<
            (tokeira_types::WorkflowId, tokeira_types::RunId, bool),
            crate::SystemNexusFailure,
        >,
    ) -> Result<NexusResolution>;
}

/// Worker-visible Nexus task token.
///
/// The field numbers are those of `temporal.server.api.token.v1.NexusTask`
/// in `proto/internal/temporal/server/api/token/v1/message.proto
/// @ v1.32.0`. Its field 4, the queue's kind, is left out: Temporal needs it to route
/// the answer to the queue's partition, and the broker finds a task by its ID alone.
/// That server-internal proto is not part of Tokeira's vendored public API tree, so
/// the compatible prost message lives beside the broker that authors it. Private
/// workflow routing is deliberately absent and retained in [`NexusTaskCorrelation`]
/// instead.
#[derive(Clone, PartialEq, Message)]
pub struct NexusTaskToken {
    /// Stable namespace UUID of the worker target.
    #[prost(string, tag = "1")]
    pub namespace_id: String,
    /// Normal Nexus task-queue name used for poll delivery.
    #[prost(string, tag = "2")]
    pub task_queue: String,
    /// Server-authored UUID identifying one outstanding dispatch.
    #[prost(string, tag = "3")]
    pub task_id: String,
}

impl NexusTaskToken {
    /// Encode the token with protobuf, matching Temporal's task-token serializer.
    pub fn encode(&self) -> Result<Vec<u8>> {
        Ok(self.encode_to_vec())
    }

    /// Decode the protobuf token. A field that it does not know, such as the
    /// queue's kind, is skipped.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        <Self as Message>::decode(bytes)
            .map_err(|error| anyhow!("Error deserializing task token.: {error}"))
    }
}

/// Private delivery route retained by Tokeira for one worker-visible Nexus
/// `task_id`.
///
/// The token exposes only the stable worker-delivery identity. Tokeira keeps
/// its private routing address beside the disposable delivery queue, so neither
/// workflow authority nor an HTTP waiter leaks onto the wire. Workflow routing
/// is reconstructible from authoritative pending state; HTTP routing is scoped
/// to the lifetime of the current caller.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NexusTaskCorrelation {
    /// Route a worker outcome to the authoritative pending workflow operation.
    Workflow {
        /// Run owning the pending operation.
        run_key: RunKey,
        /// Pending-operation key within the run.
        operation_id: String,
        /// Scheduled-event fence for stale-result rejection.
        scheduled_event_id: i64,
        /// Exact generation captured before queue publication. Public task tokens
        /// remain wire-compatible; this private route fences late worker replies.
        attempt: NexusWorkflowAttempt,
        /// Original source ownership for durable recovery dispatches. This opaque
        /// local capability is never encoded into a worker-visible token.
        authority: Option<NexusDeliveryAuthority>,
        /// Whether this delivery attempts to start or cancel the operation. Failed
        /// worker responses do not echo a response variant, so the private route
        /// retains this distinction for correct lifecycle handling.
        task_kind: NexusWorkflowTaskKind,
        /// Exact queue/version origin returned to the Worker.
        origin: WorkerTaskOrigin,
    },
    /// Deliver one worker response to the caller-facing HTTP request that
    /// synchronously dispatched this task.
    Http {
        /// Opaque ID understood only by the edge-owned waiter registry.
        waiter_id: String,
        /// The origin used for response authorization must follow any redirection.
        origin: WorkerTaskOrigin,
    },
    /// Deliver one worker response to the current worker-compute outbox attempt.
    WorkerCompute {
        /// Durable action identity.
        action_id: uuid::Uuid,
        /// Current delivery-claim fence.
        claim_epoch: u64,
        /// The origin used for response authorization must follow any redirection.
        origin: WorkerTaskOrigin,
    },
}

/// Kind of workflow-originated Nexus delivery retained in private correlation state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NexusWorkflowTaskKind {
    /// `StartOperation` invocation.
    StartOperation,
    /// `CancelOperation` invocation.
    CancelOperation,
}

/// Identity of one workflow-originated invocation, retained with its task ID.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NexusWorkflowAttempt {
    /// Completed-attempt count observed before this invocation.
    pub generation: u32,
    /// Cancellation request identity; absent for a start invocation.
    pub requested_event_id: Option<i64>,
}

/// Opaque ownership captured before a workflow-originated worker invocation.
/// A reply may use this acquisition only; it cannot borrow a replacement owner's
/// fence. The private fields prevent the edge from constructing authority.
#[derive(Clone, Debug)]
pub struct NexusDeliveryAuthority {
    // Poll, rediscovery and close hooks can hold copies of one authority.
    // Taking this permit once fences duplicate observations even if the
    // source commit needs to be retried.
    breaker: Option<Arc<Mutex<Option<crate::circuit_breaker::Permit>>>>,
    pub(crate) row: tokeira_storage::OperationRow,
    pub(crate) attempt: crate::outbound::driver::Attempt,
    sent_at: OffsetDateTime,
    dispatched_at: tokio::time::Instant,
    expires_at: tokio::time::Instant,
    operation_deadline: Option<OffsetDateTime>,
    /// The version under which this node's queue sampler counts the operation.
    counted_as: Option<WorkerDeploymentVersionRef>,
}

impl NexusDeliveryAuthority {
    pub(crate) fn new(
        row: tokeira_storage::OperationRow,
        attempt: crate::outbound::driver::Attempt,
        sent_at: OffsetDateTime,
        request: std::time::Duration,
    ) -> Self {
        // Matching reserves a second to return a timeout to the caller. The
        // ten-second request cap already fits inside matching's minute limit
        // (service/matching/matching_engine.go:2663-2665, common/contextutil/deadline.go:32-38,
        // components/nexusoperations/config.go:15-33 @ v1.32.0).
        let dispatched_at = tokio::time::Instant::now();
        Self {
            row,
            attempt,
            sent_at,
            dispatched_at,
            breaker: None,
            operation_deadline: None,
            counted_as: None,
            expires_at: dispatched_at + request.saturating_sub(std::time::Duration::from_secs(1)),
        }
    }

    pub(crate) fn with_breaker(mut self, permit: crate::circuit_breaker::Permit) -> Self {
        permit.bind_worker(&self.attempt.acquisition.cancel);
        self.breaker = Some(Arc::new(Mutex::new(Some(permit))));
        self
    }

    fn take_permit(&self) -> Option<crate::circuit_breaker::Permit> {
        self.breaker
            .as_ref()?
            .lock()
            .expect("worker breaker permit")
            .take()
    }

    /// Record one worker call even if history cannot convert its body. The
    /// first observation wins across replies, timeout and ownership loss.
    /// A retryable handler error counts before history conversion
    /// (components/nexusoperations/executors.go:339-343,797-801,1023-1047 @ v1.32.0).
    pub fn report_destination(&self, down: bool, now: OffsetDateTime) {
        if let Some(permit) = self.take_permit()
            && self.attempt.acquisition.valid()
        {
            permit.finish(down, now);
        }
    }

    /// End the breaker's part in a call that no home of the queue has accepted. That
    /// says nothing about the endpoint. Six such ends in a row would pause its operations
    /// for a minute, and the queue has a home again long before that.
    pub(crate) fn release_destination(&self) {
        drop(self.take_permit());
    }

    /// Name the version of the run that sends the task. The queue sampler reports the
    /// run's waiting operations under it, whatever version their workers have.
    pub(crate) fn counted_as(mut self, version: Option<&WorkerDeploymentVersionRef>) -> Self {
        self.counted_as = version.cloned();
        self
    }

    /// When the worker's time to answer ends. An answer after that is dropped.
    // Poll and reply race on the monotonic clock. Project that same interval
    // onto the dispatch wall clock so rediscovery lag never shifts backoff
    // (components/nexusoperations/statemachine.go:276-288,626-638 @ v1.32.0).
    pub fn deadline(&self) -> OffsetDateTime {
        deadline_after(
            self.sent_at,
            Duration::try_from(self.latency()).expect("bounded request"),
        )
    }

    // An unanswered delivery stays until its failure is written, also when storage is
    // away for long. Without it the driver would send the same attempt again. It is of
    // no use once the driver no longer finds the row, because the operation has ended
    // and the notice of that got lost. One more maximum request budget (ten seconds)
    // covers a row that the driver hasn't come across yet.
    fn disposable(&self, now: tokio::time::Instant) -> bool {
        !self.attempt.acquisition.valid()
            || now >= self.expires_at + NEXUS_REQUEST_TIMEOUT.unsigned_abs()
                && !self.attempt.row_is_known()
    }

    pub(crate) fn latency(&self) -> std::time::Duration {
        self.expires_at - self.dispatched_at
    }

    /// The operation can expire before the delivery lease. Keep the same
    /// schedule or start anchor through every queue change. History still
    /// owns timeout resolution, including when the broker loses this hint.
    /// components/nexusoperations/executors.go:220-229,253,716-726 @ v1.32.0
    pub(crate) fn for_operation(
        row: tokeira_storage::OperationRow,
        attempt: crate::outbound::driver::Attempt,
        sent_at: OffsetDateTime,
        request: std::time::Duration,
        pending: &PendingNexusOperation,
    ) -> Self {
        Self {
            operation_deadline: nexus_deadline(pending.scheduled_at, NexusTimeouts::from(pending)),
            ..Self::new(row, attempt, sent_at, request)
        }
    }

    fn waiting_at(&self, now: OffsetDateTime) -> bool {
        self.active()
            && self
                .operation_deadline
                .is_none_or(|deadline| now < deadline)
    }

    pub(crate) fn active(&self) -> bool {
        self.attempt.acquisition.valid() && tokio::time::Instant::now() < self.expires_at
    }
}

impl PartialEq for NexusDeliveryAuthority {
    fn eq(&self, other: &Self) -> bool {
        self.row.incarnation == other.row.incarnation
            && self.attempt.acquisition.shard_id == other.attempt.acquisition.shard_id
            && self.attempt.acquisition.epoch == other.attempt.acquisition.epoch
            && self.attempt.acquisition.generation == other.attempt.acquisition.generation
            && self.sent_at == other.sent_at
            && self.dispatched_at == other.dispatched_at
            && self.expires_at == other.expires_at
            && self.operation_deadline == other.operation_deadline
    }
}

impl Eq for NexusDeliveryAuthority {}

/// An observed worker reply. Runtime hydration supplies its workflow identity;
/// the edge translates only the response payload.
#[derive(Clone, Debug)]
pub enum NexusWorkerResult {
    /// Matching accepted the reply but history could not convert it.
    /// The error is for the stop log only. No call or failure goes into history.
    ConversionFailed(String),
    /// Outcome of a StartOperation invocation.
    Start(NexusResolution),
    /// Outcome of cancellation delivery, independent of operation completion.
    Cancel(tokeira_kernel::NexusCancellationAttemptOutcome),
}

/// Reserve the rest of the service message for the namespace, workflow ID
/// and operation ID. A handler can otherwise supply a whole failure's worth
/// of text for each pending stop.
pub(crate) const STOP_ERROR_BYTES: usize = crate::MAX_SERVICE_ERROR_MESSAGE_BYTES / 4;

/// The marker counts toward [`STOP_ERROR_BYTES`] so the marked text fits on retry.
pub(crate) const STOP_ERROR_MARKER: &str = "... <truncated>";

/// Format the error chain for a Nexus delivery stop. Both worker and HTTP
/// replies use this bound so a retry retains only the marked UTF-8 prefix.
/// Applying this function to its own output leaves it unchanged. The edge
/// formats worker errors before the runtime bounds them again for retries.
/// Temporal logs the full error (service/history/queues/executable.go:614-620 @ v1.32.0).
pub fn nexus_conversion_diagnostic(error: &dyn fmt::Display) -> String {
    #[derive(Default)]
    struct Diagnostic {
        text: String,
        truncated: bool,
    }

    impl fmt::Write for Diagnostic {
        fn write_str(&mut self, text: &str) -> fmt::Result {
            if self.truncated {
                return Err(fmt::Error);
            }
            let remaining = STOP_ERROR_BYTES - self.text.len();
            if text.len() > remaining {
                self.truncated = true;
                self.text
                    .push_str(&text[..text.floor_char_boundary(remaining)]);
                return Err(fmt::Error);
            }
            self.text.push_str(text);
            Ok(())
        }
    }

    let mut diagnostic = Diagnostic::default();
    // A Display implementation can swallow the writer's error or return
    // its own. Only the writer knows whether any text exceeded the bound.
    let _ = write!(diagnostic, "{error:#}");
    if diagnostic.truncated {
        let end = diagnostic
            .text
            .floor_char_boundary(STOP_ERROR_BYTES - STOP_ERROR_MARKER.len());
        diagnostic.text.truncate(end);
        diagnostic.text.push_str(STOP_ERROR_MARKER);
    }
    diagnostic.text
}

/// An opaque, versioned JSON token for an asynchronous completion. The
/// identity lets the frontend authorize before reading a run and lets
/// history find a reset successor after deletion. Tokens are unsigned, so
/// the lane checks that identity again on each fenced attempt
/// (service/frontend/nexus_completion_http_handler.go:125-212 and
/// components/nexusoperations/completion.go:199-247 @ v1.32.0).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NexusCompletionToken {
    /// Absent on tokens issued before namespace-based admission.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace_id: Option<NamespaceId>,
    /// Always paired with the namespace on newly issued tokens.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_id: Option<tokeira_types::WorkflowId>,
    /// Global handle of the originator (caller) run that owns the pending operation.
    pub originator_run_key: RunKey,
    /// tokeira's per-operation identifier (the pending op key).
    pub operation_id: String,
    /// Event ID of the `NexusOperationScheduled` event — the fencing key.
    pub scheduled_event_id: i64,
    /// Originating request ID (wire-parity with `NexusOperationCompletion.request_id`).
    pub request_id: String,
    /// Retained for receivers that build the failure from the token.
    #[serde(default)]
    pub endpoint: String,
    #[serde(default)]
    pub service: String,
    #[serde(default)]
    pub operation: String,
}

/// Outer `{v,d}` envelope. Mirrors `CallbackToken { Version int json:"v"; Data string
/// json:"d" }` (`common/nexus/callback_token.go @ v1.32.0`): `d` is base64url of the
/// serialized inner token.
#[derive(Serialize, Deserialize)]
struct CompletionTokenEnvelope {
    #[serde(rename = "v")]
    version: u8,
    #[serde(rename = "d")]
    data: String,
}

impl NexusCompletionToken {
    /// Encode to the versioned `{v,d}` envelope JSON string carried in the
    /// `Temporal-Callback-Token` header.
    ///
    /// `d = base64url(serde_json(inner))`; outer = `serde_json(envelope)`. Mirrors
    /// `Tokenize` (`common/nexus/callback_token.go @ v1.32.0`) which is
    /// `base64.URLEncoding(proto.Marshal(..))` then `json.Marshal({v,d})`. The inner
    /// codec is `serde_json` rather than `proto.Marshal` (the inner type carries a
    /// tokeira `RunKey`, not the proto identity tuple; matches the existing
    /// `NexusTaskToken` convention). The outer envelope shape and the URL-safe base64
    /// alphabet are matched so wire-parity with a Temporal peer is later a swap of the
    /// inner codec only.
    pub fn encode(&self) -> Result<String> {
        use base64::Engine as _;
        let inner = serde_json::to_vec(self)
            .map_err(|error| anyhow!("encoding nexus completion token: {error}"))?;
        let envelope = CompletionTokenEnvelope {
            version: COMPLETION_TOKEN_VERSION,
            data: base64::engine::general_purpose::URL_SAFE.encode(inner),
        };
        serde_json::to_string(&envelope)
            .map_err(|error| anyhow!("encoding nexus completion token envelope: {error}"))
    }

    /// Decode and version-check the `{v,d}` envelope.
    ///
    /// Validates the envelope version before decoding the inner payload, matching
    /// `DecodeCallbackToken`'s `status.Errorf(codes.InvalidArgument, "unsupported token
    /// version: %d")` (`common/nexus/callback_token.go @ v1.32.0`). The
    /// `InvalidArgument`→`BadRequest` mapping for the wire response lives at the inbound
    /// `/nexus/callback` handler (Wave 5); here a wrong version is simply a decode
    /// failure whose message contains `"unsupported nexus completion token version"`.
    pub fn decode(s: &str) -> Result<Self> {
        use base64::Engine as _;
        let envelope: CompletionTokenEnvelope = serde_json::from_str(s)
            .map_err(|error| anyhow!("invalid nexus completion token: {error}"))?;
        if envelope.version != COMPLETION_TOKEN_VERSION {
            bail!(
                "unsupported nexus completion token version: {}",
                envelope.version
            );
        }
        let inner = base64::engine::general_purpose::URL_SAFE
            .decode(envelope.data.as_bytes())
            .map_err(|error| anyhow!("invalid nexus completion token data: {error}"))?;
        let token: Self = serde_json::from_slice(&inner)
            .map_err(|error| anyhow!("invalid nexus completion token payload: {error}"))?;
        if token.namespace_id.is_some() != token.workflow_id.is_some() {
            bail!("incomplete Nexus callback identity");
        }
        Ok(token)
    }

    /// The token among a callback's headers, whose names have no case. `None`
    /// if there is none that this release could have issued.
    pub(crate) fn of_callback(header: &BTreeMap<String, String>) -> Option<Self> {
        let (_, token) = header
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(TEMPORAL_CALLBACK_TOKEN_HEADER))?;
        Self::decode(token).ok()
    }
}

/// Older handlers may send an application error on cancellation. A
/// cancellation already carrying details keeps the full message unchanged
/// (components/nexusoperations/completion.go:90-109 @ v1.32.0).
pub fn normalize_nexus_cancellation(cause: failure_proto::Failure) -> failure_proto::Failure {
    if matches!(
        cause.failure_info,
        Some(failure_proto::failure::FailureInfo::CanceledFailureInfo(_))
    ) {
        return cause;
    }
    failure_proto::Failure {
        message: cause.message,
        stack_trace: cause.stack_trace,
        cause: cause.cause,
        failure_info: Some(failure_proto::failure::FailureInfo::CanceledFailureInfo(
            Default::default(),
        )),
        ..Default::default()
    }
}

// Repeat on every OCC attempt. A start committed since admission supplies its
// own token, and an unsigned callback must never select another workflow by
// swapping a run key, even when a closed run would trigger reset fallback
// (components/nexusoperations/completion.go:199-222 and
// components/nexusoperations/executors.go:944-960 @ v1.32.0).
pub(crate) fn prepare_callback(
    state: &tokeira_kernel::WorkflowState,
    request: &mut NexusOperationResolvedRequest,
) -> Result<()> {
    let NexusResolution::CompletionReceived {
        namespace_id,
        workflow_id,
        operation_token,
        outcome,
        ..
    } = &mut request.resolution
    else {
        return Ok(());
    };
    if namespace_id.is_some_and(|ns| ns != state.namespace_id)
        || workflow_id
            .as_ref()
            .is_some_and(|wf| wf != &state.workflow_id)
    {
        return Err(
            crate::lane::KernelRejected(tokeira_kernel::Reject::UnknownNexusOperation(
                request.operation_id.clone(),
            ))
            .into(),
        );
    }
    // Leave stale commands untouched so the kernel returns the original
    // rejection, including RunClosed for reset fallback. Only a matching
    // open run may reject the failure as malformed
    // (components/nexusoperations/completion.go:199-222 @ v1.32.0).
    let canceled = matches!(
        outcome,
        tokeira_kernel::NexusCompletionOutcome::Canceled { .. }
    );
    if state.is_open()
        && let Some(op) = state.pending_nexus_operations.get(&request.operation_id)
        && op.scheduled_event_id == request.scheduled_event_id
        && let tokeira_kernel::NexusCompletionOutcome::Failed { failure }
        | tokeira_kernel::NexusCompletionOutcome::Canceled { failure } = outcome
    {
        let cause = crate::nexus_completion_cause(failure, canceled)?;
        let token = if op.started {
            &op.operation_token
        } else {
            &*operation_token
        };
        *failure = failure_to_payload(&failure_proto::Failure {
            message: "nexus operation completed unsuccessfully".into(),
            failure_info: Some(
                failure_proto::failure::FailureInfo::NexusOperationExecutionFailureInfo(
                    failure_proto::NexusOperationFailureInfo {
                        endpoint: op.endpoint.clone(),
                        service: op.service.clone(),
                        operation: op.operation.clone(),
                        scheduled_event_id: op.scheduled_event_id,
                        // Older SDKs still decode the deprecated operation ID.
                        #[allow(deprecated)]
                        operation_id: token.clone(),
                        operation_token: token.clone(),
                    },
                ),
            ),
            cause: Some(Box::new(cause)),
            ..Default::default()
        });
    }
    Ok(())
}

/// A terminal Nexus operation completion to deliver. The `Nexus-Operation-State` header
/// value and the body are a **single discriminator** — mirroring `applyToHTTPRequest`'s
/// `Error != nil` branch (`common/nexus/nexusrpc/completion.go @ v1.32.0`) — so an
/// inconsistent state/body pair (e.g. `succeeded` carrying a failure body) is
/// unrepresentable. There is no terminal `running` completion, so it is excluded.
#[derive(Clone, Debug, PartialEq)]
pub enum NexusCompletion {
    /// `Nexus-Operation-State: succeeded` — the result payloads (the payload serializer
    /// picks the content-type; may be empty).
    Succeeded(Payloads),
    /// `Nexus-Operation-State: failed` — the JSON-marshaled Nexus failure body bytes
    /// (built by the Wave 4 firing handler), sent with `Content-Type: application/json`.
    Failed(Vec<u8>),
    /// `Nexus-Operation-State: canceled` — the JSON-marshaled Nexus failure body, sent as
    /// state `canceled` (NOT `failed`), per `GetNexusCompletion`'s canceled arm @ v1.32.0.
    Canceled(Vec<u8>),
}

impl NexusCompletion {
    /// The exact `Nexus-Operation-State` header value (lowercase, American spelling),
    /// matching the nexus-rpc SDK `OperationState` consts used by `completion.go @ v1.32.0`.
    pub fn operation_state(&self) -> &'static str {
        match self {
            NexusCompletion::Succeeded(_) => "succeeded",
            NexusCompletion::Failed(_) => "failed",
            NexusCompletion::Canceled(_) => "canceled",
        }
    }
}

/// The JSON body of a `failed`/`canceled` completion `POST` as 0.9.1 writes and reads it:
/// a message, and the originating failure as a kernel [`Payload`] (a serialized
/// `temporal.api.failure.v1.Failure`).
///
/// This release posts v1.32.0's `nexus.Failure` instead, and this form only while a node
/// of 0.9.1 can still get the callback
/// ([`completion_failure_body`](crate::completion_failure_body)). It reads both for good
/// ([`admit_nexus_completion_failure`](crate::admit_nexus_completion_failure)).
///
/// A metadata value of the failure payload is written as a JSON string when it is UTF-8,
/// as releases that held metadata as text wrote every value, and as an array of byte
/// values otherwise; [`decode`](Self::decode) reads either. Every failure payload
/// Tokeira builds has UTF-8 metadata (`failure_to_payload`), so the body it writes is
/// byte-identical to an earlier release's and nodes on either release read each other's
/// bodies.
#[derive(Clone, Debug, PartialEq)]
pub struct NexusCompletionFailureBody {
    /// What became of the operation, in words. No release reads it.
    pub message: String,
    /// The failure that the caller's workflow gets as the cause.
    pub failure: Payload,
}

impl NexusCompletionFailureBody {
    /// Serialize to the JSON body bytes carried in a `NexusCompletion::Failed`/`Canceled`.
    pub fn encode(&self) -> Vec<u8> {
        let wire = FailureBodyWire {
            message: self.message.clone(),
            failure: self.failure_wire(),
        };
        // Strings, byte lists and integers cannot fail to serialize; fall back to an
        // empty body rather than panicking on the off chance they do.
        serde_json::to_vec(&wire).unwrap_or_default()
    }

    /// The value of the member `failure`, for a body that has other members too.
    pub(crate) fn failure_member(&self) -> impl Serialize {
        self.failure_wire()
    }

    fn failure_wire(&self) -> FailurePayloadWire {
        FailurePayloadWire {
            data: self.failure.data.clone(),
            metadata: self
                .failure
                .metadata
                .iter()
                .map(|(key, value)| {
                    let value = match String::from_utf8(value.clone()) {
                        Ok(text) => MetadataValueWire::Text(text),
                        Err(error) => MetadataValueWire::Bytes(error.into_bytes()),
                    };
                    (key.clone(), value)
                })
                .collect(),
            external_payloads: self.failure.external_payloads.clone(),
        }
    }

    /// Decode the JSON body bytes (used by the inbound `/nexus/callback` handler).
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let wire: FailureBodyWire = serde_json::from_slice(bytes)
            .map_err(|error| anyhow!("invalid nexus completion failure body: {error}"))?;
        Ok(Self {
            message: wire.message,
            failure: Payload {
                data: wire.failure.data,
                metadata: wire
                    .failure
                    .metadata
                    .into_iter()
                    .map(|(key, value)| {
                        let value = match value {
                            MetadataValueWire::Text(text) => text.into_bytes(),
                            MetadataValueWire::Bytes(bytes) => bytes,
                        };
                        (key, value)
                    })
                    .collect(),
                external_payloads: wire.failure.external_payloads,
            },
        })
    }
}

/// [`NexusCompletionFailureBody`] as it is written: the same fields, in the same order,
/// as the derived form of the body and its [`Payload`] when metadata was text.
#[derive(Serialize, Deserialize)]
struct FailureBodyWire {
    message: String,
    failure: FailurePayloadWire,
}

#[derive(Serialize, Deserialize)]
struct FailurePayloadWire {
    data: Vec<u8>,
    metadata: BTreeMap<String, MetadataValueWire>,
    // An absent list read as empty, as `Payload` reads it.
    #[serde(default)]
    external_payloads: Vec<ExternalPayloadDetail>,
}

/// A metadata value: a JSON string when it is UTF-8, else an array of byte values.
#[derive(Serialize, Deserialize)]
#[serde(untagged)]
enum MetadataValueWire {
    Text(String),
    Bytes(Vec<u8>),
}

/// Outcome of a single completion-callback `POST`. The Wave 4 firing handler maps this
/// to a kernel `CallbackAttemptOutcome` (`Delivered`→`Succeeded`,
/// `RetryableError`→`RetryableFailure`, `NonRetryableError`→`NonRetryableFailure`).
#[derive(Clone, Debug, PartialEq)]
pub enum CompletionDeliveryOutcome {
    /// HTTP 2xx — the completion was accepted by the endpoint.
    Delivered,
    /// Transport error, or a retryable status — the callback should back off and retry.
    RetryableError { detail: String },
    /// A non-retryable handler-error status — the callback is terminally failed.
    NonRetryableError { detail: String },
}

/// Delivers an async Nexus operation completion to a callback URL over the Nexus
/// completion HTTP protocol. Mirrors `nexusrpc.CompletionHTTPClient.CompleteOperation`
/// (`common/nexus/nexusrpc/completion.go @ v1.32.0`).
#[async_trait]
pub trait NexusCompletionClient: Send + Sync {
    /// `POST {url}` a Nexus operation `completion`.
    ///
    /// Sets `Nexus-Operation-State` (from `completion`), `Temporal-Callback-Token` (the
    /// already-encoded `token` string, sent verbatim), `Nexus-Operation-Token` (the
    /// handler-issued `operation_token`), and `User-Agent: temporalio/server` (the inbound
    /// handler validates this). The body follows the `completion` variant:
    /// `Succeeded` sends the result `Payloads` (payload-serializer content-type);
    /// `Failed`/`Canceled` send the JSON Nexus failure with `Content-Type:
    /// application/json`. The `url` is always a resolved `http(s)://` address — the runtime
    /// resolves `SYSTEM_CALLBACK_URL` to the configured local listener before calling.
    ///
    /// The receiver uses `links` only if completion precedes the start reply.
    ///
    /// Returns the delivery outcome (never an `Err` for an HTTP/transport result — those
    /// are folded into `RetryableError`/`NonRetryableError`); the outer `Err` is
    /// reserved for un-classifiable pre-flight failures.
    async fn complete_operation(
        &self,
        url: &str,
        token: &str,
        operation_token: &str,
        completion: NexusCompletion,
        links: &[Link],
    ) -> Result<CompletionDeliveryOutcome>;

    /// `POST {url}` a completion with everything that accompanies it.
    /// Transports without headers can still deliver the outcome and links.
    async fn complete_with_context(
        &self,
        url: &str,
        token: &str,
        operation_token: &str,
        completion: NexusCompletion,
        context: &CompletionContext<'_>,
    ) -> Result<CompletionDeliveryOutcome> {
        self.complete_operation(url, token, operation_token, completion, context.links)
            .await
    }
}

/// What accompanies the outcome in a completion `POST`.
#[derive(Clone, Copy, Debug)]
pub struct CompletionContext<'a> {
    /// The headers that the caller attached to its callback. They go out as they are, over
    /// those that the server sets (`common/nexus/nexusrpc/completion.go:160-179 @ v1.32.0`).
    pub header: &'a BTreeMap<String, String>,
    /// Name the workflow or activity behind the operation. The receiver uses them only if
    /// the completion comes before the start reply.
    pub links: &'a [Link],
    /// When the workflow started or the activity was scheduled. The receiver dates a
    /// fabricated start event with it.
    pub start_time: Option<OffsetDateTime>,
    /// When the workflow or activity closed, which can be long before the delivery.
    pub close_time: Option<OffsetDateTime>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum NexusTaskRequest {
    StartOperation {
        /// The name that the endpoint has when the call is made, for the worker's
        /// `Request.endpoint`. The operation keeps the name that it was scheduled with.
        endpoint: String,
        service: String,
        operation: String,
        request_id: String,
        payload: Option<Payload>,
        scheduled_time: Option<OffsetDateTime>,
        /// Callback URL the handler attaches to its backing workflow so the eventual
        /// async outcome is delivered back here. `Some(SYSTEM_CALLBACK_URL)` for a
        /// Worker-target dispatch; `None` when no completion callback is attached
        /// (e.g. the External arm, deferred to `nexus-multi-cluster`). The edge
        /// poll-response translation emits this as `StartOperationRequest.callback`.
        callback_url: Option<String>,
        /// Encoded [`NexusCompletionToken`] sent in the `Temporal-Callback-Token`
        /// header alongside `callback_url`, so the completion can be routed back to
        /// this originator's pending operation. `Some` iff `callback_url` is.
        callback_token: Option<String>,
    },
    CancelOperation {
        /// As for a start. It can have another name by now.
        endpoint: String,
        service: String,
        operation: String,
        operation_id: String,
        /// Handler-issued async operation token, sent as the wire `operation_token` so a
        /// WorkflowRunOperation handler can unmarshal it. The kernel sends a cancel only
        /// after the async start, so the token is always present.
        operation_token: String,
    },
    /// Caller-facing HTTP request admitted and normalized by the compatibility
    /// edge. Every field is transport-neutral; public protobuf construction
    /// remains in `tokeira-edge`.
    Http(NexusHttpTaskRequest),
    /// A task that another node gave to this one, the home of its queue. It is the
    /// request that the worker gets, kept as it came.
    Relayed {
        /// The worker's request.
        request: Box<tokeira_proto::public::temporal::api::nexus::v1::Request>,
        /// When the time to answer ends by this node's clock.
        deadline: OffsetDateTime,
    },
}

/// Neutral caller-facing Nexus request envelope carried by the disposable
/// runtime delivery broker.
#[derive(Clone, Debug, PartialEq)]
pub struct NexusHttpTaskRequest {
    /// Eligible caller headers, normalized to lower-case keys.
    pub header: BTreeMap<String, String>,
    /// Time at which the edge admitted the request.
    pub scheduled_time: OffsetDateTime,
    /// Whether the caller accepts Temporal failure envelopes.
    pub temporal_failure_responses: bool,
    /// Resolved endpoint name, empty for namespace/task-queue dispatch.
    pub endpoint: String,
    /// Deadline used to compute the remaining worker request timeout at poll.
    pub dispatch_deadline: OffsetDateTime,
    /// Start or cancellation request data.
    pub variant: NexusHttpTaskRequestVariant,
}

/// Variant-specific fields for a neutral caller-facing Nexus request.
#[derive(Clone, Debug, PartialEq)]
pub enum NexusHttpTaskRequestVariant {
    /// Start a Nexus operation.
    StartOperation {
        /// Nexus service name.
        service: String,
        /// Nexus operation name.
        operation: String,
        /// Caller idempotency key.
        request_id: String,
        /// Callback URL for asynchronous completion.
        callback: String,
        /// Converted Temporal payload, populated only after authorization.
        payload: Option<Payload>,
        /// Callback headers with the `Nexus-Callback-` prefix removed.
        callback_header: BTreeMap<String, String>,
        /// Caller links.
        links: Vec<NexusTaskLink>,
    },
    /// Cancel a previously-started Nexus operation.
    CancelOperation {
        /// Nexus service name.
        service: String,
        /// Nexus operation name.
        operation: String,
        /// Compatibility copy of the operation token.
        operation_id: String,
        /// Handler-authored operation token.
        operation_token: String,
    },
}

/// Neutral Nexus link represented as the protocol URL and type strings.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NexusTaskLink {
    /// Link target URL.
    pub url: String,
    /// Nexus link type.
    pub link_type: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct NexusTask {
    pub token: NexusTaskToken,
    pub request: NexusTaskRequest,
    /// Workflow caller headers with deadlines measured at worker handout.
    /// Inbound HTTP requests carry their own headers in the request envelope.
    pub header: BTreeMap<String, String>,
    /// Exact final server-authored delivery origin.
    pub origin: WorkerTaskOrigin,
}

// A worker endpoint goes through the frontend in Temporal. Start consumes
// content and callback headers separately. Both paths remove internal
// headers before matching (common/nexus/nexusrpc/server.go:206-211,247-250,
// service/frontend/nexus_handler.go:254-265,418-429,642-658 and
// common/dynamicconfig/constants.go:1061-1071 @ v1.32.0).
fn worker_headers(
    header: &mut BTreeMap<String, String>,
    request: &NexusTaskRequest,
    elapsed: std::time::Duration,
    remaining: std::time::Duration,
) {
    let start = matches!(request, NexusTaskRequest::StartOperation { .. });
    header.retain(|name, _| {
        let internal = matches!(
            name.as_str(),
            "accept-encoding"
                | "x-forwarded-for"
                | "xdc-redirection"
                | "xdc-redirection-api"
                | "temporal-nexus-failure-support"
        );
        let reserved =
            start && (name.starts_with("content-") || name.starts_with("nexus-callback-"));
        !(internal || reserved)
    });
    // Cancel sends an empty POST and keeps content headers, including
    // the length supplied by the transport (common/nexus/nexusrpc/handle.go:25-34,
    // server.go:247-250 @ v1.32.0 and net/http/transfer.go:254-269,716-729 in Go 1.26.8).
    if !start {
        header.insert("content-length".into(), "0".into());
    }
    timeout_headers(header, elapsed, remaining);
}

// Matching rewrites a parseable operation timeout in whole milliseconds
// and duplicates the remaining request timeout for older Java workers. It does
// so for every Nexus task, whoever sent it
// (service/matching/task_queue_partition_manager.go:1099-1113,
// service/matching/matching_engine.go:2781-2790 @ v1.32.0).
fn timeout_headers(
    header: &mut BTreeMap<String, String>,
    elapsed: std::time::Duration,
    remaining: std::time::Duration,
) {
    if let Some(value) = header.get_mut(crate::nexus_http::HEADER_OPERATION_TIMEOUT)
        && let Some(limit) = operation_header_duration(value)
    {
        *value = format!("{}ms", (limit - elapsed).whole_milliseconds());
    }
    let timeout = go_duration(remaining);
    header.insert("request-timeout".into(), timeout.clone());
    header.insert("Request-Timeout".into(), timeout);
}

// `Duration.String` of Go. Below one minute Rust's debug units and precision match it
// except at zero. From there on Go writes hours and minutes before the seconds
// (time/time.go:947-1006 in Go 1.26.8).
fn go_duration(value: std::time::Duration) -> String {
    let minutes = value.as_secs() / 60;
    if value.is_zero() {
        return "0s".into();
    }
    if minutes == 0 {
        return format!("{value:?}");
    }
    let rest = value - std::time::Duration::from_secs(minutes * 60);
    // The seconds keep their unit here, where a short duration alone would be "500ms".
    let fraction = format!("{:09}", rest.subsec_nanos());
    let fraction = fraction.trim_end_matches('0');
    let point = if fraction.is_empty() { "" } else { "." };
    let seconds = format!("{}{point}{fraction}s", rest.as_secs());
    match minutes / 60 {
        0 => format!("{minutes}m{seconds}"),
        hours => format!("{hours}h{}m{seconds}", minutes % 60),
    }
}

// Matching uses time.ParseDuration, including compound and fractional
// units. Preserve unparseable caller values instead of rejecting the task
// (service/matching/task_queue_partition_manager.go:1101-1109 @ v1.32.0,
// time/format.go:1631-1728 in Go 1.26.8).
fn operation_header_duration(value: &str) -> Option<Duration> {
    let negative = value.starts_with('-');
    let mut rest = value.strip_prefix(['-', '+']).unwrap_or(value);
    if rest == "0" {
        return Some(Duration::ZERO);
    }
    if rest.is_empty() {
        return None;
    }
    let mut total = 0i128;
    while !rest.is_empty() {
        let digits = |s: &str| s.bytes().take_while(u8::is_ascii_digit).count();
        let (whole, suffix) = rest.split_at(digits(rest));
        let (fraction, suffix) = match suffix.strip_prefix('.') {
            Some(s) => s.split_at(digits(s)),
            None => ("", suffix),
        };
        if whole.is_empty() && fraction.is_empty() {
            return None;
        }
        rest = suffix;
        let (unit, nanos) = [
            ("ns", 1),
            ("us", 1_000),
            ("µs", 1_000),
            ("μs", 1_000),
            ("ms", 1_000_000),
            ("s", 1_000_000_000),
            ("m", 60_000_000_000),
            ("h", 3_600_000_000_000i128),
        ]
        .into_iter()
        .find(|(unit, _)| rest.starts_with(unit))?;
        rest = &rest[unit.len()..];
        if !whole.is_empty() {
            total = total.checked_add(whole.parse::<i128>().ok()?.checked_mul(nanos)?)?;
        }
        if !fraction.is_empty() {
            // Go accumulates decimal digits up to 2^63 and ignores the
            // remaining digits. Only the final scaling uses floating point,
            // with division before multiplication (time/format.go:1578-1601,
            // 1704-1714 in Go 1.26.8). Parsing 0.fraction first can lose a ns.
            let mut digits = 0i128;
            let mut scale = 1.0;
            for digit in fraction.bytes() {
                let next = digits * 10 + i128::from(digit - b'0');
                if next > 1i128 << 63 {
                    break;
                }
                digits = next;
                scale *= 10.0;
            }
            total = total.checked_add((digits as f64 * (nanos as f64 / scale)) as i128)?;
        }
    }
    let signed = if negative { -total } else { total };
    Some(Duration::nanoseconds(i64::try_from(signed).ok()?))
}

/// Exact disposable delivery identity for one Nexus task-queue partition.
///
/// Deployment coordinates are absent together for unversioned work. They are
/// deliberately excluded from [`NexusTaskToken`], whose public bytes remain the
/// v1.32.0 namespace/queue/task-ID contract.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct NexusQueueKey {
    /// Namespace containing the task queue.
    pub namespace_id: NamespaceId,
    /// Logical task-queue family.
    pub task_queue: TaskQueueName,
    /// Worker Deployment name for exact-version delivery.
    pub deployment: Option<DeploymentId>,
    /// Build ID for exact-version delivery.
    pub build_id: Option<BuildId>,
}

impl NexusQueueKey {
    /// Construct an unversioned Nexus queue identity.
    #[must_use]
    pub const fn unversioned(namespace_id: NamespaceId, task_queue: TaskQueueName) -> Self {
        Self {
            namespace_id,
            task_queue,
            deployment: None,
            build_id: None,
        }
    }

    /// Construct an exact-version or unversioned identity from workflow state.
    #[must_use]
    pub fn from_version(
        namespace_id: NamespaceId,
        task_queue: TaskQueueName,
        version: Option<&WorkerDeploymentVersionRef>,
    ) -> Self {
        Self {
            namespace_id,
            task_queue,
            deployment: version.map(|version| DeploymentId(version.deployment_name.clone())),
            build_id: version.map(|version| BuildId(version.build_id.clone())),
        }
    }

    /// What puts any two different queues in the same order on every run.
    fn in_order(&self) -> (NamespaceId, &TaskQueueName, Option<&str>, Option<&str>) {
        (
            self.namespace_id,
            &self.task_queue,
            self.deployment.as_ref().map(|name| name.0.as_str()),
            self.build_id.as_ref().map(|id| id.0.as_str()),
        )
    }

    /// Convert the final broker key into Worker authorization evidence.
    #[must_use]
    pub fn worker_task_origin(&self) -> WorkerTaskOrigin {
        WorkerTaskOrigin {
            namespace_id: self.namespace_id,
            normal_task_queue: self.task_queue.clone(),
            task_class: WorkerTaskClass::Nexus,
            deployment: self
                .deployment
                .clone()
                .unwrap_or_else(|| DeploymentId(String::new())),
            build_id: self
                .build_id
                .clone()
                .unwrap_or_else(|| BuildId(String::new())),
        }
    }
}

#[derive(Clone)]
pub struct NexusTaskBroker {
    pub(crate) breakers: crate::circuit_breaker::Breakers,
    #[cfg(any(test, feature = "test-support"))]
    hint_gate: Option<Arc<dyn HintGate>>,
    identities: Arc<dyn tokeira_types::IdentitySource>,
    shutdown: Option<crate::RuntimeShutdownHandle>,
    registry: Arc<RwLock<Option<crate::DeploymentRegistry>>>,
    // Set once, before the node serves, when its queues can have homes elsewhere.
    fleet: Arc<OnceLock<Fleet>>,
    relayed: Arc<dispatch::RelayedLimits>,
    relayed_queries: Arc<dispatch::RelayedLimits>,
    pub(crate) places: WorkerCallPlaces,
    inner: Arc<AsyncMutex<NexusBrokerState>>,
    config_store: Arc<RwLock<Arc<dyn TaskQueueConfigStore>>>,
    observation_sink: Arc<RwLock<Arc<dyn crate::DemandObservationSink>>>,
    queue_metrics: Arc<RwLock<crate::WorkerComputeQueueMetrics>>,
    waiters: Arc<Mutex<HashMap<NexusQueueKey, usize>>>,
    worker_compute_waiters: Arc<
        Mutex<
            HashMap<
                (uuid::Uuid, u64),
                oneshot::Sender<crate::worker_compute::WorkerComputeProviderCompletion>,
            >,
        >,
    >,
}

impl std::fmt::Debug for NexusTaskBroker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NexusTaskBroker").finish_non_exhaustive()
    }
}

impl Default for NexusTaskBroker {
    fn default() -> Self {
        Self {
            breakers: Default::default(),
            #[cfg(any(test, feature = "test-support"))]
            hint_gate: None,
            identities: Arc::new(tokeira_types::RandomIdentities),
            shutdown: None,
            registry: Arc::default(),
            fleet: Arc::default(),
            relayed: Arc::default(),
            relayed_queries: Arc::default(),
            places: WorkerCallPlaces::default(),
            inner: Arc::new(AsyncMutex::new(NexusBrokerState::default())),
            config_store: Arc::new(RwLock::new(Arc::new(
                InMemoryTaskQueueConfigStore::default(),
            ))),
            observation_sink: Arc::new(RwLock::new(Arc::new(crate::DisabledWorkerComputeSink))),
            queue_metrics: Arc::new(RwLock::new(crate::WorkerComputeQueueMetrics::default())),
            waiters: Arc::new(Mutex::new(HashMap::new())),
            worker_compute_waiters: Arc::new(Mutex::new(HashMap::new())),
        }
    }
}

type QueuedOffers = HashMap<i64, HashMap<String, NexusQueueKey>>;

/// Only registry-selected work can move. Explicit version handouts keep
/// their requested destination even if they share the same physical queue.
#[derive(Debug)]
pub(crate) struct NexusDispatch {
    pub(crate) key: NexusQueueKey,
    snapshot: Option<Arc<RoutingSnapshot>>,
    /// The task goes to its queue's home, on whichever node, which picks the version.
    carried: bool,
}

impl NexusDispatch {
    pub(crate) fn fixed(key: NexusQueueKey) -> Self {
        Self {
            key,
            snapshot: None,
            carried: false,
        }
    }

    fn carried(namespace_id: NamespaceId, task_queue: TaskQueueName) -> Self {
        Self {
            carried: true,
            ..Self::fixed(NexusQueueKey::unversioned(namespace_id, task_queue))
        }
    }
}

#[derive(Debug)]
struct WaitingNexusTask {
    task: NexusTask,
    snapshot: Option<Arc<RoutingSnapshot>>,
    /// For the timeouts in the worker's headers. A fixture may have none.
    window: Option<dispatch::Window>,
    /// What this node keeps about a task that another node gave to it.
    relayed: Option<dispatch::Relayed>,
}

impl WaitingNexusTask {
    fn new(task: NexusTask, snapshot: Option<Arc<RoutingSnapshot>>) -> Self {
        Self {
            task,
            snapshot,
            window: None,
            relayed: None,
        }
    }

    fn within(self, window: Option<dispatch::Window>) -> Self {
        Self { window, ..self }
    }
}

#[derive(Debug, Default)]
struct NexusQueueWake {
    notify: Arc<Notify>,
    last_poll: Option<tokio::time::Instant>,
}

#[derive(Debug)]
struct NexusBrokerState {
    ready: HashMap<NexusQueueKey, VecDeque<WaitingNexusTask>>,
    // One refresh loop per namespace with waiting registry-selected work.
    watching: HashMap<NamespaceId, Arc<RoutingSnapshot>>,
    /// Private result routes keyed by the UUID carried in the protobuf token.
    /// A response atomically removes its entry so duplicate and late responses
    /// cannot resolve a different delivery.
    outstanding: HashMap<String, NexusTaskCorrelation>,
    /// When the time of a call of [`NexusTaskBroker::publish_call`] is over, by its task
    /// ID. Removed with its route. The queued task has the time too, but a call that a
    /// worker holds is no longer queued.
    call_ends: HashMap<String, tokio::time::Instant>,
    /// The carriers of the routes whose tasks can go to other nodes.
    carried: HashMap<String, dispatch::Carried>,
    // Both indexes change under the same mutex as the route. Only queued
    // offers belong to a close hook, and those at another node count as queued. The
    // driver also needs polled routes.
    queued: HashMap<RunKey, QueuedOffers>,
    deliveries: BTreeMap<tokeira_kernel::OperationIncarnation, String>,
    /// Per-queue wake handles (see `tokeira-runtime::broker`'s per-queue wake
    /// pattern): a publish wakes only pollers on that namespace+task-queue.
    wakes: HashMap<NexusQueueKey, NexusQueueWake>,
    /// Worker identities whose current and next long polls must return empty
    /// after an enabled `ShutdownWorker` cancellation.
    denied_workers: DeniedWorkers,
    /// The node is stopping: every poll is denied, one without a worker's name
    /// too, and there is no way back.
    polls_stopped: bool,
    rate_origin: tokio::time::Instant,
    rate_limits: DispatchRateLimits,
    /// Each queue's poller-scaling limiter and add/dispatch rates.
    scaling: crate::poller_scaling::ScalingBook<NexusQueueKey>,
}

// Nexus offers carry no priority, including those for a named deployment
// (service/matching/physical_task_queue_manager.go:617-624,974-976 @ v1.32.0).
fn count_nexus_added(inner: &mut NexusBrokerState, key: &NexusQueueKey) {
    let now = tokio::time::Instant::now();
    inner
        .scaling
        .queue(key, now)
        .added(crate::task_ordering::DEFAULT_PRIORITY_KEY, now);
}

impl NexusBrokerState {
    fn mark_poll(&mut self, key: &NexusQueueKey) {
        self.wakes.entry(key.clone()).or_default().last_poll = Some(tokio::time::Instant::now());
    }

    fn has_recent_poll(&self, key: &NexusQueueKey) -> bool {
        // A named poll suppresses the no-poller hook for five seconds
        // after it ends, even if no worker is currently waiting.
        // common/dynamicconfig/constants.go:1461-1465, service/matching/physical_task_queue_manager.go:646-654,
        // service/matching/poller_history.go:49-60 @ v1.32.0
        self.wakes
            .get(key)
            .and_then(|queue| queue.last_poll)
            .is_some_and(|last| last.elapsed() < tokio::time::Duration::from_secs(5))
    }
}

impl Default for NexusBrokerState {
    fn default() -> Self {
        Self {
            ready: HashMap::new(),
            watching: HashMap::new(),
            outstanding: HashMap::new(),
            call_ends: HashMap::new(),
            carried: HashMap::new(),
            queued: HashMap::new(),
            deliveries: BTreeMap::new(),
            wakes: HashMap::new(),
            denied_workers: DeniedWorkers::default(),
            polls_stopped: false,
            rate_origin: tokio::time::Instant::now(),
            rate_limits: DispatchRateLimits::default(),
            scaling: crate::poller_scaling::ScalingBook::default(),
        }
    }
}

impl NexusBrokerState {
    // Index the actual destination, including a redirect that beat enqueue
    // to the lock. Otherwise a run close can leave a pollable orphan behind.
    fn queue_offer(&mut self, key: &NexusQueueKey, waiting: WaitingNexusTask) {
        self.index_offer(key, &waiting.task.token.task_id);
        count_nexus_added(self, key);
        self.ready
            .entry(key.clone())
            .or_default()
            .push_back(waiting);
    }

    fn index_offer(&mut self, key: &NexusQueueKey, id: &String) {
        if let Some(NexusTaskCorrelation::Workflow {
            run_key,
            scheduled_event_id,
            ..
        }) = self.outstanding.get(id)
        {
            self.queued
                .entry(*run_key)
                .or_default()
                .entry(*scheduled_event_id)
                .or_default()
                .insert(id.clone(), key.clone());
        }
    }

    fn delivery(
        &self,
        incarnation: &tokeira_kernel::OperationIncarnation,
    ) -> Option<(&String, &NexusDeliveryAuthority)> {
        let id = self.deliveries.get(incarnation)?;
        match self.outstanding.get(id)? {
            NexusTaskCorrelation::Workflow {
                authority: Some(authority),
                ..
            } => Some((id, authority)),
            _ => None,
        }
    }

    fn unqueue(&mut self, id: &str) -> Option<NexusQueueKey> {
        let NexusTaskCorrelation::Workflow {
            run_key,
            scheduled_event_id,
            ..
        } = self.outstanding.get(id)?
        else {
            return None;
        };
        let events = self.queued.get_mut(run_key)?;
        let offers = events.get_mut(scheduled_event_id)?;
        let key = offers.remove(id)?;
        if offers.is_empty() {
            events.remove(scheduled_event_id);
        }
        if events.is_empty() {
            self.queued.remove(run_key);
        }
        Some(key)
    }

    fn call_is_over(&self, id: &str) -> bool {
        let ends = self.call_ends.get(id);
        ends.is_some_and(|ends| tokio::time::Instant::now() >= *ends)
    }

    fn take_route(&mut self, id: &str) -> Option<NexusTaskCorrelation> {
        let route = self.outstanding.remove(id)?;
        self.call_ends.remove(id);
        self.carried.remove(id);
        if let NexusTaskCorrelation::Workflow {
            authority: Some(authority),
            ..
        } = &route
        {
            self.deliveries.remove(&authority.row.incarnation);
        }
        Some(route)
    }
}

enum NexusTakeOutcome {
    Ready(NexusTask),
    WaitUntil(tokio::time::Instant),
    Blocked,
    Empty,
}

#[cfg(any(test, feature = "test-support"))]
fn nexus_hint_queue(key: &NexusQueueKey) -> ResourceKey {
    ResourceKey::Named {
        domain: "nexus-queue".into(),
        key: format!("{key:?}"),
    }
}

fn nexus_metric_key(key: &NexusQueueKey) -> Option<tokeira_types::WorkerComputeQueueKey> {
    let (Some(deployment_name), Some(build_id)) = (&key.deployment, &key.build_id) else {
        return None;
    };
    Some(
        crate::DemandObservation {
            namespace_id: key.namespace_id,
            task_queue: key.task_queue.clone(),
            task_type: WorkerComputeTaskType::Nexus,
            deployment_name: deployment_name.clone(),
            build_id: build_id.clone(),
            match_kind: crate::DemandMatchKind::NoSync,
        }
        .queue_key(),
    )
}

fn nexus_config_key(key: &NexusQueueKey) -> TaskQueueConfigKey {
    TaskQueueConfigKey {
        namespace_id: key.namespace_id,
        task_queue: key.task_queue.clone(),
        kind: TaskQueueConfigKind::Nexus,
    }
}

struct NexusWaiterGuard {
    waiters: Arc<Mutex<HashMap<NexusQueueKey, usize>>>,
    key: NexusQueueKey,
}

impl NexusWaiterGuard {
    fn register(waiters: Arc<Mutex<HashMap<NexusQueueKey, usize>>>, key: NexusQueueKey) -> Self {
        *waiters
            .lock()
            .expect("Nexus waiter-count lock poisoned")
            .entry(key.clone())
            .or_default() += 1;
        Self { waiters, key }
    }
}

impl Drop for NexusWaiterGuard {
    fn drop(&mut self) {
        let mut waiters = self
            .waiters
            .lock()
            .expect("Nexus waiter-count lock poisoned");
        let Some(count) = waiters.get_mut(&self.key) else {
            return;
        };
        *count -= 1;
        if *count == 0 {
            waiters.remove(&self.key);
        }
    }
}

impl NexusTaskBroker {
    /// Attach before cloning so Nexus delivery shares the manual stack's gate.
    #[cfg(feature = "test-support")]
    pub(crate) fn with_hint_gate(mut self, gate: Option<Arc<dyn HintGate>>) -> Self {
        self.hint_gate = gate;
        self
    }

    /// Keep task-token identities and cancellation cleanup in the stack boundary.
    pub(crate) fn with_stack(
        mut self,
        identities: Arc<dyn tokeira_types::IdentitySource>,
        shutdown: crate::RuntimeShutdownHandle,
        registry: Arc<RwLock<Option<crate::DeploymentRegistry>>>,
    ) -> Self {
        self.registry = registry;
        self.identities = identities;
        self.shutdown = Some(shutdown);
        self
    }

    /// Nexus dispatch uses the endpoint's queue with no workflow directive,
    /// even for a pinned caller. Resolve before publishing the response route
    /// so a failed read cannot leave an outstanding task.
    /// service/matching/task_queue_partition_manager.go:1118-1128,2144-2166 @ v1.32.0
    ///
    /// In a fleet the queue's home resolves it, since only that node knows which
    /// version's workers wait.
    pub(crate) async fn dispatch_queue(
        &self,
        namespace_id: NamespaceId,
        task_queue: TaskQueueName,
    ) -> Result<NexusDispatch> {
        if self.fleet.get().is_some() {
            return Ok(NexusDispatch::carried(namespace_id, task_queue));
        }
        self.own_queue(namespace_id, task_queue).await
    }

    /// [`Self::dispatch_queue`] for a task that this node's own workers get.
    async fn own_queue(
        &self,
        namespace_id: NamespaceId,
        task_queue: TaskQueueName,
    ) -> Result<NexusDispatch> {
        let registry = self
            .registry
            .read()
            .expect("deployment registry lock poisoned")
            .clone();
        let Some(registry) = registry else {
            return Ok(NexusDispatch::fixed(NexusQueueKey::unversioned(
                namespace_id,
                task_queue,
            )));
        };
        let snapshot = registry.routing_snapshot(namespace_id).await?;
        Ok(self.dispatch_from_snapshot(namespace_id, task_queue, snapshot))
    }

    fn dispatch_from_snapshot(
        &self,
        namespace_id: NamespaceId,
        task_queue: TaskQueueName,
        snapshot: Arc<RoutingSnapshot>,
    ) -> NexusDispatch {
        let config = snapshot.nexus_routing(&task_queue.0);
        NexusDispatch {
            key: self.select_queue(namespace_id, task_queue, config),
            snapshot: Some(snapshot),
            carried: false,
        }
    }

    fn select_queue(
        &self,
        namespace_id: NamespaceId,
        task_queue: TaskQueueName,
        routing: StoredRoutingConfig,
    ) -> NexusQueueKey {
        // For an empty workflow ID the threshold is a random fraction in
        // [0, 1), compared directly to the percentage. The low 53 bits of
        // a random UUID avoid its fixed version and variant bits and fit f64.
        // common/worker_versioning/worker_versioning.go:857-869,949-956 @ v1.32.0
        let percentage = routing.ramping_version_percentage;
        let ramp = percentage >= 1.0
            || (percentage > 0.0 && {
                let bits = self.identities.next_uuid().as_u128() & ((1 << 53) - 1);
                (bits as f64) / ((1u64 << 53) as f64) <= f64::from(percentage)
            });
        let target = if ramp {
            routing.ramping_version
        } else {
            routing.current_version
        };
        NexusQueueKey {
            namespace_id,
            task_queue,
            deployment: target
                .as_ref()
                .map(|v| DeploymentId(v.deployment_name.0.clone())),
            build_id: target.map(|v| BuildId(v.build_id.0)),
        }
    }

    fn has_waiter(&self, key: &NexusQueueKey) -> bool {
        self.waiting_polls(key) > 0
    }

    fn waiting_polls(&self, key: &NexusQueueKey) -> usize {
        self.waiters
            .lock()
            .expect("Nexus waiter-count lock poisoned")
            .get(key)
            .copied()
            .unwrap_or(0)
    }

    // Each physical placement counts once. A recent poll can suppress
    // demand without suppressing that add, and a new selection of the
    // same queue can repeat the hook without adding a second offer.
    // service/matching/task_queue_partition_manager.go:1133-1141,1152-1163 @ v1.32.0
    fn record_publication(&self, key: &NexusQueueKey, recent_poll: bool) {
        if let Some(metric_key) = nexus_metric_key(key) {
            self.queue_metrics
                .read()
                .expect("Nexus queue-metrics lock poisoned")
                .record_add(metric_key);
        }
        if self.has_waiter(key) {
            self.observe_demand(key, crate::DemandMatchKind::Sync);
        } else if !recent_poll {
            self.observe_demand(key, crate::DemandMatchKind::NoSync);
        }
    }

    fn observe_demand(&self, key: &NexusQueueKey, match_kind: crate::DemandMatchKind) {
        if let (Some(deployment_name), Some(build_id)) =
            (key.deployment.clone(), key.build_id.clone())
        {
            let observation = crate::DemandObservation {
                namespace_id: key.namespace_id,
                task_queue: key.task_queue.clone(),
                task_type: WorkerComputeTaskType::Nexus,
                deployment_name,
                build_id,
                match_kind,
            };
            let sink = self
                .observation_sink
                .read()
                .expect("Nexus observation-sink lock poisoned")
                .clone();
            let _ = sink.try_observe(observation);
        }
    }

    fn enqueue(
        &self,
        inner: &mut NexusBrokerState,
        mut key: NexusQueueKey,
        mut waiting: WaitingNexusTask,
    ) -> (NexusQueueKey, Arc<Notify>, bool) {
        if let Some(selected) = &waiting.snapshot {
            let ns = key.namespace_id;
            if let Some(current) = inner.watching.get(&ns) {
                // A refreshed subscription can win the broker lock between
                // selection and publication. Do not strand a late enqueue
                // on a snapshot for which the watcher has already fired.
                self.redirect(&mut key, &mut waiting, &mut inner.outstanding, current);
            } else {
                inner.watching.insert(ns, selected.clone());
                let shutdown = self
                    .shutdown
                    .as_ref()
                    .expect("registry belongs to a runtime stack");
                let cancel = shutdown.cancellation_token();
                let broker = self.clone();
                let _watcher = shutdown.spawn(async move {
                    tokio::select! {
                        _ = cancel.cancelled() => {}
                        _ = broker.watch_routing(ns) => {}
                    }
                });
            }
        }
        inner.queue_offer(&key, waiting);
        let wake = inner.wakes.entry(key.clone()).or_default().notify.clone();
        // A concurrent refresh can change the destination before enqueue.
        // Check the final queue under the same lock as publication.
        let recent_poll = inner.has_recent_poll(&key);
        (key, wake, recent_poll)
    }

    async fn watch_routing(&self, ns: NamespaceId) {
        let mut retry_at = None;
        loop {
            let Some(snapshot) = self.inner.lock().await.watching.get(&ns).cloned() else {
                return;
            };
            snapshot.changed().await;
            // A failed refresh leaves an expired or invalidated snapshot.
            // Pace this watcher from completion even if a local write
            // immediately invalidates each new answer.
            if let Some(deadline) = retry_at {
                tokio::time::sleep_until(deadline).await;
            }
            let registry = self
                .registry
                .read()
                .expect("deployment registry lock poisoned")
                .clone()
                .expect("registry attached before dispatch");
            {
                let mut inner = self.inner.lock().await;
                // Expiry must be able to stop the watcher even if storage
                // never recovers. Leave explicitly targeted tasks alone.
                let now = registry.now();
                let NexusBrokerState {
                    ready, outstanding, ..
                } = &mut *inner;
                let mut watching = false;
                let mut expired = Vec::new();
                ready.retain(|key, tasks| {
                    if key.namespace_id != ns {
                        return true;
                    }
                    tasks.retain(|waiting| {
                        if waiting.snapshot.is_none() {
                            return true;
                        }
                        if Self::live(&waiting.task, outstanding, now) {
                            watching = true;
                            return true;
                        }
                        expired.push((key.clone(), waiting.task.token.task_id.clone()));
                        false
                    });
                    !tasks.is_empty()
                });
                // Finish cleanup under the same lock, keeping the workflow
                // delivery for settlement even when there is no next read.
                for (key, id) in expired {
                    self.expire_waiting(&mut inner, &key, &id);
                }
                if !watching {
                    inner.watching.remove(&ns);
                    return;
                }
            }
            // A refresh must never hold the broker lock over storage I/O.
            // A cancelled lease or completed handout disappears from ready
            // during the await and cannot be resurrected by this pass.
            let refreshed = registry.routing_after_local_writes(ns).await;
            retry_at = Some(tokio::time::Instant::now() + ROUTING_CACHE_TTL);
            let Ok(next) = refreshed else {
                continue;
            };
            // An overlapping write can let a foreground caller finish on
            // its old read, but never redirect the backlog on that read.
            if next.invalidated() || !next.newer_than(&snapshot) {
                continue;
            }
            let mut inner = self.inner.lock().await;
            inner.watching.insert(ns, next.clone());
            // Stable iteration keeps ramp draws and FIFO insertion independent
            // of the hash seed when several old builds move to the same queue.
            let mut keys: Vec<_> = inner
                .ready
                .keys()
                .filter(|k| k.namespace_id == ns)
                .cloned()
                .collect();
            keys.sort_by(|a, b| {
                a.task_queue
                    .cmp(&b.task_queue)
                    .then_with(|| {
                        a.deployment
                            .as_ref()
                            .map(|v| &v.0)
                            .cmp(&b.deployment.as_ref().map(|v| &v.0))
                    })
                    .then_with(|| {
                        a.build_id
                            .as_ref()
                            .map(|v| &v.0)
                            .cmp(&b.build_id.as_ref().map(|v| &v.0))
                    })
            });
            let mut moved = Vec::new();
            let mut repeated = Vec::new();
            for key in keys {
                let Some(mut tasks) = inner.ready.remove(&key) else {
                    continue;
                };
                while let Some(mut waiting) = tasks.pop_front() {
                    let mut destination = key.clone();
                    if waiting.snapshot.is_some()
                        && !Self::live(&waiting.task, &inner.outstanding, registry.now())
                    {
                        self.expire_waiting(&mut inner, &key, &waiting.task.token.task_id);
                        continue;
                    }
                    let reprocessed = self.redirect(
                        &mut destination,
                        &mut waiting,
                        &mut inner.outstanding,
                        &next,
                    );
                    if destination == key {
                        // There is no new handout to count as a sync match.
                        // Repeat only the no-poller hook on this queue.
                        if reprocessed && !inner.has_recent_poll(&key) {
                            repeated.push(key.clone());
                        }
                        inner
                            .ready
                            .entry(key.clone())
                            .or_default()
                            .push_back(waiting);
                    } else {
                        self.record_removal(&key);
                        moved.push((destination, waiting));
                    }
                }
            }
            let mut destinations = Vec::with_capacity(moved.len());
            for (key, task) in moved {
                inner.queue_offer(&key, task);
                let wake = inner.wakes.get(&key).map(|queue| queue.notify.clone());
                let recent_poll = inner.has_recent_poll(&key);
                destinations.push((key, wake, recent_poll));
            }
            drop(inner);
            for key in repeated {
                if !self.has_waiter(&key) {
                    self.observe_demand(&key, crate::DemandMatchKind::NoSync);
                }
            }
            for (key, wake, recent_poll) in destinations {
                self.record_publication(&key, recent_poll);
                if let Some(wake) = wake {
                    wake.notify_waiters();
                }
            }
        }
    }

    // Poll and refresh both retire the offer. A workflow still needs its
    // original route and deadline for the publisher's fenced timeout write.
    fn expire_waiting(&self, inner: &mut NexusBrokerState, key: &NexusQueueKey, id: &str) {
        if inner.unqueue(id).is_none() {
            inner.take_route(id);
        }
        self.record_removal(key);
    }

    fn live(
        task: &NexusTask,
        outstanding: &HashMap<String, NexusTaskCorrelation>,
        now: OffsetDateTime,
    ) -> bool {
        match outstanding.get(&task.token.task_id) {
            Some(NexusTaskCorrelation::Workflow {
                authority: Some(owner),
                ..
            }) => owner.waiting_at(now),
            Some(_) => {
                !matches!(&task.request, NexusTaskRequest::Http(http) if http.dispatch_deadline <= now)
            }
            None => false,
        }
    }

    // Matching reprocesses a blocked task on changed queue data. Compare
    // that queue's effective delivery, including its revision, so unrelated
    // writes and unchanged refreshes never redraw a random partial ramp.
    // service/matching/task_queue_partition_manager.go:1116-1128,1152-1156 @ v1.32.0
    fn redirect(
        &self,
        key: &mut NexusQueueKey,
        waiting: &mut WaitingNexusTask,
        outstanding: &mut HashMap<String, NexusTaskCorrelation>,
        next: &Arc<RoutingSnapshot>,
    ) -> bool {
        let Some(previous) = &waiting.snapshot else {
            return false;
        };
        // A foreground read may already have routed a new arrival with a
        // later listing while the watcher was waiting for the broker lock.
        if !next.newer_than(previous) {
            return false;
        }
        let config = next.nexus_routing(&key.task_queue.0);
        let changed = previous.nexus_routing(&key.task_queue.0) != config;
        waiting.snapshot = Some(next.clone());
        if !changed {
            return false;
        }
        *key = self.select_queue(key.namespace_id, key.task_queue.clone(), config);
        // The private authorization evidence and the handout move together
        // under the same lock. The token and single-use response route stay put.
        waiting.task.origin = key.worker_task_origin();
        if let Some(
            NexusTaskCorrelation::Workflow { origin, .. }
            | NexusTaskCorrelation::Http { origin, .. }
            | NexusTaskCorrelation::WorkerCompute { origin, .. },
        ) = outstanding.get_mut(&waiting.task.token.task_id)
        {
            origin.clone_from(&waiting.task.origin);
        }
        true
    }

    /// Read this host's breaker without creating it. Describe treats the
    /// single recovery probe as blocked until its result arrives.
    pub fn nexus_blocked(&self, namespace: NamespaceId, endpoint: &str, cancel: bool) -> bool {
        self.breakers
            .blocked(&crate::circuit_breaker::Destination::nexus(
                namespace, endpoint, cancel,
            ))
    }

    /// Whether this host has looked for the endpoint without finding it and holds
    /// the operations that wait for it. Which ones do is for
    /// [`NexusEndpointRegistry::known_to_wait`] to say.
    pub fn is_endpoint_missing(&self, endpoint: &str) -> bool {
        self.breakers
            .blocked(&crate::circuit_breaker::Destination::missing_endpoint(
                endpoint,
            ))
    }

    /// Share the live volatile task-queue configuration store.
    pub fn set_task_queue_config_store(&self, store: Arc<dyn TaskQueueConfigStore>) {
        *self
            .config_store
            .write()
            .expect("Nexus task queue config lock poisoned") = store;
    }

    /// Share the process-local worker-compute observation sink with broker clones.
    pub fn set_demand_observation_sink(&self, sink: Arc<dyn crate::DemandObservationSink>) {
        *self
            .observation_sink
            .write()
            .expect("Nexus observation-sink lock poisoned") = sink;
    }

    /// Share the process-local periodic queue-metrics recorder with broker clones.
    pub fn set_worker_compute_queue_metrics(&self, metrics: crate::WorkerComputeQueueMetrics) {
        *self
            .queue_metrics
            .write()
            .expect("Nexus queue-metrics lock poisoned") = metrics;
    }

    /// Publish an already-authored task without a completion route.
    ///
    /// Poll-only fixtures need no delivery deadline. Production workflow
    /// dispatch registers the route and its deadline together before the
    /// task becomes visible.
    pub async fn publish(
        &self,
        namespace_id: NamespaceId,
        task_queue: TaskQueueName,
        mut task: NexusTask,
    ) {
        let key = NexusQueueKey::unversioned(namespace_id, task_queue);
        task.origin = key.worker_task_origin();
        let mut inner = self.inner.lock().await;
        count_nexus_added(&mut inner, &key);
        inner
            .ready
            .entry(key.clone())
            .or_default()
            .push_back(WaitingNexusTask::new(task, None));
        let wake = inner.wakes.entry(key.clone()).or_default().notify.clone();
        drop(inner);
        wake.notify_waiters();
    }

    /// Publish a workflow fixture with a response route and no deadline.
    /// The fixture must consume the route itself. Only recoverable workflow
    /// dispatch supplies the authority needed for an expiry sweep.
    pub async fn publish_workflow(
        &self,
        namespace_id: NamespaceId,
        task_queue: TaskQueueName,
        run_key: RunKey,
        operation_id: String,
        scheduled_event_id: i64,
        attempt: NexusWorkflowAttempt,
        request: NexusTaskRequest,
    ) {
        self.publish_workflow_versioned(
            NexusQueueKey::unversioned(namespace_id, task_queue),
            run_key,
            operation_id,
            scheduled_event_id,
            attempt,
            request,
        )
        .await;
    }

    /// Publish a deadline-free workflow fixture to one exact Deployment Version.
    ///
    /// The version affects disposable handout identity only. Worker-visible token
    /// bytes and private response correlation remain identical to unversioned work.
    pub async fn publish_workflow_versioned(
        &self,
        key: NexusQueueKey,
        run_key: RunKey,
        operation_id: String,
        scheduled_event_id: i64,
        attempt: NexusWorkflowAttempt,
        request: NexusTaskRequest,
    ) {
        self.publish_workflow_with_authority(
            NexusDispatch::fixed(key),
            run_key,
            operation_id,
            scheduled_event_id,
            attempt,
            request,
            None,
            BTreeMap::new(),
        )
        .await;
    }

    /// Give this node's workers a call of a run whose operations the outbound driver
    /// doesn't keep, and return the task's ID.
    ///
    /// `request` must be the start or the cancellation of an operation that a workflow
    /// asks for. The answer to any other request doesn't go to a run, so it is refused
    /// here, before anything is queued.
    ///
    /// The workers get `budget` for their answer, less the second that matching keeps for
    /// its own ([`NexusDeliveryAuthority`]). The headers say what is left of that. At the
    /// instant that comes with the ID the time is over: no poll gets the task from then
    /// on, and an answer finds nothing ([`Self::consume`]). The broker keeps the task
    /// until the caller takes it back ([`Self::withdraw_call`]), unless the run or the
    /// operation is removed first ([`Self::remove_run`]). What taking it back returns says
    /// whether the caller records the failure.
    ///
    /// Where the task goes may have to be looked up, and the run can change meanwhile, or
    /// this node can lose it. So `may_go_out` is asked when there is nothing left to wait
    /// for. If it fails, or if the caller stops waiting for this, no worker gets the task.
    pub async fn publish_call(
        &self,
        namespace_id: NamespaceId,
        task_queue: TaskQueueName,
        run_key: RunKey,
        operation_id: String,
        scheduled_event_id: i64,
        attempt: NexusWorkflowAttempt,
        request: NexusTaskRequest,
        header: BTreeMap<String, String>,
        budget: std::time::Duration,
        may_go_out: impl FnOnce() -> Result<()>,
    ) -> Result<(String, tokio::time::Instant)> {
        let task_kind = match &request {
            NexusTaskRequest::StartOperation { .. } => NexusWorkflowTaskKind::StartOperation,
            NexusTaskRequest::CancelOperation { .. } => NexusWorkflowTaskKind::CancelOperation,
            NexusTaskRequest::Http(_) | NexusTaskRequest::Relayed { .. } => {
                bail!("the answer to a relayed Nexus request doesn't go to a run")
            }
        };
        let window = dispatch::Window::of_call(budget);
        let NexusDispatch { key, snapshot, .. } = self.own_queue(namespace_id, task_queue).await?;
        let mut inner = self.inner.lock().await;
        may_go_out()?;
        let task_id = self.identities.next_uuid().to_string();
        inner.call_ends.insert(task_id.clone(), window.ends);
        inner.outstanding.insert(
            task_id.clone(),
            NexusTaskCorrelation::Workflow {
                run_key,
                operation_id,
                scheduled_event_id,
                attempt,
                authority: None,
                task_kind,
                origin: key.worker_task_origin(),
            },
        );
        let task = NexusTask {
            header,
            token: NexusTaskToken {
                namespace_id: key.namespace_id.0.to_string(),
                task_queue: key.task_queue.0.clone(),
                task_id: task_id.clone(),
            },
            request,
            origin: key.worker_task_origin(),
        };
        let (key, wake, recent_poll) = self.enqueue(
            &mut inner,
            key,
            WaitingNexusTask::new(task, snapshot).within(Some(window)),
        );
        drop(inner);
        self.record_publication(&key, recent_poll);
        wake.notify_waiters();
        Ok((task_id, window.ends))
    }

    /// Take back a task of [`Self::publish_call`], whether or not a worker has it. An
    /// answer that comes later is refused like one to an unknown task.
    ///
    /// Returns whether the task was still there. If it wasn't, the caller must record
    /// nothing, whoever took it. Either an answer was first. It decides the attempt, and
    /// may still be on its way to the run. Or the run or the operation was removed while
    /// the task waited for a worker, and nobody waits for the attempt any more. All of
    /// them take the task under one lock, so exactly one gets it.
    #[must_use = "the attempt is the caller's to record only if the task was still there"]
    pub async fn withdraw_call(&self, task_id: &str) -> bool {
        let mut inner = self.inner.lock().await;
        let was_there = inner.outstanding.contains_key(task_id);
        self.remove_routes(&mut inner, &HashSet::from([task_id.to_owned()]));
        was_there
    }

    // A handout removes the queue entry, but the incarnation continues
    // to suppress duplicate dispatch until reply, expiry or ownership loss.
    #[cfg(test)]
    pub(crate) async fn workflow_delivery(
        &self,
        row: &tokeira_storage::OperationRow,
    ) -> Option<NexusDeliveryAuthority> {
        let inner = self.inner.lock().await;
        let (_, authority) = inner.delivery(&row.incarnation)?;
        authority
            .attempt
            .acquisition
            .valid()
            .then(|| authority.clone())
    }

    pub(crate) async fn retire_delivery(&self, delivery: &NexusDeliveryAuthority) {
        let mut inner = self.inner.lock().await;
        if let Some((id, current)) = inner.delivery(&delivery.row.incarnation)
            && current == delivery
        {
            let ids = HashSet::from([id.clone()]);
            self.remove_routes(&mut inner, &ids);
        }
    }

    // A commit can race publication or its notification can be lost. Only
    // the periodic sweep visits unrelated incarnations under the broker lock.
    async fn sweep_deliveries(&self) {
        let mut inner = self.inner.lock().await;
        let now = tokio::time::Instant::now();
        let ids: HashSet<String> = inner
            .deliveries
            .values()
            .filter(|id| {
                matches!(inner.outstanding.get(*id), Some(NexusTaskCorrelation::Workflow {
                authority: Some(delivery), ..
            }) if delivery.disposable(now))
            })
            .cloned()
            .collect();
        for id in &ids {
            if let Some(NexusTaskCorrelation::Workflow {
                authority: Some(delivery),
                ..
            }) = inner.outstanding.get(id)
                && inner.window_end(id).counts_against_endpoint()
            {
                // The broker can outlive a lost timeout notification. Only
                // a still-owned request expiry is a destination failure.
                delivery.report_destination(true, delivery.deadline());
            }
        }
        self.remove_routes(&mut inner, &ids);
    }

    /// Tasks that this node knows, and those of them that no worker has taken yet.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn route_counts(&self) -> (usize, usize) {
        let inner = self.inner.lock().await;
        (
            inner.outstanding.len(),
            inner.ready.values().map(VecDeque::len).sum(),
        )
    }

    // Only queued tasks contribute to removal. A polled task has already
    // been counted as dispatched, even when the worker never replies.
    fn remove_routes(&self, inner: &mut NexusBrokerState, ids: &HashSet<String>) {
        let mut queues = HashSet::new();
        for id in ids {
            if let Some(queue) = inner.unqueue(id) {
                queues.insert(queue);
            }
            inner.take_route(id);
        }
        for key in queues {
            self.drop_waiting(inner, &key, |id| ids.contains(id));
        }
    }

    fn drop_waiting(
        &self,
        inner: &mut NexusBrokerState,
        key: &NexusQueueKey,
        gone: impl Fn(&str) -> bool,
    ) {
        if let Some(ready) = inner.ready.get_mut(key) {
            ready.retain(|waiting| {
                if gone(&waiting.task.token.task_id) {
                    self.record_removal(key);
                    false
                } else {
                    true
                }
            });
            if ready.is_empty() {
                inner.ready.remove(key);
            }
        }
    }

    fn record_removal(&self, key: &NexusQueueKey) {
        if let Some(metric_key) = nexus_metric_key(key) {
            self.queue_metrics
                .read()
                .expect("Nexus queue-metrics lock poisoned")
                .record_removal(metric_key);
        }
    }

    pub(crate) async fn publish_recoverable_workflow(
        &self,
        key: NexusDispatch,
        run_key: RunKey,
        operation_id: String,
        scheduled_event_id: i64,
        attempt: NexusWorkflowAttempt,
        request: NexusTaskRequest,
        authority: NexusDeliveryAuthority,
        header: BTreeMap<String, String>,
    ) {
        self.publish_workflow_with_authority(
            key,
            run_key,
            operation_id,
            scheduled_event_id,
            attempt,
            request,
            Some(authority),
            header,
        )
        .await;
    }

    async fn publish_workflow_with_authority(
        &self,
        dispatch: NexusDispatch,
        run_key: RunKey,
        operation_id: String,
        scheduled_event_id: i64,
        attempt: NexusWorkflowAttempt,
        request: NexusTaskRequest,
        authority: Option<NexusDeliveryAuthority>,
        header: BTreeMap<String, String>,
    ) {
        let NexusDispatch {
            key,
            snapshot,
            carried,
        } = dispatch;
        let task_kind = match &request {
            NexusTaskRequest::StartOperation { .. } => NexusWorkflowTaskKind::StartOperation,
            NexusTaskRequest::CancelOperation { .. } => NexusWorkflowTaskKind::CancelOperation,
            NexusTaskRequest::Relayed { .. } => {
                unreachable!("the answer to a relayed task goes to the node that sent it")
            }
            NexusTaskRequest::Http(request) => match request.variant {
                NexusHttpTaskRequestVariant::StartOperation { .. } => {
                    NexusWorkflowTaskKind::StartOperation
                }
                NexusHttpTaskRequestVariant::CancelOperation { .. } => {
                    NexusWorkflowTaskKind::CancelOperation
                }
            },
        };
        let mut inner = self.inner.lock().await;
        // A reply may have consumed the route since discovery began.
        // Check its hold under the same lock as consume.
        if authority
            .as_ref()
            .is_some_and(|a| a.attempt.nexus_reply_pending())
        {
            return;
        }
        if let Some(authority) = &authority
            && let Some((id, existing)) = inner.delivery(&authority.row.incarnation)
        {
            if !existing.disposable(tokio::time::Instant::now()) {
                return;
            }
            let ids = HashSet::from([id.clone()]);
            self.remove_routes(&mut inner, &ids);
        }
        let task_id = loop {
            let candidate = self.identities.next_uuid().to_string();
            if !inner.outstanding.contains_key(&candidate) {
                break candidate;
            }
        };
        let token = NexusTaskToken {
            namespace_id: key.namespace_id.0.to_string(),
            task_queue: key.task_queue.0.clone(),
            task_id: task_id.clone(),
        };
        if let Some(authority) = &authority {
            inner
                .deliveries
                .insert(authority.row.incarnation, task_id.clone());
        }
        let window = authority.as_ref().map(dispatch::Window::of_delivery);
        let caller = authority.clone();
        inner.outstanding.insert(
            task_id,
            NexusTaskCorrelation::Workflow {
                run_key,
                operation_id,
                scheduled_event_id,
                attempt,
                authority,
                task_kind,
                origin: key.worker_task_origin(),
            },
        );
        if let (Some(window), Some(caller)) = (window, &caller) {
            // The driver writes the failure of the attempt. It comes back for that when
            // the window ends, however many other rows wait.
            caller.attempt.wake_at(window.ends);
            if let Some(place) = &caller.attempt.place {
                place.until(window.ends);
            }
        }
        let task = NexusTask {
            header,
            token,
            request,
            origin: key.worker_task_origin(),
        };
        if carried {
            let window = window.expect("a delivery to another node has a deadline");
            self.carry(&mut inner, key, task, window, caller);
            return;
        }
        let (key, wake, recent_poll) = self.enqueue(
            &mut inner,
            key,
            WaitingNexusTask::new(task, snapshot).within(window),
        );
        drop(inner);
        self.record_publication(&key, recent_poll);
        #[cfg(any(test, feature = "test-support"))]
        let hint_queue = self.hint_gate.as_ref().map(|_| nexus_hint_queue(&key));
        tokeira_storage::notify_hint!(
            self.hint_gate.as_ref(),
            wake,
            notify_waiters,
            "nexus_poller",
            hint_queue.clone().expect("gate retained queue"),
            vec![
                hint_queue.expect("gate retained queue"),
                ResourceKey::Run(run_key)
            ],
            Rediscovery::Recheck("NexusTaskBroker::poll_versioned_for_worker (next poll)".into()),
        );
    }

    // A Nexus partition waits on its parent's initialization. Each HTTP
    // deadline bounds only that caller's wait on the shared read.
    // service/matching/user_data_manager.go:265-267,320-341,357-367,
    // service/matching/matching_engine.go:462-475,2645-2653 @ v1.32.0
    async fn http_dispatch_queue(
        &self,
        namespace_id: NamespaceId,
        task_queue: TaskQueueName,
        budget: std::time::Duration,
    ) -> Result<NexusDispatch, tokio::time::error::Elapsed> {
        if self.fleet.get().is_some() {
            return Ok(NexusDispatch::carried(namespace_id, task_queue));
        }
        self.own_queue_within(namespace_id, task_queue, budget)
            .await
    }

    /// Publish a caller-facing HTTP task and return its delivery lease.
    ///
    /// The opaque waiter route is inserted under the same lock that makes the
    /// task pollable. This Tokeira-native atomic publication ensures an
    /// immediately responding worker can always find the caller correlation,
    /// preserving the observable dispatch contract. An HTTP request waits
    /// for initial routing until the earlier of its dispatch deadline and
    /// matching's one-minute timeout. The latter also bounds requests with
    /// no HTTP deadline. A timed-out lookup leaves no task or correlation.
    /// client/matching/client.go:29-33,366-368,457-459 @ v1.32.0
    pub async fn publish_http(
        &self,
        namespace_id: NamespaceId,
        task_queue: TaskQueueName,
        waiter_id: String,
        request: NexusTaskRequest,
    ) -> Result<NexusHttpDispatchLease, tokio::time::error::Elapsed> {
        let task_id = self.identities.next_uuid().to_string();
        let token = NexusTaskToken {
            namespace_id: namespace_id.0.to_string(),
            task_queue: task_queue.0.clone(),
            task_id: task_id.clone(),
        };
        // The wait for the routing is a part of the caller's time.
        let window = self.http_window(&request);
        let NexusDispatch {
            key,
            snapshot,
            carried,
        } = self
            .http_dispatch_queue(namespace_id, task_queue, window.ends - window.began)
            .await?;
        let mut inner = self.inner.lock().await;
        inner.outstanding.insert(
            task_id.clone(),
            NexusTaskCorrelation::Http {
                waiter_id,
                origin: key.worker_task_origin(),
            },
        );
        let task = NexusTask {
            header: BTreeMap::new(),
            token,
            request,
            origin: key.worker_task_origin(),
        };
        let lease = NexusHttpDispatchLease {
            task_id: Some(task_id),
            broker: self.clone(),
        };
        if carried {
            self.carry(&mut inner, key, task, window, None);
            return Ok(lease);
        }
        let (key, wake, recent_poll) = self.enqueue(
            &mut inner,
            key,
            WaitingNexusTask::new(task, snapshot).within(Some(window)),
        );
        drop(inner);
        self.record_publication(&key, recent_poll);
        wake.notify_waiters();
        Ok(lease)
    }

    /// Register one attempt-scoped worker-compute completion receiver.
    ///
    /// Registration precedes task visibility, so an immediately responding worker
    /// cannot beat the waiter. A duplicate live claim is rejected rather than
    /// silently replacing the receiver that owns its result.
    pub fn register_worker_compute_waiter(
        &self,
        action_id: uuid::Uuid,
        claim_epoch: u64,
    ) -> Option<oneshot::Receiver<crate::worker_compute::WorkerComputeProviderCompletion>> {
        let (sender, receiver) = oneshot::channel();
        let mut waiters = self
            .worker_compute_waiters
            .lock()
            .expect("worker-compute Nexus waiter lock poisoned");
        if waiters.contains_key(&(action_id, claim_epoch)) {
            return None;
        }
        waiters.insert((action_id, claim_epoch), sender);
        Some(receiver)
    }

    /// Publish one synchronous Worker-target provider attempt.
    pub(crate) async fn publish_worker_compute(
        &self,
        dispatch: NexusDispatch,
        action_id: uuid::Uuid,
        claim_epoch: u64,
        request: NexusTaskRequest,
    ) -> NexusWorkerComputeDispatchLease {
        let NexusDispatch {
            key,
            snapshot,
            carried,
        } = dispatch;
        let window = self.http_window(&request);
        let task_id = self.identities.next_uuid().to_string();
        let token = NexusTaskToken {
            namespace_id: key.namespace_id.0.to_string(),
            task_queue: key.task_queue.0.clone(),
            task_id: task_id.clone(),
        };
        let mut inner = self.inner.lock().await;
        inner.outstanding.insert(
            task_id.clone(),
            NexusTaskCorrelation::WorkerCompute {
                action_id,
                claim_epoch,
                origin: key.worker_task_origin(),
            },
        );
        let task = NexusTask {
            header: BTreeMap::new(),
            token,
            request,
            origin: key.worker_task_origin(),
        };
        let lease = NexusWorkerComputeDispatchLease {
            task_id: Some(task_id),
            action_id,
            claim_epoch,
            broker: self.clone(),
        };
        if carried {
            self.carry(&mut inner, key, task, window, None);
            return lease;
        }
        let (key, wake, recent_poll) = self.enqueue(
            &mut inner,
            key,
            WaitingNexusTask::new(task, snapshot).within(Some(window)),
        );
        drop(inner);
        self.record_publication(&key, recent_poll);
        #[cfg(any(test, feature = "test-support"))]
        let hint_queue = self.hint_gate.as_ref().map(|_| nexus_hint_queue(&key));
        tokeira_storage::notify_hint!(
            self.hint_gate.as_ref(),
            wake,
            notify_waiters,
            "nexus_poller",
            hint_queue.clone().expect("gate retained queue"),
            vec![
                hint_queue.expect("gate retained queue"),
                ResourceKey::Named {
                    domain: "worker-compute-action".into(),
                    key: action_id.to_string(),
                }
            ],
            Rediscovery::Recheck("NexusTaskBroker::poll_versioned_for_worker (next poll)".into()),
        );
        lease
    }

    /// Resolve the current worker-compute waiter after edge translation.
    #[must_use]
    pub fn complete_worker_compute(
        &self,
        action_id: uuid::Uuid,
        claim_epoch: u64,
        completion: crate::worker_compute::WorkerComputeProviderCompletion,
    ) -> bool {
        self.worker_compute_waiters
            .lock()
            .expect("worker-compute Nexus waiter lock poisoned")
            .remove(&(action_id, claim_epoch))
            .is_some_and(|sender| sender.send(completion).is_ok())
    }

    /// Remove a waiter whose attempt timed out or was cancelled.
    pub fn cancel_worker_compute_waiter(&self, action_id: uuid::Uuid, claim_epoch: u64) {
        self.worker_compute_waiters
            .lock()
            .expect("worker-compute Nexus waiter lock poisoned")
            .remove(&(action_id, claim_epoch));
    }

    /// Atomically consume the response route for `task_id`.
    ///
    /// Unknown, expired, and repeated responses return `None` without touching
    /// any other outstanding task.
    ///
    /// This is for tasks that were handed out, since no worker knows the ID before that.
    /// If a run's task still waits all the same, it leaves the queue with its route. The
    /// task of an HTTP request or of a compute attempt would stay there without one.
    pub async fn consume(&self, task_id: &str) -> Option<NexusTaskCorrelation> {
        let mut inner = self.inner.lock().await;
        // Poll, reply and expiry share this lock. A late reply may not
        // erase the publisher's evidence of the elapsed deadline.
        if matches!(inner.outstanding.get(task_id), Some(NexusTaskCorrelation::Workflow {
            authority: Some(authority), ..
        }) if !authority.active())
            || inner.call_is_over(task_id)
        {
            return None;
        }
        if let Some(NexusTaskCorrelation::Workflow {
            authority: Some(delivery),
            ..
        }) = inner.outstanding.get(task_id)
        {
            delivery.attempt.hold_nexus_reply(delivery.expires_at);
        }
        if let Some(queue) = inner.unqueue(task_id) {
            self.drop_waiting(&mut inner, &queue, |id| id == task_id);
        }
        inner.take_route(task_id)
    }

    /// Read one response route without consuming its single-use fence.
    ///
    /// The compatibility edge uses this before authorization; only a
    /// subsequently authorized response may call [`Self::consume`].
    pub async fn correlation(&self, task_id: &str) -> Option<NexusTaskCorrelation> {
        self.inner.lock().await.outstanding.get(task_id).cloned()
    }

    fn remove_transient_route(&self, inner: &mut NexusBrokerState, task_id: &str) {
        inner.take_route(task_id);
        inner.ready.retain(|key, ready| {
            let before = ready.len();
            ready.retain(|waiting| waiting.task.token.task_id != task_id);
            if ready.len() != before {
                self.record_removal(key);
            }
            !ready.is_empty()
        });
    }

    async fn expire_http(&self, task_id: &str) -> NexusWindowEnd {
        let mut inner = self.inner.lock().await;
        if !matches!(
            inner.outstanding.get(task_id),
            Some(NexusTaskCorrelation::Http { .. })
        ) {
            return NexusWindowEnd::default();
        }
        let end = inner.window_end(task_id);
        self.remove_transient_route(&mut inner, task_id);
        end
    }

    async fn expire_worker_compute(
        &self,
        task_id: &str,
        action_id: uuid::Uuid,
        claim_epoch: u64,
    ) -> NexusWindowEnd {
        let mut inner = self.inner.lock().await;
        if !matches!(
            inner.outstanding.get(task_id),
            Some(NexusTaskCorrelation::WorkerCompute {
                action_id: current_action,
                claim_epoch: current_epoch,
                ..
            }) if *current_action == action_id && *current_epoch == claim_epoch
        ) {
            return NexusWindowEnd::default();
        }
        let end = inner.window_end(task_id);
        self.remove_transient_route(&mut inner, task_id);
        end
    }

    pub async fn poll(
        &self,
        namespace_id: NamespaceId,
        task_queue: TaskQueueName,
        wait_for: tokio::time::Duration,
    ) -> Option<NexusTask> {
        self.poll_versioned(
            NexusQueueKey::unversioned(namespace_id, task_queue),
            wait_for,
        )
        .await
    }

    /// Poll one exact Deployment-Version Nexus queue.
    pub async fn poll_versioned(
        &self,
        key: NexusQueueKey,
        wait_for: tokio::time::Duration,
    ) -> Option<NexusTask> {
        self.poll_versioned_for_worker(key, &WorkerIdentity(String::new()), wait_for)
            .await
    }

    /// Poll one exact Deployment-Version Nexus queue for a Worker identity.
    ///
    /// An enabled `ShutdownWorker` request can wake a parked poll and
    /// prevent a re-poll from taking work. Only named polls leave a
    /// timestamp for the demand hook after the waiter goes away.
    /// service/frontend/workflow_handler.go:3021-3029,
    /// service/matching/task_queue_partition_manager.go:832-856 @ v1.32.0
    pub async fn poll_versioned_for_worker(
        &self,
        key: NexusQueueKey,
        worker: &WorkerIdentity,
        wait_for: tokio::time::Duration,
    ) -> Option<NexusTask> {
        self.poll_versioned_until_moved(key, worker, wait_for, std::future::pending())
            .await
    }

    /// [`Self::poll_versioned_for_worker`] for a node that can lose the queue:
    /// `moved` ends the wait early once another node has taken the queue over. It
    /// never drops a task that the poll has taken.
    pub async fn poll_versioned_until_moved(
        &self,
        key: NexusQueueKey,
        worker: &WorkerIdentity,
        wait_for: tokio::time::Duration,
        moved: impl std::future::Future<Output = ()> + Send,
    ) -> Option<NexusTask> {
        tokio::pin!(moved);
        let began = tokio::time::Instant::now();
        if self.is_denied(&key, worker).await {
            return None;
        }
        // Cancellation leaves the admission time intact. Intermediate
        // wakes are not new polls and must not extend the window.
        let named = !worker.0.is_empty() && key.build_id.is_some();
        if named {
            self.inner.lock().await.mark_poll(&key);
        }
        match self.try_take(&key, named).await {
            NexusTakeOutcome::Ready(task) => {
                crate::poller_scaling::record_poll_match(
                    began,
                    tokio::time::Instant::now(),
                    crate::MatchBacklog::default,
                );
                return Some(task);
            }
            NexusTakeOutcome::WaitUntil(_)
            | NexusTakeOutcome::Blocked
            | NexusTakeOutcome::Empty => {}
        }

        // The cancellation-safe guard is intentionally separate from async broker
        // state: dropping a gRPC poll future must immediately remove its demand
        // without spawning cleanup work or risking a stale sync-match observation.
        let _waiter = NexusWaiterGuard::register(self.waiters.clone(), key.clone());
        // Per-queue wake + deadline loop: a publish on another nexus queue must
        // not end this poll, and a wake is a hint to re-check, not a result (we
        // wait until the deadline if there is still nothing for this queue).
        let wake = self.queue_wake(&key).await;
        let config_key = nexus_config_key(&key);
        let config_store = self
            .config_store
            .read()
            .expect("Nexus task queue config lock poisoned")
            .clone();
        let config_changed = config_store.changed(&config_key);
        let deadline = tokio::time::Instant::now() + wait_for;
        loop {
            let notified = wake.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let changed = config_changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();

            if self.is_denied(&key, worker).await {
                return None;
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                if named {
                    self.inner.lock().await.mark_poll(&key);
                }
                return None;
            }
            let rate_wait = match self.try_take(&key, named).await {
                NexusTakeOutcome::Ready(task) => {
                    crate::poller_scaling::record_poll_match(
                        began,
                        tokio::time::Instant::now(),
                        crate::MatchBacklog::default,
                    );
                    return Some(task);
                }
                NexusTakeOutcome::WaitUntil(eligible_at) => {
                    eligible_at.saturating_duration_since(tokio::time::Instant::now())
                }
                NexusTakeOutcome::Blocked | NexusTakeOutcome::Empty => remaining,
            };
            tokio::select! {
                _ = notified.as_mut() => {}
                _ = changed.as_mut() => {}
                // The poll ends as at its deadline, and counts as one until now.
                _ = moved.as_mut() => {
                    if named {
                        self.inner.lock().await.mark_poll(&key);
                    }
                    return None;
                }
                _ = tokio::time::sleep(rate_wait.min(remaining)) => {}
            }
        }
    }

    /// Cancel current and reject future Nexus polls for one shutting-down
    /// Worker identity on a task-queue family.
    pub async fn deny_worker(
        &self,
        namespace_id: NamespaceId,
        task_queue: TaskQueueName,
        worker: WorkerIdentity,
    ) {
        let mut inner = self.inner.lock().await;
        inner
            .denied_workers
            .insert(namespace_id, task_queue, worker);
        // Shutdown identifies a queue family rather than an exact versioned
        // broker key. Wake all Nexus waiters; only the denied identity exits
        // after each poll re-checks the deny set.
        Self::wake_every_poll(inner);
    }

    /// End every open Nexus poll with an empty answer, and give no later one a
    /// task. For a node that stops; there is no way back. A poll that has taken
    /// a task delivers it.
    pub async fn stop_polls(&self) {
        let mut inner = self.inner.lock().await;
        inner.polls_stopped = true;
        Self::wake_every_poll(inner);
    }

    /// Have every parked poll look again whether it is denied. A poll enables
    /// its wake before it asks, and the denial was written under this lock, so
    /// it either sees the denial or gets this wake.
    fn wake_every_poll(inner: tokio::sync::MutexGuard<'_, NexusBrokerState>) {
        let mut wakes: Vec<_> = inner.wakes.iter().collect();
        // In one order at a stop, for the reason that `InMemoryBroker` has.
        if inner.polls_stopped {
            wakes.sort_by(|(a, _), (b, _)| a.in_order().cmp(&b.in_order()));
        }
        let wakes: Vec<_> = wakes
            .into_iter()
            .map(|(_, queue)| queue.notify.clone())
            .collect();
        drop(inner);
        for wake in wakes {
            wake.notify_waiters();
        }
    }

    /// An empty poll caused by worker shutdown must not refresh the
    /// identity's history (service/matching/task_queue_partition_manager.go:853-857 @ v1.32.0).
    pub async fn is_denied(&self, key: &NexusQueueKey, worker: &WorkerIdentity) -> bool {
        let inner = self.inner.lock().await;
        inner.polls_stopped
            || !worker.0.is_empty()
                && inner
                    .denied_workers
                    .contains(key.namespace_id, &key.task_queue, worker)
    }

    /// The scaling decision for a Nexus poll that got a task, or `None` for no
    /// decision. It reads and waits for no storage.
    ///
    /// Nexus offers are sync matches, so only rates can justify scaling up.
    /// They are divided among versions as other queues' are
    /// (service/matching/physical_task_queue_manager.go:617-624,928-932 and
    /// service/matching/task_queue_partition_manager.go:864-886 @ v1.32.0).
    pub async fn poller_scaling_decision(
        &self,
        key: &NexusQueueKey,
        matched: &crate::PollMatch,
        poll_started: tokio::time::Instant,
        recent_pollers: usize,
    ) -> Option<i32> {
        if let Some(decision) = crate::poller_scaling::decide_by_wait(matched.waited(poll_started))
        {
            return Some(decision);
        }
        let default = NexusQueueKey::unversioned(key.namespace_id, key.task_queue.clone());
        let rates = self.inner.lock().await.scaling.admit_decision(
            &default,
            key,
            tokio::time::Instant::now(),
            recent_pollers,
        )?;
        let registry = self
            .registry
            .read()
            .expect("deployment registry lock poisoned")
            .clone();
        let versions = Versions::held(
            registry.as_ref(),
            key.namespace_id,
            &key.task_queue,
            DeploymentTaskQueueType::Nexus,
        );
        crate::poller_scaling::decide_by_share(
            matched,
            rates,
            &versions,
            &PolledVersion::new(key.deployment.as_ref(), key.build_id.as_ref()),
        )
    }

    /// Read each queue's add and dispatch rates, in the order given and at one
    /// moment, so that a task counts on the same side for every version. A task
    /// waiting for a poller isn't a backlog, so the counts stay zero
    /// (service/matching/physical_task_queue_manager.go:617-624,663-705 @ v1.32.0).
    pub(crate) async fn rates_by_priority(
        &self,
        queues: impl Iterator<Item = NexusQueueKey>,
    ) -> Vec<crate::PriorityBacklogStats> {
        let mut inner = self.inner.lock().await;
        let now = tokio::time::Instant::now();
        queues
            .map(|queue| inner.scaling.snapshot(&queue, now))
            .collect()
    }

    /// Snapshot live exact-version Nexus backlog in deterministic queue order.
    ///
    /// This is advisory matching state. The queue sampler combines it with
    /// authoritative pending-operation reconstruction so broker loss cannot hide
    /// persistent demand from capacity policy. A task of another node that reports
    /// it itself is left out, so that no task counts twice.
    pub async fn versioned_backlog_counts(
        &self,
    ) -> BTreeMap<tokeira_types::WorkerComputeQueueKey, u64> {
        self.inner
            .lock()
            .await
            .ready
            .iter()
            .map(|(key, ready)| {
                let own = |waiting: &&WaitingNexusTask| {
                    !waiting
                        .relayed
                        .as_ref()
                        .is_some_and(|relayed| relayed.is_counted_elsewhere(key))
                };
                (key, ready.iter().filter(own).count())
            })
            .filter(|(_, count)| *count != 0)
            .filter_map(|(key, count)| {
                let (Some(deployment_name), Some(build_id)) =
                    (key.deployment.clone(), key.build_id.clone())
                else {
                    return None;
                };
                Some((
                    tokeira_types::WorkerComputeQueueKey {
                        namespace_id: key.namespace_id,
                        deployment_name,
                        build_id,
                        task_type: WorkerComputeTaskType::Nexus,
                        task_queue: key.task_queue.clone(),
                    },
                    u64::try_from(count).unwrap_or(u64::MAX),
                ))
            })
            .collect()
    }

    async fn queue_wake(&self, key: &NexusQueueKey) -> Arc<Notify> {
        self.inner
            .lock()
            .await
            .wakes
            .entry(key.clone())
            .or_default()
            .notify
            .clone()
    }

    async fn try_take(&self, key: &NexusQueueKey, named: bool) -> NexusTakeOutcome {
        let config_key = nexus_config_key(key);
        let config_store = self
            .config_store
            .read()
            .expect("Nexus task queue config lock poisoned")
            .clone();
        let config = config_store
            .get(&config_key)
            .await
            .expect("hydrated task-queue cache reads are infallible");
        let mut inner = self.inner.lock().await;
        let effective = EffectivePriority {
            priority_key: 3,
            fairness_key: String::new(),
            fairness_weight: 1.0,
        };
        let now = inner.rate_origin.elapsed();
        let task = loop {
            let Some(waiting) = inner.ready.get(key).and_then(VecDeque::front) else {
                return NexusTakeOutcome::Empty;
            };
            // A refresh can move the offer only under this same lock. Until
            // then, poll against the last selection and the original deadline
            // (service/matching/task_queue_partition_manager.go:1116-1156 @ v1.32.0).
            if waiting.snapshot.is_some() {
                let wall_time = self
                    .registry
                    .read()
                    .expect("deployment registry lock poisoned")
                    .as_ref()
                    .expect("registry attached before dispatch")
                    .now();
                if !Self::live(&waiting.task, &inner.outstanding, wall_time) {
                    let id = waiting.task.token.task_id.clone();
                    inner
                        .ready
                        .get_mut(key)
                        .expect("queue has a front")
                        .pop_front();
                    self.expire_waiting(&mut inner, key, &id);
                    continue;
                }
            }
            let delayed =
                match inner
                    .rate_limits
                    .inspect(&config_key, &effective, config.as_ref(), now)
                {
                    DispatchEligibility::Blocked => Some(NexusTakeOutcome::Blocked),
                    DispatchEligibility::At(offset) => {
                        Some(NexusTakeOutcome::WaitUntil(inner.rate_origin + offset))
                    }
                    DispatchEligibility::Ready => None,
                };
            if let Some(delayed) = delayed {
                // A poll and a task are both here, and only the limit keeps them
                // apart (service/matching/matcher_data.go:530-548 @ v1.32.0).
                let at = tokio::time::Instant::now();
                inner.scaling.queue(key, at).limited(at);
                return delayed;
            }
            // Dropping the rest gives back the place that a relayed request held.
            let WaitingNexusTask {
                mut task, window, ..
            } = inner
                .ready
                .get_mut(key)
                .and_then(VecDeque::pop_front)
                .expect("front held under the broker lock");
            // Once the poll wins, close and resolution can only obsolete
            // the result. They cannot revoke its single-use response route.
            inner.unqueue(&task.token.task_id);
            if let Some(NexusTaskCorrelation::Workflow {
                authority: Some(authority),
                ..
            }) = inner.outstanding.get(&task.token.task_id)
            {
                let poll = tokio::time::Instant::now();
                if !authority.attempt.acquisition.valid() || poll >= authority.expires_at {
                    // Skip the handout without erasing the deadline the
                    // publisher needs for the fenced attempt failure.
                    self.record_removal(key);
                    continue;
                }
            }
            if inner.call_is_over(&task.token.task_id) {
                // The caller comes to take it back, and has to find it for that.
                self.record_removal(key);
                continue;
            }
            if let Some(window) = window {
                window.write_headers(&mut task);
            }
            break task;
        };
        // An await after handout would let cancellation lose the task
        // before the worker receives it.
        if named {
            inner.mark_poll(key);
        }
        inner
            .rate_limits
            .consume(&config_key, &effective, config.as_ref(), now);
        let taken_at = tokio::time::Instant::now();
        inner
            .scaling
            .queue(key, taken_at)
            .dispatched(crate::task_ordering::DEFAULT_PRIORITY_KEY, taken_at);
        drop(inner);
        if let Some(metric_key) = nexus_metric_key(key) {
            self.queue_metrics
                .read()
                .expect("Nexus queue-metrics lock poisoned")
                .record_dispatch(metric_key);
        }
        NexusTakeOutcome::Ready(task)
    }

    // A polled reply still owns its matching route after close. Release
    // only its breaker reservation, so a lost reply cannot pin a probe.
    fn release_breakers(&self, inner: &NexusBrokerState, run: RunKey, event: Option<i64>) {
        self.breakers.forget(run, event);
        for (id, route) in inner
            .deliveries
            .range(crate::circuit_breaker::run_deliveries(run))
        {
            if event.is_none_or(|e| e == id.key.initiating_event)
                && let Some(NexusTaskCorrelation::Workflow {
                    authority: Some(delivery),
                    ..
                }) = inner.outstanding.get(route)
            {
                drop(delivery.take_permit());
            }
        }
    }

    /// Retire offers still in the queue. Matching accepts a polled reply
    /// until dispatch ends, even if the caller has already closed
    /// (service/matching/matching_engine.go:2669-2671,2693-2718,2804-2813 @ v1.32.0).
    pub async fn remove_run(&self, run_key: RunKey) {
        let mut inner = self.inner.lock().await;
        self.release_breakers(&inner, run_key, None);
        if let Some(events) = inner.queued.get(&run_key) {
            let ids = events
                .values()
                .flat_map(|offers| offers.keys())
                .filter(|id| !inner.outlives_operation(id))
                .cloned()
                .collect();
            self.remove_routes(&mut inner, &ids);
        }
    }

    // Operation IDs can be reused. A delayed cleanup must only reach the
    // scheduled event whose terminal transition actually committed.
    pub(crate) async fn remove_operation(&self, run_key: RunKey, event: i64) {
        let mut inner = self.inner.lock().await;
        self.release_breakers(&inner, run_key, Some(event));
        if let Some(offers) = inner
            .queued
            .get(&run_key)
            .and_then(|events| events.get(&event))
        {
            let ids = offers
                .keys()
                .filter(|id| !inner.outlives_operation(id))
                .cloned()
                .collect();
            self.remove_routes(&mut inner, &ids);
        }
    }
}

/// Lease for one in-flight caller-facing Nexus dispatch.
///
/// Dropping the HTTP request removes its private route and any not-yet-polled
/// task. This is transport cleanup only: caller-facing Nexus dispatch has no
/// durable workflow fact to preserve or recover.
#[derive(Debug)]
pub struct NexusHttpDispatchLease {
    task_id: Option<String>,
    broker: NexusTaskBroker,
}

/// Attempt-scoped cleanup for a Worker-target provider task.
#[derive(Debug)]
pub struct NexusWorkerComputeDispatchLease {
    task_id: Option<String>,
    action_id: uuid::Uuid,
    claim_epoch: u64,
    broker: NexusTaskBroker,
}

impl NexusWorkerComputeDispatchLease {
    /// Deterministically remove an unfinished route and waiter.
    ///
    /// The result tells why no worker answered, for an attempt whose time is over.
    pub async fn cancel(mut self) -> NexusWindowEnd {
        self.broker
            .cancel_worker_compute_waiter(self.action_id, self.claim_epoch);
        match self.task_id.take() {
            Some(task_id) => {
                self.broker
                    .expire_worker_compute(&task_id, self.action_id, self.claim_epoch)
                    .await
            }
            None => NexusWindowEnd::default(),
        }
    }
}

impl Drop for NexusWorkerComputeDispatchLease {
    fn drop(&mut self) {
        self.broker
            .cancel_worker_compute_waiter(self.action_id, self.claim_epoch);
        let Some(task_id) = self.task_id.take() else {
            return;
        };
        let broker = self.broker.clone();
        let action_id = self.action_id;
        let claim_epoch = self.claim_epoch;
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let shutdown = broker.shutdown.clone();
            let future = async move {
                broker
                    .expire_worker_compute(&task_id, action_id, claim_epoch)
                    .await;
            };
            if let Some(shutdown) = shutdown {
                // The routes are the broker's own and end with it.
                shutdown.spawn_until_shutdown(future);
            } else {
                runtime.spawn(future);
            }
        }
    }
}

impl NexusHttpDispatchLease {
    /// Deterministically remove this caller-facing delivery route.
    ///
    /// HTTP handlers use this on every normal return, including timeout. The
    /// `Drop` fallback remains necessary when client cancellation drops the
    /// handler future before it can run this finalizer.
    ///
    /// The result tells why no worker answered, for a caller whose time is over.
    pub async fn cancel(mut self) -> NexusWindowEnd {
        match self.task_id.take() {
            Some(task_id) => self.broker.expire_http(&task_id).await,
            None => NexusWindowEnd::default(),
        }
    }
}

impl Drop for NexusHttpDispatchLease {
    fn drop(&mut self) {
        let Some(task_id) = self.task_id.take() else {
            return;
        };
        let broker = self.broker.clone();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let shutdown = broker.shutdown.clone();
            let future = async move {
                broker.expire_http(&task_id).await;
            };
            if let Some(shutdown) = shutdown {
                // The routes are the broker's own and end with it.
                shutdown.spawn_until_shutdown(future);
            } else {
                runtime.spawn(future);
            }
        }
    }
}

#[derive(Debug)]
pub struct NoopNexusHttpClient;

#[async_trait]
impl NexusHttpClient for NoopNexusHttpClient {
    async fn start_operation(
        &self,
        _address: &str,
        _operation_id: &str,
        _service: &str,
        _operation: &str,
        _input: &Payloads,
        _schedule_to_close_timeout: Option<Duration>,
        _trace_headers: &[KeyValue],
    ) -> Result<NexusStartResult> {
        Err(anyhow!("nexus http client not configured"))
    }

    async fn cancel_operation(
        &self,
        _address: &str,
        _service: &str,
        _operation: &str,
        _operation_token: &str,
        _timeouts: NexusRequestOptions,
        _trace_headers: &[KeyValue],
    ) -> Result<NexusCancelResult> {
        Err(anyhow!("nexus http client not configured"))
    }
}

/// Test completion client: performs no I/O and reports every completion as
/// `Delivered`, so firing-path tests advance to `CompletionCallbackAttempted(Succeeded)`
/// without standing up an HTTP listener.
///
/// This is deliberately the opposite philosophy from [`NoopNexusHttpClient`] (which
/// errors to surface a missing client loudly): it silently "succeeds". It is intended
/// as an explicit **test** double — the production runtime must wire the real
/// `HttpNexusCompletionClient`. [`NexusCompletionDeps::default`] selects this
/// no-I/O client; the engine bootstrap injects the HTTP client for delivery.
#[derive(Debug)]
pub struct NoopNexusCompletionClient;

#[async_trait]
impl NexusCompletionClient for NoopNexusCompletionClient {
    async fn complete_operation(
        &self,
        _url: &str,
        _token: &str,
        _operation_token: &str,
        _completion: NexusCompletion,
        _links: &[Link],
    ) -> Result<CompletionDeliveryOutcome> {
        Ok(CompletionDeliveryOutcome::Delivered)
    }
}

/// Cached authoritative operation timing; absence on an entry requests an immediate reload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NexusTimeouts {
    /// Whole-operation deadline duration, including invocation backoff.
    pub schedule_to_close: Option<Duration>,
    /// Deadline duration while waiting for the operation to start.
    pub schedule_to_start: Option<Duration>,
    /// Duration allowed after asynchronous start.
    pub start_to_close: Option<Duration>,
    /// Whether schedule-to-start no longer applies.
    pub started: bool,
    /// Authoritative anchor of start-to-close.
    pub started_at: Option<OffsetDateTime>,
}

impl From<&PendingNexusOperation> for NexusTimeouts {
    fn from(op: &PendingNexusOperation) -> Self {
        Self {
            schedule_to_close: op.schedule_to_close_timeout,
            schedule_to_start: op.schedule_to_start_timeout,
            start_to_close: op.start_to_close_timeout,
            started: op.started,
            started_at: op.started_at,
        }
    }
}

pub(crate) fn nexus_timeout_due_at(entry: &NexusTimeoutEntry) -> Option<OffsetDateTime> {
    let Some(cache) = entry.timeouts else {
        return Some(time::PrimitiveDateTime::MIN.assume_utc());
    };
    nexus_deadline(entry.scheduled_at, cache)
}

fn nexus_deadline(scheduled_at: OffsetDateTime, cache: NexusTimeouts) -> Option<OffsetDateTime> {
    // Nexus timers are inclusive, unlike activity timeouts. Zero disables a timer
    // (components/nexusoperations/statemachine.go:144-167 @ v1.32.0).
    let due = |anchor, timeout: Option<Duration>| {
        timeout
            .filter(|t| !t.is_zero())
            .map(|t| deadline_after(anchor, t))
    };
    [
        due(scheduled_at, cache.schedule_to_close),
        (!cache.started)
            .then(|| due(scheduled_at, cache.schedule_to_start))
            .flatten(),
        cache
            .started_at
            .and_then(|anchor| due(anchor, cache.start_to_close)),
    ]
    .into_iter()
    .flatten()
    .min()
}

/// Cached callback lifecycle; authoritative state is reloaded before delivery.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompletionCallbackTiming {
    /// Committed lifecycle controls whether a retry is eligible.
    pub state: tokeira_kernel::CallbackState,
    /// Backoff deadline; Scheduled callbacks need no explicit timestamp.
    pub next_attempt_at: Option<OffsetDateTime>,
    /// The part of an upgrade that this callback waits for. A callback of the
    /// store never has one, so whoever reads it anew asks again.
    pub(crate) waits: Option<UpgradeWait>,
}
impl From<&tokeira_kernel::CompletionCallback> for CompletionCallbackTiming {
    fn from(callback: &tokeira_kernel::CompletionCallback) -> Self {
        Self {
            state: callback.state.clone(),
            next_attempt_at: callback.next_attempt_at,
            waits: None,
        }
    }
}
pub(crate) fn callback_due_at(entry: &CompletionCallbackTrackingEntry) -> Option<OffsetDateTime> {
    // Known Scheduled entries already have a first delivery in flight. Recovery
    // leaves their timing unknown to regenerate a potentially lost invocation;
    // otherwise the full pass is the backstop for a lost first delivery.
    match entry.timing.as_ref() {
        None => Some(time::PrimitiveDateTime::MIN.assume_utc()),
        // No time ends the wait. A full pass takes the entry up again.
        Some(timing) if timing.waits.is_some() => None,
        Some(timing) => match timing.state {
            tokeira_kernel::CallbackState::BackingOff => timing.next_attempt_at,
            _ => None,
        },
    }
}

/// Volatile index of which open Nexus operations to watch for timeouts.
///
/// This is a derived index, not authority: it lists *which* `(run, operation)`
/// pairs the scanner must check. Cached deadlines select due-only reloads; every
/// interval also refreshes all entries. The durable `PendingNexusOperation`
/// remains the authority at scan time (history is authority, AGENTS §3). On shard takeover the index is
/// rebuilt from durable state by `crate::recovery::sweep_shard`; losing it only
/// delays firing until the rebuild, never changes the outcome.
#[derive(Clone, Debug, PartialEq)]
pub struct NexusTimeoutEntry {
    /// Derived deadline cache, refreshed from committed operation state.
    pub timeouts: Option<NexusTimeouts>,
    pub run_key: RunKey,
    pub shard_id: ShardId,
    pub operation_id: String,
    pub scheduled_event_id: i64,
    pub scheduled_at: OffsetDateTime,
}

#[derive(Clone, Debug)]
pub struct NexusTimeoutTrackingState {
    // The lane and scanner share the runtime's disposable routes. Standalone
    // tracking (e.g. recovery without delivery) has no broker to maintain.
    pub(crate) broker: Option<NexusTaskBroker>,
    pub(crate) wake: crate::deadline_wake::DeadlineWake,
    pub(crate) inner:
        crate::acquisition_tracking::AcquisitionEntries<(RunKey, String), NexusTimeoutEntry>,
}

impl Default for NexusTimeoutTrackingState {
    fn default() -> Self {
        let wake = crate::deadline_wake::DeadlineWake::default();
        Self {
            inner: crate::acquisition_tracking::AcquisitionEntries::with_deadlines(
                wake.clone(),
                nexus_timeout_due_at,
            ),
            broker: None,
            wake,
        }
    }
}

impl NexusTimeoutTrackingState {
    pub(crate) fn set_owner(&self, owner: Arc<RwLock<ShardOwner>>) {
        self.inner.set_owner(owner);
    }
    pub(crate) fn for_acquisition(&self, acquisition: crate::shard::ShardAcquisition) -> Self {
        Self {
            inner: self.inner.for_acquisition(acquisition),
            ..self.clone()
        }
    }
    /// Install only for the current acquisition; recovery may install before activation.
    pub fn insert(&self, entry: NexusTimeoutEntry) {
        self.inner.insert(
            (entry.run_key, entry.operation_id.clone()),
            entry.shard_id,
            entry,
        );
    }
    /// Stop tracking after the authoritative transition has resolved this key.
    pub fn remove(&self, run_key: RunKey, operation_id: &str) {
        self.inner.remove(&(run_key, operation_id.to_string()));
    }
    /// Purge the departing home under the ownership lock, before a replacement can install.
    pub fn remove_all_for_shard(&self, shard_id: ShardId) {
        self.inner.retain(|_, entry| entry.shard_id != shard_id);
    }
    /// Snapshot values for inspection; scanners additionally validate acquisition and revision.
    pub fn snapshot(&self) -> Vec<NexusTimeoutEntry> {
        self.inner
            .snapshot(None)
            .into_iter()
            .map(|entry| entry.value)
            .collect()
    }
    /// Snapshot only this execution home's values.
    pub fn snapshot_for_shard(&self, shard_id: ShardId) -> Vec<NexusTimeoutEntry> {
        self.inner
            .snapshot(Some(shard_id))
            .into_iter()
            .map(|entry| entry.value)
            .collect()
    }
    /// Forget all entries after the run's physical deletion.
    pub fn remove_all_for_run(&self, run_key: RunKey) {
        self.inner.retain(|(key, _), _| *key != run_key);
    }
}

/// Volatile index of which `BackingOff` completion callbacks the completion-callback
/// scanner must re-fire.
///
/// Like [`NexusTimeoutTrackingState`] this is a derived index, not authority: it lists
/// *which* `(run, callback_index)` pairs need delivery. Cached lifecycle and deadline
/// select due-only reloads, with a full refresh every interval. Durable callbacks
/// remain authoritative at scan time (history is authority, AGENTS §3). On shard takeover the index is
/// rebuilt from durable state by `crate::recovery::sweep_shard`; losing it only
/// delays a retry until the rebuild, never changes the outcome.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompletionCallbackTrackingEntry {
    /// Derived lifecycle cache; unknown entries are reloaded immediately.
    pub timing: Option<CompletionCallbackTiming>,
    pub run_key: RunKey,
    pub shard_id: ShardId,
    pub callback_index: usize,
}

/// How long one attempt to deliver a completion callback may take. A receiver
/// that hasn't answered by then has cost the callback a failed attempt.
pub const CALLBACK_ATTEMPT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

/// How many completion callbacks of closed runs a node delivers at once. While
/// that many are on their way, no other is sent.
pub const CALLBACK_ATTEMPTS_AT_ONCE: usize = 32;

// The close publisher and retry scanner are distinct publishers sharing this
// tracker. A closed run's registration positions are immutable across attempts.
// Each cell holds at most one reference per admitted callback. Bound the number
// of retained runs by the same budget as one lane's loaded-run cache. Eviction
// or a failed read only costs another reconstruction from committed events.
type AttachmentIndex = Arc<tokio::sync::OnceCell<Vec<Option<Arc<str>>>>>;

#[derive(Debug)]
struct CallbackAttachments {
    capacity: usize,
    order: VecDeque<RunKey>,
    runs: HashMap<RunKey, AttachmentIndex>,
}

impl CallbackAttachments {
    fn index(&mut self, key: RunKey) -> AttachmentIndex {
        if let Some(index) = self.runs.get(&key) {
            return index.clone();
        }
        if self.capacity == 0 {
            return AttachmentIndex::default();
        }
        if self.runs.len() == self.capacity
            && let Some(oldest) = self.order.pop_front()
        {
            self.runs.remove(&oldest);
        }
        self.order.push_back(key);
        self.runs.entry(key).or_default().clone()
    }
}

/// Disposable callback deadlines and attachment references shared by all publishers.
#[derive(Clone, Debug)]
pub struct CompletionCallbackTrackingState {
    attachments: Arc<Mutex<CallbackAttachments>>,
    pub(crate) wake: crate::deadline_wake::DeadlineWake,
    pub(crate) inner: crate::acquisition_tracking::AcquisitionEntries<
        (RunKey, usize),
        CompletionCallbackTrackingEntry,
    >,
    in_flight: Arc<Mutex<HashSet<(RunKey, usize, u64)>>>,
    shutdown: Arc<OnceLock<crate::RuntimeShutdownHandle>>,
    each_shard_tried: Arc<OnceLock<CancellationToken>>,
    /// The runtime's one set. All its publishers take it from here.
    pub(crate) unmoved: UnmovedShards,
}

/// One callback HTTP attempt per acquisition. Cancellation drops the permit;
/// an old permit cannot release a replacement generation's admission.
#[derive(Debug)]
pub(crate) struct CallbackAttemptPermit {
    key: (RunKey, usize, u64),
    in_flight: Arc<Mutex<HashSet<(RunKey, usize, u64)>>>,
}

impl Drop for CallbackAttemptPermit {
    fn drop(&mut self) {
        self.in_flight
            .lock()
            .expect("callback admission lock poisoned")
            .remove(&self.key);
    }
}

impl Default for CompletionCallbackTrackingState {
    fn default() -> Self {
        Self::with_run_capacity(crate::LaneConfig::default().cache_max_entries)
    }
}

impl CompletionCallbackTrackingState {
    pub(crate) fn attachment_index(&self, key: RunKey) -> AttachmentIndex {
        self.attachments
            .lock()
            .expect("callback attachment lock poisoned")
            .index(key)
    }

    pub(crate) fn with_run_capacity(capacity: usize) -> Self {
        let wake = crate::deadline_wake::DeadlineWake::default();
        Self {
            attachments: Arc::new(Mutex::new(CallbackAttachments {
                capacity,
                order: VecDeque::new(),
                runs: HashMap::new(),
            })),
            inner: crate::acquisition_tracking::AcquisitionEntries::with_deadlines(
                wake.clone(),
                callback_due_at,
            ),
            wake,
            in_flight: Default::default(),
            shutdown: Default::default(),
            each_shard_tried: Default::default(),
            unmoved: Default::default(),
        }
    }
}

impl CompletionCallbackTrackingState {
    /// Until `each_shard_tried` fires, hold back the callbacks to
    /// [`SYSTEM_CALLBACK_URL`] whose run is on a shard that this node doesn't serve.
    ///
    /// They complete operations of the node's own runs. A starting node takes its
    /// shards one by one, and the refusal for one that is still to come would count as
    /// a failed attempt. A callback held back counts none and uses no place among those
    /// under way. It waits for its own shard and not for all: it stays tracked, so the
    /// scanner's next full pass after that shard's recovery sends it. A shard that can't
    /// be recovered holds it no longer than until each has been tried.
    ///
    /// Only the first call counts. Without one nothing is held back.
    pub fn hold_own_until(&self, each_shard_tried: CancellationToken) {
        let _ = self.each_shard_tried.set(each_shard_tried);
    }
    /// Whether a callback to `url` with `header` is held back now.
    ///
    /// Tokens of early releases name no workflow, so nothing says which shard they
    /// need. They wait until each has been tried.
    pub fn holds(&self, url: &str, header: &BTreeMap<String, String>) -> bool {
        let tried = self.each_shard_tried.get();
        if url != SYSTEM_CALLBACK_URL || tried.is_none_or(CancellationToken::is_cancelled) {
            return false;
        }
        let caller = NexusCompletionToken::of_callback(header)
            .and_then(|token| token.namespace_id.zip(token.workflow_id));
        caller.is_none_or(|(namespace, workflow)| {
            !self.inner.serves(|shards| {
                execution_home_bundle(namespace.0.as_bytes(), workflow.0.as_bytes(), shards)
            })
        })
    }
    /// Keep a callback back until `wait` is over.
    ///
    /// Its entry stays, and from then on costs a look at the set of unmoved
    /// shards in each full pass, but no read. The first pass after the wait
    /// takes it up like any other.
    pub(crate) fn wait_for_upgrade(
        &self,
        run: RunKey,
        index: usize,
        callback: &tokeira_kernel::CompletionCallback,
        wait: UpgradeWait,
    ) {
        self.inner.update(&(run, index), |entry| {
            entry.timing = Some(CompletionCallbackTiming {
                waits: Some(wait),
                ..CompletionCallbackTiming::from(callback)
            });
        });
    }
    /// Whether this node keeps a run's callback back until an upgrade has got
    /// further, because an older node would alter or refuse it for good. The store
    /// holds nothing of it, so only the node that serves the run knows.
    pub fn waits_for_upgrade(&self, run: RunKey, index: usize) -> bool {
        self.inner
            .get(&(run, index))
            .is_some_and(|entry| self.still_waits(&entry))
    }
    fn still_waits(&self, entry: &CompletionCallbackTrackingEntry) -> bool {
        let waits = entry.timing.as_ref().and_then(|timing| timing.waits);
        waits.is_some_and(|wait| self.unmoved.awaits(wait))
    }
    /// Whether a node of 0.9.1 may still serve beside this one. `false` where no upgrade
    /// is known.
    pub fn upgrade_unfinished(&self) -> bool {
        self.unmoved.awaits(UpgradeWait::Finish)
    }
    /// Take up every callback again but those that still wait for the upgrade.
    pub(crate) fn begin_full_pass(&self) {
        self.inner
            .begin_full_pass_where(true, |entry| !self.still_waits(entry));
    }
    /// The shard of a workflow. `None` in a tracker without an owner, which
    /// stands outside a runtime.
    pub(crate) fn home_of(
        &self,
        namespace: NamespaceId,
        workflow: &tokeira_types::WorkflowId,
    ) -> Option<ShardId> {
        let shards = self.inner.shard_count()?;
        Some(execution_home_bundle(
            namespace.0.as_bytes(),
            workflow.0.as_bytes(),
            shards,
        ))
    }
    pub(crate) fn set_owner(&self, owner: Arc<RwLock<ShardOwner>>) {
        self.inner.set_owner(owner);
    }
    pub(crate) fn for_acquisition(&self, acquisition: crate::shard::ShardAcquisition) -> Self {
        Self {
            inner: self.inner.for_acquisition(acquisition),
            ..self.clone()
        }
    }
    pub(crate) fn set_shutdown(&self, shutdown: crate::RuntimeShutdownHandle) {
        let _ = self.shutdown.set(shutdown);
    }
    pub(crate) fn shutdown(&self) -> Option<crate::RuntimeShutdownHandle> {
        self.shutdown.get().cloned()
    }
    pub(crate) fn begin_attempt(
        &self,
        run: RunKey,
        index: usize,
    ) -> Option<(crate::outbound::driver::Attempt, CallbackAttemptPermit)> {
        if self
            .shutdown()
            .is_some_and(|shutdown| shutdown.cancellation_token().is_cancelled())
        {
            return None;
        }
        let tracked = self.inner.tracked(&(run, index))?;
        let attempt = self.inner.outbound_attempt(&tracked)?;
        let key = (run, index, attempt.acquisition.generation);
        let mut pending = self
            .in_flight
            .lock()
            .expect("callback admission lock poisoned");
        if pending.len() >= CALLBACK_ATTEMPTS_AT_ONCE || !pending.insert(key) {
            return None;
        }
        Some((
            attempt,
            CallbackAttemptPermit {
                key,
                in_flight: self.in_flight.clone(),
            },
        ))
    }
    /// Install only for the current acquisition; recovery may install before activation.
    pub fn insert(&self, entry: CompletionCallbackTrackingEntry) {
        self.inner
            .insert((entry.run_key, entry.callback_index), entry.shard_id, entry);
    }
    /// Stop tracking after the authoritative transition has resolved this key.
    pub fn remove(&self, run_key: RunKey, callback_index: usize) {
        self.inner.remove(&(run_key, callback_index));
    }
    /// Purge the departing home under the ownership lock, before a replacement can install.
    pub fn remove_all_for_shard(&self, shard_id: ShardId) {
        self.inner.retain(|_, entry| entry.shard_id != shard_id);
    }
    /// Snapshot values for inspection; scanners additionally validate acquisition and revision.
    pub fn snapshot(&self) -> Vec<CompletionCallbackTrackingEntry> {
        self.inner
            .snapshot(None)
            .into_iter()
            .map(|entry| entry.value)
            .collect()
    }
    /// Snapshot only this execution home's values.
    pub fn snapshot_for_shard(&self, shard_id: ShardId) -> Vec<CompletionCallbackTrackingEntry> {
        self.inner
            .snapshot(Some(shard_id))
            .into_iter()
            .map(|entry| entry.value)
            .collect()
    }
    /// Forget all entries after the run's physical deletion.
    pub fn remove_all_for_run(&self, run_key: RunKey) {
        self.inner.retain(|(key, _), _| *key != run_key);
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NexusTimeoutScannerConfig {
    pub scan_interval: tokio::time::Duration,
    pub max_timeouts_per_scan: usize,
}

impl Default for NexusTimeoutScannerConfig {
    fn default() -> Self {
        Self {
            scan_interval: tokio::time::Duration::from_secs(1),
            max_timeouts_per_scan: 100,
        }
    }
}

/// Cadence + per-tick bound for the completion-callback retry scanner (mirrors
/// [`NexusTimeoutScannerConfig`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompletionCallbackScannerConfig {
    pub scan_interval: tokio::time::Duration,
    pub max_per_scan: usize,
}

impl Default for CompletionCallbackScannerConfig {
    fn default() -> Self {
        Self {
            scan_interval: tokio::time::Duration::from_secs(1),
            max_per_scan: 100,
        }
    }
}

/// Runtime-side completion-delivery knobs (a runtime-local mirror of
/// `tokeira_config::NexusCompletionConfig`; the kernel stays config-free and the
/// runtime crate does not depend on `tokeira-config`). `tokeirad` copies the policy
/// values into this when constructing the runtime; tests use [`Default`].
#[derive(Clone, Debug, PartialEq)]
pub struct NexusCompletionRuntimeConfig {
    /// The address `temporal://system` resolves to when a callback fires (the local
    /// `/nexus/callback` listener).
    pub system_callback_url: String,
    /// Public frontend template for external starts. The system listener is
    /// local to this node and cannot serve as a fallback for remote handlers.
    pub callback_url_template: Option<String>,
    /// First retry backoff interval.
    pub retry_initial_interval: Duration,
    /// Cap on the backoff interval.
    pub retry_max_interval: Duration,
    /// Per-attempt backoff multiplier.
    pub retry_backoff_coefficient: f64,
    /// Max delivery attempts; `0` = unbounded (v1.32.0 `NoInterval` semantics).
    pub retry_max_attempts: u32,
}

impl Default for NexusCompletionRuntimeConfig {
    fn default() -> Self {
        // Mirrors tokeira_config::NexusCompletionConfig defaults (async-completion Wave 0):
        // 1s initial / 1h max / 2.0 coefficient, unbounded attempts.
        Self {
            system_callback_url: "http://127.0.0.1:7253".to_string(),
            callback_url_template: None,
            retry_initial_interval: Duration::seconds(1),
            retry_max_interval: Duration::hours(1),
            retry_backoff_coefficient: 2.0,
            retry_max_attempts: 0,
        }
    }
}

/// Bundle of the completion-delivery dependencies the runtime threads from its
/// constructors to the publisher + the completion-callback scanner: the outbound
/// client, the delivery/backoff config, and the scanner cadence. Defaults to a
/// non-delivering [`NoopNexusCompletionClient`] so the many `TokeiraRuntime::new`
/// call sites (and tests that don't exercise delivery) need no changes; `tokeirad`
/// injects the real [`HttpNexusCompletionClient`](crate::nexus_http::HttpNexusCompletionClient).
#[derive(Clone)]
pub struct NexusCompletionDeps {
    pub client: Arc<dyn NexusCompletionClient>,
    pub config: NexusCompletionRuntimeConfig,
    pub scanner: CompletionCallbackScannerConfig,
}

// Manual impl: composed of trait objects with no `Debug` bound.
impl std::fmt::Debug for NexusCompletionDeps {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NexusCompletionDeps")
            .finish_non_exhaustive()
    }
}

impl Default for NexusCompletionDeps {
    fn default() -> Self {
        Self {
            client: Arc::new(NoopNexusCompletionClient),
            config: NexusCompletionRuntimeConfig::default(),
            scanner: CompletionCallbackScannerConfig::default(),
        }
    }
}

/// Next backoff delay for a completion-callback retry: `initial * coefficient^(attempt-1)`,
/// capped at `max_interval`, then jittered. `attempt` is the 1-based number of the attempt
/// that just failed (so the first failure backs off by ~`initial`). `jitter_seed` is a
/// per-callback value (derived from the run key + callback index) that de-correlates
/// different callbacks' retries. The kernel performs no backoff math (`command.rs`
/// `CallbackAttemptOutcome` doc); the runtime computes this and passes `next_attempt_at`
/// into `CompletionCallbackAttempted`.
///
/// Jitter: the interval is scaled by a factor in `[0.8, 1.0)`, mirroring v1.32.0's
/// `addJitter` (`nextInterval*0.8 + rand(0..0.2*nextInterval)`,
/// `common/backoff/retrypolicy.go:178-185 @ v1.32.0`) — same anti-synchronized-retry-storm
/// goal. The factor is **deterministic** (a hash of `(jitter_seed, attempt)`), not random:
/// tokeira has no `rand` dependency and a deterministic, sleep-free-testable scanner is
/// preferred; different callbacks still de-correlate via distinct seeds. Mechanism
/// deviation only (no randomness), not a goal or wire-contract deviation.
///
/// The result is floored at a strictly positive minimum so the scanner can never hot-loop
/// on a zero/negative deadline (v1.32.0 stops retrying on a non-positive interval,
/// `retrypolicy.go:154-170 @ v1.32.0`; tokeira returns a plain `Duration`, so a
/// misconfigured non-positive `initial` degrades to retrying at the floor). Under the
/// validated config (`tokeira_config::NexusCompletionConfig`: `initial > 0`,
/// `coefficient >= 1.0`, `max >= initial`) the floor is a no-op.
pub fn nexus_completion_backoff(
    config: &NexusCompletionRuntimeConfig,
    attempt: u32,
    jitter_seed: u64,
) -> Duration {
    use std::hash::{Hash, Hasher};

    let exp = attempt.saturating_sub(1) as f64;
    let secs =
        config.retry_initial_interval.as_seconds_f64() * config.retry_backoff_coefficient.powf(exp);
    let capped = secs.min(config.retry_max_interval.as_seconds_f64());

    // Deterministic jitter factor in [0.8, 1.0) from a hash of (seed, attempt).
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    jitter_seed.hash(&mut hasher);
    attempt.hash(&mut hasher);
    let frac = (hasher.finish() >> 11) as f64 / ((1u64 << 53) as f64); // [0, 1)
    let jittered = capped * (0.8 + 0.2 * frac);

    // Hard positive floor: a degenerate (non-positive) config must not yield a zero
    // deadline that hot-loops the scanner.
    Duration::saturating_seconds_f64(jittered.max(0.001))
}

/// Decide which Nexus timeout, if any, the live operation has breached at `now`.
///
/// The three timers use the committed event times
/// (`components/nexusoperations/statemachine.go:144-167 @ v1.32.0`).
/// Schedule-to-close runs from scheduling in every state. Schedule-to-start
/// shares that anchor and applies until start. Start-to-close runs from the
/// started event. Any run timeout default is already in history, so zero
/// or absence disables the timer here. When several deadlines have passed,
/// report the earliest, with schedule-to-close first on a tie.
pub fn evaluate_nexus_timeout(
    op: &PendingNexusOperation,
    now: OffsetDateTime,
) -> Option<NexusTimeoutType> {
    let mut fired: Option<(OffsetDateTime, NexusTimeoutType)> = None;
    let mut consider = |deadline: OffsetDateTime, kind: NexusTimeoutType| {
        if now >= deadline {
            match fired {
                Some((existing, _)) if existing <= deadline => {}
                _ => fired = Some((deadline, kind)),
            }
        }
    };

    if let Some(timeout) = op.schedule_to_close_timeout
        && !timeout.is_zero()
    {
        consider(
            deadline_after(op.scheduled_at, timeout),
            NexusTimeoutType::ScheduleToClose,
        );
    }
    if !op.started
        && let Some(timeout) = op.schedule_to_start_timeout
        && !timeout.is_zero()
    {
        consider(
            deadline_after(op.scheduled_at, timeout),
            NexusTimeoutType::ScheduleToStart,
        );
    }
    if let Some(started_at) = op.started_at
        && let Some(timeout) = op.start_to_close_timeout
        && !timeout.is_zero()
    {
        consider(
            deadline_after(started_at, timeout),
            NexusTimeoutType::StartToClose,
        );
    }

    fired.map(|(_, kind)| kind)
}

/// Evaluate the watched Nexus operations once and resolve any that have timed
/// out, capped at `max_timeouts_per_scan`.
///
/// Only due or full-pass refresh entries are selected, in deadline order. Failed
/// attempts wait for reconciliation; capped unattempted work continues immediately.
/// Each selected run is reloaded from `repo` because the live `PendingNexusOperation`
/// is the authority for the current timeouts, the started anchor, and whether the
/// operation still exists (mirrors the activity scanner). An entry whose run is
/// absent, or whose operation is no longer pending, is dropped (it resolved by
/// another path); a load error is transient and leaves the entry for the next scan.
pub(crate) async fn scan_nexus_timeouts_at<R>(
    repo: &R,
    tracking: &NexusTimeoutTrackingState,
    shard_id: Option<ShardId>,
    lanes: &[LaneHandle],
    lane_count: usize,
    config: &NexusTimeoutScannerConfig,
    now: OffsetDateTime,
) where
    R: RunRepository + 'static,
{
    let mut entries = tracking.inner.select_active(shard_id, |entry| {
        entry.refresh_pending
            || (entry.deadline_pending
                && nexus_timeout_due_at(&entry.value).is_some_and(|due| due <= now))
    });
    entries.sort_by_key(|entry| {
        (
            nexus_timeout_due_at(&entry.value),
            entry.value.run_key,
            entry.value.operation_id.clone(),
        )
    });
    let mut submitted = 0usize;

    for tracked in entries {
        if !tracking.inner.active(&tracked) {
            continue;
        }
        let entry = tracked.value.clone();
        if submitted >= config.max_timeouts_per_scan {
            break;
        }

        let key = (entry.run_key, entry.operation_id.clone());
        if !tracking.inner.mark_attempted(&key, &tracked) {
            continue;
        }
        let state = match repo.load_run(entry.run_key).await {
            Ok(LoadedRun::Existing(state)) => state,
            Ok(LoadedRun::Absent) => {
                tracking
                    .inner
                    .remove_submitted(&(entry.run_key, entry.operation_id.clone()), &tracked);
                continue;
            }
            Err(error) => {
                tracing::warn!(
                    ?error,
                    run_key = ?entry.run_key,
                    operation_id = entry.operation_id,
                    "nexus timeout scanner failed to load run"
                );
                continue;
            }
        };

        if !tracking.inner.active(&tracked) {
            continue;
        }
        let Some(operation) = state.pending_nexus_operations.get(&entry.operation_id) else {
            tracking
                .inner
                .remove_submitted(&(entry.run_key, entry.operation_id.clone()), &tracked);
            continue;
        };

        tracking
            .inner
            .refresh_scanned(&key, &tracked, now, |entry| {
                entry.timeouts = Some(NexusTimeouts::from(operation));
                entry.scheduled_at = operation.scheduled_at;
            });
        let Some(timeout_type) = evaluate_nexus_timeout(operation, now) else {
            continue;
        };

        runtime_metrics::record_scanner_dispatched(
            "nexus_timeout",
            shard_id.map(|s| s.0).unwrap_or(0),
        );
        let lane = pick_lane_for_run_key(lanes, lane_count, entry.run_key).clone();
        let result = lane
            .submit(
                entry.run_key,
                Command::NexusOperationResolved(NexusOperationResolvedRequest {
                    expected_attempt: None,
                    operation_id: entry.operation_id.clone(),
                    scheduled_event_id: entry.scheduled_event_id,
                    resolution: NexusResolution::TimedOut { timeout_type },
                    now,
                }),
            )
            .await
            .map(|_| ());

        match result {
            Ok(()) => tracking
                .inner
                .remove_submitted(&(entry.run_key, entry.operation_id.clone()), &tracked),
            Err(error) => {
                // Kernel rejection means the operation already resolved or advanced
                // past the state this timeout was computed against, so the entry is
                // stale: drop it. Other errors are transient and keep the entry.
                if error.downcast_ref::<crate::KernelRejected>().is_some() {
                    tracing::debug!(
                        ?error,
                        run_key = ?entry.run_key,
                        operation_id = entry.operation_id,
                        "nexus timeout scanner timeout rejected by kernel"
                    );
                    tracking
                        .inner
                        .remove_submitted(&(entry.run_key, entry.operation_id.clone()), &tracked);
                } else {
                    tracing::warn!(
                        ?error,
                        run_key = ?entry.run_key,
                        operation_id = entry.operation_id,
                        "nexus timeout scanner failed to submit timeout"
                    );
                }
            }
        }
        submitted += 1;
    }
}

pub(crate) async fn run_nexus_timeout_scanner<R>(
    repo: Arc<R>,
    tracking: NexusTimeoutTrackingState,
    lanes: Vec<LaneHandle>,
    lane_count: usize,
    shard_owner: Arc<RwLock<ShardOwner>>,
    config: NexusTimeoutScannerConfig,
    cancel: CancellationToken,
    clock: Arc<dyn Clock>,
) where
    R: RunRepository + 'static,
{
    let mut full = crate::deadline_wake::FullPass::new(config.scan_interval, clock.now());
    loop {
        let now = clock.now();
        let revision = tracking.wake.begin_plan();
        let delay = tracking.inner.deadline_delay(now, full.remaining(now));
        let delay = tracking.wake.plan(now, revision, delay);
        tokio::select! {
            _ = cancel.cancelled() => {
                if let Some(broker) = &tracking.broker {
                    let inner = broker.inner.lock().await;
                    for route in inner.outstanding.values() {
                        if let NexusTaskCorrelation::Workflow {
                            authority: Some(delivery), ..
                        } = route {
                            drop(delivery.take_permit());
                        }
                    }
                }
                break;
            },
            _ = tokio::time::sleep(delay) => {},
            _ = tracking.wake.notify.notified() => {}
        }
        let now = clock.now();
        tracking.wake.start_scan(now);
        if full.start(now) {
            tracking.inner.begin_full_pass(true);
            if let Some(broker) = &tracking.broker {
                broker.sweep_deliveries().await;
            }
        }

        let active_shards: Vec<_> = shard_owner
            .read()
            .expect("shard_owner lock poisoned")
            .active_shards()
            .collect();
        for shard_id in active_shards {
            runtime_metrics::record_scanner_tick("nexus_timeout", shard_id.0);
            scan_nexus_timeouts_at(
                repo.as_ref(),
                &tracking,
                Some(shard_id),
                &lanes,
                lane_count,
                &config,
                clock.now(),
            )
            .await;
        }
    }
}

#[cfg(test)]
#[path = "nexus_deadline_tests.rs"]
mod deadline_tests;

#[cfg(test)]
#[path = "nexus_hint_tests.rs"]
mod hint_tests;

#[cfg(test)]
mod tests {
    use base64::Engine as _;
    use proptest::prelude::*;
    use time::OffsetDateTime;
    use tokio::{runtime::Runtime, sync::mpsc};
    use uuid::Uuid;

    use super::*;

    #[test]
    fn nexus_conversion_diagnostic_preserves_whole_characters_and_marks_only_overflow() {
        let exact = "é".repeat(STOP_ERROR_BYTES / 2);
        assert_eq!(nexus_conversion_diagnostic(&exact), exact);
        let long = anyhow!("{exact}界").context("invalid");
        let text = nexus_conversion_diagnostic(&long);
        assert!(text.len() <= STOP_ERROR_BYTES);
        let prefix = text.strip_suffix(STOP_ERROR_MARKER).unwrap();
        assert!(prefix.starts_with("invalid: é"));
        assert!(format!("{long:#}").starts_with(prefix));
        assert!(text.len() >= STOP_ERROR_BYTES - 1);
        assert_eq!(nexus_conversion_diagnostic(&text), text);
    }

    #[test]
    fn nexus_conversion_diagnostic_marks_overflow_even_if_display_ignores_it() {
        let long = "x".repeat(STOP_ERROR_BYTES + 1);
        let error = fmt::from_fn(|f| {
            let _ = f.write_str(&long);
            Ok(())
        });
        let prefix = &long[..STOP_ERROR_BYTES - STOP_ERROR_MARKER.len()];
        assert_eq!(
            nexus_conversion_diagnostic(&error),
            format!("{prefix}{STOP_ERROR_MARKER}")
        );
    }

    #[test]
    fn nexus_conversion_diagnostic_leaves_a_display_error_unmarked() {
        let error = fmt::from_fn(|f| {
            f.write_str("invalid reply")?;
            Err(fmt::Error)
        });
        assert_eq!(nexus_conversion_diagnostic(&error), "invalid reply");
    }

    #[derive(Debug, Serialize, Deserialize, PartialEq)]
    struct LegacyCompletion {
        originator_run_key: RunKey,
        operation_id: String,
        scheduled_event_id: i64,
        request_id: String,
        #[serde(default)]
        endpoint: String,
        #[serde(default)]
        service: String,
        #[serde(default)]
        operation: String,
    }

    #[test]
    fn callback_token_identity_is_compatible_in_both_directions() {
        let old = LegacyCompletion {
            originator_run_key: RunKey::new(),
            operation_id: "id".into(),
            scheduled_event_id: 4,
            request_id: "id".into(),
            endpoint: "external".into(),
            service: "service".into(),
            operation: "op".into(),
        };
        let codec = base64::engine::general_purpose::URL_SAFE;
        let encoded = serde_json::to_string(
            &serde_json::json!({"v":1,"d":codec.encode(serde_json::to_vec(&old).unwrap())}),
        )
        .unwrap();
        let mut token = NexusCompletionToken::decode(&encoded).unwrap();
        assert_eq!((token.namespace_id, &token.workflow_id), (None, &None));
        token.namespace_id = Some(NamespaceId::new());
        token.workflow_id = Some(tokeira_types::WorkflowId("caller".into()));
        let new = token.encode().unwrap();
        assert_eq!(NexusCompletionToken::decode(&new).unwrap(), token);
        let envelope: serde_json::Value = serde_json::from_str(&new).unwrap();
        assert_eq!(envelope["v"], 1);
        let bytes = codec.decode(envelope["d"].as_str().unwrap()).unwrap();
        assert_eq!(
            serde_json::from_slice::<LegacyCompletion>(&bytes).unwrap(),
            old
        );
    }

    #[test]
    fn an_own_callback_is_held_until_its_shard_is_served_or_each_was_tried() {
        const SHARDS: u32 = 4;
        let (namespace, workflow) = (NamespaceId::new(), "caller");
        let mut token = NexusCompletionToken {
            namespace_id: Some(namespace),
            workflow_id: Some(tokeira_types::WorkflowId(workflow.into())),
            originator_run_key: RunKey::new(),
            operation_id: "id".into(),
            scheduled_event_id: 4,
            request_id: "id".into(),
            endpoint: "endpoint".into(),
            service: "service".into(),
            operation: "op".into(),
        };
        // A header's name has no case.
        let header = |token: String| {
            let name = TEMPORAL_CALLBACK_TOKEN_HEADER.to_ascii_lowercase();
            BTreeMap::from([(name, token)])
        };
        let of_caller = header(token.encode().unwrap());
        token.workflow_id = None;
        let homeless = [
            header(token.encode().unwrap()),
            header("?".into()),
            BTreeMap::new(),
        ];
        let home = execution_home_bundle(namespace.0.as_bytes(), workflow.as_bytes(), SHARDS);

        let tracking = CompletionCallbackTrackingState::with_run_capacity(1);
        let owner = Arc::new(RwLock::new(ShardOwner::new(SHARDS)));
        tracking.set_owner(Arc::clone(&owner));
        assert!(!tracking.holds(SYSTEM_CALLBACK_URL, &of_caller));
        let each_shard_tried = CancellationToken::new();
        tracking.hold_own_until(each_shard_tried.clone());

        let recover = |shard| {
            let mut owner = owner.write().unwrap();
            owner.record_acquired(shard, tokeira_types::ShardEpoch::ZERO);
            owner.mark_active(shard);
        };
        assert!(!tracking.holds("http://elsewhere", &of_caller));
        for shard in (0..SHARDS).map(ShardId).filter(|shard| *shard != home) {
            recover(shard);
            assert!(tracking.holds(SYSTEM_CALLBACK_URL, &of_caller));
        }
        recover(home);
        assert!(!tracking.holds(SYSTEM_CALLBACK_URL, &of_caller));
        for header in &homeless {
            assert!(tracking.holds(SYSTEM_CALLBACK_URL, header), "{header:?}");
        }

        owner.write().unwrap().remove(home);
        assert!(tracking.holds(SYSTEM_CALLBACK_URL, &of_caller));
        each_shard_tried.cancel();
        for header in homeless.iter().chain([&of_caller]) {
            assert!(!tracking.holds(SYSTEM_CALLBACK_URL, header), "{header:?}");
        }
    }

    #[tokio::test]
    async fn callback_index_shares_a_recovery_pass_and_bounds_retained_runs() {
        let tracking = CompletionCallbackTrackingState::with_run_capacity(1);
        let key = RunKey::new();
        let first = tracking.attachment_index(key);
        let second = tracking.clone().attachment_index(key);
        assert!(Arc::ptr_eq(&first, &second));
        let reads = std::sync::atomic::AtomicUsize::new(0);
        for _ in 0..4 {
            tracking
                .attachment_index(key)
                .get_or_init(|| async {
                    reads.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    vec![None]
                })
                .await;
            assert_eq!(reads.load(std::sync::atomic::Ordering::Relaxed), 1);
        }
        tracking.attachment_index(RunKey::new());
        assert!(tracking.attachment_index(key).get().is_none());
    }

    fn versioned_key(
        namespace_id: NamespaceId,
        task_queue: &TaskQueueName,
        deployment: &str,
        build_id: &str,
    ) -> NexusQueueKey {
        NexusQueueKey {
            namespace_id,
            task_queue: task_queue.clone(),
            deployment: Some(DeploymentId(deployment.to_owned())),
            build_id: Some(BuildId(build_id.to_owned())),
        }
    }

    fn cancel_request(operation_id: &str) -> NexusTaskRequest {
        NexusTaskRequest::CancelOperation {
            endpoint: "endpoint".to_owned(),
            service: "service".to_owned(),
            operation: "cancel".to_owned(),
            operation_id: operation_id.to_owned(),
            operation_token: "operation-token".to_owned(),
        }
    }

    #[tokio::test]
    async fn queued_route_cleanup_selects_the_run_and_schedule_even_with_a_reused_id() {
        let broker = NexusTaskBroker::default();
        let ns = NamespaceId::new();
        let queue = TaskQueueName("q".into());
        let run = RunKey::new();
        let other = RunKey::new();
        for (owner, event) in [(run, 1), (run, 2), (other, 1)] {
            broker
                .publish_workflow(
                    ns,
                    queue.clone(),
                    owner,
                    "reused".into(),
                    event,
                    Default::default(),
                    cancel_request("reused"),
                )
                .await;
        }
        broker.remove_operation(run, 1).await;
        assert_eq!(broker.route_counts().await, (2, 2));
        let polled = broker
            .poll(ns, queue.clone(), std::time::Duration::ZERO)
            .await
            .unwrap();
        broker.remove_run(run).await;
        assert_eq!(broker.route_counts().await, (2, 1));
        broker.remove_run(other).await;
        assert_eq!(broker.route_counts().await, (1, 0));
        assert!(
            matches!(broker.consume(&polled.token.task_id).await,Some(NexusTaskCorrelation::Workflow {run_key,scheduled_event_id:2,..}) if run_key == run)
        );
        assert!(broker.inner.lock().await.queued.is_empty());
        assert_eq!(broker.route_counts().await, (0, 0));
    }

    #[test]
    fn worker_duration_precision_and_units_match_go() {
        for (value, nanos) in [
            ("1.001ms", 1_001_000),
            ("0.29s", 290_000_000),
            ("0.00000000001h", 36),
            ("-9223372036854775808ns", i64::MIN),
            ("+1m.5s1µs1ns", 60_500_001_001),
        ] {
            assert_eq!(
                operation_header_duration(value),
                Some(Duration::nanoseconds(nanos))
            );
        }
        assert!(operation_header_duration("9223372036854775808ns").is_none());
        for (nanos, expected) in [
            (0, "0s"),
            (17, "17ns"),
            (1_234, "1.234µs"),
            (1_000_010, "1.00001ms"),
            (1_000_000_009, "1.000000009s"),
            (9_000_000_000, "9s"),
        ] {
            let mut headers = BTreeMap::new();
            worker_headers(
                &mut headers,
                &cancel_request("op"),
                std::time::Duration::ZERO,
                std::time::Duration::from_nanos(nanos),
            );
            assert_eq!(headers["request-timeout"], expected);
            assert_eq!(headers["Request-Timeout"], expected);
        }
    }

    #[test]
    fn worker_headers_subtract_queue_time_and_keep_unparseable_overrides() {
        for (caller, expected) in [
            ("1m2.5s", "62000ms"),
            ("9000ms", "8500ms"),
            ("", ""),
            ("other", "other"),
            ("999999999999999h", "999999999999999h"),
        ] {
            let mut headers = BTreeMap::from([
                ("x-tenant".into(), "acme".into()),
                ("operation-timeout".into(), caller.to_owned()),
                ("x-forwarded-for".into(), "internal".into()),
            ]);
            worker_headers(
                &mut headers,
                &cancel_request("op"),
                std::time::Duration::from_millis(500),
                std::time::Duration::from_millis(1250),
            );
            assert_eq!(headers["operation-timeout"], expected);
            assert_eq!(headers["request-timeout"], "1.25s");
            assert_eq!(headers["Request-Timeout"], "1.25s");
            assert_eq!(headers["x-tenant"], "acme");
            assert!(!headers.contains_key("x-forwarded-for"));
        }
    }

    async fn await_nexus_waiter(broker: &NexusTaskBroker, key: &NexusQueueKey) {
        loop {
            if broker
                .waiters
                .lock()
                .expect("Nexus waiter-count lock poisoned")
                .get(key)
                .copied()
                .unwrap_or(0)
                > 0
            {
                return;
            }
            tokio::task::yield_now().await;
        }
    }

    // Nexus tasks added faster than they are dispatched add a poller; a poll
    // that waited a second or more drops one.
    #[tokio::test(start_paused = true)]
    async fn nexus_poller_scaling_follows_rates_and_waits() {
        let namespace_id = NamespaceId::new();
        let task_queue = TaskQueueName("nexus-scaling".to_owned());
        let key = NexusQueueKey::unversioned(namespace_id, task_queue.clone());
        let broker = NexusTaskBroker::default();
        for n in 0..3 {
            broker
                .publish(
                    namespace_id,
                    task_queue.clone(),
                    NexusTask {
                        header: Default::default(),
                        token: NexusTaskToken {
                            namespace_id: namespace_id.0.to_string(),
                            task_queue: task_queue.0.clone(),
                            task_id: format!("task-{n}"),
                        },
                        request: cancel_request(&format!("operation-{n}")),
                        origin: key.worker_task_origin(),
                    },
                )
                .await;
        }
        tokio::time::advance(tokio::time::Duration::from_millis(10)).await;
        let poll_started = tokio::time::Instant::now();
        let (task, matched) = crate::scope_poll_match(
            None,
            broker.poll_versioned_for_worker(
                key.clone(),
                &WorkerIdentity(String::new()),
                tokio::time::Duration::ZERO,
            ),
        )
        .await;
        assert!(task.is_some());
        let matched = matched.expect("the take records its match");
        assert_eq!(matched.backlog, crate::MatchBacklog::default());
        assert_eq!(
            broker
                .poller_scaling_decision(&key, &matched, poll_started, 1)
                .await,
            Some(1)
        );
        assert_eq!(
            broker
                .poller_scaling_decision(
                    &key,
                    &matched,
                    poll_started - crate::poller_scaling::SCALING_WAIT_TIME,
                    1,
                )
                .await,
            Some(-1)
        );
    }

    /// A broker, and the queue on which it publishes calls with a budget of ten seconds.
    #[derive(Default)]
    struct Calls {
        broker: NexusTaskBroker,
        namespace_id: NamespaceId,
    }

    impl Calls {
        fn task_queue() -> TaskQueueName {
            TaskQueueName("nexus".to_owned())
        }

        async fn publish(
            &self,
            request: NexusTaskRequest,
        ) -> Result<(String, tokio::time::Instant)> {
            self.publish_if(request, || true).await
        }

        async fn publish_if(
            &self,
            request: NexusTaskRequest,
            is_wanted: impl FnOnce() -> bool,
        ) -> Result<(String, tokio::time::Instant)> {
            self.broker
                .publish_call(
                    self.namespace_id,
                    Self::task_queue(),
                    RunKey::new(),
                    "operation".to_owned(),
                    7,
                    Default::default(),
                    request,
                    BTreeMap::from([("tenant".to_owned(), "acme".to_owned())]),
                    std::time::Duration::from_secs(10),
                    || match is_wanted() {
                        true => Ok(()),
                        false => bail!("nobody wants it any more"),
                    },
                )
                .await
        }

        async fn publish_cancel(&self) -> (String, tokio::time::Instant) {
            let published = self.publish(cancel_request("operation")).await;
            published.expect("published")
        }

        async fn poll(&self) -> Option<NexusTask> {
            let no_wait = tokio::time::Duration::ZERO;
            let poll = self
                .broker
                .poll(self.namespace_id, Self::task_queue(), no_wait);
            poll.await
        }
    }

    // The worker gets what is left of the caller's budget less matching's second,
    // and neither a waiting nor a taken call can be answered once it is withdrawn.
    #[tokio::test(start_paused = true)]
    async fn a_published_call_has_the_caller_s_budget_and_can_be_withdrawn() {
        let calls = Calls::default();
        let broker = &calls.broker;
        let began = tokio::time::Instant::now();
        let (taken, ends) = calls.publish_cancel().await;
        assert_eq!(ends - began, std::time::Duration::from_secs(9));
        tokio::time::advance(std::time::Duration::from_secs(2)).await;
        let task = calls.poll().await.expect("the call waits for a worker");
        assert_eq!(task.token.task_id, taken);
        assert_eq!(task.header["tenant"], "acme");
        assert_eq!(task.header["request-timeout"], "7s");
        assert!(matches!(
            broker.correlation(&taken).await,
            Some(NexusTaskCorrelation::Workflow {
                scheduled_event_id: 7,
                task_kind: NexusWorkflowTaskKind::CancelOperation,
                ..
            })
        ));
        assert!(broker.withdraw_call(&taken).await);
        assert!(broker.correlation(&taken).await.is_none());

        let (waiting, _) = calls.publish_cancel().await;
        assert!(broker.withdraw_call(&waiting).await);
        assert!(calls.poll().await.is_none());
        assert_eq!(broker.route_counts().await, (0, 0));
        assert!(broker.inner.lock().await.call_ends.is_empty());
    }

    // The run can close while its call waits for the broker.
    #[tokio::test]
    async fn a_call_that_nobody_wants_any_more_is_not_published() {
        let calls = Calls::default();
        let wanted = std::cell::Cell::new(true);
        let busy = calls.broker.inner.lock().await;
        let publish = calls.publish_if(cancel_request("operation"), || wanted.get());
        let close = async {
            wanted.set(false);
            drop(busy);
        };
        let (published, ()) = tokio::join!(biased; publish, close);
        assert!(published.is_err());
        assert!(calls.poll().await.is_none());
        assert_eq!(calls.broker.route_counts().await, (0, 0));
        assert!(calls.broker.inner.lock().await.call_ends.is_empty());
    }

    // The caller may come late to take the call back. Until then nobody else may get it.
    #[tokio::test(start_paused = true)]
    async fn a_call_past_its_time_is_neither_handed_out_nor_answered() {
        let calls = Calls::default();
        let broker = &calls.broker;
        let (waiting, ends) = calls.publish_cancel().await;
        tokio::time::advance(ends - tokio::time::Instant::now()).await;
        assert!(calls.poll().await.is_none());
        assert!(broker.withdraw_call(&waiting).await);

        let (taken, ends) = calls.publish_cancel().await;
        assert!(calls.poll().await.is_some());
        tokio::time::advance(ends - tokio::time::Instant::now()).await;
        assert!(broker.consume(&taken).await.is_none());
        assert!(broker.withdraw_call(&taken).await);
        assert_eq!(broker.route_counts().await, (0, 0));
    }

    #[tokio::test(start_paused = true)]
    async fn either_the_answer_or_the_withdrawal_decides_a_call() {
        let calls = Calls::default();
        let broker = &calls.broker;
        for answer_first in [true, false] {
            let (task_id, ends) = calls.publish_cancel().await;
            assert!(calls.poll().await.is_some());
            let last_moment = ends - std::time::Duration::from_millis(1);
            tokio::time::advance(last_moment - tokio::time::Instant::now()).await;
            if answer_first {
                assert!(broker.consume(&task_id).await.is_some());
                assert!(!broker.withdraw_call(&task_id).await);
            } else {
                assert!(broker.withdraw_call(&task_id).await);
                assert!(broker.consume(&task_id).await.is_none());
            }
        }
    }

    // The end of a run or of an operation takes the calls that still wait. Nobody has
    // answered them, and yet there is nothing to take back.
    #[tokio::test(start_paused = true)]
    async fn a_call_that_went_with_its_run_or_operation_is_not_withdrawn() {
        let calls = Calls::default();
        let broker = &calls.broker;
        for whole_run in [true, false] {
            let (gone, _) = calls.publish_cancel().await;
            let Some(NexusTaskCorrelation::Workflow { run_key, .. }) =
                broker.correlation(&gone).await
            else {
                panic!("the call has a route");
            };
            if whole_run {
                broker.remove_run(run_key).await;
            } else {
                broker.remove_operation(run_key, 7).await;
            }
            assert!(!broker.withdraw_call(&gone).await, "{whole_run}");
            assert!(calls.poll().await.is_none());
            assert_eq!(broker.route_counts().await, (0, 0));
        }
    }

    // No worker can know the ID yet, but the queue and the routes have to agree.
    #[tokio::test(start_paused = true)]
    async fn an_answer_to_a_waiting_call_takes_it_out_of_the_queue() {
        let calls = Calls::default();
        let broker = &calls.broker;
        let (answered, _) = calls.publish_cancel().await;
        let (waiting, _) = calls.publish_cancel().await;
        assert!(broker.consume(&answered).await.is_some());
        assert_eq!(broker.route_counts().await, (1, 1));
        let task = calls.poll().await.expect("the other call");
        assert_eq!(task.token.task_id, waiting);
        assert!(calls.poll().await.is_none());
    }

    #[tokio::test]
    async fn a_relayed_request_is_not_published_as_a_call() {
        let calls = Calls::default();
        let at = OffsetDateTime::UNIX_EPOCH;
        let http = NexusTaskRequest::Http(NexusHttpTaskRequest {
            header: BTreeMap::new(),
            scheduled_time: at,
            temporal_failure_responses: false,
            endpoint: String::new(),
            dispatch_deadline: at,
            variant: NexusHttpTaskRequestVariant::CancelOperation {
                service: "service".to_owned(),
                operation: "cancel".to_owned(),
                operation_id: "operation".to_owned(),
                operation_token: "operation-token".to_owned(),
            },
        });
        let from_another_node = NexusTaskRequest::Relayed {
            request: Default::default(),
            deadline: at,
        };
        for request in [http, from_another_node] {
            assert!(calls.publish(request).await.is_err());
            assert_eq!(calls.broker.route_counts().await, (0, 0));
        }
    }

    #[tokio::test]
    async fn versioned_nexus_publication_is_isolated_and_observed_after_waiter_lookup() {
        let namespace_id = NamespaceId::new();
        let task_queue = TaskQueueName("nexus".to_owned());
        let key = versioned_key(namespace_id, &task_queue, "payments", "build-a");
        let other = versioned_key(namespace_id, &task_queue, "payments", "build-b");
        let broker = NexusTaskBroker::default();
        let (sender, mut receiver) = mpsc::channel(2);
        broker.set_demand_observation_sink(Arc::new(crate::ChannelDemandObservationSink::new(
            sender,
        )));

        let poll = {
            let broker = broker.clone();
            let key = key.clone();
            tokio::spawn(async move {
                broker
                    .poll_versioned(key, tokio::time::Duration::from_secs(5))
                    .await
            })
        };
        await_nexus_waiter(&broker, &key).await;
        broker
            .publish_workflow_versioned(
                key.clone(),
                RunKey::new(),
                "operation".to_owned(),
                7,
                Default::default(),
                cancel_request("operation"),
            )
            .await;

        assert!(
            broker
                .poll_versioned(other, tokio::time::Duration::ZERO)
                .await
                .is_none()
        );
        let task = poll.await.expect("poll task").expect("versioned task");
        assert_eq!(task.token.namespace_id, namespace_id.0.to_string());
        assert_eq!(task.token.task_queue, task_queue.0);
        assert_eq!(
            receiver.try_recv().expect("Nexus observation"),
            crate::DemandObservation {
                namespace_id,
                task_queue,
                task_type: WorkerComputeTaskType::Nexus,
                deployment_name: DeploymentId("payments".to_owned()),
                build_id: BuildId("build-a".to_owned()),
                match_kind: crate::DemandMatchKind::Sync,
            }
        );
    }

    #[tokio::test]
    async fn denied_nexus_worker_is_woken_and_cannot_take_future_work() {
        let namespace_id = NamespaceId::new();
        let task_queue = TaskQueueName("nexus".to_owned());
        let key = versioned_key(namespace_id, &task_queue, "payments", "build-a");
        let denied_worker = WorkerIdentity("worker-a".to_owned());
        let broker = NexusTaskBroker::default();

        let poll = {
            let broker = broker.clone();
            let key = key.clone();
            let worker = denied_worker.clone();
            tokio::spawn(async move {
                broker
                    .poll_versioned_for_worker(key, &worker, tokio::time::Duration::from_secs(60))
                    .await
            })
        };
        await_nexus_waiter(&broker, &key).await;
        broker
            .deny_worker(namespace_id, task_queue.clone(), denied_worker.clone())
            .await;

        let cancelled = tokio::time::timeout(tokio::time::Duration::from_secs(1), poll)
            .await
            .expect("shutdown must wake the parked Nexus poll")
            .expect("poll task");
        assert!(cancelled.is_none());

        broker
            .publish_workflow_versioned(
                key.clone(),
                RunKey::new(),
                "operation".to_owned(),
                7,
                Default::default(),
                cancel_request("operation"),
            )
            .await;
        assert!(
            broker
                .poll_versioned_for_worker(
                    key.clone(),
                    &denied_worker,
                    tokio::time::Duration::ZERO,
                )
                .await
                .is_none()
        );
        assert!(
            broker
                .poll_versioned_for_worker(
                    key,
                    &WorkerIdentity("worker-b".to_owned()),
                    tokio::time::Duration::ZERO,
                )
                .await
                .is_some()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn nexus_zero_rate_blocks_and_live_unset_releases_ready_work() {
        let broker = NexusTaskBroker::default();
        let repository = Arc::new(tokeira_storage::InMemoryStore::default());
        let store = Arc::new(crate::RepositoryBackedTaskQueueConfigStore::new(repository));
        store.hydrate().await.expect("hydrate durable policy");
        broker.set_task_queue_config_store(store.clone());
        let namespace_id = NamespaceId::new();
        let task_queue = TaskQueueName("rate-limited".to_string());
        let key = nexus_config_key(&NexusQueueKey::unversioned(
            namespace_id,
            task_queue.clone(),
        ));
        let metadata = crate::TaskQueueConfigMetadata {
            reason: "test".to_string(),
            update_identity: "test".to_string(),
            update_time: OffsetDateTime::UNIX_EPOCH,
        };
        store
            .apply(
                key.clone(),
                crate::TaskQueueConfigPatch {
                    queue_rate_limit: crate::TaskQueueConfigFieldPatch::Set((
                        Some(0.0),
                        metadata.clone(),
                    )),
                    ..crate::TaskQueueConfigPatch::default()
                },
                1_000,
            )
            .await
            .expect("zero is a valid blocking rate");
        broker
            .publish(
                namespace_id,
                task_queue.clone(),
                NexusTask {
                    header: Default::default(),
                    token: NexusTaskToken {
                        namespace_id: namespace_id.0.to_string(),
                        task_queue: task_queue.0.clone(),
                        task_id: "task".to_string(),
                    },
                    request: NexusTaskRequest::CancelOperation {
                        endpoint: "endpoint".to_string(),
                        service: "service".to_string(),
                        operation: "operation".to_string(),
                        operation_id: "operation-id".to_string(),
                        operation_token: "operation-token".to_string(),
                    },
                    origin: NexusQueueKey::unversioned(namespace_id, task_queue.clone())
                        .worker_task_origin(),
                },
            )
            .await;

        assert!(
            broker
                .poll(
                    namespace_id,
                    task_queue.clone(),
                    tokio::time::Duration::ZERO
                )
                .await
                .is_none()
        );
        tokio::time::advance(tokio::time::Duration::from_secs(1)).await;
        let queue = NexusQueueKey::unversioned(namespace_id, task_queue.clone());
        let rates = broker.rates_by_priority(std::iter::once(queue)).await;
        assert!(rates[0][&3].rate_limiting_active);
        store
            .apply(
                key,
                crate::TaskQueueConfigPatch {
                    queue_rate_limit: crate::TaskQueueConfigFieldPatch::Set((None, metadata)),
                    ..crate::TaskQueueConfigPatch::default()
                },
                1_000,
            )
            .await
            .expect("unset is valid");
        assert!(
            broker
                .poll(namespace_id, task_queue, tokio::time::Duration::ZERO)
                .await
                .is_some()
        );
    }

    // Feature: edge-nexus-task-transport, Property 1: Task token round-trip
    proptest! {
        #[test]
        fn property_task_token_roundtrip(
            namespace in any::<u128>(),
            task_queue in "[a-z0-9_-]{1,24}",
            task_id in "[a-z0-9_-]{1,24}",
        ) {
            let token = NexusTaskToken {
                namespace_id: Uuid::from_u128(namespace).to_string(),
                task_queue,
                task_id,
            };
            let encoded = token.encode().expect("token should encode");
            let decoded = NexusTaskToken::decode(&encoded).expect("token should decode");
            prop_assert_eq!(decoded, token);
        }
    }

    proptest! {
        #[test]
        fn property_nexus_version_isolation_preserves_response_identity(
            namespace_seed in any::<u128>(),
            queue_suffix in "[a-z]{1,8}",
            deployment in "[a-z]{1,8}",
            build_id in "[a-z0-9]{1,8}",
            operation_id in "[a-z0-9_-]{1,16}",
            versioned in any::<bool>(),
        ) {
            // Feature: worker-compute-controller, Property 6: Nexus version isolation preserves response identity
            let rt = Runtime::new().expect("runtime");
            rt.block_on(async move {
                let broker = NexusTaskBroker::default();
                let namespace_id = NamespaceId(Uuid::from_u128(namespace_seed));
                let task_queue = TaskQueueName(format!("queue-{queue_suffix}"));
                let run_key = RunKey::new();
                let key = if versioned {
                    versioned_key(namespace_id, &task_queue, &deployment, &build_id)
                } else {
                    NexusQueueKey::unversioned(namespace_id, task_queue.clone())
                };
                let wrong = if versioned {
                    NexusQueueKey::unversioned(namespace_id, task_queue.clone())
                } else {
                    versioned_key(namespace_id, &task_queue, &deployment, &build_id)
                };
                let expected_origin = key.worker_task_origin();

                broker
                    .publish_workflow_versioned(
                        key.clone(),
                        run_key,
                        operation_id.clone(),
                        11,Default::default(),
                        cancel_request(&operation_id),
                    )
                    .await;
                prop_assert!(
                    broker
                        .poll_versioned(wrong, tokio::time::Duration::ZERO)
                        .await
                        .is_none()
                );
                let task = broker
                    .poll_versioned(key, tokio::time::Duration::ZERO)
                    .await
                    .expect("exact key receives task");
                let encoded = task.token.encode().expect("token encodes");
                let decoded = NexusTaskToken::decode(&encoded).expect("token decodes");
                prop_assert_eq!(decoded.namespace_id, namespace_id.0.to_string());
                prop_assert_eq!(decoded.task_queue, task_queue.0);
                prop_assert_eq!(&decoded.task_id, &task.token.task_id);
                prop_assert_eq!(
                    broker.consume(&decoded.task_id).await,
                    Some(NexusTaskCorrelation::Workflow {
                        authority: None,
                        attempt: Default::default(),
                        run_key,
                        operation_id,
                        scheduled_event_id: 11,
                        task_kind: NexusWorkflowTaskKind::CancelOperation,
                        origin: expected_origin,
                    })
                );
                Ok(())
            })?;
        }
    }

    // Feature: edge-nexus-task-transport, Property 3: Correlation single consumption
    proptest! {
        #[test]
        fn property_correlation_single_consumption(
            namespace_seed in any::<u128>(),
            queue_suffix in "[a-z]{1,8}",
            first_operation in "[a-z0-9_-]{1,16}",
            second_operation in "[a-z0-9_-]{1,16}",
        ) {
            let rt = Runtime::new().expect("runtime");
            rt.block_on(async move {
                let broker = NexusTaskBroker::default();
                let namespace_id = NamespaceId(Uuid::from_u128(namespace_seed));
                let task_queue = TaskQueueName(format!("queue-{queue_suffix}"));
                let first_run = RunKey::new();
                let second_run = RunKey::new();
                let expected_origin =
                    NexusQueueKey::unversioned(namespace_id, task_queue.clone())
                        .worker_task_origin();

                broker
                    .publish_workflow(
                        namespace_id,
                        task_queue.clone(),
                        first_run,
                        first_operation.clone(),
                        1,Default::default(),
                        NexusTaskRequest::CancelOperation {
                            endpoint: "endpoint".to_owned(),
                            service: "svc".to_owned(),
                            operation: "cancel".to_owned(),
                            operation_id: first_operation.clone(),
                            operation_token: "token-a".to_owned(),
                        },
                    )
                    .await;
                broker
                    .publish_workflow(
                        namespace_id,
                        task_queue.clone(),
                        second_run,
                        second_operation.clone(),
                        2,Default::default(),
                        NexusTaskRequest::CancelOperation {
                            endpoint: "endpoint".to_owned(),
                            service: "svc".to_owned(),
                            operation: "cancel".to_owned(),
                            operation_id: second_operation.clone(),
                            operation_token: "token-b".to_owned(),
                        },
                    )
                    .await;

                let first = broker
                    .poll(namespace_id, task_queue.clone(), tokio::time::Duration::ZERO)
                    .await
                    .expect("first task");
                let second = broker
                    .poll(namespace_id, task_queue, tokio::time::Duration::ZERO)
                    .await
                    .expect("second task");

                prop_assert_eq!(
                    broker.consume(&first.token.task_id).await,
                    Some(NexusTaskCorrelation::Workflow {
                        authority: None,
                        attempt: Default::default(),
                        run_key: first_run,
                        operation_id: first_operation,
                        scheduled_event_id: 1,
                        task_kind: NexusWorkflowTaskKind::CancelOperation,
                        origin: expected_origin.clone(),
                    })
                );
                prop_assert_eq!(broker.consume(&first.token.task_id).await, None);
                prop_assert_eq!(
                    broker.consume(&second.token.task_id).await,
                    Some(NexusTaskCorrelation::Workflow {
                        authority: None,
                        attempt: Default::default(),
                        run_key: second_run,
                        operation_id: second_operation,
                        scheduled_event_id: 2,
                        task_kind: NexusWorkflowTaskKind::CancelOperation,
                        origin: expected_origin,
                    })
                );
                Ok(())
            })?;
        }
    }

    // Feature: edge-nexus-task-transport, Property 6: workflow and caller-facing
    // deliveries retain disjoint private result routes behind identical public tokens.
    proptest! {
        #[test]
        fn property_correlation_route_separation(
            namespace_seed in any::<u128>(),
            queue_suffix in "[a-z]{1,8}",
            operation_id in "[a-z0-9_-]{1,16}",
            waiter_id in "[a-z0-9_-]{1,16}",
        ) {
            let rt = Runtime::new().expect("runtime");
            rt.block_on(async move {
                let broker = NexusTaskBroker::default();
                let namespace_id = NamespaceId(Uuid::from_u128(namespace_seed));
                let task_queue = TaskQueueName(format!("queue-{queue_suffix}"));
                let run_key = RunKey::new();
                let expected_origin =
                    NexusQueueKey::unversioned(namespace_id, task_queue.clone())
                        .worker_task_origin();
                broker
                    .publish_workflow(
                        namespace_id,
                        task_queue.clone(),
                        run_key,
                        operation_id.clone(),
                        7,Default::default(),
                        NexusTaskRequest::CancelOperation {
                            endpoint: "endpoint".to_owned(),
                            service: "svc".to_owned(),
                            operation: "cancel".to_owned(),
                            operation_id: operation_id.clone(),
                            operation_token: "workflow-token".to_owned(),
                        },
                    )
                    .await;
                let _http_lease = broker
                    .publish_http(
                        namespace_id,
                        task_queue.clone(),
                        waiter_id.clone(),
                        NexusTaskRequest::CancelOperation {
                            endpoint: "endpoint".to_owned(),
                            service: "svc".to_owned(),
                            operation: "cancel".to_owned(),
                            operation_id: "http-op".to_owned(),
                            operation_token: "http-token".to_owned(),
                        },
                    )
                    .await.unwrap();

                let workflow = broker
                    .poll(namespace_id, task_queue.clone(), tokio::time::Duration::ZERO)
                    .await
                    .expect("workflow task");
                let http = broker
                    .poll(namespace_id, task_queue, tokio::time::Duration::ZERO)
                    .await
                    .expect("HTTP task");
                prop_assert_eq!(
                    broker.consume(&workflow.token.task_id).await,
                    Some(NexusTaskCorrelation::Workflow {
                        authority: None,
                        attempt: Default::default(),
                        run_key,
                        operation_id,
                        scheduled_event_id: 7,
                        task_kind: NexusWorkflowTaskKind::CancelOperation,
                        origin: expected_origin.clone(),
                    })
                );
                prop_assert_eq!(
                    broker.consume(&http.token.task_id).await,
                    Some(NexusTaskCorrelation::Http {
                        waiter_id,
                        origin: expected_origin,
                    })
                );
                Ok(())
            })?;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn dropped_request_leases_do_not_hold_production_shutdown_open() {
        let shutdown = crate::RuntimeShutdownHandle::new();
        let broker = NexusTaskBroker::default().with_stack(
            Arc::new(tokeira_types::RandomIdentities),
            shutdown.clone(),
            Arc::default(),
        );
        let ns = NamespaceId::new();
        let queue = TaskQueueName("q".into());
        for stopping in [false, true] {
            let http = broker
                .publish_http(ns, queue.clone(), "waiter".into(), cancel_request("http"))
                .await
                .unwrap();
            let dispatch = broker.dispatch_queue(ns, queue.clone()).await.unwrap();
            let compute = broker
                .publish_worker_compute(dispatch, Uuid::nil(), 1, cancel_request("compute"))
                .await;
            let locked = broker.inner.lock().await;
            drop((http, compute));
            assert_eq!(shutdown.remaining_tasks(), 2);
            if stopping {
                // Nothing frees the lock, and the end doesn't wait for it.
                shutdown.begin_shutdown();
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(1);
                shutdown.wait(deadline).await.unwrap();
            } else {
                drop(locked);
                while shutdown.remaining_tasks() != 0 {
                    tokio::task::yield_now().await;
                }
                assert_eq!(broker.route_counts().await, (0, 0));
            }
        }
    }

    #[test]
    fn canceling_http_delivery_lease_removes_undelivered_task_and_route() {
        let rt = Runtime::new().expect("runtime");
        rt.block_on(async move {
            let broker = NexusTaskBroker::default();
            let namespace_id = NamespaceId(Uuid::new_v4());
            let task_queue = TaskQueueName("queue".to_owned());
            let lease = broker
                .publish_http(
                    namespace_id,
                    task_queue.clone(),
                    "waiter".to_owned(),
                    NexusTaskRequest::CancelOperation {
                        endpoint: "endpoint".to_owned(),
                        service: "svc".to_owned(),
                        operation: "cancel".to_owned(),
                        operation_id: "op".to_owned(),
                        operation_token: "token".to_owned(),
                    },
                )
                .await
                .unwrap();
            let task_id = lease.task_id.clone().expect("task ID");
            lease.cancel().await;

            assert!(
                broker
                    .poll(namespace_id, task_queue, tokio::time::Duration::ZERO)
                    .await
                    .is_none()
            );
            assert_eq!(broker.consume(&task_id).await, None);
        });
    }

    #[derive(Debug)]
    struct Draw(u64);

    impl tokeira_types::IdentitySource for Draw {
        fn next_uuid(&self) -> uuid::Uuid {
            uuid::Uuid::from_u128(self.0.into())
        }
    }

    #[test]
    fn nexus_attempt_jitter_has_inclusive_floor_and_exclusive_cap() {
        let now = OffsetDateTime::UNIX_EPOCH;
        for (attempt, seconds) in [(0, 1), (1, 2), (11, 2048), (12, 3600), (u32::MAX, 3600)] {
            let interval = Duration::seconds(seconds);
            assert_eq!(
                nexus_backoff_at(&Draw(0), attempt, now),
                now + interval * 4 / 5
            );
            let end = (interval.whole_nanoseconds() / 5 - 1) as u64;
            assert_eq!(
                nexus_backoff_at(&Draw(end), attempt, now),
                now + interval - Duration::NANOSECOND
            );
        }
    }

    #[test]
    fn nexus_completion_backoff_jitters_deterministically_within_bounds() {
        let config = NexusCompletionRuntimeConfig::default(); // 1s initial, 1h max, 2.0 coeff
        // Deterministic: same (attempt, seed) -> same delay.
        let a = nexus_completion_backoff(&config, 1, 42);
        let b = nexus_completion_backoff(&config, 1, 42);
        assert_eq!(a, b);
        // Jitter keeps the first-attempt delay in [0.8s, 1.0s) of the 1s nominal interval.
        assert!(
            a.as_seconds_f64() >= 0.8 && a.as_seconds_f64() < 1.0,
            "attempt-1 delay {a:?} must be jittered within [0.8s, 1.0s)"
        );
        // Distinct seeds de-correlate (different callbacks back off at different offsets).
        let other = nexus_completion_backoff(&config, 1, 43);
        assert_ne!(a, other, "different seeds should jitter differently");
        // Exponential growth holds across attempts (attempt 3 ~ 4x attempt 1's nominal).
        let third = nexus_completion_backoff(&config, 3, 42);
        assert!(
            third.as_seconds_f64() >= 3.2,
            "attempt-3 delay {third:?} >= 0.8*4s"
        );
    }

    #[test]
    fn nexus_completion_backoff_floors_a_degenerate_config() {
        // A non-positive initial interval must not yield a zero deadline (scanner hot-loop):
        // the hard floor keeps it strictly positive.
        let config = NexusCompletionRuntimeConfig {
            retry_initial_interval: Duration::ZERO,
            retry_max_interval: Duration::ZERO,
            retry_backoff_coefficient: 2.0,
            retry_max_attempts: 0,
            ..Default::default()
        };
        let delay = nexus_completion_backoff(&config, 1, 7);
        assert!(
            delay > Duration::ZERO,
            "floor must keep the delay positive, got {delay:?}"
        );
    }

    // Feature: edge-nexus-task-transport, Property 2: Broker queue isolation
    proptest! {
        #[test]
        fn property_broker_queue_isolation(
            namespace_seed in any::<u128>(),
            queue_suffix in "[a-z]{1,8}",
            first_operation in "[a-z0-9_-]{1,16}",
            second_operation in "[a-z0-9_-]{1,16}",
            third_operation in "[a-z0-9_-]{1,16}",
        ) {
            let rt = Runtime::new().expect("runtime");
            rt.block_on(async move {
                let broker = NexusTaskBroker::default();
                let namespace_a = NamespaceId(Uuid::from_u128(namespace_seed));
                let namespace_b = NamespaceId(Uuid::from_u128(namespace_seed.wrapping_add(1)));
                let queue_a = TaskQueueName(format!("queue-a-{queue_suffix}"));
                let queue_b = TaskQueueName(format!("queue-b-{queue_suffix}"));

                let first = NexusTask {
                    header: Default::default(),
                    token: NexusTaskToken {
                        namespace_id: namespace_a.0.to_string(),
                        task_queue: queue_a.0.clone(),
                        task_id: first_operation.clone(),
                    },
                    request: NexusTaskRequest::CancelOperation {
                        endpoint: "endpoint".to_string(),
                        service: "svc".to_string(),
                        operation: "cancel".to_string(),
                        operation_id: first_operation.clone(),
                        operation_token: String::new(),
                    },
                    origin: NexusQueueKey::unversioned(namespace_a, queue_a.clone())
                        .worker_task_origin(),
                };
                let second = NexusTask {
                    header: Default::default(),
                    token: NexusTaskToken {
                        namespace_id: namespace_b.0.to_string(),
                        task_queue: queue_b.0.clone(),
                        task_id: second_operation.clone(),
                    },
                    request: NexusTaskRequest::CancelOperation {
                        endpoint: "endpoint".to_string(),
                        service: "svc".to_string(),
                        operation: "cancel".to_string(),
                        operation_id: second_operation.clone(),
                        operation_token: String::new(),
                    },
                    origin: NexusQueueKey::unversioned(namespace_b, queue_b.clone())
                        .worker_task_origin(),
                };
                let third = NexusTask {
                    header: Default::default(),
                    token: NexusTaskToken {
                        namespace_id: namespace_a.0.to_string(),
                        task_queue: queue_a.0.clone(),
                        task_id: third_operation.clone(),
                    },
                    request: NexusTaskRequest::CancelOperation {
                        endpoint: "endpoint".to_string(),
                        service: "svc".to_string(),
                        operation: "cancel".to_string(),
                        operation_id: third_operation.clone(),
                        operation_token: String::new(),
                    },
                    origin: NexusQueueKey::unversioned(namespace_a, queue_a.clone())
                        .worker_task_origin(),
                };

                broker
                    .publish(namespace_a, queue_a.clone(), first.clone())
                    .await;
                broker
                    .publish(namespace_b, queue_b.clone(), second.clone())
                    .await;
                broker
                    .publish(namespace_a, queue_a.clone(), third.clone())
                    .await;

                let polled_second = broker
                    .poll(namespace_b, queue_b.clone(), tokio::time::Duration::from_millis(1))
                    .await
                    .expect("queue b task");
                let polled_first = broker
                    .poll(namespace_a, queue_a.clone(), tokio::time::Duration::from_millis(1))
                    .await
                    .expect("first queue a task");
                let polled_third = broker
                    .poll(namespace_a, queue_a.clone(), tokio::time::Duration::from_millis(1))
                    .await
                    .expect("second queue a task");
                let empty = broker
                    .poll(namespace_a, queue_b, tokio::time::Duration::from_millis(1))
                    .await;

                prop_assert_eq!(polled_second, second);
                prop_assert_eq!(polled_first, first);
                prop_assert_eq!(polled_third, third);
                prop_assert_eq!(empty, None);
                Ok(())
            })?;
        }
    }

    /// The failure body as releases that held metadata as text wrote it: the
    /// derived form of the same fields, with each metadata value a string.
    #[derive(Serialize)]
    struct TextMetadataFailureBody {
        message: String,
        failure: TextMetadataPayload,
    }

    #[derive(Serialize)]
    struct TextMetadataPayload {
        data: Vec<u8>,
        metadata: BTreeMap<String, String>,
        external_payloads: Vec<ExternalPayloadDetail>,
    }

    #[test]
    fn a_failure_body_is_written_as_earlier_releases_wrote_it() {
        let body = NexusCompletionFailureBody {
            message: "operation failed".to_owned(),
            failure: Payload {
                data: vec![10, 2, 104, 105],
                metadata: BTreeMap::from([(
                    "encoding".to_owned(),
                    b"temporal/failure+proto".to_vec(),
                )]),
                external_payloads: vec![ExternalPayloadDetail { size_bytes: 7 }],
            },
        };
        let written = r#"{"message":"operation failed","failure":{"data":[10,2,104,105],"metadata":{"encoding":"temporal/failure+proto"},"external_payloads":[{"size_bytes":7}]}}"#;
        assert_eq!(String::from_utf8(body.encode()).expect("JSON"), written);
        assert_eq!(
            NexusCompletionFailureBody::decode(written.as_bytes()).expect("decode"),
            body
        );
    }

    #[test]
    fn a_failure_body_keeps_metadata_that_is_not_utf8() {
        let body = NexusCompletionFailureBody {
            message: "operation canceled".to_owned(),
            failure: Payload {
                data: Vec::new(),
                metadata: BTreeMap::from([
                    ("encoding".to_owned(), b"temporal/failure+proto".to_vec()),
                    ("key-id".to_owned(), vec![0xff, 0x00]),
                ]),
                external_payloads: Vec::new(),
            },
        };
        let written = body.encode();
        assert_eq!(
            String::from_utf8(written.clone()).expect("JSON"),
            r#"{"message":"operation canceled","failure":{"data":[],"metadata":{"encoding":"temporal/failure+proto","key-id":[255,0]},"external_payloads":[]}}"#
        );
        assert_eq!(
            NexusCompletionFailureBody::decode(&written).expect("decode"),
            body
        );
    }

    proptest! {
        // A body whose metadata is all UTF-8 is written byte for byte as
        // releases that held metadata as text wrote it, and reads back as it was.
        #[test]
        fn a_failure_body_with_text_metadata_is_written_as_before(
            message in ".{0,12}",
            data in proptest::collection::vec(any::<u8>(), 0..8),
            metadata in proptest::collection::btree_map(".{0,6}", ".{0,6}", 0..4),
            sizes in proptest::collection::vec(any::<i64>(), 0..3),
        ) {
            let external_payloads: Vec<_> = sizes
                .into_iter()
                .map(|size_bytes| ExternalPayloadDetail { size_bytes })
                .collect();
            let earlier = TextMetadataFailureBody {
                message: message.clone(),
                failure: TextMetadataPayload {
                    data: data.clone(),
                    metadata: metadata.clone(),
                    external_payloads: external_payloads.clone(),
                },
            };
            let body = NexusCompletionFailureBody {
                message,
                failure: Payload {
                    data,
                    metadata: metadata
                        .into_iter()
                        .map(|(key, value)| (key, value.into_bytes()))
                        .collect(),
                    external_payloads,
                },
            };
            let written = body.encode();
            prop_assert_eq!(&written, &serde_json::to_vec(&earlier).expect("JSON"));
            prop_assert_eq!(NexusCompletionFailureBody::decode(&written).expect("decode"), body);
        }
    }
}
