//! Dispatch publisher that forwards kernel-produced operations to brokers and lanes.
//!
//! [`RuntimeDispatchPublisher`] is the concrete [`DispatchPublisher`] used by
//! the runtime. It translates [`DispatchOp`]s into broker publications,
//! child-workflow orchestration, external signal/cancel delivery, and Nexus
//! operation scheduling.

#[cfg(any(test, feature = "test-support"))]
use tokeira_storage::test_hooks::{Hint, HintGate, Rediscovery, ResourceKey};

use tokeira_kernel::deadline_after;

use std::{
    borrow::Cow,
    collections::BTreeMap,
    future::Future,
    sync::{Arc, Mutex, RwLock, Weak},
};

use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use opentelemetry::{
    KeyValue,
    propagation::{Injector, TextMapPropagator},
    trace::TraceContextExt as _,
};
use prost::Message as _;
use time::OffsetDateTime;
use tokeira_clock::{Clock, system_clock};
use tokeira_kernel::{
    CallbackAttemptOutcome, CallbackCompletionOutcome, CallbackSpec, CallbackState, Command,
    CompletionCallback, CompletionCallbackAttemptedRequest, DispatchOp, Link, LoadedRun,
    NexusCancellationAttemptOutcome, PendingNexusOperation, WorkflowState,
    callback_completion_outcome,
};
use tokeira_observability::ChannelTraceContext;
use tokeira_proto::{
    conversions::common::{failure_to_payload, payloads_from_domain},
    public::temporal::api::{
        enums::v1::NexusHandlerErrorRetryBehavior, failure::v1 as failure_proto,
    },
};
use tokeira_storage::{
    CommitResult, DispatchableActivityTask, DispatchableWorkflowTask, RunRepository,
    codec::holds_binary_metadata,
};
use tokeira_types::{NamespaceId, Payload, Payloads, QueueKey, RunKey, ShardId, TaskQueueName};
use tokio_util::sync::CancellationToken;

use crate::{
    activity_timeout::ActivityTrackingState,
    broker::{InMemoryActivityBroker, InMemoryBroker, ReservedPoller},
    buffered_queries::{BufferedQueryRegistry, QueryAnswers},
    deployment_registry::DeploymentRegistry,
    fairness::DeliveryMetrics,
    lane::{DispatchPublisher, LaneHandle},
    metrics as runtime_metrics,
    nexus::{
        CompletionCallbackScannerConfig, CompletionCallbackTrackingEntry,
        CompletionCallbackTrackingState, CompletionContext, CompletionDeliveryOutcome,
        NEXUS_OPERATION_TOKEN_HEADER, NexusCompletion, NexusCompletionClient,
        NexusCompletionRuntimeConfig, NexusCompletionToken, NexusEndpointRegistry, NexusHttpClient,
        NexusHttpFailureBody, NexusNamespaceResolver, NexusTaskBroker, NexusTimeoutEntry,
        NexusTimeoutTrackingState, SYSTEM_CALLBACK_URL, TEMPORAL_CALLBACK_TOKEN_HEADER,
        nexus_backoff_at, nexus_completion_backoff,
    },
    nexus_http::{completion_failure_body, only_this_release_takes},
    outbound::{announced::Announced, delivery::UpgradeWait, driver::Work},
    poller_scaling::TaskSource,
    runtime::DirectQueries,
    scanner::pick_lane_for_run_key,
    shard::ShardOwner,
    shutdown::RuntimeShutdownHandle,
    workflow_task::{resolve_child_versioning, route_activity_task_queue},
};
use tracing::Instrument as _;
use tracing_opentelemetry::OpenTelemetrySpanExt;

mod outbound;
mod temporal_failure;

// What an engine that keeps its runs elsewhere decides about its own outgoing calls. The
// loop that sends the calls of this engine's runs stays private: it reads and records
// through this engine's store.
pub use outbound::{
    child::child_start_request,
    delivery::{child_result_command, external_command, parent_close_command},
    external::{ExternalInitiation, TerminalCause},
    nexus::{
        callback_template, cancel_down, cancel_request_timeout, render_callback,
        set_operation_timeout, start_down, start_outcome, start_request_timeout, start_resolution,
        transport_outcome,
    },
};

/// Invoke a Nexus completion with the workflow plane's header and local-listener
/// rules (`components/callbacks/nexus_invocation.go @ v1.32.0`). Classification and
/// attempt persistence remain with the calling state machine.
pub async fn invoke_nexus_callback(
    client: &dyn NexusCompletionClient,
    config: &NexusCompletionRuntimeConfig,
    url: &str,
    completion: NexusCompletion,
    context: &CompletionContext<'_>,
) -> Result<CompletionDeliveryOutcome> {
    // Look the token header up case-INSENSITIVELY. HTTP header names are
    // case-insensitive, and the inbound `StartWorkflowExecution` path lowercases
    // every callback header key (`callback_to_edge`, mirroring v1.32.0's
    // `nexus.Header`, `common/nexus/nexusrpc/api.go:56,110 @ v1.32.0`) — so a callback
    // attached by a Worker handler is stored as `temporal-callback-token`, while a
    // callback tokeira authors directly uses the mixed-case `Temporal-Callback-Token`
    // const. A case-sensitive `get` would miss the lowercased form and fire with an
    // empty token, which the inbound listener then rejects (400) — silently breaking
    // the loopback.
    let header = |name: &str| {
        let mut header = context.header.iter();
        header
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    };
    let token = header(TEMPORAL_CALLBACK_TOKEN_HEADER).unwrap_or_default();
    // WorkflowRunOperation stores its handler-issued operation token in the backing
    // workflow's callback headers. Forward it on the completion POST so the receiver
    // can fabricate Started when completion beats the async-start response. The SDK
    // also writes the deprecated operation-id header for pre-1.27 servers; accept it
    // as a fallback while always emitting the canonical header.
    let operation_token = header(NEXUS_OPERATION_TOKEN_HEADER)
        .or_else(|| header("nexus-operation-id"))
        .unwrap_or_default();

    // Only the exact system URL selects the local listener. A caller-supplied
    // source header must never redirect an external request to it
    // (chasm/lib/callback/config.go:41-48 and chasm/lib/callback/request.go:116-122 @ v1.32.0).
    let target = if url == SYSTEM_CALLBACK_URL {
        crate::nexus::system_callback_post_url(&config.system_callback_url)
    } else {
        url.to_owned()
    };

    client
        .complete_with_context(&target, token, operation_token, completion, context)
        .await
}

/// Whether this delivery counts against its destination in the circuit breaker
/// ([`crate::circuit_breaker::Permit::finish`]).
pub fn callback_down(delivery: &Result<CompletionDeliveryOutcome>) -> bool {
    matches!(
        delivery,
        Err(_) | Ok(CompletionDeliveryOutcome::RetryableError { .. })
    )
}

/// Spawn a derived fanout effect with a data-only link to its scheduling span.
///
/// Tokio tasks do not inherit a caller's tracing context. Capturing the W3C
/// identifiers before the spawn and rebuilding a link inside the task keeps
/// fanout topology observable without moving a subscriber-owned span handle or
/// making telemetry part of delivery correctness.
fn spawn_dispatch_owned<F>(
    operation: &'static str,
    run_key: RunKey,
    future: F,
    shutdown: Option<crate::RuntimeShutdownHandle>,
) where
    F: Future<Output = ()> + Send + 'static,
{
    let trace_context = ChannelTraceContext::capture_current();
    let task = async move {
        let span = tracing::info_span!(
            "runtime.dispatch",
            tokeira.operation = operation,
            tokeira.run_key = %run_key.0,
        );
        if let Some(context) = trace_context {
            let parent = context.as_remote_parent();
            let parent_span = parent.span();
            if parent_span.span_context().is_valid() {
                span.add_link(parent_span.span_context().clone());
            }
        }
        future.instrument(span).await;
    };
    if let Some(shutdown) = shutdown {
        let _task = shutdown.spawn(task);
    } else {
        tokio::spawn(task);
    }
}

/// [`DispatchPublisher`] that forwards dispatch ops to
/// the runtime's in-memory brokers.
pub struct RuntimeDispatchPublisher<R> {
    identities: Arc<dyn tokeira_types::IdentitySource>,
    #[cfg(test)]
    pub(crate) publication_failure: Arc<Mutex<Option<tokeira_types::TaskKind>>>,
    workflow_delivery: Option<Arc<crate::workflow_delivery::WorkflowDelivery<R>>>,
    activity_delivery: Option<Arc<crate::activity_delivery::ActivityDelivery>>,
    broker: InMemoryBroker,
    activity_broker: InMemoryActivityBroker,
    repo: Arc<R>,
    /// Every lane of the runtime, where a callback's outcome or an outbound
    /// delivery is committed.
    lanes: Weak<Mutex<Vec<LaneHandle>>>,
    /// Keeps `lanes`, except in a publisher that a lane owns: see
    /// [`Self::owned_by_lane`].
    kept_lanes: Option<Arc<Mutex<Vec<LaneHandle>>>>,
    lane_count: usize,
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) hint_gate: Option<Arc<dyn HintGate>>,
    pub(crate) outbound_wake: Arc<tokio::sync::Notify>,
    /// What the lanes have committed for the outbound driver to try at once.
    pub(crate) announced: Arc<Announced>,
    /// The set of the callback tracking, which all publishers of a runtime share.
    pub(crate) unmoved_shards: crate::UnmovedShards,
    pub(crate) outbound_transport: Arc<RwLock<Option<Arc<dyn crate::OutboundDeliveryTransport>>>>,
    nexus_client: Arc<dyn NexusHttpClient>,
    nexus_completion_client: Arc<dyn NexusCompletionClient>,
    nexus_completion_config: NexusCompletionRuntimeConfig,
    nexus_registry: NexusEndpointRegistry,
    pub(crate) nexus_broker: NexusTaskBroker,
    nexus_timeout_tracking: NexusTimeoutTrackingState,
    completion_callback_tracking: CompletionCallbackTrackingState,
    activity_tracking: ActivityTrackingState,
    delivery_metrics: DeliveryMetrics,
    /// Runtime-owned deployment registry used only to derive disposable queue
    /// routing from committed run and deployment state.
    worker_deployment_registry: Option<Arc<RwLock<Option<DeploymentRegistry>>>>,
    /// Resolves the originator namespace name for the External-endpoint outbound metric.
    /// `None` outside the full server (unit harnesses), where the metric is then omitted.
    namespace_resolver: Option<Arc<dyn NexusNamespaceResolver>>,
    /// The queries that wait for a workflow task, and the handle that spawns the task
    /// that sends them on. `None` outside the runtime, where nobody asks any.
    waiting_queries: Option<(BufferedQueryRegistry, RuntimeShutdownHandle)>,
    /// Stamps and judges callback, outbound and delayed-dispatch deadlines; the
    /// runtime's clock, so the lanes and scanners judge what this stamps.
    pub(crate) clock: Arc<dyn Clock>,
}

// Manual impl: composed of trait objects with no `Debug` bound.
impl<R> std::fmt::Debug for RuntimeDispatchPublisher<R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RuntimeDispatchPublisher")
            .field("lane_count", &self.lane_count)
            .finish_non_exhaustive()
    }
}

impl<R> Clone for RuntimeDispatchPublisher<R> {
    fn clone(&self) -> Self {
        Self {
            identities: self.identities.clone(),
            #[cfg(test)]
            publication_failure: self.publication_failure.clone(),
            workflow_delivery: self.workflow_delivery.clone(),
            activity_delivery: self.activity_delivery.clone(),
            broker: self.broker.clone(),
            activity_broker: self.activity_broker.clone(),
            repo: self.repo.clone(),
            lanes: self.lanes.clone(),
            kept_lanes: self.kept_lanes.clone(),
            lane_count: self.lane_count,
            #[cfg(any(test, feature = "test-support"))]
            hint_gate: self.hint_gate.clone(),
            outbound_wake: self.outbound_wake.clone(),
            announced: self.announced.clone(),
            unmoved_shards: self.unmoved_shards.clone(),
            outbound_transport: self.outbound_transport.clone(),
            nexus_client: self.nexus_client.clone(),
            nexus_completion_client: self.nexus_completion_client.clone(),
            nexus_completion_config: self.nexus_completion_config.clone(),
            nexus_registry: self.nexus_registry.clone(),
            nexus_broker: self.nexus_broker.clone(),
            nexus_timeout_tracking: self.nexus_timeout_tracking.clone(),
            completion_callback_tracking: self.completion_callback_tracking.clone(),
            activity_tracking: self.activity_tracking.clone(),
            delivery_metrics: self.delivery_metrics.clone(),
            worker_deployment_registry: self.worker_deployment_registry.clone(),
            namespace_resolver: self.namespace_resolver.clone(),
            waiting_queries: self.waiting_queries.clone(),
            clock: self.clock.clone(),
        }
    }
}

impl<R> RuntimeDispatchPublisher<R>
where
    R: RunRepository + 'static,
{
    /// Create a publisher wired to the given brokers.
    pub fn new(
        broker: InMemoryBroker,
        activity_broker: InMemoryActivityBroker,
        repo: Arc<R>,
        lanes: Arc<Mutex<Vec<LaneHandle>>>,
        lane_count: usize,
        nexus_client: Arc<dyn NexusHttpClient>,
        nexus_completion_client: Arc<dyn NexusCompletionClient>,
        nexus_completion_config: NexusCompletionRuntimeConfig,
        nexus_registry: NexusEndpointRegistry,
        nexus_broker: NexusTaskBroker,
        nexus_timeout_tracking: NexusTimeoutTrackingState,
        completion_callback_tracking: CompletionCallbackTrackingState,
        activity_tracking: ActivityTrackingState,
        delivery_metrics: DeliveryMetrics,
    ) -> Self {
        Self {
            identities: Arc::new(tokeira_types::RandomIdentities),
            #[cfg(test)]
            publication_failure: Arc::new(Mutex::new(None)),
            workflow_delivery: None,
            activity_delivery: None,
            broker,
            activity_broker,
            repo,
            lanes: Arc::downgrade(&lanes),
            kept_lanes: Some(lanes),
            lane_count,
            #[cfg(any(test, feature = "test-support"))]
            hint_gate: None,
            outbound_wake: Arc::new(tokio::sync::Notify::new()),
            announced: Arc::default(),
            unmoved_shards: completion_callback_tracking.unmoved.clone(),
            outbound_transport: Arc::new(RwLock::new(None)),
            nexus_client,
            nexus_completion_client,
            nexus_completion_config,
            nexus_registry,
            nexus_broker,
            nexus_timeout_tracking,
            completion_callback_tracking,
            activity_tracking,
            delivery_metrics,
            worker_deployment_registry: None,
            namespace_resolver: None,
            waiting_queries: None,
            clock: system_clock(),
        }
    }

    /// Let the lanes go when the runtime does. A lane ends once nobody holds a
    /// handle to it, so lanes whose own publishers held one would never end, and
    /// would keep the store with them. Publishing needs no lane; only what
    /// becomes of a callback is committed on one.
    pub(crate) fn owned_by_lane(mut self) -> Self {
        self.kept_lanes = None;
        self
    }

    #[cfg(test)]
    fn fail_publication(&self, kind: tokeira_types::TaskKind) -> Result<()> {
        let mut failure = self.publication_failure.lock().unwrap();
        if *failure == Some(kind) {
            *failure = None;
            anyhow::bail!("injected broker publication failure");
        }
        Ok(())
    }

    pub(crate) fn with_activity_delivery(
        mut self,
        delivery: Arc<crate::activity_delivery::ActivityDelivery>,
    ) -> Self {
        self.activity_delivery = Some(delivery);
        self
    }

    pub(crate) fn with_workflow_delivery(
        mut self,
        delivery: Arc<crate::workflow_delivery::WorkflowDelivery<R>>,
    ) -> Self {
        self.workflow_delivery = Some(delivery);
        self
    }

    /// Attach the shared deployment registry used for derived dispatch routing.
    pub(crate) fn with_worker_deployment_registry(
        mut self,
        registry: Arc<RwLock<Option<DeploymentRegistry>>>,
    ) -> Self {
        self.worker_deployment_registry = Some(registry);
        self
    }

    /// Settle the queries in `waiting` after each commit. The tasks that send them on
    /// end with `shutdown`. One can take as long as the read of its run's route, up to a
    /// minute, and a stop must not take that long.
    pub(crate) fn with_waiting_queries(
        mut self,
        waiting: BufferedQueryRegistry,
        shutdown: RuntimeShutdownHandle,
    ) -> Self {
        self.waiting_queries = Some((waiting, shutdown));
        self
    }

    /// The run state that routes a publish: the state the publishing lane
    /// just committed when it passed one, otherwise the stored run. `None`
    /// means the run is absent, and routing keeps the queue it was given.
    async fn routing_state<'a>(
        &self,
        run_key: RunKey,
        committed: Option<&'a WorkflowState>,
    ) -> Result<Option<Cow<'a, WorkflowState>>> {
        if let Some(state) = committed {
            return Ok(Some(Cow::Borrowed(state)));
        }
        Ok(match self.repo.load_run(run_key).await? {
            LoadedRun::Existing(state) => Some(Cow::Owned(state)),
            LoadedRun::Absent => None,
        })
    }

    /// The normal queue that a workflow task is routed to now, and whose
    /// statistics it belongs to there.
    async fn route_workflow_task_queue(
        &self,
        run_key: RunKey,
        committed: Option<&WorkflowState>,
        queue: QueueKey,
    ) -> Result<(QueueKey, TaskSource)> {
        // The kernel names a deployment only where the run's state does.
        if queue.deployment.is_some() {
            return Ok((queue, TaskSource::Own));
        }
        let Some(state) = self.routing_state(run_key, committed).await? else {
            return Ok((queue, TaskSource::Default));
        };
        let registry = self.deployment_registry();
        let queue =
            crate::workflow_delivery::fallback_target(registry.as_ref(), &state, queue).await?;
        Ok((
            queue,
            crate::workflow_delivery::workflow_task_source(&state),
        ))
    }

    fn deployment_registry(&self) -> Option<DeploymentRegistry> {
        self.worker_deployment_registry.as_ref().and_then(|slot| {
            slot.read()
                .expect("worker deployment registry lock poisoned")
                .clone()
        })
    }

    fn worker_deployment_routing_enabled(&self) -> bool {
        self.worker_deployment_registry
            .as_ref()
            .is_some_and(|slot| {
                slot.read()
                    .expect("worker deployment registry lock poisoned")
                    .is_some()
            })
    }

    async fn hydrate_sticky_workflow_task_target(
        &self,
        run_key: RunKey,
        committed: Option<&WorkflowState>,
        mut queue: QueueKey,
    ) -> Result<(
        QueueKey,
        Option<OffsetDateTime>,
        Option<crate::WorkflowOfferDirective>,
    )> {
        let Some(state) = self.routing_state(run_key, committed).await? else {
            return Ok((queue, None, None));
        };
        // Sticky affinity is established by a completed WFT, so the run's
        // effective Version identifies the cache-owning worker when an older
        // dispatch envelope omitted deployment coordinates. Resolving this
        // queue through Current would erase the old-vs-new comparison that
        // determines whether the sticky coordinate is stale.
        if (queue.deployment.is_none() || queue.build_id.is_none())
            && let Some(version) = state.effective_deployment()
        {
            queue.deployment.get_or_insert_with(|| {
                tokeira_types::DeploymentId(version.deployment_name.clone())
            });
            queue
                .build_id
                .get_or_insert_with(|| tokeira_types::BuildId(version.build_id.clone()));
        }
        Ok((
            queue,
            state
                .pending_workflow_task
                .as_ref()
                .and_then(|pending| pending.schedule_to_start_deadline),
            Some(crate::WorkflowOfferDirective::from_state(&state)),
        ))
    }

    async fn route_activity_task_queue(
        &self,
        run_key: RunKey,
        committed: Option<&WorkflowState>,
        queue: QueueKey,
        dispatch_revision: i64,
    ) -> Result<(QueueKey, i64)> {
        let registry = self.deployment_registry();
        // Even without a registry, a bare build must pass through the same
        // revision selection as discovery and retry. The accepted receipt
        // includes that revision, so two offers for one attempt must agree
        // (service/matching/task_queue_partition_manager.go:2139,2215,2349 @ v1.32.0).
        if registry.is_none() && (queue.deployment.is_some() || queue.build_id.is_none()) {
            return Ok((queue, dispatch_revision));
        }
        let Some(state) = self.routing_state(run_key, committed).await? else {
            return Ok((queue, dispatch_revision));
        };
        route_activity_task_queue(registry.as_ref(), &state, queue, dispatch_revision).await
    }

    /// Attach the namespace-name resolver used to tag the External-endpoint outbound metric.
    /// Set by the server bootstrap; left unset (and the metric omitted) in unit harnesses.
    pub fn with_namespace_resolver(
        mut self,
        resolver: Option<Arc<dyn NexusNamespaceResolver>>,
    ) -> Self {
        self.namespace_resolver = resolver;
        self
    }

    /// Attach before cloning so child producers inherit only this stack's gate.
    #[cfg(feature = "test-support")]
    pub(crate) fn with_hint_gate(mut self, gate: Option<Arc<dyn HintGate>>) -> Self {
        self.hint_gate = gate;
        self
    }

    pub(crate) fn with_outbound_wake(mut self, wake: Arc<tokio::sync::Notify>) -> Self {
        self.outbound_wake = wake;
        self
    }

    /// Share the list that the runtime's outbound driver takes from.
    pub(crate) fn with_announced(mut self, announced: Arc<Announced>) -> Self {
        self.announced = announced;
        self
    }

    /// Share child-run allocation with the request-serving runtime.
    pub(crate) fn with_identity_source(
        mut self,
        identities: Arc<dyn tokeira_types::IdentitySource>,
    ) -> Self {
        self.identities = identities;
        self
    }

    /// Judge published deadlines against the same clock as the lanes.
    pub(crate) fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    /// The lane of `run_key`. There is none left once the runtime has gone.
    fn pick_lane(&self, run_key: RunKey) -> Result<LaneHandle> {
        let lanes = self.lanes.upgrade().context("the runtime has ended")?;
        let lanes = lanes.lock().expect("lanes lock poisoned");
        Ok(pick_lane_for_run_key(&lanes, self.lane_count, run_key).clone())
    }

    fn nexus_trace_headers(&self) -> Vec<KeyValue> {
        struct KeyValueInjector {
            values: Vec<KeyValue>,
        }

        impl Injector for KeyValueInjector {
            fn set(&mut self, key: &str, value: String) {
                self.values.push(KeyValue::new(key.to_string(), value));
            }
        }

        let mut injector = KeyValueInjector { values: Vec::new() };
        opentelemetry_sdk::propagation::TraceContextPropagator::new()
            .inject_context(&tracing::Span::current().context(), &mut injector);
        injector.values
    }

    /// Record an outbound Nexus request metric
    /// (`nexus_outbound_requests` + `_latency`), resolving the originator namespace *name*
    /// via the injected resolver (the publisher holds only the [`RunKey`]/[`NamespaceId`]).
    /// A no-op when no resolver is wired (unit harnesses) or the namespace cannot be
    /// resolved — the metric is observability and never blocks the operation. Runs in the
    /// schedule dispatch's spawned task, off the commit path.
    async fn record_nexus_outbound_metric(
        &self,
        originator_run_key: RunKey,
        method: &str,
        outcome: &str,
        latency: std::time::Duration,
    ) {
        let Some(resolver) = self.namespace_resolver.as_ref() else {
            return;
        };
        let namespace_id = match self.repo.load_run(originator_run_key).await {
            Ok(LoadedRun::Existing(state)) => state.namespace_id,
            // Absent run or load error: skip rather than tag with an unresolved namespace.
            _ => return,
        };
        let Ok(Some(namespace)) = resolver.name_for_id(namespace_id).await else {
            return;
        };
        // Pre-dispatch rejections and direct HTTP calls have no worker failure source.
        runtime_metrics::record_nexus_outbound_request(&namespace, method, "_unknown_", outcome);
        runtime_metrics::record_nexus_outbound_latency(&namespace, method, latency);
    }

    /// Resolve a namespace id to its registered NAME for metric labelling (M.1)
    /// — the fork's metric bridge filters the speculative-WFT counters on the
    /// namespace name. Returns `None` when no resolver is wired (unit tests),
    /// which drops the metric rather than mislabelling it.
    async fn resolve_namespace_name(&self, namespace_id: NamespaceId) -> Option<String> {
        self.namespace_resolver
            .as_ref()?
            .name_for_id(namespace_id)
            .await
            .ok()
            .flatten()
    }

    /// Derive a child start's versioning inheritance from committed parent state.
    ///
    /// The child-start dispatch is emitted only after the parent's WFT completion
    /// commits, so this load observes behavior and Version reported by that same
    /// completion. Cross-task-queue compatibility is resolved through the runtime
    /// registry; neither observation enters the pure kernel
    /// (`transfer_queue_active_task_executor.go:960-1042 @ v1.32.0`).
    async fn child_versioning_from_state(
        &self,
        parent: &tokeira_kernel::WorkflowState,
        child_namespace_id: NamespaceId,
        child_task_queue: &TaskQueueName,
    ) -> Result<Option<tokeira_kernel::WorkflowVersioningInfo>> {
        let same_namespace = child_namespace_id == parent.namespace_id;
        if !same_namespace {
            return Ok(None);
        }

        let cross_task_queue = *child_task_queue != parent.task_queue;
        let source_version = parent.effective_deployment().cloned();
        let pinned_override_version = parent
            .versioning_override()
            .and_then(tokeira_kernel::VersioningOverride::target)
            .cloned();
        let registry = self.deployment_registry();
        let source_version_has_child_queue = if !cross_task_queue {
            true
        } else if let (Some(registry), Some(version)) = (registry.as_ref(), source_version.as_ref())
        {
            registry
                .version_has_workflow_task_queue(
                    parent.namespace_id,
                    &child_task_queue.0,
                    &version.deployment_name,
                    &version.build_id,
                )
                .await
                .map_err(anyhow::Error::new)?
        } else {
            false
        };
        let pinned_override_has_child_queue = if !cross_task_queue {
            true
        } else if pinned_override_version.as_ref() == source_version.as_ref() {
            source_version_has_child_queue
        } else if let (Some(registry), Some(version)) =
            (registry.as_ref(), pinned_override_version.as_ref())
        {
            registry
                .version_has_workflow_task_queue(
                    parent.namespace_id,
                    &child_task_queue.0,
                    &version.deployment_name,
                    &version.build_id,
                )
                .await
                .map_err(anyhow::Error::new)?
        } else {
            false
        };

        Ok(resolve_child_versioning(
            parent,
            child_task_queue,
            same_namespace,
            source_version_has_child_queue,
            pinned_override_has_child_queue,
        ))
    }

    async fn callback_link(
        &self,
        state: &WorkflowState,
        callback_index: usize,
    ) -> Result<Option<Link>> {
        let Some(resolver) = &self.namespace_resolver else {
            return Ok(None);
        };
        let Some(namespace) = resolver.name_for_id(state.namespace_id).await? else {
            return Ok(None);
        };
        let index = self
            .completion_callback_tracking
            .attachment_index(state.run_key);
        // No tracker lock spans storage I/O. Concurrent first deliveries share
        // one lookup, and an interrupted reconstruction never publishes a prefix.
        let attachments = index
            .get_or_try_init(|| {
                callback_attachments(state, |event_id| {
                    self.repo.read_history_event(state.run_key, event_id)
                })
            })
            .await?;
        Ok(Some(callback_link(
            state,
            namespace,
            attachments[callback_index].as_deref(),
        )))
    }

    fn callback_admission(
        &self,
        run: RunKey,
        index: usize,
        namespace: NamespaceId,
        callback: &CompletionCallback,
    ) -> Option<crate::circuit_breaker::Permit> {
        let CallbackSpec::Nexus { url, .. } = &callback.spec;
        let key = crate::circuit_breaker::Destination::callback(namespace, url);
        match self.nexus_broker.breakers.admit(key, self.clock.now()) {
            Ok(permit) => Some(permit),
            Err(blocked) => {
                // Only the disposable scan deadline moves. An outstanding
                // probe has no deadline, so its completion wakes the scanner.
                self.completion_callback_tracking
                    .inner
                    .update(&(run, index), |entry| {
                        entry.timing = Some(crate::nexus::CompletionCallbackTiming {
                            state: if blocked.0.is_some() {
                                CallbackState::BackingOff
                            } else {
                                CallbackState::Blocked
                            },
                            next_attempt_at: blocked.0,
                            waits: None,
                        });
                    });
                None
            }
        }
    }

    /// What a callback has to wait for so that no node of 0.9.1 gets it.
    ///
    /// Such a node makes text of a result's metadata before it stores the result
    /// with the caller, and answers success. The caller could then never decode
    /// it, and nobody would send it again. The address can lead to any node of the
    /// cluster, but only the one that serves the caller stores anything, so the
    /// wait ends when that shard has moved. A token of 0.9.1 doesn't name the
    /// caller's workflow, so its callback waits for the end of the upgrade.
    ///
    /// A failure and a cancellation travel as protobuf bytes, which 0.9.1 keeps. It
    /// refuses them for good if they fit into a body only in the form that it can't
    /// read ([`only_this_release_takes`]). Any node behind the address does that, so
    /// they wait for the end of the upgrade too.
    ///
    /// A callback that another cluster gave out goes at once if its caller shows
    /// that, because nothing here says how far that cluster is.
    async fn callback_wait(
        &self,
        url: &str,
        header: &BTreeMap<String, String>,
        outcome: &CallbackCompletionOutcome,
    ) -> Result<Option<UpgradeWait>> {
        if !self.unmoved_shards.awaits(UpgradeWait::Finish) {
            return Ok(None);
        }
        let refused = match nexus_completion(outcome, url, true) {
            NexusCompletion::Succeeded(result) => {
                if !result.0.first().map_or(Ok(false), holds_binary_metadata)? {
                    return Ok(None);
                }
                false
            }
            NexusCompletion::Failed(body) | NexusCompletion::Canceled(body) => {
                if !only_this_release_takes(&body) {
                    return Ok(None);
                }
                true
            }
        };
        let Some(token) = NexusCompletionToken::of_callback(header) else {
            return Ok(None);
        };
        let caller = token.namespace_id.zip(token.workflow_id);
        // The system address is always this cluster's. At any other, only the
        // caller tells: the IDs of another cluster aren't in this store, except
        // that of the namespace `default`, which is the same in every cluster. A
        // callback for another cluster's `default` may therefore wait needlessly,
        // and only that. Asking for the caller's run instead would send too much:
        // a deleted run would look foreign while one reset from it lives on.
        let ours = url == SYSTEM_CALLBACK_URL
            || match (&caller, &self.namespace_resolver) {
                (Some((namespace, _)), Some(resolver)) => {
                    resolver.name_for_id(*namespace).await?.is_some()
                }
                (Some(_), None) => true,
                (None, _) => {
                    let caller = self.repo.load_run_identity(token.originator_run_key);
                    caller.await?.is_some()
                }
            };
        if !ours {
            return Ok(None);
        }
        let wait = caller
            .filter(|_| !refused)
            .and_then(|(namespace, workflow)| {
                self.completion_callback_tracking
                    .home_of(namespace, &workflow)
            })
            .map_or(UpgradeWait::Finish, UpgradeWait::Shard);
        Ok(self.unmoved_shards.awaits(wait).then_some(wait))
    }

    /// Fire one completion callback: build the Nexus completion from the terminal
    /// `outcome`, POST it to the callback URL (resolving `temporal://system` to the
    /// configured local listener), and record the attempt outcome on the closed run via
    /// `CompletionCallbackAttempted`. Reused by the dispatch loop (first attempt) and the
    /// retry scanner (re-fire). Mirrors v1.32.0's callbacks-component invocation
    /// (`components/callbacks/nexus_invocation.go @ v1.32.0`).
    pub(crate) async fn deliver_completion_callback(
        &self,
        run_key: RunKey,
        callback_index: usize,
        callback: &CompletionCallback,
        outcome: &CallbackCompletionOutcome,
        reservation: Option<crate::circuit_breaker::Permit>,
    ) {
        let CallbackSpec::Nexus { url, header } = &callback.spec;
        // Before the attempt begins: one held back must leave no trace.
        if self.completion_callback_tracking.holds(url, header) {
            return;
        }
        match self.callback_wait(url, header, outcome).await {
            Ok(None) => {}
            Ok(Some(wait)) => {
                tracing::info!(
                    ?run_key,
                    callback_index,
                    waits_for = ?wait,
                    "a Nexus callback waits for the upgrade; an older node would alter or refuse it"
                );
                self.completion_callback_tracking.wait_for_upgrade(
                    run_key,
                    callback_index,
                    callback,
                    wait,
                );
                return;
            }
            // Sent unasked, it could be lost for good. The entry stays, and the
            // next full pass asks again.
            Err(error) => {
                tracing::warn!(
                    ?error,
                    ?run_key,
                    callback_index,
                    "cannot tell yet whether a Nexus callback has to wait for the upgrade"
                );
                return;
            }
        }
        let Some((attempt, _permit)) = self
            .completion_callback_tracking
            .begin_attempt(run_key, callback_index)
        else {
            return;
        };
        let shutdown = self
            .completion_callback_tracking
            .shutdown()
            .map(|shutdown| shutdown.cancellation_token())
            .unwrap_or_default();
        let Ok(LoadedRun::Existing(state)) = self.repo.load_run(run_key).await else {
            return;
        };
        if state.completion_callbacks.get(callback_index) != Some(callback)
            || !matches!(
                callback.state,
                CallbackState::Scheduled | CallbackState::BackingOff
            )
            || (callback.state == CallbackState::BackingOff
                && callback
                    .next_attempt_at
                    .is_none_or(|due| due > self.clock.now()))
        {
            return;
        }
        let Some(permit) = reservation.or_else(|| {
            self.callback_admission(run_key, callback_index, state.namespace_id, callback)
        }) else {
            return;
        };
        let upgrade_unfinished = self.completion_callback_tracking.upgrade_unfinished();
        let completion = nexus_completion(outcome, url, upgrade_unfinished);

        let links = match self.callback_link(&state, callback_index).await {
            Ok(Some(link)) => vec![link],
            // Registration links name the caller. Echoing them would make
            // the missing start point back to its own scheduled event.
            Ok(None) => Vec::new(),
            Err(error) => {
                tracing::warn!(?error, "cannot read Nexus callback attachment");
                return;
            }
        };
        let context = CompletionContext {
            header,
            links: &links,
            start_time: Some(state.started_at),
            close_time: state.closed_at,
        };
        let delivery = tokio::select! {
            biased;
            _ = shutdown.cancelled() => return,
            _ = attempt.acquisition.cancel.cancelled() => return,
            result = tokio::time::timeout(crate::nexus::CALLBACK_ATTEMPT_TIMEOUT, invoke_nexus_callback(
            self.nexus_completion_client.as_ref(),
            &self.nexus_completion_config,
            url,
            completion,
            &context,
        )) => result.unwrap_or_else(|_| Err(anyhow::anyhow!("callback delivery timed out"))),
        };

        let now = self.clock.now();
        // Only retryable invocation results count, even when our local
        // attempt cap ends retries (chasm/lib/callback/invocable_outbound.go:31-36 @ v1.32.0).
        permit.finish(callback_down(&delivery), now);
        let attempt_outcome = match delivery {
            Ok(CompletionDeliveryOutcome::Delivered) => CallbackAttemptOutcome::Succeeded,
            Ok(CompletionDeliveryOutcome::NonRetryableError { detail }) => {
                CallbackAttemptOutcome::NonRetryableFailure {
                    failure: attempt_failure_payload(&detail, true),
                }
            }
            // A retryable status or a pre-flight `Err` (treated as a transient transport
            // failure): back off, unless the attempt cap is reached.
            other => {
                let detail = match other {
                    Ok(CompletionDeliveryOutcome::RetryableError { detail }) => detail,
                    Err(error) => format!("nexus completion delivery error: {error}"),
                    // Delivered / NonRetryableError already handled above.
                    Ok(_) => unreachable!("delivered/non-retryable handled above"),
                };
                let next_attempt = callback.attempt + 1;
                let max = self.nexus_completion_config.retry_max_attempts;
                if max != 0 && next_attempt >= max {
                    // Attempts exhausted → terminal Failed (design Error Handling).
                    CallbackAttemptOutcome::NonRetryableFailure {
                        failure: attempt_failure_payload(&detail, true),
                    }
                } else {
                    // Per-callback jitter seed so distinct callbacks de-correlate their
                    // retries (anti-synchronized-storm), derived from the run key + index.
                    let jitter_seed =
                        (run_key.0.as_u128() as u64) ^ (callback_index as u64).rotate_left(1);
                    let next_attempt_at = deadline_after(
                        now,
                        nexus_completion_backoff(
                            &self.nexus_completion_config,
                            next_attempt,
                            jitter_seed,
                        ),
                    );
                    CallbackAttemptOutcome::RetryableFailure {
                        failure: attempt_failure_payload(&detail, false),
                        next_attempt_at,
                    }
                }
            }
        };

        let command = Command::CompletionCallbackAttempted(CompletionCallbackAttemptedRequest {
            callback_index,
            outcome: attempt_outcome,
            now,
        });
        // Different callbacks may finish together. Retry their metadata CAS,
        // never the HTTP invocation, while retaining the original acquisition,
        // observed callback incarnation and frozen outcome/backoff clock.
        for _ in 0..32 {
            if shutdown.is_cancelled() || attempt.acquisition.cancel.is_cancelled() {
                return;
            }
            let Ok(LoadedRun::Existing(current)) = self.repo.load_run(run_key).await else {
                return;
            };
            if current.completion_callbacks.get(callback_index) != Some(callback) {
                return;
            }
            let Ok(transition) = tokeira_kernel::Kernel::apply(
                &tokeira_kernel::BasicKernel,
                LoadedRun::Existing(current),
                command.clone(),
            ) else {
                return;
            };
            // The run still owes the callback, so its next owner tries again.
            let Ok(lane) = self.pick_lane(run_key) else {
                return;
            };
            match lane
                .commit_outbound_metadata(Box::new(transition), attempt.clone())
                .await
            {
                Ok(CommitResult::Conflict { .. }) => continue,
                Ok(CommitResult::Applied { new_state }) => {
                    // The attempt's committed backoff, not the pre-HTTP snapshot,
                    // sets the next wake. Retain its acquisition across the await.
                    if let Some(callback) = new_state.completion_callbacks.get(callback_index) {
                        self.completion_callback_tracking
                            .for_acquisition(attempt.acquisition.clone())
                            .insert(CompletionCallbackTrackingEntry {
                                run_key,
                                shard_id: attempt.acquisition.shard_id,
                                callback_index,
                                timing: Some(crate::nexus::CompletionCallbackTiming::from(
                                    callback,
                                )),
                            });
                    }
                    return;
                }
                Ok(_) => return,
                Err(error) => {
                    // Ambiguous failure remains scanner-discoverable; never
                    // retire a replacement acquisition's tracking entry.
                    tracing::warn!(
                        ?error,
                        ?run_key,
                        callback_index,
                        "completion callback attempt was not recorded; scanner will reload state"
                    );
                    return;
                }
            }
        }
    }
}

/// The operation has failed for good, because of `cause`.
// Only a terminal start wraps the cause in the operation identity
// (components/nexusoperations/executors.go:579-604 @ v1.32.0).
pub fn terminal_nexus_failure(
    pending: &PendingNexusOperation,
    cause: failure_proto::Failure,
) -> tokeira_kernel::NexusResolution {
    tokeira_kernel::NexusResolution::Failed {
        failure: wrapped_operation_failure(pending, cause),
    }
}

fn wrapped_operation_failure(
    pending: &PendingNexusOperation,
    cause: failure_proto::Failure,
) -> Payload {
    let wrapped = failure_proto::Failure {
        message: "nexus operation completed unsuccessfully".to_string(),
        failure_info: Some(
            failure_proto::failure::FailureInfo::NexusOperationExecutionFailureInfo(
                failure_proto::NexusOperationFailureInfo {
                    scheduled_event_id: pending.scheduled_event_id,
                    endpoint: pending.endpoint.clone(),
                    service: pending.service.clone(),
                    operation: pending.operation.clone(),
                    ..Default::default()
                },
            ),
        ),
        cause: Some(Box::new(cause)),
        ..Default::default()
    };

    failure_to_payload(&wrapped)
}

/// Attempt state and cancellation events store a direct failure. A terminal
/// operation event wraps it in `NexusOperationFailureInfo`
/// (components/nexusoperations/executors.go:579-596,864-878,1081-1089 @ v1.32.0).
pub fn call_error_failure(message: String, non_retryable: bool) -> failure_proto::Failure {
    failure_proto::Failure {
        message,
        failure_info: Some(failure_proto::failure::FailureInfo::ApplicationFailureInfo(
            failure_proto::ApplicationFailureInfo {
                r#type: "CallError".to_string(),
                non_retryable,
                ..Default::default()
            },
        )),
        ..Default::default()
    }
}

/// A handler error that this process gives for a call that never reached a handler.
// Locally generated frontend errors carry their own message and no cause
// (common/nexus/nexusrpc/failure_converter.go:67-96 @ v1.32.0).
pub fn handler_failure(error_type: &str, message: &str) -> failure_proto::Failure {
    failure_proto::Failure {
        message: message.to_owned(),
        failure_info: Some(
            failure_proto::failure::FailureInfo::NexusHandlerFailureInfo(
                failure_proto::NexusHandlerFailureInfo {
                    r#type: error_type.to_owned(),
                    ..Default::default()
                },
            ),
        ),
        ..Default::default()
    }
}

/// The failure that an external handler's error leaves in history.
// A typed failure carries its own message. A status-derived handler
// error wraps the response body as its cause and has no message itself
// (common/nexus/nexusrpc/client.go:98-133, common/nexus/failure.go:192-205,231-288
// and components/nexusoperations/executors.go:1062-1079 @ v1.32.0).
pub fn external_handler_failure(
    error_type: &str,
    failure: Option<&NexusHttpFailureBody>,
) -> Result<failure_proto::Failure> {
    if let Some(body) = failure
        && body.metadata_value("type") == Some("nexus.HandlerError")
    {
        return nexus_failure_to_temporal(body);
    }
    let handler = failure_proto::Failure {
        cause: failure
            .map(nexus_failure_to_temporal)
            .transpose()?
            .map(Box::new),
        ..handler_failure(error_type, "")
    };
    validate_nexus_failure(&handler)?;
    Ok(handler)
}

// prost 0.14's private RECURSION_LIMIT is 100 (src/lib.rs:30). Reserve
// five nested messages through a returned workflow task's history event
// and its failure, one for a root handler inside the operation
// wrapper, and four for application info → payloads → payload → external
// details. Otherwise payload_to_failure can replace the chain with lossy
// text, or the returned history itself can fail to decode.
pub(crate) const MAX_NEXUS_FAILURE_DEPTH: usize = 100 - 5 - 1 - 4;

// Each opaque node embeds its cause suffix (common/nexus/failure.go:290-309
// @ v1.32.0). A small HTTP body can therefore exceed the whole history
// batch limit enforced by storage::growth::check_commit. Check the proto
// bytes stored in the payload, including tags and nested length prefixes.
fn ensure_failure_size(failure: &failure_proto::Failure, limit: usize) -> Result<()> {
    ensure!(
        failure.encoded_len() <= limit,
        "Nexus failure exceeds transaction size limit"
    );
    Ok(())
}

// Reserve half a transaction (2 MiB at the stock limit). A terminal
// transition can also fabricate a start and schedule a workflow task.
// Their envelopes, payload metadata, identifiers and repeated token fit
// well within one Nexus payload. Storage still meters the complete batch.
fn nexus_failure_budget() -> usize {
    crate::run_growth::run_growth_limits().transaction_size / 2
}

/// Native Temporal failures from workers and loopback callbacks bypass
/// Nexus JSON conversion but must fit the same history and decode limits.
pub fn validate_nexus_failure(failure: &failure_proto::Failure) -> Result<()> {
    let handler = matches!(
        failure.failure_info,
        Some(failure_proto::failure::FailureInfo::NexusHandlerFailureInfo(_))
    );
    ensure!(
        std::iter::successors(Some(failure), |f| f.cause.as_deref())
            .nth(MAX_NEXUS_FAILURE_DEPTH + usize::from(handler))
            .is_none(),
        "Nexus failure cause chain too deep"
    );
    ensure_failure_size(failure, nexus_failure_budget())
}

/// Convert a Nexus failure for history or pending attempt state. Reject
/// malformed details and unrepresentable chains before a resolution exists.
pub fn nexus_failure_to_temporal(body: &NexusHttpFailureBody) -> Result<failure_proto::Failure> {
    let limit = MAX_NEXUS_FAILURE_DEPTH + usize::from(body.is_handler());
    let nodes: Vec<_> = std::iter::successors(Some(body), |f| f.cause.as_deref())
        .take(limit + 1)
        .collect();
    ensure!(nodes.len() <= limit, "Nexus failure cause chain too deep");

    // Build inside out so an oversized suffix stops conversion before
    // another copy is made for every ancestor.
    let bytes = nexus_failure_budget();
    let mut cause = None;
    for (depth, node) in nodes.into_iter().enumerate().rev() {
        let mut failure = http_failure_node(node, limit - depth)?;
        if let Some(explicit) = cause {
            failure.cause = Some(explicit);
        }
        ensure_failure_size(&failure, bytes)?;
        cause = Some(Box::new(failure));
    }
    Ok(*cause.expect("the chain includes its root"))
}

fn http_failure_node(
    body: &NexusHttpFailureBody,
    remaining: usize,
) -> Result<failure_proto::Failure> {
    let kind = body.metadata_value("type");
    let details = || {
        body.details
            .as_ref()
            .context("missing Nexus failure details")
    };
    let mut failure = failure_proto::Failure {
        message: body.message.clone(),
        stack_trace: body.stack_trace.clone(),
        ..Default::default()
    };
    // The outer failure owns the text, even if a Temporal peer includes
    // it inside its proto JSON (common/nexus/failure.go:198-207 @ v1.32.0).
    if kind == Some("temporal.api.failure.v1.Failure") {
        let mut embedded = temporal_failure::decode(details()?, remaining, body.cause.is_some())?;
        embedded.message = failure.message;
        embedded.stack_trace = failure.stack_trace;
        return Ok(embedded);
    }
    // A malformed typed value must fail conversion before a terminal
    // resolution is committed (common/nexus/failure.go:208-259 @ v1.32.0).
    if kind == Some("nexus.OperationError") {
        failure.failure_info = Some(if body.operation_state()? == "canceled" {
            failure_proto::failure::FailureInfo::CanceledFailureInfo(Default::default())
        } else {
            failure_proto::failure::FailureInfo::ApplicationFailureInfo(
                failure_proto::ApplicationFailureInfo {
                    r#type: "OperationError".into(),
                    non_retryable: true,
                    ..Default::default()
                },
            )
        });
    } else if kind == Some("nexus.HandlerError") {
        let (error_type, retry_override) = body.handler_fields()?;
        failure.encoded_attributes = temporal_failure::handler_attributes(details()?)?;
        failure.failure_info = Some(
            failure_proto::failure::FailureInfo::NexusHandlerFailureInfo(
                failure_proto::NexusHandlerFailureInfo {
                    r#type: error_type,
                    retry_behavior: match retry_override {
                        Some(true) => NexusHandlerErrorRetryBehavior::Retryable as i32,
                        Some(false) => NexusHandlerErrorRetryBehavior::NonRetryable as i32,
                        None => NexusHandlerErrorRetryBehavior::Unspecified as i32,
                    },
                },
            ),
        );
    } else if body.metadata.is_some() || body.details.is_some() {
        // A non-nil empty map selects NexusFailure, but does not by itself
        // supply a details payload (common/nexus/failure.go:198,261-278,290-316 @ v1.32.0).
        let details = body.generic_details()?.map(|data| {
            payloads_from_domain(&Payloads(vec![Payload {
                data,
                metadata: std::collections::BTreeMap::from([(
                    "encoding".to_string(),
                    b"json/plain".to_vec(),
                )]),
                external_payloads: Vec::new(),
            }]))
        });
        failure.failure_info = Some(failure_proto::failure::FailureInfo::ApplicationFailureInfo(
            failure_proto::ApplicationFailureInfo {
                r#type: "NexusFailure".to_owned(),
                details,
                ..Default::default()
            },
        ));
    }
    Ok(failure)
}

/// A timer may win while cancellation backs off. Only a non-retryable
/// failure ends the cancellation (components/nexusoperations/executors.go:861-895
/// and components/nexusoperations/statemachine.go:626-638 @ v1.32.0).
pub fn cancellation_failure_outcome(
    identities: &dyn tokeira_types::IdentitySource,
    pending: &PendingNexusOperation,
    failure: failure_proto::Failure,
    retryable: bool,
    now: OffsetDateTime,
) -> NexusCancellationAttemptOutcome {
    let failure = failure_to_payload(&failure);
    let failed_attempts = pending
        .cancellation
        .as_ref()
        .map(|cancellation| cancellation.attempt)
        .unwrap_or_default();
    if retryable {
        return NexusCancellationAttemptOutcome::RetryableFailure {
            failure,
            completed_at: now,
            next_attempt_at: nexus_backoff_at(identities, failed_attempts, now),
        };
    }
    NexusCancellationAttemptOutcome::NonRetryableFailure { failure }
}

/// For each of a closed run's completion callbacks, the request that attached it to the
/// running workflow, or `None` for one that came with the start.
///
/// `read_event` reads one event of the run by its ID.
// Closing flushes buffered updates, so their event IDs give registration
// order. Count backwards from the final list to distinguish identical
// registrations, including requests attaching zero or several callbacks
// (service/history/workflow/mutable_state_impl.go:881-912 @ v1.32.0).
pub async fn callback_attachments<F>(
    state: &WorkflowState,
    read_event: impl Fn(i64) -> F,
) -> Result<Vec<Option<Arc<str>>>>
where
    F: Future<Output = Result<Option<tokeira_kernel::HistoryEvent>>>,
{
    let mut attachments = vec![None; state.completion_callbacks.len()];
    let mut updates: Vec<_> = state
        .request_id_infos
        .iter()
        .filter(|(_, info)| {
            !info.buffered
                && info.event_type
                    == tokeira_proto::enums::EventType::WorkflowExecutionOptionsUpdated as i32
        })
        .collect();
    updates.sort_unstable_by_key(|(_, info)| std::cmp::Reverse(info.event_id));
    let mut end = state.completion_callbacks.len();
    for (request_id, info) in updates {
        let Some(event) = read_event(info.event_id).await? else {
            anyhow::bail!("missing callback attachment event {}", info.event_id);
        };
        let tokeira_kernel::HistoryEventKind::WorkflowExecutionOptionsUpdated {
            attached_completion_callbacks,
            completion_callbacks,
            ..
        } = event.kind
        else {
            continue;
        };
        let Some(first) = end.checked_sub(attached_completion_callbacks.len()) else {
            // A replacement can detach registrations from older updates.
            break;
        };
        let request: Arc<str> = Arc::from(request_id.as_str());
        for (index, original) in (first..end).zip(attached_completion_callbacks) {
            let callback = &state.completion_callbacks[index];
            if original.spec == callback.spec
                && original.registration_time == callback.registration_time
            {
                attachments[index] = Some(request.clone());
            }
        }
        if first == 0 || !matches!(completion_callbacks, tokeira_kernel::FieldChange::Unchanged) {
            break;
        }
        end = first;
    }
    Ok(attachments)
}

/// The link that a completion names the closed workflow by: the event that attached the
/// callback, or the start (see [`callback_attachments`]).
pub fn callback_link(state: &WorkflowState, namespace: String, attached_by: Option<&str>) -> Link {
    let reference = match attached_by {
        Some(request_id) => tokeira_kernel::LinkWorkflowEventReference::RequestId {
            request_id: request_id.to_owned(),
            event_type: tokeira_proto::enums::EventType::WorkflowExecutionOptionsUpdated as i32,
        },
        None => tokeira_kernel::LinkWorkflowEventReference::Event {
            event_id: 1,
            event_type: tokeira_proto::enums::EventType::WorkflowExecutionStarted as i32,
        },
    };
    Link::WorkflowEvent {
        namespace,
        workflow_id: state.workflow_id.0.clone(),
        run_id: state.run_id.0.to_string(),
        reference: Some(reference),
    }
}

/// A small application failure recording why a delivery attempt failed (carried on the
/// callback's `last_attempt_failure` for the Describe surface; not the operation outcome).
pub fn attempt_failure_payload(detail: &str, non_retryable: bool) -> Payload {
    failure_to_payload(&failure_proto::Failure {
        message: detail.to_string(),
        failure_info: Some(failure_proto::failure::FailureInfo::ApplicationFailureInfo(
            failure_proto::ApplicationFailureInfo {
                // CallbackInfo carries the message and retry flag with no
                // application type (components/callbacks/statemachine.go:225-232,248-255 @ v1.32.0).
                non_retryable,
                ..Default::default()
            },
        )),
        ..Default::default()
    })
}

/// Map the kernel outcome onto the wire completion, synthesizing the Nexus failure body for
/// the non-success kinds (the kernel forwards bare variants; the runtime owns failure
/// synthesis — kernel `transition.rs` `CallbackCompletionOutcome` doc). Mirrors
/// `GetNexusCompletion @ v1.32.0`. See [`completion_failure_body`] for `url` and
/// `upgrade_unfinished`.
pub fn nexus_completion(
    outcome: &CallbackCompletionOutcome,
    url: &str,
    upgrade_unfinished: bool,
) -> NexusCompletion {
    let body = |message: &str, failure: &Payload| {
        completion_failure_body(message, failure, url, upgrade_unfinished)
    };
    match outcome {
        CallbackCompletionOutcome::Success { result } => {
            NexusCompletion::Succeeded(Payloads(result.iter().cloned().collect()))
        }
        CallbackCompletionOutcome::Failed { failure } => {
            NexusCompletion::Failed(body("operation failed", failure))
        }
        CallbackCompletionOutcome::Canceled { details } => {
            NexusCompletion::Canceled(body("operation canceled", &synth_canceled_failure(details)))
        }
        CallbackCompletionOutcome::Terminated => {
            NexusCompletion::Failed(body("operation terminated", &synth_terminated_failure()))
        }
        CallbackCompletionOutcome::TimedOut => {
            NexusCompletion::Failed(body("operation timed out", &synth_timed_out_failure()))
        }
        CallbackCompletionOutcome::ContinuedAsNew => NexusCompletion::Failed(body(
            "operation continued as new",
            &synth_continued_as_new_failure(),
        )),
    }
}

/// Synthesize the failure `Payload` for a canceled handler workflow
/// (`CanceledFailureInfo` carrying the cancel details, `GetNexusCompletion` canceled arm
/// @ v1.32.0).
fn synth_canceled_failure(details: &Option<Payloads>) -> Payload {
    failure_to_payload(&failure_proto::Failure {
        message: "operation canceled".to_string(),
        failure_info: Some(failure_proto::failure::FailureInfo::CanceledFailureInfo(
            failure_proto::CanceledFailureInfo {
                details: details.as_ref().map(payloads_from_domain),
                identity: String::new(),
            },
        )),
        ..Default::default()
    })
}

/// Synthesize the failure `Payload` for a terminated handler workflow
/// (`TerminatedFailureInfo`, `GetNexusCompletion` @ v1.32.0).
fn synth_terminated_failure() -> Payload {
    failure_to_payload(&failure_proto::Failure {
        message: "operation terminated".to_string(),
        failure_info: Some(failure_proto::failure::FailureInfo::TerminatedFailureInfo(
            failure_proto::TerminatedFailureInfo {
                identity: String::new(),
            },
        )),
        ..Default::default()
    })
}

/// Synthesize the failure `Payload` for a timed-out handler workflow. Verbatim from
/// `GetNexusCompletion`'s timed-out arm (`service/history/workflow/mutable_state_impl.go:950-961
/// @ v1.32.0`): message `"operation exceeded internal timeout"` with an **empty**
/// `TimeoutFailureInfo` — v1.32.0 deliberately does not fill the timeout type ("it's not
/// particularly interesting to a Nexus caller").
fn synth_timed_out_failure() -> Payload {
    failure_to_payload(&failure_proto::Failure {
        message: "operation exceeded internal timeout".to_string(),
        failure_info: Some(failure_proto::failure::FailureInfo::TimeoutFailureInfo(
            failure_proto::TimeoutFailureInfo::default(),
        )),
        ..Default::default()
    })
}

/// Synthesize the failure `Payload` for a continued-as-new handler workflow. v1.32.0's
/// `GetNexusCompletion` returns an internal error here; tokeira deliberately maps it to a
/// `failed` completion so the caller resolves rather than hanging (documented deviation,
/// nexus-async-completion task 1.1).
fn synth_continued_as_new_failure() -> Payload {
    failure_to_payload(&failure_proto::Failure {
        message: "operation completed by continue-as-new".to_string(),
        failure_info: Some(failure_proto::failure::FailureInfo::ApplicationFailureInfo(
            failure_proto::ApplicationFailureInfo {
                r#type: "NexusOperationContinuedAsNew".to_string(),
                non_retryable: true,
                ..Default::default()
            },
        )),
        ..Default::default()
    })
}

#[async_trait]
impl<R> DispatchPublisher for RuntimeDispatchPublisher<R>
where
    R: RunRepository + 'static,
{
    async fn publish(
        &self,
        run_key: RunKey,
        execution_home: ShardId,
        ops: &[DispatchOp],
    ) -> Result<()> {
        self.publish_routed(run_key, execution_home, None, ops)
            .await
    }

    async fn publish_committed(
        &self,
        committed: &WorkflowState,
        execution_home: ShardId,
        ops: &[DispatchOp],
    ) -> Result<()> {
        self.publish_routed(committed.run_key, execution_home, Some(committed), ops)
            .await
    }

    #[cfg_attr(
        not(any(test, feature = "test-support")),
        expect(
            unused_variables,
            reason = "only a test's gate asks what the hint names"
        )
    )]
    fn announce_outbound(&self, run_key: RunKey, execution_home: ShardId, work: Vec<Work>) {
        if work.is_empty() {
            return;
        }
        tokeira_storage::send_hint!(
            self.hint_gate.as_ref(),
            Hint::new(
                "outbound_announcement",
                ResourceKey::Named {
                    domain: "component".into(),
                    key: "outbound".into()
                },
                vec![
                    ResourceKey::Run(run_key),
                    ResourceKey::Shard(execution_home)
                ],
                Rediscovery::Pass("OutboundPass::run_once".into())
            ),
            {
                let announced = self.announced.clone();
                move || announced.add(work)
            },
            {
                self.announced.add(work);
            },
        );
    }

    fn settle_queries(&self, committed: &WorkflowState, answers: Option<&QueryAnswers>) {
        let Some((waiting, shutdown)) = &self.waiting_queries else {
            return;
        };
        let released = waiting.settle(committed, answers);
        if released.is_empty() {
            return;
        }
        // The read of the run's route can take long, just after a restart for example.
        // The lane must be free to process a cache reset while the caller
        // waits for a normal worker. Shutdown can abandon the read itself.
        let direct = DirectQueries::new(
            self.nexus_broker.query_fleet(),
            self.broker.clone(),
            self.deployment_registry(),
            self.clock.clone(),
            self.pick_lane(committed.run_key)
                .ok()
                .map(|lane| (lane, shutdown.clone())),
        );
        let committed = committed.clone();
        shutdown.spawn_until_shutdown(async move { direct.release(committed, released).await });
    }

    async fn metric_namespace(&self, namespace_id: NamespaceId) -> Option<String> {
        self.resolve_namespace_name(namespace_id).await
    }

    async fn submit_to_run(&self, run_key: RunKey, command: Command) -> Result<CommitResult> {
        self.pick_lane(run_key)?.submit(run_key, command).await
    }

    async fn reserve_start_poller(
        &self,
        state: &WorkflowState,
    ) -> Option<(ReservedPoller, tokeira_kernel::ReservedStartTarget)> {
        let routing = match self.deployment_registry() {
            Some(registry) => Some(
                registry.loaded_workflow_task_routing(state.namespace_id, &state.task_queue.0)?,
            ),
            None => None,
        };
        let (queue, target) =
            crate::runtime::workflow_task::reserved_start_target(state, routing.as_ref())?;
        Some((self.broker.try_reserve_poller(&queue).await?, target))
    }

    async fn return_start_poller(&self, reserved: ReservedPoller) {
        self.broker.return_reserved_poller(reserved).await;
    }
}

impl<R> RuntimeDispatchPublisher<R>
where
    R: RunRepository + 'static,
{
    /// Publish `ops` for `run_key`. Routing reads `committed` when the
    /// publishing lane passed the state it just committed, and reloads the run
    /// otherwise; both give the same queues for the same stored state.
    async fn publish_routed(
        &self,
        run_key: RunKey,
        execution_home: ShardId,
        committed: Option<&WorkflowState>,
        ops: &[DispatchOp],
    ) -> Result<()> {
        if let Some(state) = committed
            && self
                .nexus_broker
                .breakers
                .publish_committed(state, execution_home, ops, self.clock.now())
                .is_err()
        {
            // Derivation errors include the run identity. A missed hint
            // must leave the wake and every independent dispatch intact.
            tracing::debug!(
                "outbound state unavailable for immediate delivery, relying on discovery"
            );
        }
        // This hint shortens the normal path. Discovery remains sufficient when
        // the whole publication is lost, including operation-free source closes.
        tokeira_storage::notify_hint!(
            self.hint_gate.as_ref(),
            self.outbound_wake,
            notify_one,
            "outbound_publication",
            ResourceKey::Named {
                domain: "component".into(),
                key: "outbound".into()
            },
            vec![
                ResourceKey::Run(run_key),
                ResourceKey::Shard(execution_home)
            ],
            Rediscovery::Pass("OutboundPass::run_once".into())
        );
        for op in ops {
            match op {
                DispatchOp::EnqueueWorkflowTask {
                    queue,
                    logical_seq,
                    sticky_preferred,
                    normal_task_queue,
                    speculative,
                    priority,
                } => {
                    let workflow_queue = queue.clone();
                    let sticky_normal = sticky_preferred
                        .as_ref()
                        .zip(normal_task_queue.as_ref())
                        .filter(|(_, normal_name)| **normal_name != queue.task_queue);
                    // A sticky offer that finds no poller falls back to its normal
                    // queue, so the source is always the normal queue's.
                    let (final_queue, source, final_sticky, normal_queue, sticky_deadline) =
                        if let Some((_, normal_name)) = sticky_normal {
                            let (sticky_queue, sticky_deadline, directive) = self
                                .hydrate_sticky_workflow_task_target(
                                    run_key,
                                    committed,
                                    workflow_queue,
                                )
                                .await?;
                            // Re-resolve the normal queue without the sticky
                            // offer's deployment fields. A Current change makes the
                            // old versioned sticky partition unavailable in
                            // v1.32.0, and history retries on the newly routed normal
                            // queue (`task_queue_partition_manager.go:2212-2224` and
                            // `mutable_state_impl.go:9765-9774 @ v1.32.0`). Tokeira
                            // performs the equivalent derived-routing decision here;
                            // no queue observation becomes authoritative state.
                            let normal = QueueKey {
                                task_queue: normal_name.clone(),
                                deployment: None,
                                build_id: None,
                                ..queue.clone()
                            };
                            let (routed_normal, source) = self
                                .route_workflow_task_queue(run_key, committed, normal)
                                .await?;
                            let sticky_target_changed = self.worker_deployment_routing_enabled()
                                && routed_normal.deployment.is_some()
                                && directive.as_ref().is_some_and(|directive| {
                                    directive.behavior != tokeira_kernel::VersioningBehavior::Pinned
                                        && directive
                                            .assigned_build_id
                                            .as_ref()
                                            .is_none_or(|id| id.0.is_empty())
                                })
                                && (sticky_queue.deployment != routed_normal.deployment
                                    || sticky_queue.build_id != routed_normal.build_id);
                            if sticky_target_changed {
                                (routed_normal, source, None, None, sticky_deadline)
                            } else {
                                (
                                    sticky_queue,
                                    source,
                                    sticky_preferred.clone(),
                                    Some(routed_normal),
                                    sticky_deadline,
                                )
                            }
                        } else {
                            let (queue, source) = self
                                .route_workflow_task_queue(run_key, committed, workflow_queue)
                                .await?;
                            (queue, source, None, None, None)
                        };
                    let task = DispatchableWorkflowTask {
                        run_key,
                        queue: final_queue,
                        logical_seq: *logical_seq,
                        sticky_preferred: final_sticky,
                        normal_queue,
                        sticky_deadline,
                        priority: priority.clone(),
                        order: None,
                    };
                    // Exercise the lane's real post-commit publish-error path.
                    #[cfg(test)]
                    self.fail_publication(tokeira_types::TaskKind::Workflow)?;
                    if *speculative {
                        self.broker
                            .publish_speculative_workflow_task(
                                task,
                                source,
                                Some(&self.delivery_metrics),
                            )
                            .await;
                    } else if let Some(delivery) = &self.workflow_delivery {
                        if let Some(state) = self.routing_state(run_key, committed).await?
                            && let Some(mut offer) =
                                crate::workflow_delivery::WorkflowOffer::from_state(
                                    &state,
                                    execution_home,
                                )?
                            && offer.hint.task.logical_seq == *logical_seq
                        {
                            // The row-derived envelope preserves schedule order and
                            // sticky origin even when the selected task is normal.
                            let local_fallback = task.normal_queue.clone();
                            offer.hint.task = task;
                            delivery.publish(offer, local_fallback).await;
                        } else {
                            crate::workflow_delivery::record_obsolete_publication();
                        }
                    } else {
                        self.broker
                            .publish_workflow_task_at_home(
                                task,
                                source,
                                Some(&self.delivery_metrics),
                                Some(execution_home),
                            )
                            .await;
                    }
                }
                DispatchOp::RecordSpeculativeOutcome {
                    namespace_id,
                    committed,
                } => {
                    // M.1: the kernel is metric-free, so it signals a speculative
                    // completion's commit/rollback outcome as a post-commit op we
                    // count here (renamed to Temporal's speculative_workflow_task
                    // _commits / _rollbacks by the fork's metric bridge). The
                    // counter is labelled with the namespace NAME the corpus
                    // filters on.
                    if let Some(namespace) = self.resolve_namespace_name(*namespace_id).await {
                        crate::metrics::record_speculative_workflow_task_outcome(
                            &namespace, *committed,
                        );
                    }
                }
                DispatchOp::RecordSpeculativeTimeout {
                    namespace_id,
                    start_to_close,
                } => {
                    // M.1: a speculative in-memory timer applied its timeout —
                    // count the timer-task request (+ start-to-close timeout),
                    // both tagged with the operation the corpus filters on.
                    if let Some(namespace) = self.resolve_namespace_name(*namespace_id).await {
                        crate::metrics::record_speculative_timer_fired(&namespace, *start_to_close);
                    }
                }
                DispatchOp::EnqueueActivityTask { .. } => {
                    if let DispatchOp::EnqueueActivityTask {
                        queue,
                        activity_id,
                        schedule_event_id,
                        attempt,
                        dispatch_revision,
                        stamp,
                        dispatch_at,
                        priority,
                        schedule_to_close_timeout,
                        schedule_to_start_timeout,
                        start_to_close_timeout,
                        heartbeat_timeout,
                        ..
                    } = op
                    {
                        // An effect can precede another command in the same commit,
                        // so delivery takes only an incarnation the final committed
                        // image still wants. Tracking below keeps every scheduled
                        // effect: the owner's eligibility gate rechecks the run.
                        let wanted =
                            self.activity_delivery
                                .as_ref()
                                .and(committed)
                                .and_then(|state| {
                                    let activity = state.activities.get(activity_id)?;
                                    (activity.schedule_event_id == *schedule_event_id
                                        && activity.attempt == *attempt
                                        && activity.stamp == *stamp
                                        && activity.started_at.is_none()
                                        && activity.pause_info.is_none())
                                    .then_some((state, activity))
                                });
                        let mut task = match wanted {
                            // Routing and priority describe the final activity image.
                            Some((state, activity)) => {
                                crate::runtime::activity_dispatch_task(run_key, state, activity)
                            }
                            None => DispatchableActivityTask {
                                run_key,
                                queue: queue.clone(),
                                activity_id: activity_id.clone(),
                                schedule_event_id: *schedule_event_id,
                                attempt: *attempt,
                                dispatch_revision: *dispatch_revision,
                                stamp: *stamp,
                                priority: priority.clone(),
                                order: None,
                            },
                        };
                        (task.queue, task.dispatch_revision) = self
                            .route_activity_task_queue(
                                run_key,
                                committed,
                                task.queue,
                                task.dispatch_revision,
                            )
                            .await?;
                        // Durable eligibility also anchors schedule-to-start after
                        // a delayed publication. Rehydration must not grant another
                        // timeout window merely because the owner recovered late.
                        self.activity_tracking.record_scheduled_with_timeouts(
                            run_key,
                            execution_home,
                            activity_id.clone(),
                            *dispatch_at,
                            Some(crate::activity_timeout::ActivityTimeouts {
                                schedule_to_close: *schedule_to_close_timeout,
                                schedule_to_start: *schedule_to_start_timeout,
                                start_to_close: *start_to_close_timeout,
                                heartbeat: *heartbeat_timeout,
                                paused: false,
                            }),
                        );
                        // Use one cutoff for both paths: due work is published
                        // here, while deferred work is offered by eligibility.
                        // Tracking is installed before either can expose a token.
                        let recorded_at = self.clock.now();
                        self.activity_tracking.eligibility.record(
                            task.clone(),
                            execution_home,
                            *dispatch_at,
                            recorded_at,
                        );
                        if *dispatch_at <= recorded_at
                            && let Err(error) = async {
                                #[cfg(test)]
                                self.fail_publication(tokeira_types::TaskKind::Activity)?;
                                if let Some(delivery) = &self.activity_delivery {
                                    if let Some((state, activity)) = wanted
                                        && let Some(mut offer) = crate::ActivityQueueOffer::from_state(state, activity, execution_home, recorded_at)
                                        && crate::activity_offers::incarnation(&offer.task) == crate::activity_offers::incarnation(&task)
                                    {
                                        offer.task = task;
                                        let acquisition = {
                                            let owner = delivery.homes.owner.read().expect("shard owner lock poisoned");
                                            owner.acquisition(execution_home).filter(|a| owner.acquisition_active(a))
                                        };
                                        if let Some(acquisition) = acquisition {
                                            delivery.publish(offer, acquisition, crate::activity_delivery::ActivityDeliverySource::Publication).await;
                                        }
                                    }
                                    Ok::<(), anyhow::Error>(())
                                } else {
                                    self.activity_broker.publish_activity_task(task, Some(&self.delivery_metrics)).await
                                }
                            }
                            .await
                        {
                            tracing::warn!(?error, run_key = ?run_key, activity_id, "failed to publish activity task");
                        }
                    }
                }
                // Durable operation discovery owns child creation and release.
                // A lost publication cannot remove the committed initiation.
                DispatchOp::StartChildWorkflow { .. } => {}
                DispatchOp::TerminateChild { .. } | DispatchOp::CancelChild { .. } => {}
                // Source operations, not this volatile publication, own retries.
                DispatchOp::SignalExternalWorkflow { .. }
                | DispatchOp::RequestCancelExternalWorkflow { .. } => {}
                DispatchOp::ScheduleNexusOperation {
                    operation_id,
                    schedule_to_close_timeout,
                    schedule_to_start_timeout,
                    start_to_close_timeout,
                    originator_run_key,
                    scheduled_event_id,
                    scheduled_at,
                    ..
                } => {
                    if schedule_to_close_timeout.is_some()
                        || schedule_to_start_timeout.is_some()
                        || start_to_close_timeout.is_some()
                    {
                        self.nexus_timeout_tracking.insert(NexusTimeoutEntry {
                            timeouts: Some(crate::nexus::NexusTimeouts {
                                schedule_to_close: *schedule_to_close_timeout,
                                schedule_to_start: *schedule_to_start_timeout,
                                start_to_close: *start_to_close_timeout,
                                started: false,
                                started_at: None,
                            }),
                            run_key: *originator_run_key,
                            shard_id: execution_home,
                            operation_id: operation_id.clone(),
                            scheduled_event_id: *scheduled_event_id,
                            scheduled_at: *scheduled_at,
                        });
                    }
                }
                // The operation driver alone owns invocation and retry dispatch.
                DispatchOp::CancelNexusOperation { .. } => {}
                DispatchOp::DispatchCompletionCallback {
                    callback_index,
                    callback,
                    outcome,
                } => {
                    // A known Scheduled entry leaves this first delivery to the
                    // spawned task. Only the full pass retries a lost publication;
                    // no deadline reload should race every newly closed run.
                    let publisher = RuntimeDispatchPublisher::clone(self);
                    let callback_index = *callback_index;
                    self.completion_callback_tracking
                        .insert(CompletionCallbackTrackingEntry {
                            timing: Some(crate::nexus::CompletionCallbackTiming::from(callback)),
                            run_key,
                            shard_id: execution_home,
                            callback_index,
                        });
                    let reservation = if let Some(state) = committed {
                        let Some(permit) = self.callback_admission(
                            run_key,
                            callback_index,
                            state.namespace_id,
                            callback,
                        ) else {
                            continue;
                        };
                        Some(permit)
                    } else {
                        None
                    };
                    let callback = callback.clone();
                    let outcome = outcome.clone();
                    spawn_dispatch_owned(
                        "completion_callback",
                        run_key,
                        async move {
                            publisher
                                .deliver_completion_callback(
                                    run_key,
                                    callback_index,
                                    &callback,
                                    &outcome,
                                    reservation,
                                )
                                .await;
                        },
                        self.completion_callback_tracking.shutdown(),
                    );
                }
            }
        }
        Ok(())
    }
}

/// Re-fire `BackingOff` completion callbacks whose `next_attempt_at` has passed, capped at
/// `max_per_scan`. Mirrors `scan_nexus_timeouts_at`: the durable `CompletionCallback` is
/// the authority for the current lifecycle state and deadline, so each entry's run is
/// reloaded; a stale entry (run absent, callback gone, or no longer backing off) is
/// dropped. Delivery reuses [`RuntimeDispatchPublisher::deliver_completion_callback`],
/// while entries remain until a scan observes a committed terminal state.
pub(crate) async fn scan_completion_callbacks_at<R>(
    repo: &R,
    tracking: &CompletionCallbackTrackingState,
    shard_id: Option<ShardId>,
    publisher: &RuntimeDispatchPublisher<R>,
    config: &CompletionCallbackScannerConfig,
    now: OffsetDateTime,
) where
    R: RunRepository + 'static,
{
    let mut entries = tracking.inner.select_active(shard_id, |entry| {
        entry.refresh_pending
            || (entry.deadline_pending
                && crate::nexus::callback_due_at(&entry.value).is_some_and(|due| due <= now))
    });
    entries.sort_by_key(|entry| {
        (
            crate::nexus::callback_due_at(&entry.value),
            entry.value.run_key,
            entry.value.callback_index,
        )
    });
    let mut fired = 0usize;

    for tracked in entries {
        if !tracking.inner.active(&tracked) {
            continue;
        }
        let entry = tracked.value.clone();
        if fired >= config.max_per_scan {
            break;
        }
        let key = (entry.run_key, entry.callback_index);
        if !tracking.inner.mark_attempted(&key, &tracked) {
            continue;
        }
        let state = match repo.load_run(entry.run_key).await {
            Ok(LoadedRun::Existing(state)) => state,
            Ok(LoadedRun::Absent) => {
                tracking
                    .inner
                    .remove_submitted(&(entry.run_key, entry.callback_index), &tracked);
                continue;
            }
            Err(error) => {
                tracing::warn!(
                    ?error,
                    run_key = ?entry.run_key,
                    callback_index = entry.callback_index,
                    "completion callback scanner failed to load run"
                );
                continue;
            }
        };
        let Some(callback) = state.completion_callbacks.get(entry.callback_index) else {
            tracking
                .inner
                .remove_submitted(&(entry.run_key, entry.callback_index), &tracked);
            continue;
        };
        tracking
            .inner
            .refresh_scanned(&key, &tracked, now, |entry| {
                entry.timing = Some(crate::nexus::CompletionCallbackTiming::from(callback))
            });
        match callback.state {
            // Recovery selects Scheduled immediately to regenerate a potentially
            // lost invocation; normal close publication reaches this branch on
            // full passes. The attempt permit protects a first call still in flight.
            // Mirrors RegenerateTasks re-issuing an invocation for SCHEDULED:
            // `components/callbacks/statemachine.go:76-96 @ v1.32.0`.
            CallbackState::Scheduled => {}
            // `BackingOff` is re-fired only once its backoff deadline has passed.
            CallbackState::BackingOff => match callback.next_attempt_at {
                Some(due) if now >= due => {}
                _ => continue,
            },
            CallbackState::Succeeded | CallbackState::Failed => {
                // Terminal: another attempt won or it failed out — drop the entry.
                tracking
                    .inner
                    .remove_submitted(&(entry.run_key, entry.callback_index), &tracked);
                continue;
            }
            // Standby (open run) / Blocked are not the scanner's to fire.
            _ => continue,
        }
        let Some(permit) = publisher.callback_admission(
            entry.run_key,
            entry.callback_index,
            state.namespace_id,
            callback,
        ) else {
            // A refusal consumed a recovery read. Charge the same scan
            // budget as a delivery to bound reads during a large outage.
            fired += 1;
            continue;
        };
        // Re-derive the outcome from the run's terminal event — the *same* event and the
        // *same* kernel fn the close path used for the first attempt — so a re-fire is
        // byte-identical to the first attempt (incl. canceled details), with no
        // re-derivation from `WorkflowState` and no persisted copy to drift. The terminal
        // event is the run's last event; read a small tail and take the latest mapped one.
        let events = match repo
            .read_history(
                entry.run_key,
                state.last_event_id.saturating_sub(4).max(0),
                16,
            )
            .await
        {
            Ok(events) => events,
            Err(error) => {
                tracing::warn!(
                    ?error,
                    run_key = ?entry.run_key,
                    callback_index = entry.callback_index,
                    "completion callback scanner failed to read terminal history"
                );
                continue;
            }
        };
        let Some(outcome) = events
            .iter()
            .rev()
            .find_map(|event| callback_completion_outcome(&event.kind))
        else {
            // No mapped terminal event (a backing-off callback should always be on a
            // closed run, so this is defensive) — skip without dropping the entry.
            continue;
        };
        if !tracking.inner.active(&tracked) {
            continue;
        }
        runtime_metrics::record_scanner_dispatched(
            "completion_callback",
            shard_id.map(|s| s.0).unwrap_or(0),
        );
        // Retry deliveries must have the same concurrency shape as first-attempt
        // dispatch. A callback handler may wait until it has received every callback in
        // a batch before replying to any of them (the v1.32.0 callbacks corpus does
        // exactly this). Awaiting one HTTP exchange here would therefore prevent the
        // scanner from issuing the remaining callbacks and deadlock the batch. Temporal
        // executes each invocation task independently; spawn the derived delivery effect
        // just as `DispatchCompletionCallback` does above
        // (`components/callbacks/executors.go @ v1.32.0`).
        let callback = callback.clone();
        let publisher = RuntimeDispatchPublisher::clone(publisher);
        let run_key = entry.run_key;
        let callback_index = entry.callback_index;
        let tracking = tracking.clone();
        let shutdown = tracking.shutdown();
        spawn_dispatch_owned(
            "completion_callback_retry",
            run_key,
            async move {
                if !tracking.inner.active(&tracked) {
                    return;
                }
                publisher
                    .deliver_completion_callback(
                        run_key,
                        callback_index,
                        &callback,
                        &outcome,
                        Some(permit),
                    )
                    .await;
            },
            shutdown,
        );
        fired += 1;
    }
}

/// Background loop that drives `scan_completion_callbacks_at` per active shard on a
/// tracked deadline, with periodic full reconciliation of cached lifecycle state.
pub async fn run_completion_callback_scanner<R>(
    repo: Arc<R>,
    tracking: CompletionCallbackTrackingState,
    publisher: RuntimeDispatchPublisher<R>,
    shard_owner: Arc<RwLock<ShardOwner>>,
    config: CompletionCallbackScannerConfig,
    cancel: CancellationToken,
) where
    R: RunRepository + 'static,
{
    let mut full = crate::deadline_wake::FullPass::new(config.scan_interval, publisher.clock.now());
    loop {
        let now = publisher.clock.now();
        let revision = tracking.wake.begin_plan();
        let delay = tracking.inner.deadline_delay(now, full.remaining(now));
        let delay = tracking.wake.plan(now, revision, delay);
        tokio::select! {
            _ = cancel.cancelled() => break,
            _ = tokio::time::sleep(delay) => {},
            _ = tracking.wake.notify.notified() => {}
            _ = publisher.nexus_broker.breakers.callback_wake.notified() => {
                // Reuse the scanner's per-turn budget for the waiting
                // callbacks. A concurrent replacement keeps its own deadline.
                for entry in tracking.inner.select_active(None, |entry| {
                    entry.value.timing.as_ref().is_some_and(|timing| timing.state == CallbackState::Blocked)
                }) {
                    tracking.inner.request_refresh(
                        &(entry.value.run_key, entry.value.callback_index),
                        &entry,
                    );
                }
            }
        }
        let now = publisher.clock.now();
        tracking.wake.start_scan(now);
        if full.start(now) {
            tracking.begin_full_pass();
        }

        let active_shards: Vec<_> = shard_owner
            .read()
            .expect("shard_owner lock poisoned")
            .active_shards()
            .collect();
        for shard_id in active_shards {
            runtime_metrics::record_scanner_tick("completion_callback", shard_id.0);
            scan_completion_callbacks_at(
                repo.as_ref(),
                &tracking,
                Some(shard_id),
                &publisher,
                &config,
                publisher.clock.now(),
            )
            .await;
        }
    }
}
