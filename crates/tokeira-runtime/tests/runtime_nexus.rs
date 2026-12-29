// Integration test: unwrap is idiomatic in test code (root AGENTS.md §1).
#![allow(clippy::unwrap_used)]
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Instant,
};

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use opentelemetry::{KeyValue, trace::TracerProvider as _};
use proptest::prelude::*;
use time::OffsetDateTime;
use tokeira_kernel::{
    CallbackSpec, CallbackState, CallbackTrigger, CompletionCallback, HistoryEvent,
    HistoryEventKind, Link, LinkWorkflowEventReference, NexusCompletionOutcome, NexusResolution,
    NexusTimeoutType, OnConflictOptions, PendingNexusOperation, ResetRequest, SignalRequest,
    StartRequest, TerminateRequest, WorkflowCommand, WorkflowTaskCompletedRequest,
};
use tokeira_runtime::{
    ActivityTimeoutScannerConfig, COMPLETION_TOKEN_VERSION, CompletionCallbackScannerConfig,
    CompletionContext, CompletionDeliveryOutcome, EndpointTarget, LaneConfig, NexusCancelResult,
    NexusCompletion, NexusCompletionClient, NexusCompletionDeps, NexusCompletionRuntimeConfig,
    NexusCompletionToken, NexusEndpointRegistry, NexusEndpointSpec, NexusEndpointSpecTarget,
    NexusHttpClient, NexusRequestOptions, NexusStartCallback, NexusStartResult,
    NexusTaskCorrelation, NexusTaskRequest, NexusTimeoutScannerConfig, SYSTEM_CALLBACK_URL,
    TimerScannerConfig, TokeiraRuntime, WorkflowTimeoutScannerConfig,
    nexus::{NexusEndpointPage, NexusEndpointRecord, NexusEndpointStore, NexusEndpointStoreError},
};
use tokeira_storage::{CommitResult, InMemoryStore, LeaseRepository, RunRepository, ScanBound};
use tokeira_types::{
    EventPrincipal, ExecutionRef, Memo, NamespaceId, Payload, Payloads, RequestContext, RequestId,
    RunId, RunKey, SearchAttributes, ShardId, TaskQueueName, WorkerIdentity, WorkflowId,
    WorkflowType,
};
use tokio::{runtime::Runtime, sync::Barrier};
use tracing_subscriber::layer::SubscriberExt as _;
use uuid::Uuid;

#[path = "runtime_nexus/missing_endpoint.rs"]
mod missing_endpoint;

/// How long a test waits for a Worker-target Nexus task. The outbound driver
/// publishes it to the broker after the completing call has returned, so on a
/// busy machine it can arrive well after that call. A poll returns as soon as
/// the task arrives, so a passing test never waits this long.
const NEXUS_TASK_WAIT: tokio::time::Duration = tokio::time::Duration::from_secs(2);

/// Build a [`NexusEndpointRegistry`] seeded with `(name, target)` pairs, as the
/// endpoint administration fills it, so dispatch tests resolve endpoints exactly as
/// production does. The Worker target's namespace name is irrelevant to dispatch
/// (only the id + task queue route), so it is left empty.
async fn seed_registry(endpoints: Vec<(&str, EndpointTarget)>) -> NexusEndpointRegistry {
    let registry = NexusEndpointRegistry::default();
    for (name, target) in endpoints {
        let spec_target = match target {
            EndpointTarget::External { address } => {
                NexusEndpointSpecTarget::External { url: address }
            }
            EndpointTarget::Worker {
                namespace_id,
                task_queue,
            } => NexusEndpointSpecTarget::Worker {
                namespace_name: String::new(),
                namespace_id: namespace_id.0.to_string(),
                task_queue: task_queue.0,
            },
        };
        registry
            .create(
                NexusEndpointSpec {
                    name: name.to_string(),
                    description: Vec::new(),
                    target: spec_target,
                },
                0,
            )
            .await
            .expect("seed nexus endpoint");
    }
    registry
}

#[derive(Clone)]
struct MockNexusClient {
    state: Arc<Mutex<MockNexusClientState>>,
}

struct MockNexusClientState {
    start_result: NexusStartResult,
    cancel_ok: bool,
    cancel_failure: Option<tokeira_runtime::NexusHttpFailureBody>,
    deadline: Option<&'static str>,
    timeouts: Vec<NexusRequestOptions>,
    start_trace_headers: Vec<Vec<KeyValue>>,
    callbacks: Vec<(String, String)>,
    start_calls: Vec<(
        String,
        String,
        String,
        String,
        Payloads,
        Option<time::Duration>,
    )>,
    cancel_calls: Vec<(String, String, String)>,
}

impl MockNexusClient {
    fn new(start_result: NexusStartResult, cancel_ok: bool) -> Self {
        Self {
            state: Arc::new(Mutex::new(MockNexusClientState {
                start_result,
                cancel_ok,
                cancel_failure: None,
                deadline: None,
                timeouts: Vec::new(),
                start_trace_headers: Vec::new(),
                callbacks: Vec::new(),
                start_calls: Vec::new(),
                cancel_calls: Vec::new(),
            })),
        }
    }

    fn snapshot(&self) -> (usize, usize) {
        let state = self.state.lock().unwrap();
        (state.start_calls.len(), state.cancel_calls.len())
    }

    fn start_trace_headers(&self) -> Vec<Vec<KeyValue>> {
        self.state.lock().unwrap().start_trace_headers.clone()
    }
}

#[async_trait]
impl NexusHttpClient for MockNexusClient {
    async fn start_operation(
        &self,
        address: &str,
        operation_id: &str,
        service: &str,
        operation: &str,
        input: &Payloads,
        schedule_to_close_timeout: Option<time::Duration>,
        trace_headers: &[KeyValue],
    ) -> Result<NexusStartResult> {
        let mut state = self.state.lock().unwrap();
        state.start_trace_headers.push(trace_headers.to_vec());
        state.start_calls.push((
            address.to_string(),
            operation_id.to_string(),
            service.to_string(),
            operation.to_string(),
            input.clone(),
            schedule_to_close_timeout,
        ));
        if state.deadline == Some("StartOperation") {
            return Err(tokeira_runtime::NexusTransportError::Deadline(
                "context deadline exceeded".into(),
            )
            .into());
        }
        Ok(state.start_result.clone())
    }

    async fn start_with_callback(
        &self,
        address: &str,
        pending: &PendingNexusOperation,
        callback: &NexusStartCallback,
        timeouts: NexusRequestOptions,
        trace_headers: &[KeyValue],
    ) -> Result<NexusStartResult> {
        {
            let mut state = self.state.lock().unwrap();
            state.timeouts.push(timeouts);
            state
                .callbacks
                .push((callback.url.clone(), callback.token.clone()));
        }
        self.start_operation(
            address,
            &pending.operation_id,
            &pending.service,
            &pending.operation,
            &pending.input,
            pending.schedule_to_close_timeout,
            trace_headers,
        )
        .await
    }

    async fn cancel_operation(
        &self,
        address: &str,
        service: &str,
        operation: &str,
        operation_token: &str,
        timeouts: NexusRequestOptions,
        _trace_headers: &[KeyValue],
    ) -> Result<NexusCancelResult> {
        let mut state = self.state.lock().unwrap();
        state.timeouts.push(timeouts);
        let _ = service;
        state.cancel_calls.push((
            address.to_string(),
            operation.to_string(),
            operation_token.to_string(),
        ));
        if state.deadline == Some("CancelOperation") {
            return Err(tokeira_runtime::NexusTransportError::Deadline(
                "context deadline exceeded".into(),
            )
            .into());
        }
        if let Some(failure) = &state.cancel_failure {
            return Ok(NexusCancelResult::HandlerError {
                error_type: "INTERNAL".into(),
                failure: Some(failure.clone()),
                retryable: true,
            });
        }
        if state.cancel_ok {
            Ok(NexusCancelResult::Succeeded)
        } else {
            Err(anyhow!("cancel failed"))
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn nexus_schedule_sync_complete_delivers_completed_resolution() -> Result<()> {
    let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder().build();
    let tracer = provider.tracer("runtime-nexus-test");
    let subscriber =
        tracing_subscriber::registry().with(tracing_opentelemetry::layer().with_tracer(tracer));
    let dispatch = tracing::Dispatch::new(subscriber);
    let _default = tracing::dispatcher::set_default(&dispatch);

    let store = Arc::new(InMemoryStore::default());
    let activity = Link::Activity {
        namespace: "payments".into(),
        activity_id: "charge/one".into(),
        run_id: "activity-run".into(),
    };
    let client = Arc::new(MockNexusClient::new(
        NexusStartResult::SyncCompleted {
            result: payloads("nexus-result"),
            links: vec![activity.clone()],
        },
        true,
    ));
    let mut runtime = runtime_with_nexus(store.clone(), client.clone()).await;
    let namespace_id = NamespaceId::new();
    let workflow_id = WorkflowId("nexus-complete".to_string());

    let run_key = applied_state(
        &runtime
            .start_workflow(start_request(
                namespace_id,
                workflow_id.clone(),
                "req-start",
            ))
            .await?,
    )
    .run_key;
    let task = poll_wft(&runtime, namespace_id, "workflow-q").await?;
    runtime
        .complete_workflow_task(WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token: task.token,
            identity: WorkerIdentity("worker".to_string()),
            sdk_metadata: None,
            metering_metadata: None,
            worker_version: None,
            versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
            deployment_version: None,
            worker_deployment_name: None,
            sticky: None,
            commands: vec![WorkflowCommand::ScheduleNexusOperation {
                operation_id: "op-1".to_string(),
                endpoint: "payments".to_string(),
                service: "charge".to_string(),
                operation: "authorize".to_string(),
                input: payloads("input"),
                schedule_to_close_timeout: Some(time::Duration::seconds(30)),
                schedule_to_start_timeout: None,
                start_to_close_timeout: None,
            }],
            eager_activities: Default::default(),
            inline_workflow_task: None,
            heartbeat: Default::default(),
            force_new_workflow_task: false,
            limits: Default::default(),
            delivered_update_ids: Vec::new(),
            request: tokeira_types::RequestContext::unattributed(time::OffsetDateTime::UNIX_EPOCH),
            now: OffsetDateTime::now_utc(),
            command_annotations: Default::default(),
            command_sizes: Vec::new(),
        })
        .await?;

    wait_for_history(&store, run_key, |history| {
        history.iter().any(|event| {
            matches!(
                &event.kind,
                HistoryEventKind::NexusOperationCompleted { operation_id, links, .. }
                if operation_id == "op-1" && links == std::slice::from_ref(&activity)
            )
        })
    })
    .await?;

    assert_eq!(client.snapshot(), (1, 0));
    let callbacks = client.state.lock().unwrap().callbacks.clone();
    let [(url, token)] = callbacks.as_slice() else {
        panic!("expected exactly one callback")
    };
    assert_eq!(
        url,
        &format!(
            "https://frontend.example/namespaces/backing/nexus/callback?id={}",
            namespace_id.0
        )
    );
    let token = NexusCompletionToken::decode(token)?;
    assert_eq!(token.originator_run_key, run_key);
    assert_eq!(token.namespace_id, Some(namespace_id));
    assert_eq!(token.workflow_id, Some(workflow_id));
    assert_eq!(token.operation_id, "op-1");
    assert_eq!(token.request_id, "op-1");
    assert!(token.scheduled_event_id > 0);
    let trace_headers = client.start_trace_headers();
    let traceparent = trace_headers
        .first()
        .and_then(|headers| {
            headers
                .iter()
                .find(|header| header.key.as_str() == "traceparent")
        })
        .map(|header| header.value.as_str())
        .expect("outbound Nexus dispatch injects the current W3C traceparent");
    assert!(traceparent.starts_with("00-"));
    assert_eq!(traceparent.len(), 55);
    runtime.shutdown_timer_scanner().await?;
    runtime.shutdown_workflow_timeout_scanner().await?;
    runtime.shutdown_nexus_timeout_scanner().await?;
    Ok(())
}

struct CallbackWarnings(tokio::sync::mpsc::UnboundedSender<tokio::time::Instant>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for CallbackWarnings {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        if *event.metadata().level() == tracing::Level::WARN {
            event.record(
                &mut |field: &tracing::field::Field, value: &dyn std::fmt::Debug| {
                    if field.name() == "message"
                        && format!("{value:?}")
                            .contains("policy.nexus_completion.callback_url_template")
                    {
                        self.0.send(tokio::time::Instant::now()).unwrap();
                    }
                },
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn unset_external_callback_retries_with_backoff_without_an_operation_attempt() -> Result<()> {
    let (tx, mut warnings) = tokio::sync::mpsc::unbounded_channel();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(CallbackWarnings(tx)));
    let recorder = DebuggingRecorder::new();
    let _metrics = metrics::set_default_local_recorder(&recorder);
    let store = Arc::new(InMemoryStore::default());
    let client = Arc::new(MockNexusClient::new(
        NexusStartResult::SyncCompleted {
            result: payloads("unexpected"),
            links: vec![],
        },
        true,
    ));
    let runtime = runtime_with_external_template(
        store.clone(),
        client.clone(),
        None,
        tokeira_clock::system_clock(),
    )
    .await;
    let ns = NamespaceId::new();
    let run = applied_state(
        &runtime
            .start_workflow(start_request(
                ns,
                WorkflowId("external-no-template".into()),
                "start",
            ))
            .await?,
    )
    .run_key;
    finish_task(
        &runtime,
        ns,
        vec![WorkflowCommand::ScheduleNexusOperation {
            operation_id: "scheduled".into(),
            endpoint: "payments".into(),
            service: "charge".into(),
            operation: "authorize".into(),
            input: payloads("input"),
            schedule_to_close_timeout: None,
            schedule_to_start_timeout: None,
            start_to_close_timeout: None,
        }],
    )
    .await?;
    let scheduled = store.load_run(run).await?;
    let tokeira_kernel::LoadedRun::Existing(state) = &scheduled else {
        panic!("missing caller")
    };
    let pending = &state.pending_nexus_operations["scheduled"];
    assert!(!pending.started);
    assert_eq!(pending.attempt, 0);
    assert!(pending.last_attempt_failure.is_none());
    assert!(pending.next_attempt_at.is_none());

    let [first, second, third] =
        tokio::time::timeout(tokio::time::Duration::from_secs(10), async {
            [
                warnings.recv().await.unwrap(),
                warnings.recv().await.unwrap(),
                warnings.recv().await.unwrap(),
            ]
        })
        .await?;
    assert!(second - first >= tokio::time::Duration::from_secs(2));
    assert!(third - second >= tokio::time::Duration::from_secs(4));
    assert_eq!(client.snapshot(), (0, 0));
    let tokeira_kernel::LoadedRun::Existing(after) = store.load_run(run).await? else {
        panic!("missing caller")
    };
    assert_eq!(after.transition_seq, state.transition_seq);
    assert_eq!(&after.pending_nexus_operations["scheduled"], pending);
    for (key, _, _, _) in recorder.snapshotter().snapshot().into_vec() {
        assert!(!matches!(
            key.key().name(),
            tokeira_runtime::metrics::NEXUS_OUTBOUND_REQUESTS_TOTAL
                | tokeira_runtime::metrics::NEXUS_OUTBOUND_LATENCY_SECONDS
        ));
    }
    Ok(())
}

/// Endpoints in a store that can stop answering. It says when it is asked for one.
#[derive(Debug)]
struct SometimesSilent {
    endpoints: InMemoryStore,
    silent: AtomicBool,
    /// It answers, but not the question since when the endpoints are complete.
    silent_on_the_end: AtomicBool,
    /// Once a name isn't found, the endpoint with this ID goes and this one is made.
    after_a_miss: Mutex<Option<(String, NexusEndpointSpec)>>,
    asked: tokio::sync::mpsc::UnboundedSender<(String, tokio::time::Instant)>,
}

#[async_trait]
impl NexusEndpointStore for SometimesSilent {
    async fn find_by_name(
        &self,
        name: &str,
    ) -> Result<Option<NexusEndpointRecord>, NexusEndpointStoreError> {
        let ask = (name.to_owned(), tokio::time::Instant::now());
        self.asked.send(ask).unwrap();
        if self.silent.load(Ordering::SeqCst) {
            return Err(anyhow!("connection reset").into());
        }
        let found = self.endpoints.find_by_name(name).await?;
        if found.is_none() {
            let change = self.after_a_miss.lock().unwrap().take();
            if let Some((id, spec)) = change {
                self.endpoints.delete(&id).await?;
                self.endpoints.create(spec, 3).await?;
            }
        }
        Ok(found)
    }
    async fn complete_since(&self) -> Result<Option<OffsetDateTime>, NexusEndpointStoreError> {
        if self.silent.load(Ordering::SeqCst) || self.silent_on_the_end.load(Ordering::SeqCst) {
            return Err(anyhow!("connection reset").into());
        }
        self.endpoints.complete_since().await
    }
    async fn create(
        &self,
        _: NexusEndpointSpec,
        _: i64,
    ) -> Result<NexusEndpointRecord, NexusEndpointStoreError> {
        unreachable!("the dispatch only looks endpoints up")
    }
    async fn get(&self, id: &str) -> Result<NexusEndpointRecord, NexusEndpointStoreError> {
        let ask = (format!("ID {id}"), tokio::time::Instant::now());
        self.asked.send(ask).unwrap();
        if self.silent.load(Ordering::SeqCst) {
            return Err(anyhow!("connection reset").into());
        }
        self.endpoints.get(id).await
    }
    async fn update(
        &self,
        _: &str,
        _: i64,
        _: NexusEndpointSpec,
        _: i64,
    ) -> Result<NexusEndpointRecord, NexusEndpointStoreError> {
        unreachable!("the dispatch only looks endpoints up")
    }
    async fn delete(&self, _: &str) -> Result<(), NexusEndpointStoreError> {
        unreachable!("the dispatch only looks endpoints up")
    }
    async fn list(
        &self,
        _: Option<&str>,
        _: usize,
    ) -> Result<NexusEndpointPage, NexusEndpointStoreError> {
        unreachable!("the dispatch only looks endpoints up")
    }
}

// v1.32.0 returns such an error from the task, which runs again, and records
// nothing (components/nexusoperations/executors.go:183-191,703-712 @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn an_endpoint_lookup_without_an_answer_fails_no_attempt() -> Result<()> {
    let (asked, mut lookups) = tokio::sync::mpsc::unbounded_channel();
    let endpoints = Arc::new(SometimesSilent {
        endpoints: InMemoryStore::default(),
        silent: AtomicBool::new(true),
        silent_on_the_end: AtomicBool::new(false),
        after_a_miss: Mutex::default(),
        asked,
    });
    let spec = NexusEndpointSpec {
        name: "payments".into(),
        description: Vec::new(),
        target: NexusEndpointSpecTarget::External {
            url: "http://payments".into(),
        },
    };
    endpoints.endpoints.create(spec, 1).await?;
    let store = Arc::new(InMemoryStore::default());
    let client = Arc::new(MockNexusClient::new(
        NexusStartResult::AsyncAccepted {
            operation_token: "handler".into(),
            links: vec![],
        },
        true,
    ));
    let runtime = runtime_with_external_registry(
        store.clone(),
        client.clone(),
        Some(CALLBACK_TEMPLATE),
        NexusEndpointRegistry::new(endpoints.clone()),
        tokeira_clock::system_clock(),
    );
    let ns = NamespaceId::new();
    let workflow = WorkflowId("silent-endpoints".into());
    let run = applied_state(
        &runtime
            .start_workflow(start_request(ns, workflow, "start"))
            .await?,
    )
    .run_key;
    let state = async || match store.load_run(run).await.unwrap() {
        tokeira_kernel::LoadedRun::Existing(state) => state,
        tokeira_kernel::LoadedRun::Absent => panic!("missing caller"),
    };
    // Three lookups that begin from now on, so that two of them have had their effect.
    let mut three_lookups = async || {
        while lookups.try_recv().is_ok() {}
        let waits = tokio::time::Duration::from_secs(60);
        for _ in 0..3 {
            tokio::time::timeout(waits, lookups.recv()).await.unwrap();
        }
    };

    finish_task(
        &runtime,
        ns,
        vec![WorkflowCommand::ScheduleNexusOperation {
            operation_id: "op".into(),
            endpoint: "payments".into(),
            service: "charge".into(),
            operation: "authorize".into(),
            input: payloads("input"),
            schedule_to_close_timeout: None,
            schedule_to_start_timeout: None,
            start_to_close_timeout: None,
        }],
    )
    .await?;
    let scheduled = state().await;
    three_lookups().await;
    let after = state().await;
    assert_eq!(after.transition_seq, scheduled.transition_seq);
    let pending = &after.pending_nexus_operations["op"];
    assert_eq!(pending, &scheduled.pending_nexus_operations["op"]);
    assert_eq!(pending.attempt, 0);
    assert!(pending.last_attempt_failure.is_none());
    assert_eq!(client.snapshot(), (0, 0));

    endpoints.silent.store(false, Ordering::SeqCst);
    wait_for_history(&store, run, |history| {
        let mut kinds = history.iter().map(|event| &event.kind);
        kinds.any(|kind| matches!(kind, HistoryEventKind::NexusOperationStarted { .. }))
    })
    .await?;
    assert_eq!(client.snapshot(), (1, 0));

    // The entry that the start has read ends first. Then the cancellation asks.
    let task = poll_wft(&runtime, ns, "workflow-q").await?;
    endpoints.silent.store(true, Ordering::SeqCst);
    tokio::time::advance(tokio::time::Duration::from_secs(2)).await;
    let scheduled_event_id = after.pending_nexus_operations["op"].scheduled_event_id;
    finish_polled_task(
        &runtime,
        task,
        vec![WorkflowCommand::CancelNexusOperation { scheduled_event_id }],
    )
    .await?;
    let requested = state().await;
    three_lookups().await;
    let after = state().await;
    assert_eq!(after.transition_seq, requested.transition_seq);
    let cancellation = after.pending_nexus_operations["op"].cancellation.as_ref();
    let cancellation = cancellation.expect("the cancellation is still wanted");
    assert_eq!(cancellation.attempt, 0);
    assert!(cancellation.last_attempt_failure.is_none());
    assert_eq!(client.snapshot(), (1, 0));

    endpoints.silent.store(false, Ordering::SeqCst);
    wait_for_history(&store, run, |history| {
        let mut kinds = history.iter().map(|event| &event.kind);
        kinds.any(|kind| {
            matches!(
                kind,
                HistoryEventKind::NexusOperationCancelRequestCompleted { .. }
            )
        })
    })
    .await?;
    assert_eq!(client.snapshot(), (1, 1));
    Ok(())
}

fn external_operation() -> WorkflowCommand {
    WorkflowCommand::ScheduleNexusOperation {
        operation_id: "op".into(),
        endpoint: "payments".into(),
        service: "charge".into(),
        operation: "authorize".into(),
        input: payloads("input"),
        schedule_to_close_timeout: Some(time::Duration::seconds(30)),
        schedule_to_start_timeout: None,
        start_to_close_timeout: Some(time::Duration::seconds(1)),
    }
}

fn assert_timeout_metrics(
    recorder: &DebuggingRecorder,
    method: &str,
    outcome: &str,
    kind: Option<&str>,
) {
    let mut outbound = 0;
    let mut timed_out = 0;
    for (key, _, _, value) in recorder.snapshotter().snapshot().into_vec() {
        let labels = key
            .key()
            .labels()
            .map(|l| (l.key(), l.value()))
            .collect::<std::collections::HashMap<_, _>>();
        match key.key().name() {
            tokeira_runtime::metrics::NEXUS_OUTBOUND_REQUESTS_TOTAL
                if labels["method"] == method =>
            {
                assert_eq!(labels["outcome"], outcome);
                assert_eq!(value, DebugValue::Counter(1));
                outbound += 1;
            }
            tokeira_runtime::metrics::NEXUS_OPERATION_TIMEOUT_TOTAL => {
                assert_eq!(Some(labels["timeout_type"]), kind);
                assert_eq!(value, DebugValue::Counter(1));
                timed_out += 1;
            }
            _ => {}
        }
    }
    assert_eq!(outbound, 1);
    assert_eq!(timed_out, usize::from(kind.is_some()));
}

#[tokio::test]
async fn synchronous_canceled_start_retains_the_handler_cause_after_history_reload() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let client = Arc::new(MockNexusClient::new(
        NexusStartResult::SyncCanceled {
            failure: serde_json::from_value(serde_json::json!({
                "metadata":{"type":"temporal.api.failure.v1.Failure"},
                "message":"canceled by handler","stackTrace":"frame",
                "details":{"applicationFailureInfo":{"type":"Legacy"}},
                "cause":{"metadata":{"type":"temporal.api.failure.v1.Failure"},
                    "message":"reason","details":{"applicationFailureInfo":{"type":"MyError"}}}
            }))?,
        },
        true,
    ));
    let runtime = runtime_with_nexus(store.clone(), client).await;
    let ns = NamespaceId::new();
    let run = applied_state(
        &runtime
            .start_workflow(start_request(ns, WorkflowId("canceled".into()), "start"))
            .await?,
    )
    .run_key;
    finish_task(&runtime, ns, vec![external_operation()]).await?;
    let _ = poll_wft(&runtime, ns, "workflow-q").await?;
    let events = store.read_history(run, 0, 64).await?;
    let bytes = tokeira_storage::codec::encode_history_events(&events)?;
    let restored = tokeira_storage::codec::decode_history_events(run, &bytes)?;
    let failure = restored
        .iter()
        .find_map(|event| match &event.kind {
            HistoryEventKind::NexusOperationCanceledWithFailure { failure, .. } => Some(
                tokeira_proto::conversions::common::payload_to_failure(failure),
            ),
            _ => None,
        })
        .unwrap();
    assert!(
        matches!(failure.failure_info, Some(tokeira_proto::failure::failure::FailureInfo::NexusOperationExecutionFailureInfo(info)) if info.endpoint=="payments")
    );
    let cause = failure.cause.unwrap();
    assert_eq!(cause.message, "canceled by handler");
    assert_eq!(cause.stack_trace, "frame");
    assert!(matches!(
        cause.failure_info,
        Some(tokeira_proto::failure::failure::FailureInfo::CanceledFailureInfo(_))
    ));
    assert!(
        matches!(cause.cause.unwrap().failure_info, Some(tokeira_proto::failure::failure::FailureInfo::ApplicationFailureInfo(info)) if info.r#type=="MyError")
    );
    Ok(())
}

#[tokio::test]
async fn http_start_below_minimum_commits_typed_timeout_without_sending() -> Result<()> {
    for (start, kind, tag) in [
        (
            Some(time::Duration::seconds(2)),
            NexusTimeoutType::ScheduleToStart,
            "ScheduleToStart",
        ),
        (None, NexusTimeoutType::ScheduleToClose, "ScheduleToClose"),
    ] {
        let recorder = DebuggingRecorder::new();
        let _metrics = metrics::set_default_local_recorder(&recorder);
        let store = Arc::new(InMemoryStore::default());
        let client = Arc::new(MockNexusClient::new(
            NexusStartResult::SyncFailed {
                failure: Default::default(),
            },
            true,
        ));
        let runtime = runtime_with_nexus(store.clone(), client.clone()).await;
        let ns = NamespaceId::new();
        let mut request = start_request(ns, WorkflowId("short-run".into()), "start");
        request.workflow_run_timeout = Some(time::Duration::seconds(1));
        let run = applied_state(&runtime.start_workflow(request).await?).run_key;
        let mut command = external_operation();
        let WorkflowCommand::ScheduleNexusOperation {
            schedule_to_start_timeout,
            ..
        } = &mut command
        else {
            unreachable!()
        };
        *schedule_to_start_timeout = start;
        finish_task(&runtime, ns, vec![command]).await?;
        let _ = poll_wft(&runtime, ns, "workflow-q").await?;
        assert!(store.read_history(run, 0, 64).await?.iter().any(|event| matches!(
            event.kind, HistoryEventKind::NexusOperationTimedOut { timeout_type, .. } if timeout_type == kind
        )));
        assert_eq!(client.snapshot(), (0, 0));
        assert_timeout_metrics(&recorder, "StartOperation", "operation-timeout", Some(tag));
    }
    Ok(())
}

#[tokio::test]
async fn http_cancel_below_minimum_fails_only_the_cancellation_without_sending() -> Result<()> {
    let recorder = DebuggingRecorder::new();
    let _metrics = metrics::set_default_local_recorder(&recorder);
    let store = Arc::new(InMemoryStore::default());
    let client = Arc::new(MockNexusClient::new(
        NexusStartResult::AsyncAccepted {
            operation_token: "handler".into(),
            links: vec![],
        },
        true,
    ));
    let runtime = runtime_with_nexus(store.clone(), client.clone()).await;
    let ns = NamespaceId::new();
    let run = applied_state(
        &runtime
            .start_workflow(start_request(
                ns,
                WorkflowId("short-cancel".into()),
                "start",
            ))
            .await?,
    )
    .run_key;
    finish_task(&runtime, ns, vec![external_operation()]).await?;
    let task = poll_wft(&runtime, ns, "workflow-q").await?;
    let scheduled_event_id = store
        .read_history(run, 0, 64)
        .await?
        .iter()
        .find(|e| matches!(e.kind, HistoryEventKind::NexusOperationScheduled { .. }))
        .unwrap()
        .event_id;
    finish_polled_task(
        &runtime,
        task,
        vec![WorkflowCommand::CancelNexusOperation { scheduled_event_id }],
    )
    .await?;
    let failure = tokio::time::timeout(NEXUS_TASK_WAIT, async {
        loop {
            for event in store.read_history(run, 0, 64).await.unwrap() {
                if let HistoryEventKind::NexusOperationCancelRequestFailed { failure, .. } =
                    event.kind
                {
                    return tokeira_proto::conversions::common::payload_to_failure(&failure);
                }
            }
            tokio::task::yield_now().await;
        }
    })
    .await?;
    assert_eq!(
        failure.message,
        "not enough time to execute another request before ScheduleToClose timeout"
    );
    assert!(
        matches!(failure.failure_info, Some(tokeira_proto::failure::failure::FailureInfo::ApplicationFailureInfo(info))
        if info.r#type == "CallError" && info.non_retryable)
    );
    let tokeira_kernel::LoadedRun::Existing(state) = store.load_run(run).await? else {
        panic!("missing run")
    };
    assert!(state.pending_nexus_operations["op"].started);
    assert_eq!(client.snapshot(), (1, 0));
    assert_eq!(
        client.state.lock().unwrap().timeouts[0]
            .headers
            .get("operation-timeout")
            .map(String::as_str),
        Some("1000ms")
    );
    assert_timeout_metrics(&recorder, "CancelOperation", "operation-timeout", None);
    Ok(())
}

#[tokio::test]
async fn http_deadline_retries_start_and_cancel_without_terminal_history() -> Result<()> {
    for method in ["StartOperation", "CancelOperation"] {
        let recorder = DebuggingRecorder::new();
        let _metrics = metrics::set_default_local_recorder(&recorder);
        let store = Arc::new(InMemoryStore::default());
        let client = Arc::new(MockNexusClient::new(
            NexusStartResult::AsyncAccepted {
                operation_token: "handler".into(),
                links: Vec::new(),
            },
            true,
        ));
        client.state.lock().unwrap().deadline = Some(method);
        let runtime = runtime_with_nexus(store.clone(), client).await;
        let ns = NamespaceId::new();
        let run = applied_state(
            &runtime
                .start_workflow(start_request(
                    ns,
                    WorkflowId("request-deadline".into()),
                    "start",
                ))
                .await?,
        )
        .run_key;
        let mut command = external_operation();
        if let WorkflowCommand::ScheduleNexusOperation {
            start_to_close_timeout,
            ..
        } = &mut command
        {
            *start_to_close_timeout = None;
        }
        finish_task(&runtime, ns, vec![command]).await?;
        let cancel = method == "CancelOperation";
        if cancel {
            let task = poll_wft(&runtime, ns, "workflow-q").await?;
            let tokeira_kernel::LoadedRun::Existing(state) = store.load_run(run).await? else {
                panic!("missing run")
            };
            let scheduled_event_id = state.pending_nexus_operations["op"].scheduled_event_id;
            finish_polled_task(
                &runtime,
                task,
                vec![WorkflowCommand::CancelNexusOperation { scheduled_event_id }],
            )
            .await?;
        }
        let state = wait_for_run(&store, run, |state| {
            state.pending_nexus_operations.get("op").is_some_and(|op| {
                if cancel {
                    op.cancellation
                        .as_ref()
                        .is_some_and(|c| c.next_attempt_at.is_some())
                } else {
                    op.next_attempt_at.is_some()
                }
            })
        })
        .await?;
        let op = &state.pending_nexus_operations["op"];
        let (failure, expected) = if cancel {
            let cancellation = op.cancellation.as_ref().unwrap();
            assert_eq!(cancellation.attempt, 1);
            (
                cancellation.last_attempt_failure.as_ref().unwrap(),
                "context deadline exceeded",
            )
        } else {
            assert_eq!(op.attempt, 1);
            (
                op.last_attempt_failure.as_ref().unwrap(),
                "request timed out",
            )
        };
        let failure = tokeira_proto::conversions::common::payload_to_failure(failure);
        assert_eq!(failure.message, expected);
        assert!(
            matches!(failure.failure_info, Some(tokeira_proto::failure::failure::FailureInfo::ApplicationFailureInfo(info))
            if info.r#type == "CallError" && !info.non_retryable)
        );
        assert!(
            !store
                .read_history(run, 0, 64)
                .await?
                .iter()
                .any(|event| matches!(
                    event.kind,
                    HistoryEventKind::NexusOperationFailed { .. }
                        | HistoryEventKind::NexusOperationCancelRequestFailed { .. }
                        | HistoryEventKind::NexusOperationTimedOut { .. }
                ))
        );
        assert_timeout_metrics(&recorder, method, "request-timeout", None);
    }
    Ok(())
}

async fn worker_registry(namespace_id: NamespaceId) -> NexusEndpointRegistry {
    seed_registry(vec![(
        "payments",
        EndpointTarget::Worker {
            namespace_id,
            task_queue: TaskQueueName("nexus-q".into()),
        },
    )])
    .await
}

#[tokio::test]
async fn invalid_http_value_backs_off_before_external_or_worker_delivery() -> Result<()> {
    for worker in [false, true] {
        let store = Arc::new(InMemoryStore::default());
        let client = Arc::new(tokeira_runtime::HttpNexusClient::new());
        let ns = NamespaceId::new();
        let runtime = if worker {
            runtime_with_registry(store.clone(), client, worker_registry(ns).await)
        } else {
            runtime_with_nexus(store.clone(), client).await
        };
        let run = applied_state(
            &runtime
                .start_workflow(start_request(
                    ns,
                    WorkflowId("invalid-header".into()),
                    "start",
                ))
                .await?,
        )
        .run_key;
        let task = poll_wft(&runtime, ns, "workflow-q").await?;
        finish_with_headers(
            &runtime,
            task,
            vec![external_operation()],
            [("x-tenant".into(), "secret\nvalue".into())].into(),
        )
        .await?;
        let state = wait_for_run(&store, run, |state| {
            state
                .pending_nexus_operations
                .get("op")
                .is_some_and(|op| op.next_attempt_at.is_some())
        })
        .await?;
        let op = &state.pending_nexus_operations["op"];
        assert_eq!(op.attempt, 1);
        let failure = tokeira_proto::conversions::common::payload_to_failure(
            op.last_attempt_failure.as_ref().unwrap(),
        );
        if worker {
            assert!(
                failure
                    .message
                    .starts_with(r#"Post "http://127.0.0.1:7253/nexus/endpoints/"#),
                "{}",
                failure.message
            );
            assert!(
                failure
                    .message
                    .contains("?callback=temporal%3A%2F%2Fsystem")
            );
        } else {
            assert!(failure.message.starts_with(r#"Post "http://payments/"#));
            assert!(
                failure
                    .message
                    .contains("?callback=https%3A%2F%2Ffrontend.example")
            );
        }
        assert!(
            failure
                .message
                .ends_with(r#"": net/http: invalid header field value for "X-Tenant""#)
        );
        assert!(!failure.message.contains("secret"));
        assert!(
            runtime
                .nexus_task_broker()
                .poll(
                    ns,
                    TaskQueueName("nexus-q".into()),
                    std::time::Duration::ZERO
                )
                .await
                .is_none()
        );
    }
    Ok(())
}

#[derive(Debug)]
struct NexusClock(Mutex<OffsetDateTime>);

impl tokeira_clock::Clock for NexusClock {
    fn now(&self) -> OffsetDateTime {
        *self.0.lock().unwrap()
    }
}

async fn nexus_owner(
    store: Arc<InMemoryStore>,
    ns: NamespaceId,
    owner: &str,
    clock: Arc<NexusClock>,
) -> TokeiraRuntime<InMemoryStore> {
    TokeiraRuntime::new_with_nexus_and_shards_and_endpoint(
        store,
        1,
        LaneConfig {
            controller_managed_placement: true,
            ..Default::default()
        },
        TimerScannerConfig::default(),
        WorkflowTimeoutScannerConfig::default(),
        ActivityTimeoutScannerConfig::default(),
        NexusTimeoutScannerConfig::default(),
        worker_registry(ns).await,
        Arc::new(tokeira_runtime::NoopNexusHttpClient),
        NexusCompletionDeps::default(),
        1,
        owner.into(),
        "127.0.0.1:0".into(),
        false,
        Some(Arc::new(CallbackNamespaces)),
        clock,
    )
}

async fn fail_worker_conversions(
    runtime: &TokeiraRuntime<InMemoryStore>,
    ns: NamespaceId,
    failures: std::ops::RangeInclusive<usize>,
) -> Result<()> {
    let broker = runtime.nexus_task_broker();
    for failure in failures {
        if failure > 10 {
            tokio::time::advance(std::time::Duration::from_secs(181)).await;
        }
        let task = broker
            .poll(ns, TaskQueueName("nexus-q".into()), NEXUS_TASK_WAIT)
            .await
            .unwrap_or_else(|| panic!("missing invocation {failure}"));
        let Some(NexusTaskCorrelation::Workflow {
            authority: Some(authority),
            attempt,
            ..
        }) = broker.consume(&task.token.task_id).await
        else {
            panic!("missing workflow delivery")
        };
        assert_eq!(attempt.generation, 0);
        let committed = runtime
            .resolve_nexus_worker_result(
                authority,
                tokeira_runtime::NexusWorkerResult::ConversionFailed(format!(
                    "invalid reply {failure}"
                )),
            )
            .await?;
        assert_eq!(committed, failure == 70);
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn nexus_stop_survives_renewal_takeover_and_snapshot_recovery() -> Result<()> {
    let recorder = DebuggingRecorder::new();
    let _metrics = metrics::set_default_local_recorder(&recorder);
    let clock = Arc::new(NexusClock(Mutex::new(OffsetDateTime::now_utc())));
    let store = Arc::new(InMemoryStore::with_shard_count(1).with_clock(clock.clone()));
    let ns = NamespaceId::new();
    let home = ShardId(0);
    let first = nexus_owner(store.clone(), ns, "first", clock.clone()).await;
    let epoch = first.acquire_shard(home).await?;
    let run = applied_state(
        &first
            .start_workflow(start_request(ns, WorkflowId("conversion".into()), "start"))
            .await?,
    )
    .run_key;
    finish_task(&first, ns, vec![external_operation()]).await?;
    *clock.0.lock().unwrap() = OffsetDateTime::now_utc();
    let history = store.read_history(run, 0, 64).await?;
    fail_worker_conversions(&first, ns, 1..=69).await?;
    first.relinquish_shard(home).await;
    store.relinquish_bundle(home, "first".into(), epoch).await?;

    let second = nexus_owner(store.clone(), ns, "second", clock.clone()).await;
    let epoch = second.acquire_shard(home).await?;
    fail_worker_conversions(&second, ns, 1..=69).await?;
    assert_eq!(
        store
            .renew_bundle(home, "second".into(), epoch, "127.0.0.1:0".into(), None)
            .await?,
        tokeira_storage::LeaseOutcome::Renewed { epoch }
    );
    fail_worker_conversions(&second, ns, 70..=70).await?;
    assert_delivery_stops(&recorder, "StartOperation", 1);
    let broker = second.nexus_task_broker();
    let queue = TaskQueueName("nexus-q".into());
    assert_eq!(store.read_history(run, 0, 64).await?, history);
    let tokeira_kernel::LoadedRun::Existing(state) = store.load_run(run).await? else {
        panic!("missing run")
    };
    let op = &state.pending_nexus_operations["op"];
    assert!(op.delivery_stopped);
    assert!(!op.started);
    assert_eq!(op.attempt, 0);
    assert!(op.last_attempt_failure.is_none() && op.next_attempt_at.is_none());
    assert!(
        store
            .read_operation_page(
                home,
                tokeira_kernel::OperationKind::NexusStart,
                ScanBound::Capture,
                None,
                1
            )
            .await?
            .rows
            .is_empty()
    );
    assert_eq!(
        store
            .renew_bundle(home, "second".into(), epoch, "127.0.0.1:0".into(), None)
            .await?,
        tokeira_storage::LeaseOutcome::Renewed { epoch }
    );
    assert!(
        broker
            .poll(ns, queue.clone(), NEXUS_TASK_WAIT)
            .await
            .is_none()
    );
    second.relinquish_shard(home).await;
    store
        .relinquish_bundle(home, "second".into(), epoch)
        .await?;

    let restored =
        Arc::new(InMemoryStore::from_snapshot(&store.snapshot().await?)?.with_clock(clock.clone()));
    for (storage, restart) in [(store.clone(), false), (restored, true)] {
        let next = nexus_owner(storage.clone(), ns, "next", clock.clone()).await;
        next.acquire_shard(home).await?;
        assert!(
            storage
                .read_operation_page(
                    home,
                    tokeira_kernel::OperationKind::NexusStart,
                    ScanBound::Capture,
                    None,
                    1
                )
                .await?
                .rows
                .is_empty()
        );
        assert!(
            next.nexus_task_broker()
                .poll(ns, queue.clone(), NEXUS_TASK_WAIT)
                .await
                .is_none()
        );
        assert_eq!(storage.read_history(run, 0, 64).await?, history);
        if restart {
            *clock.0.lock().unwrap() = op.scheduled_at + time::Duration::seconds(31);
            tokio::time::advance(std::time::Duration::from_secs(31)).await;
            assert!(
                next.nexus_task_broker()
                    .poll(ns, queue.clone(), NEXUS_TASK_WAIT)
                    .await
                    .is_none()
            );
            assert!(nexus_history_has_timeout(&storage, run, "op").await?);
        } else {
            assert!(
                next.resolve_nexus_operation(
                    run,
                    op.operation_id.clone(),
                    op.scheduled_event_id,
                    None,
                    NexusResolution::CompletionReceived {
                        namespace_id: Some(ns),
                        workflow_id: Some(state.workflow_id.clone()),
                        operation_token: "async".into(),
                        start_time: None,
                        start_links: Vec::new(),
                        outcome: NexusCompletionOutcome::Succeeded {
                            result: Payloads::default()
                        },
                    }
                )
                .await?
            );
        }
        let tokeira_kernel::LoadedRun::Existing(state) = storage.load_run(run).await? else {
            panic!("missing run")
        };
        assert!(state.pending_nexus_operations.is_empty());
        next.relinquish_shard(home).await;
    }
    assert_delivery_stops(&recorder, "StartOperation", 1);
    Ok(())
}

#[derive(Debug)]
struct StopLog {
    level: tracing::Level,
    fields: std::collections::BTreeMap<&'static str, String>,
}

struct StopLogs(tokio::sync::mpsc::UnboundedSender<StopLog>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for StopLogs {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        if event
            .metadata()
            .fields()
            .field("unexpected_error_attempts")
            .is_none()
        {
            return;
        }
        let mut log = StopLog {
            level: *event.metadata().level(),
            fields: Default::default(),
        };
        event.record(
            &mut |field: &tracing::field::Field, value: &dyn std::fmt::Debug| {
                log.fields.insert(
                    field.name(),
                    format!("{value:?}").trim_matches('"').to_owned(),
                );
            },
        );
        self.0.send(log).unwrap();
    }
}

fn assert_stop_log(log: StopLog, state: &tokeira_kernel::WorkflowState, kind: &str, error: &str) {
    assert_eq!(log.level, tracing::Level::ERROR);
    assert_eq!(log.fields["namespace"], "backing");
    assert_eq!(log.fields["namespace_id"], state.namespace_id.0.to_string());
    assert_eq!(log.fields["workflow_id"], state.workflow_id.0);
    assert_eq!(log.fields["run_id"], state.run_id.0.to_string());
    assert_eq!(log.fields["operation_id"], "op");
    assert_eq!(log.fields["kind"], kind);
    assert_eq!(log.fields["attempt"], "0");
    assert_eq!(log.fields["unexpected_error_attempts"], "70");
    assert_eq!(log.fields["error"], error);
    assert!(log.fields["message"].contains(
        "The operation stays pending until it completes, times out or is canceled, or the run is reset."
    ));
}

#[tokio::test(start_paused = true)]
async fn nexus_stop_counts_and_logs_only_when_the_write_retry_commits() -> Result<()> {
    let (tx, mut logs) = tokio::sync::mpsc::unbounded_channel();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(StopLogs(tx)));
    let recorder = DebuggingRecorder::new();
    let _metrics = metrics::set_default_local_recorder(&recorder);
    let clock = Arc::new(NexusClock(Mutex::new(OffsetDateTime::now_utc())));
    let store = Arc::new(InMemoryStore::with_shard_count(1).with_clock(clock.clone()));
    let ns = NamespaceId::new();
    let runtime = nexus_owner(store.clone(), ns, "owner", clock.clone()).await;
    runtime.acquire_shard(ShardId(0)).await?;
    let run = applied_state(
        &runtime
            .start_workflow(start_request(ns, WorkflowId("retry-stop".into()), "start"))
            .await?,
    )
    .run_key;
    finish_task(&runtime, ns, vec![external_operation()]).await?;
    *clock.0.lock().unwrap() = OffsetDateTime::now_utc();
    fail_worker_conversions(&runtime, ns, 1..=69).await?;
    store
        .inject_conflict(run, LaneConfig::default().max_occ_retries as usize + 1)
        .await;
    let error = fail_worker_conversions(&runtime, ns, 70..=70)
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("lane OCC retry exhausted"),
        "{error:#}"
    );
    let tokeira_kernel::LoadedRun::Existing(state) = store.load_run(run).await? else {
        panic!("missing run")
    };
    assert!(!state.pending_nexus_operations["op"].delivery_stopped);
    assert_delivery_stops(&recorder, "StartOperation", 0);
    assert!(logs.is_empty());

    let log = tokio::time::timeout(NEXUS_TASK_WAIT, logs.recv())
        .await?
        .unwrap();
    assert_stop_log(log, &state, "start", "invalid reply 70");
    let tokeira_kernel::LoadedRun::Existing(state) = store.load_run(run).await? else {
        panic!("missing run")
    };
    assert!(state.pending_nexus_operations["op"].delivery_stopped);
    assert!(
        runtime
            .nexus_task_broker()
            .poll(ns, TaskQueueName("nexus-q".into()), NEXUS_TASK_WAIT)
            .await
            .is_none()
    );
    assert_delivery_stops(&recorder, "StartOperation", 1);
    assert!(logs.is_empty());
    Ok(())
}

async fn stop_http_delivery(
    store: &Arc<InMemoryStore>,
    ns: NamespaceId,
    cancel: bool,
) -> Result<(TokeiraRuntime<InMemoryStore>, Arc<MockNexusClient>, RunKey)> {
    let (tx, mut logs) = tokio::sync::mpsc::unbounded_channel();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(StopLogs(tx)));
    let recorder = DebuggingRecorder::new();
    let _metrics = metrics::set_default_local_recorder(&recorder);
    let malformed = tokeira_runtime::NexusHttpFailureBody::from_completion(
        br#"{"metadata":{"type":"nexus.HandlerError"},"details":{"encodedAttributes":"!"}}"#,
    )?;
    let error = tokeira_runtime::publisher::nexus_failure_to_temporal(&malformed).unwrap_err();
    let client = Arc::new(MockNexusClient::new(
        if cancel {
            NexusStartResult::AsyncAccepted {
                operation_token: "async".into(),
                links: vec![],
            }
        } else {
            NexusStartResult::SyncFailed {
                failure: malformed.clone(),
            }
        },
        false,
    ));
    client.state.lock().unwrap().cancel_failure = Some(malformed);
    let clock = Arc::new(NexusClock(Mutex::new(
        OffsetDateTime::now_utc() + time::Duration::SECOND,
    )));
    let runtime = if cancel {
        runtime_with_external_template(
            store.clone(),
            client.clone(),
            Some(CALLBACK_TEMPLATE),
            clock.clone(),
        )
        .await
    } else {
        runtime_with_nexus(store.clone(), client.clone()).await
    };
    let mut request = start_request(ns, WorkflowId("http-conversion".into()), "start");
    request.run_key = RunKey::derive(ns, &request.workflow_id, request.run_id);
    let run = applied_state(&runtime.start_workflow(request).await?).run_key;
    let mut command = external_operation();
    if let WorkflowCommand::ScheduleNexusOperation {
        start_to_close_timeout,
        schedule_to_close_timeout,
        ..
    } = &mut command
    {
        *start_to_close_timeout = None;
        if cancel {
            *schedule_to_close_timeout = None;
        }
    }
    finish_task(&runtime, ns, vec![command]).await?;
    if cancel {
        let tokeira_kernel::LoadedRun::Existing(state) = store.load_run(run).await? else {
            panic!("missing run")
        };
        let scheduled_event_id = state.pending_nexus_operations["op"].scheduled_event_id;
        finish_task(
            &runtime,
            ns,
            vec![WorkflowCommand::CancelNexusOperation { scheduled_event_id }],
        )
        .await?;
    }
    let history = store.read_history(run, 0, 64).await?;
    let kind = if cancel {
        tokeira_kernel::OperationKind::NexusCancel
    } else {
        tokeira_kernel::OperationKind::NexusStart
    };
    let calls = || {
        if cancel {
            client.snapshot().1
        } else {
            client.snapshot().0
        }
    };
    for expected in 1..=70 {
        // The retryable cancel error counts even when its failure body
        // cannot be converted. Each call after the sixth needs a probe
        // (components/nexusoperations/executors.go:797-801 @ v1.32.0).
        if cancel && expected > 6 {
            *clock.0.lock().unwrap() += time::Duration::seconds(61);
        }
        if expected > 10 {
            tokio::time::advance(std::time::Duration::from_secs(181)).await;
        }
        tokio::time::timeout(NEXUS_TASK_WAIT, async {
            while calls() < expected {
                tokio::time::advance(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("expected call {expected}, received {}", calls()));
    }
    let log = tokio::time::timeout(NEXUS_TASK_WAIT, logs.recv())
        .await?
        .unwrap();
    assert!(
        store
            .read_operation_page(ShardId(0), kind, ScanBound::Capture, None, 1)
            .await?
            .rows
            .is_empty()
    );
    tokio::time::advance(std::time::Duration::from_secs(181)).await;
    assert_eq!(calls(), 70);
    assert_eq!(store.read_history(run, 0, 64).await?, history);
    let tokeira_kernel::LoadedRun::Existing(state) = store.load_run(run).await? else {
        panic!("missing run")
    };
    assert!(state.pending_nexus_operations["op"].delivery_stopped);
    assert_stop_log(
        log,
        &state,
        if cancel { "cancel" } else { "start" },
        &format!("{error:#}"),
    );
    assert!(logs.is_empty());
    assert_delivery_stops(
        &recorder,
        if cancel {
            "CancelOperation"
        } else {
            "StartOperation"
        },
        1,
    );
    Ok((runtime, client, run))
}

fn assert_delivery_stops(recorder: &DebuggingRecorder, method: &str, expected: u64) {
    let mut stops = 0;
    for (key, _, _, value) in recorder.snapshotter().snapshot().into_vec() {
        if key.key().name() == tokeira_runtime::metrics::NEXUS_OUTBOUND_DELIVERY_STOPS_TOTAL {
            let labels = key
                .key()
                .labels()
                .map(|l| (l.key(), l.value()))
                .collect::<std::collections::HashMap<_, _>>();
            assert_eq!(labels.len(), 2);
            assert_eq!(labels["namespace"], "backing");
            assert_eq!(labels["method"], method);
            let DebugValue::Counter(count) = value else {
                panic!("expected stop counter")
            };
            stops += count;
        }
    }
    assert_eq!(stops, expected);
}

#[tokio::test(start_paused = true)]
async fn malformed_http_answers_stop_only_the_current_delivery() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    stop_http_delivery(&store, NamespaceId::new(), true).await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn cancel_on_a_stopped_start_creates_no_descriptor_or_http_call() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let ns = NamespaceId::new();
    let (runtime, client, run) = stop_http_delivery(&store, ns, false).await?;
    let tokeira_kernel::LoadedRun::Existing(state) = store.load_run(run).await? else {
        panic!("missing run")
    };
    let scheduled_event_id = state.pending_nexus_operations["op"].scheduled_event_id;
    let now = OffsetDateTime::now_utc();
    runtime
        .signal_workflow(
            ExecutionRef {
                namespace_id: ns,
                workflow_id: state.workflow_id,
                run_id: None,
            },
            SignalRequest {
                signal_name: "request-cancel".into(),
                input: Payloads::default(),
                header: None,
                links: vec![],
                request: RequestContext::unattributed(now),
                now,
            },
        )
        .await?;
    finish_task(
        &runtime,
        ns,
        vec![WorkflowCommand::CancelNexusOperation { scheduled_event_id }],
    )
    .await?;
    let tokeira_kernel::LoadedRun::Existing(state) = store.load_run(run).await? else {
        panic!("missing run")
    };
    let op = &state.pending_nexus_operations["op"];
    assert!(op.delivery_stopped);
    assert_eq!(
        op.cancellation.as_ref().unwrap().state,
        tokeira_kernel::NexusOperationCancellationState::Unspecified
    );
    for kind in [
        tokeira_kernel::OperationKind::NexusStart,
        tokeira_kernel::OperationKind::NexusCancel,
    ] {
        assert!(
            store
                .read_operation_page(ShardId(0), kind, ScanBound::Capture, None, 1)
                .await?
                .rows
                .is_empty()
        );
    }
    tokio::time::advance(std::time::Duration::from_secs(181)).await;
    assert_eq!(client.snapshot(), (70, 0));

    // Reset before the cancel command keeps the schedule. The stop was
    // never a history event, so the rebuilt run can send the start again.
    let fork_event_id = store
        .read_history(run, 0, 64)
        .await?
        .iter()
        .rev()
        .find(|event| matches!(event.kind, HistoryEventKind::WorkflowTaskCompleted { .. }))
        .unwrap()
        .event_id;
    client.state.lock().unwrap().start_result = NexusStartResult::AsyncAccepted {
        operation_token: "after-reset".into(),
        links: vec![],
    };
    let now = OffsetDateTime::now_utc();
    let reset = runtime
        .reset_workflow(
            ExecutionRef {
                namespace_id: ns,
                workflow_id: state.workflow_id,
                run_id: Some(state.run_id),
            },
            ResetRequest {
                fork_event_id,
                new_run_id: RunId::new(),
                reason: "redeliver the start".into(),
                request: RequestContext {
                    request_id: RequestId("reset".into()),
                    ..RequestContext::unattributed(now)
                },
                reapply_exclude_signal: false,
                reapply_exclude_update: false,
                reapply_exclude_nexus: false,
                reapply_exclude_all: false,
                post_reset_options: vec![],
                expected_current_run_key: None,
                now,
            },
        )
        .await?;
    let rebuilt = wait_for_run_paused(&store, reset.successor_run_key, |state| {
        state
            .pending_nexus_operations
            .get("op")
            .is_some_and(|op| op.started)
    })
    .await?;
    let op = &rebuilt.pending_nexus_operations["op"];
    assert!(!op.delivery_stopped);
    assert_eq!(op.operation_token, "after-reset");
    assert_eq!(client.snapshot(), (71, 0));
    Ok(())
}

#[tokio::test]
async fn worker_below_minimum_skips_start_and_cancel_dispatch() -> Result<()> {
    for cancel in [false, true] {
        let store = Arc::new(InMemoryStore::default());
        let ns = NamespaceId::new();
        let runtime = runtime_with_registry(
            store.clone(),
            Arc::new(tokeira_runtime::NoopNexusHttpClient),
            worker_registry(ns).await,
        );
        let run = applied_state(
            &runtime
                .start_workflow(start_request(
                    ns,
                    WorkflowId("short-worker".into()),
                    "start",
                ))
                .await?,
        )
        .run_key;
        let mut command = external_operation();
        if !cancel
            && let WorkflowCommand::ScheduleNexusOperation {
                schedule_to_start_timeout,
                ..
            } = &mut command
        {
            *schedule_to_start_timeout = Some(time::Duration::seconds(1));
        }
        finish_task(&runtime, ns, vec![command]).await?;
        let broker = runtime.nexus_task_broker();
        let queue = TaskQueueName("nexus-q".into());
        if cancel {
            let task = broker
                .poll(ns, queue.clone(), NEXUS_TASK_WAIT)
                .await
                .unwrap();
            assert!(task.header["operation-timeout"].ends_with("ms"));
            let Some(NexusTaskCorrelation::Workflow {
                scheduled_event_id,
                authority: Some(authority),
                ..
            }) = broker.consume(&task.token.task_id).await
            else {
                panic!("missing workflow")
            };
            assert!(
                runtime
                    .resolve_nexus_worker_result(
                        authority,
                        tokeira_runtime::NexusWorkerResult::Start(NexusResolution::Started {
                            operation_token: "token".into(),
                            links: Vec::new()
                        })
                    )
                    .await?
            );
            finish_task(
                &runtime,
                ns,
                vec![WorkflowCommand::CancelNexusOperation { scheduled_event_id }],
            )
            .await?;
        }
        wait_for_history(&store, run, |history| {
            history.iter().any(|event| match event.kind {
                HistoryEventKind::NexusOperationCancelRequestFailed { .. } => cancel,
                HistoryEventKind::NexusOperationTimedOut {
                    timeout_type: NexusTimeoutType::ScheduleToStart,
                    ..
                } => !cancel,
                _ => false,
            })
        })
        .await?;
        assert!(
            broker
                .poll(ns, queue, std::time::Duration::ZERO)
                .await
                .is_none()
        );
    }
    Ok(())
}

#[tokio::test]
async fn nexus_async_started_times_out_via_scanner() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let client = Arc::new(MockNexusClient::new(
        NexusStartResult::AsyncAccepted {
            operation_token: "async-op-token".to_string(),
            links: Vec::new(),
        },
        true,
    ));
    let mut runtime = runtime_with_nexus(store.clone(), client).await;
    let namespace_id = NamespaceId::new();
    let workflow_id = WorkflowId("nexus-timeout".to_string());

    let run_key = applied_state(
        &runtime
            .start_workflow(start_request(namespace_id, workflow_id, "req-start"))
            .await?,
    )
    .run_key;
    let task = poll_wft(&runtime, namespace_id, "workflow-q").await?;
    runtime
        .complete_workflow_task(WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token: task.token,
            identity: WorkerIdentity("worker".to_string()),
            sdk_metadata: None,
            metering_metadata: None,
            worker_version: None,
            versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
            deployment_version: None,
            worker_deployment_name: None,
            sticky: None,
            commands: vec![WorkflowCommand::ScheduleNexusOperation {
                operation_id: "op-1".to_string(),
                endpoint: "payments".to_string(),
                service: "charge".to_string(),
                operation: "authorize".to_string(),
                input: payloads("input"),
                schedule_to_close_timeout: None,
                schedule_to_start_timeout: None,
                start_to_close_timeout: Some(time::Duration::milliseconds(1)),
            }],
            eager_activities: Default::default(),
            inline_workflow_task: None,
            heartbeat: Default::default(),
            force_new_workflow_task: false,
            limits: Default::default(),
            delivered_update_ids: Vec::new(),
            request: tokeira_types::RequestContext::unattributed(time::OffsetDateTime::UNIX_EPOCH),
            now: OffsetDateTime::now_utc(),
            command_annotations: Default::default(),
            command_sizes: Vec::new(),
        })
        .await?;

    wait_for_history(&store, run_key, |history| {
        let started = history.iter().any(|event| {
            matches!(
                &event.kind,
                HistoryEventKind::NexusOperationStarted { operation_id, .. }
                if operation_id == "op-1"
            )
        });
        let timed_out = history.iter().any(|event| {
            matches!(
                &event.kind,
                HistoryEventKind::NexusOperationTimedOut { operation_id, .. }
                if operation_id == "op-1"
            )
        });
        started && timed_out
    })
    .await?;

    assert!(runtime.nexus_timeout_tracking().snapshot().is_empty());
    runtime.shutdown_timer_scanner().await?;
    runtime.shutdown_workflow_timeout_scanner().await?;
    runtime.shutdown_nexus_timeout_scanner().await?;
    Ok(())
}

#[tokio::test]
async fn nexus_cancel_requests_without_resolving() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let client = Arc::new(MockNexusClient::new(
        NexusStartResult::AsyncAccepted {
            operation_token: "async-op-token".to_string(),
            links: Vec::new(),
        },
        true,
    ));
    let mut runtime = runtime_with_nexus(store.clone(), client.clone()).await;
    let namespace_id = NamespaceId::new();
    let workflow_id = WorkflowId("nexus-cancel".to_string());

    let run_key = applied_state(
        &runtime
            .start_workflow(start_request(
                namespace_id,
                workflow_id.clone(),
                "req-start",
            ))
            .await?,
    )
    .run_key;
    let task = poll_wft(&runtime, namespace_id, "workflow-q").await?;
    runtime
        .complete_workflow_task(WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token: task.token,
            identity: WorkerIdentity("worker".to_string()),
            sdk_metadata: None,
            metering_metadata: None,
            worker_version: None,
            versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
            deployment_version: None,
            worker_deployment_name: None,
            sticky: None,
            commands: vec![WorkflowCommand::ScheduleNexusOperation {
                operation_id: "op-1".to_string(),
                endpoint: "payments".to_string(),
                service: "charge".to_string(),
                operation: "authorize".to_string(),
                input: payloads("input"),
                schedule_to_close_timeout: Some(time::Duration::seconds(30)),
                schedule_to_start_timeout: None,
                start_to_close_timeout: None,
            }],
            eager_activities: Default::default(),
            inline_workflow_task: None,
            heartbeat: Default::default(),
            force_new_workflow_task: false,
            limits: Default::default(),
            delivered_update_ids: Vec::new(),
            request: tokeira_types::RequestContext::unattributed(time::OffsetDateTime::UNIX_EPOCH),
            now: OffsetDateTime::now_utc(),
            command_annotations: [(
                0,
                tokeira_kernel::CommandAnnotations {
                    nexus_header: [
                        ("operation-timeout".into(), "17s".into()),
                        ("x-tenant".into(), "acme".into()),
                    ]
                    .into(),
                    ..Default::default()
                },
            )]
            .into(),
            command_sizes: Vec::new(),
        })
        .await?;

    wait_for_history(&store, run_key, |history| {
        history.iter().any(|event| {
            matches!(
                &event.kind,
                HistoryEventKind::NexusOperationStarted { operation_id, .. }
                if operation_id == "op-1"
            )
        })
    })
    .await?;

    let scheduled_event_id = store
        .read_history(run_key, 0, 64)
        .await?
        .into_iter()
        .find_map(|event| match event.kind {
            HistoryEventKind::NexusOperationScheduled { operation_id, .. }
                if operation_id == "op-1" =>
            {
                Some(event.event_id)
            }
            _ => None,
        })
        .expect("scheduled event should exist");

    runtime
        .signal_workflow(
            ExecutionRef {
                namespace_id,
                workflow_id,
                run_id: None,
            },
            SignalRequest {
                signal_name: "poke".to_string(),
                input: Payloads::default(),
                header: None,
                links: Vec::new(),
                request: RequestContext {
                    request_id: RequestId("req-signal".to_string()),
                    caller_identity: None,
                    principal: None,
                    received_at: OffsetDateTime::now_utc(),
                },
                now: OffsetDateTime::now_utc(),
            },
        )
        .await?;

    let cancel_task = poll_wft(&runtime, namespace_id, "workflow-q").await?;
    runtime
        .complete_workflow_task(WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token: cancel_task.token,
            identity: WorkerIdentity("worker".to_string()),
            sdk_metadata: None,
            metering_metadata: None,
            worker_version: None,
            versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
            deployment_version: None,
            worker_deployment_name: None,
            sticky: None,
            commands: vec![WorkflowCommand::CancelNexusOperation { scheduled_event_id }],
            eager_activities: Default::default(),
            inline_workflow_task: None,
            heartbeat: Default::default(),
            force_new_workflow_task: false,
            limits: Default::default(),
            delivered_update_ids: Vec::new(),
            request: tokeira_types::RequestContext::unattributed(time::OffsetDateTime::UNIX_EPOCH),
            now: OffsetDateTime::now_utc(),
            command_annotations: Default::default(),
            command_sizes: Vec::new(),
        })
        .await?;

    // v1.32.0 decouples cancellation-delivery acknowledgement from operation
    // resolution. The acknowledgement completes the cancellation child and emits
    // NexusOperationCancelRequestCompleted; it does not resolve the parent operation
    // (`components/nexusoperations/statemachine.go:424,668 @ v1.32.0`).
    wait_for_history(&store, run_key, |history| {
        history.iter().any(|event| {
            matches!(
                &event.kind,
                HistoryEventKind::NexusOperationCancelRequested {
                    scheduled_event_id: id,
                    ..
                }
                if *id == scheduled_event_id
            )
        })
    })
    .await?;

    // The cancel is delivered to the handler exactly once (1 start, 1 cancel). Dispatch
    // runs after the WFT commit, so wait for it rather than assume synchronous delivery.
    wait_for_client(&client, (1, 1)).await?;
    assert_eq!(
        client.state.lock().unwrap().timeouts,
        vec![
            NexusRequestOptions {
                request: std::time::Duration::from_secs(10),
                headers: [
                    ("operation-timeout".into(), "17s".into()),
                    ("x-tenant".into(), "acme".into())
                ]
                .into(),
            };
            2
        ]
    );
    wait_for_history(&store, run_key, |history| {
        history.iter().any(|event| {
            matches!(
                &event.kind,
                HistoryEventKind::NexusOperationCancelRequestCompleted {
                    scheduled_event_id: id,
                    ..
                } if *id == scheduled_event_id
            )
        })
    })
    .await?;

    // The cancel-ack must not resolve the operation: no NexusOperationCanceled is
    // emitted, and the operation stays pending awaiting its completion.
    let history = store.read_history(run_key, 0, 256).await?;
    assert!(
        !history.iter().any(|event| matches!(
            &event.kind,
            HistoryEventKind::NexusOperationCanceled { .. }
                | HistoryEventKind::NexusOperationCanceledWithFailure { .. }
        )),
        "cancel-ack must not emit NexusOperationCanceled (v1.32.0 decoupling)"
    );
    let state = match store.load_run(run_key).await? {
        tokeira_kernel::LoadedRun::Existing(state) => state,
        tokeira_kernel::LoadedRun::Absent => panic!("run should still exist"),
    };
    assert!(
        state
            .pending_nexus_operations
            .values()
            .any(|pending| pending.scheduled_event_id == scheduled_event_id),
        "operation stays pending after cancel-ack"
    );
    let cancellation = state.pending_nexus_operations["op-1"]
        .cancellation
        .as_ref()
        .expect("cancel child remains visible on the pending operation");
    assert_eq!(
        cancellation.state,
        tokeira_kernel::NexusOperationCancellationState::Succeeded
    );
    assert_eq!(cancellation.attempt, 1);

    runtime.shutdown_timer_scanner().await?;
    runtime.shutdown_workflow_timeout_scanner().await?;
    runtime.shutdown_nexus_timeout_scanner().await?;
    Ok(())
}

#[tokio::test]
async fn nexus_schedule_to_start_times_out_via_scanner() -> Result<()> {
    // A Worker-target operation that no worker ever polls never starts, so the
    // schedule-to-start deadline (scheduled time + timeout) must fire on its own
    // and produce a NexusOperationTimedOut event — mirroring v1.32.0's
    // ScheduleToStartTimeoutTask (components/nexusoperations/statemachine.go @ v1.32.0).
    // Isolates schedule-to-start firing from the gRPC long-poll path.
    let store = Arc::new(InMemoryStore::default());
    let client = Arc::new(MockNexusClient::new(
        NexusStartResult::AsyncAccepted {
            operation_token: "async-op-token".to_string(),
            links: Vec::new(),
        },
        true,
    ));
    let namespace_id = NamespaceId::new();
    let registry = seed_registry(vec![(
        "payments",
        EndpointTarget::Worker {
            namespace_id,
            task_queue: TaskQueueName("unreachable-nexus-q".to_string()),
        },
    )])
    .await;
    let mut runtime = runtime_with_registry(store.clone(), client, registry);
    let workflow_id = WorkflowId("nexus-s2s-timeout".to_string());

    let run_key = applied_state(
        &runtime
            .start_workflow(start_request(namespace_id, workflow_id, "req-start"))
            .await?,
    )
    .run_key;
    let task = poll_wft(&runtime, namespace_id, "workflow-q").await?;
    runtime
        .complete_workflow_task(WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token: task.token,
            identity: WorkerIdentity("worker".to_string()),
            sdk_metadata: None,
            metering_metadata: None,
            worker_version: None,
            versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
            deployment_version: None,
            worker_deployment_name: None,
            sticky: None,
            commands: vec![WorkflowCommand::ScheduleNexusOperation {
                operation_id: "op-1".to_string(),
                endpoint: "payments".to_string(),
                service: "charge".to_string(),
                operation: "authorize".to_string(),
                input: payloads("input"),
                schedule_to_close_timeout: None,
                schedule_to_start_timeout: Some(time::Duration::milliseconds(20)),
                start_to_close_timeout: None,
            }],
            eager_activities: Default::default(),
            inline_workflow_task: None,
            heartbeat: Default::default(),
            force_new_workflow_task: false,
            limits: Default::default(),
            delivered_update_ids: Vec::new(),
            request: tokeira_types::RequestContext::unattributed(time::OffsetDateTime::UNIX_EPOCH),
            now: OffsetDateTime::now_utc(),
            command_annotations: Default::default(),
            command_sizes: Vec::new(),
        })
        .await?;

    wait_for_history(&store, run_key, |history| {
        history.iter().any(|event| {
            matches!(
                &event.kind,
                HistoryEventKind::NexusOperationTimedOut { operation_id, .. }
                if operation_id == "op-1"
            )
        })
    })
    .await?;

    assert!(runtime.nexus_timeout_tracking().snapshot().is_empty());
    runtime.shutdown_timer_scanner().await?;
    runtime.shutdown_workflow_timeout_scanner().await?;
    runtime.shutdown_nexus_timeout_scanner().await?;
    Ok(())
}

const CALLBACK_TEMPLATE: &str =
    "https://frontend.example/namespaces/{{.NamespaceName}}/nexus/callback?id={{.NamespaceID}}";

async fn runtime_with_nexus(
    store: Arc<InMemoryStore>,
    client: Arc<dyn NexusHttpClient>,
) -> TokeiraRuntime<InMemoryStore> {
    runtime_with_external_template(
        store,
        client,
        Some(CALLBACK_TEMPLATE),
        tokeira_clock::system_clock(),
    )
    .await
}

async fn runtime_with_external_template(
    store: Arc<InMemoryStore>,
    client: Arc<dyn NexusHttpClient>,
    template: Option<&str>,
    clock: Arc<dyn tokeira_clock::Clock>,
) -> TokeiraRuntime<InMemoryStore> {
    let registry = seed_registry(vec![(
        "payments",
        EndpointTarget::External {
            address: "http://payments".to_string(),
        },
    )])
    .await;
    runtime_with_external_registry(store, client, template, registry, clock)
}

fn runtime_with_external_registry(
    store: Arc<InMemoryStore>,
    client: Arc<dyn NexusHttpClient>,
    template: Option<&str>,
    registry: NexusEndpointRegistry,
    clock: Arc<dyn tokeira_clock::Clock>,
) -> TokeiraRuntime<InMemoryStore> {
    TokeiraRuntime::new_with_nexus_and_shards_and_endpoint(
        store,
        2,
        LaneConfig::default(),
        TimerScannerConfig::default(),
        WorkflowTimeoutScannerConfig::default(),
        ActivityTimeoutScannerConfig::default(),
        NexusTimeoutScannerConfig {
            scan_interval: tokio::time::Duration::from_millis(10),
            max_timeouts_per_scan: 100,
        },
        registry,
        client,
        NexusCompletionDeps {
            config: NexusCompletionRuntimeConfig {
                callback_url_template: template.map(str::to_owned),
                ..Default::default()
            },
            ..Default::default()
        },
        1,
        "external-caller".into(),
        "127.0.0.1:0".into(),
        true,
        Some(Arc::new(CallbackNamespaces)),
        clock,
    )
}

fn runtime_with_registry(
    store: Arc<InMemoryStore>,
    client: Arc<dyn NexusHttpClient>,
    registry: NexusEndpointRegistry,
) -> TokeiraRuntime<InMemoryStore> {
    runtime_with_clock(store, client, registry, tokeira_clock::system_clock())
}

fn runtime_with_clock(
    store: Arc<InMemoryStore>,
    client: Arc<dyn NexusHttpClient>,
    registry: NexusEndpointRegistry,
    clock: Arc<dyn tokeira_clock::Clock>,
) -> TokeiraRuntime<InMemoryStore> {
    TokeiraRuntime::new_with_nexus_and_shards_and_endpoint(
        store,
        2,
        LaneConfig::default(),
        TimerScannerConfig::default(),
        WorkflowTimeoutScannerConfig::default(),
        ActivityTimeoutScannerConfig::default(),
        NexusTimeoutScannerConfig {
            scan_interval: tokio::time::Duration::from_millis(10),
            max_timeouts_per_scan: 100,
        },
        registry,
        client,
        NexusCompletionDeps::default(),
        1,
        "worker-caller".into(),
        "127.0.0.1:0".into(),
        true,
        Some(Arc::new(CallbackNamespaces)),
        clock,
    )
}

#[tokio::test]
async fn worker_targeted_nexus_schedule_publishes_to_broker() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let client = Arc::new(MockNexusClient::new(
        NexusStartResult::AsyncAccepted {
            operation_token: "async-op-token".to_string(),
            links: Vec::new(),
        },
        true,
    ));
    let namespace_id = NamespaceId::new();
    let registry = seed_registry(vec![(
        "payments",
        EndpointTarget::Worker {
            namespace_id,
            task_queue: TaskQueueName("nexus-q".to_string()),
        },
    )])
    .await;
    let mut runtime = runtime_with_registry(store.clone(), client.clone(), registry);
    let workflow_id = WorkflowId("nexus-worker-schedule".to_string());

    let run_key = applied_state(
        &runtime
            .start_workflow(start_request(namespace_id, workflow_id, "req-start"))
            .await?,
    )
    .run_key;
    let task = poll_wft(&runtime, namespace_id, "workflow-q").await?;
    runtime
        .complete_workflow_task(WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token: task.token,
            identity: WorkerIdentity("worker".to_string()),
            sdk_metadata: None,
            metering_metadata: None,
            worker_version: None,
            versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
            deployment_version: None,
            worker_deployment_name: None,
            sticky: None,
            commands: vec![WorkflowCommand::ScheduleNexusOperation {
                operation_id: "op-1".to_string(),
                endpoint: "payments".to_string(),
                service: "charge".to_string(),
                operation: "authorize".to_string(),
                input: payloads("input"),
                schedule_to_close_timeout: Some(time::Duration::seconds(30)),
                schedule_to_start_timeout: None,
                start_to_close_timeout: None,
            }],
            eager_activities: Default::default(),
            inline_workflow_task: None,
            heartbeat: Default::default(),
            force_new_workflow_task: false,
            limits: Default::default(),
            delivered_update_ids: Vec::new(),
            request: tokeira_types::RequestContext::unattributed(time::OffsetDateTime::UNIX_EPOCH),
            now: OffsetDateTime::now_utc(),
            command_annotations: Default::default(),
            command_sizes: Vec::new(),
        })
        .await?;

    let broker_task = runtime
        .nexus_task_broker()
        .poll(
            namespace_id,
            TaskQueueName("nexus-q".to_string()),
            NEXUS_TASK_WAIT,
        )
        .await
        .expect("worker-targeted nexus task should publish");
    assert_eq!(broker_task.token.namespace_id, namespace_id.0.to_string());
    assert_eq!(broker_task.token.task_queue, "nexus-q");
    Uuid::parse_str(&broker_task.token.task_id).expect("server-authored task UUID");
    assert!(matches!(
        runtime
            .nexus_task_broker()
            .consume(&broker_task.token.task_id)
            .await,
        Some(NexusTaskCorrelation::Workflow { run_key: owner, operation_id, .. })
            if owner == run_key && operation_id == "op-1"
    ));
    match broker_task.request {
        NexusTaskRequest::StartOperation {
            endpoint,
            service,
            operation,
            request_id,
            payload,
            callback_url,
            callback_token,
            ..
        } => {
            assert_eq!(endpoint, "payments");
            assert_eq!(callback_url.as_deref(), Some(SYSTEM_CALLBACK_URL));
            assert!(callback_token.is_some());
            assert_eq!(service, "charge");
            assert_eq!(operation, "authorize");
            assert_eq!(request_id, "op-1");
            assert_eq!(payload, Some(payloads("input").0[0].clone()));
        }
        other => panic!("expected start operation task, got {other:?}"),
    }
    assert_eq!(client.snapshot(), (0, 0));
    assert_eq!(runtime.nexus_timeout_tracking().snapshot().len(), 1);
    runtime.shutdown_timer_scanner().await?;
    runtime.shutdown_workflow_timeout_scanner().await?;
    runtime.shutdown_nexus_timeout_scanner().await?;
    Ok(())
}

fn assert_worker_headers(header: &std::collections::BTreeMap<String, String>) {
    assert_eq!(header["x-tenant"], "acme");
    let operation = header["operation-timeout"]
        .strip_suffix("ms")
        .unwrap()
        .parse::<u64>()
        .unwrap();
    assert!((1..=17000).contains(&operation));
    assert_eq!(header["request-timeout"], header["Request-Timeout"]);
    let request = header["request-timeout"]
        .strip_suffix('s')
        .unwrap()
        .parse::<f64>()
        .unwrap();
    assert!(request > 0.0 && request <= 9.0);
}

#[tokio::test]
async fn worker_targeted_nexus_cancel_publishes_to_broker() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let client = Arc::new(MockNexusClient::new(
        NexusStartResult::AsyncAccepted {
            operation_token: "async-op-token".to_string(),
            links: Vec::new(),
        },
        true,
    ));
    let namespace_id = NamespaceId::new();
    let registry = seed_registry(vec![(
        "payments",
        EndpointTarget::Worker {
            namespace_id,
            task_queue: TaskQueueName("nexus-q".to_string()),
        },
    )])
    .await;
    let mut runtime = runtime_with_registry(store.clone(), client.clone(), registry);
    let workflow_id = WorkflowId("nexus-worker-cancel".to_string());

    let run_key = applied_state(
        &runtime
            .start_workflow(start_request(
                namespace_id,
                workflow_id.clone(),
                "req-start",
            ))
            .await?,
    )
    .run_key;
    let task = poll_wft(&runtime, namespace_id, "workflow-q").await?;
    runtime
        .complete_workflow_task(WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token: task.token,
            identity: WorkerIdentity("worker".to_string()),
            sdk_metadata: None,
            metering_metadata: None,
            worker_version: None,
            versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
            deployment_version: None,
            worker_deployment_name: None,
            sticky: None,
            commands: vec![WorkflowCommand::ScheduleNexusOperation {
                operation_id: "op-1".to_string(),
                endpoint: "payments".to_string(),
                service: "charge".to_string(),
                operation: "authorize".to_string(),
                input: payloads("input"),
                schedule_to_close_timeout: Some(time::Duration::seconds(30)),
                schedule_to_start_timeout: None,
                start_to_close_timeout: None,
            }],
            eager_activities: Default::default(),
            inline_workflow_task: None,
            heartbeat: Default::default(),
            force_new_workflow_task: false,
            limits: Default::default(),
            delivered_update_ids: Vec::new(),
            request: tokeira_types::RequestContext::unattributed(time::OffsetDateTime::UNIX_EPOCH),
            now: OffsetDateTime::now_utc(),
            command_annotations: [(
                0,
                tokeira_kernel::CommandAnnotations {
                    nexus_header: [
                        ("x-tenant".into(), "acme".into()),
                        ("operation-timeout".into(), "17s".into()),
                    ]
                    .into(),
                    ..Default::default()
                },
            )]
            .into(),
            command_sizes: Vec::new(),
        })
        .await?;
    let start_task = runtime
        .nexus_task_broker()
        .poll(
            namespace_id,
            TaskQueueName("nexus-q".to_string()),
            NEXUS_TASK_WAIT,
        )
        .await
        .expect("worker-targeted nexus start should publish");
    assert_worker_headers(&start_task.header);
    assert_eq!(start_task.header["user-agent"], "temporalio/server");
    assert_eq!(start_task.header["nexus-request-id"], "op-1");
    assert_eq!(start_task.header.len(), 7);
    let start_correlation = runtime
        .nexus_task_broker()
        .consume(&start_task.token.task_id)
        .await;
    assert!(matches!(
        start_correlation,
        Some(NexusTaskCorrelation::Workflow { run_key: owner, operation_id, .. })
            if owner == run_key && operation_id == "op-1"
    ));

    let scheduled_event_id = store
        .read_history(run_key, 0, 64)
        .await?
        .into_iter()
        .find_map(|event| match event.kind {
            HistoryEventKind::NexusOperationScheduled { operation_id, .. }
                if operation_id == "op-1" =>
            {
                Some(event.event_id)
            }
            _ => None,
        })
        .expect("scheduled event should exist");

    assert!(
        runtime
            .resolve_nexus_operation(
                run_key,
                "op-1".to_string(),
                scheduled_event_id,
                None,
                tokeira_kernel::NexusResolution::Started {
                    operation_token: "handler-token".to_string(),
                    links: Vec::new(),
                },
            )
            .await?
    );

    runtime
        .signal_workflow(
            ExecutionRef {
                namespace_id,
                workflow_id,
                run_id: None,
            },
            SignalRequest {
                signal_name: "poke".to_string(),
                input: Payloads::default(),
                header: None,
                links: Vec::new(),
                request: RequestContext {
                    request_id: RequestId("req-signal".to_string()),
                    caller_identity: None,
                    principal: None,
                    received_at: OffsetDateTime::now_utc(),
                },
                now: OffsetDateTime::now_utc(),
            },
        )
        .await?;

    let cancel_task = poll_wft(&runtime, namespace_id, "workflow-q").await?;
    runtime
        .complete_workflow_task(WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token: cancel_task.token,
            identity: WorkerIdentity("worker".to_string()),
            sdk_metadata: None,
            metering_metadata: None,
            worker_version: None,
            versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
            deployment_version: None,
            worker_deployment_name: None,
            sticky: None,
            commands: vec![WorkflowCommand::CancelNexusOperation { scheduled_event_id }],
            eager_activities: Default::default(),
            inline_workflow_task: None,
            heartbeat: Default::default(),
            force_new_workflow_task: false,
            limits: Default::default(),
            delivered_update_ids: Vec::new(),
            request: tokeira_types::RequestContext::unattributed(time::OffsetDateTime::UNIX_EPOCH),
            now: OffsetDateTime::now_utc(),
            command_annotations: Default::default(),
            command_sizes: Vec::new(),
        })
        .await?;

    let broker_task = runtime
        .nexus_task_broker()
        .poll(
            namespace_id,
            TaskQueueName("nexus-q".to_string()),
            NEXUS_TASK_WAIT,
        )
        .await
        .expect("worker-targeted nexus cancel should publish");
    assert_eq!(broker_task.token.namespace_id, namespace_id.0.to_string());
    assert_eq!(broker_task.token.task_queue, "nexus-q");
    assert_worker_headers(&broker_task.header);
    assert_eq!(broker_task.header["user-agent"], "temporalio/server");
    assert_eq!(broker_task.header["nexus-operation-token"], "handler-token");
    assert_eq!(broker_task.header["content-length"], "0");
    assert_eq!(broker_task.header.len(), 7);
    let tokeira_kernel::LoadedRun::Existing(source) = store.load_run(run_key).await? else {
        panic!("missing run")
    };
    assert_eq!(
        start_task.header["nexus-link"],
        format!(
            r#"<temporal:///namespaces/backing/workflows/nexus-worker-cancel/{}/history?eventID={scheduled_event_id}&eventType=NexusOperationScheduled&referenceType=EventReference>; type="temporal.api.common.v1.Link.WorkflowEvent""#,
            source.run_id.0
        )
    );
    let correlation = runtime
        .nexus_task_broker()
        .consume(&broker_task.token.task_id)
        .await;
    assert!(matches!(
        correlation,
        Some(NexusTaskCorrelation::Workflow { run_key: owner, operation_id, .. })
            if owner == run_key && operation_id == "op-1"
    ));
    match broker_task.request {
        NexusTaskRequest::CancelOperation {
            endpoint,
            service,
            operation,
            operation_id,
            operation_token,
        } => {
            assert_eq!(endpoint, "payments");
            assert_eq!(service, "charge");
            assert_eq!(operation, "authorize");
            assert_eq!(operation_id, "op-1");
            assert_eq!(operation_token, "handler-token");
        }
        other => panic!("expected cancel operation task, got {other:?}"),
    }
    assert_eq!(client.snapshot(), (0, 0));
    runtime.shutdown_timer_scanner().await?;
    runtime.shutdown_workflow_timeout_scanner().await?;
    runtime.shutdown_nexus_timeout_scanner().await?;
    Ok(())
}

#[tokio::test]
async fn worker_targeted_cancel_before_start_is_delivered_after_started_resolution() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let client = Arc::new(MockNexusClient::new(
        NexusStartResult::AsyncAccepted {
            operation_token: "unused-external-token".to_string(),
            links: Vec::new(),
        },
        true,
    ));
    let namespace_id = NamespaceId::new();
    let registry = seed_registry(vec![(
        "payments",
        EndpointTarget::Worker {
            namespace_id,
            task_queue: TaskQueueName("nexus-q".to_string()),
        },
    )])
    .await;
    let mut runtime = runtime_with_registry(store.clone(), client, registry);
    let workflow_id = WorkflowId("nexus-worker-cancel-before-start".to_string());
    let run_key = applied_state(
        &runtime
            .start_workflow(start_request(
                namespace_id,
                workflow_id.clone(),
                "req-start",
            ))
            .await?,
    )
    .run_key;

    let task = poll_wft(&runtime, namespace_id, "workflow-q").await?;
    runtime
        .complete_workflow_task(WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token: task.token,
            identity: WorkerIdentity("worker".to_string()),
            sdk_metadata: None,
            metering_metadata: None,
            worker_version: None,
            versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
            deployment_version: None,
            worker_deployment_name: None,
            sticky: None,
            commands: vec![WorkflowCommand::ScheduleNexusOperation {
                operation_id: "op-1".to_string(),
                endpoint: "payments".to_string(),
                service: "charge".to_string(),
                operation: "authorize".to_string(),
                input: payloads("input"),
                schedule_to_close_timeout: Some(time::Duration::seconds(30)),
                schedule_to_start_timeout: None,
                start_to_close_timeout: None,
            }],
            eager_activities: Default::default(),
            inline_workflow_task: None,
            heartbeat: Default::default(),
            force_new_workflow_task: false,
            limits: Default::default(),
            delivered_update_ids: Vec::new(),
            request: RequestContext::unattributed(OffsetDateTime::UNIX_EPOCH),
            now: OffsetDateTime::now_utc(),
            command_annotations: Default::default(),
            command_sizes: Vec::new(),
        })
        .await?;

    let start_task = runtime
        .nexus_task_broker()
        .poll(
            namespace_id,
            TaskQueueName("nexus-q".to_string()),
            NEXUS_TASK_WAIT,
        )
        .await
        .expect("start task should be published");
    let scheduled_event_id = match runtime
        .nexus_task_broker()
        .consume(&start_task.token.task_id)
        .await
    {
        Some(NexusTaskCorrelation::Workflow {
            run_key: owner,
            operation_id,
            scheduled_event_id,
            ..
        }) => {
            assert_eq!(owner, run_key);
            assert_eq!(operation_id, "op-1");
            scheduled_event_id
        }
        other => panic!("unexpected start correlation: {other:?}"),
    };

    runtime
        .signal_workflow(
            ExecutionRef {
                namespace_id,
                workflow_id,
                run_id: None,
            },
            SignalRequest {
                signal_name: "cancel-before-start".to_string(),
                input: Payloads::default(),
                header: None,
                links: Vec::new(),
                request: RequestContext {
                    request_id: RequestId("req-signal".to_string()),
                    caller_identity: None,
                    principal: None,
                    received_at: OffsetDateTime::now_utc(),
                },
                now: OffsetDateTime::now_utc(),
            },
        )
        .await?;
    let cancel_wft = poll_wft(&runtime, namespace_id, "workflow-q").await?;
    runtime
        .complete_workflow_task(WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token: cancel_wft.token,
            identity: WorkerIdentity("worker".to_string()),
            sdk_metadata: None,
            metering_metadata: None,
            worker_version: None,
            versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
            deployment_version: None,
            worker_deployment_name: None,
            sticky: None,
            commands: vec![WorkflowCommand::CancelNexusOperation { scheduled_event_id }],
            eager_activities: Default::default(),
            inline_workflow_task: None,
            heartbeat: Default::default(),
            force_new_workflow_task: false,
            limits: Default::default(),
            delivered_update_ids: Vec::new(),
            request: RequestContext::unattributed(OffsetDateTime::UNIX_EPOCH),
            now: OffsetDateTime::now_utc(),
            command_annotations: Default::default(),
            command_sizes: Vec::new(),
        })
        .await?;

    assert!(
        runtime
            .nexus_task_broker()
            .poll(
                namespace_id,
                TaskQueueName("nexus-q".to_string()),
                tokio::time::Duration::ZERO,
            )
            .await
            .is_none(),
        "cancel must wait until the handler token exists"
    );
    let state = match store.load_run(run_key).await? {
        tokeira_kernel::LoadedRun::Existing(state) => state,
        tokeira_kernel::LoadedRun::Absent => panic!("run should exist"),
    };
    assert_eq!(
        state.pending_nexus_operations["op-1"]
            .cancellation
            .as_ref()
            .unwrap()
            .state,
        tokeira_kernel::NexusOperationCancellationState::Unspecified
    );

    assert!(
        runtime
            .resolve_nexus_operation(
                run_key,
                "op-1".to_string(),
                scheduled_event_id,
                None,
                tokeira_kernel::NexusResolution::Started {
                    operation_token: "handler-token".to_string(),
                    links: Vec::new(),
                },
            )
            .await?
    );
    let cancel_task = runtime
        .nexus_task_broker()
        .poll(
            namespace_id,
            TaskQueueName("nexus-q".to_string()),
            NEXUS_TASK_WAIT,
        )
        .await
        .expect("started resolution should release the pending cancel");
    assert!(matches!(
        cancel_task.request,
        NexusTaskRequest::CancelOperation { operation_token, .. }
            if operation_token == "handler-token"
    ));

    runtime.shutdown_timer_scanner().await?;
    runtime.shutdown_workflow_timeout_scanner().await?;
    runtime.shutdown_nexus_timeout_scanner().await?;
    Ok(())
}

// Feature: edge-nexus-task-transport, Property 5: Dispatch-to-broker field preservation
proptest! {
    #![proptest_config(ProptestConfig { cases: 16, .. ProptestConfig::default() })]
    // Feature: v132-nexus, Property 5: worker handlers receive the system callback URL
    // The completion token must identify the same scheduled operation as the broker.
    #[test]
    fn property_dispatch_to_broker_field_preservation(
        namespace_seed in any::<u128>(),
        service in "[a-z]{1,10}",
        operation in "[a-z]{1,10}",
        operation_id in "[a-z0-9_-]{1,16}",
        input_bytes in proptest::collection::vec(any::<u8>(), 0..24),
    ) {
        let rt = Runtime::new().expect("runtime");
        rt.block_on(async move {
            let store = Arc::new(InMemoryStore::default());
            let client = Arc::new(MockNexusClient::new(NexusStartResult::AsyncAccepted { operation_token: "async-op-token".to_string(), links: Vec::new() }, true));
            let namespace_id = NamespaceId(Uuid::from_u128(namespace_seed));
            let registry = seed_registry(vec![(
                "payments",
                EndpointTarget::Worker {
                    namespace_id,
                    task_queue: TaskQueueName("nexus-q".to_string()),
                },
            )]).await;
            let mut runtime = runtime_with_registry(store.clone(), client, registry);
            let workflow_id = WorkflowId(format!("wf-{operation_id}"));
            let input = Payloads(vec![Payload::new(input_bytes.clone())]);
            let expected_service = service.clone();
            let expected_operation = operation.clone();
            let expected_operation_id = operation_id.clone();

            let run_key = applied_state(
                &runtime
                    .start_workflow(start_request(namespace_id, workflow_id.clone(), "req-start"))
                    .await
                    .expect("start workflow"),
            )
            .run_key;
            let task = poll_wft(&runtime, namespace_id, "workflow-q")
                .await
                .expect("workflow task");
            runtime
                .complete_workflow_task(WorkflowTaskCompletedRequest {
                    client_discards_speculative_with_events: false,
                    token: task.token,
                    identity: WorkerIdentity("worker".to_string()),
                    sdk_metadata: None,
                metering_metadata: None,
                    worker_version: None,
                versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: None,
                    commands: vec![WorkflowCommand::ScheduleNexusOperation {
                        operation_id: operation_id.clone(),
                        endpoint: "payments".to_string(),
                        service: service.clone(),
                        operation: operation.clone(),
                        input: input.clone(),
                        schedule_to_close_timeout: Some(time::Duration::seconds(30)),
                        schedule_to_start_timeout: None,
                        start_to_close_timeout: None,
                    }],
                    eager_activities: Default::default(),
                    inline_workflow_task: None,
                    heartbeat: Default::default(),
                    force_new_workflow_task: false,
                    limits: Default::default(),
                    delivered_update_ids: Vec::new(),
                    request: tokeira_types::RequestContext::unattributed(
                        time::OffsetDateTime::UNIX_EPOCH,
                    ),
                    now: OffsetDateTime::now_utc(),
                    command_annotations: Default::default(),
                    command_sizes: Vec::new(),
                })
                .await
                .expect("schedule nexus op");

            let start_task = runtime
                .nexus_task_broker()
                .poll(
                    namespace_id,
                    TaskQueueName("nexus-q".to_string()),
                    NEXUS_TASK_WAIT,
                )
                .await
                .expect("start task");
            prop_assert_eq!(
                start_task.token.namespace_id.as_str(),
                namespace_id.0.to_string()
            );
            prop_assert_eq!(start_task.token.task_queue.as_str(), "nexus-q");
            prop_assert!(Uuid::parse_str(&start_task.token.task_id).is_ok());
            // The public token contains only delivery identity. The operation fence
            // remains in Tokeira's private broker correlation and must agree with the
            // completion callback token.
            let start_correlation = runtime
                .nexus_task_broker()
                .consume(&start_task.token.task_id)
                .await;
            let task_scheduled_event_id = match start_correlation {
                Some(NexusTaskCorrelation::Workflow {
                    run_key: owner,
                    operation_id: correlated_operation_id,
                    scheduled_event_id,
                    ..
                }) => {
                    prop_assert_eq!(owner, run_key);
                    prop_assert_eq!(correlated_operation_id, expected_operation_id.clone());
                    scheduled_event_id
                }
                other => panic!("unexpected start correlation: {other:?}"),
            };
            match start_task.request {
                NexusTaskRequest::StartOperation {
                    endpoint,
                    service: actual_service,
                    operation: actual_operation,
                    request_id,
                    payload,
                    scheduled_time: _,
                    callback_url,
                    callback_token,
                } => {
                    prop_assert_eq!(endpoint, "payments");
                    prop_assert_eq!(actual_service, expected_service.clone());
                    prop_assert_eq!(actual_operation, expected_operation.clone());
                    prop_assert_eq!(request_id, expected_operation_id.clone());
                    prop_assert_eq!(payload, Some(Payload::new(input_bytes.clone())));
                    prop_assert_eq!(callback_url.as_deref(), Some("temporal://system"));
                    let encoded = callback_token.expect("completion token attached");
                    let token = NexusCompletionToken::decode(&encoded)
                        .expect("completion token decodes + version-checks");
                    prop_assert_eq!(token.originator_run_key, run_key);
                    prop_assert_eq!(token.operation_id, expected_operation_id.clone());
                    prop_assert_eq!(token.scheduled_event_id, task_scheduled_event_id);
                    prop_assert_eq!(token.request_id, expected_operation_id.clone());
                    prop_assert_eq!(token.service, expected_service.clone());
                    prop_assert_eq!(token.operation, expected_operation.clone());
                }
                other => panic!("unexpected start request: {other:?}"),
            }

            let scheduled_event_id = store
                .read_history(run_key, 0, 64)
                .await
                .expect("history")
                .into_iter()
                .find_map(|event| match event.kind {
                    HistoryEventKind::NexusOperationScheduled { operation_id: scheduled_operation_id, .. }
                        if scheduled_operation_id == expected_operation_id =>
                    {
                        Some(event.event_id)
                    }
                    _ => None,
                })
                .expect("scheduled event");
            prop_assert_eq!(scheduled_event_id, task_scheduled_event_id);
            let handler_token = format!("handler-{expected_operation_id}");
            let started = runtime
                .resolve_nexus_operation(
                    run_key,
                    expected_operation_id.clone(),
                    scheduled_event_id,None,
                    tokeira_kernel::NexusResolution::Started {
                        operation_token: handler_token.clone(),
                        links: Vec::new(),
                    },
                )
                .await
                .expect("started resolution");
            prop_assert!(started);

            runtime
                .signal_workflow(
                    ExecutionRef {
                        namespace_id,
                        workflow_id,
                        run_id: None,
                    },
                    SignalRequest {
                        signal_name: "poke".to_string(),
                        input: Payloads::default(),
                        header: None,
                        links: Vec::new(),
                        request: RequestContext {
                            request_id: RequestId("req-signal".to_string()),
                            caller_identity: None,
                            principal: None,
                            received_at: OffsetDateTime::now_utc(),
                        },
                        now: OffsetDateTime::now_utc(),
                    },
                )
                .await
                .expect("signal workflow");

            let cancel_task = poll_wft(&runtime, namespace_id, "workflow-q")
                .await
                .expect("cancel wft");
            runtime
                .complete_workflow_task(WorkflowTaskCompletedRequest {
                    client_discards_speculative_with_events: false,
                    token: cancel_task.token,
                    identity: WorkerIdentity("worker".to_string()),
                    sdk_metadata: None,
                metering_metadata: None,
                    worker_version: None,
                versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: None,
                    commands: vec![WorkflowCommand::CancelNexusOperation { scheduled_event_id }],
                    eager_activities: Default::default(),
                    inline_workflow_task: None,
                    heartbeat: Default::default(),
                    force_new_workflow_task: false,
                    limits: Default::default(),
                    delivered_update_ids: Vec::new(),
                    request: tokeira_types::RequestContext::unattributed(
                        time::OffsetDateTime::UNIX_EPOCH,
                    ),
                    now: OffsetDateTime::now_utc(),
                    command_annotations: Default::default(),
                    command_sizes: Vec::new(),
                })
                .await
                .expect("cancel nexus op");

            let cancel_task = runtime
                .nexus_task_broker()
                .poll(
                    namespace_id,
                    TaskQueueName("nexus-q".to_string()),
                    NEXUS_TASK_WAIT,
                )
                .await
                .expect("cancel task");
            prop_assert_eq!(
                cancel_task.token.namespace_id.as_str(),
                namespace_id.0.to_string()
            );
            prop_assert_eq!(cancel_task.token.task_queue.as_str(), "nexus-q");
            let cancel_correlation = runtime
                .nexus_task_broker()
                .consume(&cancel_task.token.task_id)
                .await;
            let correlation_matches = matches!(
                cancel_correlation,
                Some(NexusTaskCorrelation::Workflow {
                    run_key: owner,
                    operation_id: ref correlated_operation_id,
                    scheduled_event_id: correlated_event_id,
                    ..
                }) if owner == run_key
                    && correlated_operation_id == &expected_operation_id
                    && correlated_event_id == scheduled_event_id
            );
            prop_assert!(correlation_matches);
            match cancel_task.request {
                NexusTaskRequest::CancelOperation {
                    endpoint,
                    service: actual_service,
                    operation: actual_operation,
                    operation_id: actual_operation_id,
                    operation_token,
                } => {
                    prop_assert_eq!(endpoint, "payments");
                    prop_assert_eq!(actual_service, expected_service);
                    prop_assert_eq!(actual_operation, expected_operation);
                    prop_assert_eq!(actual_operation_id, expected_operation_id);
                    prop_assert_eq!(operation_token, handler_token);
                }
                other => panic!("unexpected cancel request: {other:?}"),
            }

            runtime.shutdown_timer_scanner().await.expect("shutdown timer");
            runtime
                .shutdown_workflow_timeout_scanner()
                .await
                .expect("shutdown workflow timeout");
            runtime
                .shutdown_nexus_timeout_scanner()
                .await
                .expect("shutdown nexus timeout");
            Ok(())
        })?;
    }
}

#[tokio::test]
async fn nexus_unknown_endpoint_delivers_failed_resolution() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let client = Arc::new(MockNexusClient::new(
        NexusStartResult::AsyncAccepted {
            operation_token: "async-op-token".to_string(),
            links: Vec::new(),
        },
        true,
    ));
    let mut runtime = runtime_with_registry(
        store.clone(),
        client.clone(),
        NexusEndpointRegistry::default(),
    );
    let namespace_id = NamespaceId::new();
    let workflow_id = WorkflowId("nexus-missing-endpoint".to_string());

    let run_key = applied_state(
        &runtime
            .start_workflow(start_request(namespace_id, workflow_id, "req-start"))
            .await?,
    )
    .run_key;
    let task = poll_wft(&runtime, namespace_id, "workflow-q").await?;
    runtime
        .complete_workflow_task(WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token: task.token,
            identity: WorkerIdentity("worker".to_string()),
            sdk_metadata: None,
            metering_metadata: None,
            worker_version: None,
            versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
            deployment_version: None,
            worker_deployment_name: None,
            sticky: None,
            commands: vec![WorkflowCommand::ScheduleNexusOperation {
                operation_id: "op-1".to_string(),
                endpoint: "missing".to_string(),
                service: "charge".to_string(),
                operation: "authorize".to_string(),
                input: payloads("input"),
                schedule_to_close_timeout: Some(time::Duration::seconds(30)),
                schedule_to_start_timeout: None,
                start_to_close_timeout: None,
            }],
            eager_activities: Default::default(),
            inline_workflow_task: None,
            heartbeat: Default::default(),
            force_new_workflow_task: false,
            limits: Default::default(),
            delivered_update_ids: Vec::new(),
            request: tokeira_types::RequestContext::unattributed(time::OffsetDateTime::UNIX_EPOCH),
            now: OffsetDateTime::now_utc(),
            command_annotations: Default::default(),
            command_sizes: Vec::new(),
        })
        .await?;

    wait_for_history(&store, run_key, |history| {
        history.iter().any(|event| {
            matches!(
                &event.kind,
                HistoryEventKind::NexusOperationFailed { operation_id, .. }
                if operation_id == "op-1"
            )
        })
    })
    .await?;

    let failure = store
        .read_history_to_end(run_key, 0)
        .await?
        .into_iter()
        .find_map(|event| match event.kind {
            HistoryEventKind::NexusOperationFailed { failure, .. } => Some(
                tokeira_proto::conversions::common::payload_to_failure(&failure),
            ),
            _ => None,
        })
        .unwrap();
    let cause = failure.cause.unwrap();
    assert_eq!(cause.message, "endpoint not registered");
    assert!(cause.cause.is_none());
    assert!(
        matches!(cause.failure_info, Some(tokeira_proto::failure::failure::FailureInfo::NexusHandlerFailureInfo(info)) if info.r#type == "NOT_FOUND" && info.retry_behavior == 0)
    );
    assert_eq!(client.snapshot(), (0, 0));
    runtime.shutdown_timer_scanner().await?;
    runtime.shutdown_workflow_timeout_scanner().await?;
    runtime.shutdown_nexus_timeout_scanner().await?;
    Ok(())
}

/// Feature: agentic-conductor (tokeira-odori task 0.1) — conformance proof for
/// async, intra-cluster, **cross-namespace** Nexus. A parent workflow in the
/// `control` namespace schedules an async Nexus operation on a worker-targeted
/// endpoint in a **different** (`agents`) namespace; a handler polling the
/// agents-namespace broker responds `Started`, then later `Completed`, and the
/// completion routes back to the originator in the `control` namespace. Also
/// asserts a long schedule-to-close timeout (>= the 3600s agent wall budget) is
/// honored, so a long agent turn is never killed by a short default.
///
/// This exercises the path Odori's `RunWorkflow` (control) → `AgentWorkflow`
/// (agents) bridge depends on; the existing worker-targeted tests prove dispatch
/// but never resolve an async op back across the namespace boundary.
#[tokio::test]
async fn cross_namespace_async_nexus_completes_back_to_originator() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let client = Arc::new(MockNexusClient::new(
        NexusStartResult::AsyncAccepted {
            operation_token: "async-op-token".to_string(),
            links: Vec::new(),
        },
        true,
    ));
    let ns_control = NamespaceId::new();
    let ns_agents = NamespaceId::new();
    assert!(
        ns_control != ns_agents,
        "control and agents namespaces must differ for a cross-namespace test"
    );

    // Endpoint lives in `control` but targets a worker task queue in `agents`.
    let registry = seed_registry(vec![(
        "odori-agent",
        EndpointTarget::Worker {
            namespace_id: ns_agents,
            task_queue: TaskQueueName("odori-agent-nexus-q".to_string()),
        },
    )])
    .await;
    let mut runtime = runtime_with_registry(store.clone(), client.clone(), registry);

    // Parent ("RunWorkflow") in the control namespace.
    let workflow_id = WorkflowId("odori-run-xns".to_string());
    let parent_run_key = applied_state(
        &runtime
            .start_workflow(start_request(ns_control, workflow_id, "req-start"))
            .await?,
    )
    .run_key;

    // Schedule the async Nexus op with a 1-hour schedule-to-close timeout
    // (>= max_wall_seconds = 3600s); a short default would kill a long agent turn.
    let task = poll_wft(&runtime, ns_control, "workflow-q").await?;
    runtime
        .complete_workflow_task(WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token: task.token,
            identity: WorkerIdentity("control-worker".to_string()),
            sdk_metadata: None,
            metering_metadata: None,
            worker_version: None,
            versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
            deployment_version: None,
            worker_deployment_name: None,
            sticky: None,
            commands: vec![WorkflowCommand::ScheduleNexusOperation {
                operation_id: "op-agent".to_string(),
                endpoint: "odori-agent".to_string(),
                service: "odori.agent".to_string(),
                operation: "run_agent_turn".to_string(),
                input: payloads("agent-request"),
                schedule_to_close_timeout: Some(time::Duration::seconds(3600)),
                schedule_to_start_timeout: None,
                start_to_close_timeout: None,
            }],
            eager_activities: Default::default(),
            inline_workflow_task: None,
            heartbeat: Default::default(),
            force_new_workflow_task: false,
            limits: Default::default(),
            delivered_update_ids: Vec::new(),
            request: tokeira_types::RequestContext::unattributed(time::OffsetDateTime::UNIX_EPOCH),
            now: OffsetDateTime::now_utc(),
            command_annotations: Default::default(),
            command_sizes: Vec::new(),
        })
        .await?;

    // The task is dispatched to the AGENTS-namespace broker (cross-namespace).
    // Its public token identifies that delivery target; the CONTROL-namespace
    // originator remains private broker correlation.
    let broker_task = runtime
        .nexus_task_broker()
        .poll(
            ns_agents,
            TaskQueueName("odori-agent-nexus-q".to_string()),
            NEXUS_TASK_WAIT,
        )
        .await
        .expect("worker-targeted nexus task should publish to the agents-namespace broker");
    assert_eq!(broker_task.token.namespace_id, ns_agents.0.to_string());
    assert_eq!(broker_task.token.task_queue, "odori-agent-nexus-q");
    let scheduled_event_id = match runtime
        .nexus_task_broker()
        .consume(&broker_task.token.task_id)
        .await
    {
        Some(NexusTaskCorrelation::Workflow {
            run_key,
            operation_id,
            scheduled_event_id,
            ..
        }) => {
            assert_eq!(run_key, parent_run_key);
            assert_eq!(operation_id, "op-agent");
            scheduled_event_id
        }
        other => panic!("unexpected worker correlation: {other:?}"),
    };
    match &broker_task.request {
        NexusTaskRequest::StartOperation {
            service,
            operation,
            request_id,
            ..
        } => {
            assert_eq!(service, "odori.agent");
            assert_eq!(operation, "run_agent_turn");
            assert_eq!(request_id, "op-agent");
        }
        other => panic!("expected start operation task, got {other:?}"),
    }
    // A worker-targeted endpoint never calls the external HTTP client.
    assert_eq!(client.snapshot(), (0, 0));
    // The op is tracked for timeout, but its 1-hour deadline is far away.
    assert_eq!(runtime.nexus_timeout_tracking().snapshot().len(), 1);

    // Handler (in `agents`) accepts async: `Started` is non-terminal.
    assert!(
        runtime
            .resolve_nexus_operation(
                parent_run_key,
                "op-agent".to_string(),
                scheduled_event_id,
                None,
                tokeira_kernel::NexusResolution::Started {
                    operation_token: String::new(),
                    links: Vec::new()
                },
            )
            .await?,
        "Started resolution should apply"
    );
    wait_for_history(&store, parent_run_key, |history| {
        history.iter().any(|event| {
            matches!(
                &event.kind,
                HistoryEventKind::NexusOperationStarted { operation_id, .. }
                if operation_id == "op-agent"
            )
        })
    })
    .await?;
    assert!(
        !nexus_history_has_timeout(&store, parent_run_key, "op-agent").await?,
        "long schedule-to-close must not time out a pending op"
    );

    // Later, the agent turn finishes: completion routes back to the control parent.
    assert!(
        runtime
            .resolve_nexus_operation(
                parent_run_key,
                "op-agent".to_string(),
                scheduled_event_id,
                None,
                tokeira_kernel::NexusResolution::Completed {
                    result: payloads("agent-turn-result"),
                    links: Vec::new(),
                },
            )
            .await?,
        "Completed resolution should apply"
    );
    wait_for_history(&store, parent_run_key, |history| {
        history.iter().any(|event| {
            matches!(
                &event.kind,
                HistoryEventKind::NexusOperationCompleted { operation_id, .. }
                if operation_id == "op-agent"
            )
        })
    })
    .await?;

    // The control-namespace parent is woken with a fresh workflow task, and the
    // op never timed out (1-hour schedule-to-close honored).
    assert!(
        poll_wft(&runtime, ns_control, "workflow-q").await.is_ok(),
        "completion should schedule a workflow task back in the control namespace"
    );
    assert!(
        !nexus_history_has_timeout(&store, parent_run_key, "op-agent").await?,
        "resolved op must show completion, never a timeout"
    );
    assert!(
        runtime.nexus_timeout_tracking().snapshot().is_empty(),
        "a terminally-resolved op should no longer be tracked for timeout"
    );

    runtime.shutdown_timer_scanner().await?;
    runtime.shutdown_workflow_timeout_scanner().await?;
    runtime.shutdown_nexus_timeout_scanner().await?;
    Ok(())
}

async fn nexus_history_has_timeout(
    store: &InMemoryStore,
    run_key: RunKey,
    operation_id: &str,
) -> Result<bool> {
    Ok(store
        .read_history(run_key, 0, 256)
        .await?
        .iter()
        .any(|event| {
            matches!(
                &event.kind,
                HistoryEventKind::NexusOperationTimedOut { operation_id: oid, .. }
                if oid == operation_id
            )
        }))
}

async fn poll_wft(
    runtime: &TokeiraRuntime<InMemoryStore>,
    namespace_id: NamespaceId,
    task_queue: &str,
) -> Result<tokeira_runtime::StartedWorkflowTask> {
    runtime
        .poll_workflow_task(
            tokeira_types::QueueKey {
                namespace_id,
                task_queue: TaskQueueName(task_queue.to_string()),
                task_kind: tokeira_types::TaskKind::Workflow,
                deployment: None,
                build_id: None,
            },
            WorkerIdentity("worker-a".to_string()),
            tokio::time::Duration::from_millis(50),
        )
        .await?
        .ok_or_else(|| anyhow!("expected workflow task"))
}

async fn wait_for_history<F>(store: &InMemoryStore, run_key: RunKey, predicate: F) -> Result<()>
where
    F: Fn(&[HistoryEvent]) -> bool,
{
    let deadline = Instant::now() + std::time::Duration::from_secs(2);
    loop {
        let history = store.read_history(run_key, 0, 256).await?;
        if predicate(&history) {
            return Ok(());
        }
        if Instant::now() >= deadline {
            anyhow::bail!("timed out waiting for nexus history condition");
        }
        tokio::time::sleep(tokio::time::Duration::from_millis(20)).await;
    }
}

fn applied_state(result: &CommitResult) -> tokeira_kernel::WorkflowState {
    match result {
        CommitResult::Applied { new_state } => new_state.clone(),
        other => panic!("expected applied result, got {other:?}"),
    }
}

/// Poll the mock Nexus client until its `(start_calls, cancel_calls)` snapshot reaches
/// `want` (bounded), mirroring [`wait_for_history`]. A `DispatchOp::CancelNexusOperation`
/// is delivered after the WFT commit, so callers wait for the dispatch to land rather
/// than assume it is synchronous with `complete_workflow_task`.
async fn wait_for_client(client: &MockNexusClient, want: (usize, usize)) -> Result<()> {
    let deadline = Instant::now() + std::time::Duration::from_secs(2);
    loop {
        if client.snapshot() == want {
            return Ok(());
        }
        if Instant::now() >= deadline {
            anyhow::bail!("timed out waiting for nexus client snapshot {want:?}");
        }
        tokio::time::sleep(tokio::time::Duration::from_millis(20)).await;
    }
}

fn start_request(
    namespace_id: NamespaceId,
    workflow_id: WorkflowId,
    request_id: &str,
) -> StartRequest {
    let run_id = RunId::new();
    StartRequest {
        advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
        initiator: None,
        run_key: RunKey::new(),
        namespace_id,
        workflow_id,
        run_id,
        workflow_type: WorkflowType("example".to_string()),
        task_queue: TaskQueueName("workflow-q".to_string()),
        input: Payloads::default(),
        header: None,
        memo: Memo::default(),
        search_attributes: SearchAttributes::default(),
        workflow_execution_timeout: None,
        workflow_run_timeout: None,
        workflow_task_timeout: time::Duration::seconds(10),
        retry_policy: None,
        conflict_policy: tokeira_kernel::WorkflowIdConflictPolicy::Fail,
        reuse_policy: tokeira_kernel::WorkflowIdReusePolicy::AllowDuplicate,
        deployment: None,
        build_id: None,
        versioning_override: None,
        workflow_start_delay: None,
        client_cron_schedule: None,
        completion_callbacks: Vec::new(),
        user_metadata: None,
        links: Vec::new(),
        on_conflict_options: None,
        priority: None,
        attempt: 1,
        continued_execution_run_id: None,
        first_execution_run_id: None,
        parent_run_key: None,
        parent_workflow_id: None,
        parent_run_id: None,
        parent_namespace_id: None,
        parent_namespace_name: None,
        parent_initiated_event_id: 0,
        root_workflow_id: None,
        root_run_id: None,
        original_execution_run_id: Some(run_id),
        continued_failure: None,
        last_completion_result: None,
        first_run_started_at: None,
        request: RequestContext {
            request_id: RequestId(request_id.to_string()),
            caller_identity: None,
            principal: None,
            received_at: OffsetDateTime::now_utc(),
        },
        now: OffsetDateTime::now_utc(),
        cron_schedule: None,
        eager_execution_accepted: false,
        reserved_poller_identity: None,
        inherited_versioning_info: None,
    }
}

fn payloads(value: &str) -> Payloads {
    Payloads(vec![tokeira_types::Payload::new(value.as_bytes().to_vec())])
}

// Feature: nexus-async-completion, Property 5: completion token round-trip.
proptest! {
    #![proptest_config(ProptestConfig { cases: 256, .. ProptestConfig::default() })]

    /// For any `NexusCompletionToken`, `decode(encode(t)) == t`, and the encoding is the
    /// versioned `{v,d}` envelope. **Validates: Requirements 1.4, 1.5**
    #[test]
    fn property_p5_completion_token_round_trip(
        uuid_bytes in any::<[u8; 16]>(),
        operation_id in ".{0,64}",
        scheduled_event_id in any::<i64>(),
        request_id in ".{0,64}",
    ) {
        let token = NexusCompletionToken {
namespace_id: None, workflow_id: None,
            originator_run_key: RunKey(Uuid::from_bytes(uuid_bytes)),
            operation_id,
            scheduled_event_id,
            request_id,
            endpoint: String::new(),
            service: String::new(),
            operation: String::new(),
        };
        let encoded = token.encode().expect("encode succeeds");
        // The wire envelope is a `{v,d}` JSON object (mirrors callback_token.go @ v1.32.0).
        prop_assert!(encoded.contains("\"v\":"), "envelope carries a version field: {encoded}");
        prop_assert!(encoded.contains("\"d\":"), "envelope carries a data field: {encoded}");
        let decoded = NexusCompletionToken::decode(&encoded).expect("decode succeeds");
        prop_assert_eq!(decoded, token);
    }
}

/// A `{v,d}` envelope whose version != `COMPLETION_TOKEN_VERSION` is rejected, mirroring
/// `DecodeCallbackToken`'s `codes.InvalidArgument "unsupported token version"`
/// (`common/nexus/callback_token.go @ v1.32.0`).
#[test]
fn completion_token_decode_rejects_wrong_version() {
    use base64::Engine as _;
    let token = NexusCompletionToken {
        namespace_id: None,
        workflow_id: None,
        originator_run_key: RunKey(Uuid::from_u128(7)),
        operation_id: "op".into(),
        scheduled_event_id: 12,
        request_id: "req".into(),
        endpoint: String::new(),
        service: String::new(),
        operation: String::new(),
    };
    // Hand-roll an envelope with a bumped version but valid data.
    let inner = serde_json::to_vec(&token).expect("serialize inner");
    let bad = format!(
        "{{\"v\":{},\"d\":\"{}\"}}",
        COMPLETION_TOKEN_VERSION + 1,
        base64::engine::general_purpose::URL_SAFE.encode(inner),
    );
    let err = NexusCompletionToken::decode(&bad).expect_err("wrong version is rejected");
    assert!(
        err.to_string()
            .contains("unsupported nexus completion token version"),
        "unexpected error: {err}"
    );
}

/// A non-envelope string and a `{v,d}` envelope with undecodable data both fail to
/// decode (the inbound handler maps these to a `BadRequest`, Wave 5).
#[test]
fn completion_token_decode_rejects_malformed() {
    assert!(NexusCompletionToken::decode("not a token").is_err());
    assert!(
        NexusCompletionToken::decode("{\"v\":1,\"d\":\"!!! not base64 !!!\"}").is_err(),
        "undecodable base64 data is rejected"
    );
}

/// A correct `{v=1, d=valid-base64}` envelope whose decoded bytes are not a valid token
/// JSON is rejected at the inner-payload step (distinct from the version/base64 paths).
#[test]
fn completion_token_decode_rejects_garbage_inner_payload() {
    use base64::Engine as _;
    let bad = format!(
        "{{\"v\":{},\"d\":\"{}\"}}",
        COMPLETION_TOKEN_VERSION,
        base64::engine::general_purpose::URL_SAFE.encode(b"not a token json"),
    );
    let err = NexusCompletionToken::decode(&bad).expect_err("garbage inner payload is rejected");
    assert!(
        err.to_string()
            .contains("invalid nexus completion token payload"),
        "unexpected error: {err}"
    );
}

// ---- nexus-async-completion Wave 4: completion-callback firing + scanner ----

/// Records each `complete_operation` call and returns scripted outcomes (the last one
/// repeats once the script is exhausted), so a test can assert the firing handler built
/// the right request and drove the right lifecycle transition.
#[derive(Clone)]
struct RecordingCompletionClient {
    calls: Arc<Mutex<Vec<RecordedCompletion>>>,
    outcomes: Arc<Mutex<std::collections::VecDeque<CompletionDeliveryOutcome>>>,
    default_outcome: CompletionDeliveryOutcome,
}

#[derive(Clone, Debug)]
struct RecordedCompletion {
    url: String,
    token: String,
    operation_token: String,
    state: String,
    links: Vec<Link>,
    header: std::collections::BTreeMap<String, String>,
    start_time: Option<OffsetDateTime>,
    close_time: Option<OffsetDateTime>,
}

impl RecordingCompletionClient {
    fn new(
        script: Vec<CompletionDeliveryOutcome>,
        default_outcome: CompletionDeliveryOutcome,
    ) -> Self {
        Self {
            calls: Arc::new(Mutex::new(Vec::new())),
            outcomes: Arc::new(Mutex::new(script.into())),
            default_outcome,
        }
    }

    fn calls(&self) -> Vec<RecordedCompletion> {
        self.calls.lock().unwrap().clone()
    }
}

#[async_trait]
impl NexusCompletionClient for RecordingCompletionClient {
    async fn complete_operation(
        &self,
        url: &str,
        token: &str,
        operation_token: &str,
        completion: NexusCompletion,
        links: &[Link],
    ) -> Result<CompletionDeliveryOutcome> {
        let context = CompletionContext {
            header: &Default::default(),
            links,
            start_time: None,
            close_time: None,
        };
        self.complete_with_context(url, token, operation_token, completion, &context)
            .await
    }

    async fn complete_with_context(
        &self,
        url: &str,
        token: &str,
        operation_token: &str,
        completion: NexusCompletion,
        context: &CompletionContext<'_>,
    ) -> Result<CompletionDeliveryOutcome> {
        self.calls.lock().unwrap().push(RecordedCompletion {
            url: url.to_string(),
            token: token.to_string(),
            operation_token: operation_token.to_string(),
            state: completion.operation_state().to_string(),
            links: context.links.to_vec(),
            header: context.header.clone(),
            start_time: context.start_time,
            close_time: context.close_time,
        });
        Ok(self
            .outcomes
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| self.default_outcome.clone()))
    }
}

/// Completion client that makes the first two calls retryable, then holds both retry
/// calls at a barrier. Reaching the barrier proves the scanner dispatched the retries
/// concurrently; a serial scanner deadlocks on the first held request.
#[derive(Clone)]
struct ConcurrentRetryCompletionClient {
    calls: Arc<AtomicUsize>,
    retries_observed: Arc<Barrier>,
    release_retries: Arc<Barrier>,
}

impl ConcurrentRetryCompletionClient {
    fn new() -> Self {
        Self {
            calls: Arc::new(AtomicUsize::new(0)),
            // Two delivery tasks plus the test observer.
            retries_observed: Arc::new(Barrier::new(3)),
            release_retries: Arc::new(Barrier::new(3)),
        }
    }
}

#[async_trait]
impl NexusCompletionClient for ConcurrentRetryCompletionClient {
    async fn complete_operation(
        &self,
        _url: &str,
        _token: &str,
        _operation_token: &str,
        _completion: NexusCompletion,
        _links: &[tokeira_kernel::Link],
    ) -> Result<CompletionDeliveryOutcome> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        if call <= 2 {
            return Ok(CompletionDeliveryOutcome::RetryableError {
                detail: "retry together".to_string(),
            });
        }

        self.retries_observed.wait().await;
        self.release_retries.wait().await;
        Ok(CompletionDeliveryOutcome::Delivered)
    }
}

struct CallbackNamespaces;

#[async_trait]
impl tokeira_runtime::NexusNamespaceResolver for CallbackNamespaces {
    async fn name_for_id(&self, _: NamespaceId) -> Result<Option<String>> {
        Ok(Some("backing".into()))
    }
}

/// Build a runtime whose completion client is the recording mock and whose scanner ticks
/// fast (so a re-fire is observable without a long wait).
fn runtime_with_completion_client(
    store: Arc<InMemoryStore>,
    registry: NexusEndpointRegistry,
    completion_client: Arc<dyn NexusCompletionClient>,
) -> TokeiraRuntime<InMemoryStore> {
    runtime_with_callback_resolver(
        store,
        registry,
        completion_client,
        Some(Arc::new(CallbackNamespaces)),
    )
}

fn runtime_with_callback_resolver(
    store: Arc<InMemoryStore>,
    registry: NexusEndpointRegistry,
    completion_client: Arc<dyn NexusCompletionClient>,
    resolver: Option<Arc<dyn tokeira_runtime::NexusNamespaceResolver>>,
) -> TokeiraRuntime<InMemoryStore> {
    TokeiraRuntime::new_with_nexus_and_shards_and_endpoint(
        store,
        2,
        LaneConfig::default(),
        TimerScannerConfig::default(),
        WorkflowTimeoutScannerConfig::default(),
        ActivityTimeoutScannerConfig::default(),
        NexusTimeoutScannerConfig::default(),
        registry,
        Arc::new(MockNexusClient::new(
            NexusStartResult::AsyncAccepted {
                operation_token: "tok".to_string(),
                links: Vec::new(),
            },
            true,
        )),
        NexusCompletionDeps {
            client: completion_client,
            config: NexusCompletionRuntimeConfig::default(),
            scanner: CompletionCallbackScannerConfig {
                scan_interval: tokio::time::Duration::from_millis(10),
                max_per_scan: 100,
            },
        },
        1,
        "callback-test".into(),
        "127.0.0.1:0".into(),
        true,
        resolver,
        tokeira_clock::system_clock(),
    )
}

/// A `temporal://system` Nexus completion callback carrying its routing and operation
/// tokens — the shape WorkflowRunOperation attaches to a handler workflow.
fn system_completion_callback(token: &str) -> CompletionCallback {
    CompletionCallback {
        spec: CallbackSpec::Nexus {
            url: SYSTEM_CALLBACK_URL.to_string(),
            header: std::collections::BTreeMap::from([
                ("Temporal-Callback-Token".to_string(), token.to_string()),
                (
                    "Nexus-Operation-Token".to_string(),
                    "worker-operation-token".to_string(),
                ),
            ]),
        },
        links: Vec::new(),
        trigger: CallbackTrigger::WorkflowClosed,
        registration_time: None,
        state: CallbackState::Standby,
        attempt: 0,
        last_attempt_failure: None,
        last_attempt_complete_time: None,
        next_attempt_at: None,
    }
}

/// Advance paused time so delivery timers can fire while the run is polled.
async fn wait_for_run_paused(
    store: &InMemoryStore,
    run_key: RunKey,
    predicate: impl Fn(&tokeira_kernel::WorkflowState) -> bool,
) -> Result<tokeira_kernel::WorkflowState> {
    tokio::time::timeout(NEXUS_TASK_WAIT, async {
        loop {
            if let tokeira_kernel::LoadedRun::Existing(state) = store.load_run(run_key).await?
                && predicate(&state)
            {
                return Ok(state);
            }
            tokio::time::advance(std::time::Duration::from_millis(10)).await;
        }
    })
    .await?
}

/// Poll the run state until `predicate` holds (bounded), mirroring `wait_for_history`.
async fn wait_for_run<F>(
    store: &InMemoryStore,
    run_key: RunKey,
    predicate: F,
) -> Result<tokeira_kernel::WorkflowState>
where
    F: Fn(&tokeira_kernel::WorkflowState) -> bool,
{
    let deadline = Instant::now() + std::time::Duration::from_secs(2);
    loop {
        if let tokeira_kernel::LoadedRun::Existing(state) = store.load_run(run_key).await?
            && predicate(&state)
        {
            return Ok(state);
        }
        if Instant::now() >= deadline {
            anyhow::bail!("timed out waiting for run condition");
        }
        tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;
    }
}

/// Start a workflow carrying `callbacks`, run one WFT, and close it with `close`.
async fn close_workflow_with_callbacks(
    runtime: &TokeiraRuntime<InMemoryStore>,
    namespace_id: NamespaceId,
    workflow_id: WorkflowId,
    callbacks: Vec<CompletionCallback>,
    close: WorkflowCommand,
) -> Result<RunKey> {
    let mut start = start_request(namespace_id, workflow_id, "req-start");
    start.completion_callbacks = callbacks;
    let run_key = applied_state(&runtime.start_workflow(start).await?).run_key;
    finish_task(runtime, namespace_id, vec![close]).await?;
    Ok(run_key)
}

async fn finish_task(
    runtime: &TokeiraRuntime<InMemoryStore>,
    namespace_id: NamespaceId,
    commands: Vec<WorkflowCommand>,
) -> Result<()> {
    let task = poll_wft(runtime, namespace_id, "workflow-q").await?;
    finish_polled_task(runtime, task, commands).await
}

async fn finish_polled_task(
    runtime: &TokeiraRuntime<InMemoryStore>,
    task: tokeira_runtime::StartedWorkflowTask,
    commands: Vec<WorkflowCommand>,
) -> Result<()> {
    finish_with_headers(runtime, task, commands, Default::default()).await
}

async fn finish_with_headers(
    runtime: &TokeiraRuntime<InMemoryStore>,
    task: tokeira_runtime::StartedWorkflowTask,
    commands: Vec<WorkflowCommand>,
    headers: std::collections::BTreeMap<String, String>,
) -> Result<()> {
    let mut annotations = std::collections::BTreeMap::new();
    if !headers.is_empty() {
        annotations.insert(
            0,
            tokeira_kernel::CommandAnnotations {
                nexus_header: headers,
                ..Default::default()
            },
        );
    }
    finish_at(
        runtime,
        task,
        commands,
        annotations,
        OffsetDateTime::now_utc(),
    )
    .await
}

/// `now` is when the operations of `commands` count as scheduled.
async fn finish_at(
    runtime: &TokeiraRuntime<InMemoryStore>,
    task: tokeira_runtime::StartedWorkflowTask,
    commands: Vec<WorkflowCommand>,
    annotations: std::collections::BTreeMap<usize, tokeira_kernel::CommandAnnotations>,
    now: OffsetDateTime,
) -> Result<()> {
    runtime
        .complete_workflow_task(WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token: task.token,
            identity: WorkerIdentity("worker-a".to_string()),
            sdk_metadata: None,
            metering_metadata: None,
            worker_version: None,
            versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
            deployment_version: None,
            worker_deployment_name: None,
            sticky: None,
            commands,
            eager_activities: Default::default(),
            inline_workflow_task: None,
            heartbeat: Default::default(),
            force_new_workflow_task: false,
            limits: Default::default(),
            delivered_update_ids: Vec::new(),
            request: tokeira_types::RequestContext::unattributed(time::OffsetDateTime::UNIX_EPOCH),
            now,
            command_annotations: annotations,
            command_sizes: Vec::new(),
        })
        .await?;
    Ok(())
}

#[tokio::test]
async fn nexus_callback_after_reset_requires_same_request_and_schedule() -> Result<()> {
    Box::pin(callback_after_reset(false)).await
}

#[tokio::test]
async fn nexus_callback_after_original_deletion_requires_identity_and_matching_operation()
-> Result<()> {
    Box::pin(callback_after_reset(true)).await
}

async fn callback_after_reset(delete: bool) -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let runtime = runtime_with_nexus(
        store.clone(),
        Arc::new(MockNexusClient::new(
            NexusStartResult::AsyncAccepted {
                operation_token: "handler".into(),
                links: vec![],
            },
            true,
        )),
    )
    .await;
    let ns = NamespaceId::new();
    let workflow = WorkflowId("reset-caller".into());
    let mut start = start_request(ns, workflow.clone(), "start");
    start.run_key = RunKey::derive(ns, &workflow, start.run_id);
    let execution = ExecutionRef {
        namespace_id: ns,
        workflow_id: workflow.clone(),
        run_id: Some(start.run_id),
    };
    let original = applied_state(&runtime.start_workflow(start).await?).run_key;
    finish_task(
        &runtime,
        ns,
        vec![WorkflowCommand::ScheduleNexusOperation {
            operation_id: "request".into(),
            endpoint: "payments".into(),
            service: "charge".into(),
            operation: "authorize".into(),
            input: payloads("input"),
            schedule_to_close_timeout: None,
            schedule_to_start_timeout: None,
            start_to_close_timeout: None,
        }],
    )
    .await?;
    let state = wait_for_run(&store, original, |state| {
        state
            .pending_nexus_operations
            .get("request")
            .is_some_and(|op| op.started)
    })
    .await?;
    let scheduled = state.pending_nexus_operations["request"].scheduled_event_id;
    finish_task(&runtime, ns, vec![]).await?;
    let history = store.read_history(original, 0, 256).await?;
    let fork_event_id = history
        .iter()
        .rev()
        .find(|event| matches!(event.kind, HistoryEventKind::WorkflowTaskCompleted { .. }))
        .unwrap()
        .event_id;
    let reset = runtime
        .reset_workflow(
            execution,
            ResetRequest {
                fork_event_id,
                new_run_id: RunId::new(),
                reason: "keep the pending operation".into(),
                request: RequestContext {
                    request_id: RequestId("reset".into()),
                    ..RequestContext::unattributed(OffsetDateTime::now_utc())
                },
                reapply_exclude_signal: false,
                reapply_exclude_update: false,
                reapply_exclude_nexus: false,
                reapply_exclude_all: false,
                post_reset_options: vec![],
                expected_current_run_key: None,
                now: OffsetDateTime::now_utc(),
            },
        )
        .await?;
    if delete {
        let now = OffsetDateTime::now_utc();
        runtime
            .delete_workflow(
                original,
                tokeira_runtime::DeleteWorkflowRequest {
                    request: RequestContext::unattributed(now),
                    now,
                    purge_inline: true,
                },
            )
            .await?;
        assert!(matches!(
            store.load_run(original).await?,
            tokeira_kernel::LoadedRun::Absent
        ));
    }
    let complete = |id: &str, event_id, identity: Option<WorkflowId>| {
        runtime.resolve_nexus_operation(
            original,
            id.to_owned(),
            event_id,
            None,
            NexusResolution::CompletionReceived {
                namespace_id: Some(ns),
                workflow_id: identity,
                operation_token: String::new(),
                start_time: None,
                start_links: vec![],
                outcome: NexusCompletionOutcome::Succeeded {
                    result: payloads("result"),
                },
            },
        )
    };
    if delete {
        assert!(!complete("request", scheduled, None).await?);
    }
    assert!(!complete("request", scheduled, Some(WorkflowId("other".into()))).await?);
    let identity = delete.then_some(workflow);
    assert!(!complete("unrelated", scheduled, identity.clone()).await?);
    assert!(!complete("request", scheduled + 1, identity.clone()).await?);
    assert!(complete("request", scheduled, identity.clone()).await?);
    assert!(!complete("request", scheduled, identity).await?);
    let history = store.read_history(reset.successor_run_key, 0, 256).await?;
    assert_eq!(
        history
            .iter()
            .filter(|event| matches!(event.kind, HistoryEventKind::NexusOperationStarted { .. }))
            .count(),
        1
    );
    assert_eq!(history.iter().filter(|event| matches!(&event.kind,
        HistoryEventKind::NexusOperationCompleted { result, links, .. } if result == &payloads("result") && links.is_empty())).count(), 1);
    assert!(
        !store
            .read_history(original, 0, 256)
            .await?
            .iter()
            .any(|event| matches!(event.kind, HistoryEventKind::NexusOperationCompleted { .. }))
    );
    Ok(())
}

fn event_principal(name: &str) -> EventPrincipal {
    EventPrincipal {
        principal_type: "jwt".into(),
        name: name.into(),
    }
}

/// A run with a Nexus operation that no handler answers by itself, and a reset
/// point after it was scheduled.
struct ResetCaller {
    store: Arc<InMemoryStore>,
    runtime: TokeiraRuntime<InMemoryStore>,
    clock: Arc<NexusClock>,
    execution: ExecutionRef,
    run: RunKey,
    scheduled_event_id: i64,
    fork_event_id: i64,
}

impl ResetCaller {
    async fn new(start_to_close_timeout: Option<time::Duration>, cancel: bool) -> Result<Self> {
        let store = Arc::new(InMemoryStore::default());
        let ns = NamespaceId::new();
        let clock = Arc::new(NexusClock(Mutex::new(OffsetDateTime::now_utc())));
        let runtime = runtime_with_clock(
            store.clone(),
            Arc::new(tokeira_runtime::NoopNexusHttpClient),
            worker_registry(ns).await,
            clock.clone(),
        );
        let workflow_id = WorkflowId("reset-caller".into());
        let mut start = start_request(ns, workflow_id.clone(), "start");
        start.run_key = RunKey::derive(ns, &workflow_id, start.run_id);
        // A run that continues as new within a second delays its successor's
        // first workflow task.
        start.now -= time::Duration::minutes(1);
        let run = start.run_key;
        let execution = ExecutionRef {
            namespace_id: ns,
            workflow_id,
            run_id: Some(start.run_id),
        };
        runtime.start_workflow(start).await?;
        let mut caller = Self {
            store,
            runtime,
            clock,
            execution,
            run,
            scheduled_event_id: 0,
            fork_event_id: 0,
        };
        caller
            .finish(vec![Self::schedule("request", start_to_close_timeout)])
            .await?;
        caller.scheduled_event_id =
            caller.state(run).await?.pending_nexus_operations["request"].scheduled_event_id;
        if cancel {
            caller.signal().await?;
            let scheduled_event_id = caller.scheduled_event_id;
            caller
                .finish(vec![WorkflowCommand::CancelNexusOperation {
                    scheduled_event_id,
                }])
                .await?;
        }
        caller.signal().await?;
        caller.finish(vec![]).await?;
        caller.fork_event_id = caller
            .store
            .read_history(run, 0, 256)
            .await?
            .iter()
            .rfind(|event| matches!(event.kind, HistoryEventKind::WorkflowTaskCompleted { .. }))
            .expect("completed workflow task")
            .event_id;
        Ok(caller)
    }

    fn schedule(operation_id: &str, timeout: Option<time::Duration>) -> WorkflowCommand {
        WorkflowCommand::ScheduleNexusOperation {
            operation_id: operation_id.into(),
            endpoint: "payments".into(),
            service: "charge".into(),
            operation: "authorize".into(),
            input: payloads("input"),
            schedule_to_close_timeout: None,
            schedule_to_start_timeout: None,
            start_to_close_timeout: timeout,
        }
    }

    async fn finish(&self, commands: Vec<WorkflowCommand>) -> Result<()> {
        finish_task(&self.runtime, self.execution.namespace_id, commands).await
    }

    async fn signal(&self) -> Result<()> {
        let now = OffsetDateTime::now_utc();
        self.runtime
            .signal_workflow(
                ExecutionRef {
                    run_id: None,
                    ..self.execution.clone()
                },
                SignalRequest {
                    signal_name: "signal".into(),
                    input: Payloads::default(),
                    header: None,
                    links: vec![],
                    request: RequestContext {
                        request_id: RequestId(Uuid::new_v4().to_string()),
                        principal: Some(event_principal("sender")),
                        ..RequestContext::unattributed(now)
                    },
                    now,
                },
            )
            .await?;
        Ok(())
    }

    async fn resolve(
        &self,
        run: RunKey,
        operation_id: &str,
        resolution: NexusResolution,
    ) -> Result<bool> {
        self.runtime
            .resolve_nexus_operation(
                run,
                operation_id.into(),
                self.scheduled_event_id,
                None,
                resolution,
            )
            .await
    }

    async fn started(&self, run: RunKey, operation_id: &str) -> Result<()> {
        let resolution = NexusResolution::Started {
            operation_token: "handler".into(),
            links: vec![],
        };
        assert!(self.resolve(run, operation_id, resolution).await?);
        Ok(())
    }

    async fn completed(&self, run: RunKey, operation_id: &str) -> Result<()> {
        let resolution = NexusResolution::Completed {
            result: payloads("result"),
            links: vec![],
        };
        assert!(self.resolve(run, operation_id, resolution).await?);
        Ok(())
    }

    /// Deliver the handler's callback, which still names the original run.
    async fn callback(&self) -> Result<bool> {
        let resolution = NexusResolution::CompletionReceived {
            namespace_id: Some(self.execution.namespace_id),
            workflow_id: None,
            operation_token: "handler".into(),
            start_time: None,
            start_links: vec![],
            outcome: NexusCompletionOutcome::Succeeded {
                result: payloads("result"),
            },
        };
        self.resolve(self.run, "request", resolution).await
    }

    async fn reset(&self, reapply_exclude_nexus: bool) -> Result<RunKey> {
        let now = self.clock.0.lock().unwrap().to_owned();
        let reset = self
            .runtime
            .reset_workflow(
                self.execution.clone(),
                ResetRequest {
                    fork_event_id: self.fork_event_id,
                    new_run_id: RunId::new(),
                    reason: "reset".into(),
                    request: RequestContext {
                        request_id: RequestId("reset".into()),
                        principal: Some(event_principal("resetter")),
                        ..RequestContext::unattributed(now)
                    },
                    reapply_exclude_signal: false,
                    reapply_exclude_update: false,
                    reapply_exclude_nexus,
                    reapply_exclude_all: false,
                    post_reset_options: vec![],
                    expected_current_run_key: None,
                    now,
                },
            )
            .await?;
        Ok(reset.successor_run_key)
    }

    async fn state(&self, run: RunKey) -> Result<tokeira_kernel::WorkflowState> {
        match self.store.load_run(run).await? {
            tokeira_kernel::LoadedRun::Existing(state) => Ok(state),
            tokeira_kernel::LoadedRun::Absent => anyhow::bail!("missing run"),
        }
    }

    /// What `run`'s history says about its operations after their schedule.
    async fn answers(&self, run: RunKey) -> Result<Vec<&'static str>> {
        let history = self.store.read_history(run, 0, 256).await?;
        Ok(history
            .iter()
            .filter_map(|event| match event.kind {
                HistoryEventKind::NexusOperationStarted { .. } => Some("started"),
                HistoryEventKind::NexusOperationCompleted { .. } => Some("completed"),
                HistoryEventKind::NexusOperationTimedOut { .. } => Some("timed-out"),
                _ => None,
            })
            .collect())
    }

    /// The operation calls `run` still owes its handlers.
    async fn owed(&self, run: RunKey, kind: tokeira_kernel::OperationKind) -> Result<Vec<i64>> {
        let page = self
            .store
            .read_operation_page(ShardId(0), kind, ScanBound::Capture, None, 16)
            .await?;
        Ok(page
            .rows
            .iter()
            .map(|row| row.incarnation.key)
            .filter(|key| key.source_run == run)
            .map(|key| key.initiating_event)
            .collect())
    }
}

#[tokio::test]
async fn reset_keeps_an_outcome_that_followed_its_point_unless_nexus_is_excluded() -> Result<()> {
    for exclude_nexus in [false, true] {
        let caller = ResetCaller::new(None, false).await?;
        caller.started(caller.run, "request").await?;
        caller.completed(caller.run, "request").await?;
        let run = caller.reset(exclude_nexus).await?;

        let pending = caller.state(run).await?.pending_nexus_operations;
        let owed = caller
            .owed(run, tokeira_kernel::OperationKind::NexusStart)
            .await?;
        if exclude_nexus {
            // The new run sends the start again under the same request ID, which
            // the handler can deduplicate.
            assert!(!pending["request"].started);
            assert_eq!(owed, [caller.scheduled_event_id]);
            assert!(caller.answers(run).await?.is_empty());
        } else {
            assert!(pending.is_empty());
            assert!(owed.is_empty());
            assert_eq!(caller.answers(run).await?, ["started", "completed"]);
            assert!(!caller.callback().await?, "a repeat finds no operation");
        }
    }
    Ok(())
}

#[tokio::test]
async fn reset_keeps_an_operation_that_started_after_its_point() -> Result<()> {
    let caller = ResetCaller::new(None, true).await?;
    caller.started(caller.run, "request").await?;
    let run = caller.reset(false).await?;

    let operation = caller.state(run).await?.pending_nexus_operations["request"].clone();
    assert!(operation.started);
    assert_eq!(operation.operation_token, "handler");
    assert!(
        caller
            .owed(run, tokeira_kernel::OperationKind::NexusStart)
            .await?
            .is_empty()
    );
    // The cancellation waited for the start, so the new run owes it now.
    assert_eq!(
        caller
            .owed(run, tokeira_kernel::OperationKind::NexusCancel)
            .await?,
        [caller.scheduled_event_id]
    );
    assert!(caller.callback().await?);
    assert_eq!(caller.answers(run).await?, ["started", "completed"]);
    assert!(caller.state(run).await?.pending_nexus_operations.is_empty());
    Ok(())
}

// Start-to-close counts from the start the handler accepted, however late the
// reset is (components/nexusoperations/statemachine.go:161-170 @ v1.32.0).
#[tokio::test]
async fn reset_fires_a_start_to_close_timeout_that_has_already_passed() -> Result<()> {
    let caller = ResetCaller::new(Some(time::Duration::minutes(10)), false).await?;
    caller.started(caller.run, "request").await?;
    caller
        .finish(vec![WorkflowCommand::CompleteWorkflow {
            result: payloads("done"),
        }])
        .await?;
    *caller.clock.0.lock().unwrap() += time::Duration::minutes(11);
    let run = caller.reset(false).await?;
    wait_for_history(&caller.store, run, |history| {
        history.iter().any(|event| {
            matches!(
                event.kind,
                HistoryEventKind::NexusOperationTimedOut {
                    timeout_type: NexusTimeoutType::StartToClose,
                    ..
                }
            )
        })
    })
    .await?;
    assert_eq!(caller.answers(run).await?, ["started", "timed-out"]);
    Ok(())
}

// Terminating the current run flushes its buffer into history, where the reset
// reads it (service/history/ndc/workflow_resetter.go:179-203 @ v1.32.0).
#[tokio::test]
async fn reset_keeps_an_outcome_waiting_behind_a_workflow_task() -> Result<()> {
    let caller = ResetCaller::new(None, false).await?;
    caller.signal().await?;
    let _running = poll_wft(&caller.runtime, caller.execution.namespace_id, "workflow-q").await?;
    caller.started(caller.run, "request").await?;
    caller.completed(caller.run, "request").await?;
    assert!(
        caller.answers(caller.run).await?.is_empty(),
        "the events are still buffered"
    );
    let run = caller.reset(false).await?;
    assert_eq!(caller.answers(run).await?, ["started", "completed"]);
    assert!(caller.state(run).await?.pending_nexus_operations.is_empty());
    Ok(())
}

#[tokio::test]
async fn reset_ignores_the_outcome_of_a_later_runs_own_operation() -> Result<()> {
    let caller = ResetCaller::new(None, false).await?;
    caller.signal().await?;
    let new_run_id = RunId::new();
    caller
        .finish(vec![WorkflowCommand::ContinueAsNew {
            inherit_build_id: false,
            new_run_id,
            workflow_type: WorkflowType("example".into()),
            task_queue: TaskQueueName("workflow-q".into()),
            input: Payloads::default(),
            memo: Default::default(),
            search_attributes: Default::default(),
            workflow_execution_timeout: None,
            workflow_run_timeout: None,
            workflow_task_timeout: time::Duration::seconds(10),
            retry_policy: None,
            header: None,
            initial_versioning_behavior: Default::default(),
            successor_versioning_info: None,
        }])
        .await?;
    let later = RunKey::derive(
        caller.execution.namespace_id,
        &caller.execution.workflow_id,
        new_run_id,
    );
    caller
        .finish(vec![ResetCaller::schedule("later", None)])
        .await?;
    // Both operations sit at the same event ID, so only the request ID tells
    // them apart.
    assert_eq!(
        caller.state(later).await?.pending_nexus_operations["later"].scheduled_event_id,
        caller.scheduled_event_id
    );
    caller.started(later, "later").await?;
    caller.completed(later, "later").await?;

    let run = caller.reset(false).await?;
    assert!(caller.answers(run).await?.is_empty());
    let pending = caller.state(run).await?.pending_nexus_operations;
    assert_eq!(pending.keys().collect::<Vec<_>>(), ["request"]);
    assert!(!pending["request"].started);
    Ok(())
}

// Copied events keep who caused them. Reapplied events are new ones that the
// reset writes (service/history/ndc/workflow_resetter.go:363-374,948-1140 and
// service/history/workflow/mutable_state_impl.go:7694-7713 @ v1.32.0).
#[tokio::test]
async fn reset_attributes_only_the_events_it_writes_to_the_resetter() -> Result<()> {
    let caller = ResetCaller::new(None, false).await?;
    caller.started(caller.run, "request").await?;
    caller.signal().await?;
    let run = caller.reset(false).await?;
    let history = caller.store.read_attributed_history(run, 0, 256).await?;
    let (copied, written): (Vec<_>, Vec<_>) = history
        .iter()
        .partition(|entry| entry.event.event_id < caller.fork_event_id);
    let signals = |entries: &[&tokeira_storage::AttributedHistoryEvent]| {
        entries
            .iter()
            .filter(|entry| {
                matches!(
                    entry.event.kind,
                    HistoryEventKind::WorkflowExecutionSignaled { .. }
                )
            })
            .map(|entry| entry.principal.clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(signals(&copied), [Some(event_principal("sender"))]);
    assert_eq!(signals(&written), [Some(event_principal("resetter"))]);
    for entry in written {
        assert_eq!(
            entry.principal,
            Some(event_principal("resetter")),
            "{:?}",
            entry.event.kind
        );
    }
    Ok(())
}

/// Start a workflow carrying one callback and close it with `close`.
async fn close_workflow_with_callback(
    runtime: &TokeiraRuntime<InMemoryStore>,
    namespace_id: NamespaceId,
    workflow_id: WorkflowId,
    callback: CompletionCallback,
    close: WorkflowCommand,
) -> Result<RunKey> {
    close_workflow_with_callbacks(runtime, namespace_id, workflow_id, vec![callback], close).await
}

struct MissingNamespace;

#[async_trait]
impl tokeira_runtime::NexusNamespaceResolver for MissingNamespace {
    async fn name_for_id(&self, _: NamespaceId) -> Result<Option<String>> {
        Ok(None)
    }
}

#[tokio::test]
async fn nexus_callback_omits_caller_links_without_resolver_or_name() -> Result<()> {
    let missing: Arc<dyn tokeira_runtime::NexusNamespaceResolver> = Arc::new(MissingNamespace);
    for resolver in [None, Some(missing)] {
        let store = Arc::new(InMemoryStore::default());
        let client = Arc::new(RecordingCompletionClient::new(
            vec![],
            CompletionDeliveryOutcome::Delivered,
        ));
        let runtime = runtime_with_callback_resolver(
            store.clone(),
            Default::default(),
            client.clone(),
            resolver,
        );
        let mut callback = system_completion_callback("caller");
        callback.links.push(Link::WorkflowEvent {
            namespace: "caller".into(),
            workflow_id: "caller".into(),
            run_id: RunId::new().0.to_string(),
            reference: Some(LinkWorkflowEventReference::Event {
                event_id: 5,
                event_type: tokeira_proto::enums::EventType::NexusOperationScheduled as i32,
            }),
        });
        let key = close_workflow_with_callback(
            &runtime,
            NamespaceId::new(),
            WorkflowId("handler".into()),
            callback,
            WorkflowCommand::CompleteWorkflow {
                result: payloads("done"),
            },
        )
        .await?;
        wait_for_run(&store, key, |state| {
            state.completion_callbacks[0].state == CallbackState::Succeeded
        })
        .await?;
        assert!(client.calls()[0].links.is_empty());
    }
    Ok(())
}

#[tokio::test]
async fn nexus_callbacks_identify_start_and_buffered_attachment_by_request() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let client = Arc::new(RecordingCompletionClient::new(
        vec![
            CompletionDeliveryOutcome::RetryableError {
                detail: "retry".into()
            };
            4
        ],
        CompletionDeliveryOutcome::Delivered,
    ));
    let runtime = runtime_with_completion_client(store.clone(), Default::default(), client.clone());
    let ns = NamespaceId::new();
    let workflow = WorkflowId("handler".into());
    let registration = system_completion_callback("identical");
    let mut start = start_request(ns, workflow.clone(), "initial");
    start.completion_callbacks = vec![registration.clone()];
    let state = applied_state(&runtime.start_workflow(start).await?);
    let task = poll_wft(&runtime, ns, "workflow-q").await?;
    for (request_id, count) in [("first", 2), ("no-callbacks", 0), ("last", 1)] {
        let mut attach = start_request(ns, workflow.clone(), request_id);
        attach.completion_callbacks = vec![registration.clone(); count];
        attach.conflict_policy = tokeira_kernel::WorkflowIdConflictPolicy::UseExisting;
        attach.on_conflict_options = Some(OnConflictOptions {
            attach_request_id: true,
            attach_completion_callbacks: true,
            attach_links: false,
        });
        runtime.start_workflow_with_policy(attach).await?;
    }
    finish_polled_task(&runtime, task, vec![]).await?;
    finish_task(
        &runtime,
        ns,
        vec![WorkflowCommand::CompleteWorkflow {
            result: payloads("done"),
        }],
    )
    .await?;
    wait_for_run(&store, state.run_key, |run| {
        run.completion_callbacks.len() == 4
            && run
                .completion_callbacks
                .iter()
                .all(|cb| cb.state == CallbackState::BackingOff)
    })
    .await?;
    // A single extra attachment read on any retry consumes the injected failure.
    store.fail_history_event_reads(1).await;
    wait_for_run(&store, state.run_key, |run| {
        run.completion_callbacks
            .iter()
            .all(|cb| cb.state == CallbackState::Succeeded)
    })
    .await?;
    assert!(store.read_history_event(state.run_key, 1).await.is_err());
    let closed = wait_for_run(&store, state.run_key, |run| run.closed_at.is_some()).await?;
    let CallbackSpec::Nexus { header, .. } = &registration.spec;
    let calls = client.calls();
    assert_eq!(calls.len(), 8);
    for attempts in calls.as_chunks::<4>().0 {
        let mut references = Vec::new();
        for call in attempts {
            assert_eq!(call.token, "identical");
            assert_eq!(call.start_time, Some(state.started_at));
            assert_eq!(call.close_time, closed.closed_at);
            assert_eq!(&call.header, header);
            let [
                Link::WorkflowEvent {
                    namespace,
                    workflow_id,
                    run_id,
                    reference: Some(reference),
                },
            ] = call.links.as_slice()
            else {
                panic!("expected a backing link")
            };
            assert_eq!(
                (namespace, workflow_id, run_id),
                (
                    &"backing".to_owned(),
                    &workflow.0,
                    &state.run_id.0.to_string()
                )
            );
            match reference {
                LinkWorkflowEventReference::Event {
                    event_id: 1,
                    event_type,
                } if *event_type
                    == tokeira_proto::enums::EventType::WorkflowExecutionStarted as i32 =>
                {
                    references.push("start")
                }
                LinkWorkflowEventReference::RequestId {
                    request_id,
                    event_type,
                } if *event_type
                    == tokeira_proto::enums::EventType::WorkflowExecutionOptionsUpdated as i32 =>
                {
                    references.push(request_id)
                }
                other => panic!("unexpected link {other:?}"),
            }
        }
        references.sort_unstable();
        assert_eq!(references, ["first", "first", "last", "start"]);
    }
    Ok(())
}

#[tokio::test]
async fn legacy_source_header_cannot_redirect_an_external_callback() -> Result<()> {
    let client = RecordingCompletionClient::new(Vec::new(), CompletionDeliveryOutcome::Delivered);
    let url = "https://example.com/callback";
    tokeira_runtime::invoke_nexus_callback(
        &client,
        &NexusCompletionRuntimeConfig::default(),
        url,
        NexusCompletion::Succeeded(Payloads::default()),
        &CompletionContext {
            header: &[("source".to_owned(), "local".to_owned())].into(),
            links: &[],
            start_time: None,
            close_time: None,
        },
    )
    .await?;
    assert_eq!(client.calls()[0].url, url);
    Ok(())
}

#[tokio::test]
async fn completion_callback_delivered_on_close_succeeds() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let namespace_id = NamespaceId::new();
    let registry = NexusEndpointRegistry::default();
    let client = Arc::new(RecordingCompletionClient::new(
        Vec::new(),
        CompletionDeliveryOutcome::Delivered,
    ));
    let runtime = runtime_with_completion_client(store.clone(), registry, client.clone());

    let token = NexusCompletionToken {
        namespace_id: None,
        workflow_id: None,
        originator_run_key: RunKey(uuid::Uuid::from_u128(42)),
        operation_id: "op-async".to_string(),
        scheduled_event_id: 7,
        request_id: "op-async".to_string(),
        endpoint: String::new(),
        service: String::new(),
        operation: String::new(),
    }
    .encode()
    .expect("encode token");

    let run_key = close_workflow_with_callback(
        &runtime,
        namespace_id,
        WorkflowId("handler-wf".to_string()),
        system_completion_callback(&token),
        WorkflowCommand::CompleteWorkflow {
            result: payloads("agent-result"),
        },
    )
    .await?;

    // The callback reaches `Succeeded` once the (Noop-Delivered) POST is acknowledged.
    let closed = wait_for_run(&store, run_key, |state| {
        state
            .completion_callbacks
            .first()
            .map(|cb| cb.state.clone())
            == Some(CallbackState::Succeeded)
    })
    .await?;
    assert_eq!(closed.completion_callbacks.len(), 1);

    // The firing handler resolved `temporal://system` to the configured listener and sent
    // the original token + a `succeeded` state.
    let calls = client.calls();
    assert_eq!(calls.len(), 1, "exactly one delivery attempt");
    assert_eq!(
        calls[0].url,
        format!(
            "{}{}",
            NexusCompletionRuntimeConfig::default().system_callback_url,
            tokeira_runtime::NEXUS_CALLBACK_PATH
        )
    );
    assert_eq!(calls[0].state, "succeeded");
    assert_eq!(calls[0].operation_token, "worker-operation-token");
    let decoded = NexusCompletionToken::decode(&calls[0].token).expect("token round-trips");
    assert_eq!(decoded.operation_id, "op-async");
    assert_eq!(decoded.scheduled_event_id, 7);
    Ok(())
}

/// Regression: a callback attached via the real `StartWorkflowExecution` path is stored
/// with a **lowercased** header key (`callback_to_edge` lowercases keys to mirror
/// v1.32.0's `nexus.Header`). The firing path must still find the token — a case-sensitive
/// lookup would miss it, fire with an empty token, and the inbound listener would 400, so
/// the caller's async op would never resolve (the multiple-callers conformance timeout).
#[tokio::test]
async fn completion_callback_fires_with_lowercased_token_header() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let namespace_id = NamespaceId::new();
    let registry = NexusEndpointRegistry::default();
    let client = Arc::new(RecordingCompletionClient::new(
        Vec::new(),
        CompletionDeliveryOutcome::Delivered,
    ));
    let runtime = runtime_with_completion_client(store.clone(), registry, client.clone());

    let token = NexusCompletionToken {
        namespace_id: None,
        workflow_id: None,
        originator_run_key: RunKey(uuid::Uuid::from_u128(99)),
        operation_id: "op-lower".to_string(),
        scheduled_event_id: 11,
        request_id: "op-lower".to_string(),
        endpoint: String::new(),
        service: String::new(),
        operation: String::new(),
    }
    .encode()
    .expect("encode token");

    // The key as the inbound StartWorkflowExecution path stores it: lowercase.
    let callback = CompletionCallback {
        spec: CallbackSpec::Nexus {
            url: SYSTEM_CALLBACK_URL.to_string(),
            header: std::collections::BTreeMap::from([
                ("temporal-callback-token".to_string(), token.clone()),
                (
                    "nexus-operation-token".to_string(),
                    "lowercase-operation-token".to_string(),
                ),
            ]),
        },
        links: Vec::new(),
        trigger: CallbackTrigger::WorkflowClosed,
        registration_time: None,
        state: CallbackState::Standby,
        attempt: 0,
        last_attempt_failure: None,
        last_attempt_complete_time: None,
        next_attempt_at: None,
    };

    let run_key = close_workflow_with_callback(
        &runtime,
        namespace_id,
        WorkflowId("handler-wf-lower".to_string()),
        callback,
        WorkflowCommand::CompleteWorkflow {
            result: payloads("agent-result"),
        },
    )
    .await?;

    wait_for_run(&store, run_key, |state| {
        state
            .completion_callbacks
            .first()
            .map(|cb| cb.state.clone())
            == Some(CallbackState::Succeeded)
    })
    .await?;

    let calls = client.calls();
    assert_eq!(calls.len(), 1, "exactly one delivery attempt");
    assert!(
        !calls[0].token.is_empty(),
        "the lowercased token header must still be found and forwarded"
    );
    assert_eq!(calls[0].operation_token, "lowercase-operation-token");
    let decoded = NexusCompletionToken::decode(&calls[0].token)
        .expect("the forwarded token decodes (it was not dropped)");
    assert_eq!(decoded.operation_id, "op-lower");
    assert_eq!(decoded.scheduled_event_id, 11);
    Ok(())
}

#[tokio::test]
async fn completion_callback_failed_close_delivers_failed_state() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let namespace_id = NamespaceId::new();
    let client = Arc::new(RecordingCompletionClient::new(
        Vec::new(),
        CompletionDeliveryOutcome::Delivered,
    ));
    let runtime = runtime_with_completion_client(
        store.clone(),
        NexusEndpointRegistry::default(),
        client.clone(),
    );

    let token = NexusCompletionToken {
        namespace_id: None,
        workflow_id: None,
        originator_run_key: RunKey(uuid::Uuid::from_u128(43)),
        operation_id: "op-fail".to_string(),
        scheduled_event_id: 9,
        request_id: "op-fail".to_string(),
        endpoint: String::new(),
        service: String::new(),
        operation: String::new(),
    }
    .encode()
    .expect("encode token");

    let run_key = close_workflow_with_callback(
        &runtime,
        namespace_id,
        WorkflowId("handler-wf-fail".to_string()),
        system_completion_callback(&token),
        WorkflowCommand::FailWorkflow {
            failure: Payload::new(b"boom".to_vec()),
        },
    )
    .await?;

    wait_for_run(&store, run_key, |state| {
        state
            .completion_callbacks
            .first()
            .map(|cb| cb.state.clone())
            == Some(CallbackState::Succeeded)
    })
    .await?;
    let calls = client.calls();
    assert_eq!(calls.len(), 1);
    // A failed handler workflow delivers state=failed (GetNexusCompletion failed arm).
    assert_eq!(calls[0].state, "failed");
    Ok(())
}

#[tokio::test]
async fn completion_callback_retryable_backs_off_then_scanner_refires() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let namespace_id = NamespaceId::new();
    // First attempt is retryable, then delivered — exercising BackingOff → scanner re-fire
    // → Succeeded.
    let client = Arc::new(RecordingCompletionClient::new(
        vec![CompletionDeliveryOutcome::RetryableError {
            detail: "503".to_string(),
        }],
        CompletionDeliveryOutcome::Delivered,
    ));
    let runtime = runtime_with_completion_client(
        store.clone(),
        NexusEndpointRegistry::default(),
        client.clone(),
    );

    let token = NexusCompletionToken {
        namespace_id: None,
        workflow_id: None,
        originator_run_key: RunKey(uuid::Uuid::from_u128(44)),
        operation_id: "op-retry".to_string(),
        scheduled_event_id: 5,
        request_id: "op-retry".to_string(),
        endpoint: String::new(),
        service: String::new(),
        operation: String::new(),
    }
    .encode()
    .expect("encode token");

    let run_key = close_workflow_with_callback(
        &runtime,
        namespace_id,
        WorkflowId("handler-wf-retry".to_string()),
        system_completion_callback(&token),
        WorkflowCommand::CompleteWorkflow {
            result: payloads("ok"),
        },
    )
    .await?;

    // After the retryable first attempt the callback backs off with a future
    // next_attempt_at and an incremented attempt count.
    wait_for_run(&store, run_key, |state| {
        state
            .completion_callbacks
            .first()
            .map(|cb| cb.state.clone())
            == Some(CallbackState::BackingOff)
    })
    .await?;

    // The scanner (fast tick) re-fires the BackingOff callback once next_attempt_at passes;
    // the second attempt is Delivered, so it terminally succeeds.
    let resolved = wait_for_run(&store, run_key, |state| {
        state
            .completion_callbacks
            .first()
            .map(|cb| cb.state.clone())
            == Some(CallbackState::Succeeded)
    })
    .await?;
    assert_eq!(resolved.completion_callbacks[0].attempt, 2);
    assert!(
        client.calls().len() >= 2,
        "the scanner re-fired the backing-off callback"
    );
    Ok(())
}

#[tokio::test]
async fn completion_callback_scanner_dispatches_due_retries_concurrently() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let namespace_id = NamespaceId::new();
    let client = Arc::new(ConcurrentRetryCompletionClient::new());
    let runtime = runtime_with_completion_client(
        store.clone(),
        NexusEndpointRegistry::default(),
        client.clone(),
    );

    let callbacks = [45u128, 46]
        .into_iter()
        .map(|id| {
            NexusCompletionToken {
                namespace_id: None,
                workflow_id: None,
                originator_run_key: RunKey(uuid::Uuid::from_u128(id)),
                operation_id: format!("op-concurrent-{id}"),
                scheduled_event_id: 5,
                request_id: format!("op-concurrent-{id}"),
                endpoint: String::new(),
                service: String::new(),
                operation: String::new(),
            }
            .encode()
            .map(|token| system_completion_callback(&token))
        })
        .collect::<Result<Vec<_>>>()?;

    let run_key = close_workflow_with_callbacks(
        &runtime,
        namespace_id,
        WorkflowId("handler-wf-concurrent-retry".to_string()),
        callbacks,
        WorkflowCommand::CompleteWorkflow {
            result: payloads("ok"),
        },
    )
    .await?;

    wait_for_run(&store, run_key, |state| {
        state.completion_callbacks.len() == 2
            && state
                .completion_callbacks
                .iter()
                .all(|callback| callback.state == CallbackState::BackingOff)
    })
    .await?;

    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        client.retries_observed.wait(),
    )
    .await
    .map_err(|_| anyhow!("scanner did not dispatch both due callbacks concurrently"))?;
    client.release_retries.wait().await;

    let state = wait_for_run(&store, run_key, |state| {
        state
            .completion_callbacks
            .iter()
            .all(|callback| callback.state == CallbackState::Succeeded)
    })
    .await?;
    assert!(
        state
            .completion_callbacks
            .iter()
            .all(|callback| callback.attempt == 2)
    );
    Ok(())
}

/// The caller waits for one completion, and the first run's close is that one
/// (service/history/workflow/retry.go:191-197 @ v1.32.0).
#[tokio::test]
async fn a_cron_workflow_completes_its_callback_with_its_first_run_only() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let client = Arc::new(RecordingCompletionClient::new(
        Vec::new(),
        CompletionDeliveryOutcome::Delivered,
    ));
    let runtime = runtime_with_completion_client(store.clone(), Default::default(), client.clone());
    let namespace_id = NamespaceId::new();
    let workflow_id = WorkflowId("nightly-report".into());
    let mut start = start_request(namespace_id, workflow_id.clone(), "req-start");
    start.cron_schedule = Some("0 0 1 1 *".into());
    start.completion_callbacks = vec![system_completion_callback("caller")];
    let first = applied_state(&runtime.start_workflow(start).await?).run_key;
    let complete = WorkflowCommand::CompleteWorkflow {
        result: payloads("ok"),
    };
    finish_task(&runtime, namespace_id, vec![complete]).await?;
    let answered = |state: &tokeira_kernel::WorkflowState| {
        let mut callbacks = state.completion_callbacks.iter();
        !state.is_open() && callbacks.all(|callback| callback.state == CallbackState::Succeeded)
    };
    wait_for_run(&store, first, answered).await?;
    assert_eq!(client.calls().len(), 1);

    let next = store.find_latest_run(namespace_id, &workflow_id).await?;
    let next = next.unwrap();
    assert_ne!(next, first);
    let now = OffsetDateTime::now_utc();
    runtime
        .terminate_workflow(
            ExecutionRef {
                namespace_id,
                workflow_id,
                run_id: None,
            },
            TerminateRequest {
                first_execution_run_id: None,
                reason: "no more reports".into(),
                details: None,
                identity: "operator".into(),
                links: Vec::new(),
                request: RequestContext::unattributed(now),
                now,
            },
        )
        .await?;
    // A server that takes the shard sends again whatever a closed run still owes.
    drop(runtime);
    let restarted =
        runtime_with_completion_client(store.clone(), Default::default(), client.clone());
    restarted
        .recover_self_assigned_shard(ShardId(0), tokeira_types::ShardEpoch::ZERO)
        .await?;
    wait_for_run(&store, next, answered).await?;
    assert_eq!(client.calls().len(), 1);
    Ok(())
}

#[tokio::test]
async fn sweep_rebuilds_backing_off_completion_callbacks() -> Result<()> {
    // The shard-takeover rebuild query surfaces exactly the runs whose completion callbacks
    // are BackingOff (the volatile scanner index is reconstructed from this on takeover).
    let store = Arc::new(InMemoryStore::default());
    let namespace_id = NamespaceId::new();
    // Always-retryable client keeps the callback in BackingOff so we can query for it.
    let client = Arc::new(RecordingCompletionClient::new(
        Vec::new(),
        CompletionDeliveryOutcome::RetryableError {
            detail: "stuck".to_string(),
        },
    ));
    let runtime =
        runtime_with_completion_client(store.clone(), NexusEndpointRegistry::default(), client);

    let token = NexusCompletionToken {
        namespace_id: None,
        workflow_id: None,
        originator_run_key: RunKey(uuid::Uuid::from_u128(99)),
        operation_id: "op-sweep".to_string(),
        scheduled_event_id: 3,
        request_id: "op-sweep".to_string(),
        endpoint: String::new(),
        service: String::new(),
        operation: String::new(),
    }
    .encode()
    .expect("encode token");

    let run_key = close_workflow_with_callback(
        &runtime,
        namespace_id,
        WorkflowId("swept".to_string()),
        system_completion_callback(&token),
        WorkflowCommand::CompleteWorkflow {
            result: payloads("ok"),
        },
    )
    .await?;

    wait_for_run(&store, run_key, |state| {
        state
            .completion_callbacks
            .first()
            .map(|cb| cb.state.clone())
            == Some(CallbackState::BackingOff)
    })
    .await?;

    // The default single-shard store homes every run on shard 0; the run is a
    // recovery candidate there, and its entries name the backing-off callback.
    let page = store
        .list_recovery_candidates_for_shard(tokeira_types::ShardId(0), None, 100)
        .await?;
    let entries: Vec<_> = page
        .states
        .iter()
        .flat_map(|state| tokeira_storage::recovery_entries(state).completion_callbacks)
        .collect();
    assert!(
        entries
            .iter()
            .any(|entry| entry.run_key == run_key && entry.callback_index == 0),
        "backing-off callback must be swept, got {entries:?}"
    );
    Ok(())
}

#[tokio::test]
async fn completion_callback_non_retryable_delivery_fails_terminally() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let namespace_id = NamespaceId::new();
    let client = Arc::new(RecordingCompletionClient::new(
        vec![CompletionDeliveryOutcome::NonRetryableError {
            detail: "400 bad token".to_string(),
        }],
        CompletionDeliveryOutcome::Delivered,
    ));
    let runtime = runtime_with_completion_client(
        store.clone(),
        NexusEndpointRegistry::default(),
        client.clone(),
    );

    let token = NexusCompletionToken {
        namespace_id: None,
        workflow_id: None,
        originator_run_key: RunKey(uuid::Uuid::from_u128(77)),
        operation_id: "op-nonretry".to_string(),
        scheduled_event_id: 4,
        request_id: "op-nonretry".to_string(),
        endpoint: String::new(),
        service: String::new(),
        operation: String::new(),
    }
    .encode()
    .expect("encode token");

    let run_key = close_workflow_with_callback(
        &runtime,
        namespace_id,
        WorkflowId("handler-wf-nonretry".to_string()),
        system_completion_callback(&token),
        WorkflowCommand::CompleteWorkflow {
            result: payloads("ok"),
        },
    )
    .await?;

    // A non-retryable delivery error terminally fails the callback (no backoff, no retry).
    wait_for_run(&store, run_key, |state| {
        state
            .completion_callbacks
            .first()
            .map(|cb| cb.state.clone())
            == Some(CallbackState::Failed)
    })
    .await?;
    assert_eq!(
        client.calls().len(),
        1,
        "no retry after a non-retryable error"
    );
    Ok(())
}

#[tokio::test]
async fn completion_callback_exhausts_max_attempts_to_failed() -> Result<()> {
    // retry_max_attempts = 1 means a single delivery attempt: the first retryable failure
    // exhausts the budget and the callback fails terminally rather than backing off.
    let store = Arc::new(InMemoryStore::default());
    let namespace_id = NamespaceId::new();
    let client = Arc::new(RecordingCompletionClient::new(
        Vec::new(),
        CompletionDeliveryOutcome::RetryableError {
            detail: "503".to_string(),
        },
    ));
    let runtime = TokeiraRuntime::new_with_nexus(
        store.clone(),
        2,
        LaneConfig::default(),
        TimerScannerConfig::default(),
        WorkflowTimeoutScannerConfig::default(),
        ActivityTimeoutScannerConfig::default(),
        NexusTimeoutScannerConfig::default(),
        NexusEndpointRegistry::default(),
        Arc::new(MockNexusClient::new(
            NexusStartResult::AsyncAccepted {
                operation_token: "tok".to_string(),
                links: Vec::new(),
            },
            true,
        )),
        NexusCompletionDeps {
            client: client.clone(),
            config: NexusCompletionRuntimeConfig {
                retry_max_attempts: 1,
                ..NexusCompletionRuntimeConfig::default()
            },
            scanner: CompletionCallbackScannerConfig {
                scan_interval: tokio::time::Duration::from_millis(10),
                max_per_scan: 100,
            },
        },
    );

    let token = NexusCompletionToken {
        namespace_id: None,
        workflow_id: None,
        originator_run_key: RunKey(uuid::Uuid::from_u128(88)),
        operation_id: "op-exhaust".to_string(),
        scheduled_event_id: 6,
        request_id: "op-exhaust".to_string(),
        endpoint: String::new(),
        service: String::new(),
        operation: String::new(),
    }
    .encode()
    .expect("encode token");

    let run_key = close_workflow_with_callback(
        &runtime,
        namespace_id,
        WorkflowId("handler-wf-exhaust".to_string()),
        system_completion_callback(&token),
        WorkflowCommand::CompleteWorkflow {
            result: payloads("ok"),
        },
    )
    .await?;

    let failed = wait_for_run(&store, run_key, |state| {
        state
            .completion_callbacks
            .first()
            .map(|cb| cb.state.clone())
            == Some(CallbackState::Failed)
    })
    .await?;
    assert_eq!(failed.completion_callbacks[0].state, CallbackState::Failed);
    Ok(())
}
