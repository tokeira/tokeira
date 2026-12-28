//! Standalone wire contracts under a fixed CHASM clock, including delayed pickup and retry.

mod cancellation;
mod current_run;
mod long_polls;
mod operators;
mod shared_forms;
mod shared_poll;
mod staged;
mod surface;
mod timeouts;
mod worker_reply;

use super::*;
use crate::{
    chasm_activity::{ActivityBridge, ActivityDispatchQueue, StartActivity},
    chasm_executors::ActivityDispatchExecutor,
};
use proptest::prelude::*;
use std::{
    fmt::Write as _,
    sync::atomic::{AtomicI64, Ordering},
};
use tokeira_chasm::{BusinessIdPolicy, DeploymentVersionTarget, ExecutionKey, Library, Registry};
use tokeira_chasm_activity::{ActivityConfig, ActivityExecution, ActivityLibrary, ActivityState};
use tokeira_projection::{InMemoryVisibilityStore, VisibilityQueryService, VisibilitySink};
use tokeira_proto::{
    common::Payload,
    enums::{RetryState, TaskQueueKind},
    public::temporal::api::sdk::v1::UserMetadata,
    taskqueue::TaskQueue,
};
use tokeira_runtime::chasm::{
    ChasmEngine, ChasmTimerSweeper, CollectingVisibilitySink, DispatchMultiplexer, Engine,
    OutboxRebuildScanner, ProjectionVisibilitySink, TypedEngine,
};
use tokeira_storage::{ChasmNodeRepository, InMemoryChasmNodeStore, WorkerTaskProvenanceStore};
use workflowservice::start_batch_operation_request::Operation as BatchOperation;

const SEC: i64 = 1_000_000_000;
const QUEUE: &str = "standalone-golden";

#[async_trait::async_trait]
impl tokeira_runtime::nexus::NexusNamespaceResolver for InMemoryNamespaceCache {
    async fn name_for_id(&self, id: NamespaceId) -> anyhow::Result<Option<String>> {
        Ok(self.get_by_id(&id.0.to_string()).await?.map(|ns| ns.name))
    }
}

pub(super) fn visibility_service(
    visibility: Arc<dyn crate::workflow_service::VisibilityApi>,
) -> WorkflowServiceGrpc {
    Harness::with_visibility(ActivityConfig::default(), visibility).grpc
}

struct Harness {
    grpc: WorkflowServiceGrpc,
    bridge: Arc<ActivityBridge>,
    engine: Arc<ChasmEngine>,
    clock: Arc<AtomicI64>,
    store: Arc<dyn ChasmNodeRepository>,
    mux: Arc<DispatchMultiplexer>,
    namespace: String,
    metric_namespaces: Arc<InMemoryNamespaceCache>,
}

impl Harness {
    fn new() -> Self {
        Self::with_config(ActivityConfig::default())
    }

    fn with_config(config: ActivityConfig) -> Self {
        Self::with_visibility(config, Arc::new(EmptyVisibilityApi))
    }

    fn with_visibility(
        config: ActivityConfig,
        visibility: Arc<dyn crate::workflow_service::VisibilityApi>,
    ) -> Self {
        Self::with_runtime_store(
            config,
            visibility,
            Arc::new(PollNoneRuntime),
            Arc::new(InMemoryChasmNodeStore::new()),
        )
    }

    fn with_runtime_store(
        config: ActivityConfig,
        visibility: Arc<dyn crate::workflow_service::VisibilityApi>,
        runtime: Arc<dyn WorkflowRuntimeApi>,
        store: Arc<dyn ChasmNodeRepository>,
    ) -> Self {
        Self::with_runtime_store_sink(
            config,
            visibility,
            runtime,
            store,
            Arc::new(CollectingVisibilitySink::default()),
        )
    }

    fn with_runtime_store_sink(
        config: ActivityConfig,
        visibility: Arc<dyn crate::workflow_service::VisibilityApi>,
        runtime: Arc<dyn WorkflowRuntimeApi>,
        store: Arc<dyn ChasmNodeRepository>,
        sink: Arc<dyn tokeira_runtime::chasm::VisibilitySink>,
    ) -> Self {
        Self::routed(
            config,
            visibility,
            runtime,
            store,
            sink,
            Arc::new(LocalOnlyRouter),
        )
    }

    fn routed(
        config: ActivityConfig,
        visibility: Arc<dyn crate::workflow_service::VisibilityApi>,
        runtime: Arc<dyn WorkflowRuntimeApi>,
        store: Arc<dyn ChasmNodeRepository>,
        sink: Arc<dyn tokeira_runtime::chasm::VisibilitySink>,
        router: Arc<dyn crate::routing::EdgeRouter>,
    ) -> Self {
        let cache = Arc::new(StaticNamespaceCache);
        let service = WorkflowService::new_with_buffered_queries_and_history_wait_registry(
            runtime,
            Arc::new(NoopResolver),
            visibility,
            Arc::new(tokeira_storage::InMemoryStore::default()),
            Arc::new(InMemoryOperatorApi::new("tokeira-local", "0.1.0+test0001")),
            cache.clone(),
            Arc::new(EdgeInterceptors::permissive(cache)),
            PollerRegistry::default(),
            crate::PendingQueryStore::default(),
            tokeira_runtime::BufferedQueryRegistry::default(),
            tokeira_runtime::InMemoryBroker::default(),
            // No jitter, so a test that waits a poll out knows when it ends.
            LongPollGate::new(None).with_pinned_poll_jitter(0.0),
            router,
            HistoryWaitRegistry::default(),
        );
        let mut registry = Registry::builder();
        ActivityLibrary::register(&mut registry).unwrap();
        registry
            .register_side_effect_task("activity", staged::StagedActivityHandler)
            .unwrap();
        let queue = Arc::new(ActivityDispatchQueue::new());
        let mux = Arc::new(DispatchMultiplexer::default());
        let clock = Arc::new(AtomicI64::new(1_000 * SEC));
        let read_clock = clock.clone();
        let engine = Arc::new(
            ChasmEngine::new(store.clone(), Arc::new(registry.build()), mux.clone(), sink)
                .with_clock(Arc::new(move || read_clock.load(Ordering::SeqCst))),
        );
        let executor = Arc::new(ActivityDispatchExecutor::new(
            Arc::downgrade(&engine),
            queue,
        ));
        mux.register(executor.clone()).unwrap();
        let metric_namespaces = Arc::new(InMemoryNamespaceCache::new());
        let bridge = Arc::new(
            ActivityBridge::new(engine.clone(), config, 1000)
                .with_dispatch_executor(executor)
                .with_namespace_resolver(metric_namespaces.clone()),
        );
        Self {
            grpc: WorkflowServiceGrpc::new(service).with_chasm_activity(bridge.clone()),
            bridge,
            engine,
            clock,
            store,
            mux,
            namespace: tokeira_types::DEFAULT_NAMESPACE_ID.0.to_string(),
            metric_namespaces,
        }
    }

    fn advance(&self, nanos: i64) {
        self.clock.fetch_add(nanos, Ordering::SeqCst);
    }

    fn start_request(&self, id: &str, run: &str) -> StartActivity {
        StartActivity {
            links: Vec::new(),
            attach_links: false,
            attach_callbacks: false,
            start_delay_nanos: None,
            callbacks: Vec::new(),
            version_target: None,
            namespace_id: self.namespace.clone(),
            activity_id: id.into(),
            run_id: run.into(),
            activity_type: "GoldenActivity".into(),
            task_queue: QUEUE.into(),
            input: payloads(b"input").encode_to_vec(),
            schedule_to_start_nanos: 5 * SEC,
            schedule_to_close_nanos: 60 * SEC,
            start_to_close_nanos: 10 * SEC,
            heartbeat_nanos: 4 * SEC,
            run_timeout_nanos: 0,
            request_id: Some(format!("start-{id}")),
            policy: BusinessIdPolicy::default(),
            header: Vec::new(),
            retry_policy: defaulted_retry_policy(None).encode_to_vec(),
            retry_initial_interval_nanos: SEC,
            retry_backoff_coefficient: 2.0,
            retry_maximum_interval_nanos: 100 * SEC,
            maximum_attempts: 2,
            priority: Vec::new(),
            search_attributes: Vec::new(),
            user_metadata: Vec::new(),
        }
    }

    async fn start(&self, id: &str, run: &str, trace: &mut Trace) {
        let result = self
            .bridge
            .start(self.start_request(id, run))
            .await
            .unwrap();
        trace.record(
            &format!("start/{id}"),
            &activity_start_response("default".to_owned(), result),
        );
        self.describe(id, run, trace, "scheduled").await;
    }

    async fn describe(&self, id: &str, run: &str, trace: &mut Trace, label: &str) {
        let response = self
            .grpc
            .describe_activity_execution(Request::new(
                workflowservice::DescribeActivityExecutionRequest {
                    namespace: "default".into(),
                    activity_id: id.into(),
                    run_id: run.into(),
                    include_input: true,
                    include_outcome: true,
                    ..Default::default()
                },
            ))
            .await
            .unwrap()
            .into_inner();
        trace.record(&format!("describe/{id}/{label}"), &response);
    }

    async fn poll(&self, trace: &mut Trace, label: &str) -> Vec<u8> {
        let response = self
            .grpc
            .poll_activity_task_queue(with_grpc_timeout(
                workflowservice::PollActivityTaskQueueRequest {
                    namespace: "default".into(),
                    task_queue: Some(tokeira_proto::taskqueue::TaskQueue {
                        name: QUEUE.into(),
                        ..Default::default()
                    }),
                    identity: "golden-worker".into(),
                    ..Default::default()
                },
                "70S",
            ))
            .await
            .unwrap()
            .into_inner();
        assert!(!response.task_token.is_empty());
        trace.record(label, &response);
        response.task_token
    }
}

proptest! {
    // Feature: v132-standalone-activities, Property 9: batch refusal
    // The operation gate precedes batch validation even when standalone starts are enabled
    // (service/frontend/workflow_handler.go:5745-5762 @ v1.32.0).
    #[test]
    fn standalone_batch_refusal(
        query in prop_oneof![Just(String::new()), any::<String>()],
        job_id in prop_oneof![Just(String::new()), any::<String>()],
        reason in prop_oneof![Just(String::new()), any::<String>()],
    ) {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            for enable_standalone in [true, false] {
                let h = Harness::with_config(ActivityConfig { enable_standalone, ..Default::default() });
                for (operation, name) in [
                    (BatchOperation::CancelActivitiesOperation(Default::default()), "CancelActivitiesOperation"),
                    (BatchOperation::TerminateActivitiesOperation(Default::default()), "TerminateActivitiesOperation"),
                    (BatchOperation::DeleteActivitiesOperation(Default::default()), "DeleteActivitiesOperation"),
                ] {
                    let error = h.grpc.start_batch_operation(Request::new(workflowservice::StartBatchOperationRequest {
                        namespace: "default".into(),
                        operation: Some(operation),
                        visibility_query: query.clone(),
                        job_id: job_id.clone(),
                        reason: reason.clone(),
                        ..Default::default()
                    })).await.unwrap_err();
                    prop_assert_eq!(error.code(), tonic::Code::InvalidArgument);
                    prop_assert_eq!(error.message(), format!(
                        "The operation type *workflowservice.StartBatchOperationRequest_{name} is not supported for this namespace"
                    ));
                }
            }
            Ok(())
        })?;
    }
}

fn payloads(bytes: &[u8]) -> tokeira_proto::common::Payloads {
    tokeira_proto::common::Payloads {
        payloads: vec![tokeira_proto::common::Payload {
            data: bytes.into(),
            ..Default::default()
        }],
    }
}

#[derive(Default)]
struct Trace(String);
impl Trace {
    fn record<M: prost::Message>(&mut self, label: &str, response: &M) {
        self.record_bytes(label, &response.encode_to_vec());
    }

    fn record_normalized<M: prost::Message>(&mut self, label: &str, response: &M, run: &str) {
        const PLACEHOLDER: &[u8] = b"00000000-0000-4000-8000-00000000ffff";
        assert_eq!(run.len(), PLACEHOLDER.len());
        uuid::Uuid::parse_str(run).unwrap();
        let mut bytes = response.encode_to_vec();
        // Equal-length substitution preserves every protobuf and embedded-token
        // length prefix. Only this response's actual minted UUID is eligible.
        let mut offset = 0;
        let mut replacements = 0;
        while offset + run.len() <= bytes.len() {
            if &bytes[offset..offset + run.len()] == run.as_bytes() {
                bytes[offset..offset + run.len()].copy_from_slice(PLACEHOLDER);
                replacements += 1;
                offset += run.len();
            } else {
                offset += 1;
            }
        }
        assert!(replacements > 0, "missing generated run id in {label}");
        self.record_bytes(label, &bytes);
    }

    fn record_bytes(&mut self, label: &str, bytes: &[u8]) {
        // Atomic start corrects the public transition count from two to one.
        // Normalize that field and the opaque token's VT, retaining its execution
        // identity. Separate tests assert count 1 and live long-poll wake behavior.
        let normalized;
        let bytes = if label.starts_with("describe/") {
            let mut description =
                workflowservice::DescribeActivityExecutionResponse::decode(bytes).unwrap();
            description.info.as_mut().unwrap().state_transition_count = 0;
            let reference =
                tokeira_chasm::ComponentRef::decode(&description.long_poll_token).unwrap();
            description.long_poll_token = serde_json::to_vec(&reference.execution_key).unwrap();
            normalized = description.encode_to_vec();
            normalized.as_slice()
        } else {
            bytes
        };
        write!(self.0, "{label}: ").unwrap();
        for byte in bytes {
            write!(self.0, "{byte:02x}").unwrap();
        }
        self.0.push('\n');
    }
    fn error(&mut self, label: &str, error: Status) {
        writeln!(self.0, "{label}: {:?} {}", error.code(), error.message()).unwrap();
    }
}

// Fixed bridge ids keep the lifecycle exact; only fresh wire starts normalize the
// server-minted run UUID, including its occurrence inside the describe token.
#[tokio::test]
async fn standalone_activity_v1_32_0_golden() {
    let h = Harness::new();
    let mut trace = Trace::default();
    let completed = "00000000-0000-4000-8000-000000000001";
    h.start("complete", completed, &mut trace).await;
    for callbacks in [
        Vec::new(),
        vec![
            tokeira_proto::common::Callback {
                variant: Some(tokeira_proto::common::callback::Variant::Nexus(
                    tokeira_proto::common::callback::Nexus {
                        url: "not a URL".into(),
                        header: Default::default(),
                    },
                )),
                ..Default::default()
            },
            tokeira_proto::common::Callback {
                variant: Some(tokeira_proto::common::callback::Variant::Internal(
                    tokeira_proto::common::callback::Internal { data: vec![1, 2] },
                )),
                ..Default::default()
            },
        ],
    ] {
        let label = if callbacks.is_empty() {
            "wire-start/plain"
        } else {
            "wire-start/rejected-callbacks"
        };
        let refused = !callbacks.is_empty();
        let response = h
            .grpc
            .start_activity_execution(Request::new(
                workflowservice::StartActivityExecutionRequest {
                    namespace: "default".into(),
                    activity_id: "complete".into(),
                    request_id: "start-complete".into(),
                    activity_type: Some(tokeira_proto::common::ActivityType {
                        name: "GoldenActivity".into(),
                    }),
                    task_queue: Some(tokeira_proto::taskqueue::TaskQueue {
                        name: QUEUE.into(),
                        ..Default::default()
                    }),
                    start_to_close_timeout: Some(prost_types::Duration {
                        seconds: 10,
                        nanos: 0,
                    }),
                    completion_callbacks: callbacks,
                    ..Default::default()
                },
            ))
            .await;
        if refused {
            trace.error(label, response.unwrap_err());
            continue;
        }
        let response = response.unwrap().into_inner();
        trace.record(label, &response);
        h.describe("complete", completed, &mut trace, label).await;
    }
    let token = h.poll(&mut trace, "poll/attempt-1").await;
    h.describe("complete", completed, &mut trace, "started")
        .await;
    h.advance(SEC);
    trace.record(
        "heartbeat",
        &h.grpc
            .record_activity_task_heartbeat(Request::new(
                workflowservice::RecordActivityTaskHeartbeatRequest {
                    namespace: "default".into(),
                    task_token: token.clone(),
                    details: Some(payloads(b"heartbeat")),
                    identity: "golden-worker".into(),
                    ..Default::default()
                },
            ))
            .await
            .unwrap()
            .into_inner(),
    );
    h.describe("complete", completed, &mut trace, "heartbeat")
        .await;
    trace.record(
        "fail/retry",
        &h.grpc
            .respond_activity_task_failed(Request::new(
                workflowservice::RespondActivityTaskFailedRequest {
                    namespace: "default".into(),
                    task_token: token,
                    identity: "golden-worker".into(),
                    failure: Some(tokeira_proto::failure::Failure {
                        message: "retry me".into(),
                        failure_info: Some(
                            tokeira_proto::failure::failure::FailureInfo::ApplicationFailureInfo(
                                tokeira_proto::failure::ApplicationFailureInfo::default(),
                            ),
                        ),
                        ..Default::default()
                    }),
                    last_heartbeat_details: Some(payloads(b"heartbeat")),
                    ..Default::default()
                },
            ))
            .await
            .unwrap()
            .into_inner(),
    );
    h.describe("complete", completed, &mut trace, "backoff")
        .await;
    assert!(
        h.bridge
            .poll_activity_task(&h.namespace, QUEUE, "golden-worker", None)
            .await
            .unwrap()
            .is_none()
    );
    trace.record(
        "poll/before-retry",
        &workflowservice::PollActivityTaskQueueResponse::default(),
    );
    h.advance(SEC);
    let token = h.poll(&mut trace, "poll/attempt-2").await;
    h.describe("complete", completed, &mut trace, "retry-started")
        .await;
    trace.record(
        "complete",
        &h.grpc
            .respond_activity_task_completed(Request::new(
                workflowservice::RespondActivityTaskCompletedRequest {
                    namespace: "default".into(),
                    task_token: token,
                    identity: "golden-worker".into(),
                    result: Some(payloads(b"result")),
                    ..Default::default()
                },
            ))
            .await
            .unwrap()
            .into_inner(),
    );
    h.describe("complete", completed, &mut trace, "completed")
        .await;

    let canceled = "00000000-0000-4000-8000-000000000002";
    h.start("cancel", canceled, &mut trace).await;
    let token = h.poll(&mut trace, "poll/cancel").await;
    trace.record(
        "cancel/request",
        &h.grpc
            .request_cancel_activity_execution(Request::new(
                workflowservice::RequestCancelActivityExecutionRequest {
                    namespace: "default".into(),
                    activity_id: "cancel".into(),
                    run_id: canceled.into(),
                    request_id: "cancel-1".into(),
                    identity: "client".into(),
                    reason: "stop".into(),
                    ..Default::default()
                },
            ))
            .await
            .unwrap()
            .into_inner(),
    );
    h.describe("cancel", canceled, &mut trace, "requested")
        .await;
    trace.record(
        "cancel/heartbeat",
        &h.grpc
            .record_activity_task_heartbeat(Request::new(
                workflowservice::RecordActivityTaskHeartbeatRequest {
                    namespace: "default".into(),
                    task_token: token.clone(),
                    ..Default::default()
                },
            ))
            .await
            .unwrap()
            .into_inner(),
    );
    trace.record(
        "cancel/ack",
        &h.grpc
            .respond_activity_task_canceled(Request::new(
                workflowservice::RespondActivityTaskCanceledRequest {
                    namespace: "default".into(),
                    task_token: token,
                    details: Some(payloads(b"canceled")),
                    ..Default::default()
                },
            ))
            .await
            .unwrap()
            .into_inner(),
    );
    h.describe("cancel", canceled, &mut trace, "canceled").await;

    let terminated = "00000000-0000-4000-8000-000000000003";
    h.start("terminate", terminated, &mut trace).await;
    trace.record(
        "terminate",
        &h.grpc
            .terminate_activity_execution(Request::new(
                workflowservice::TerminateActivityExecutionRequest {
                    namespace: "default".into(),
                    activity_id: "terminate".into(),
                    run_id: terminated.into(),
                    request_id: "terminate-1".into(),
                    reason: "terminated".into(),
                    identity: "client".into(),
                    ..Default::default()
                },
            ))
            .await
            .unwrap()
            .into_inner(),
    );
    h.describe("terminate", terminated, &mut trace, "terminated")
        .await;

    let timed_out = "00000000-0000-4000-8000-000000000004";
    h.start("timeout", timed_out, &mut trace).await;
    h.advance(6 * SEC);
    let sweeper = ChasmTimerSweeper::new(h.engine.clone()).with_evaluator(
        tokeira_chasm::archetype_id_for_fqn(<ActivityExecution as tokeira_chasm::Component>::FQN),
        h.bridge.clone(),
    );
    assert!(sweeper.sweep_once().await > 0);
    h.describe("timeout", timed_out, &mut trace, "timed-out")
        .await;
    for (id, run) in [
        ("complete", completed),
        ("cancel", canceled),
        ("terminate", terminated),
        ("timeout", timed_out),
    ] {
        trace.record(
            &format!("outcome/{id}"),
            &h.grpc
                .poll_activity_execution(Request::new(
                    workflowservice::PollActivityExecutionRequest {
                        namespace: "default".into(),
                        activity_id: id.into(),
                        run_id: run.into(),
                        ..Default::default()
                    },
                ))
                .await
                .unwrap()
                .into_inner(),
        );
    }
    trace.record(
        "delete",
        &h.grpc
            .delete_activity_execution(Request::new(
                workflowservice::DeleteActivityExecutionRequest {
                    namespace: "default".into(),
                    activity_id: "complete".into(),
                    run_id: completed.into(),
                    ..Default::default()
                },
            ))
            .await
            .unwrap()
            .into_inner(),
    );
    trace.error(
        "describe/deleted",
        h.grpc
            .describe_activity_execution(Request::new(
                workflowservice::DescribeActivityExecutionRequest {
                    namespace: "default".into(),
                    activity_id: "complete".into(),
                    run_id: completed.into(),
                    ..Default::default()
                },
            ))
            .await
            .unwrap_err(),
    );

    for (label, callbacks) in [
        ("fresh/plain", Vec::new()),
        (
            "fresh/rejected-callbacks",
            vec![tokeira_proto::common::Callback {
                variant: Some(tokeira_proto::common::callback::Variant::Internal(
                    tokeira_proto::common::callback::Internal { data: vec![1, 2] },
                )),
                ..Default::default()
            }],
        ),
    ] {
        let fresh = Harness::new();
        let refused = !callbacks.is_empty();
        let response = fresh
            .grpc
            .start_activity_execution(Request::new(
                workflowservice::StartActivityExecutionRequest {
                    namespace: "default".into(),
                    activity_id: "fresh".into(),
                    request_id: "fresh-request".into(),
                    activity_type: Some(tokeira_proto::common::ActivityType {
                        name: "GoldenActivity".into(),
                    }),
                    task_queue: Some(tokeira_proto::taskqueue::TaskQueue {
                        name: QUEUE.into(),
                        ..Default::default()
                    }),
                    start_to_close_timeout: Some(prost_types::Duration {
                        seconds: 10,
                        nanos: 0,
                    }),
                    completion_callbacks: callbacks,
                    ..Default::default()
                },
            ))
            .await;
        if refused {
            trace.error(label, response.unwrap_err());
            continue;
        }
        let response = response.unwrap().into_inner();
        assert!(response.started);
        trace.record_normalized(label, &response, &response.run_id);
        let description = fresh
            .grpc
            .describe_activity_execution(Request::new(
                workflowservice::DescribeActivityExecutionRequest {
                    namespace: "default".into(),
                    activity_id: "fresh".into(),
                    run_id: response.run_id.clone(),
                    include_input: true,
                    include_outcome: true,
                    ..Default::default()
                },
            ))
            .await
            .unwrap()
            .into_inner();
        trace.record_normalized(&format!("describe/{label}"), &description, &response.run_id);
    }

    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/standalone_activity_v1_32_0.golden"
    );
    if std::env::var_os("UPDATE_CHASM_GOLDEN").is_some() {
        std::fs::write(path, &trace.0).unwrap();
    } else {
        assert_eq!(
            trace.0,
            include_str!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/fixtures/standalone_activity_v1_32_0.golden"
            ))
        );
    }
}

fn wire_start(
    callbacks: Vec<tokeira_proto::common::Callback>,
    input: Vec<u8>,
) -> workflowservice::StartActivityExecutionRequest {
    workflowservice::StartActivityExecutionRequest {
        namespace: "default".into(),
        activity_id: "generated".into(),
        request_id: "generated-request".into(),
        activity_type: Some(tokeira_proto::common::ActivityType {
            name: "Generated".into(),
        }),
        task_queue: Some(tokeira_proto::taskqueue::TaskQueue {
            name: QUEUE.into(),
            ..Default::default()
        }),
        start_to_close_timeout: Some(prost_types::Duration {
            seconds: 10,
            nanos: 0,
        }),
        completion_callbacks: callbacks,
        input: Some(payloads(&input)),
        ..Default::default()
    }
}

async fn wire_description(
    harness: &Harness,
    run: &str,
) -> workflowservice::DescribeActivityExecutionResponse {
    harness
        .grpc
        .describe_activity_execution(Request::new(
            workflowservice::DescribeActivityExecutionRequest {
                namespace: "default".into(),
                activity_id: "generated".into(),
                run_id: run.into(),
                include_input: true,
                include_outcome: true,
                ..Default::default()
            },
        ))
        .await
        .unwrap()
        .into_inner()
}

fn generated_callbacks(
    specs: &[(String, String)],
    internal: bool,
) -> Vec<tokeira_proto::common::Callback> {
    let mut callbacks: Vec<_> = specs
        .iter()
        .map(|(path, value)| tokeira_proto::common::Callback {
            variant: Some(tokeira_proto::common::callback::Variant::Nexus(
                tokeira_proto::common::callback::Nexus {
                    url: tokeira_runtime::SYSTEM_CALLBACK_URL.to_owned(),
                    header: [("MiXeD-Case".into(), value.clone())].into_iter().collect(),
                },
            )),
            links: vec![tokeira_proto::common::Link {
                variant: Some(tokeira_proto::common::link::Variant::BatchJob(
                    tokeira_proto::common::link::BatchJob {
                        job_id: path.clone(),
                    },
                )),
            }],
        })
        .collect();
    if internal {
        callbacks.push(tokeira_proto::common::Callback {
            variant: Some(tokeira_proto::common::callback::Variant::Internal(
                tokeira_proto::common::callback::Internal { data: vec![1, 2] },
            )),
            ..Default::default()
        });
    }
    callbacks
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    // Nonempty callback lists are refused before any activity is created.
    #[test]
    fn disabled_callbacks_refuse_starts(specs in prop::collection::vec(("[a-z]{1,12}", "[A-Za-z0-9]{0,15}"), 0..6), internal in any::<bool>()) {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            let callbacks = generated_callbacks(&specs, internal);
            let h = Harness::new();
            let result = h.grpc.start_activity_execution(Request::new(wire_start(callbacks, vec![]))).await;
            if specs.is_empty() && !internal {
                prop_assert!(result.unwrap().into_inner().started);
            } else {
                let error = result.unwrap_err();
                prop_assert_eq!(error.code(), tonic::Code::InvalidArgument);
                prop_assert_eq!(error.message(), "completion callbacks are not enabled for this namespace");
                prop_assert!(h.bridge.current_run(&h.namespace, "generated").await.unwrap().is_none());
            }
            Ok(())
        })?;
    }

    // Feature: chasm-extension-archetypes, Property 9: callback attachment model
    // Admission, atomic cap rejection and attach-order projection match the model.
    #[test]
    fn callback_attachment_matches_wire_model(specs in prop::collection::vec(("[a-z]{1,12}", "[A-Za-z0-9]{0,15}"), 0..6), internal in any::<bool>()) {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            let h = Harness::with_config(ActivityConfig { enable_standalone: true, enable_callbacks: true, max_callbacks_per_execution: 2, ..Default::default() });
            let callbacks = generated_callbacks(&specs, internal);
            let result = h.grpc.start_activity_execution(Request::new(wire_start(callbacks.clone(), vec![1]))).await;
            if internal || specs.len() > 2 {
                let error = result.unwrap_err();
                if internal { prop_assert_eq!(error.code(), tonic::Code::InvalidArgument); prop_assert_eq!(error.message(), "unsupported callback variant: *common.Callback_Internal_"); }
                else { prop_assert_eq!(error.code(), tonic::Code::FailedPrecondition); prop_assert_eq!(error.message(), "cannot attach more than 2 callbacks to an activity (0 callbacks already attached)"); }
                prop_assert!(h.bridge.current_run(&h.namespace, "generated").await.unwrap().is_none());
            } else {
                let started = result.unwrap().into_inner();
                let data = h.engine.read_component(&ExecutionKey::new(&h.namespace, "generated", &started.run_id)).await.unwrap().data.unwrap();
                let state = ActivityState::decode(data.as_slice()).unwrap();
                prop_assert!(state.version_target.is_none(), "public starts never target a release");
                prop_assert_eq!(state.callbacks.len(), specs.len());
                let description = wire_description(&h, &started.run_id).await;
                prop_assert_eq!(description.callbacks.len(), specs.len());
                for (index, callback) in state.callbacks.iter().enumerate() {
                    prop_assert_eq!(&callback.id, &format!("generated-request-{index}"));
                    prop_assert_eq!(callback.state(), tokeira_proto::enums::CallbackState::Standby);
                    let info = description.callbacks[index].info.as_ref().unwrap();
                    prop_assert_eq!(info.callback.as_ref(), Some(&callbacks[index]));
                    prop_assert_eq!(info.attempt, 0); prop_assert!(info.last_attempt_complete_time.is_none() && info.next_attempt_schedule_time.is_none() && info.last_attempt_failure.is_none());
                    prop_assert!(matches!(description.callbacks[index].trigger.as_ref().unwrap().variant, Some(activity_v1::callback_info::trigger::Variant::ActivityClosed(_))));
                }
            }
            Ok(())
        })?;
    }
}

#[tokio::test]
async fn atomic_wire_start_reports_one_transition_and_advances_on_updates() {
    // The handler schedules inside StartExecution
    // (`chasm/lib/activity/handler.go @ v1.32.0`).
    for callbacks in [false, true] {
        let h = Harness::with_config(ActivityConfig {
            enable_standalone: true,
            enable_callbacks: callbacks,
            ..Default::default()
        });
        let request = wire_start(
            if callbacks {
                generated_callbacks(&[("path".into(), "value".into())], false)
            } else {
                vec![]
            },
            vec![],
        );
        let started = h
            .grpc
            .start_activity_execution(Request::new(request.clone()))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            wire_description(&h, &started.run_id)
                .await
                .info
                .unwrap()
                .state_transition_count,
            1
        );
        let repeated = h
            .grpc
            .start_activity_execution(Request::new(request))
            .await
            .unwrap()
            .into_inner();
        assert!(!repeated.started);
        assert_eq!(repeated.run_id, started.run_id);
        assert_eq!(
            wire_description(&h, &started.run_id)
                .await
                .info
                .unwrap()
                .state_transition_count,
            1
        );
        let token = h.poll(&mut Trace::default(), "poll/count").await;
        assert_eq!(
            wire_description(&h, &started.run_id)
                .await
                .info
                .unwrap()
                .state_transition_count,
            2
        );
        token_action(&h.grpc, token, 0).await.unwrap();
        assert_eq!(
            wire_description(&h, &started.run_id)
                .await
                .info
                .unwrap()
                .state_transition_count,
            3
        );
    }
}

#[tokio::test]
async fn unscoped_poll_fields_do_not_admit_targeted_work_and_internal_callbacks_are_hidden() {
    let h = Harness::with_config(ActivityConfig {
        enable_standalone: true,
        enable_callbacks: true,
        ..Default::default()
    });
    let mut start = h.start_request("generated", "00000000-0000-4000-8000-000000000014");
    start.version_target = Some(DeploymentVersionTarget {
        deployment_name: "d".into(),
        build_id: "b".into(),
    });
    start.callbacks = vec![tokeira_chasm_activity::CallbackSpec {
        target: tokeira_chasm_activity::CallbackTarget::Internal {
            component_ref: vec![1],
            task_type_id: 99,
            task_id: vec![2],
        },
        links: vec![],
    }];
    let run = h
        .bridge
        .start(start)
        .await
        .unwrap()
        .reference
        .execution_key
        .run_id;
    assert!(wire_description(&h, &run).await.callbacks.is_empty());
    let poll = h
        .grpc
        .poll_activity_task_queue(with_grpc_timeout(
            workflowservice::PollActivityTaskQueueRequest {
                namespace: "default".into(),
                task_queue: Some(tokeira_proto::taskqueue::TaskQueue {
                    name: QUEUE.into(),
                    ..Default::default()
                }),
                deployment_options: Some(WorkerDeploymentOptions {
                    worker_versioning_mode: WorkerVersioningMode::Versioned as i32,
                    deployment_name: "d".into(),
                    build_id: "b".into(),
                    ..Default::default()
                }),
                worker_instance_key: "instance".into(),
                ..Default::default()
            },
            "70S",
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(poll.task_token.is_empty());
    assert_eq!(
        wire_description(&h, &run)
            .await
            .info
            .unwrap()
            .state_transition_count,
        1
    );
}

fn scoped_grpc(
    harness: &Harness,
    version: &DeploymentVersionTarget,
    provenance: Arc<tokeira_storage::InMemoryStore>,
) -> WorkflowServiceGrpc {
    scoped_grpc_with_runtime(harness, version, provenance, Arc::new(PollNoneRuntime))
}

fn scoped_grpc_with_runtime(
    harness: &Harness,
    version: &DeploymentVersionTarget,
    provenance: Arc<tokeira_storage::InMemoryStore>,
    runtime: Arc<dyn WorkflowRuntimeApi>,
) -> WorkflowServiceGrpc {
    let cache = Arc::new(StaticNamespaceCache);
    let scope = WorkerScope::try_new(
        "default".into(),
        vec![QUEUE.into()],
        version.deployment_name.clone(),
        version.build_id.clone(),
    )
    .unwrap();
    let authenticator = Arc::new(PolicyAuthenticator::new(
        Arc::new(FixedClaimsMapper(Claims {
            subject: "scoped-worker".into(),
            auth_type: "jwt".into(),
            worker_scope: Some(scope),
            ..Default::default()
        })),
        Arc::new(DefaultAuthorizer),
        false,
    ));
    let service = WorkflowService::new_with_buffered_queries_and_history_wait_registry(
        runtime,
        Arc::new(NoopResolver),
        Arc::new(EmptyVisibilityApi),
        Arc::new(tokeira_storage::InMemoryStore::default()),
        Arc::new(InMemoryOperatorApi::new("tokeira-local", "0.1.0+test0001")),
        cache.clone(),
        Arc::new(EdgeInterceptors::configured(cache, authenticator, false)),
        PollerRegistry::default(),
        crate::PendingQueryStore::default(),
        tokeira_runtime::BufferedQueryRegistry::default(),
        tokeira_runtime::InMemoryBroker::default(),
        LongPollGate::new(None),
        Arc::new(LocalOnlyRouter),
        HistoryWaitRegistry::default(),
    )
    .with_worker_task_provenance(provenance);
    WorkflowServiceGrpc::new(service).with_chasm_activity(harness.bridge.clone())
}

async fn token_action(
    service: &WorkflowServiceGrpc,
    token: Vec<u8>,
    action: u8,
) -> Result<(), Status> {
    match action {
        0 => service
            .respond_activity_task_completed(Request::new(
                workflowservice::RespondActivityTaskCompletedRequest {
                    namespace: "default".into(),
                    task_token: token,
                    result: Some(payloads(b"done")),
                    ..Default::default()
                },
            ))
            .await
            .map(|_| ()),
        1 => service
            .respond_activity_task_failed(Request::new(
                workflowservice::RespondActivityTaskFailedRequest {
                    namespace: "default".into(),
                    task_token: token,
                    // By token a failure must be an application failure.
                    failure: Some(tokeira_proto::failure::Failure {
                        message: "failed".into(),
                        failure_info: Some(
                            tokeira_proto::failure::failure::FailureInfo::ApplicationFailureInfo(
                                Default::default(),
                            ),
                        ),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            ))
            .await
            .map(|_| ()),
        2 => service
            .respond_activity_task_canceled(Request::new(
                workflowservice::RespondActivityTaskCanceledRequest {
                    namespace: "default".into(),
                    task_token: token,
                    ..Default::default()
                },
            ))
            .await
            .map(|_| ()),
        _ => service
            .record_activity_task_heartbeat(Request::new(
                workflowservice::RecordActivityTaskHeartbeatRequest {
                    namespace: "default".into(),
                    task_token: token,
                    details: Some(payloads(b"beat")),
                    ..Default::default()
                },
            ))
            .await
            .map(|_| ()),
    }
}

#[tokio::test]
async fn scoped_pickup_provenance_uses_serving_time_with_a_simulated_chasm_clock() {
    for timeout in [10 * SEC, 0, -SEC] {
        let h = Harness::new();
        let target = DeploymentVersionTarget {
            deployment_name: "simulation".into(),
            build_id: "v1".into(),
        };
        let provenance = Arc::new(tokeira_storage::InMemoryStore::default());
        let own = scoped_grpc(&h, &target, provenance.clone());
        let mut start = h.start_request("simulated", "00000000-0000-4000-8000-000000000015");
        start.version_target = Some(target.clone());
        let started = h.bridge.start(start).await.unwrap();
        // Public normalization prevents non-positive timeouts. Inject anomalous
        // persisted state to exercise the pickup's independent fail-closed guard.
        if timeout <= 0 {
            TypedEngine::<ActivityExecution>::new(h.engine.clone())
                .update(&started.reference, |activity, _| {
                    let mut state = activity.activity_state().unwrap().clone();
                    state.start_to_close_nanos = timeout;
                    *activity = ActivityExecution::new(state);
                    Ok(())
                })
                .await
                .unwrap();
        }
        let before = OffsetDateTime::now_utc();
        let result = own
            .poll_activity_task_queue(with_grpc_timeout(
                workflowservice::PollActivityTaskQueueRequest {
                    namespace: "default".into(),
                    task_queue: Some(tokeira_proto::taskqueue::TaskQueue {
                        name: QUEUE.into(),
                        ..Default::default()
                    }),
                    identity: "worker".into(),
                    worker_instance_key: "instance".into(),
                    deployment_options: Some(WorkerDeploymentOptions {
                        worker_versioning_mode: WorkerVersioningMode::Versioned as i32,
                        deployment_name: target.deployment_name,
                        build_id: target.build_id,
                    }),
                    ..Default::default()
                },
                "70S",
            ))
            .await;
        let after = OffsetDateTime::now_utc();
        if timeout <= 0 {
            let error = result.unwrap_err();
            assert_eq!(error.code(), tonic::Code::PermissionDenied);
            assert_eq!(error.message(), "Request unauthorized.");
        } else {
            let task = result.unwrap().into_inner();
            assert_eq!(task.started_time.unwrap().seconds, 1_000);
            let record = provenance
                .get(tokeira_storage::worker_task_token_digest(&task.task_token))
                .await
                .unwrap()
                .unwrap();
            assert!((before..=after).contains(&record.created_at));
            let lifetime = time::Duration::nanoseconds(timeout);
            assert!((before + lifetime..=after + lifetime).contains(&record.expires_at));
            assert!(record.expires_at > after);
        }
    }
}

#[test]
fn provenance_lifetime_starts_at_serving_and_rejects_invalid_durations() {
    let admitted_at = OffsetDateTime::from_unix_timestamp(1_000).unwrap();
    let served_at = admitted_at + time::Duration::minutes(2);
    let lifetime = 10 * SEC;
    assert!(admitted_at + time::Duration::nanoseconds(lifetime) < served_at);
    assert_eq!(
        standalone_provenance_expiry(served_at, lifetime),
        Some(served_at + time::Duration::seconds(10))
    );
    for invalid in [0, -1, i64::MIN] {
        assert_eq!(standalone_provenance_expiry(served_at, invalid), None);
    }
    assert_eq!(
        standalone_provenance_expiry(time::PrimitiveDateTime::MAX.assume_utc(), 1),
        None
    );
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    // Feature: chasm-extension-archetypes, Property 12: versioned admission
    // A real scoped pickup authors provenance; another release cannot mutate the run.
    #[test]
    fn scoped_wire_tokens_reject_other_releases(version in 0u8..4, action in 0u8..4) {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            let h = Harness::new();
            let target = DeploymentVersionTarget { deployment_name: format!("deployment-{}", version / 2), build_id: format!("build-{version}") };
            let wrong = DeploymentVersionTarget { build_id: format!("build-{}", (version + 1) % 4), ..target.clone() };
            let provenance = Arc::new(tokeira_storage::InMemoryStore::default());
            let own = scoped_grpc(&h, &target, provenance.clone()); let other = scoped_grpc(&h, &wrong, provenance.clone());
            let run = "00000000-0000-4000-8000-000000000012";
            let mut start = h.start_request("scoped", run); start.version_target = Some(target.clone());
            h.bridge.start(start).await.unwrap();
            let poll = own.poll_activity_task_queue(with_grpc_timeout(workflowservice::PollActivityTaskQueueRequest {
                namespace: "default".into(), task_queue: Some(tokeira_proto::taskqueue::TaskQueue { name: QUEUE.into(), ..Default::default() }),
                identity: "worker".into(), worker_instance_key: "instance".into(),
                deployment_options: Some(WorkerDeploymentOptions { worker_versioning_mode: WorkerVersioningMode::Versioned as i32, deployment_name: target.deployment_name, build_id: target.build_id, ..Default::default() }),
                ..Default::default()
            }, "70S")).await.unwrap().into_inner();
            prop_assert!(!poll.task_token.is_empty());
            let digest = tokeira_storage::worker_task_token_digest(&poll.task_token);
            prop_assert!(provenance.get(digest).await.unwrap().is_some());
            let key = ExecutionKey::new(&h.namespace, "scoped", run);
            if action == 2 { h.bridge.request_cancel(key.clone(), "client".into(), "cancel".into(), "stop".into()).await.unwrap(); }
            let before = h.engine.read_component(&key).await.unwrap();
            let error = token_action(&other, poll.task_token.clone(), action).await.unwrap_err();
            prop_assert_eq!(error.code(), tonic::Code::PermissionDenied);
            let after = h.engine.read_component(&key).await.unwrap();
            prop_assert_eq!(before.data, after.data); prop_assert_eq!(before.execution_vt, after.execution_vt);
            token_action(&own, poll.task_token, action).await.unwrap();
            prop_assert_eq!(provenance.get(digest).await.unwrap().is_some(), action == 3);
            Ok(())
        })?;
    }
}

// ── payload-admission-limits ──

fn oversized_payloads() -> tokeira_proto::common::Payloads {
    payloads(&vec![b'x'; 2 * 1024 * 1024 + 1])
}

/// A one-payload `Payloads` message that encodes to exactly `size` bytes.
fn payloads_encoding_to(size: usize) -> tokeira_proto::common::Payloads {
    let mut data_len = size;
    while payloads(&vec![b'x'; data_len]).encoded_len() > size {
        data_len -= 1;
    }
    let found = payloads(&vec![b'x'; data_len]);
    assert_eq!(
        found.encoded_len(),
        size,
        "no Payloads message encodes to {size} bytes"
    );
    found
}

fn start_activity_request(
    id: &str,
    input: tokeira_proto::common::Payloads,
    search_attributes: Option<tokeira_proto::common::SearchAttributes>,
) -> workflowservice::StartActivityExecutionRequest {
    workflowservice::StartActivityExecutionRequest {
        namespace: "default".into(),
        activity_id: id.into(),
        request_id: format!("start-{id}"),
        activity_type: Some(tokeira_proto::common::ActivityType {
            name: "GoldenActivity".into(),
        }),
        task_queue: Some(tokeira_proto::taskqueue::TaskQueue {
            name: QUEUE.into(),
            ..Default::default()
        }),
        start_to_close_timeout: Some(prost_types::Duration {
            seconds: 10,
            nanos: 0,
        }),
        input: Some(input),
        search_attributes,
        ..Default::default()
    }
}

fn keyword_attributes(values: &[(&str, usize)]) -> tokeira_proto::common::SearchAttributes {
    tokeira_proto::common::SearchAttributes {
        indexed_fields: values
            .iter()
            .map(|(name, len)| {
                (
                    (*name).to_owned(),
                    tokeira_proto::common::Payload {
                        metadata: [("encoding".to_owned(), b"json/plain".to_vec())].into(),
                        data: json_string(*len),
                        ..Default::default()
                    },
                )
            })
            .collect(),
    }
}

/// A JSON string of `len` bytes, quotes included: a Keyword value of that size.
fn json_string(len: usize) -> Vec<u8> {
    let mut data = vec![b'x'; len.max(2)];
    data[0] = b'"';
    *data.last_mut().unwrap() = b'"';
    data
}

/// The failure the activity closed with: a server failure is terminal for a
/// standalone activity, as any failure but a retryable application failure is.
async fn standalone_failure(h: &Harness, id: &str, run: &str) -> tokeira_proto::failure::Failure {
    let response = h
        .grpc
        .describe_activity_execution(Request::new(
            workflowservice::DescribeActivityExecutionRequest {
                namespace: "default".into(),
                activity_id: id.into(),
                run_id: run.into(),
                include_outcome: true,
                ..Default::default()
            },
        ))
        .await
        .unwrap()
        .into_inner();
    let outcome = response.outcome.and_then(|outcome| match outcome.value {
        Some(tokeira_proto::public::temporal::api::activity::v1::activity_execution_outcome::Value::Failure(failure)) => Some(failure),
        _ => None,
    });
    outcome.expect("the activity closed with a failure")
}

fn is_server_failure(failure: &tokeira_proto::failure::Failure, message: &str) -> bool {
    failure.message == message
        && matches!(
            failure.failure_info,
            Some(tokeira_proto::failure::failure::FailureInfo::ServerFailureInfo(ref info))
                if info.non_retryable
        )
}

// A standalone activity has no parent component, so a queue reserved for a
// per-namespace system worker is refused, ahead of the input's size
// (chasm/lib/activity/validator.go:28-40; common/primitives/task_queues.go:57-72
// @ v1.32.0).
#[tokio::test]
async fn a_standalone_activity_on_a_reserved_queue_is_refused() {
    let h = Harness::new();
    let limit = 2 * 1024 * 1024;
    let mut request = start_activity_request("reserved", payloads_encoding_to(limit + 1), None);
    request.task_queue = Some(tokeira_proto::taskqueue::TaskQueue {
        name: "temporal-sys-per-ns-tq".into(),
        ..Default::default()
    });
    let error = h
        .grpc
        .start_activity_execution(Request::new(request))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert_eq!(
        error.message(),
        "cannot use internal per-namespace task queue:temporal-sys-per-ns-tq"
    );
}

// `payload-admission-limits` criterion 2.9.
#[tokio::test]
async fn standalone_inputs_and_reasons_over_the_blob_size_limit_are_refused() {
    let h = Harness::new();
    let limit = 2 * 1024 * 1024;
    let error = h
        .grpc
        .start_activity_execution(Request::new(start_activity_request(
            "too-large",
            payloads_encoding_to(limit + 1),
            None,
        )))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert_eq!(error.message(), "input exceeds length limit");
    h.grpc
        .start_activity_execution(Request::new(start_activity_request(
            "at-the-limit",
            payloads_encoding_to(limit),
            None,
        )))
        .await
        .expect("an input at the limit is accepted");

    // Each at-the-limit call closes its activity, so each has its own.
    let canceled = "00000000-0000-4000-8000-0000000000a1";
    let terminated = "00000000-0000-4000-8000-0000000000a4";
    let mut trace = Trace::default();
    h.start("canceled", canceled, &mut trace).await;
    h.start("terminated", terminated, &mut trace).await;
    let cancel =
        |request_id: &str, reason: String| workflowservice::RequestCancelActivityExecutionRequest {
            namespace: "default".into(),
            activity_id: "canceled".into(),
            run_id: canceled.into(),
            request_id: request_id.into(),
            identity: "client".into(),
            reason,
            ..Default::default()
        };
    let terminate =
        |request_id: &str, reason: String| workflowservice::TerminateActivityExecutionRequest {
            namespace: "default".into(),
            activity_id: "terminated".into(),
            run_id: terminated.into(),
            request_id: request_id.into(),
            identity: "client".into(),
            reason,
            ..Default::default()
        };
    let refused = h
        .grpc
        .request_cancel_activity_execution(Request::new(cancel("cancel-1", "x".repeat(limit + 1))))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::InvalidArgument);
    assert_eq!(refused.message(), "reason exceeds length limit");
    let refused = h
        .grpc
        .terminate_activity_execution(Request::new(terminate(
            "terminate-1",
            "x".repeat(limit + 1),
        )))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::InvalidArgument);
    assert_eq!(refused.message(), "reason exceeds length limit");

    // At the limit, both are accepted.
    h.grpc
        .request_cancel_activity_execution(Request::new(cancel("cancel-2", "x".repeat(limit))))
        .await
        .expect("a cancellation reason at the limit is accepted");
    h.grpc
        .terminate_activity_execution(Request::new(terminate("terminate-2", "x".repeat(limit))))
        .await
        .expect("a termination reason at the limit is accepted");
}

// `payload-admission-limits` criteria 2.3 and 2.9: on a standalone activity's
// start, the input, then the search attributes: an unregistered key, the key
// count, each key's own faults, and the sizes
// (`chasm/lib/activity/validator.go:139-173, 296-319 @ v1.32.0`).
#[tokio::test]
async fn standalone_start_checks_search_attributes_in_order() {
    let store = tokeira_projection::InMemoryVisibilityStore::default();
    let registered: Vec<String> = (0..101).map(|i| format!("Registered{i:03}")).collect();
    for (name, attr_type) in registered
        .iter()
        .map(|name| {
            (
                name.as_str(),
                tokeira_projection::types::SearchAttrType::Int,
            )
        })
        .chain([
            (
                "CustomKeywordField",
                tokeira_projection::types::SearchAttrType::Keyword,
            ),
            (
                "CustomKeywordListField",
                tokeira_projection::types::SearchAttrType::KeywordList,
            ),
        ])
    {
        tokeira_projection::store::VisibilityStore::register_attr(
            &store,
            tokeira_types::DEFAULT_NAMESPACE_ID,
            name.to_owned(),
            attr_type,
        )
        .await
        .unwrap();
    }
    let h = Harness::with_visibility(
        ActivityConfig {
            enable_standalone: true,
            ..Default::default()
        },
        Arc::new(tokeira_projection::VisibilityQueryService::new(store)),
    );
    let refusal = |id: &str,
                   input: tokeira_proto::common::Payloads,
                   attributes: tokeira_proto::common::SearchAttributes| {
        let request = start_activity_request(id, input, Some(attributes));
        let grpc = &h.grpc;
        async move {
            let status = grpc
                .start_activity_execution(Request::new(request))
                .await
                .unwrap_err();
            assert_eq!(status.code(), tonic::Code::InvalidArgument);
            status.message().to_owned()
        }
    };
    let mut attrs = keyword_attributes(&[("CustomKeywordField", 3)]);
    attrs
        .indexed_fields
        .get_mut("CustomKeywordField")
        .unwrap()
        .data = br#""a\u0000b""#.to_vec();
    assert_eq!(
        refusal("nul", payloads(b"input"), attrs).await,
        "invalid value for search attribute CustomKeywordField of type Keyword: value must not contain the NUL character (U+0000)."
    );
    let unregistered: Vec<String> = (0..101).map(|i| format!("Unregistered{i:03}")).collect();
    let many: Vec<(&str, usize)> = unregistered.iter().map(|name| (name.as_str(), 1)).collect();

    // The input comes first.
    assert_eq!(
        refusal(
            "input-first",
            oversized_payloads(),
            keyword_attributes(&many)
        )
        .await,
        "input exceeds length limit"
    );
    // An unregistered key comes before the key count.
    assert_eq!(
        refusal(
            "unknown-first",
            payloads(b"input"),
            keyword_attributes(&many)
        )
        .await,
        "Namespace default has no mapping defined for search attribute Unregistered000"
    );
    // The key count comes before a key's own fault: every value here is a
    // string where the key holds an Int.
    let too_many: Vec<(&str, usize)> = registered.iter().map(|name| (name.as_str(), 3)).collect();
    assert_eq!(
        refusal(
            "count-before-types",
            payloads(b"input"),
            keyword_attributes(&too_many)
        )
        .await,
        "number of search attributes 101 exceeds limit 100"
    );
    // An unregistered key comes before the sizes.
    assert_eq!(
        refusal(
            "keys-before-sizes",
            payloads(b"input"),
            keyword_attributes(&[("Unregistered", 3000)])
        )
        .await,
        "Namespace default has no mapping defined for search attribute Unregistered"
    );
    // A system key and a predefined key reserved to the server are refused.
    for name in ["WorkflowId", "TemporalWorkerDeployment"] {
        assert_eq!(
            refusal(
                "reserved",
                payloads(b"input"),
                keyword_attributes(&[(name, 3)])
            )
            .await,
            format!("{name} attribute can't be set in SearchAttributes")
        );
    }
    // A value of the wrong type is refused before the sizes.
    assert_eq!(
        refusal(
            "type-before-sizes",
            payloads(b"input"),
            keyword_attributes(&[("Registered000", 3000)])
        )
        .await,
        format!(
            "invalid value for search attribute Registered000 of type Int: {}",
            "x".repeat(2998)
        )
    );
    // A single string is not a list.
    assert_eq!(
        refusal(
            "string-for-list",
            payloads(b"input"),
            keyword_attributes(&[("CustomKeywordListField", 3)])
        )
        .await,
        "invalid value for search attribute CustomKeywordListField of type KeywordList: x"
    );
    // A registered key's oversized value is refused by the sizes.
    assert_eq!(
        refusal(
            "sizes-last",
            payloads(b"input"),
            keyword_attributes(&[("CustomKeywordField", 3000)])
        )
        .await,
        "search attribute CustomKeywordField value size 3000 exceeds size limit 2048"
    );
    // A nil value, and a list of one value for a scalar type, are accepted.
    let json = |data: &[u8]| tokeira_proto::common::Payload {
        metadata: [("encoding".to_owned(), b"json/plain".to_vec())].into(),
        data: data.to_vec(),
        ..Default::default()
    };
    let accepted = tokeira_proto::common::SearchAttributes {
        indexed_fields: [
            ("CustomKeywordField".to_owned(), json(b"[\"a\"]")),
            ("Registered000".to_owned(), json(b"null")),
            (
                "Registered001".to_owned(),
                tokeira_proto::common::Payload {
                    metadata: [("encoding".to_owned(), b"binary/null".to_vec())].into(),
                    ..Default::default()
                },
            ),
        ]
        .into(),
    };
    h.grpc
        .start_activity_execution(Request::new(start_activity_request(
            "accepted",
            payloads(b"input"),
            Some(accepted),
        )))
        .await
        .expect("nil values and a one-value list are accepted");
}

// `payload-admission-limits` criteria 2.5, 2.7 and 2.11.
#[tokio::test]
async fn oversized_standalone_completion_and_heartbeat_fail_the_activity() {
    let h = Harness::new();
    let mut trace = Trace::default();

    let completed = "00000000-0000-4000-8000-0000000000a2";
    h.start("big-result", completed, &mut trace).await;
    let token = h.poll(&mut trace, "poll/big-result").await;
    h.grpc
        .respond_activity_task_completed(Request::new(
            workflowservice::RespondActivityTaskCompletedRequest {
                namespace: "default".into(),
                task_token: token,
                result: Some(oversized_payloads()),
                identity: "golden-worker".into(),
                ..Default::default()
            },
        ))
        .await
        .expect("the completion still succeeds");
    assert!(is_server_failure(
        &standalone_failure(&h, "big-result", completed).await,
        "Complete result exceeds size limit."
    ));

    let heartbeat = "00000000-0000-4000-8000-0000000000a3";
    h.start("big-heartbeat", heartbeat, &mut trace).await;
    let token = h.poll(&mut trace, "poll/big-heartbeat").await;
    let response = h
        .grpc
        .record_activity_task_heartbeat(Request::new(
            workflowservice::RecordActivityTaskHeartbeatRequest {
                namespace: "default".into(),
                task_token: token,
                details: Some(oversized_payloads()),
                identity: "golden-worker".into(),
                ..Default::default()
            },
        ))
        .await
        .expect("the heartbeat still succeeds")
        .into_inner();
    assert!(response.cancel_requested);
    assert!(is_server_failure(
        &standalone_failure(&h, "big-heartbeat", heartbeat).await,
        "Heartbeat details exceed size limit."
    ));
}

// By task token a standalone activity's failure must be an application
// failure, whatever its size; the refusal fails no activity. By ID any kind is
// accepted, and a response with no workflow ID goes to the standalone activity
// (`service/frontend/workflow_handler.go:1827-1908, 1917-2025 @ v1.32.0`).
#[tokio::test]
async fn standalone_failed_responses_check_the_failure_kind_only_by_token() {
    use tokeira_proto::failure::{Failure, failure::FailureInfo};

    let h = Harness::new();
    let mut trace = Trace::default();
    let run = "00000000-0000-4000-8000-0000000000b1";
    h.start("kind-check", run, &mut trace).await;
    let token = h.poll(&mut trace, "poll/kind-check").await;

    let not_application = [
        Failure {
            message: "no kind".into(),
            ..Default::default()
        },
        Failure {
            message: "x".repeat(3 * 1024 * 1024),
            failure_info: Some(FailureInfo::ServerFailureInfo(Default::default())),
            ..Default::default()
        },
    ];
    for failure in &not_application {
        let status = h
            .grpc
            .respond_activity_task_failed(Request::new(
                workflowservice::RespondActivityTaskFailedRequest {
                    namespace: "default".into(),
                    task_token: token.clone(),
                    failure: Some(failure.clone()),
                    // The failure's kind is checked before the identity.
                    identity: "i".repeat(1001),
                    ..Default::default()
                },
            ))
            .await
            .expect_err("a failure that is not an application failure is refused");
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert_eq!(
            status.message(),
            "Failure must have ApplicationFailureInfo."
        );
    }

    let status = h
        .grpc
        .respond_activity_task_failed(Request::new(
            workflowservice::RespondActivityTaskFailedRequest {
                namespace: "default".into(),
                task_token: token.clone(),
                failure: Some(Failure {
                    message: "application".into(),
                    failure_info: Some(FailureInfo::ApplicationFailureInfo(Default::default())),
                    ..Default::default()
                }),
                identity: "i".repeat(1001),
                ..Default::default()
            },
        ))
        .await
        .expect_err("an over-long identity is refused");
    assert_eq!(status.message(), "Identity length exceeds limit.");

    // The refusals left the activity running: the call by ID, with no workflow
    // ID, reaches it and accepts a failure that is not an application failure.
    h.grpc
        .respond_activity_task_failed_by_id(Request::new(
            workflowservice::RespondActivityTaskFailedByIdRequest {
                namespace: "default".into(),
                activity_id: "kind-check".into(),
                run_id: run.into(),
                failure: Some(not_application[0].clone()),
                identity: "golden-worker".into(),
                ..Default::default()
            },
        ))
        .await
        .expect("the call by ID accepts any kind of failure");
    let description = h
        .bridge
        .describe(ExecutionKey::new(&h.namespace, "kind-check", run))
        .await
        .unwrap();
    assert_eq!(description.status, ActivityStatus::Scheduled);
    assert_eq!(description.attempt, 2);
    assert_eq!(description.failure, "no kind");
}

async fn assert_start_error(
    request: workflowservice::StartActivityExecutionRequest,
    expected: &str,
) {
    let h = Harness::new();
    let id = request.activity_id.clone();
    let error = h
        .grpc
        .start_activity_execution(Request::new(request))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert_eq!(error.message(), expected);
    if !id.is_empty() {
        assert!(
            h.bridge
                .current_run(&h.namespace, &id)
                .await
                .unwrap()
                .is_none()
        );
    }
}

fn queued_start(name: &str) -> workflowservice::StartActivityExecutionRequest {
    let mut request = wire_start(vec![], vec![]);
    request.task_queue.as_mut().unwrap().name = name.to_owned();
    request
}

#[tokio::test]
async fn standalone_start_requires_a_queue() {
    let mut request = queued_start("");
    request.task_queue = None;
    assert_start_error(request, "taskQueue is not set").await;
}

#[tokio::test]
async fn standalone_start_requires_a_queue_name() {
    assert_start_error(queued_start(""), "missing task queue name").await;
}

#[tokio::test]
async fn standalone_start_preserves_spaces() {
    let h = Harness::new();
    let run = h
        .grpc
        .start_activity_execution(Request::new(queued_start("  ")))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        wire_description(&h, &run.run_id)
            .await
            .info
            .unwrap()
            .task_queue,
        "  "
    );
}

#[tokio::test]
async fn standalone_start_counts_queue_bytes() {
    assert_start_error(
        queued_start(&format!("{}a", "é".repeat(500))),
        "taskQueue length exceeds limit",
    )
    .await;
}

#[tokio::test]
async fn standalone_start_rejects_partition_prefix() {
    assert_start_error(
        queued_start("/_sys/orders"),
        "task queue name cannot start with reserved prefix /_sys/",
    )
    .await;
}

#[tokio::test]
async fn standalone_start_checks_sticky_normal_name() {
    let mut request = queued_start("orders");
    let queue = request.task_queue.as_mut().unwrap();
    queue.kind = TaskQueueKind::Sticky as i32;
    queue.normal_name = "x".repeat(1001);
    assert_start_error(request, "taskQueue length exceeds limit").await;
}

#[tokio::test]
async fn standalone_start_checks_length_before_reserved_queue() {
    assert_start_error(
        queued_start(&format!("temporal-sys-per-ns-{}", "x".repeat(990))),
        "taskQueue length exceeds limit",
    )
    .await;
}

#[tokio::test]
async fn standalone_start_checks_queue_before_request_id() {
    let mut request = queued_start("");
    request.request_id = "x".repeat(1001);
    assert_start_error(request, "missing task queue name").await;
}

#[tokio::test]
async fn standalone_start_checks_queue_before_activity_id() {
    let mut request = queued_start("");
    request.activity_id.clear();
    assert_start_error(request, "missing task queue name").await;
}

#[tokio::test]
async fn standalone_start_checks_queue_before_input() {
    let mut request = queued_start("");
    request.input = Some(oversized_payloads());
    assert_start_error(request, "missing task queue name").await;
}

#[tokio::test]
async fn standalone_start_checks_options_before_request_metadata() {
    let mut request = queued_start("orders");
    request.request_id = "x".repeat(1001);
    request.start_to_close_timeout = None;
    assert_start_error(request.clone(), "a valid StartToCloseTimeout or ScheduleToCloseTimeout must be set on the activity. ActivityId=generated ActivityType=Generated").await;
    request.priority = Some(tokeira_proto::common::Priority {
        priority_key: -1,
        ..Default::default()
    });
    assert_start_error(
        request.clone(),
        "invalid priorities: priority key can't be negative",
    )
    .await;
    request.retry_policy = Some(tokeira_proto::common::RetryPolicy {
        maximum_attempts: -1,
        ..Default::default()
    });
    assert_start_error(
        request.clone(),
        "MaximumAttempts cannot be negative on retry policy.",
    )
    .await;
    request.activity_type = None;
    assert_start_error(request, "activityType is not set").await;
}

#[tokio::test]
async fn standalone_start_checks_encoded_metadata_between_input_and_search_attributes() {
    let payload = |size| {
        let mut value = Payload {
            data: vec![1; size],
            ..Default::default()
        };
        value.data.truncate(size - (value.encoded_len() - size));
        assert_eq!(value.encoded_len(), size);
        value
    };
    let mut request = queued_start("orders");
    request.user_metadata = Some(UserMetadata {
        summary: Some(payload(400)),
        details: Some(payload(20_000)),
    });
    assert!(
        Harness::new()
            .grpc
            .start_activity_execution(Request::new(request.clone()))
            .await
            .unwrap()
            .into_inner()
            .started
    );
    request.user_metadata.as_mut().unwrap().details = Some(payload(20_001));
    request.completion_callbacks = vec![Default::default()];
    request.search_attributes = Some(keyword_attributes(&[("unknown", 3)]));
    assert_start_error(
        request.clone(),
        "user_metadata.details exceeds size limit. Length=20001 Limit=20000",
    )
    .await;
    request.user_metadata.as_mut().unwrap().summary = Some(payload(401));
    assert_start_error(
        request.clone(),
        "user_metadata.summary exceeds size limit. Length=401 Limit=400",
    )
    .await;
    request.input = Some(oversized_payloads());
    assert_start_error(request, "input exceeds length limit").await;
}

#[tokio::test]
async fn standalone_switch_precedes_delay_and_queue() {
    let h = Harness::with_config(ActivityConfig {
        enable_standalone: false,
        ..Default::default()
    });
    let mut request = queued_start("");
    request.start_delay = Some(prost_types::Duration {
        seconds: -1,
        nanos: 0,
    });
    let error = h
        .grpc
        .start_activity_execution(Request::new(request))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::Unimplemented);
    assert_eq!(error.message(), "Standalone activity is disabled");
}

fn queue_name() -> impl Strategy<Value = String> {
    prop_oneof![
        Just(String::new()),
        Just("  ".to_owned()),
        Just("temporal-sys-worker-controller-per-ns-tq".to_owned()),
        (
            prop::sample::select(vec!["", "/_sys/", "temporal-sys-per-ns-"]),
            prop_oneof![0usize..=1100, 999usize..=1001]
        )
            .prop_map(|(prefix, len)| format!(
                "{prefix}{}",
                "x".repeat(len.saturating_sub(prefix.len()))
            )),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    // Feature: v132-standalone-activities, Property 15: standalone task-queue check order
    // The first wire fault wins and only a valid request can create an execution.
    #[test]
    fn standalone_task_queue_check_order(
        queue in prop::option::weighted(0.9, (queue_name(), any::<bool>(), queue_name())),
        long_request in any::<bool>(), bad_id in 0u8..4, big_input in any::<bool>(),
    ) {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            let mut request = queued_start("orders");
            request.task_queue = queue.map(|(name, sticky, normal_name)| TaskQueue {
                name, normal_name,
                kind: if sticky { TaskQueueKind::Sticky } else { TaskQueueKind::Normal } as i32,
            });
            if long_request { request.request_id = "x".repeat(1001); }
            if bad_id == 1 { request.activity_id.clear(); }
            if bad_id == 2 { request.activity_id = "x".repeat(1001); }
            if big_input { request.input = Some(oversized_payloads()); }
            let expected = match &request.task_queue {
                None => "taskQueue is not set",
                Some(q) if q.name.is_empty() => "missing task queue name",
                Some(q) if q.name.len() > 1000 => "taskQueue length exceeds limit",
                Some(q) if q.name.starts_with("/_sys/") => "task queue name cannot start with reserved prefix /_sys/",
                Some(q) if q.kind == TaskQueueKind::Sticky as i32 && q.normal_name.len() > 1000 => "taskQueue length exceeds limit",
                Some(q) if q.name.starts_with("temporal-sys-per-ns-") || q.name == "temporal-sys-worker-controller-per-ns-tq" =>
                    &format!("cannot use internal per-namespace task queue:{}", q.name),
                _ if bad_id == 1 => "activityId is not set",
                _ if bad_id == 2 => "activityId exceeds length limit. Length=1001 Limit=1000",
                _ if long_request => "request ID exceeds length limit. Length=1001 Limit=1000",
                _ if big_input => "input exceeds length limit",
                _ => "",
            };
            if expected.is_empty() {
                assert!(Harness::new().grpc.start_activity_execution(Request::new(request)).await.unwrap().into_inner().started);
            } else {
                assert_start_error(request, expected).await;
            }
        });
    }

    // Feature: v132-standalone-activities, Property 2: start-delay admission
    // Sign disagreement precedes negativity, and either precedes even a missing queue.
    #[test]
    fn standalone_start_delay_admission(
        seconds in prop_oneof![any::<i64>(), -1i64..=1, 3_153_599_999i64..=3_153_600_001],
        nanos in prop_oneof![any::<i32>(), -1i32..=1],
    ) {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            let mut request = queued_start("orders");
            request.start_delay = Some(prost_types::Duration { seconds, nanos });
            if seconds < 0 || nanos < 0 {
                request.task_queue = None;
                let expected = if seconds.signum() * i64::from(nanos.signum()) == -1 {
                    "invalid StartDelay: duration has seconds and nanos with different signs"
                } else { "invalid StartDelay: negative duration" };
                assert_start_error(request, expected).await;
            } else {
                let h = Harness::new();
                let run = h.grpc.start_activity_execution(Request::new(request)).await.unwrap().into_inner();
                let info = wire_description(&h, &run.run_id).await.info.unwrap();
                let delay = info.start_delay.unwrap();
                let expected = (i128::from(seconds) * i128::from(SEC) + i128::from(nanos)).min(3_153_600_000_000_000_000);
                assert_eq!(i128::from(delay.seconds) * i128::from(SEC) + i128::from(delay.nanos), expected);
            }
        });
    }

    // Feature: v132-standalone-activities, Property 13: describe returns what was asked for
    // Neither flag discloses the other payload, regardless of outcome inclusion.
    #[test]
    fn standalone_describe_opt_ins(
        details in prop::collection::vec(any::<u8>(), 1..100), message in "[a-z]{1,30}",
        heartbeat in any::<bool>(), failure in any::<bool>(), outcome in any::<bool>(),
    ) {
        let details = payloads(&details);
        let last = tokeira_proto::failure::Failure { message, ..Default::default() };
        let response = chasm_describe_response(&workflowservice::DescribeActivityExecutionRequest {
            include_heartbeat_details: heartbeat, include_last_failure: failure, include_outcome: outcome,
            ..Default::default()
        }, "run".into(), 0, crate::chasm_activity::ActivityDescription {
            status: ActivityStatus::Failed, failure_payload: last.encode_to_vec(),
            heartbeat_details: details.encode_to_vec(), ..Default::default()
        }, vec![], false);
        let info = response.info.unwrap();
        prop_assert_eq!(info.heartbeat_details, heartbeat.then_some(details));
        prop_assert_eq!(info.last_failure, failure.then_some(last));
        prop_assert_eq!(response.outcome.is_some(), outcome);
    }
}

#[tokio::test]
async fn standalone_disabled_refuses_visibility_queries() {
    let h = Harness::with_config(ActivityConfig {
        enable_standalone: false,
        ..Default::default()
    });
    for error in [
        h.grpc
            .list_activity_executions(Request::new(
                workflowservice::ListActivityExecutionsRequest {
                    namespace: "default".into(),
                    ..Default::default()
                },
            ))
            .await
            .unwrap_err(),
        h.grpc
            .count_activity_executions(Request::new(
                workflowservice::CountActivityExecutionsRequest {
                    namespace: "default".into(),
                    ..Default::default()
                },
            ))
            .await
            .unwrap_err(),
        h.grpc
            .describe_activity_execution(Request::new(
                workflowservice::DescribeActivityExecutionRequest {
                    namespace: "default".into(),
                    activity_id: "unknown".into(),
                    ..Default::default()
                },
            ))
            .await
            .unwrap_err(),
    ] {
        assert_eq!(error.code(), tonic::Code::Unimplemented);
        assert_eq!(error.message(), "Standalone activity is disabled");
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]
    // Feature: v132-standalone-activities, Property 1: start-delay deadlines
    // List, Describe and worker pickup agree on first dispatch down to the nanosecond.
    #[test]
    fn standalone_delayed_dispatch_and_visibility(delay in 1i64..60_000_000_000, close in 1i64..3600) {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            let store = InMemoryVisibilityStore::default();
            let h = Harness::with_runtime_store_sink(
                ActivityConfig::default(), Arc::new(VisibilityQueryService::new(store.clone())),
                Arc::new(PollNoneRuntime), Arc::new(InMemoryChasmNodeStore::new()),
                Arc::new(ProjectionVisibilitySink::new(Arc::new(VisibilitySink::new(store)), 1)),
            );
            let mut request = queued_start(QUEUE);
            let schedule = h.engine.now();
            let first = schedule + delay;
            request.start_delay = nanos_to_proto_duration(delay);
            request.schedule_to_close_timeout = nanos_to_proto_duration(close * SEC);
            let run = h.grpc.start_activity_execution(Request::new(request)).await.unwrap().into_inner();
            let info = wire_description(&h, &run.run_id).await.info.unwrap();
            assert_eq!(info.schedule_time, nanos_to_proto_timestamp(schedule));
            assert_eq!(info.start_delay, nanos_to_proto_duration(delay));
            assert_eq!(info.execution_time, nanos_to_proto_timestamp(first));
            assert_eq!(info.expiration_time, nanos_to_proto_timestamp(first + close * SEC));
            assert_eq!(info.next_attempt_schedule_time, info.execution_time);
            let listed = h.grpc.list_activity_executions(Request::new(workflowservice::ListActivityExecutionsRequest {
                namespace: "default".into(), query: "ExecutionTime > '1970-01-01T00:16:40Z'".into(),
                page_size: 10, ..Default::default()
            })).await.unwrap().into_inner();
            assert_eq!(listed.executions.len(), 1);
            assert_eq!(listed.executions[0].execution_time, info.execution_time);
            h.advance(delay - 1);
            assert!(h.bridge.poll_activity_task(&h.namespace, QUEUE,"worker", None).await.unwrap().is_none());
            h.advance(1);
            assert!(wire_description(&h, &run.run_id).await.info.unwrap().next_attempt_schedule_time.is_none());
            let task = h.bridge.poll_activity_task(&h.namespace, QUEUE,"worker", None).await.unwrap().unwrap();
            assert_eq!(task.attempt_scheduled_time_nanos, first);
        });
    }
}

#[tokio::test]
async fn standalone_cancel_and_terminate_during_delay_prevent_pickup() {
    for terminate in [true, false] {
        let h = Harness::new();
        let mut request = queued_start(QUEUE);
        request.start_delay = nanos_to_proto_duration(SEC);
        let run = h
            .grpc
            .start_activity_execution(Request::new(request))
            .await
            .unwrap()
            .into_inner();
        let key = ExecutionKey::new(&h.namespace, "generated", run.run_id);
        let expected = if terminate {
            h.bridge
                .terminate(
                    key.clone(),
                    "stop".into(),
                    "request".into(),
                    "operator".into(),
                )
                .await
                .unwrap();
            ActivityStatus::Terminated
        } else {
            h.bridge
                .request_cancel(
                    key.clone(),
                    "operator".into(),
                    "request".into(),
                    "stop".into(),
                )
                .await
                .unwrap();
            ActivityStatus::Canceled
        };
        h.advance(SEC);
        assert_eq!(h.bridge.describe(key).await.unwrap().status, expected);
        assert!(
            h.bridge
                .poll_activity_task(&h.namespace, QUEUE, "worker", None)
                .await
                .unwrap()
                .is_none()
        );
    }
}

#[tokio::test]
async fn standalone_pickup_replaces_sdk_and_preserves_closing_retry_state() {
    let h = Harness::new();
    let mut request = queued_start(QUEUE);
    request.retry_policy = Some(tokeira_proto::common::RetryPolicy {
        maximum_attempts: 2,
        ..Default::default()
    });
    let run = h
        .grpc
        .start_activity_execution(Request::new(request))
        .await
        .unwrap()
        .into_inner();
    let failure = tokeira_proto::failure::Failure {
        message: "failed".into(),
        failure_info: Some(
            tokeira_proto::failure::failure::FailureInfo::ApplicationFailureInfo(Default::default()),
        ),
        ..Default::default()
    };
    for attempt in 1..=2 {
        let mut poll = with_grpc_timeout(
            workflowservice::PollActivityTaskQueueRequest {
                namespace: "default".into(),
                identity: "worker".into(),
                task_queue: queued_start(QUEUE).task_queue,
                ..Default::default()
            },
            "70S",
        );
        let (name, version) = if attempt == 1 {
            poll.metadata_mut()
                .insert("client-name", "temporal-go".parse().unwrap());
            poll.metadata_mut()
                .insert("client-version", "1.2.3".parse().unwrap());
            ("temporal-go", "1.2.3")
        } else {
            ("", "")
        };
        let task = h
            .grpc
            .poll_activity_task_queue(poll)
            .await
            .unwrap()
            .into_inner();
        assert_eq!(task.attempt, attempt);
        let info = wire_description(&h, &run.run_id).await.info.unwrap();
        assert!(info.current_retry_interval.is_none());
        assert_eq!(info.sdk_name, name);
        assert_eq!(info.sdk_version, version);
        h.grpc
            .respond_activity_task_failed(Request::new(
                workflowservice::RespondActivityTaskFailedRequest {
                    namespace: "default".into(),
                    identity: "worker".into(),
                    task_token: task.task_token,
                    failure: Some(failure.clone()),
                    last_heartbeat_details: Some(payloads(b"progress")),
                    ..Default::default()
                },
            ))
            .await
            .unwrap();
        let info = h
            .grpc
            .describe_activity_execution(Request::new(
                workflowservice::DescribeActivityExecutionRequest {
                    namespace: "default".into(),
                    activity_id: "generated".into(),
                    run_id: run.run_id.clone(),
                    include_last_failure: true,
                    include_heartbeat_details: true,
                    ..Default::default()
                },
            ))
            .await
            .unwrap()
            .into_inner()
            .info
            .unwrap();
        assert_eq!(info.last_failure.as_ref(), Some(&failure));
        assert_eq!(info.heartbeat_details, Some(payloads(b"progress")));
        h.advance(SEC);
    }
    let described = wire_description(&h, &run.run_id).await;
    assert_eq!(
        described.outcome.as_ref().unwrap().retry_state,
        RetryState::MaximumAttemptsReached as i32
    );
    let polled = h
        .grpc
        .poll_activity_execution(Request::new(
            workflowservice::PollActivityExecutionRequest {
                namespace: "default".into(),
                activity_id: "generated".into(),
                run_id: run.run_id,
                ..Default::default()
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(polled.outcome, described.outcome);
}

#[tokio::test]
async fn standalone_visibility_admission_precedes_disabled_switch() {
    let h = Harness::with_config(ActivityConfig {
        enable_standalone: false,
        ..Default::default()
    });
    let denied = scoped_grpc(
        &h,
        &DeploymentVersionTarget {
            deployment_name: "worker".into(),
            build_id: "v1".into(),
        },
        Arc::new(tokeira_storage::InMemoryStore::default()),
    );
    for (service, namespace, code) in [
        (&h.grpc, "unknown", tonic::Code::NotFound),
        (&denied, "default", tonic::Code::PermissionDenied),
    ] {
        let list = service
            .list_activity_executions(Request::new(
                workflowservice::ListActivityExecutionsRequest {
                    namespace: namespace.into(),
                    ..Default::default()
                },
            ))
            .await
            .unwrap_err();
        let count = service
            .count_activity_executions(Request::new(
                workflowservice::CountActivityExecutionsRequest {
                    namespace: namespace.into(),
                    ..Default::default()
                },
            ))
            .await
            .unwrap_err();
        assert_eq!(list.code(), code, "{list}");
        assert_eq!(count.code(), code, "{count}");
    }
}

#[tokio::test]
async fn standalone_count_admits_and_checks_switch_before_query() {
    for (enabled, namespace, code) in [
        (false, "unknown", tonic::Code::NotFound),
        (false, "default", tonic::Code::Unimplemented),
        (true, "default", tonic::Code::InvalidArgument),
    ] {
        let h = Harness::with_visibility(
            ActivityConfig {
                enable_standalone: enabled,
                ..Default::default()
            },
            Arc::new(VisibilityQueryService::new(
                InMemoryVisibilityStore::default(),
            )),
        );
        let error = h
            .grpc
            .count_activity_executions(Request::new(
                workflowservice::CountActivityExecutionsRequest {
                    namespace: namespace.into(),
                    query: "GROUP BY ActivityType".into(),
                },
            ))
            .await
            .unwrap_err();
        assert_eq!(error.code(), code, "{error}");
        if enabled {
            assert_eq!(
                error.message(),
                "invalid query: operation is not supported: 'GROUP BY' clause is not supported \
                 for search attribute ActivityType"
            );
        }
    }
}

#[tokio::test]
async fn workflow_heartbeat_reaches_retry_with_either_standalone_setting() -> Result<()> {
    for enable_standalone in [true, false] {
        let h = Harness::with_config(ActivityConfig {
            enable_standalone,
            ..Default::default()
        });
        for by_id in [false, true] {
            let (service, runtime, workflow_id, run_id, token) =
                crate::workflow_service::started_heartbeat_activity().await?;
            let grpc = WorkflowServiceGrpc::new(service).with_chasm_activity(h.bridge.clone());
            let task_token =
                crate::task_token::encode(&token, tokeira_types::DEFAULT_NAMESPACE_ID)?;
            let details = payloads(if by_id { b"by id" } else { b"by token" });
            if by_id {
                grpc.record_activity_task_heartbeat_by_id(Request::new(
                    workflowservice::RecordActivityTaskHeartbeatByIdRequest {
                        namespace: "default".into(),
                        workflow_id: workflow_id.0,
                        run_id: run_id.0.to_string(),
                        activity_id: token.activity_id.clone(),
                        details: Some(details.clone()),
                        ..Default::default()
                    },
                ))
                .await?;
            } else {
                grpc.record_activity_task_heartbeat(Request::new(
                    workflowservice::RecordActivityTaskHeartbeatRequest {
                        namespace: "default".into(),
                        task_token: task_token.clone(),
                        details: Some(details.clone()),
                        ..Default::default()
                    },
                ))
                .await?;
            }
            token_action(&grpc, task_token, 1).await?;
            let LoadedRun::Existing(run) = runtime.repo().load_run(token.run_key).await? else {
                panic!("workflow run missing");
            };
            let next = &run.activities[&token.activity_id];
            assert_eq!(next.attempt, 2);
            assert_eq!(
                next.heartbeat_details,
                Some(tokeira_proto::conversions::common::payloads_to_domain(
                    &details
                ))
            );
        }
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]
    // Feature: v132-standalone-activities, Property 18: heartbeat routing
    // Only a standalone token can make the switch affect a heartbeat.
    #[test]
    fn heartbeat_token_routing(enabled in any::<bool>(), kind in 0u8..3, suffix in prop::collection::vec(any::<u8>(), 0..48)) {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            let h = Harness::new();
            let bridge = if enabled {
                h.bridge.clone()
            } else {
                Harness::with_config(ActivityConfig {enable_standalone: false, ..Default::default()}).bridge
            };
            let (service, _runtime, _, _, token) = crate::workflow_service::started_heartbeat_activity().await.unwrap();
            let grpc = WorkflowServiceGrpc::new(service).with_chasm_activity(bridge);
            let bytes = match kind {
                0 => crate::task_token::encode(&token, tokeira_types::DEFAULT_NAMESPACE_ID).unwrap(),
                1 => {
                    let mut trace = Trace::default();
                    h.start("routing", "00000000-0000-4000-8000-000000000074", &mut trace).await;
                    h.poll(&mut trace, "pickup").await
                }
                _ => [vec![0xff], suffix].concat(),
            };
            let result = token_action(&grpc, bytes, 3).await;
            match kind {
                1 if !enabled => prop_assert_eq!(result.unwrap_err().code(), tonic::Code::Unimplemented),
                2 => {
                    let error = result.unwrap_err();
                    prop_assert_eq!(error.code(), tonic::Code::InvalidArgument);
                    prop_assert_eq!(error.message(), "Error deserializing task token.");
                }
                _ => prop_assert!(result.is_ok(), "{result:?}"),
            }
            Ok(())
        })?;
    }
}

#[tokio::test]
async fn worker_responses_from_a_previous_attempt_leave_the_retry_intact() {
    let h = Harness::new();
    let mut trace = Trace::default();
    let run = "00000000-0000-4000-8000-000000000016";
    h.start("retry", run, &mut trace).await;
    let first = h.poll(&mut trace, "first").await;
    token_action(&h.grpc, first.clone(), 1).await.unwrap();
    h.advance(SEC);
    let retry = h.poll(&mut trace, "retry").await;
    assert_ne!(first, retry);

    // The execution is still live, but only its current attempt may change it
    // (chasm/lib/activity/activity.go:2046-2062 and
    // service/history/chasm_engine.go:1342-1355 @ v1.32.0).
    let key = ExecutionKey::new(&h.namespace, "retry", run);
    let before = h.engine.read_component(&key).await.unwrap();
    for action in 0..4 {
        let error = token_action(&h.grpc, first.clone(), action)
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::NotFound);
        assert_eq!(error.message(), "activity not found for ID: retry");
    }
    assert_eq!(
        h.engine.read_component(&key).await.unwrap().execution_vt,
        before.execution_vt
    );
    token_action(&h.grpc, retry.clone(), 0).await.unwrap();
    let late_failure = token_action(&h.grpc, retry, 1).await.unwrap_err();
    assert_eq!(late_failure.code(), tonic::Code::NotFound);
    assert_eq!(late_failure.message(), "activity not found for ID: retry");
}

#[tokio::test]
async fn worker_task_token_errors_with_either_standalone_setting() {
    for enable_standalone in [true, false] {
        let h = Harness::with_config(ActivityConfig {
            enable_standalone,
            ..Default::default()
        });
        let scoped = scoped_grpc(
            &h,
            &DeploymentVersionTarget {
                deployment_name: "worker".into(),
                build_id: "v1".into(),
            },
            Arc::new(tokeira_storage::InMemoryStore::default()),
        );
        for (bytes, expected) in [
            (b"".as_slice(), "Task token not set on request."),
            (
                b"invalid-token-data".as_slice(),
                "Error deserializing task token.",
            ),
        ] {
            let token_error = (tonic::Code::InvalidArgument, expected);
            macro_rules! check_reply {
                ($method:ident, $request:ident) => {
                    for (service, namespace, (code, message)) in [
                        (&h.grpc, "default", token_error),
                        (&h.grpc, "", token_error),
                        (&scoped, "", token_error),
                        (
                            &h.grpc,
                            "missing",
                            (tonic::Code::NotFound, "Namespace missing is not found."),
                        ),
                    ] {
                        let error = service
                            .$method(Request::new(workflowservice::$request {
                                namespace: namespace.into(),
                                task_token: bytes.to_vec(),
                                ..Default::default()
                            }))
                            .await
                            .unwrap_err();
                        assert_eq!(error.code(), code, "{} {namespace:?}", stringify!($method));
                        assert_eq!(
                            error.message(),
                            message,
                            "{} {namespace:?}",
                            stringify!($method)
                        );
                    }
                };
            }
            check_reply!(
                record_activity_task_heartbeat,
                RecordActivityTaskHeartbeatRequest
            );
            check_reply!(
                respond_activity_task_completed,
                RespondActivityTaskCompletedRequest
            );
            check_reply!(
                respond_activity_task_failed,
                RespondActivityTaskFailedRequest
            );
            check_reply!(
                respond_activity_task_canceled,
                RespondActivityTaskCanceledRequest
            );
            check_reply!(
                respond_workflow_task_completed,
                RespondWorkflowTaskCompletedRequest
            );
            check_reply!(
                respond_workflow_task_failed,
                RespondWorkflowTaskFailedRequest
            );
            check_reply!(
                respond_query_task_completed,
                RespondQueryTaskCompletedRequest
            );
            check_reply!(
                respond_nexus_task_completed,
                RespondNexusTaskCompletedRequest
            );
            check_reply!(respond_nexus_task_failed, RespondNexusTaskFailedRequest);
        }
    }
}

#[tokio::test]
async fn empty_task_token_precedes_invalid_worker_identity() {
    let h = Harness::new();
    let error = h
        .grpc
        .respond_workflow_task_completed(Request::new(
            workflowservice::RespondWorkflowTaskCompletedRequest {
                namespace: "default".into(),
                identity: "x".repeat(1001),
                ..Default::default()
            },
        ))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert_eq!(error.message(), "Task token not set on request.");
}

#[tokio::test]
async fn standalone_heartbeat_checks_authorization_before_disabled_switch() {
    let h = Harness::new();
    let mut trace = Trace::default();
    h.start(
        "disabled",
        "00000000-0000-4000-8000-000000000071",
        &mut trace,
    )
    .await;
    let token = h.poll(&mut trace, "pickup").await;
    let disabled = Harness::with_config(ActivityConfig {
        enable_standalone: false,
        ..Default::default()
    });
    let denied = scoped_grpc(
        &disabled,
        &DeploymentVersionTarget {
            deployment_name: "worker".into(),
            build_id: "v1".into(),
        },
        Arc::new(tokeira_storage::InMemoryStore::default()),
    );
    assert_eq!(
        token_action(&denied, token.clone(), 3)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    for details in [payloads(b"beat"), oversized_payloads()] {
        for service in [&disabled.grpc, &h.grpc] {
            let error = service
                .record_activity_task_heartbeat(Request::new(
                    workflowservice::RecordActivityTaskHeartbeatRequest {
                        namespace: "external".into(),
                        task_token: token.clone(),
                        details: Some(details.clone()),
                        ..Default::default()
                    },
                ))
                .await
                .unwrap_err();
            assert_eq!(error.code(), tonic::Code::InvalidArgument);
            assert_eq!(
                error.message(),
                "Operation requested with a token from a different namespace."
            );
        }
        let error = disabled
            .grpc
            .record_activity_task_heartbeat(Request::new(
                workflowservice::RecordActivityTaskHeartbeatRequest {
                    namespace: "default".into(),
                    task_token: token.clone(),
                    details: Some(details),
                    ..Default::default()
                },
            ))
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::Unimplemented);
        assert_eq!(error.message(), "Standalone activity is disabled");
    }
}

#[tokio::test]
async fn standalone_rebuild_offers_pending_attempt_at_its_deadline() {
    for retry in [false, true] {
        let before = Harness::new();
        let run = "00000000-0000-4000-8000-000000000072";
        let mut start = before.start_request("restart", run);
        start.schedule_to_close_nanos = 120 * SEC;
        start.heartbeat_nanos = 0;
        start.retry_initial_interval_nanos = 60 * SEC;
        if !retry {
            start.start_delay_nanos = Some(60 * SEC);
        }
        before.bridge.start(start).await.unwrap();
        if retry {
            let token = before.poll(&mut Trace::default(), "attempt").await;
            token_action(&before.grpc, token, 1).await.unwrap();
        }
        let store = before.store.clone();
        drop(before);
        let after = Harness::with_runtime_store(
            ActivityConfig::default(),
            Arc::new(EmptyVisibilityApi),
            Arc::new(PollNoneRuntime),
            store.clone(),
        );
        after.advance(10 * SEC);
        let stats = OutboxRebuildScanner::new(store, after.engine.clone(), after.mux.clone())
            .rebuild_once()
            .await
            .unwrap();
        assert_eq!(stats.effects_dispatched, 1);
        after.advance(50 * SEC - 1);
        assert!(
            after
                .bridge
                .poll_activity_task(&after.namespace, QUEUE, "worker", None)
                .await
                .unwrap()
                .is_none()
        );
        after.advance(1);
        let task = after
            .bridge
            .poll_activity_task(&after.namespace, QUEUE, "worker", None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(task.run_id, run);
        assert_eq!(task.attempt, if retry { 2 } else { 1 });
        assert_eq!(task.started_time_nanos, 1060 * SEC);
        after.advance(5 * SEC);
        let sweeper = ChasmTimerSweeper::new(after.engine.clone()).with_evaluator(
            tokeira_chasm::archetype_id_for_fqn(
                <ActivityExecution as tokeira_chasm::Component>::FQN,
            ),
            after.bridge.clone(),
        );
        sweeper.sweep_once().await;
        assert_eq!(
            after
                .bridge
                .describe(ExecutionKey::new(&after.namespace, "restart", run))
                .await
                .unwrap()
                .status,
            ActivityStatus::Started
        );
    }
}

// The activity validators parse a run ID; history then validates it as it
// loads the execution, so a form only the parse takes is refused before any
// call touches the run, and an upper-case URN names the same run
// (service/history/workflow/cache/cache.go:435-437 @ v1.32.0).
#[tokio::test]
async fn a_run_id_history_cannot_validate_leaves_the_activity_untouched() {
    let h = Harness::new();
    let run = "00000000-0000-4000-8000-0000000000b1";
    let mut trace = Trace::default();
    h.start("strict", run, &mut trace).await;
    let unbraced = format!("x{run}y");
    let assert_refused = |error: Status| {
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert_eq!(error.message(), "RunId is not valid UUID.");
    };
    assert_refused(
        h.grpc
            .describe_activity_execution(Request::new(
                workflowservice::DescribeActivityExecutionRequest {
                    namespace: "default".into(),
                    activity_id: "strict".into(),
                    run_id: unbraced.clone(),
                    ..Default::default()
                },
            ))
            .await
            .unwrap_err(),
    );
    assert_refused(
        h.grpc
            .terminate_activity_execution(Request::new(
                workflowservice::TerminateActivityExecutionRequest {
                    namespace: "default".into(),
                    activity_id: "strict".into(),
                    run_id: unbraced.clone(),
                    request_id: "terminate".into(),
                    identity: "client".into(),
                    ..Default::default()
                },
            ))
            .await
            .unwrap_err(),
    );
    assert_refused(
        h.grpc
            .delete_activity_execution(Request::new(
                workflowservice::DeleteActivityExecutionRequest {
                    namespace: "default".into(),
                    activity_id: "strict".into(),
                    run_id: unbraced.clone(),
                    ..Default::default()
                },
            ))
            .await
            .unwrap_err(),
    );
    assert_refused(
        h.grpc
            .respond_activity_task_completed_by_id(Request::new(
                workflowservice::RespondActivityTaskCompletedByIdRequest {
                    namespace: "default".into(),
                    activity_id: "strict".into(),
                    run_id: unbraced,
                    identity: "worker".into(),
                    ..Default::default()
                },
            ))
            .await
            .unwrap_err(),
    );
    assert_eq!(
        h.bridge
            .describe(ExecutionKey::new(&h.namespace, "strict", run))
            .await
            .unwrap()
            .status,
        ActivityStatus::Scheduled
    );
    let upper_urn = format!("URN:UUID:{}", run.to_uppercase());
    let described = h
        .grpc
        .describe_activity_execution(Request::new(
            workflowservice::DescribeActivityExecutionRequest {
                namespace: "default".into(),
                activity_id: "strict".into(),
                run_id: upper_urn,
                ..Default::default()
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(described.info.unwrap().run_id, run);
}
