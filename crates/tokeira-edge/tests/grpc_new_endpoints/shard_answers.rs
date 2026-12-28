//! A call for a run needs the run's shard. While a fleet is upgraded, shards
//! move between nodes, so a call can reach a node without the shard, or one that
//! can't decode what a newer node wrote. Every client retries UNAVAILABLE, and
//! that is the answer to both, given before the node reads the run. The text for
//! a lost shard is the frontend's own
//! (common/rpc/interceptor/frontend_service_error.go:39-44 @ v1.32.0).

use super::*;
use crate::namespace_call_authorization::{
    DENIED, Mode, RecordingAuthorizer, configured_jwt_issuer,
};
use prost_reflect::{DescriptorPool, Kind, MessageDescriptor};
use std::{collections::BTreeSet, pin::Pin, sync::Mutex, time::Duration};
use tokeira_edge::{
    CacheBackedRouter, EdgeRouter, PolicyAuthenticator, RoutingCache,
    grpc::admin_service::AdminServiceGrpc,
};
use tokeira_proto::{
    adminservice::{DescribeMutableStateRequest, admin_service_server::AdminService as _},
    public::temporal::api::{
        activity::v1::ActivityOptions,
        update::v1::{UpdateRef, WaitPolicy},
    },
    workflowservice as api,
};
use tokeira_runtime::{RuntimeShutdownHandle, construction::RuntimeConstruction};
use tokeira_storage::{
    LeaseOutcome, LeaseRepository,
    test_hooks::{
        StoreCall, StoreCompletion, StoreDecision, StoreHook, TaskKey, in_task,
        repository::HookedRepository,
    },
};
use tokeira_types::{
    BundleId, BundleOwner, DEFAULT_NAMESPACE_ID, IncarnationId, NodeEndpoint, PlacementConfig,
    RoutingSnapshot, RunKey, ShardEpoch, ShardId,
    data_version::{DATA_VERSION, DataVersion, of_simulated_processes},
    execution_home_bundle,
};
use tonic::Status;

const LOST: &str = "shard unavailable, please backoff and retry";
const UNREADABLE: &str = "stored data is not readable by this node, please retry";
/// The address that the routes give for every other node.
const ELSEWHERE: &str = "10.9.8.7";
const OWNER: &str = "shard-answers-owner";
const NEXT_OWNER: &str = "shard-answers-next-owner";
/// How a caller's lookup by workflow ID reaches the store.
const RESOLUTIONS: [&str; 3] = ["lookup_run", "find_latest_run", "resolve_execution"];

/// What this node can know about where a run's shard is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Shard {
    /// Another node owns it and is reachable.
    Elsewhere,
    /// Another node owns it, at an address that isn't published yet.
    Unpublished,
    /// Nobody is known to own it.
    Unrouted,
    /// The route names this node, which doesn't hold it yet.
    RoutedHere,
    /// This node holds it, although the route already names the next owner.
    Held,
}

/// The store calls made about runs, and a place to stop one.
#[derive(Debug, Default)]
struct RunCalls {
    seen: Mutex<Vec<String>>,
    stop_at: Mutex<Option<&'static [&'static str]>>,
    stopped: Notify,
    resume: Notify,
}

impl RunCalls {
    fn take(&self) -> Vec<String> {
        std::mem::take(&mut *self.seen.lock().unwrap())
    }
}

#[async_trait]
impl StoreHook for RunCalls {
    async fn before(&self, call: &StoreCall) -> StoreDecision {
        if call.repository != "RunRepository" {
            return StoreDecision::Apply;
        }
        self.seen.lock().unwrap().push(call.method.clone());
        let stops = self
            .stop_at
            .lock()
            .unwrap()
            .take_if(|methods| methods.contains(&call.method.as_str()))
            .is_some();
        if stops {
            self.stopped.notify_one();
            self.resume.notified().await;
        }
        StoreDecision::Apply
    }

    fn after(&self, _: &StoreCall, _: &StoreCompletion) {}

    fn synchronous(&self, _: &StoreCall, _: &StoreCompletion) {}
}

type Runtime = TokeiraRuntime<HookedRepository<Arc<InMemoryStore>>>;

/// One serving process over a shared store.
struct Node {
    id: IncarnationId,
    runtime: Arc<Runtime>,
    grpc: WorkflowServiceGrpc,
    admin: AdminServiceGrpc,
    policy: Arc<RecordingAuthorizer>,
    calls: Arc<RunCalls>,
    tasks: RuntimeShutdownHandle,
}

impl Node {
    /// A member of a fleet that routes by `cache`, which starts with no shard, or
    /// without one a process that takes every shard as it starts.
    async fn new(
        store: &Arc<InMemoryStore>,
        owner: &str,
        shards: u32,
        cache: Option<Arc<RoutingCache>>,
    ) -> Self {
        let id = IncarnationId::new();
        let tasks = RuntimeShutdownHandle::manual();
        let calls = Arc::new(RunCalls::default());
        let repo = Arc::new(HookedRepository::new(store.clone(), calls.clone()));
        let runtime = Arc::new(TokeiraRuntime::new_with_construction(
            repo.clone(),
            1,
            LaneConfig {
                controller_managed_placement: cache.is_some(),
                ..Default::default()
            },
            TimerScannerConfig::default(),
            WorkflowTimeoutScannerConfig::default(),
            Default::default(),
            Default::default(),
            Default::default(),
            Arc::new(tokeira_runtime::NoopNexusHttpClient),
            Default::default(),
            shards,
            owner.into(),
            "127.0.0.1:7233".into(),
            false,
            None,
            tokeira_clock::system_clock(),
            RuntimeConstruction::manual(Arc::new(tokeira_types::RandomIdentities), tasks.clone()),
        ));
        if cache.is_none() {
            for shard in 0..shards {
                runtime.acquire_shard(ShardId(shard)).await.unwrap();
            }
        }
        let router: Arc<dyn EdgeRouter> = match cache {
            Some(cache) => {
                let homes = runtime.clone();
                Arc::new(CacheBackedRouter::new(cache, id, move |home| {
                    homes.holds_execution_home(home)
                }))
            }
            None => Arc::new(LocalOnlyRouter),
        };
        let namespaces = Arc::new(InMemoryNamespaceCache::new());
        namespaces
            .insert(ResolvedNamespace::default())
            .await
            .unwrap();
        let policy = Arc::new(RecordingAuthorizer::default());
        let broker = runtime.broker();
        let service = WorkflowService::new(
            Arc::new(RuntimeAdapter::new(runtime.clone())),
            Arc::new(StoreExecutionResolver::new(
                repo.clone(),
                DEFAULT_NAMESPACE_ID,
            )),
            Arc::new(EmptyVisibilityApi),
            repo,
            Arc::new(InMemoryOperatorApi::new("tokeira-local", "0.1.0+test0001")),
            namespaces.clone(),
            Arc::new(EdgeInterceptors::configured(
                namespaces,
                Arc::new(PolicyAuthenticator::new(
                    configured_jwt_issuer(),
                    policy.clone(),
                    false,
                )),
                false,
            )),
            PollerRegistry::default(),
            PendingQueryStore::default(),
            broker,
            LongPollGate::new(None),
            router,
        )
        .with_workflow_pause_gate(true);
        Self {
            id,
            runtime,
            admin: AdminServiceGrpc::new(service.clone()),
            grpc: WorkflowServiceGrpc::new(service),
            policy,
            calls,
            tasks,
        }
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        self.tasks.begin_shutdown();
    }
}

/// A running workflow with one workflow task and one activity in workers' hands.
struct Run {
    workflow_id: String,
    run_id: String,
    key: RunKey,
    home: BundleId,
    workflow_token: Vec<u8>,
    activity_token: Vec<u8>,
}

impl Run {
    async fn seed(node: &Node, store: &InMemoryStore, workflow_id: &str, shards: u32) -> Self {
        let run_id = node
            .grpc
            .start_workflow_execution(Request::new(start_request(workflow_id)))
            .await
            .unwrap()
            .into_inner()
            .run_id;
        let task = node
            .grpc
            .poll_workflow_task_queue(worker_poll(PollWorkflowTaskQueueRequest {
                namespace: "default".into(),
                task_queue: queue(),
                identity: "worker".into(),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        let reply = node
            .grpc
            .respond_workflow_task_completed(Request::new(RespondWorkflowTaskCompletedRequest {
                namespace: "default".into(),
                identity: "worker".into(),
                task_token: task.task_token,
                commands: vec![Command {
                    command_type: enums::CommandType::ScheduleActivityTask as i32,
                    attributes: Some(command::Attributes::ScheduleActivityTaskCommandAttributes(
                        ScheduleActivityTaskCommandAttributes {
                            activity_id: ACTIVITY.into(),
                            activity_type: Some(ActivityType {
                                name: "validation".into(),
                            }),
                            task_queue: queue(),
                            start_to_close_timeout: Some(prost_types::Duration {
                                seconds: 3600,
                                nanos: 0,
                            }),
                            ..Default::default()
                        },
                    )),
                    ..Default::default()
                }],
                return_new_workflow_task: true,
                force_create_new_workflow_task: true,
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        let activity = node
            .grpc
            .poll_activity_task_queue(worker_poll(api::PollActivityTaskQueueRequest {
                namespace: "default".into(),
                task_queue: queue(),
                identity: "worker".into(),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(!activity.task_token.is_empty());
        let key = store
            .find_latest_run(DEFAULT_NAMESPACE_ID, &WorkflowId(workflow_id.into()))
            .await
            .unwrap()
            .unwrap();
        Self {
            workflow_id: workflow_id.into(),
            run_id,
            key,
            home: execution_home_bundle(
                DEFAULT_NAMESPACE_ID.0.as_bytes(),
                workflow_id.as_bytes(),
                shards,
            ),
            workflow_token: reply.workflow_task.expect("a new workflow task").task_token,
            activity_token: activity.task_token,
        }
    }

    fn execution(&self) -> Option<WorkflowExecution> {
        Some(WorkflowExecution {
            workflow_id: self.workflow_id.clone(),
            run_id: String::new(),
        })
    }
}

/// Two nodes over one store. The first starts with every shard, the second with
/// none and nothing cached.
struct Fleet {
    store: Arc<InMemoryStore>,
    cache: Arc<RoutingCache>,
    first: Node,
    second: Node,
    run: Run,
    epoch: ShardEpoch,
}

impl Fleet {
    async fn new(workflow_id: &str, shards: u32) -> Self {
        let store = Arc::new(InMemoryStore::with_shard_count(shards));
        let cache = Arc::new(RoutingCache::new(placement(shards)));
        let first = Node::new(&store, OWNER, shards, Some(cache.clone())).await;
        let mut epochs = Vec::new();
        for shard in 0..shards {
            epochs.push(first.runtime.acquire_shard(ShardId(shard)).await.unwrap());
        }
        let run = Run::seed(&first, &store, workflow_id, shards).await;
        let second = Node::new(&store, NEXT_OWNER, shards, Some(cache.clone())).await;
        let epoch = epochs[run.home.0 as usize];
        first.calls.take();
        Self {
            store,
            cache,
            first,
            second,
            run,
            epoch,
        }
    }

    /// Route the run's home, and take it from the first node unless it is held.
    async fn place(&self, shard: Shard, node: &Node) {
        let mut snapshot = RoutingSnapshot::new(self.cache.snapshot().placement_config);
        let owner = match shard {
            Shard::Elsewhere | Shard::Unpublished | Shard::Held => Some(IncarnationId::new()),
            Shard::RoutedHere => Some(node.id),
            Shard::Unrouted => None,
        };
        if let Some(node_id) = owner {
            snapshot.execution_bundle_owners.insert(
                self.run.home,
                BundleOwner {
                    node_id,
                    epoch: ShardEpoch(9),
                },
            );
            if shard != Shard::Unpublished {
                snapshot.node_endpoints.insert(
                    node_id,
                    NodeEndpoint {
                        host: ELSEWHERE.into(),
                        port: 7234,
                    },
                );
            }
        }
        self.cache.replace_snapshot(snapshot);
        if shard != Shard::Held {
            self.first.runtime.relinquish_shard(self.run.home).await;
        }
    }

    /// Give the home's lease to another owner without telling the first node.
    async fn take_lease(&self, owner: &str) {
        let released = self
            .store
            .relinquish_bundle(self.run.home, OWNER.into(), self.epoch)
            .await
            .unwrap();
        assert!(matches!(released, LeaseOutcome::Acquired { .. }));
        let taken = self
            .store
            .try_acquire_bundle(self.run.home, owner.into(), "127.0.0.1:7234".into())
            .await
            .unwrap();
        assert!(matches!(taken, LeaseOutcome::Acquired { .. }));
    }

    /// Move the home to the second node, which then has nothing of it cached.
    async fn hand_over(&self) {
        self.first.runtime.relinquish_shard(self.run.home).await;
        self.store
            .relinquish_bundle(self.run.home, OWNER.into(), self.epoch)
            .await
            .unwrap();
        self.second
            .runtime
            .acquire_shard(self.run.home)
            .await
            .unwrap();
        self.second.calls.take();
    }
}

fn placement(shards: u32) -> PlacementConfig {
    PlacementConfig {
        shard_count: shards,
        bundle_count: shards,
        partition_count: shards,
        hash_version: 1,
    }
}

type Answer<'a> = Pin<Box<dyn Future<Output = Result<(), Status>> + 'a>>;

macro_rules! calls {
    ($api:expr; $($method:ident: $request:expr;)+) => {
        vec![$((
            stringify!($method),
            Box::pin(async move { $api.$method(Request::new($request)).await.map(drop) })
                as Answer<'_>,
        )),+]
    };
}

/// Every call that names a run, in an order in which a served one leaves the
/// next something to find. None is sent until it is awaited.
fn calls_for<'a>(node: &'a Node, run: &'a Run) -> Vec<(&'static str, Answer<'a>)> {
    let namespace = || "default".to_owned();
    let mask = |path: &str| {
        Some(prost_types::FieldMask {
            paths: vec![path.into()],
        })
    };
    let activity_options = || {
        Some(ActivityOptions {
            priority: Some(Priority {
                priority_key: 2,
                ..Default::default()
            }),
            ..Default::default()
        })
    };
    let failure = || {
        Some(Failure {
            message: "failed".into(),
            failure_info: Some(FailureInfo::ApplicationFailureInfo(Default::default())),
            ..Default::default()
        })
    };
    let stage = enums::UpdateWorkflowExecutionLifecycleStage::Accepted;
    let mut calls = calls!(node.grpc;
        record_activity_task_heartbeat: api::RecordActivityTaskHeartbeatRequest {
            namespace: namespace(), task_token: run.activity_token.clone(), ..Default::default()
        };
        record_activity_task_heartbeat_by_id: api::RecordActivityTaskHeartbeatByIdRequest {
            namespace: namespace(), workflow_id: run.workflow_id.clone(),
            activity_id: ACTIVITY.into(), ..Default::default()
        };
        update_activity_options: api::UpdateActivityOptionsRequest {
            namespace: namespace(), execution: run.execution(),
            activity: Some(api::update_activity_options_request::Activity::Id(ACTIVITY.into())),
            activity_options: activity_options(), update_mask: mask("priority"),
            ..Default::default()
        };
        update_activity_execution_options: api::UpdateActivityExecutionOptionsRequest {
            namespace: namespace(), workflow_id: run.workflow_id.clone(),
            activity_id: ACTIVITY.into(), activity_options: activity_options(),
            update_mask: mask("priority"), ..Default::default()
        };
        pause_activity: api::PauseActivityRequest {
            namespace: namespace(), execution: run.execution(),
            activity: Some(api::pause_activity_request::Activity::Id(ACTIVITY.into())),
            ..Default::default()
        };
        unpause_activity: api::UnpauseActivityRequest {
            namespace: namespace(), execution: run.execution(),
            activity: Some(api::unpause_activity_request::Activity::Id(ACTIVITY.into())),
            ..Default::default()
        };
        reset_activity: api::ResetActivityRequest {
            namespace: namespace(), execution: run.execution(),
            activity: Some(api::reset_activity_request::Activity::Id(ACTIVITY.into())),
            ..Default::default()
        };
        pause_activity_execution: api::PauseActivityExecutionRequest {
            namespace: namespace(), workflow_id: run.workflow_id.clone(),
            activity_id: ACTIVITY.into(), ..Default::default()
        };
        unpause_activity_execution: api::UnpauseActivityExecutionRequest {
            namespace: namespace(), workflow_id: run.workflow_id.clone(),
            activity_id: ACTIVITY.into(), ..Default::default()
        };
        reset_activity_execution: api::ResetActivityExecutionRequest {
            namespace: namespace(), workflow_id: run.workflow_id.clone(),
            activity_id: ACTIVITY.into(), ..Default::default()
        };
        respond_activity_task_canceled: api::RespondActivityTaskCanceledRequest {
            namespace: namespace(), task_token: run.activity_token.clone(), ..Default::default()
        };
        respond_activity_task_canceled_by_id: api::RespondActivityTaskCanceledByIdRequest {
            namespace: namespace(), workflow_id: run.workflow_id.clone(),
            activity_id: ACTIVITY.into(), ..Default::default()
        };
        respond_activity_task_failed: api::RespondActivityTaskFailedRequest {
            namespace: namespace(), task_token: run.activity_token.clone(), failure: failure(),
            ..Default::default()
        };
        respond_activity_task_failed_by_id: api::RespondActivityTaskFailedByIdRequest {
            namespace: namespace(), workflow_id: run.workflow_id.clone(),
            activity_id: ACTIVITY.into(), failure: failure(), ..Default::default()
        };
        respond_activity_task_completed: api::RespondActivityTaskCompletedRequest {
            namespace: namespace(), task_token: run.activity_token.clone(), ..Default::default()
        };
        respond_activity_task_completed_by_id: api::RespondActivityTaskCompletedByIdRequest {
            namespace: namespace(), workflow_id: run.workflow_id.clone(),
            activity_id: ACTIVITY.into(), ..Default::default()
        };
        describe_workflow_execution: api::DescribeWorkflowExecutionRequest {
            namespace: namespace(), execution: run.execution(),
        };
        get_workflow_execution_history: api::GetWorkflowExecutionHistoryRequest {
            namespace: namespace(), execution: run.execution(), ..Default::default()
        };
        get_workflow_execution_history_reverse: api::GetWorkflowExecutionHistoryReverseRequest {
            namespace: namespace(), execution: run.execution(), ..Default::default()
        };
        signal_workflow_execution: api::SignalWorkflowExecutionRequest {
            namespace: namespace(), workflow_execution: run.execution(),
            signal_name: "poke".into(), ..Default::default()
        };
        signal_with_start_workflow_execution: api::SignalWithStartWorkflowExecutionRequest {
            namespace: namespace(), workflow_id: run.workflow_id.clone(),
            workflow_type: Some(tokeira_proto::common::WorkflowType { name: "validation".into() }),
            task_queue: queue(), signal_name: "poke".into(), ..Default::default()
        };
        start_workflow_execution: start_request(&run.workflow_id);
        execute_multi_operation: api::ExecuteMultiOperationRequest {
            namespace: namespace(),
            operations: vec![
                MultiOperationItem {
                    operation: Some(MultiOperationLeg::StartWorkflow(
                        api::StartWorkflowExecutionRequest {
                            workflow_id_conflict_policy:
                                enums::WorkflowIdConflictPolicy::UseExisting as i32,
                            ..start_request(&run.workflow_id)
                        },
                    )),
                },
                MultiOperationItem {
                    operation: Some(MultiOperationLeg::UpdateWorkflow(update_request(
                        &run.workflow_id, stage,
                    ))),
                },
            ],
            ..Default::default()
        };
        update_workflow_execution: update_request(&run.workflow_id, stage);
        poll_workflow_execution_update: api::PollWorkflowExecutionUpdateRequest {
            namespace: namespace(),
            update_ref: Some(UpdateRef {
                workflow_execution: run.execution(), update_id: "update".into(),
            }),
            wait_policy: Some(WaitPolicy { lifecycle_stage: stage as i32 }),
            ..Default::default()
        };
        query_workflow: api::QueryWorkflowRequest {
            namespace: namespace(), execution: run.execution(),
            query: Some(WorkflowQuery { query_type: "state".into(), ..Default::default() }),
            ..Default::default()
        };
        reset_sticky_task_queue: api::ResetStickyTaskQueueRequest {
            namespace: namespace(), execution: run.execution(),
        };
        update_workflow_execution_options: api::UpdateWorkflowExecutionOptionsRequest {
            namespace: namespace(), workflow_execution: run.execution(),
            workflow_execution_options: Some(WorkflowExecutionOptions {
                priority: Some(Priority { priority_key: 2, ..Default::default() }),
                ..Default::default()
            }),
            update_mask: mask("priority"), ..Default::default()
        };
        pause_workflow_execution: api::PauseWorkflowExecutionRequest {
            namespace: namespace(), workflow_id: run.workflow_id.clone(), ..Default::default()
        };
        unpause_workflow_execution: api::UnpauseWorkflowExecutionRequest {
            namespace: namespace(), workflow_id: run.workflow_id.clone(), ..Default::default()
        };
        request_cancel_workflow_execution: api::RequestCancelWorkflowExecutionRequest {
            namespace: namespace(), workflow_execution: run.execution(), ..Default::default()
        };
        respond_workflow_task_failed: api::RespondWorkflowTaskFailedRequest {
            namespace: namespace(), task_token: run.workflow_token.clone(), ..Default::default()
        };
        respond_workflow_task_completed: RespondWorkflowTaskCompletedRequest {
            namespace: namespace(), task_token: run.workflow_token.clone(), ..Default::default()
        };
        reset_workflow_execution: api::ResetWorkflowExecutionRequest {
            namespace: namespace(), workflow_execution: run.execution(),
            workflow_task_finish_event_id: 4, request_id: "reset".into(), ..Default::default()
        };
        terminate_workflow_execution: api::TerminateWorkflowExecutionRequest {
            namespace: namespace(), workflow_execution: run.execution(), ..Default::default()
        };
        delete_workflow_execution: api::DeleteWorkflowExecutionRequest {
            namespace: namespace(), workflow_execution: run.execution(),
        };
    );
    // The only call here that isn't in the public service.
    calls.insert(
        0,
        (
            "describe_mutable_state",
            Box::pin(async move {
                node.admin
                    .describe_mutable_state(Request::new(DescribeMutableStateRequest {
                        namespace: "default".into(),
                        execution: run.execution(),
                        ..Default::default()
                    }))
                    .await
                    .map(drop)
            }),
        ),
    );
    calls
}

/// A worker's reply to a task goes on to the shard's owner when there is one.
fn forwarded(call: &str) -> bool {
    call.starts_with("respond_") || call.starts_with("record_")
}

/// Whether the call names its run by a task token, which holds no shard.
fn by_token(call: &str) -> bool {
    forwarded(call) && !call.ends_with("_by_id")
}

/// The call before this one in the table fails the workflow task it completes,
/// which the lane knows without a store call.
const ANSWERED_BY_LANE: &str = "respond_workflow_task_completed";

fn assert_lost(case: &str, answer: Result<(), Status>) {
    let status = answer.expect_err(case);
    assert_eq!(
        (status.code(), status.message()),
        (Code::Unavailable, LOST),
        "{case}"
    );
}

/// Drive one test body on paused time, inside the scope that store hooks need.
///
/// Unoptimized, a start and its first replies need almost the 2 MiB that a test
/// thread has, and these bodies nest them deeper.
fn run_paused<T: Send, F: Future<Output = T>>(test: impl FnOnce() -> F + Send) -> T {
    let drive = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap()
            .block_on(in_task(TaskKey::root("caller"), test()))
    };
    std::thread::scope(|scope| {
        std::thread::Builder::new()
            .stack_size(4 * 1024 * 1024)
            .spawn_scoped(scope, drive)
            .unwrap()
            .join()
            .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
    })
}

/// The token of an earlier release, which doesn't name its namespace.
fn without_namespace(token: &[u8]) -> Vec<u8> {
    let mut token: serde_json::Value = serde_json::from_slice(token).unwrap();
    token.as_object_mut().unwrap().remove("namespace_id");
    serde_json::to_vec(&token).unwrap()
}

fn snake_case(name: &str) -> String {
    name.chars().fold(String::new(), |mut snake, letter| {
        if letter.is_ascii_uppercase() && !snake.is_empty() {
            snake.push('_');
        }
        snake.push(letter.to_ascii_lowercase());
        snake
    })
}

/// Whether a request of this type can name a run, at any depth.
fn names_a_run(message: &MessageDescriptor, above: &mut Vec<String>) -> bool {
    // Neither a link nor a failure is what a call is about.
    if above.iter().any(|name| name == message.full_name())
        || [
            "temporal.api.common.v1.Link",
            "temporal.api.failure.v1.Failure",
        ]
        .contains(&message.full_name())
    {
        return false;
    }
    above.push(message.full_name().to_owned());
    let found = message.fields().any(|field| match field.kind() {
        Kind::Message(inner) => {
            inner.full_name() == "temporal.api.common.v1.WorkflowExecution"
                || names_a_run(&inner, above)
        }
        _ => matches!(field.name(), "workflow_id" | "task_token"),
    });
    above.pop();
    found
}

/// Calls whose request can name a run, but which the shard's owner alone needn't
/// serve, and why.
const EXCEPTIONS: [(&str, &str); 10] = [
    ("create_schedule", "names the workflow of later starts"),
    ("update_schedule", "names the workflow of later starts"),
    (
        "list_open_workflow_executions",
        "filters visibility records",
    ),
    (
        "list_closed_workflow_executions",
        "filters visibility records",
    ),
    (
        "start_batch_operation",
        "each run is checked as the batch reaches it",
    ),
    (
        "respond_query_task_completed",
        "names a task in this node's memory",
    ),
    (
        "respond_nexus_task_completed",
        "names a task in this node's memory",
    ),
    (
        "respond_nexus_task_failed",
        "names a task in this node's memory",
    ),
    ("trigger_workflow_rule", "not supported"),
    ("poll_workflow_execution_time_skipping", "not enabled"),
];

/// Every public call that can name a run is in the table or a named exception.
#[test]
fn every_call_that_names_a_run_is_covered() {
    let pool = DescriptorPool::decode(tokeira_proto::public::FILE_DESCRIPTOR_SET).unwrap();
    let service = pool
        .get_service_by_name("temporal.api.workflowservice.v1.WorkflowService")
        .unwrap();
    let mut public: BTreeSet<_> = service
        .methods()
        .filter(|method| names_a_run(&method.input(), &mut Vec::new()))
        .map(|method| snake_case(method.name()))
        .collect();
    // The administrative service's one call, which these descriptors don't have.
    public.insert("describe_mutable_state".into());
    let table: BTreeSet<String> = run_paused(|| async move {
        let fleet = Fleet::new(WORKFLOW, 1).await;
        calls_for(&fleet.first, &fleet.run)
            .into_iter()
            .map(|(call, _)| call.to_owned())
            .collect()
    });
    let excepted: BTreeSet<_> = EXCEPTIONS
        .iter()
        .map(|(call, _)| (*call).to_owned())
        .collect();
    assert!(table.is_disjoint(&excepted));
    assert_eq!(public, table.union(&excepted).cloned().collect());
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    // Feature: online-upgrades, Property 12: A node without the run's shard
    // answers every call for the run alike, and before it reads the run, except
    // a worker's reply that it can pass on to the owner.
    #[test]
    fn a_call_without_its_shard_is_refused_unread(
        workflow_id in "[a-z]{1,16}",
        shards in 1u32..=8,
        shard in prop::sample::select(vec![
            Shard::Elsewhere,
            Shard::Unpublished,
            Shard::Unrouted,
            Shard::RoutedHere,
            Shard::Held,
        ]),
        cold in any::<bool>(),
        earlier_token in any::<bool>(),
    ) {
        run_paused(|| async move {
            let mut fleet = Fleet::new(&workflow_id, shards).await;
            if earlier_token {
                fleet.run.activity_token = without_namespace(&fleet.run.activity_token);
                fleet.run.workflow_token = without_namespace(&fleet.run.workflow_token);
            }
            let node = if cold && shard != Shard::Held { &fleet.second } else { &fleet.first };
            fleet.place(shard, node).await;
            let before = fleet.store.snapshot().await.unwrap();
            for (call, answer) in calls_for(node, &fleet.run) {
                if shard == Shard::Elsewhere && forwarded(call) {
                    continue;
                }
                let case = format!("{call} {shard:?} cold={cold}");
                // A served call can wait for a worker that never comes.
                let answer = tokio::time::timeout(Duration::from_secs(60), answer).await;
                let seen = node.calls.take();
                if shard == Shard::Held {
                    if let Ok(Err(status)) = answer {
                        assert_ne!(status.message(), LOST, "{case}");
                    }
                    assert!(
                        call == ANSWERED_BY_LANE || !seen.is_empty(),
                        "{case} never reached the run"
                    );
                    continue;
                }
                assert_lost(&case, answer.expect(&case));
                if by_token(call) {
                    assert!(!seen.is_empty(), "{case}");
                    assert!(seen.iter().all(|read| read == "load_run_identity"), "{case} {seen:?}");
                    assert!(earlier_token || seen.len() == 1, "{case} {seen:?}");
                } else {
                    assert!(seen.is_empty(), "{case} {seen:?}");
                }
            }
            if shard != Shard::Held {
                assert_eq!(fleet.store.snapshot().await.unwrap(), before);
            }
        });
    }
}

#[test]
fn history_survives_a_patch_rollback_and_the_next_one_way_move() {
    tokio::task_local! {
        static CALLER: DataVersion;
    }
    of_simulated_processes(|| CALLER.try_with(|version| *version).ok());
    run_paused(|| async move {
        for candidate in [DATA_VERSION, DataVersion(DATA_VERSION.0 + 1)] {
            let fleet = Fleet::new(WORKFLOW, 1).await;
            fleet.store.make_store_of(DATA_VERSION).await;
            let request = || {
                Request::new(api::GetWorkflowExecutionHistoryRequest {
                    namespace: "default".into(),
                    execution: fleet.run.execution(),
                    ..Default::default()
                })
            };
            let history = fleet
                .first
                .grpc
                .get_workflow_execution_history(request())
                .await
                .unwrap()
                .into_inner()
                .history
                .unwrap();
            assert!(!history.events.is_empty());
            fleet.first.runtime.relinquish_shard(fleet.run.home).await;
            fleet
                .store
                .relinquish_bundle(fleet.run.home, OWNER.into(), fleet.epoch)
                .await
                .unwrap();
            CALLER
                .scope(candidate, async {
                    fleet.store.prepare_to_take().await.unwrap();
                    let epoch = fleet
                        .second
                        .runtime
                        .acquire_shard(fleet.run.home)
                        .await
                        .unwrap();
                    let read = fleet
                        .second
                        .grpc
                        .get_workflow_execution_history(request())
                        .await
                        .unwrap()
                        .into_inner()
                        .history
                        .unwrap();
                    assert_eq!(read, history);
                    fleet.second.runtime.relinquish_shard(fleet.run.home).await;
                    fleet
                        .store
                        .relinquish_bundle(fleet.run.home, NEXT_OWNER.into(), epoch)
                        .await
                        .unwrap();
                })
                .await;
            // The returning node must actually recover the run. A route or
            // an idle lease alone says nothing about its ability to serve.
            let taken = fleet.first.runtime.acquire_shard(fleet.run.home).await;
            if candidate == DATA_VERSION {
                assert!(taken.unwrap().0 > fleet.epoch.0);
                let read = fleet
                    .first
                    .grpc
                    .get_workflow_execution_history(request())
                    .await
                    .unwrap()
                    .into_inner()
                    .history
                    .unwrap();
                assert_eq!(read, history);
            } else {
                assert!(taken.is_err());
                assert_lost(
                    "returning owner",
                    fleet
                        .first
                        .grpc
                        .get_workflow_execution_history(request())
                        .await
                        .map(|_| ()),
                );
            }
        }
    });
}

#[test]
fn forwarding_reads_only_the_identity_needed_for_the_route() {
    run_paused(|| async move {
        for shape in ["current", "0.9.1", "legacy"] {
            let mut fleet = Fleet::new(WORKFLOW, 2).await;
            if shape != "current" {
                // The 0.9.1 envelope has the namespace but lacks both execution
                // names (crates/tokeira-edge/src/task_token.rs:12-33 @ v0.9.1).
                let mut token: serde_json::Value =
                    serde_json::from_slice(&fleet.run.workflow_token).unwrap();
                let fields = token.as_object_mut().unwrap();
                fields.remove("workflow_id");
                fields.remove("run_id");
                fleet.run.workflow_token = serde_json::to_vec(&token).unwrap();
            }
            if shape == "legacy" {
                fleet.run.activity_token = without_namespace(&fleet.run.activity_token);
                fleet.run.workflow_token = without_namespace(&fleet.run.workflow_token);
            }
            let node = &mut fleet.second;
            let dialed = Arc::new(Notify::new());
            let peer = dialed.clone();
            // Refuse at the transport so the real handler has to choose a remote
            // owner and send the reply. An owner's reads cannot enter this count.
            node.grpc = node
                .grpc
                .clone()
                .with_peer_connector(Arc::new(move |endpoint| {
                    let peer = peer.clone();
                    endpoint.connect_with_connector_lazy(tower::service_fn(move |_| {
                        peer.notify_one();
                        std::future::ready(Err::<hyper::upgrade::Upgraded, _>(
                            std::io::Error::from(std::io::ErrorKind::ConnectionRefused),
                        ))
                    }))
                }));
            let node = &fleet.second;
            fleet.place(Shard::Elsewhere, node).await;
            for (call, answer) in calls_for(node, &fleet.run) {
                if !forwarded(call) {
                    continue;
                }
                let case = format!("{call} token={shape}");
                answer.await.expect_err(&case);
                tokio::time::timeout(Duration::ZERO, dialed.notified())
                    .await
                    .expect(&case);
                let reads = node.calls.take();
                assert_eq!(
                    reads,
                    vec!["load_run_identity"; usize::from(by_token(call))],
                    "{case}"
                );
            }
        }
    });
}

/// A denied caller can't tell where a run lives, or that it exists.
#[test]
fn a_denied_caller_gets_one_answer_wherever_the_shard_is() {
    run_paused(|| async move {
        for shard in [
            Shard::Elsewhere,
            Shard::Unpublished,
            Shard::Unrouted,
            Shard::RoutedHere,
            Shard::Held,
        ] {
            let fleet = Fleet::new(WORKFLOW, 4).await;
            let node = &fleet.first;
            fleet.place(shard, node).await;
            node.policy.set(Mode::Deny);
            for (call, answer) in calls_for(node, &fleet.run) {
                let case = format!("{call} {shard:?}");
                let status = answer.await.expect_err(&case);
                assert_eq!(
                    (status.code(), status.message()),
                    (Code::PermissionDenied, DENIED),
                    "{case}"
                );
                let seen = node.calls.take();
                assert!(seen.is_empty(), "{case} {seen:?}");
            }
        }
    });
}

/// A process running alone owns every shard, without a route and without a read
/// to find out.
#[test]
fn a_process_running_alone_serves_every_call() {
    run_paused(|| async move {
        let store = Arc::new(InMemoryStore::with_shard_count(4));
        let node = Node::new(&store, OWNER, 4, None).await;
        let run = Run::seed(&node, &store, WORKFLOW, 4).await;
        node.calls.take();
        for (call, answer) in calls_for(&node, &run) {
            let answer = tokio::time::timeout(Duration::from_secs(60), answer).await;
            if let Ok(Err(status)) = answer {
                assert_ne!(status.message(), LOST, "{call}");
            }
            let seen = node.calls.take();
            assert!(
                call == ANSWERED_BY_LANE || !seen.is_empty(),
                "{call} never reached the run"
            );
            assert!(
                !seen.contains(&"load_run_identity".to_owned()),
                "{call} {seen:?}"
            );
        }
    });
}

/// The shard leaves after the edge has checked it. The runtime refuses the call,
/// and the caller gets the same answer as from the edge.
#[test]
fn a_shard_lost_after_the_check_gets_the_same_answer() {
    run_paused(|| async move {
        for name in [
            "signal_workflow_execution",
            "terminate_workflow_execution",
            "record_activity_task_heartbeat_by_id",
            "respond_activity_task_completed_by_id",
            "respond_activity_task_failed_by_id",
            "respond_activity_task_canceled_by_id",
        ] {
            let fleet = Fleet::new(WORKFLOW, 4).await;
            let node = &fleet.first;
            let before = fleet.store.snapshot().await.unwrap();
            *node.calls.stop_at.lock().unwrap() = Some(&RESOLUTIONS);
            let (_, mut answer) = calls_for(node, &fleet.run)
                .into_iter()
                .find(|(call, _)| *call == name)
                .unwrap();
            tokio::select! {
                answer = &mut answer => panic!("{name} never looked its run up: {answer:?}"),
                () = node.calls.stopped.notified() => {}
            }
            node.runtime.relinquish_shard(fleet.run.home).await;
            node.calls.resume.notify_one();
            assert_lost(name, answer.await);
            assert_eq!(fleet.store.snapshot().await.unwrap(), before, "{name}");
        }
    });
}

/// Another node takes the lease while this one still believes that it holds the
/// shard. Every check passes, and storage refuses the commit.
#[test]
fn a_commit_refused_by_the_lease_gets_the_same_answer() {
    run_paused(|| async move {
        for name in [
            "signal_workflow_execution",
            "respond_activity_task_completed",
            "respond_activity_task_completed_by_id",
            "respond_workflow_task_completed",
        ] {
            let fleet = Fleet::new(WORKFLOW, 4).await;
            fleet.take_lease(NEXT_OWNER).await;
            let before = fleet.store.snapshot().await.unwrap();
            let (_, answer) = calls_for(&fleet.first, &fleet.run)
                .into_iter()
                .find(|(call, _)| *call == name)
                .unwrap();
            assert_lost(name, answer.await);
            assert_eq!(fleet.store.snapshot().await.unwrap(), before, "{name}");
        }
    });
}

/// Known state versions, including the two development envelopes classified as damage.
const STATE_PREFIX: u32 = 0x54_4B57;
const STATE_VERSIONS: [u8; 6] = [0x32, 0x33, 0x34, 0x35, 0x36, 0x53];

/// Seven bits to a byte, the lowest first, as every stored word is written.
fn stored_word(mut word: u32) -> Vec<u8> {
    let mut bytes = Vec::new();
    while word > 0x7f {
        bytes.push(word as u8 | 0x80);
        word >>= 7;
    }
    bytes.push(word as u8);
    bytes
}

#[test]
fn development_envelopes_and_damaged_bodies_get_the_history_answer() {
    let key = RunKey::new();
    for version in [0x35, 0x36, 0x34] {
        let blob = stored_word((STATE_PREFIX << 8) | version);
        let error = codec::decode_workflow_state(key, &blob).unwrap_err();
        let status = Status::from(tokeira_edge::EdgeError::from(error));
        assert_eq!(
            (status.code(), status.message()),
            (Code::Unavailable, "internal history service error")
        );
    }
    let mut history = codec::encode_history_events(&[]).unwrap();
    history.push(0xff);
    let error = codec::decode_history_events(key, &history).unwrap_err();
    let status = Status::from(tokeira_edge::EdgeError::from(error));
    assert_eq!(
        (status.code(), status.message()),
        (Code::Unavailable, "internal history service error")
    );
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    // Feature: online-upgrades, Property 12: Later and damaged forms are
    // retryable with distinct public messages and neither permits a write.
    #[test]
    fn later_and_damaged_state_give_distinct_retryable_answers(
        later in prop::option::of((
            any::<u8>().prop_filter("unknown state version", |v| !STATE_VERSIONS.contains(v)),
            any::<u8>().prop_filter("unknown history version", |v| ![0x32, 0x33, 0x42].contains(v)),
        )),
        damaged in prop::collection::vec(any::<u8>(), 0..64),
        keeps_body in any::<bool>(),
        names_another_run in any::<bool>(),
    ) {
        run_paused(|| async move {
            let fleet = Fleet::new(WORKFLOW, 2).await;
            fleet.hand_over().await;
            let node = &fleet.second;
            let state = match fleet.store.load_run(fleet.run.key).await.unwrap() {
                LoadedRun::Existing(state) => state,
                LoadedRun::Absent => panic!("the seeded run"),
            };
            let blob = match later {
                Some((version, _)) => {
                    let mut blob = stored_word(STATE_PREFIX << 8 | u32::from(version));
                    if keeps_body {
                        blob.extend(&codec::encode_workflow_state(&state).unwrap()[5..]);
                    } else {
                        blob.extend(&damaged);
                    }
                    blob
                }
                // It decodes, but says that it isn't the state of this run.
                None if names_another_run => {
                    let mut another = state.clone();
                    another.run_key = RunKey::new();
                    codec::encode_workflow_state(&another).unwrap()
                }
                None => damaged.clone(),
            };
            let history = later.map_or_else(|| damaged.clone(), |(_, version)| {
                stored_word(0x544B_4800 | u32::from(version))
            });
            let readable = codec::encode_workflow_state(&state).unwrap();
            let mut truncated = readable.clone();
            truncated.push(0xff);
            let error = codec::decode_workflow_state(fleet.run.key, &truncated).unwrap_err();
            let status = Status::from(tokeira_edge::EdgeError::from(error));
            assert_eq!((status.code(), status.message()), (Code::Unavailable, "internal history service error"));
            let before = fleet.store.snapshot().await.unwrap();
            for (call, answer) in calls_for(node, &fleet.run) {
                // History has its own envelope. Let reverse history read the
                // last event ID from hot state so both directions reach it.
                if matches!(call, "get_workflow_execution_history" | "get_workflow_execution_history_reverse") {
                    fleet.store.replace_state_blob(fleet.run.key, readable.clone()).await;
                    fleet.store.replace_history_blob(fleet.run.key, history.clone()).await;
                } else {
                    fleet.store.replace_state_blob(fleet.run.key, blob.clone()).await;
                }
                let status = answer.await.expect_err(call);
                if later.is_some() {
                    assert_eq!(
                        (status.code(), status.message()),
                        (Code::Unavailable, UNREADABLE),
                        "{call}"
                    );
                } else {
                    assert_eq!((status.code(), status.message()), (Code::Unavailable, "internal history service error"), "{call}");
                }
                let key = fleet.run.key.0.to_string();
                for secret in [&*key, &*fleet.run.run_id, ELSEWHERE, "127.0.0.1", NEXT_OWNER] {
                    assert!(!status.message().contains(secret), "{call} {status:?}");
                }
            }
            assert_eq!(fleet.store.snapshot().await.unwrap(), before);
        });
    }
}

/// A worker can still poll the healthy run after a shard changes hands,
/// even when the same queue has runs that need a newer node or repair.
#[test]
fn a_takeover_passes_over_an_unreadable_run() {
    run_paused(|| async move {
        let fleet = Fleet::new(WORKFLOW, 1).await;
        for (workflow_id, replacement) in [
            ("damaged", Some(Vec::new())),
            ("later", Some(stored_word(STATE_PREFIX << 8 | 0x39))),
            ("readable", None),
        ] {
            fleet
                .first
                .grpc
                .start_workflow_execution(Request::new(start_request(workflow_id)))
                .await
                .unwrap();
            let run = fleet
                .store
                .find_latest_run(DEFAULT_NAMESPACE_ID, &WorkflowId(workflow_id.into()))
                .await
                .unwrap()
                .unwrap();
            if let Some(bytes) = replacement {
                fleet.store.replace_state_blob(run, bytes).await;
            }
        }
        fleet.hand_over().await;
        let node = &fleet.second;
        let mut discovery = node.runtime.manual_passes().discovery;
        let discover = async {
            for _ in 0..10 {
                discovery.run_once().await;
                discovery.join_in_flight().await;
                tokio::time::advance(discovery.bounds().fallback).await;
            }
        };
        let poll = node
            .grpc
            .poll_workflow_task_queue(worker_poll(PollWorkflowTaskQueueRequest {
                namespace: "default".into(),
                task_queue: queue(),
                identity: "worker".into(),
                ..Default::default()
            }));
        let task = tokio::select! {
            task = poll => task.unwrap().into_inner(),
            () = discover => panic!("no pass offered the readable run"),
        };
        assert_eq!(
            task.workflow_execution.unwrap().workflow_id,
            "readable".to_owned()
        );
    });
}
