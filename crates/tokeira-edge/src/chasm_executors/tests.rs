//! Executor integration tests with durable in-memory roots and a recording client.

mod namespace;
mod reuse;
mod sending;

use super::*;
use crate::{chasm_activity::ActivityBridge, namespace_cache::ResolvedNamespace};
use std::{
    collections::BTreeMap,
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicI64, Ordering},
    },
};
use tokeira_chasm::{
    Component, Context, ContextMetadata, EngineComponent, FieldRegistry, Library, Lifecycle,
    LifecycleState, MutableContext, Registry, RootComponent, SearchAttributeProvider,
    SearchAttributes as ComponentSearchAttributes, SideEffectTaskHandler, TaskKind, TaskValidity,
    TerminateReason, VisibilityContributor, VisibilitySnapshot,
};
use tokeira_chasm_activity::{ActivityEvent, ActivityExecution, ActivityLibrary};
use tokeira_projection::{
    InMemoryVisibilityStore, VisibilityQueryService,
    store::VisibilityStore,
    types::SearchAttrType,
    visibility_api::{
        CountActivityExecutionsRequest, CountActivityExecutionsResponse,
        CountWorkflowExecutionsRequest, CountWorkflowExecutionsResponse,
        ListActivityExecutionsRequest, ListActivityExecutionsResponse,
        ListWorkflowExecutionsRequest, ListWorkflowExecutionsResponse,
    },
};
use tokeira_runtime::{
    RuntimeShutdownHandle,
    chasm::{
        CollectingVisibilitySink, DispatchMultiplexer, OutboxRebuildScanner, RebuildStats,
        TypedEngine,
    },
};
use tokeira_storage::{ChasmNodeRepository, InMemoryChasmNodeStore};

const SEC: i64 = 1_000_000_000;
const NAMESPACE: &str = "00000000-0000-0000-0000-000000000001";

#[derive(Clone, PartialEq, prost::Message)]
struct ParentData {
    #[prost(bytes = "vec", repeated, tag = "1")]
    outcomes: Vec<Vec<u8>>,
    #[prost(bool, tag = "2")]
    reject: bool,
}
struct Parent {
    data: ParentData,
    metadata: ContextMetadata,
}
impl Component for Parent {
    type Data = ParentData;
    const FQN: &'static str = "executor_test.parent";
    fn fields(&self) -> FieldRegistry<'_> {
        FieldRegistry::new(&[])
    }
}
impl Lifecycle for Parent {
    fn lifecycle_state(&self, _: &dyn Context) -> LifecycleState {
        LifecycleState::Running
    }
}
impl RootComponent for Parent {
    fn terminate(
        &mut self,
        _: &mut dyn MutableContext,
        _: &TerminateReason,
    ) -> Result<(), ChasmError> {
        Ok(())
    }
    fn context_metadata(&self) -> &ContextMetadata {
        &self.metadata
    }
}
impl EngineComponent for Parent {
    fn from_data(data: ParentData) -> Self {
        Self {
            data,
            metadata: ContextMetadata::default(),
        }
    }
    fn into_data(self) -> ParentData {
        self.data
    }
}
impl SearchAttributeProvider for Parent {
    fn search_attributes(&self) -> ComponentSearchAttributes {
        Vec::new()
    }
}
impl VisibilityContributor for Parent {
    fn visibility_snapshot(&self) -> Option<VisibilitySnapshot> {
        None
    }
}
struct ParentHandler;
impl SideEffectTaskHandler for ParentHandler {
    type Component = Parent;
    type Task = StartActivityTask;
    fn validate(&self, _: &Parent, _: &StartActivityTask, _: &dyn Context) -> TaskValidity {
        TaskValidity::Valid
    }
    fn on_outcome(
        &self,
        component: &mut Parent,
        _: &StartActivityTask,
        outcome: &TaskOutcome,
        _: &mut dyn MutableContext,
    ) -> Result<(), ChasmError> {
        if component.data.reject {
            return Err(ChasmError::Validation("target rejected outcome".into()));
        }
        component
            .data
            .outcomes
            .push(serde_json::to_vec(outcome).unwrap());
        Ok(())
    }
}

struct NamespaceFixture {
    result: Option<ResolvedNamespace>,
    error: bool,
}
#[async_trait]
impl NamespaceCache for NamespaceFixture {
    async fn get(&self, _: &str) -> anyhow::Result<Option<ResolvedNamespace>> {
        Ok(self.result.clone())
    }
    async fn get_by_id(&self, _: &str) -> anyhow::Result<Option<ResolvedNamespace>> {
        anyhow::ensure!(!self.error, "transient namespace cache failure");
        Ok(self.result.clone())
    }
    async fn list_all(&self) -> anyhow::Result<Vec<ResolvedNamespace>> {
        Ok(self.result.iter().cloned().collect())
    }
    async fn insert(&self, _: ResolvedNamespace) -> anyhow::Result<()> {
        unreachable!()
    }
}

#[derive(Clone, Debug)]
struct Call {
    url: String,
    token: String,
    completion: NexusCompletion,
    header: BTreeMap<String, String>,
    links: Vec<tokeira_kernel::Link>,
    start_time: Option<time::OffsetDateTime>,
    close_time: Option<time::OffsetDateTime>,
}

/// The failure that a caller reads in `body`.
fn cause(body: &[u8]) -> Failure {
    let admitted = tokeira_runtime::admit_nexus_completion_failure(body).unwrap();
    tokeira_runtime::nexus_completion_cause(&admitted, false).unwrap()
}
#[derive(Default)]
struct Client {
    calls: Mutex<Vec<Call>>,
    outcome: Mutex<Option<CompletionDeliveryOutcome>>,
    preflight_error: bool,
    /// Whether [`SILENT`] takes every call and never answers.
    silent: AtomicBool,
    spoke: Notify,
}
impl Client {
    /// Let [`SILENT`] answer every call, those it has already taken included.
    fn speak(&self) {
        self.silent.store(false, Ordering::SeqCst);
        self.spoke.notify_waiters();
    }
}
const SILENT: &str = "http://silent.example/callback";
#[async_trait]
impl NexusCompletionClient for Client {
    async fn complete_operation(
        &self,
        url: &str,
        token: &str,
        operation_token: &str,
        completion: NexusCompletion,
        links: &[tokeira_kernel::Link],
    ) -> anyhow::Result<CompletionDeliveryOutcome> {
        let context = CompletionContext {
            header: &BTreeMap::new(),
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
        _: &str,
        completion: NexusCompletion,
        context: &CompletionContext<'_>,
    ) -> anyhow::Result<CompletionDeliveryOutcome> {
        self.calls.lock().unwrap().push(Call {
            url: url.into(),
            token: token.into(),
            completion,
            header: context.header.clone(),
            links: context.links.into(),
            start_time: context.start_time,
            close_time: context.close_time,
        });
        anyhow::ensure!(!self.preflight_error, "preflight failure");
        let spoke = self.spoke.notified();
        if url == SILENT && self.silent.load(Ordering::SeqCst) {
            spoke.await;
        }
        Ok(self
            .outcome
            .lock()
            .unwrap()
            .clone()
            .unwrap_or(CompletionDeliveryOutcome::Delivered))
    }
}

struct Fixture {
    store: Arc<dyn ChasmNodeRepository>,
    engine: Arc<ChasmEngine>,
    mux: Arc<DispatchMultiplexer>,
    bridge: Arc<ActivityBridge>,
    clock: Arc<AtomicI64>,
    client: Arc<Client>,
    tasks: RuntimeShutdownHandle,
    scan: Arc<Notify>,
    deliver: DeliverCallbackExecutor,
}
impl Fixture {
    fn new(
        namespace: Option<ResolvedNamespace>,
        cache_error: bool,
        config: NexusCompletionRuntimeConfig,
    ) -> Self {
        let clock = Arc::new(AtomicI64::new(100 * SEC));
        let store = Arc::new(InMemoryChasmNodeStore::new());
        Self::on(store, clock, namespace, cache_error, config)
    }

    /// The node that comes after this one, on the same store.
    fn successor(&self) -> Self {
        let (store, clock) = (self.store.clone(), self.clock.clone());
        let next = Self::on(store, clock, None, false, Default::default());
        next.delivers();
        next
    }

    /// A node that delivers what its commits stage.
    fn delivering() -> Self {
        let fixture = Self::new(None, false, Default::default());
        fixture.delivers();
        fixture
    }

    fn on(
        store: Arc<dyn ChasmNodeRepository>,
        clock: Arc<AtomicI64>,
        namespace: Option<ResolvedNamespace>,
        cache_error: bool,
        config: NexusCompletionRuntimeConfig,
    ) -> Self {
        let mut registry = Registry::builder();
        ActivityLibrary::register(&mut registry).unwrap();
        registry
            .register_root::<Parent>("executor_test")
            .unwrap()
            .register_side_effect_task("executor_test", ParentHandler)
            .unwrap();
        let mux = Arc::new(DispatchMultiplexer::default());
        let now = clock.clone();
        let now: Arc<dyn Fn() -> i64 + Send + Sync> = Arc::new(move || now.load(Ordering::SeqCst));
        let engine = Arc::new(
            ChasmEngine::new(
                store.clone(),
                Arc::new(registry.build()),
                mux.clone(),
                Arc::new(CollectingVisibilitySink::default()),
            )
            .with_clock(now.clone()),
        );
        let (tasks, scan) = (RuntimeShutdownHandle::new(), Arc::<Notify>::default());
        let sender = CallbackSender::new(tasks.clone(), scan.clone(), now);
        let dispatch = Arc::new(ActivityDispatchExecutor::new(
            Arc::downgrade(&engine),
            Arc::new(ActivityDispatchQueue::new()),
        ));
        mux.register(dispatch.clone()).unwrap();
        let bridge = ActivityBridge::new(
            engine.clone(),
            ActivityConfig {
                enable_standalone: true,
                enable_callbacks: true,
                ..Default::default()
            },
            1000,
        )
        .with_dispatch_executor(dispatch)
        .with_callback_sender(sender.clone());
        let client = Arc::new(Client {
            silent: AtomicBool::new(true),
            ..Default::default()
        });
        let deliver = DeliverCallbackExecutor::new(
            Arc::downgrade(&engine),
            client.clone(),
            config,
            Arc::new(NamespaceFixture {
                result: namespace,
                error: cache_error,
            }),
            sender,
        );
        Self {
            store,
            engine,
            mux,
            bridge: Arc::new(bridge),
            clock,
            client,
            tasks,
            scan,
            deliver,
        }
    }

    /// Deliver what the commits from now on stage.
    fn delivers(&self) {
        self.mux.register(Arc::new(self.deliver.clone())).unwrap();
    }

    /// Execute a callback's task and wait for the end of its attempt.
    async fn deliver(&self, key: &ExecutionKey, task: &ScheduledTask) {
        self.deliver.execute(key, task).await.unwrap();
        self.sent().await;
    }

    /// Wait until the sender has nothing left. Its receivers have to answer.
    async fn sent(&self) {
        while self.tasks.remaining_tasks() > 0 {
            tokio::task::yield_now().await;
        }
    }

    /// Let the sender go as far as it gets without time passing.
    async fn let_it_send(&self) {
        for _ in 0..10_000 {
            tokio::task::yield_now().await;
        }
    }

    /// Scan the outboxes, as a start and every thirty seconds.
    async fn rebuild(&self) -> RebuildStats {
        OutboxRebuildScanner::new(self.store.clone(), self.engine.clone(), self.mux.clone())
            .rebuild_once()
            .await
            .unwrap()
    }

    fn calls(&self) -> usize {
        self.client.calls.lock().unwrap().len()
    }
    async fn parent(
        &self,
        request: StartActivityTask,
        reject: bool,
    ) -> (ExecutionKey, ScheduledTask) {
        self.parent_in(NAMESPACE, request, reject).await
    }
    async fn parent_in(
        &self,
        namespace: &str,
        request: StartActivityTask,
        reject: bool,
    ) -> (ExecutionKey, ScheduledTask) {
        let key = ExecutionKey::new(namespace, "parent", "parent-run");
        TypedEngine::<Parent>::new(self.engine.clone())
            .start_with(
                key.clone(),
                ParentData {
                    reject,
                    ..Default::default()
                },
                None,
                BusinessIdPolicy::default(),
                |_, ctx| {
                    ctx.add_task(
                        TaskKind::SideEffect,
                        task_type_id_for_fqn(StartActivityTask::FQN),
                        Task::encode(&request)?,
                        None,
                    )
                },
            )
            .await
            .unwrap();
        let task = self
            .engine
            .root_node(&key)
            .await
            .unwrap()
            .unwrap()
            .metadata
            .outbox
            .side_effect_tasks[0]
            .clone();
        (key, task)
    }
    async fn schedule_attempt(&self, start_delay_nanos: Option<i64>) -> ExecutionKey {
        let key = ExecutionKey::new(NAMESPACE, "activity", "run");
        TypedEngine::<ActivityExecution>::new(self.engine.clone())
            .start_with(
                key.clone(),
                ActivityState {
                    activity_id: "activity".into(),
                    task_queue: "queue".into(),
                    start_delay_nanos,
                    maximum_attempts: 1,
                    ..Default::default()
                },
                None,
                BusinessIdPolicy::default(),
                |component, ctx| component.apply(ActivityEvent::Scheduled, ctx),
            )
            .await
            .unwrap();
        key
    }

    async fn state(&self, key: &ExecutionKey) -> ActivityState {
        ActivityState::decode(
            self.engine
                .read_component(key)
                .await
                .unwrap()
                .data
                .unwrap()
                .as_slice(),
        )
        .unwrap()
    }
    /// A started activity that a Nexus caller waits for.
    async fn awaited_activity(&self) -> ExecutionKey {
        self.awaited_activity_at("activity", "temporal://system")
            .await
    }

    async fn awaited_activity_at(&self, id: &str, url: &str) -> ExecutionKey {
        let key = self.awaited_run(id, "run", url).await;
        self.bridge
            .record_started(key.clone(), self.engine.now(), "worker".into())
            .await
            .unwrap();
        key
    }

    /// A run that no worker has yet and that a Nexus caller at `url` waits for.
    async fn awaited_run(&self, id: &str, run: &str, url: &str) -> ExecutionKey {
        let key = ExecutionKey::new(NAMESPACE, id, run);
        let data = ActivityState {
            activity_id: id.into(),
            task_queue: "queue".into(),
            start_to_close_nanos: SEC,
            maximum_attempts: 1,
            ..Default::default()
        };
        TypedEngine::<ActivityExecution>::new(self.engine.clone())
            .start_with(
                key.clone(),
                data,
                None,
                BusinessIdPolicy::default(),
                |component, ctx| {
                    component.apply(
                        ActivityEvent::CallbacksAttached {
                            request_id: "attach".into(),
                            callbacks: vec![CallbackSpec {
                                target: CallbackTarget::Nexus {
                                    url: url.into(),
                                    header: BTreeMap::from([(
                                        "TeMpOrAl-CaLlBaCk-ToKeN".into(),
                                        "TOKEN".into(),
                                    )]),
                                },
                                links: vec![
                                    tokeira_proto::common::Link {
                                        variant: Some(
                                            tokeira_proto::common::link::Variant::BatchJob(
                                                tokeira_proto::common::link::BatchJob {
                                                    job_id: "job".into(),
                                                },
                                            ),
                                        ),
                                    }
                                    .encode_to_vec(),
                                ],
                            }],
                            max_callbacks: 2,
                        },
                        ctx,
                    )?;
                    component.apply(ActivityEvent::Scheduled, ctx)
                },
            )
            .await
            .unwrap();
        key
    }
    async fn ready_callback(&self) -> (ExecutionKey, ScheduledTask) {
        let key = self.awaited_activity().await;
        let results = tokeira_proto::common::Payloads {
            payloads: vec![
                tokeira_proto::common::Payload {
                    data: vec![1],
                    ..Default::default()
                },
                tokeira_proto::common::Payload {
                    data: vec![2],
                    ..Default::default()
                },
            ],
        }
        .encode_to_vec();
        self.bridge
            .record_completed(key.clone(), results, "worker".into())
            .await
            .unwrap();
        let task = self
            .engine
            .root_node(&key)
            .await
            .unwrap()
            .unwrap()
            .metadata
            .outbox
            .side_effect_tasks
            .into_iter()
            .find(|task| task.task_type_id == DELIVER_CALLBACK_TASK_ID)
            .unwrap();
        (key, task)
    }
}

#[tokio::test]
async fn repeated_dispatch_skips_component_read_until_forgotten() {
    let fixture = Fixture::new(None, false, Default::default());
    let key = fixture.schedule_attempt(Some(60 * SEC)).await;
    let executor = ActivityDispatchExecutor::new(
        Arc::downgrade(&fixture.engine),
        Arc::new(ActivityDispatchQueue::new()),
    );
    let root = fixture.engine.root_node(&key).await.unwrap().unwrap();
    let mut task = root.metadata.outbox.side_effect_tasks[0].clone();
    executor.execute(&key, &task).await.unwrap();
    executor.execute(&key, &task).await.unwrap();
    assert_eq!(executor.component_reads.load(Ordering::Relaxed), 1);
    assert_eq!(executor.queue().snapshot().len(), 1);

    let mut next = DispatchTask::decode(&task.payload).unwrap();
    next.stamp += 1;
    task.payload = next.encode().unwrap();
    executor.execute(&key, &task).await.unwrap();
    assert_eq!(executor.component_reads.load(Ordering::Relaxed), 2);
    executor.queue().forget(&key);
    executor.execute(&key, &task).await.unwrap();
    assert_eq!(executor.component_reads.load(Ordering::Relaxed), 3);
}

#[tokio::test]
async fn missing_worker_failure_reaches_nexus_completion() {
    let fixture = Fixture::new(None, false, Default::default());
    let key = fixture.schedule_attempt(None).await;
    fixture
        .bridge
        .record_started(key.clone(), 100 * SEC, "worker".into())
        .await
        .unwrap();
    fixture
        .bridge
        .record_failed(
            key.clone(),
            String::new(),
            Vec::new(),
            Vec::new(),
            "worker".into(),
        )
        .await
        .unwrap();
    let state = fixture.state(&key).await;
    let NexusCompletion::Failed(body) = activity_completion(&state, "", false).unwrap() else {
        panic!("expected failed Nexus completion");
    };
    assert_eq!(
        String::from_utf8(body).unwrap(),
        r#"{"message":"activity task failed without failure details","metadata":{"type":"temporal.api.failure.v1.Failure"},"details":{}}"#
    );
}

/// An activity's callback can reach a node of 0.9.1 for as long as a workflow's can.
#[tokio::test]
async fn an_activitys_failure_goes_out_for_0_9_1_too_until_the_upgrade_is_over() {
    let runtime = tokeira_runtime::TokeiraRuntime::new_with_config(
        Arc::new(tokeira_storage::InMemoryStore::default()),
        tokeira_runtime::RuntimeConfig::default(),
    );
    for unfinished in [true, false] {
        for url in ["temporal://system", "https://callbacks.example/callback"] {
            runtime
                .unmoved_shards()
                .set(unfinished.then(Default::default));
            let mut fixture = Fixture::new(None, false, Default::default());
            fixture.deliver = fixture
                .deliver
                .hold_own_like(runtime.completion_callback_tracking(), Default::default());
            fixture.delivers();
            let key = fixture.awaited_activity_at("activity", url).await;
            let (reason, id, who) = ("stop".into(), "first".into(), "operator".into());
            fixture
                .bridge
                .terminate(key.clone(), reason, id, who)
                .await
                .unwrap();
            fixture.sent().await;
            let state = fixture.state(&key).await;
            let sent = fixture.client.calls.lock().unwrap()[0].completion.clone();
            let completion = |unfinished| activity_completion(&state, url, unfinished).unwrap();
            assert_eq!(sent, completion(unfinished), "{url}");
            assert_ne!(sent, completion(!unfinished), "{url}");
        }
    }
}

#[tokio::test]
async fn nested_callback_delivery_keeps_the_committed_retry_timer() {
    let fixture = Fixture::new(None, false, Default::default());
    let (key, task) = fixture.ready_callback().await;
    *fixture.client.outcome.lock().unwrap() = Some(CompletionDeliveryOutcome::RetryableError {
        detail: "later".into(),
    });
    fixture.deliver(&key, &task).await;
    let due = fixture.state(&key).await.callbacks[0].next_attempt_time_nanos;
    fixture.clock.store(due, Ordering::SeqCst);
    fixture.delivers();
    fixture.bridge.evaluate_timeouts(&key, due).await.unwrap();
    fixture.sent().await;
    let state = fixture.state(&key).await;
    assert_eq!(state.callbacks[0].state(), CallbackState::BackingOff);
    assert_eq!(
        fixture.engine.armed_timer(&key),
        Some(state.callbacks[0].next_attempt_time_nanos)
    );
    assert_eq!(fixture.client.calls.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn nexus_resolved_namespace_preserves_backlink_headers_and_first_payload() {
    let fixture = Fixture::new(
        Some(ResolvedNamespace::active("public-name")),
        false,
        Default::default(),
    );
    let (key, task) = fixture.ready_callback().await;
    fixture.deliver(&key, &task).await;
    fixture.deliver(&key, &task).await;
    let state = fixture.state(&key).await;
    assert_eq!(state.callbacks[0].links.len(), 1);
    {
        let calls = fixture.client.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].token, "TOKEN");
        assert!(calls[0].url.starts_with("http://127.0.0.1:7253"));
        assert_eq!(
            calls[0].links[0],
            tokeira_kernel::Link::Activity {
                namespace: "public-name".into(),
                activity_id: "activity".into(),
                run_id: "run".into()
            }
        );
        assert_eq!(calls[0].links.len(), 1);
        assert_eq!(
            calls[0].start_time.unwrap().unix_timestamp_nanos(),
            i128::from(state.scheduled_time_nanos)
        );
        assert_eq!(
            calls[0].close_time.unwrap().unix_timestamp_nanos(),
            i128::from(state.close_time_nanos)
        );
        let Some(activity_callback::Target::Nexus(target)) = &state.callbacks[0].target else {
            panic!("a Nexus callback")
        };
        assert_eq!(calls[0].header, target.header);
        assert_eq!(
            calls[0].completion,
            NexusCompletion::Succeeded(tokeira_types::Payloads(vec![payload_to_domain(
                &tokeira_proto::common::Payload {
                    data: vec![1],
                    ..Default::default()
                }
            )]))
        );
    }
    assert_eq!(
        fixture.state(&key).await.callbacks[0].state(),
        CallbackState::Succeeded
    );
}

#[tokio::test]
async fn nexus_missing_or_tombstoned_namespace_delivers_without_backlink() {
    let mut deleted = ResolvedNamespace::active("deleted");
    deleted.state = crate::namespace_cache::NamespaceState::Deleted;
    for namespace in [None, Some(deleted)] {
        let fixture = Fixture::new(namespace, false, Default::default());
        let (key, task) = fixture.ready_callback().await;
        fixture.deliver(&key, &task).await;
        assert!(fixture.client.calls.lock().unwrap()[0].links.is_empty());
        assert_eq!(fixture.state(&key).await.callbacks[0].links.len(), 1);
        assert_eq!(
            fixture.state(&key).await.callbacks[0].state(),
            CallbackState::Succeeded
        );
    }
}

#[tokio::test]
async fn namespace_cache_error_retries_at_shared_backoff_and_evaluator_rearms() {
    let fixture = Fixture::new(None, true, Default::default());
    let (key, task) = fixture.ready_callback().await;
    fixture.deliver(&key, &task).await;
    assert!(fixture.client.calls.lock().unwrap().is_empty());
    let state = fixture.state(&key).await;
    let callback = &state.callbacks[0];
    let expected = fixture.engine.now()
        + nexus_completion_backoff(
            &fixture.deliver.config,
            1,
            callback_seed(&key, &callback.id),
        )
        .whole_nanoseconds() as i64;
    assert_eq!(callback.state(), CallbackState::BackingOff);
    assert_eq!(callback.next_attempt_time_nanos, expected);
    let root = fixture.engine.root_node(&key).await.unwrap().unwrap();
    let before = root.metadata.versioned_transition;
    let evaluated = fixture.bridge.evaluate_timeouts(&key, expected - 1).await;
    assert_eq!(evaluated.unwrap(), Some((before, Some(expected))));
    fixture.clock.store(expected, Ordering::SeqCst);
    let evaluated = fixture.bridge.evaluate_timeouts(&key, expected).await;
    let state = fixture.state(&key).await;
    assert_eq!(state.callbacks[0].state(), CallbackState::Scheduled);
    let root = fixture.engine.root_node(&key).await.unwrap().unwrap();
    let after = root.metadata.versioned_transition;
    assert_ne!(after, before);
    assert_eq!(evaluated.unwrap(), Some((after, None)));
    assert_eq!(root.metadata.outbox.side_effect_tasks.len(), 1);
    assert!(root.metadata.outbox.pure_tasks.is_empty());
}

#[tokio::test]
async fn client_preflight_error_and_internal_delivery_errors_use_shared_backoff() {
    for internal in [
        None,
        Some(ChasmError::RetriesExhausted { attempts: 8 }),
        Some(ChasmError::StoreConflict("load execution".into())),
        Some(ChasmError::StoreUnavailable("load execution: gone".into())),
        Some(ChasmError::StoreAtCapacity),
        Some(ChasmError::Unavailable("closed store".into())),
    ] {
        let mut fixture = Fixture::new(None, false, Default::default());
        let (key, task) = fixture.ready_callback().await;
        let before = fixture.state(&key).await;
        if let Some(error) = internal {
            let outcome = fixture.deliver.internal_outcome(
                &fixture.engine,
                &key,
                &before.callbacks[0],
                Err(error),
            );
            fixture
                .engine
                .apply_side_effect_outcome(&key, DELIVER_CALLBACK_TASK_ID, task.id, outcome)
                .await
                .unwrap();
        } else {
            fixture.deliver.client = Arc::new(Client {
                preflight_error: true,
                ..Default::default()
            });
            fixture.deliver(&key, &task).await;
        }
        let state = fixture.state(&key).await;
        let callback = &state.callbacks[0];
        assert_eq!(callback.state(), CallbackState::BackingOff);
        assert_eq!(
            callback.next_attempt_time_nanos,
            fixture.engine.now()
                + nexus_completion_backoff(
                    &fixture.deliver.config,
                    1,
                    callback_seed(&key, &callback.id)
                )
                .whole_nanoseconds() as i64
        );
        let failure = Failure::decode(callback.last_attempt_failure.as_slice()).unwrap();
        assert!(
            matches!(failure.failure_info, Some(FailureInfo::ApplicationFailureInfo(info)) if !info.non_retryable)
        );
    }
}

#[tokio::test]
async fn nexus_retry_cap_and_nonretryable_responses_set_failure_flags() {
    for (outcome, cap, expected) in [
        (
            CompletionDeliveryOutcome::RetryableError {
                detail: "retry".into(),
            },
            0,
            CallbackState::BackingOff,
        ),
        (
            CompletionDeliveryOutcome::RetryableError {
                detail: "retry".into(),
            },
            1,
            CallbackState::Failed,
        ),
        (
            CompletionDeliveryOutcome::NonRetryableError {
                detail: "reject".into(),
            },
            0,
            CallbackState::Failed,
        ),
    ] {
        let fixture = Fixture::new(
            None,
            false,
            NexusCompletionRuntimeConfig {
                retry_max_attempts: cap,
                ..Default::default()
            },
        );
        *fixture.client.outcome.lock().unwrap() = Some(outcome);
        let (key, task) = fixture.ready_callback().await;
        fixture.deliver(&key, &task).await;
        let state = fixture.state(&key).await;
        assert_eq!(state.callbacks[0].state(), expected);
        let failure = Failure::decode(state.callbacks[0].last_attempt_failure.as_slice()).unwrap();
        let Some(FailureInfo::ApplicationFailureInfo(info)) = failure.failure_info else {
            panic!("application failure")
        };
        assert_eq!(info.non_retryable, expected == CallbackState::Failed);
    }
}

fn staged_request() -> StartActivityTask {
    StartActivityTask {
        activity_id: "child".into(),
        activity_type: "TaskType".into(),
        task_queue: "queue".into(),
        input: vec![1],
        header: vec![2],
        retry_policy: tokeira_proto::common::RetryPolicy {
            maximum_attempts: 3,
            ..Default::default()
        }
        .encode_to_vec(),
        schedule_to_start_nanos: 2 * SEC,
        schedule_to_close_nanos: 30 * SEC,
        start_to_close_nanos: 10 * SEC,
        heartbeat_nanos: SEC,
        search_attributes: attributes(&[("ComponentId", b"\"parent\"".to_vec())]).encode_to_vec(),
        user_metadata: UserMetadata {
            summary: Some(tokeira_proto::common::Payload {
                data: b"component activity".to_vec(),
                ..Default::default()
            }),
            details: Some(tokeira_proto::common::Payload {
                data: b"requested by parent".to_vec(),
                ..Default::default()
            }),
        }
        .encode_to_vec(),
        version_target: Some(tokeira_chasm::DeploymentVersionTarget {
            deployment_name: "deployment".into(),
            build_id: "build".into(),
        }),
    }
}

#[tokio::test]
async fn staged_start_is_idempotent_and_internal_delivery_resolves_parent_once() {
    let fixture = Fixture::new(None, false, Default::default());
    let request = staged_request();
    let (parent, task) = fixture.parent(request.clone(), false).await;
    let executor = StartActivityExecutor::new(
        Arc::downgrade(&fixture.engine),
        ActivityConfig::default(),
        1000,
    );
    executor.execute(&parent, &task).await.unwrap();
    let run = fixture
        .bridge
        .current_run(NAMESPACE, "child")
        .await
        .unwrap()
        .unwrap();
    let key = ExecutionKey::new(NAMESPACE, "child", run);
    let before = fixture.state(&key).await;
    assert_eq!(before.activity_type, request.activity_type);
    assert_eq!(before.task_queue, request.task_queue);
    assert_eq!(before.input, request.input);
    assert_eq!(before.header, request.header);
    assert_eq!(before.retry_policy, request.retry_policy);
    assert_eq!(before.search_attributes, request.search_attributes);
    assert_eq!(before.user_metadata, request.user_metadata);
    assert_eq!(
        before.schedule_to_start_nanos,
        request.schedule_to_start_nanos
    );
    assert_eq!(
        before.schedule_to_close_nanos,
        request.schedule_to_close_nanos
    );
    assert_eq!(before.start_to_close_nanos, request.start_to_close_nanos);
    assert_eq!(before.heartbeat_nanos, request.heartbeat_nanos);
    assert_eq!(before.version_target, request.version_target);
    assert_eq!(before.maximum_attempts, 3);
    assert_eq!(before.retry_initial_interval_nanos, SEC);
    assert!(before.priority.is_empty());
    executor.execute(&parent, &task).await.unwrap();
    assert_eq!(fixture.state(&key).await, before);
    assert_eq!(before.callbacks.len(), 1);
    let Some(activity_callback::Target::Internal(target)) = &before.callbacks[0].target else {
        panic!("internal callback")
    };
    assert_eq!(
        ComponentRef::decode(&target.component_ref)
            .unwrap()
            .execution_key,
        parent
    );
    assert_eq!(decode_task_id(&target.task_id).unwrap(), task.id);
    fixture
        .bridge
        .record_started(key.clone(), fixture.engine.now(), "worker".into())
        .await
        .unwrap();
    fixture
        .bridge
        .record_completed(key.clone(), vec![9], "worker".into())
        .await
        .unwrap();
    let delivery = fixture
        .engine
        .root_node(&key)
        .await
        .unwrap()
        .unwrap()
        .metadata
        .outbox
        .side_effect_tasks[0]
        .clone();
    fixture.deliver(&key, &delivery).await;
    fixture.deliver(&key, &delivery).await;
    let data = ParentData::decode(
        fixture
            .engine
            .read_component(&parent)
            .await
            .unwrap()
            .data
            .unwrap()
            .as_slice(),
    )
    .unwrap();
    assert_eq!(data.outcomes.len(), 1);
    assert_eq!(
        serde_json::from_slice::<TaskOutcome>(&data.outcomes[0]).unwrap(),
        TaskOutcome::Completed { payload: vec![9] }
    );
    assert!(
        fixture
            .engine
            .root_node(&parent)
            .await
            .unwrap()
            .unwrap()
            .metadata
            .outbox
            .side_effect_tasks
            .is_empty()
    );
    assert_eq!(
        fixture.state(&key).await.callbacks[0].state(),
        CallbackState::Succeeded
    );
    assert!(fixture.client.calls.lock().unwrap().is_empty());
}

/// The callbacks give the outcome that Describe reports: the request's reason,
/// where no worker held the activity
/// (`chasm/lib/activity/activity.go:527-590,979-997 @ v1.32.0`).
#[tokio::test]
async fn a_cancel_without_a_worker_gives_waiting_callers_its_reason() {
    let details = tokeira_proto::common::Payloads {
        payloads: vec![tokeira_proto::common::Payload {
            metadata: BTreeMap::from([("encoding".into(), b"json/plain".to_vec())]),
            data: br#""stop""#.to_vec(),
            ..Default::default()
        }],
    };

    let fixture = Fixture::new(None, false, Default::default());
    let key = fixture.schedule_attempt(None).await;
    fixture
        .bridge
        .request_cancel(key.clone(), "client".into(), "first".into(), "stop".into())
        .await
        .unwrap();
    let completion = activity_completion(&fixture.state(&key).await, "", false).unwrap();
    let NexusCompletion::Canceled(body) = completion else {
        panic!("expected canceled Nexus completion");
    };
    assert_eq!(
        cause(&body),
        Failure {
            message: "Activity canceled".into(),
            failure_info: Some(FailureInfo::CanceledFailureInfo(
                tokeira_proto::failure::CanceledFailureInfo {
                    details: Some(details.clone()),
                    identity: "client".into(),
                },
            )),
            ..Default::default()
        }
    );

    let fixture = Fixture::new(None, false, Default::default());
    let (parent, task) = fixture.parent(staged_request(), false).await;
    StartActivityExecutor::new(
        Arc::downgrade(&fixture.engine),
        ActivityConfig::default(),
        1000,
    )
    .execute(&parent, &task)
    .await
    .unwrap();
    let run = fixture.bridge.current_run(NAMESPACE, "child").await;
    let key = ExecutionKey::new(NAMESPACE, "child", run.unwrap().unwrap());
    fixture
        .bridge
        .request_cancel(key.clone(), "client".into(), "first".into(), "stop".into())
        .await
        .unwrap();
    let root = fixture.engine.root_node(&key).await.unwrap().unwrap();
    let delivery = root
        .metadata
        .outbox
        .side_effect_tasks
        .iter()
        .find(|task| task.task_type_id == DELIVER_CALLBACK_TASK_ID)
        .unwrap();
    fixture.deliver(&key, delivery).await;
    let root = fixture.engine.root_node(&parent).await.unwrap().unwrap();
    let data = ParentData::decode(root.data.unwrap().as_slice()).unwrap();
    assert_eq!(data.outcomes.len(), 1);
    assert_eq!(
        serde_json::from_slice::<TaskOutcome>(&data.outcomes[0]).unwrap(),
        TaskOutcome::Canceled {
            details: details.encode_to_vec()
        }
    );
}

/// Deleting a running activity terminates it first, so a caller that waits for it
/// gets an outcome (`chasm/lib/activity/handler.go:296-317`,
/// `service/history/chasm_engine.go:583-611`,
/// `chasm/lib/activity/statemachine.go:301-308 @ v1.32.0`).
#[tokio::test]
async fn deleting_a_running_activity_answers_the_callers_that_wait_for_it() {
    let fixture = Fixture::delivering();
    let awaited = fixture.awaited_activity().await;
    fixture.bridge.delete(awaited.clone()).await.unwrap();
    assert!(fixture.engine.root_node(&awaited).await.unwrap().is_none());
    fixture.sent().await;
    let calls = std::mem::take(&mut *fixture.client.calls.lock().unwrap());
    let [
        Call {
            completion: NexusCompletion::Failed(body),
            ..
        },
    ] = calls.as_slice()
    else {
        panic!("expected one failed completion, got {calls:?}");
    };
    assert_eq!(
        cause(body),
        Failure {
            message: "Delete activity execution".into(),
            failure_info: Some(FailureInfo::TerminatedFailureInfo(Default::default())),
            ..Default::default()
        }
    );

    let (parent, task) = fixture.parent(staged_request(), false).await;
    StartActivityExecutor::new(
        Arc::downgrade(&fixture.engine),
        ActivityConfig::default(),
        1000,
    )
    .execute(&parent, &task)
    .await
    .unwrap();
    let run = fixture.bridge.current_run(NAMESPACE, "child").await;
    let child = ExecutionKey::new(NAMESPACE, "child", run.unwrap().unwrap());
    fixture.bridge.delete(child.clone()).await.unwrap();
    assert!(fixture.engine.root_node(&child).await.unwrap().is_none());
    fixture.sent().await;
    let root = fixture.engine.root_node(&parent).await.unwrap().unwrap();
    let data = ParentData::decode(root.data.unwrap().as_slice()).unwrap();
    assert_eq!(data.outcomes.len(), 1);
    assert_eq!(
        serde_json::from_slice::<TaskOutcome>(&data.outcomes[0]).unwrap(),
        TaskOutcome::Terminated
    );
}

#[tokio::test]
async fn internal_delivery_handles_already_applied_missing_and_rejected_targets() {
    for mode in 0..3 {
        let fixture = Fixture::new(None, false, Default::default());
        let (parent, task) = fixture.parent(staged_request(), mode == 2).await;
        StartActivityExecutor::new(
            Arc::downgrade(&fixture.engine),
            ActivityConfig::default(),
            1000,
        )
        .execute(&parent, &task)
        .await
        .unwrap();
        let key = ExecutionKey::new(
            NAMESPACE,
            "child",
            fixture
                .bridge
                .current_run(NAMESPACE, "child")
                .await
                .unwrap()
                .unwrap(),
        );
        fixture
            .bridge
            .terminate(
                key.clone(),
                "stop".into(),
                "terminate".into(),
                "client".into(),
            )
            .await
            .unwrap();
        let delivery = fixture
            .engine
            .root_node(&key)
            .await
            .unwrap()
            .unwrap()
            .metadata
            .outbox
            .side_effect_tasks[0]
            .clone();
        if mode == 0 {
            fixture
                .engine
                .apply_side_effect_outcome(
                    &parent,
                    task.task_type_id,
                    task.id,
                    TaskOutcome::Terminated,
                )
                .await
                .unwrap();
        }
        if mode == 1 {
            fixture.engine.delete_execution(&parent).await.unwrap();
        }
        fixture.deliver(&key, &delivery).await;
        let state = fixture.state(&key).await;
        assert_eq!(
            state.callbacks[0].state(),
            if mode == 0 {
                CallbackState::Succeeded
            } else {
                CallbackState::Failed
            }
        );
        if mode == 1 {
            assert!(
                Failure::decode(state.callbacks[0].last_attempt_failure.as_slice())
                    .unwrap()
                    .message
                    .contains("parent-run")
            );
        }
        assert!(fixture.client.calls.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn invalid_start_reports_nonretryable_outcome_and_drops_staging_task() {
    let fixture = Fixture::new(None, false, Default::default());
    let mut request = staged_request();
    request.activity_type.clear();
    let (parent, task) = fixture.parent(request, false).await;
    StartActivityExecutor::new(
        Arc::downgrade(&fixture.engine),
        ActivityConfig::default(),
        1000,
    )
    .execute(&parent, &task)
    .await
    .unwrap();
    let root = fixture.engine.root_node(&parent).await.unwrap().unwrap();
    assert!(root.metadata.outbox.side_effect_tasks.is_empty());
    let data = ParentData::decode(root.data.unwrap().as_slice()).unwrap();
    let TaskOutcome::Failed { failure, retryable } =
        serde_json::from_slice(&data.outcomes[0]).unwrap()
    else {
        panic!("rejection")
    };
    assert!(!retryable);
    assert!(
        Failure::decode(failure.as_slice())
            .unwrap()
            .message
            .contains("child")
    );
    assert!(
        fixture
            .bridge
            .current_run(NAMESPACE, "child")
            .await
            .unwrap()
            .is_none()
    );
}

fn attributes(values: &[(&str, Vec<u8>)]) -> SearchAttributes {
    SearchAttributes {
        indexed_fields: values
            .iter()
            .map(|(name, data)| {
                (
                    (*name).to_owned(),
                    tokeira_proto::common::Payload {
                        metadata: [("encoding".to_owned(), b"json/plain".to_vec())].into(),
                        data: data.clone(),
                        ..Default::default()
                    },
                )
            })
            .collect(),
    }
}

struct RegistryFixture {
    inner: VisibilityQueryService<InMemoryVisibilityStore>,
    fail: AtomicBool,
}

impl RegistryFixture {
    async fn new() -> Arc<Self> {
        let store = InMemoryVisibilityStore::default();
        store
            .register_attr(
                tokeira_types::NamespaceId(NAMESPACE.parse().unwrap()),
                "ComponentId".into(),
                SearchAttrType::Keyword,
            )
            .await
            .unwrap();
        Arc::new(Self {
            inner: VisibilityQueryService::new(store),
            fail: AtomicBool::new(false),
        })
    }
}

#[async_trait]
impl VisibilityApi for RegistryFixture {
    async fn list_workflows(
        &self,
        _: ListWorkflowExecutionsRequest,
    ) -> anyhow::Result<ListWorkflowExecutionsResponse> {
        unreachable!()
    }
    async fn count_workflows(
        &self,
        _: CountWorkflowExecutionsRequest,
    ) -> anyhow::Result<CountWorkflowExecutionsResponse> {
        unreachable!()
    }
    async fn list_activities(
        &self,
        _: tokeira_types::ArchetypeId,
        _: ListActivityExecutionsRequest,
    ) -> anyhow::Result<ListActivityExecutionsResponse> {
        unreachable!()
    }
    async fn count_activities(
        &self,
        _: tokeira_types::ArchetypeId,
        _: CountActivityExecutionsRequest,
    ) -> anyhow::Result<CountActivityExecutionsResponse> {
        unreachable!()
    }
    async fn apply_deletion(&self, _: tokeira_storage::ProjectionRecord) -> anyhow::Result<()> {
        unreachable!()
    }
    async fn search_attribute_types(
        &self,
        namespace: tokeira_types::NamespaceId,
        keys: &[String],
    ) -> anyhow::Result<tokeira_projection::SearchAttributeLookup> {
        anyhow::ensure!(!self.fail.load(Ordering::SeqCst), "registry read failed");
        self.inner.search_attribute_types(namespace, keys).await
    }
}

async fn assert_metadata_rejection(request: StartActivityTask, cause: &str) {
    assert_metadata_rejection_in(NAMESPACE, request, cause).await;
}

async fn assert_metadata_rejection_in(namespace: &str, request: StartActivityTask, cause: &str) {
    assert_metadata_rejection_with(namespace, request, cause, None).await;
}

async fn assert_metadata_rejection_with(
    namespace: &str,
    request: StartActivityTask,
    cause: &str,
    namespaces: Option<Arc<dyn crate::namespace_cache::NamespaceCache>>,
) {
    let fixture = Fixture::new(None, false, Default::default());
    let (parent, task) = fixture.parent_in(namespace, request, false).await;
    let registry = RegistryFixture::new().await;
    let config = ActivityConfig {
        enable_standalone: false,
        ..Default::default()
    };
    let mut executor = StartActivityExecutor::new(Arc::downgrade(&fixture.engine), config, 1000)
        .with_visibility(registry);
    if let Some(namespaces) = namespaces {
        executor = executor.with_namespaces(namespaces);
    }
    executor.execute(&parent, &task).await.unwrap();
    let root = fixture.engine.root_node(&parent).await.unwrap().unwrap();
    assert!(root.metadata.outbox.side_effect_tasks.is_empty());
    let data = ParentData::decode(root.data.unwrap().as_slice()).unwrap();
    assert_eq!(data.outcomes.len(), 1);
    let TaskOutcome::Failed { failure, retryable } =
        serde_json::from_slice(&data.outcomes[0]).unwrap()
    else {
        panic!("rejection")
    };
    assert!(!retryable);
    let failure = Failure::decode(failure.as_slice()).unwrap();
    assert!(
        failure
            .message
            .starts_with(&format!("cannot start activity child: {cause}")),
        "{}",
        failure.message
    );
    assert!(
        matches!(failure.failure_info, Some(FailureInfo::ApplicationFailureInfo(info)) if info.non_retryable)
    );
    assert!(
        fixture
            .bridge
            .current_run(namespace, "child")
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn staged_start_rejects_a_namespace_id_the_registry_cannot_read() {
    assert_metadata_rejection_in(
        "ns-id",
        staged_request(),
        "namespace id ns-id is not a UUID:",
    )
    .await;
}

#[tokio::test]
async fn staged_start_rejects_unregistered_key_before_sizes() {
    let mut request = staged_request();
    request.search_attributes = attributes(&[("Unknown", vec![b'x'; 3000])]).encode_to_vec();
    assert_metadata_rejection(
        request,
        &format!("Namespace {NAMESPACE} has no mapping defined for search attribute Unknown"),
    )
    .await;
}

/// With a namespace handle the refusal names the namespace, as the public
/// start's does (`common/searchattribute/mapper.go:185-219 @ v1.32.0`).
#[tokio::test]
async fn staged_start_names_the_namespace_in_the_unregistered_key_refusal() {
    use crate::namespace_cache::{InMemoryNamespaceCache, NamespaceCache, ResolvedNamespace};

    let namespaces = Arc::new(InMemoryNamespaceCache::new());
    namespaces
        .create(ResolvedNamespace {
            namespace_id: tokeira_types::NamespaceId(NAMESPACE.parse().unwrap()),
            ..ResolvedNamespace::active("staged-namespace".to_owned())
        })
        .await
        .unwrap();
    let mut request = staged_request();
    request.search_attributes = attributes(&[("Unknown", vec![b'x'])]).encode_to_vec();
    assert_metadata_rejection_with(
        NAMESPACE,
        request,
        "Namespace staged-namespace has no mapping defined for search attribute Unknown",
        Some(namespaces),
    )
    .await;
}

/// An unregistered key outranks the key count
/// (`chasm/lib/activity/validator.go:296-319`;
/// `common/searchattribute/mapper.go:185-219 @ v1.32.0`).
#[tokio::test]
async fn staged_start_rejects_unregistered_key_before_key_count() {
    let mut request = staged_request();
    let names: Vec<String> = (0..101).map(|i| format!("Unknown{i:03}")).collect();
    request.search_attributes = attributes(
        &names
            .iter()
            .map(|name| (name.as_str(), vec![b'x']))
            .collect::<Vec<_>>(),
    )
    .encode_to_vec();
    assert_metadata_rejection(
        request,
        &format!("Namespace {NAMESPACE} has no mapping defined for search attribute Unknown000"),
    )
    .await;
}

#[tokio::test]
async fn staged_start_rejects_wrong_value_type_before_sizes() {
    let mut request = staged_request();
    request.search_attributes = attributes(&[("ComponentId", vec![b'7'; 2049])]).encode_to_vec();
    assert_metadata_rejection(
        request,
        "invalid value for search attribute ComponentId of type Keyword: ",
    )
    .await;
}

/// A JSON string of `len` bytes, quotes included.
fn json_string(len: usize) -> Vec<u8> {
    let mut data = vec![b'x'; len];
    data[0] = b'"';
    data[len - 1] = b'"';
    data
}

#[tokio::test]
async fn staged_start_rejects_oversized_attribute_value() {
    let mut request = staged_request();
    request.search_attributes = attributes(&[("ComponentId", json_string(2049))]).encode_to_vec();
    assert_metadata_rejection(
        request,
        "search attribute ComponentId value size 2049 exceeds size limit 2048",
    )
    .await;
}

#[tokio::test]
async fn staged_start_rejects_oversized_attribute_total() {
    let mut request = staged_request();
    let mut attributes = attributes(&[("ComponentId", json_string(3))]);
    attributes
        .indexed_fields
        .get_mut("ComponentId")
        .unwrap()
        .metadata
        .insert("extra".into(), vec![b'x'; 40 * 1024]);
    let total = attributes.encoded_len();
    request.search_attributes = attributes.encode_to_vec();
    assert_metadata_rejection(
        request,
        &format!("total size of search attributes {total} exceeds size limit 40960"),
    )
    .await;
}

#[tokio::test]
async fn staged_start_rejects_undecodable_search_attributes() {
    let mut request = staged_request();
    request.search_attributes = vec![0xff];
    assert_metadata_rejection(request, "invalid search attributes:").await;
}

#[tokio::test]
async fn staged_start_rejects_undecodable_user_metadata() {
    let mut request = staged_request();
    request.user_metadata = vec![0xff];
    assert_metadata_rejection(request, "invalid user metadata:").await;
}

/// User metadata whose summary and details encode to the given sizes.
fn user_metadata(summary: usize, details: usize) -> Vec<u8> {
    let payload = |size: usize| {
        let mut value = tokeira_proto::common::Payload {
            data: vec![b'x'; size],
            ..Default::default()
        };
        value.data.truncate(2 * size - value.encoded_len());
        assert_eq!(value.encoded_len(), size);
        Some(value)
    };
    UserMetadata {
        summary: payload(summary),
        details: payload(details),
    }
    .encode_to_vec()
}

/// A component's start has a client's limits, checked before the search attributes
/// (`chasm/lib/activity/validator.go:398-412,416-432 @ v1.32.0`).
#[tokio::test]
async fn staged_start_rejects_oversized_user_metadata() {
    for (summary, details, cause) in [
        (
            401,
            20_001,
            "user_metadata.summary exceeds size limit. Length=401 Limit=400",
        ),
        (
            400,
            20_001,
            "user_metadata.details exceeds size limit. Length=20001 Limit=20000",
        ),
    ] {
        let mut request = staged_request();
        request.user_metadata = user_metadata(summary, details);
        request.search_attributes = attributes(&[("Unknown", vec![b'x'])]).encode_to_vec();
        assert_metadata_rejection(request, cause).await;
    }
}

/// Release 0.9.1 started children without these limits, and the parent's start runs
/// again on every rebuild while its child runs. Only that child is exempt, and
/// not another run that happens to have its activity ID.
#[tokio::test]
async fn repeated_staged_start_keeps_the_child_that_a_release_without_limits_started() {
    for own_child in [true, false] {
        let fixture = Fixture::new(None, false, Default::default());
        let mut request = staged_request();
        request.user_metadata = user_metadata(401, 20_001);
        let (parent, task) = fixture.parent(request.clone(), false).await;
        let request_id = if own_child {
            start_request_id(&parent, task.id)
        } else {
            "another start".into()
        };
        let child = ExecutionKey::new(NAMESPACE, "child", "run");
        TypedEngine::<ActivityExecution>::new(fixture.engine.clone())
            .start_with(
                child.clone(),
                ActivityState {
                    activity_id: "child".into(),
                    task_queue: "queue".into(),
                    user_metadata: request.user_metadata,
                    ..Default::default()
                },
                Some(request_id),
                BusinessIdPolicy::default(),
                |component, ctx| component.apply(ActivityEvent::Scheduled, ctx),
            )
            .await
            .unwrap();
        let running = fixture.state(&child).await;
        let held = fixture.engine.root_node(&parent).await.unwrap().unwrap();

        StartActivityExecutor::new(
            Arc::downgrade(&fixture.engine),
            ActivityConfig::default(),
            1000,
        )
        .execute(&parent, &task)
        .await
        .unwrap();

        assert_eq!(fixture.state(&child).await, running);
        let root = fixture.engine.root_node(&parent).await.unwrap().unwrap();
        if own_child {
            assert_eq!(root, held, "the parent still waits for its child");
            continue;
        }
        assert!(root.metadata.outbox.side_effect_tasks.is_empty());
        let data = ParentData::decode(root.data.unwrap().as_slice()).unwrap();
        assert!(matches!(
            serde_json::from_slice(&data.outcomes[0]).unwrap(),
            TaskOutcome::Failed {
                retryable: false,
                ..
            }
        ));
    }
}

#[tokio::test]
async fn staged_start_registry_failure_stays_pending_and_retries() {
    let fixture = Fixture::new(None, false, Default::default());
    let (parent, task) = fixture.parent(staged_request(), false).await;
    let registry = RegistryFixture::new().await;
    registry.fail.store(true, Ordering::SeqCst);
    let executor = StartActivityExecutor::new(
        Arc::downgrade(&fixture.engine),
        ActivityConfig::default(),
        1000,
    )
    .with_visibility(registry.clone());
    let before = fixture.engine.root_node(&parent).await.unwrap().unwrap();
    assert!(
        executor
            .execute(&parent, &task)
            .await
            .unwrap_err()
            .to_string()
            .contains("registry read failed")
    );
    assert_eq!(
        fixture.engine.root_node(&parent).await.unwrap().unwrap(),
        before
    );
    assert!(
        fixture
            .bridge
            .current_run(NAMESPACE, "child")
            .await
            .unwrap()
            .is_none()
    );
    registry.fail.store(false, Ordering::SeqCst);
    executor.execute(&parent, &task).await.unwrap();
    assert!(
        fixture
            .bridge
            .current_run(NAMESPACE, "child")
            .await
            .unwrap()
            .is_some()
    );
}

#[test]
fn start_result_classes_and_cross_parent_identity() {
    for error in [
        EdgeError::ActivityExecutionAlreadyStarted {
            message: "exists".into(),
            run_id: "existing-run".into(),
            start_request_id: "request".into(),
        },
        EdgeError::AlreadyExists("pointer conflict".into()),
        EdgeError::BadRequest("invalid payload".into()),
    ] {
        assert!(matches!(
            start_rejection("child", &error),
            Some(TaskOutcome::Failed {
                retryable: false,
                ..
            })
        ));
    }
    assert!(start_rejection("child", &EdgeError::Internal("storage unavailable".into())).is_none());
    let id = TaskId::new(VersionedTransition::new(11, 22), 33);
    let first = start_request_id(&ExecutionKey::new("ns", "one", "run"), id);
    assert!(first.starts_with("chasm.start_activity:11:22:33:"));
    assert_ne!(
        first,
        start_request_id(&ExecutionKey::new("ns", "two", "run"), id)
    );
}
