//! Work for a shard whose owner still runs 0.9.1, on two nodes over one store.
//!
//! The older owner is a double. It declines an exact phase, as the edge reports
//! 0.9.1's refusal of a phase number that it doesn't know, and it reads the
//! sender's events through 0.9.1's own decoders.

use std::sync::atomic::{AtomicBool, Ordering};

use crate::{
    DeliveryPhase, OutboundDeliveryOutcome, OutboundDeliveryReference, OutboundDeliveryTransport,
    RegisterPolledDeployment,
    outbound::{
        delivery::ReceiverIsOlder,
        driver::{self, Attempt, Executor, Work},
        test_repository::{OlderReader, TestRepository},
    },
    runtime::*,
    signal_limits::{EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND, SIGNAL_COUNT_LIMIT_EXCEEDED},
};
use tokeira_kernel::{
    HistoryEvent, Kernel, OperationKind, ParentChildStartRecordedRequest, ParentClosePolicy,
    VersioningOverride, WorkerDeploymentVersionRef, WorkerVersionStamp,
    limits::MAXIMUM_SIGNALS_PER_EXECUTION,
};
use tokeira_storage::{
    InMemoryStore, IntentDescriptor, IntentKind, OperationRow, RecoveryError, ScanBound, WriteFence,
};
use tokeira_types::{Headers, Memo, Payload, SearchAttributes, WorkflowId, WorkflowType};
use tracing_subscriber::layer::SubscriberExt as _;

type Node = TokeiraRuntime<TestRepository<InMemoryStore>>;

const SENDER: ShardId = ShardId(0);
const RECEIVER: ShardId = ShardId(1);

fn node(store: &InMemoryStore, name: &str) -> Node {
    TokeiraRuntime::new_with_nexus_and_shards(
        // Only an explicit drive takes a pending row.
        Arc::new(TestRepository::held(store.clone())),
        1,
        LaneConfig {
            controller_managed_placement: true,
            ..Default::default()
        },
        TimerScannerConfig::default(),
        WorkflowTimeoutScannerConfig::default(),
        ActivityTimeoutScannerConfig::default(),
        NexusTimeoutScannerConfig::default(),
        NexusEndpointRegistry::default(),
        Arc::new(NoopNexusHttpClient),
        NexusCompletionDeps::default(),
        8,
        name.into(),
        false,
    )
}

async fn take(node: &Node, home: ShardId) {
    let LeaseOutcome::Acquired { epoch } = node
        .repo
        .inner
        .try_acquire_bundle(home, node.owner_identity.clone(), "node:1".into())
        .await
        .unwrap()
    else {
        panic!("the shard must be free")
    };
    let mut owner = node.shard_owner.write().unwrap();
    owner.record_acquired(home, epoch);
    owner.mark_active(home);
}

/// Commit straight to the store, with `change` made to the state that the
/// command leaves.
async fn apply(
    store: &InMemoryStore,
    run: RunKey,
    command: Command,
    change: impl FnOnce(&mut WorkflowState),
) -> WorkflowState {
    let mut transition = BasicKernel
        .apply(store.load_run(run).await.unwrap(), command)
        .unwrap();
    change(&mut transition.next_state);
    match store
        .commit_transition(run, transition, WriteFence::Unfenced)
        .await
        .unwrap()
    {
        CommitResult::Applied { new_state } => new_state,
        other => panic!("a fixture transition must apply: {other:?}"),
    }
}

fn terminate() -> Command {
    Command::Terminate(TerminateRequest {
        first_execution_run_id: None,
        reason: "closed by the test".into(),
        details: None,
        identity: "test".into(),
        links: Vec::new(),
        request: RequestContext::unattributed(OffsetDateTime::now_utc()),
        now: OffsetDateTime::now_utc(),
    })
}

/// Takes each reference to the owner of the target's shard.
#[derive(Debug)]
struct Peers {
    old: Node,
    new: Node,
    moved: AtomicBool,
    seen: Mutex<Vec<(DeliveryPhase, bool)>>,
    /// This run closes just before an owner acts.
    closes: Mutex<Option<RunKey>>,
    /// The shard moves just before the next plain reference arrives.
    moves: AtomicBool,
    /// An owner has done what a reference asked for.
    applied: tokio::sync::Notify,
    /// The older owner knows the child by another run than its parent does.
    other_run: AtomicBool,
    /// The older owner has answered that the parent's close isn't for that child.
    refused: tokio::sync::Notify,
}

impl Peers {
    /// The older node gives the shard up, and a node of this release takes it.
    async fn move_shard(&self) {
        let epoch = {
            let mut owner = self.old.shard_owner.write().unwrap();
            let epoch = owner.epoch_of(RECEIVER).unwrap();
            owner.remove(RECEIVER);
            epoch
        };
        self.old
            .repo
            .inner
            .relinquish_bundle(RECEIVER, self.old.owner_identity.clone(), epoch)
            .await
            .unwrap();
        take(&self.new, RECEIVER).await;
        self.moved.store(true, Ordering::SeqCst);
    }
}

#[async_trait::async_trait]
impl OutboundDeliveryTransport for Peers {
    async fn deliver(
        &self,
        reference: OutboundDeliveryReference,
        _: Option<std::time::Duration>,
    ) -> Result<OutboundDeliveryOutcome> {
        self.seen
            .lock()
            .unwrap()
            .push((reference.phase, reference.exact));
        if !reference.exact && self.moves.swap(false, Ordering::SeqCst) {
            self.move_shard().await;
        }
        let moved = self.moved.load(Ordering::SeqCst);
        if reference.exact && !moved {
            return Ok(OutboundDeliveryOutcome::OlderReceiver);
        }
        if !moved && self.other_run.load(Ordering::SeqCst) {
            self.refused.notify_one();
            return Ok(OutboundDeliveryOutcome::Obsolete);
        }
        let closes = self.closes.lock().unwrap().take();
        if let Some(run) = closes {
            apply(&self.new.repo.inner, run, terminate(), |_| {}).await;
        }
        let owner = if moved { &self.new } else { &self.old };
        let outcome = owner.deliver_outbound_reference(reference).await;
        if matches!(outcome, OutboundDeliveryOutcome::Applied { .. }) {
            self.applied.notify_one();
        }
        Ok(outcome)
    }
}

struct Fleet {
    store: InMemoryStore,
    sender: Node,
    peers: Arc<Peers>,
    source: StartRequest,
    target: StartRequest,
}

impl Fleet {
    async fn new() -> Self {
        let namespace = NamespaceId::new();
        Self::between(namespace, namespace).await
    }

    async fn between(namespace: NamespaceId, target_namespace: NamespaceId) -> Self {
        let store = InMemoryStore::with_shard_count(8);
        let start = |namespace: NamespaceId, home: ShardId| {
            let mut start = tests::sample_start_request(None, None);
            start.namespace_id = namespace;
            start.workflow_id = (0..)
                .map(|i| WorkflowId(format!("order-{i}")))
                .find(|id| {
                    execution_home_bundle(namespace.0.as_bytes(), id.0.as_bytes(), 8) == home
                })
                .unwrap();
            start.run_key = RunKey::derive(namespace, &start.workflow_id, start.run_id);
            start
        };
        let source = start(namespace, SENDER);
        let target = start(target_namespace, RECEIVER);
        // A child may name a version only if workers have polled on it.
        let sender = node(&store, "sender")
            .with_worker_deployment_repository(Arc::new(InMemoryStore::default()));
        let version = version();
        sender
            .deployment_registry()
            .unwrap()
            .register_polled_deployment(RegisterPolledDeployment {
                namespace_id: namespace,
                deployment_name: tokeira_storage::DeploymentName(version.deployment_name),
                build_id: tokeira_storage::BuildId(version.build_id),
                task_queue: source.task_queue.0.clone(),
                task_queue_type: tokeira_storage::DeploymentTaskQueueType::Workflow,
                identity: "worker".into(),
            })
            .await
            .unwrap();
        let peers = Arc::new(Peers {
            old: node(&store, "old"),
            new: node(&store, "new"),
            moved: AtomicBool::new(false),
            seen: Mutex::default(),
            closes: Mutex::default(),
            moves: AtomicBool::new(false),
            applied: tokio::sync::Notify::new(),
            other_run: AtomicBool::new(false),
            refused: tokio::sync::Notify::new(),
        });
        *peers.old.repo.older_reader.lock().unwrap() = OlderReader::Decoders;
        sender.set_outbound_delivery_transport(peers.clone());
        take(&sender, SENDER).await;
        take(&peers.old, RECEIVER).await;
        Self {
            store,
            sender,
            peers,
            source,
            target,
        }
    }

    async fn run(&self, run: RunKey) -> WorkflowState {
        match self.store.load_run(run).await.unwrap() {
            LoadedRun::Existing(state) => state,
            LoadedRun::Absent => panic!("the run must exist"),
        }
    }

    /// The current run of the target's workflow ID.
    async fn current(&self) -> Option<WorkflowState> {
        let run = self
            .store
            .find_latest_run(self.target.namespace_id, &self.target.workflow_id)
            .await
            .unwrap()?;
        Some(self.run(run).await)
    }

    /// The target's start as a child of this run of the source's workflow ID, or
    /// without a parent.
    fn target_start(&self, parent: Option<RunId>) -> StartRequest {
        match parent {
            Some(run) => child_of(&self.source, run, 99, &self.target),
            None => self.target.clone(),
        }
    }

    async fn start_target(&self, parent: Option<RunId>, signals: u64) -> WorkflowState {
        let start = self.target_start(parent);
        apply(
            &self.store,
            start.run_key,
            Command::Start(start.clone()),
            |state| state.signal_count = signals,
        )
        .await
    }

    /// The source's worker sends `command`. Returns the work that it leaves.
    async fn initiate(
        &self,
        command: WorkflowCommand,
        change: impl FnOnce(&mut WorkflowState),
    ) -> OperationRow {
        let state = self.work(&self.source, command, change).await;
        let mut rows = tokeira_storage::derive_operations(&state, SENDER).unwrap();
        assert_eq!(rows.len(), 1);
        rows.remove(0)
    }

    /// A run starts, and its worker sends `command`.
    async fn work(
        &self,
        source: &StartRequest,
        command: WorkflowCommand,
        change: impl FnOnce(&mut WorkflowState),
    ) -> WorkflowState {
        let store = &self.store;
        let run_key = source.run_key;
        let mut state = apply(store, run_key, Command::Start(source.clone()), |_| {}).await;
        if let Some(parent_run_key) = source.parent_run_key {
            // A child has no task before its parent has recorded the start.
            let recorded = ParentChildStartRecordedRequest {
                parent_run_key,
                initiating_event: source.parent_initiated_event_id,
                first_child_run_id: source.run_id,
                parent_started_event_id: source.parent_initiated_event_id + 1,
                now: source.now,
            };
            let recorded = Command::ParentChildStartRecorded(recorded);
            state = apply(store, run_key, recorded, |_| {}).await;
        }
        let task = state.pending_workflow_task.unwrap();
        let started = StartWorkflowTaskRequest {
            worker_version: None,
            logical_seq: task.logical_seq,
            worker_identity: WorkerIdentity("worker".into()),
            request_id: "task".into(),
            history_size_bytes: 0,
            advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
            deployment_transition: None,
            deployment_transition_revision_number: None,
            polled_task_queue: source.task_queue.clone(),
            now: source.now,
            target_version_changed_enabled: false,
            target_revision_number: 0,
            target_deployment_version: None,
        };
        let state = apply(
            store,
            run_key,
            Command::WorkflowTaskStarted(started),
            |_| {},
        )
        .await;
        let task = state.pending_workflow_task.unwrap();
        let completed = WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token: WorkflowTaskToken {
                run_key,
                logical_seq: task.logical_seq,
                started_event_id: task.started_event_id.unwrap(),
                attempt: task.attempt,
                shard_epoch: ShardEpoch::ZERO,
            },
            identity: WorkerIdentity("worker".into()),
            sdk_metadata: None,
            metering_metadata: None,
            worker_version: None,
            versioning_behavior: Default::default(),
            deployment_version: None,
            worker_deployment_name: None,
            sticky: None,
            commands: vec![command],
            eager_activities: Default::default(),
            inline_workflow_task: None,
            heartbeat: Default::default(),
            force_new_workflow_task: false,
            limits: Default::default(),
            delivered_update_ids: Vec::new(),
            request: RequestContext::unattributed(source.now),
            now: source.now,
            command_annotations: Default::default(),
            command_sizes: Vec::new(),
        };
        apply(
            store,
            run_key,
            Command::WorkflowTaskCompleted(completed),
            change,
        )
        .await
    }

    /// The target starts the source as its child. Returns the target, which
    /// waits for the child, and the child's start.
    async fn source_as_child(&self) -> (WorkflowState, StartRequest) {
        let mut command = self.child(None, WorkflowIdReusePolicy::AllowDuplicate);
        let WorkflowCommand::StartChildWorkflow {
            child_workflow_id, ..
        } = &mut command
        else {
            unreachable!()
        };
        *child_workflow_id = self.source.workflow_id.clone();
        let parent = self.work(&self.target, command, |_| {}).await;
        let (&initiated, _) = parent.children.last_key_value().unwrap();
        let child = child_of(&self.target, self.target.run_id, initiated, &self.source);
        (parent, child)
    }

    /// The result that the source left for its parent when it closed.
    async fn stored_result(&self) -> IntentDescriptor {
        let page = self
            .store
            .read_intent_page(SENDER, ScanBound::Capture, None, 100)
            .await
            .unwrap();
        page.rows
            .into_iter()
            .find(|row| row.key.kind == IntentKind::ChildResult)
            .expect("the result is stored")
    }

    async fn drive_result(&self, result: IntentDescriptor) -> Result<()> {
        let owner = &self.sender.shard_owner;
        let attempt = Attempt::capture(owner, SENDER).unwrap();
        self.sender
            .outbound_publisher
            .drive_outbound_intent(result, attempt, owner)
            .await
    }

    fn child(
        &self,
        chosen: Option<VersioningOverride>,
        reuse_policy: WorkflowIdReusePolicy,
    ) -> WorkflowCommand {
        WorkflowCommand::StartChildWorkflow {
            // As the Go SDK sends every child that uses its parent's queue.
            inherit_build_id: true,
            child_workflow_id: self.target.workflow_id.clone(),
            namespace_id: self.target.namespace_id,
            namespace: None,
            workflow_type: WorkflowType("shipment".into()),
            task_queue: self.source.task_queue.clone(),
            input: Payloads::default(),
            header: None,
            memo: Memo::default(),
            search_attributes: SearchAttributes::default(),
            workflow_execution_timeout: None,
            workflow_run_timeout: None,
            workflow_task_timeout: Duration::seconds(10),
            retry_policy: None,
            cron_schedule: None,
            parent_close_policy: ParentClosePolicy::Terminate,
            reuse_policy,
            priority: None,
            versioning_override: chosen.map(Ok),
        }
    }

    async fn drive(&self, row: &OperationRow) -> Result<()> {
        let owner = &self.sender.shard_owner;
        let attempt = Attempt::capture(owner, SENDER).unwrap();
        self.sender
            .outbound_publisher
            .drive_outbound_operation(row.clone(), attempt, owner)
            .await
    }

    fn seen(&self) -> Vec<(DeliveryPhase, bool)> {
        self.peers.seen.lock().unwrap().clone()
    }

    async fn pending(&self, row: &OperationRow) -> bool {
        let source = self.run(self.source.run_key).await;
        tokeira_storage::derive_operations(&source, SENDER)
            .unwrap()
            .iter()
            .any(|other| other.incarnation == row.incarnation)
    }

    /// Drive work that the older owner declines. Nothing happens at the target
    /// or in the sender's history, and the work stays stored.
    async fn waits(&self, row: &OperationRow, phase: DeliveryPhase) {
        let source = self.source.run_key;
        let history = self.store.read_history(source, 0, 100).await.unwrap();
        let target = self.current().await;
        let error = self.drive(row).await.unwrap_err();
        assert_eq!(
            error.downcast_ref::<ReceiverIsOlder>(),
            Some(&ReceiverIsOlder(RECEIVER)),
            "{error:#}"
        );
        assert_eq!(self.seen(), [(phase, true)]);
        assert_eq!(self.current().await, target);
        assert_eq!(
            self.store.read_history(source, 0, 100).await.unwrap(),
            history
        );
        assert!(self.pending(row).await);
    }

    /// What the sender's history says of its signal or cancellation.
    async fn recorded(&self) -> Option<std::result::Result<(), String>> {
        self.store
            .read_history(self.source.run_key, 0, 100)
            .await
            .unwrap()
            .into_iter()
            .find_map(|event| match event.kind {
                HistoryEventKind::ExternalWorkflowExecutionSignaledV2 { .. }
                | HistoryEventKind::ExternalWorkflowExecutionCancelRequested { .. } => Some(Ok(())),
                HistoryEventKind::SignalExternalWorkflowExecutionFailedV2 { cause, .. }
                | HistoryEventKind::RequestCancelExternalWorkflowExecutionFailedV2 {
                    cause, ..
                } => Some(Err(cause)),
                _ => None,
            })
    }
}

/// `child`'s start as a child of this run of `parent`'s workflow ID.
fn child_of(
    parent: &StartRequest,
    run: RunId,
    initiated: i64,
    child: &StartRequest,
) -> StartRequest {
    StartRequest {
        parent_namespace_id: Some(parent.namespace_id),
        parent_workflow_id: Some(parent.workflow_id.clone()),
        parent_run_id: Some(run),
        parent_run_key: Some(RunKey::derive(
            parent.namespace_id,
            &parent.workflow_id,
            run,
        )),
        parent_initiated_event_id: initiated,
        ..child.clone()
    }
}

fn version() -> WorkerDeploymentVersionRef {
    WorkerDeploymentVersionRef {
        deployment_name: "payments".into(),
        build_id: "v2".into(),
    }
}

/// A payload as an SDK's codec may leave it, with raw bytes in its metadata.
fn coded() -> Payload {
    Payload {
        data: b"sealed".to_vec(),
        metadata: [("nonce".to_owned(), vec![0xff, 0x00, 0x80])].into(),
        external_payloads: Vec::new(),
    }
}

/// Whether exactly this payload is somewhere in the event.
fn holds(event: &HistoryEvent, payload: &Payload) -> bool {
    format!("{:?}", event.kind).contains(&format!("{payload:?}"))
}

#[tokio::test]
async fn a_child_with_an_override_waits_for_its_shard() {
    for chosen in [
        VersioningOverride::Pinned { version: version() },
        VersioningOverride::OneTime { target: version() },
        VersioningOverride::AutoUpgrade,
    ] {
        let fleet = Fleet::new().await;
        let command = fleet.child(Some(chosen.clone()), WorkflowIdReusePolicy::AllowDuplicate);
        let row = fleet.initiate(command, |_| {}).await;
        fleet.waits(&row, DeliveryPhase::ChildStart).await;
        assert_eq!(fleet.current().await, None);

        fleet.peers.move_shard().await;
        fleet.drive(&row).await.unwrap();
        let child = fleet.current().await.unwrap();
        assert_eq!(child.versioning_override(), Some(&chosen));
        assert_eq!(child.parent_run_id, Some(fleet.source.run_id));
        assert!(!fleet.pending(&row).await);
        let runs = fleet
            .store
            .list_runs_for_namespace(fleet.source.namespace_id)
            .await
            .unwrap();
        assert_eq!(runs.len(), 2, "the parent and one child");
    }
}

/// The sender's running driver, for one kind of work.
#[async_trait::async_trait]
impl Executor for Fleet {
    fn operation_kinds(&self) -> &'static [OperationKind] {
        &[OperationKind::ChildStart]
    }

    fn accepts_intent(&self, _: IntentKind) -> bool {
        false
    }

    async fn deliver(&self, work: Work, attempt: Attempt) -> Result<()> {
        let Work::Operation(row) = work else {
            panic!("only an operation was asked for")
        };
        self.sender
            .outbound_publisher
            .drive_outbound_operation(row, attempt, &self.sender.shard_owner)
            .await
    }
}

/// The error that the driver logs with each attempt that didn't settle.
struct Unsettled(tokio::sync::mpsc::UnboundedSender<String>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Unsettled {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        if event.metadata().target().ends_with("outbound::driver") {
            event.record(
                &mut |field: &tracing::field::Field, value: &dyn std::fmt::Debug| {
                    if field.name() == "error" {
                        self.0.send(format!("{value:?}")).unwrap();
                    }
                },
            );
        }
    }
}

#[tokio::test]
async fn the_log_says_what_held_work_waits_for() {
    let (errors, mut logged) = tokio::sync::mpsc::unbounded_channel();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(Unsettled(errors)));
    let fleet = Arc::new(Fleet::new().await);
    let chosen = VersioningOverride::Pinned { version: version() };
    let command = fleet.child(Some(chosen), WorkflowIdReusePolicy::AllowDuplicate);
    let row = fleet.initiate(command, |_| {}).await;
    let stop = CancellationToken::new();
    let running = tokio::spawn(driver::run(
        Arc::new(fleet.store.clone()),
        fleet.clone(),
        fleet.sender.shard_owner.clone(),
        stop.clone(),
        tokeira_clock::system_clock(),
    ));
    let reason = tokio::time::timeout(std::time::Duration::from_secs(30), logged.recv()).await;
    assert_eq!(
        reason.expect("the log gives no reason").unwrap(),
        format!(
            "the delivery to shard 1 failed: {}",
            ReceiverIsOlder(RECEIVER)
        )
    );
    stop.cancel();
    running.await.unwrap();
    assert!(fleet.pending(&row).await);
}

/// By the driver that the sender runs itself.
#[tokio::test(start_paused = true)]
async fn a_child_that_an_older_node_cannot_hold_starts_within_five_seconds_of_the_move() {
    let (errors, mut logged) = tokio::sync::mpsc::unbounded_channel();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(Unsettled(errors)));
    let fleet = Fleet::new().await;
    let unmoved = fleet.sender.unmoved_shards();
    unmoved.set(Some([RECEIVER].into()));
    let chosen = VersioningOverride::Pinned { version: version() };
    let command = fleet.child(Some(chosen), WorkflowIdReusePolicy::AllowDuplicate);
    let row = fleet.initiate(command, |_| {}).await;
    let held = &fleet.sender.repo.hold_discovery;
    held.store(false, Ordering::SeqCst);
    // The next try is then 64 seconds away.
    for _ in 0..6 {
        logged.recv().await.unwrap();
    }

    fleet.peers.move_shard().await;
    let moved = tokio::time::Instant::now();
    // Two seconds until the upgrade is looked at again, and two for the answer.
    tokio::time::advance(std::time::Duration::from_secs(4)).await;
    assert_eq!(fleet.current().await, None);
    unmoved.set(Some([].into()));
    let left = std::time::Duration::from_secs(5) - moved.elapsed();
    tokio::time::timeout(left, fleet.peers.applied.notified())
        .await
        .expect("the child starts in time");
    let child = fleet.current().await.unwrap();
    assert_eq!(child.parent_run_id, Some(fleet.source.run_id));
    assert!(logged.try_recv().is_err(), "the first try was enough");
    let runs = fleet
        .store
        .list_runs_for_namespace(fleet.source.namespace_id)
        .await
        .unwrap();
    assert_eq!(runs.len(), 2, "the parent and one child");
    drop(row);
}

// 0.9.1 takes a build without a deployment for a deployment without a name.
#[tokio::test]
async fn a_child_on_its_parents_assigned_build_waits_for_its_shard() {
    let fleet = Fleet::new().await;
    let command = fleet.child(None, WorkflowIdReusePolicy::AllowDuplicate);
    let assigned = BuildId("assigned".into());
    let build = Some(assigned.clone());
    let row = fleet
        .initiate(command, |state| state.build_id = build)
        .await;
    fleet.waits(&row, DeliveryPhase::ChildStart).await;
    assert_eq!(fleet.current().await, None);

    fleet.peers.move_shard().await;
    fleet.drive(&row).await.unwrap();
    let child = fleet.current().await.unwrap();
    let started = fleet
        .store
        .read_history_event(child.run_key, 1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(started.kind.inherited_build_id(), Some(&assigned));
    assert!(!fleet.pending(&row).await);
}

#[tokio::test]
async fn a_child_that_must_be_replaced_first_keeps_running() {
    let fleet = Fleet::new().await;
    let running = fleet.start_target(None, 0).await;
    let row = fleet
        .initiate(
            fleet.child(
                Some(VersioningOverride::AutoUpgrade),
                WorkflowIdReusePolicy::TerminateIfRunning,
            ),
            |_| {},
        )
        .await;
    fleet.waits(&row, DeliveryPhase::ChildReplace).await;
    assert_eq!(fleet.run(running.run_key).await, running);
    assert!(running.is_open());

    fleet.peers.move_shard().await;
    fleet.drive(&row).await.unwrap();
    assert_eq!(
        fleet.run(running.run_key).await.status,
        ExecutionStatus::Terminated
    );
    let child = fleet.current().await.unwrap();
    assert_ne!(child.run_key, running.run_key);
    assert!(child.is_open());
    assert_eq!(
        child.versioning_override(),
        Some(&VersioningOverride::AutoUpgrade)
    );
    assert!(!fleet.pending(&row).await);
}

// An older owner would copy altered text into the child, which could then never
// decode its payloads.
#[tokio::test]
async fn binary_metadata_waits_in_a_childs_start() {
    for replaces in [false, true] {
        for place in ["input", "header", "memo"] {
            let fleet = Fleet::new().await;
            let (policy, phase) = if replaces {
                fleet.start_target(None, 0).await;
                (
                    WorkflowIdReusePolicy::TerminateIfRunning,
                    DeliveryPhase::ChildReplace,
                )
            } else {
                (
                    WorkflowIdReusePolicy::AllowDuplicate,
                    DeliveryPhase::ChildStart,
                )
            };
            let mut command = fleet.child(None, policy);
            let WorkflowCommand::StartChildWorkflow {
                input,
                header,
                memo,
                ..
            } = &mut command
            else {
                unreachable!()
            };
            let named = || [("key".to_owned(), coded())].into();
            match place {
                "input" => input.0.push(coded()),
                "header" => *header = Some(Headers(named())),
                _ => *memo = Memo(named()),
            }
            let row = fleet.initiate(command, |_| {}).await;
            fleet.waits(&row, phase).await;

            fleet.peers.move_shard().await;
            fleet.drive(&row).await.unwrap();
            let child = fleet.current().await.unwrap();
            assert_eq!(child.parent_run_id, Some(fleet.source.run_id));
            let started = fleet
                .store
                .read_history_event(child.run_key, 1)
                .await
                .unwrap()
                .unwrap();
            assert!(holds(&started, &coded()), "{place}, {started:?}");
            assert!(!fleet.pending(&row).await);
        }
    }
}

#[tokio::test]
async fn binary_metadata_waits_in_a_signal() {
    for child_only in [false, true] {
        for in_header in [false, true] {
            let fleet = Fleet::new().await;
            let target = fleet.start_target(Some(fleet.source.run_id), 0).await;
            let command = coded_signal(&fleet.target, child_only, in_header);
            let row = fleet.initiate(command, |_| {}).await;
            fleet.waits(&row, DeliveryPhase::External).await;

            fleet.peers.move_shard().await;
            fleet.drive(&row).await.unwrap();
            assert_eq!(fleet.recorded().await, Some(Ok(())));
            let history = fleet.store.read_history(target.run_key, 0, 100).await;
            let arrived = |event: &&HistoryEvent| holds(event, &coded());
            assert_eq!(history.unwrap().iter().filter(arrived).count(), 1);
        }
    }
}

// The payloads don't matter to the answer that a stranger's sender gets.
#[tokio::test]
async fn a_signal_with_binary_metadata_spares_a_stranger_at_once() {
    let fleet = Fleet::new().await;
    let stranger = fleet.start_target(None, 0).await;
    let command = coded_signal(&fleet.target, true, false);
    let row = fleet.initiate(command, |_| {}).await;
    fleet.drive(&row).await.unwrap();
    assert_eq!(fleet.seen(), [DECLINED]);
    assert_eq!(fleet.current().await, Some(stranger));
    let refused = Err(EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND.to_owned());
    assert_eq!(fleet.recorded().await, Some(refused));
}

fn coded_signal(target: &StartRequest, child_only: bool, in_header: bool) -> WorkflowCommand {
    let mut command = ForChildren::Signal.command(target, None);
    let WorkflowCommand::SignalExternalWorkflowExecution {
        child_workflow_only,
        input,
        header,
        ..
    } = &mut command
    else {
        unreachable!()
    };
    *child_workflow_only = child_only;
    if in_header {
        *header = Some(Headers([("key".to_owned(), coded())].into()));
    } else {
        input.0.push(coded());
    }
    command
}

#[tokio::test]
async fn binary_metadata_waits_in_a_result() {
    let coded_list = || Payloads(vec![coded()]);
    for command in [
        WorkflowCommand::CompleteWorkflow {
            result: coded_list(),
        },
        WorkflowCommand::FailWorkflow { failure: coded() },
        WorkflowCommand::CancelWorkflow {
            details: Some(coded_list()),
        },
    ] {
        let fleet = Fleet::new().await;
        let (parent, child) = fleet.source_as_child().await;
        fleet.work(&child, command, |_| {}).await;
        let result = fleet.stored_result().await;
        let error = fleet.drive_result(result).await.unwrap_err();
        assert_eq!(
            error.downcast_ref::<ReceiverIsOlder>(),
            Some(&ReceiverIsOlder(RECEIVER)),
            "{error:#}"
        );
        assert_eq!(fleet.seen(), [(DeliveryPhase::ChildResult, true)]);
        assert_eq!(fleet.current().await.as_ref(), Some(&parent));
        let stored = fleet.store.load_intent(result.key).await.unwrap();
        assert!(stored.is_some(), "the result waits");

        fleet.peers.move_shard().await;
        fleet.drive_result(result).await.unwrap();
        assert!(fleet.current().await.unwrap().children.is_empty());
        let new = fleet
            .store
            .read_history(parent.run_key, parent.last_event_id, 100)
            .await
            .unwrap();
        assert!(new.iter().any(|event| holds(event, &coded())), "{new:?}");
        let stored = fleet.store.load_intent(result.key).await.unwrap();
        assert!(stored.is_none());
    }
}

// 0.9.1 knows a child that it reset by the new run and the parent knows it by its first
// run, so an older owner would drop the result.
#[tokio::test]
async fn the_result_of_a_child_that_the_release_before_reset_waits() {
    let fleet = Fleet::new().await;
    let (parent, child) = fleet.source_as_child().await;
    let first = RunId::new();
    let initiated = child.parent_initiated_event_id;
    let signal = SignalRequest {
        signal_name: "paid".into(),
        input: Payloads::default(),
        header: None,
        links: Vec::new(),
        request: RequestContext::unattributed(child.now),
        now: child.now,
    };
    let parent = apply(
        &fleet.store,
        parent.run_key,
        Command::Signal(signal),
        |state| state.children.get_mut(&initiated).unwrap().child_run_id = Some(first),
    )
    .await;
    let command = WorkflowCommand::CompleteWorkflow {
        result: Payloads::default(),
    };
    fleet
        .work(&child, command, |state| {
            state.first_execution_run_id = None;
            state.original_execution_run_id = Some(first);
        })
        .await;
    let result = fleet.stored_result().await;
    let error = fleet.drive_result(result).await.unwrap_err();
    assert_eq!(
        error.downcast_ref::<ReceiverIsOlder>(),
        Some(&ReceiverIsOlder(RECEIVER)),
        "{error:#}"
    );
    assert_eq!(fleet.seen(), [(DeliveryPhase::ChildResult, true)]);
    assert_eq!(fleet.current().await.as_ref(), Some(&parent));
    let stored = fleet.store.load_intent(result.key).await.unwrap();
    assert!(stored.is_some(), "the result waits");

    fleet.peers.move_shard().await;
    fleet.drive_result(result).await.unwrap();
    assert!(fleet.current().await.unwrap().children.is_empty());
    let stored = fleet.store.load_intent(result.key).await.unwrap();
    assert!(stored.is_none());
}

/// By the driver that the sender runs itself.
#[tokio::test(start_paused = true)]
async fn a_close_policy_for_a_child_that_the_release_before_reset_waits() {
    let fleet = Fleet::new().await;
    fleet.peers.other_run.store(true, Ordering::SeqCst);
    let first = RunId::new();
    let command = fleet.child(None, WorkflowIdReusePolicy::AllowDuplicate);
    let parent = fleet
        .work(&fleet.source, command, |state| {
            state.children.values_mut().next().unwrap().child_run_id = Some(first);
        })
        .await;
    let (&initiated, _) = parent.children.first_key_value().unwrap();
    let child = child_of(&fleet.source, fleet.source.run_id, initiated, &fleet.target);
    let child = apply(
        &fleet.store,
        child.run_key,
        Command::Start(child.clone()),
        |state| {
            state.first_execution_run_id = None;
            state.original_execution_run_id = Some(first);
        },
    )
    .await;
    apply(&fleet.store, parent.run_key, terminate(), |_| {}).await;
    let held = &fleet.sender.repo.hold_discovery;
    held.store(false, Ordering::SeqCst);
    let within = std::time::Duration::from_secs(10);
    for _ in 0..3 {
        tokio::time::timeout(within, fleet.peers.refused.notified())
            .await
            .expect("the policy goes to the older node again and again");
    }
    assert_eq!(fleet.current().await, Some(child));

    fleet.peers.move_shard().await;
    tokio::time::timeout(within, fleet.peers.applied.notified())
        .await
        .expect("the policy applies after the move");
    let child = fleet.current().await.unwrap();
    assert_eq!(child.status, ExecutionStatus::Terminated);
}

// A parent never sees the details of its child's termination.
#[tokio::test]
async fn a_result_that_an_older_node_can_hold_does_not_wait() {
    let text = Payload {
        metadata: [("encoding".to_owned(), b"json/plain".to_vec())].into(),
        ..coded()
    };
    for ends in [
        Some(WorkflowCommand::CompleteWorkflow {
            result: Payloads(vec![text.clone()]),
        }),
        Some(WorkflowCommand::CancelWorkflow {
            details: Some(Payloads(vec![text])),
        }),
        None,
    ] {
        let fleet = Fleet::new().await;
        let (_, child) = fleet.source_as_child().await;
        if let Some(command) = ends {
            fleet.work(&child, command, |_| {}).await;
        } else {
            let run = child.run_key;
            apply(&fleet.store, run, Command::Start(child), |_| {}).await;
            let Command::Terminate(mut request) = terminate() else {
                unreachable!()
            };
            request.details = Some(Payloads(vec![coded()]));
            apply(&fleet.store, run, Command::Terminate(request), |_| {}).await;
        }
        let result = fleet.stored_result().await;
        fleet.drive_result(result).await.unwrap();
        assert_eq!(fleet.seen(), [(DeliveryPhase::ChildResult, false)]);
        assert!(fleet.current().await.unwrap().children.is_empty());
    }
}

// Neither the flag to inherit a build nor a worker's stamp is worth a wait.
#[tokio::test]
async fn an_ordinary_child_does_not_wait() {
    for stamp in [
        None,
        Some(WorkerVersionStamp {
            build_id: "stamp".into(),
            use_versioning: true,
        }),
    ] {
        let fleet = Fleet::new().await;
        let command = fleet.child(None, WorkflowIdReusePolicy::AllowDuplicate);
        let row = fleet
            .initiate(command, |state| {
                state
                    .versioning_info
                    .get_or_insert_default()
                    .most_recent_worker_version_stamp = stamp;
            })
            .await;
        fleet.drive(&row).await.unwrap();
        assert_eq!(fleet.seen(), [(DeliveryPhase::ChildStart, false)]);
        let child = fleet.current().await.unwrap();
        assert_eq!(child.parent_run_id, Some(fleet.source.run_id));
        assert!(!fleet.pending(&row).await);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ForChildren {
    Signal,
    Cancel,
    CancelWithReason,
}

impl ForChildren {
    const ALL: [Self; 3] = [Self::Signal, Self::Cancel, Self::CancelWithReason];

    /// To the target's current run, or to the run that is named.
    fn command(self, target: &StartRequest, run: Option<RunId>) -> WorkflowCommand {
        match self {
            Self::Signal => WorkflowCommand::SignalExternalWorkflowExecution {
                child_workflow_only: true,
                target_namespace_id: target.namespace_id,
                target_namespace: None,
                target_workflow_id: target.workflow_id.clone(),
                target_run_id: run,
                signal_name: "paid".into(),
                input: Payloads::default(),
                header: None,
                control: String::new(),
            },
            Self::Cancel | Self::CancelWithReason => {
                WorkflowCommand::RequestCancelExternalWorkflowExecution {
                    reason: if self == Self::Cancel {
                        String::new()
                    } else {
                        "order withdrawn".into()
                    },
                    child_workflow_only: true,
                    target_namespace_id: target.namespace_id,
                    target_namespace: None,
                    target_workflow_id: target.workflow_id.clone(),
                    target_run_id: run,
                    control: String::new(),
                }
            }
        }
    }

    fn arrived(self, target: &WorkflowState) -> bool {
        match self {
            Self::Signal => target.signal_count == 1,
            Self::Cancel | Self::CancelWithReason => target.cancel_requested,
        }
    }
}

const DECLINED: (DeliveryPhase, bool) = (DeliveryPhase::External, true);
const OLD_NUMBER: (DeliveryPhase, bool) = (DeliveryPhase::External, false);

async fn reaches_a_child(work: ForChildren) {
    let fleet = Fleet::new().await;
    fleet.start_target(Some(fleet.source.run_id), 0).await;
    let row = fleet
        .initiate(work.command(&fleet.target, None), |_| {})
        .await;
    fleet.drive(&row).await.unwrap();
    assert_eq!(fleet.seen(), [DECLINED, OLD_NUMBER]);
    assert!(work.arrived(&fleet.current().await.unwrap()));
    assert_eq!(fleet.recorded().await, Some(Ok(())));
}

#[tokio::test]
async fn a_signal_for_children_only_reaches_a_child_on_an_older_node() {
    reaches_a_child(ForChildren::Signal).await;
}

#[tokio::test]
async fn a_cancel_for_children_only_reaches_a_child_on_an_older_node() {
    reaches_a_child(ForChildren::Cancel).await;
    reaches_a_child(ForChildren::CancelWithReason).await;
}

/// The sender's own check gives what an owner of this release answers, and the
/// older owner never gets the work.
async fn spares_a_stranger(work: ForChildren) {
    for parent in [None, Some(RunId::new())] {
        for signals in [0, MAXIMUM_SIGNALS_PER_EXECUTION] {
            let cause = if work == ForChildren::Signal && signals > 0 {
                SIGNAL_COUNT_LIMIT_EXCEEDED
            } else {
                EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND
            };
            for moved in [false, true] {
                let fleet = Fleet::new().await;
                if moved {
                    fleet.peers.move_shard().await;
                }
                let stranger = fleet.start_target(parent, signals).await;
                let row = fleet
                    .initiate(work.command(&fleet.target, None), |_| {})
                    .await;
                fleet.drive(&row).await.unwrap();
                assert_eq!(fleet.seen(), [DECLINED]);
                assert_eq!(fleet.current().await, Some(stranger));
                assert_eq!(
                    fleet.recorded().await,
                    Some(Err(cause.to_owned())),
                    "{parent:?}, {signals} signals, moved: {moved}"
                );
            }
        }
    }
}

#[tokio::test]
async fn a_signal_for_children_only_spares_a_stranger_on_an_older_node() {
    spares_a_stranger(ForChildren::Signal).await;
}

#[tokio::test]
async fn a_cancel_for_children_only_spares_a_stranger_on_an_older_node() {
    spares_a_stranger(ForChildren::Cancel).await;
    spares_a_stranger(ForChildren::CancelWithReason).await;
}

// A signal to a closed run is refused and a cancellation of one succeeds, whoever
// sent it and whichever release the owner runs.
#[tokio::test]
async fn a_child_that_closes_after_the_check() {
    for work in ForChildren::ALL {
        for (child, moved) in [(true, false), (true, true), (false, false), (false, true)] {
            let fleet = Fleet::new().await;
            if moved {
                fleet.peers.move_shard().await;
            }
            let parent = child.then_some(fleet.source.run_id);
            let target = fleet.start_target(parent, 0).await;
            if child {
                // The older owner has declined and the sender has checked by then.
                *fleet.peers.closes.lock().unwrap() = Some(target.run_key);
            } else {
                apply(&fleet.store, target.run_key, terminate(), |_| {}).await;
            }
            let row = fleet
                .initiate(work.command(&fleet.target, None), |_| {})
                .await;
            fleet.drive(&row).await.unwrap();
            let expected: &[_] = if moved {
                &[DECLINED]
            } else {
                &[DECLINED, OLD_NUMBER]
            };
            assert_eq!(fleet.seen(), expected);
            let target = fleet.current().await.unwrap();
            assert_eq!(target.status, ExecutionStatus::Terminated);
            assert!(!work.arrived(&target));
            assert_eq!(
                fleet.recorded().await,
                Some(if work == ForChildren::Signal {
                    Err(EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND.to_owned())
                } else {
                    Ok(())
                }),
                "{work:?}, child: {child}, moved: {moved}"
            );
        }
    }
}

#[tokio::test]
async fn a_target_that_cannot_be_checked_is_left_alone() {
    let fleet = Fleet::new().await;
    let child = fleet.start_target(Some(fleet.source.run_id), 0).await;
    let row = fleet
        .initiate(ForChildren::Signal.command(&fleet.target, None), |_| {})
        .await;
    *fleet.sender.repo.missed_load.lock().unwrap() = Some(child.run_key);
    fleet.drive(&row).await.unwrap_err();
    assert_eq!(fleet.seen(), [DECLINED]);
    assert_eq!(fleet.current().await, Some(child));
    assert_eq!(fleet.recorded().await, None);
    assert!(fleet.pending(&row).await);

    fleet.drive(&row).await.unwrap();
    assert_eq!(fleet.current().await.unwrap().signal_count, 1);
    assert_eq!(fleet.recorded().await, Some(Ok(())));
}

#[tokio::test]
async fn a_named_run_and_another_namespace_get_the_same_check() {
    for (named, abroad) in [(true, false), (false, true), (true, true)] {
        for (work, child) in ForChildren::ALL
            .into_iter()
            .flat_map(|work| [(work, true), (work, false)])
        {
            let namespace = NamespaceId::new();
            let target = if abroad {
                NamespaceId::new()
            } else {
                namespace
            };
            let fleet = Fleet::between(namespace, target).await;
            let before = fleet
                .start_target(child.then_some(fleet.source.run_id), 0)
                .await;
            let command = work.command(&fleet.target, named.then_some(before.run_id));
            let row = fleet.initiate(command, |_| {}).await;
            fleet.drive(&row).await.unwrap();
            let after = fleet.current().await.unwrap();
            let recorded = fleet.recorded().await;
            let case = format!("{work:?}, child: {child}, named: {named}, abroad: {abroad}");
            if child {
                assert_eq!(fleet.seen(), [DECLINED, OLD_NUMBER], "{case}");
                assert!(work.arrived(&after), "{case}");
                assert_eq!(recorded, Some(Ok(())), "{case}");
            } else {
                assert_eq!(fleet.seen(), [DECLINED], "{case}");
                assert_eq!(after, before, "{case}");
                let refused = Err(EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND.to_owned());
                assert_eq!(recorded, Some(refused), "{case}");
            }
        }
    }
}

// Else the sender would record for good that its child doesn't exist.
#[tokio::test]
async fn a_child_that_replaces_a_stranger_during_the_check_is_found() {
    for work in ForChildren::ALL {
        let fleet = Fleet::new().await;
        let stranger = fleet.start_target(None, 0).await;
        let mut child = fleet.target_start(Some(fleet.source.run_id));
        child.run_id = RunId::new();
        child.run_key = RunKey::derive(child.namespace_id, &child.workflow_id, child.run_id);
        let close = BasicKernel
            .apply(LoadedRun::Existing(stranger.clone()), terminate())
            .unwrap();
        let start = BasicKernel
            .apply(LoadedRun::Absent, Command::Start(child.clone()))
            .unwrap();
        let row = fleet
            .initiate(work.command(&fleet.target, None), |_| {})
            .await;
        *fleet.sender.repo.after_load.lock().unwrap() =
            Some((stranger.run_key, vec![close, start]));
        let error = fleet.drive(&row).await.unwrap_err();
        assert!(
            matches!(
                error.downcast_ref::<RecoveryError>(),
                Some(RecoveryError::Obsolete)
            ),
            "{error:#}"
        );
        assert_eq!(fleet.recorded().await, None);
        assert!(fleet.pending(&row).await);

        fleet.drive(&row).await.unwrap();
        assert_eq!(fleet.seen(), [DECLINED, DECLINED, OLD_NUMBER]);
        let current = fleet.current().await.unwrap();
        assert_eq!(current.run_key, child.run_key);
        assert!(work.arrived(&current));
        assert_eq!(fleet.recorded().await, Some(Ok(())));
    }
}

// The new owner reads the whole event, whichever number brings the reference.
#[tokio::test]
async fn a_shard_that_moves_after_the_check_loses_nothing() {
    for work in ForChildren::ALL {
        let fleet = Fleet::new().await;
        let child = fleet.start_target(Some(fleet.source.run_id), 0).await;
        let row = fleet
            .initiate(work.command(&fleet.target, None), |_| {})
            .await;
        fleet.peers.moves.store(true, Ordering::SeqCst);
        fleet.drive(&row).await.unwrap();
        assert!(fleet.peers.moved.load(Ordering::SeqCst));
        assert_eq!(fleet.seen(), [DECLINED, OLD_NUMBER]);
        assert!(work.arrived(&fleet.current().await.unwrap()));
        assert_eq!(fleet.recorded().await, Some(Ok(())));
        if work == ForChildren::CancelWithReason {
            let history = fleet.store.read_history(child.run_key, 0, 100).await;
            assert!(history.unwrap().iter().any(|event| matches!(
                &event.kind,
                HistoryEventKind::WorkflowExecutionCancelRequested { reason, .. }
                    if reason == "order withdrawn"
            )));
        }
    }
}
