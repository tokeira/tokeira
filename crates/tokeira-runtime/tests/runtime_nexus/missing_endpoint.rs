//! Operations that an upgrade from 0.9.1 brings along without their endpoint.
//!
//! 0.9.1 kept the endpoints in the memory of a node, so an operator has to create
//! them again. What was scheduled before the end of the upgrade waits for that
//! and writes nothing meanwhile. What comes later fails for good, as at v1.32.0.

use std::collections::BTreeMap;

use tokeira_clock::Clock;
use tokeira_kernel::{
    CommandAnnotations, LoadedRun, Transition, VersioningBehavior, WorkerDeploymentVersionRef,
    WorkflowState, WorkflowVersioningInfo,
};
use tokeira_runtime::{
    InMemoryActivityBroker, InMemoryBroker, NexusTaskBroker, WorkerComputeQueueMetrics,
    WorkerComputeQueueSampler,
};
use tokeira_storage::{
    ControlRepository as _, InMemoryWorkerComputeRepository, WorkerComputeQueueSample,
    WorkerComputeRepository as _, WriteFence, tokio_store_clock,
};
use tokeira_types::{
    BuildId, ControllerInstanceKey, DeploymentId, IncarnationId, WorkerComputeQueueKey,
    WorkerComputeTaskType,
};
use tokio::{
    sync::mpsc::UnboundedReceiver,
    time::{Duration, Instant},
};

use super::*;

#[path = "renamed_endpoint.rs"]
mod renamed_endpoint;

/// How long a node waits before it looks for a missing endpoint again.
const LOOK_AGAIN: Duration = Duration::from_secs(30);
/// The next look, with the time until the driver has found the due row.
const NEXT_LOOK: Duration = Duration::from_secs(31);

type Node = TokeiraRuntime<InMemoryStore>;

/// Let the clock run for `time`.
async fn pass(time: Duration) {
    let _ = tokio::time::timeout(time, std::future::pending::<()>()).await;
}

/// Let the clock run until `done`, and return how long that took.
async fn until(mut done: impl AsyncFnMut() -> bool) -> Duration {
    let began = Instant::now();
    while !done().await {
        assert!(began.elapsed() < Duration::from_secs(300), "it never comes");
        pass(Duration::from_millis(100)).await;
    }
    began.elapsed()
}

fn call(id: &str, endpoint: &str, within: Option<time::Duration>) -> WorkflowCommand {
    WorkflowCommand::ScheduleNexusOperation {
        operation_id: id.into(),
        endpoint: endpoint.into(),
        service: "charge".into(),
        operation: "authorize".into(),
        input: payloads("input"),
        schedule_to_close_timeout: within,
        schedule_to_start_timeout: None,
        start_to_close_timeout: None,
    }
}

/// One store with its nodes. The endpoints are in a store of their own, which says
/// when it is asked for one.
struct World {
    clock: Arc<dyn Clock>,
    endpoints: Arc<SometimesSilent>,
    looks: UnboundedReceiver<(String, Instant)>,
    store: Arc<InMemoryStore>,
    client: Arc<MockNexusClient>,
    ns: NamespaceId,
    shards: u32,
    /// Whether the scheduled events get the IDs of their endpoints, as this release
    /// writes them. 0.9.1 wrote the name once more.
    events_have_ids: bool,
}

impl World {
    /// A store that this release has created.
    fn new(shards: u32) -> Self {
        let clock = tokio_store_clock();
        let store = || InMemoryStore::with_shard_count(shards).with_clock(clock.clone());
        let (asked, looks) = tokio::sync::mpsc::unbounded_channel();
        Self {
            endpoints: Arc::new(SometimesSilent {
                endpoints: store(),
                silent: AtomicBool::new(false),
                silent_on_the_end: AtomicBool::new(false),
                after_a_miss: Mutex::default(),
                asked,
            }),
            looks,
            store: Arc::new(store()),
            client: Arc::new(MockNexusClient::new(
                NexusStartResult::AsyncAccepted {
                    operation_token: "handler".into(),
                    links: Vec::new(),
                },
                true,
            )),
            ns: NamespaceId(Uuid::from_u128(1)),
            shards,
            events_have_ids: true,
            clock,
        }
    }

    /// A store of 0.9.1 whose upgrade isn't finished.
    async fn after_0_9_1(shards: u32) -> Self {
        let mut world = Self::new(shards);
        world.events_have_ids = false;
        world.endpoints.endpoints.make_previous_store().await;
        world
    }

    async fn finish_upgrade(&self) -> Result<()> {
        // An operation is older than the end of the upgrade, if only by a little.
        pass(Duration::from_secs(1)).await;
        self.endpoints.endpoints.record_upgrade_finished().await?;
        pass(Duration::from_secs(1)).await;
        Ok(())
    }

    async fn node(&self, owner: &str, homes: impl IntoIterator<Item = u32>) -> Result<Node> {
        let node = TokeiraRuntime::new_with_nexus_and_shards_and_endpoint(
            self.store.clone(),
            2,
            LaneConfig {
                controller_managed_placement: true,
                ..Default::default()
            },
            TimerScannerConfig::default(),
            WorkflowTimeoutScannerConfig::default(),
            ActivityTimeoutScannerConfig::default(),
            NexusTimeoutScannerConfig::default(),
            NexusEndpointRegistry::new(self.endpoints.clone()),
            self.client.clone(),
            NexusCompletionDeps {
                config: NexusCompletionRuntimeConfig {
                    callback_url_template: Some(CALLBACK_TEMPLATE.to_owned()),
                    ..Default::default()
                },
                ..Default::default()
            },
            self.shards,
            owner.into(),
            "127.0.0.1:0".into(),
            false,
            Some(Arc::new(CallbackNamespaces)),
            self.clock.clone(),
        );
        for home in homes {
            node.acquire_shard(ShardId(home)).await?;
        }
        Ok(node)
    }

    /// `node` gives the shard up in order, so that another can have it at once.
    async fn give_up(&self, node: &Node, owner: &str, home: u32) -> Result<()> {
        let home = ShardId(home);
        let epoch = node.acquire_shard(home).await?;
        node.relinquish_shard(home).await;
        self.store
            .relinquish_bundle(home, owner.into(), epoch)
            .await?;
        Ok(())
    }

    /// Start a workflow whose first decision is `commands`. Its task queue has its
    /// name, so that a poll can't get another one's task.
    async fn run(
        &self,
        node: &Node,
        workflow: &str,
        commands: Vec<WorkflowCommand>,
    ) -> Result<RunKey> {
        let mut start = start_request(self.ns, WorkflowId(workflow.into()), workflow);
        start.task_queue = TaskQueueName(workflow.into());
        start.run_key = RunKey::derive(self.ns, &start.workflow_id, start.run_id);
        start.now = self.clock.now();
        start.request.received_at = start.now;
        let run = applied_state(&node.start_workflow(start).await?).run_key;
        self.decide(node, workflow, commands).await?;
        Ok(run)
    }

    /// Answer the workflow task that is open.
    async fn decide(
        &self,
        node: &Node,
        workflow: &str,
        commands: Vec<WorkflowCommand>,
    ) -> Result<()> {
        let task = poll_wft(node, self.ns, workflow).await?;
        let mut annotations = BTreeMap::new();
        for (index, command) in commands.iter().enumerate() {
            if let WorkflowCommand::ScheduleNexusOperation { endpoint, .. } = command
                && self.events_have_ids
                && let Some(endpoint) = self.endpoints.endpoints.find_by_name(endpoint).await?
            {
                let annotation = CommandAnnotations {
                    nexus_endpoint_id: endpoint.id,
                    ..Default::default()
                };
                annotations.insert(index, annotation);
            }
        }
        finish_at(node, task, commands, annotations, self.clock.now()).await
    }

    async fn state(&self, run: RunKey) -> WorkflowState {
        match self.store.load_run(run).await.unwrap() {
            LoadedRun::Existing(state) => state,
            LoadedRun::Absent => panic!("the run is stored"),
        }
    }

    async fn states(&self, runs: &[RunKey]) -> Vec<WorkflowState> {
        let mut states = Vec::new();
        for run in runs {
            states.push(self.state(*run).await);
        }
        states
    }

    /// How many operations of `runs` their handler has accepted.
    async fn started(&self, runs: &[RunKey]) -> usize {
        let states = self.states(runs).await;
        let operations = states
            .iter()
            .flat_map(|s| s.pending_nexus_operations.values());
        operations.filter(|operation| operation.started).count()
    }

    async fn tells(&self, run: RunKey, wanted: impl Fn(&HistoryEventKind) -> bool) -> bool {
        let history = self.store.read_history(run, 0, 256).await.unwrap();
        history.iter().any(|event| wanted(&event.kind))
    }

    /// An operator creates the endpoint, through any node.
    async fn create(&self, name: &str) -> Result<()> {
        let url = format!("http://{name}");
        self.create_for(name, NexusEndpointSpecTarget::External { url })
            .await
    }

    async fn create_for(&self, name: &str, target: NexusEndpointSpecTarget) -> Result<()> {
        let spec = NexusEndpointSpec {
            name: name.into(),
            description: Vec::new(),
            target,
        };
        self.endpoints.endpoints.create(spec, 1).await?;
        Ok(())
    }

    /// Have the workers of `version` run the workflow from now on.
    async fn pin(&self, run: RunKey, version: &WorkerDeploymentVersionRef) -> Result<()> {
        let mut state = self.state(run).await;
        let expected_seq = state.transition_seq;
        state.transition_seq = expected_seq.next();
        state.versioning_info = Some(WorkflowVersioningInfo {
            behavior: VersioningBehavior::Pinned,
            deployment_version: Some(version.clone()),
            ..Default::default()
        });
        let transition = Transition {
            expected_seq,
            next_state: state,
            history_events: Default::default(),
            event_principals: Default::default(),
            request_dedupe_ops: Default::default(),
            activity_ops: Default::default(),
            timer_ops: Default::default(),
            dispatch_ops: Default::default(),
            events_numbered_at_close: 0,
            workflow_task_heartbeat_timed_out: false,
            growth_limits: None,
            current_run_seen: None,
        };
        let pinned = self
            .store
            .commit_transition(run, transition, WriteFence::Unfenced)
            .await?;
        assert!(matches!(pinned, CommitResult::Applied { .. }), "{pinned:?}");
        Ok(())
    }

    /// Remove the endpoint, and wait until no node has it in memory any more.
    async fn delete(&self, name: &str) -> Result<()> {
        let found = self.endpoints.endpoints.find_by_name(name).await?;
        let id = found.expect("the endpoint is there").id;
        self.endpoints.endpoints.delete(&id).await?;
        pass(Duration::from_secs(2)).await;
        Ok(())
    }

    /// When a node has looked for each endpoint since the last call.
    fn looks(&mut self) -> BTreeMap<String, Vec<Instant>> {
        let mut looks = BTreeMap::<_, Vec<_>>::new();
        while let Ok((name, at)) = self.looks.try_recv() {
            looks.entry(name).or_default().push(at);
        }
        looks
    }

    /// Schedule an operation now and have it started, and return its run. The
    /// endpoint is gone again after that.
    async fn started_run(&self, node: &Node, workflow: &str, endpoint: &str) -> Result<RunKey> {
        self.create(endpoint).await?;
        let run = self
            .run(node, workflow, vec![call("op", endpoint, None)])
            .await?;
        until(async || self.started(&[run]).await == 1).await;
        self.delete(endpoint).await?;
        Ok(run)
    }

    async fn request_cancel(&self, node: &Node, run: RunKey) -> Result<()> {
        let state = self.state(run).await;
        let scheduled_event_id = state.pending_nexus_operations["op"].scheduled_event_id;
        let cancel = WorkflowCommand::CancelNexusOperation { scheduled_event_id };
        self.decide(node, &state.task_queue.0, vec![cancel]).await
    }

    /// From now on the handlers accept each call.
    fn accept_calls(&self) {
        let mut handler = self.client.state.lock().unwrap();
        handler.cancel_ok = true;
        handler.start_result = NexusStartResult::AsyncAccepted {
            operation_token: "handler".into(),
            links: Vec::new(),
        };
    }

    /// A cancel and a start of the endpoint "payments", in this order. Both pause
    /// after a failed attempt, and each further attempt fails too.
    async fn pausing(&self, node: &Node) -> Result<[RunKey; 2]> {
        let commands = || vec![call("op", "payments", None)];
        let started = self.run(node, "started", commands()).await?;
        until(async || self.started(&[started]).await == 1).await;
        {
            let mut handler = self.client.state.lock().unwrap();
            handler.cancel_ok = false;
            handler.start_result = NexusStartResult::HandlerError {
                error_type: "INTERNAL".into(),
                failure: None,
                retryable: true,
            };
        }
        let scheduled = self.run(node, "scheduled", commands()).await?;
        self.request_cancel(node, started).await?;
        let runs = [started, scheduled];
        until(async || {
            let states = self.states(&runs).await;
            pauses(&states).iter().all(Option::is_some)
        })
        .await;
        Ok(runs)
    }

    /// What is scheduled from now on doesn't wait: the first look is the last.
    async fn new_work_fails_at_once(&self, node: &Node) -> Result<()> {
        let a_second = Duration::from_secs(1);
        let canceled = self.started_run(node, "canceled", "refunds").await?;
        self.request_cancel(node, canceled).await?;
        let failed = |kind: &_| {
            matches!(
                kind,
                HistoryEventKind::NexusOperationCancelRequestFailed { .. }
            )
        };
        let took = until(async || self.tells(canceled, failed).await).await;
        assert!(took <= a_second, "{took:?}");

        let run = self
            .run(node, "new", vec![call("op", "payments", None)])
            .await?;
        let failed = |kind: &_| matches!(kind, HistoryEventKind::NexusOperationFailed { .. });
        let took = until(async || self.tells(run, failed).await).await;
        assert!(took <= a_second, "{took:?}");
        Ok(())
    }
}

/// When the next attempts of a cancel and of a start are due.
fn pauses(states: &[WorkflowState]) -> [Option<OffsetDateTime>; 2] {
    let operation = |index: usize| states[index].pending_nexus_operations["op"].clone();
    let cancel = operation(0).cancellation.and_then(|c| c.next_attempt_at);
    [cancel, operation(1).next_attempt_at]
}

fn is_started(kind: &HistoryEventKind) -> bool {
    matches!(kind, HistoryEventKind::NexusOperationStarted { .. })
}

fn is_canceled(kind: &HistoryEventKind) -> bool {
    matches!(
        kind,
        HistoryEventKind::NexusOperationCancelRequestCompleted { .. }
    )
}

// The node before had the endpoint in its memory, and the one after has nothing.
#[tokio::test(start_paused = true)]
async fn a_start_and_a_cancel_wait_for_the_endpoint_that_an_upgrade_left_behind() -> Result<()> {
    let mut world = World::after_0_9_1(1).await;
    let before = world.node("before", [0]).await?;
    let started = world.started_run(&before, "started", "payments").await?;
    // The store tells this node nothing, so the operation reaches the next one as it is.
    world.endpoints.silent.store(true, Ordering::SeqCst);
    let scheduled = world
        .run(&before, "scheduled", vec![call("op", "payments", None)])
        .await?;
    world.give_up(&before, "before", 0).await?;
    world.endpoints.silent.store(false, Ordering::SeqCst);
    world.finish_upgrade().await?;
    world.looks();

    let after = world.node("after", [0]).await?;
    world.request_cancel(&after, started).await?;
    let runs = [started, scheduled];
    let waiting = world.states(&runs).await;
    let operation = &waiting[1].pending_nexus_operations["op"];
    assert_eq!((operation.started, operation.attempt), (false, 0));
    pass(Duration::from_secs(20)).await;
    assert_eq!(world.states(&runs).await, waiting);
    assert!(after.nexus_task_broker().is_endpoint_missing("payments"));
    assert_eq!(world.looks()["payments"].len(), 1);
    assert_eq!(world.client.snapshot(), (1, 0));

    world.create("payments").await?;
    let took = until(async || {
        world.tells(scheduled, is_started).await && world.tells(started, is_canceled).await
    })
    .await;
    assert!(took <= NEXT_LOOK, "{took:?}");
    assert!(!after.nexus_task_broker().is_endpoint_missing("payments"));
    assert_eq!(world.client.snapshot(), (2, 1));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn the_operations_own_timeout_ends_the_wait_for_its_endpoint() -> Result<()> {
    let mut world = World::after_0_9_1(1).await;
    let node = world.node("node", [0]).await?;
    let within = Some(time::Duration::seconds(70));
    let run = world
        .run(&node, "caller", vec![call("op", "payments", within)])
        .await?;
    world.finish_upgrade().await?;
    let waiting = world.state(run).await;
    pass(Duration::from_secs(60)).await;
    assert_eq!(world.state(run).await, waiting);
    let timed_out = |kind: &_| matches!(kind, HistoryEventKind::NexusOperationTimedOut { .. });
    let took = until(async || world.tells(run, timed_out).await).await;
    assert!(took <= Duration::from_secs(10), "{took:?}");

    // Nobody waits any more, so nobody looks.
    world.looks();
    pass(LOOK_AGAIN * 3).await;
    assert!(world.looks().is_empty());
    assert_eq!(world.client.snapshot(), (0, 0));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn only_an_operation_from_before_the_upgrades_end_waits_for_its_endpoint() -> Result<()> {
    let created = World::new(1);
    let node = created.node("node", [0]).await?;
    created.new_work_fails_at_once(&node).await?;

    let upgraded = World::after_0_9_1(1).await;
    let node = upgraded.node("node", [0]).await?;
    let older = upgraded
        .run(&node, "older", vec![call("op", "payments", None)])
        .await?;
    upgraded.finish_upgrade().await?;
    let waiting = upgraded.state(older).await;
    // Both name the same endpoint, and the older one goes on waiting for it.
    upgraded.new_work_fails_at_once(&node).await?;
    pass(LOOK_AGAIN * 2).await;
    assert_eq!(upgraded.state(older).await, waiting);
    Ok(())
}

// Whether an operation waits is in the store as well. Without it nobody knows.
#[tokio::test(start_paused = true)]
async fn a_store_without_an_answer_ends_no_wait_and_fails_no_attempt() -> Result<()> {
    let mut world = World::after_0_9_1(1).await;
    let node = world.node("node", [0]).await?;
    world
        .endpoints
        .silent_on_the_end
        .store(true, Ordering::SeqCst);
    let mut runs = Vec::new();
    for workflow in ["one", "two", "three"] {
        let commands = vec![call("op", "payments", None)];
        runs.push(world.run(&node, workflow, commands).await?);
    }
    let scheduled = world.states(&runs).await;
    pass(Duration::from_secs(60)).await;
    assert_eq!(world.states(&runs).await, scheduled);
    assert!(!node.nexus_task_broker().is_endpoint_missing("payments"));

    world
        .endpoints
        .silent_on_the_end
        .store(false, Ordering::SeqCst);
    let took = until(async || node.nexus_task_broker().is_endpoint_missing("payments")).await;
    // The driver's longest pause after an error of its own node.
    assert!(took <= Duration::from_secs(65), "{took:?}");
    // By then all three wait.
    pass(Duration::from_secs(65)).await;

    // As long as the store is silent, they wait on, and only one of them asks.
    world.endpoints.silent.store(true, Ordering::SeqCst);
    world.looks();
    pass(Duration::from_secs(300)).await;
    let looks = world.looks().remove("payments").unwrap_or_default();
    assert!((9..=10).contains(&looks.len()), "{looks:?}");
    assert_eq!(world.states(&runs).await, scheduled);

    world.endpoints.silent.store(false, Ordering::SeqCst);
    world.create("payments").await?;
    let took = until(async || world.started(&runs).await == runs.len()).await;
    assert!(took <= NEXT_LOOK, "{took:?}");
    assert_eq!(world.client.snapshot(), (3, 0));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_thousand_operations_wait_without_a_write_and_with_one_look() -> Result<()> {
    const RUNS: usize = 50;
    const EACH: usize = 20;
    const NAMES: [&str; 2] = ["payments", "refunds"];
    let mut world = World::after_0_9_1(1).await;
    let node = world.node("node", [0]).await?;
    let mut runs = Vec::new();
    for run in 0..RUNS {
        let commands = (0..EACH)
            .map(|index| call(&format!("op-{index}"), NAMES[index % 2], None))
            .collect();
        runs.push(world.run(&node, &format!("caller-{run}"), commands).await?);
    }
    let scheduled = world.states(&runs).await;
    // The driver reads each of them once to learn which endpoint it needs.
    pass(Duration::from_secs(10)).await;
    world.looks();

    pass(Duration::from_secs(300)).await;
    world.finish_upgrade().await?;
    pass(Duration::from_secs(300)).await;
    assert_eq!(world.states(&runs).await, scheduled);
    let looks = world.looks();
    assert_eq!(looks.len(), NAMES.len());
    for (name, looks) in looks {
        assert!((19..=21).contains(&looks.len()), "{name}: {}", looks.len());
        for pair in looks.windows(2) {
            assert!(pair[1] - pair[0] >= LOOK_AGAIN, "{name}");
        }
    }

    for name in NAMES {
        world.create(name).await?;
    }
    let took = until(async || world.started(&runs).await == RUNS * EACH).await;
    assert!(took <= NEXT_LOOK + Duration::from_secs(30), "{took:?}");
    assert_eq!(world.client.snapshot(), (RUNS * EACH, 0));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn operations_that_wait_for_their_endpoint_can_move_with_their_shard() -> Result<()> {
    const MOVE: usize = 100;
    const EACH: usize = 2;
    // So many that the scan of all shards takes seconds and can't hide a late look.
    const SHARDS: u32 = 128;
    let mut world = World::after_0_9_1(SHARDS).await;
    let first = world.node("first", 0..SHARDS).await?;
    let ns = world.ns;
    let mut of_home = [0, 1].map(|home| {
        (0..)
            .map(|n| format!("caller-{n}"))
            .filter(move |workflow| {
                let workflow = workflow.as_bytes();
                tokeira_types::execution_home_bundle(ns.0.as_bytes(), workflow, SHARDS)
                    == ShardId(home)
            })
    });
    let [moves, stays] = &mut of_home;
    let mut runs = Vec::new();
    for workflow in moves.take(MOVE) {
        let commands = (0..EACH)
            .map(|index| call(&format!("op-{index}"), "payments", None))
            .collect();
        runs.push(world.run(&first, &workflow, commands).await?);
    }
    // Later than the others, so that they are ahead of it.
    pass(Duration::from_secs(1)).await;
    let workflow = stays.next().expect("a workflow of each shard");
    let commands = vec![call("op", "payments", None)];
    let stays = world.run(&first, &workflow, commands).await?;
    runs.push(stays);
    let scheduled = world.states(&runs).await;
    pass(Duration::from_secs(10)).await;
    world.finish_upgrade().await?;

    // The rows of the shard that has left are ahead, and don't delay the next look.
    world.give_up(&first, "first", 0).await?;
    let first_look = world.looks()["payments"][0];
    until(async || !world.looks.is_empty()).await;
    let took = world.looks()["payments"][0] - first_look;
    assert!(took <= LOOK_AGAIN + Duration::from_millis(300), "{took:?}");

    let second = world.node("second", [0]).await?;
    pass(Duration::from_secs(20)).await;
    assert_eq!(world.states(&runs).await, scheduled);
    for node in [&first, &second] {
        assert!(node.nexus_task_broker().is_endpoint_missing("payments"));
    }
    // Each node looks for itself.
    assert_eq!(world.looks()["payments"].len(), 1);

    world.create("payments").await?;
    let took = until(async || world.tells(stays, is_started).await).await;
    assert!(took <= NEXT_LOOK, "{took:?}");
    let all = MOVE * EACH + 1;
    let took = until(async || world.started(&runs).await == all).await;
    assert!(took <= NEXT_LOOK + Duration::from_secs(10), "{took:?}");
    assert_eq!(world.client.snapshot(), (all, 0));
    Ok(())
}

// The pause after a failed attempt ends with a write of its own, before anybody looks
// for the endpoint. It is the only one.
#[tokio::test(start_paused = true)]
async fn an_operation_that_pauses_after_a_failure_writes_once_and_then_waits() -> Result<()> {
    let mut world = World::after_0_9_1(1).await;
    let before = world.node("before", [0]).await?;
    world.create("payments").await?;
    let runs = world.pausing(&before).await?;
    let [started, scheduled] = runs;
    world.give_up(&before, "before", 0).await?;
    world.delete("payments").await?;
    world.finish_upgrade().await?;
    let pausing = world.states(&runs).await;
    assert!(pauses(&pausing).iter().all(Option::is_some));
    let calls = world.client.snapshot();
    world.looks();

    let after = world.node("after", [0]).await?;
    until(async || !world.looks.is_empty()).await;
    pass(Duration::from_secs(5)).await;
    let waiting = world.states(&runs).await;
    assert_eq!(pauses(&waiting), [None, None]);
    for (waiting, pausing) in waiting.iter().zip(&pausing) {
        assert_eq!(waiting.transition_seq, pausing.transition_seq.next());
    }
    pass(LOOK_AGAIN * 3).await;
    assert_eq!(world.states(&runs).await, waiting);
    assert!(after.nexus_task_broker().is_endpoint_missing("payments"));
    assert_eq!(world.client.snapshot(), calls);

    world.accept_calls();
    world.create("payments").await?;
    let took = until(async || {
        world.tells(scheduled, is_started).await && world.tells(started, is_canceled).await
    })
    .await;
    assert!(took <= NEXT_LOOK, "{took:?}");
    assert_eq!(world.client.snapshot(), (calls.0 + 1, calls.1 + 1));
    Ok(())
}

// A node remembers 4,096 waiting rows with their run, and of the others only until when
// they needn't be read.
#[tokio::test(start_paused = true)]
async fn more_operations_wait_than_a_node_remembers_rows() -> Result<()> {
    const RUNS: usize = 210;
    const EACH: usize = 20;
    let mut world = World::after_0_9_1(1).await;
    let node = world.node("node", [0]).await?;
    let mut runs = Vec::new();
    for run in 0..RUNS {
        let commands = (0..EACH)
            .map(|index| call(&format!("op-{index}"), "payments", None))
            .collect();
        runs.push(world.run(&node, &format!("caller-{run}"), commands).await?);
    }
    world.finish_upgrade().await?;
    let scheduled = world.states(&runs).await;
    pass(Duration::from_secs(60)).await;
    world.looks();

    pass(LOOK_AGAIN * 4).await;
    assert_eq!(world.states(&runs).await, scheduled);
    let looks = world.looks().remove("payments").unwrap_or_default();
    assert!((3..=5).contains(&looks.len()), "{looks:?}");
    assert_eq!(world.client.snapshot(), (0, 0));

    world.create("payments").await?;
    let all = RUNS * EACH;
    // The first ones go after the next look. All 4,200 take longer, for one shard makes
    // eight calls at once and reads each row that the node hadn't remembered.
    let took = until(async || world.client.snapshot().0 >= all).await;
    assert!(took <= NEXT_LOOK + LOOK_AGAIN * 2, "{took:?}");
    pass(Duration::from_secs(1)).await;
    assert_eq!(world.started(&runs).await, all);
    assert_eq!(world.client.snapshot(), (all, 0));
    Ok(())
}

// The count of the work that waits for a version's workers needs each endpoint's queue.
#[tokio::test(start_paused = true)]
async fn a_count_of_the_waiting_work_looks_once_for_each_endpoint() -> Result<()> {
    let mut world = World::after_0_9_1(1).await;
    let node = world.node("node", [0]).await?;
    let version = WorkerDeploymentVersionRef {
        deployment_name: "shop".into(),
        build_id: "one".into(),
    };
    let mut runs = Vec::new();
    for workflow in ["one", "two"] {
        let commands = ["payments", "refunds", "payments"]
            .iter()
            .enumerate()
            .map(|(index, endpoint)| call(&format!("op-{index}"), endpoint, None))
            .collect();
        runs.push(world.run(&node, workflow, commands).await?);
    }
    // As long as the node has the shard, it looks for the endpoints itself.
    world.give_up(&node, "node", 0).await?;
    for run in runs {
        world.pin(run, &version).await?;
    }

    let samples = Arc::new(InMemoryWorkerComputeRepository::default());
    let metrics = WorkerComputeQueueMetrics::default();
    let owner = ControllerInstanceKey {
        namespace_id: world.ns,
        deployment_name: DeploymentId(version.deployment_name),
        build_id: BuildId(version.build_id),
    };
    let queue = |task_type, name: &str| WorkerComputeQueueKey {
        namespace_id: owner.namespace_id,
        deployment_name: owner.deployment_name.clone(),
        build_id: owner.build_id.clone(),
        task_type,
        task_queue: TaskQueueName(name.into()),
    };
    // This queue has a sample in each pass that comes to its end.
    metrics.record_add(queue(WorkerComputeTaskType::Workflow, "orders"));
    let sampler = WorkerComputeQueueSampler::new(
        world.store.clone(),
        samples.clone(),
        InMemoryBroker::default(),
        InMemoryActivityBroker::default(),
        NexusTaskBroker::default(),
        NexusEndpointRegistry::new(world.endpoints.clone()),
        metrics,
        IncarnationId::new(),
    );
    let now = world.clock.now();
    let kept = async || samples.list_queue_samples(&owner, now).await;
    let backlog = |samples: &[WorkerComputeQueueSample]| -> BTreeMap<_, _> {
        let counts = samples.iter().map(|s| (s.key.clone(), s.backlog_count));
        counts.collect()
    };

    // Without an answer a part of the work would pass for all of it.
    world.endpoints.silent.store(true, Ordering::SeqCst);
    assert!(sampler.sample_once(&[ShardId(0)], now).await.is_err());
    assert_eq!(kept().await?, []);
    world.endpoints.silent.store(false, Ordering::SeqCst);

    // Nobody can work on an operation whose endpoint is missing.
    world.looks();
    let counted = sampler.sample_once(&[ShardId(0)], now).await?;
    let orders = (queue(WorkerComputeTaskType::Workflow, "orders"), 0);
    assert_eq!(backlog(&counted), BTreeMap::from([orders.clone()]));
    let looks = world.looks();
    assert_eq!(looks.len(), 2);
    assert!(looks.values().all(|looks| looks.len() == 1), "{looks:?}");

    let workers = NexusEndpointSpecTarget::Worker {
        namespace_name: "shop".into(),
        namespace_id: world.ns.0.to_string(),
        task_queue: "charges".into(),
    };
    world.create_for("payments", workers).await?;
    let counted = sampler.sample_once(&[ShardId(0)], now).await?;
    let charges = (queue(WorkerComputeTaskType::Nexus, "charges"), 4);
    assert_eq!(backlog(&counted), BTreeMap::from([orders, charges]));
    assert_eq!(kept().await?.len(), 2);
    Ok(())
}
