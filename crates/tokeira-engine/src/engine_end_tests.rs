//! Nothing is left of an engine, or of a build, that its host has let go of.
//!
//! Each task of an engine holds some of its parts, and most hold its store. A
//! task that never ends keeps them for as long as the process runs, so a host
//! that starts one engine after another would collect them.

use std::{
    net::SocketAddr,
    sync::{Arc, Weak},
    time::{Duration, Instant},
};

use prost::Message;
use tokeira_clock::{Clock, system_clock};
use tokeira_proto::{
    common::WorkflowType,
    public::temporal::api::{
        schedule::v1::{
            IntervalSpec, Schedule, ScheduleAction, ScheduleSpec, schedule_action::Action,
        },
        workflow::v1::NewWorkflowExecutionInfo,
    },
    taskqueue::TaskQueue,
    workflowservice::{
        CreateScheduleRequest, PollWorkflowTaskQueueRequest, StartWorkflowExecutionRequest,
        workflow_service_client::WorkflowServiceClient,
    },
};
use tokeira_storage::{
    BatchOperationKey, BatchOperationRepository as _, BatchOperationState, CallFault,
    InMemoryStore, LeaseCall, LeaseHolder, LeaseRepository as _, PlannedFault,
    StoredBatchOperation,
    dsql::{DsqlConnectionDirector, OwnershipAdmissionGate, OwnershipAdmissionState},
    schedule::{ScheduleLoad, ScheduleName, ScheduleRepository as _},
    tokio_store_clock,
};
use tokeira_types::{DEFAULT_NAMESPACE_ID, ShardId};
use tokio::{
    io::AsyncWriteExt as _,
    net::TcpStream,
    runtime::Handle,
    sync::{oneshot, watch},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;
use tonic::transport::Endpoint;

use super::{
    ChasmExtensions, ConstructedStack, EmbeddedShutdownCoordinator, Engine, InProcessGrpcRequest,
    TemporalEndpoint, TokeiraConfig,
    alone::{AloneStart, SHARD_RETRY_INTERVAL, tests::Log},
    membership_stop_tests::{OpenCall, SHARDS},
    node_claim::{Loss, NodeClaim, Phase},
    node_stop::NodeStorage,
    peer::delivery_harness::{Repository, TakeCall},
    server_stop::REQUEST_DRAIN_TIMEOUT,
    start_order_tests::{
        Node, Stores, begin_long_work, free_addr, let_others_run, repository, standalone_config,
        start, start_with, stop, unserviceable, until_answering,
    },
    successor::other_holder,
};

/// The tasks of this test's tokio runtime that haven't ended.
fn tasks() -> usize {
    Handle::current().metrics().num_alive_tasks()
}

/// Let every task that can end do so. Returns how many more there are than
/// `before`, and whether anything still holds `store`.
///
/// The clock stands still meanwhile, so what waits for a time counts as left.
async fn left<T: ?Sized>(before: usize, store: &Weak<T>) -> (usize, bool) {
    for _ in 0..1_000 {
        tokio::task::yield_now().await;
    }
    (tasks() - before, store.upgrade().is_some())
}

async fn call(
    endpoint: &TemporalEndpoint,
    rpc: &str,
    request: impl Message,
) -> Result<(), tonic::Status> {
    let mut headers = http::HeaderMap::new();
    // A poll without a deadline is refused.
    headers.insert("grpc-timeout", http::HeaderValue::from_static("70S"));
    let request = InProcessGrpcRequest {
        service: "temporal.api.workflowservice.v1.WorkflowService".to_owned(),
        rpc: rpc.to_owned(),
        headers,
        proto: request.encode_to_vec().into(),
    };
    endpoint.call(request).await.map(drop)
}

fn queue(name: &str) -> Option<TaskQueue> {
    Some(TaskQueue {
        name: name.to_owned(),
        ..Default::default()
    })
}

/// An engine in memory with a run whose task waits for a worker, a worker that
/// waits for another task, and what [`begin_long_work`] leaves to it. Returns the
/// worker's poll too, and the clock. The engine's store, its runtime and each lane
/// keep that clock.
async fn engine_at_work() -> (Engine, JoinHandle<()>, Weak<dyn Clock>) {
    let clock = system_clock();
    let held = Arc::downgrade(&clock);
    let extensions = ChasmExtensions {
        test_clock: Some(clock),
        ..Default::default()
    };
    let engine = Engine::start_in_memory_with_extensions(TokeiraConfig::default(), extensions)
        .await
        .expect("the engine starts");
    let request = StartWorkflowExecutionRequest {
        namespace: "default".to_owned(),
        workflow_id: "waits".to_owned(),
        workflow_type: Some(WorkflowType {
            name: "type".to_owned(),
        }),
        task_queue: queue("without-a-worker"),
        request_id: "waits".to_owned(),
        ..Default::default()
    };
    let started = call(&engine.endpoint(), "StartWorkflowExecution", request).await;
    started.expect("the workflow starts");

    let endpoint = engine.endpoint();
    let poll = tokio::spawn(async move {
        let request = PollWorkflowTaskQueueRequest {
            namespace: "default".to_owned(),
            task_queue: queue("without-a-task"),
            ..Default::default()
        };
        // It is answered at a shutdown, and refused once the engine is dropped.
        let _ended = call(&endpoint, "PollWorkflowTaskQueue", request).await;
    });
    let (idle, _) = left(0, &held).await;
    assert!(!poll.is_finished(), "the worker waits");
    begin_long_work(engine.endpoint().service.routes().await).await;
    let (began, _) = left(idle, &held).await;
    assert_eq!(began, 3, "a deletion, and a batch with its lease");
    (engine, poll, held)
}

#[tokio::test(start_paused = true)]
async fn nothing_is_left_of_an_engine_that_was_shut_down() {
    let before = tasks();
    let (engine, poll, store) = engine_at_work().await;
    let at_work = tasks() - before;
    engine.shutdown().await.expect("a clean stop");
    poll.await.expect("the poll ends");
    let left = left(before, &store).await;
    assert_eq!(left, (0, false), "of {at_work} tasks at work");
}

#[tokio::test(start_paused = true)]
async fn nothing_is_left_of_an_engine_that_was_dropped() {
    let before = tasks();
    let (engine, poll, store) = engine_at_work().await;
    let at_work = tasks() - before;
    drop(engine);
    poll.await.expect("the poll ends");
    let left = left(before, &store).await;
    assert_eq!(left, (0, false), "of {at_work} tasks at work");
}

/// An engine on a store that others can use too also renews leases of its shards.
#[tokio::test(start_paused = true)]
async fn nothing_is_left_of_an_engine_that_held_leases() {
    let any: SocketAddr = "127.0.0.1:0".parse().expect("an address");
    for shuts_down in [true, false] {
        let before = tasks();
        let repository = repository();
        let store = Arc::downgrade(&repository);
        let config = standalone_config(any);
        let stack = start(Node::Embedded, any, config, repository, Arc::default()).await;
        let ConstructedStack::Embedded(stack) = stack.expect("the engine starts") else {
            panic!("an engine without a listener");
        };
        let at_work = tasks() - before;
        let mut coordinator = EmbeddedShutdownCoordinator {
            service: stack.service,
            call_waits: stack.call_waits,
            runtime_tasks: stack.runtime_tasks,
            engine_tasks: stack.engine_tasks,
            shard_cleanup: stack.shard_cleanup,
            director: None,
            ownership: None,
        };
        coordinator.begin_shutdown();
        if shuts_down {
            let mut failures = Vec::new();
            let deadline = Instant::now() + Duration::from_secs(30);
            coordinator.shutdown(deadline, &mut failures).await;
            assert!(failures.is_empty(), "{failures:?}");
        }
        drop((coordinator, stack.chasm_engine));
        let left = left(before, &store).await;
        assert_eq!(left, (0, false), "of {at_work}, {shuts_down}");
    }
}

/// A process that has handed over stays, and may build again on the same connections.
/// So the end of its stack waits for all that clients have begun there, also for a
/// completion that has come only half. The batch isn't done, and its record says so.
#[tokio::test]
async fn nothing_is_left_of_a_stack_that_handed_over() {
    let any: SocketAddr = "127.0.0.1:0".parse().expect("an address");
    let callbacks = free_addr();
    let repository = repository();
    let records = InMemoryStore::clone(&repository.inner);
    let store = Arc::downgrade(&repository);
    let start = AloneStart::default();
    let before = tasks();
    let config = standalone_config(callbacks);
    let (stores, alone) = (Stores::default(), start.clone());
    let stack = start_with(Node::Listener, any, config, repository, stores, alone).await;
    let stack = stack.expect("the node starts");
    let ConstructedStack::Network((_, bound, ..)) = &stack else {
        panic!("a node with a listener");
    };
    until_answering(&start, SHARDS).await;
    let_others_run().await;
    let its_own = start.tasks_to_join();

    let channel = Endpoint::from_shared(format!("http://{bound}")).expect("a URL");
    begin_long_work(channel.connect().await.expect("the node accepts")).await;
    let mut completion = TcpStream::connect(callbacks)
        .await
        .expect("the callback server listens");
    let half = b"POST /nexus/callback HTTP/1.1\r\nhost: node\r\ncontent-length: 8\r\n\r\nhalf";
    completion.write_all(half).await.expect("it is sent");
    let_others_run().await;
    let begun = start.tasks_to_join() - its_own;
    assert_eq!(
        begun, 4,
        "a deletion, a batch with its lease and a completion"
    );

    stop(stack).await;
    start.end_build().await.expect("each of its tasks ends");
    let_others_run().await;
    assert_eq!(left(before, &store).await, (0, false));
    drop(completion);

    let batch = slow_batch(&records).await;
    assert_eq!(batch.record.state, BatchOperationState::Running);
    assert_eq!(batch.lease.holder, None);
}

/// The driver of the schedules begins once each shard has been tried. A schedule that a
/// call creates before that is driven at once, and has something to do every second. A node
/// that stops then has to give it up all the same.
#[tokio::test]
async fn a_stop_before_every_shard_was_tried_gives_up_a_new_schedule() {
    let any: SocketAddr = "127.0.0.1:0".parse().expect("an address");
    let repository = repository();
    let records = InMemoryStore::clone(&repository.inner);
    let _recovery = repository.hold_takes(TakeCall::Recover, ShardId(SHARDS - 1));
    let start = AloneStart::default();
    let config = standalone_config(any);
    let (stores, alone) = (Stores::default(), start.clone());
    let stack = start_with(Node::Listener, any, config, repository, stores, alone).await;
    let stack = stack.expect("the node starts");
    let ConstructedStack::Network((_, bound, ..)) = &stack else {
        panic!("a node with a listener");
    };
    until_answering(&start, SHARDS - 1).await;
    create_busy_schedule(*bound).await;
    assert!(holder(&records).await.is_some(), "the node drives it");

    stop(stack).await;
    start.end_build().await.expect("each of its tasks ends");
    assert_eq!(holder(&records).await, None);
}

/// Create the schedule `busy` at `node`, which has something to do every second.
async fn create_busy_schedule(node: SocketAddr) {
    let mut client = WorkflowServiceClient::connect(format!("http://{node}"))
        .await
        .expect("the node accepts");
    let every_second = IntervalSpec {
        interval: Some(prost_types::Duration {
            seconds: 1,
            nanos: 0,
        }),
        phase: None,
    };
    let workflow = NewWorkflowExecutionInfo {
        workflow_id: "scheduled".to_owned(),
        workflow_type: Some(WorkflowType {
            name: "type".to_owned(),
        }),
        task_queue: queue("without-a-worker"),
        ..Default::default()
    };
    let schedule = Schedule {
        spec: Some(ScheduleSpec {
            interval: vec![every_second],
            ..Default::default()
        }),
        action: Some(ScheduleAction {
            action: Some(Action::StartWorkflow(workflow)),
        }),
        ..Default::default()
    };
    let created = client.create_schedule(CreateScheduleRequest {
        namespace: "default".to_owned(),
        schedule_id: "busy".to_owned(),
        schedule: Some(schedule),
        request_id: "create".to_owned(),
        ..Default::default()
    });
    created.await.expect("the schedule is new");
}

/// Who drives the schedule `busy`.
async fn holder(records: &InMemoryStore) -> Option<LeaseHolder> {
    let name = ScheduleName {
        namespace_id: DEFAULT_NAMESPACE_ID,
        schedule_id: "busy".to_owned(),
    };
    match records.load_schedule(&name).await {
        Ok(ScheduleLoad::Found(schedule)) => schedule.head.lease.holder,
        other => panic!("{other:?}"),
    }
}

/// The batch `slow` as the store has it.
async fn slow_batch(records: &InMemoryStore) -> StoredBatchOperation {
    let batch = BatchOperationKey {
        namespace_id: DEFAULT_NAMESPACE_ID,
        job_id: "slow".to_owned(),
    };
    let batch = records.load_batch_operation(&batch).await;
    batch.expect("the store reads").expect("the batch")
}

/// Stop a node that runs alone. Returns what `look` finds as the node gives its claim on
/// the store back. The store admits nothing more of it by then, so a lease that it still
/// has can only lapse.
async fn at_the_release<T: Send + 'static>(
    stack: ConstructedStack,
    look: impl Future<Output = T> + Send + 'static,
) -> T {
    let (_, serving) = watch::channel(Phase::Serving);
    let (claim, found) = stop_with_claim(stack, serving, look).await;
    claim.expect("the claim is given back");
    found
}

/// [`at_the_release`] of a node whose claim goes through `phase` while it stops.
/// Returns how the claim ended too.
async fn stop_with_claim<T: Send + 'static>(
    stack: ConstructedStack,
    phase: watch::Receiver<Phase>,
    look: impl Future<Output = T> + Send + 'static,
) -> (anyhow::Result<()>, T) {
    let ConstructedStack::Network((server, _, stop, background, _, _, membership, _)) = stack
    else {
        panic!("a node with a listener");
    };
    let releasing = CancellationToken::new();
    let (found, finds) = oneshot::channel();
    let release = tokio::spawn({
        let (releasing, phase) = (releasing.clone(), phase.clone());
        async move {
            releasing.cancelled().await;
            // Nobody waits for it once the test has failed.
            let _ = found.send(look.await);
            match *phase.borrow() {
                Phase::Serving => Phase::Released,
                lost => lost,
            }
        }
    });
    let gate = OwnershipAdmissionGate::new(OwnershipAdmissionState::Open);
    let storage = NodeStorage {
        director: DsqlConnectionDirector::unconnected_for_tests(),
        claim: Some(NodeClaim::kept_by(release, gate, releasing, phase)),
    };
    let stopped = stop.run(server, membership, Some(storage), &background);
    let stopped = stopped.await;
    stopped.server.expect("the server stops cleanly");
    (stopped.claim, finds.await.expect("the release looks"))
}

/// A node that runs alone, with the batch `slow` and the schedule `busy`, and its store.
async fn node_at_work() -> (ConstructedStack, InMemoryStore) {
    let any: SocketAddr = "127.0.0.1:0".parse().expect("an address");
    let repository = repository();
    let records = InMemoryStore::clone(&repository.inner);
    let start = AloneStart::default();
    let config = standalone_config(any);
    let (stores, alone) = (Stores::default(), start.clone());
    let stack = start_with(Node::Listener, any, config, repository, stores, alone).await;
    let stack = stack.expect("the node starts");
    let ConstructedStack::Network((_, bound, ..)) = &stack else {
        panic!("a node with a listener");
    };
    until_answering(&start, SHARDS).await;
    let channel = Endpoint::from_shared(format!("http://{bound}")).expect("a URL");
    begin_long_work(channel.connect().await.expect("the node accepts")).await;
    create_busy_schedule(*bound).await;
    (stack, records)
}

/// The next process can then go on with the batch at once, and doesn't wait for the lease
/// of this one to lapse.
#[tokio::test]
async fn a_process_gives_its_batches_up_before_its_claim() {
    let (stack, records) = node_at_work().await;
    assert!(slow_batch(&records).await.lease.holder.is_some());
    let batch = at_the_release(stack, async move { slow_batch(&records).await }).await;
    assert_eq!(batch.record.state, BatchOperationState::Running);
    assert_eq!(batch.lease.holder, None);
}

/// As with a batch.
#[tokio::test]
async fn a_process_gives_its_schedules_up_before_its_claim() {
    let (stack, records) = node_at_work().await;
    assert!(holder(&records).await.is_some());
    let holder = at_the_release(stack, async move { holder(&records).await }).await;
    assert_eq!(holder, None);
}

/// A store whose leases last as long as in DSQL, with the nodes that run alone on it.
struct LeasedStore {
    repository: Arc<Repository<InMemoryStore>>,
    clock: Arc<dyn Clock>,
}

impl LeasedStore {
    fn new() -> Self {
        // It stands still with the test's own, so a slow machine lets no lease expire.
        let clock = tokio_store_clock();
        let store = InMemoryStore::with_shard_count(SHARDS)
            .with_clock(Arc::clone(&clock))
            .with_lease_duration(time::Duration::seconds(30));
        Self {
            repository: Arc::new(Repository::new(Arc::new(store))),
            clock,
        }
    }

    async fn node(&self) -> (ConstructedStack, AloneStart) {
        let any: SocketAddr = "127.0.0.1:0".parse().expect("an address");
        let start = AloneStart::default();
        let stores = Stores::with_clock(Arc::clone(&self.clock));
        let (repository, alone) = (Arc::clone(&self.repository), start.clone());
        let config = standalone_config(any);
        let stack = start_with(Node::Listener, any, config, repository, stores, alone).await;
        (stack.expect("the node starts"), start)
    }

    /// The shards whose leases somebody holds, expired or not.
    fn held(&self) -> impl Future<Output = Vec<u32>> + Send + 'static {
        let store = InMemoryStore::clone(&self.repository.inner);
        async move {
            let leases = store.list_bundle_leases().await.expect("the leases");
            let held = leases.iter().filter(|lease| !lease.is_free());
            let mut held: Vec<_> = held.map(|lease| lease.bundle_id.0).collect();
            held.sort_unstable();
            held
        }
    }

    /// How often a node has asked for the release of a lease.
    fn releases(&self) -> usize {
        self.repository.takes(TakeCall::Release).len()
    }
}

/// It begins right after the first has stopped, long before the leases that this one
/// had would expire.
#[tokio::test(start_paused = true)]
async fn the_next_process_gets_every_shard_at_its_first_try() {
    let store = LeasedStore::new();
    let (first, start) = store.node().await;
    until_answering(&start, SHARDS).await;
    let left = at_the_release(first, store.held()).await;
    assert!(left.is_empty(), "held at the claim's release: {left:?}");

    let (second, start) = store.node().await;
    start.every_shard_tried().await;
    let takes = start.watch().borrow().clone();
    assert_eq!(takes.answering(), SHARDS as usize, "{takes:?}");
    stop(second).await;
}

/// A take has its lease before it recovers the shard, and that can go on for longer than
/// the stop waits.
#[tokio::test(start_paused = true)]
async fn a_stop_gives_a_shard_back_that_is_still_being_recovered() {
    let store = LeasedStore::new();
    let last = ShardId(SHARDS - 1);
    let recovery = store.repository.hold_takes(TakeCall::Recover, last);
    let (node, start) = store.node().await;
    until_answering(&start, SHARDS - 1).await;
    let left = at_the_release(node, store.held()).await;
    assert!(left.is_empty(), "held at the claim's release: {left:?}");
    recovery.send_replace(true);
}

/// The next process takes an expired lease at once, so a stop only reads that they are.
#[tokio::test(start_paused = true)]
async fn a_process_that_has_run_for_longer_has_nothing_to_give_back() {
    let store = LeasedStore::new();
    let (node, start) = store.node().await;
    until_answering(&start, SHARDS).await;
    tokio::time::sleep(Duration::from_secs(31)).await;
    let second = CallFault::Hang { applied: false };
    let second = PlannedFault::next(LeaseCall::ListLeases, second).after(1);
    store.repository.inner.plan_lease_fault(second.clone());
    at_the_release(node, std::future::ready(())).await;
    assert!(!second.has_hit(), "it reads the leases once");
    assert_eq!(store.releases(), 0);
}

/// Its log says so once, whatever went wrong.
#[tokio::test(start_paused = true)]
async fn a_process_gives_its_claim_back_although_its_shards_stay_held() {
    let all: Vec<_> = (0..SHARDS).collect();
    let hangs = CallFault::Hang { applied: false };
    let reads = |fault| PlannedFault::next(LeaseCall::ListLeases, fault);
    let releases = |fault| PlannedFault::next(LeaseCall::Release, fault).for_shard(ShardId(1));
    for (fault, held, seconds) in [
        (reads(CallFault::Conflict), &all[..], 0),
        // As long as any read of the leases may take.
        (reads(hangs), &all, 4),
        (releases(CallFault::Conflict), &[1], 0),
        // The rest of the stop's own time.
        (releases(hangs), &[1], REQUEST_DRAIN_TIMEOUT.as_secs()),
    ] {
        let store = LeasedStore::new();
        let (node, start) = store.node().await;
        until_answering(&start, SHARDS).await;
        let fault = fault.until_lifted();
        store.repository.inner.plan_lease_fault(fault.clone());
        let log = Log::start();
        let began = tokio::time::Instant::now();
        let (lifted, look) = (fault.clone(), store.held());
        let left = at_the_release(node, async move {
            lifted.lift();
            look.await
        });
        assert_eq!(left.await, held, "{fault}");
        assert_eq!(began.elapsed().as_secs(), seconds, "{fault}");
        assert!(fault.has_hit(), "{fault}");
        let told = log.lines_with(" WARN ");
        let [told] = &told[..] else {
            panic!("{fault}: {told:#?}");
        };
        assert!(told.contains("couldn't give its shards back"), "{told}");
    }
}

/// The next process may have the shards by then.
#[tokio::test(start_paused = true)]
async fn a_process_that_has_lost_its_claim_leaves_its_leases_alone() {
    let store = LeasedStore::new();
    let (node, start) = store.node().await;
    until_answering(&start, SHARDS).await;
    let reads = CallFault::Hang { applied: false };
    let reads = PlannedFault::next(LeaseCall::ListLeases, reads);
    store.repository.inner.plan_lease_fault(reads.clone());
    let (_, lost) = watch::channel(Phase::Lost(Loss::Fenced));
    let (claim, ()) = stop_with_claim(node, lost, std::future::ready(())).await;
    claim.expect_err("the claim is lost");
    assert!(!reads.has_hit());
    assert_eq!(store.releases(), 0);
}

/// A call to `node` that stays open. The clock stands still from here on, and not
/// before: it would run ahead while the call waits for the network.
async fn open_call(node: &ConstructedStack) -> OpenCall {
    let ConstructedStack::Network((_, bound, ..)) = node else {
        panic!("a node with a listener");
    };
    let call = OpenCall::start(*bound).await;
    tokio::time::pause();
    call
}

/// A stop reads its leases early and gives them back only once its calls have ended.
#[tokio::test]
async fn a_process_that_loses_its_claim_while_it_stops_leaves_its_leases_alone() {
    let store = LeasedStore::new();
    let (node, start) = store.node().await;
    until_answering(&start, SHARDS).await;
    let call = open_call(&node).await;
    let read = CallFault::Late(Duration::from_secs(1));
    let read = PlannedFault::next(LeaseCall::ListLeases, read);
    store.repository.inner.plan_lease_fault(read.clone());
    let log = Log::start();
    let (loses, claim) = watch::channel(Phase::Serving);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(2)).await;
        loses.send_replace(Phase::Lost(Loss::Fenced));
        // It has three seconds left then, and the node hears of the call's end through
        // the network.
        tokio::time::resume();
        drop(call);
    });
    let (claim, held) = stop_with_claim(node, claim, store.held()).await;
    claim.expect_err("the claim is lost");
    assert!(read.has_hit(), "it has read what it holds");
    assert_eq!(held.len(), SHARDS as usize);
    assert_eq!(store.releases(), 0);
    let told = log.lines_with("couldn't give its shards back");
    assert!(told.is_empty(), "{told:#?}");
}

/// Its other work goes on until the calls have ended, and a shard that it took meanwhile
/// would be one more to give back. Only the stop itself tells the takes to end here, as
/// when the server has ended for a reason of its own.
#[tokio::test]
async fn a_stop_takes_no_further_shard_while_its_calls_are_open() {
    let store = LeasedStore::new();
    let failing = ShardId(SHARDS - 1);
    store.repository.fail_recoveries(failing, usize::MAX);
    let (node, start) = store.node().await;
    until_answering(&start, SHARDS - 1).await;
    start.every_shard_tried().await;
    let _call = open_call(&node).await;

    let tries = {
        let repository = Arc::clone(&store.repository);
        move || repository.takes(TakeCall::Acquire).len()
    };
    let first = tries();
    // The next try is due within the stop's wait for the call then.
    tokio::time::sleep(SHARD_RETRY_INTERVAL + Duration::from_secs(1)).await;
    let before = tries();
    assert!(before > first, "it is tried again and again");
    let began = tokio::time::Instant::now();
    let at_release = at_the_release(node, async move { tries() }).await;
    assert!(began.elapsed() >= REQUEST_DRAIN_TIMEOUT, "the call is open");
    assert_eq!(at_release, before);
}

/// A start can fail at its last step. It can also be given up while it waits, as
/// for an older process to let go of the store. The runtime exists by then.
#[tokio::test(start_paused = true)]
async fn nothing_is_left_of_a_build_that_was_given_up() {
    let any: SocketAddr = "127.0.0.1:0".parse().expect("an address");
    for (node, fails) in [
        (Node::Embedded, true),
        (Node::Embedded, false),
        (Node::Listener, true),
        (Node::Listener, false),
    ] {
        let before = tasks();
        let repository = repository();
        let store = Arc::downgrade(&repository);
        let (waits, _go_on) = repository.pause_preparation();
        let components = if fails {
            unserviceable().await
        } else {
            Arc::default()
        };
        let config = standalone_config(any);
        let building = start(node, any, config, repository, components);
        tokio::select! {
            built = building => drop(built.expect_err("the start fails")),
            waiting = waits, if !fails => waiting.expect("the start waits"),
        }
        let left = left(before, &store).await;
        assert_eq!(left, (0, false), "{node:?}, {fails}");
    }
}

/// An engine can take the store while a successor builds. The successor then
/// gives its build up and waits for that engine, maybe for days, and it can
/// happen again each time. Its process keeps the stand-in and nothing else.
#[tokio::test(start_paused = true)]
async fn nothing_is_left_of_a_build_that_a_successor_gave_up() {
    let any: SocketAddr = "127.0.0.1:0".parse().expect("an address");
    let kept = repository();
    let alone = AloneStart::default();
    alone.listen(any, SHARDS).await.expect("a loopback port");
    let (before, _) = left(0, &Arc::downgrade(&kept)).await;

    for turn in 1..=2 {
        // The same store, through a handle that only the build has.
        let repository = Arc::new(Repository::new(kept.inner.clone()));
        let store = Arc::downgrade(&repository);
        repository.refuse_as_held_by("the-engine");
        let mut config = standalone_config(any);
        config.runtime.successor = true;
        let (stores, alone) = (Stores::default(), alone.clone());
        let built = start_with(Node::Listener, any, config, repository, stores, alone).await;
        let error = built.expect_err("the engine holds the other claim");
        assert_eq!(other_holder(&error), Some("the-engine"), "{error:#}");
        let left = left(before, &store).await;
        assert_eq!(left, (0, false), "turn {turn}");
    }
}
