//! Carriers against homes that follow a script, on the paused clock. The edge crate tests
//! the same with real nodes and connections.

use std::{
    future::Future,
    sync::{
        RwLock,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};

use proptest::prelude::*;
use tokeira_kernel::{OperationIncarnation, OperationKey, OperationKind};
use tokeira_storage::OperationRow;
use tokeira_types::RunKey;
use tokio::{
    sync::{Notify, watch},
    task::yield_now,
    time::timeout_at,
};
use uuid::Uuid;

use super::*;
use crate::{
    RuntimeShutdownHandle, ShardOwner,
    nexus::{
        NexusWorkflowAttempt, WorkerCallPlace, WorkerCallPlaces, go_duration, places::OPEN_CALLS,
    },
    outbound::driver::Attempt,
};

const NAMESPACE: NamespaceId = NamespaceId(Uuid::from_u128(1));
const BUNDLES: u32 = 8;
const EVENT: i64 = 5;
/// A request has ten seconds, and one of them is left for the answer's way back.
const TIME_TO_ANSWER: Duration = Duration::from_secs(9);
/// Enough for everything that happens without a wait.
const MOMENT: Duration = Duration::from_millis(1);

/// What the queue's home does with a call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Home {
    Nobody,
    /// This node has the queue, and no worker of it polls.
    Own,
    Silent,
    Answers,
    NoRoom,
    Unreachable,
    EarlierRelease,
    Failing,
}

/// The other nodes. Each step of the script is another home, named by its number.
#[derive(Debug)]
struct Script {
    broker: NexusTaskBroker,
    step: watch::Receiver<(u32, Home)>,
    open: AtomicUsize,
    calls: AtomicUsize,
    answers: AtomicUsize,
    /// Whether an answer came while this node counted a workflow's task as waiting.
    answered_waiting: AtomicBool,
    /// Makes the worker of a silent home answer.
    answer: Notify,
}

fn answered() -> NexusCallEnd {
    NexusCallEnd::Answered(NexusWorkerAnswer::Completed(Response::default()))
}

struct Open<'a>(&'a AtomicUsize);

impl<'a> Open<'a> {
    fn new(open: &'a AtomicUsize) -> Self {
        open.fetch_add(1, Ordering::SeqCst);
        Self(open)
    }
}

impl Drop for Open<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

fn node(step: u32) -> IncarnationId {
    IncarnationId(Uuid::from_u128(step.into()))
}

#[async_trait]
impl NexusTaskPeers for Script {
    fn home(&self, bundle: ShardId) -> Option<NexusTaskHome> {
        let (step, home) = *self.step.borrow();
        (!matches!(home, Home::Nobody | Home::Own)).then(|| NexusTaskHome {
            node: node(step),
            bundle,
            epoch: ShardEpoch(1),
        })
    }

    async fn dispatch(
        &self,
        asked: NexusTaskHome,
        _: NexusTask,
        _: Option<WorkerDeploymentVersionRef>,
        _: Duration,
    ) -> NexusCallEnd {
        let _open = Open::new(&self.open);
        self.calls.fetch_add(1, Ordering::SeqCst);
        let mut steps = self.step.clone();
        let (step, home) = *steps.borrow_and_update();
        assert_eq!(asked.node, node(step));
        match home {
            Home::Silent => tokio::select! {
                _ = steps.changed() => NexusCallEnd::Moved,
                () = self.answer.notified() => answered(),
            },
            Home::Answers => answered(),
            Home::NoRoom => NexusCallEnd::NoRoom,
            Home::Unreachable => NexusCallEnd::Unreachable,
            Home::EarlierRelease => NexusCallEnd::Unsupported,
            Home::Failing => NexusCallEnd::Failed,
            Home::Nobody | Home::Own => unreachable!("there is no other node to ask"),
        }
    }

    async fn settle(&self, task_id: &str, _: NexusWorkerAnswer) {
        let waits = !self.broker.inner.lock().await.queued.is_empty();
        self.answered_waiting.fetch_or(waits, Ordering::SeqCst);
        if self.broker.consume(task_id).await.is_some() {
            self.answers.fetch_add(1, Ordering::SeqCst);
        }
    }
}

struct Stage {
    broker: NexusTaskBroker,
    owner: Arc<RwLock<ShardOwner>>,
    peers: Arc<Script>,
    step: watch::Sender<(u32, Home)>,
    queue: TaskQueueName,
    bundle: ShardId,
}

impl Stage {
    fn new(first: Home) -> Self {
        let broker = NexusTaskBroker::default().with_stack(
            Arc::new(tokeira_types::RandomIdentities),
            RuntimeShutdownHandle::new(),
            Arc::default(),
        );
        let owner = Arc::new(RwLock::new(ShardOwner::new(BUNDLES)));
        let homes = Arc::new(PlacementQueueHomes {
            owner: owner.clone(),
            counts: RwLock::new((BUNDLES, BUNDLES)),
        });
        let (step, steps) = watch::channel((0, Home::Nobody));
        let peers = Arc::new(Script {
            broker: broker.clone(),
            step: steps,
            open: AtomicUsize::default(),
            calls: AtomicUsize::default(),
            answers: AtomicUsize::default(),
            answered_waiting: AtomicBool::default(),
            answer: Notify::new(),
        });
        broker.join_fleet(Fleet {
            homes: homes.clone(),
            peers: peers.clone(),
        });
        let queue = TaskQueueName("queue".into());
        let stage = Self {
            broker,
            owner,
            peers,
            step,
            bundle: homes.nexus_home(NAMESPACE, &queue).0,
            queue,
        };
        stage.enter(1, first);
        stage
    }

    /// Everything that a move of the queue changes at this node, at one instant.
    fn enter(&self, step: u32, home: Home) {
        let mut owner = self.owner.write().unwrap();
        owner.remove(self.bundle);
        if home == Home::Own {
            owner.record_acquired(self.bundle, ShardEpoch(step.into()));
            owner.mark_active(self.bundle);
        }
        drop(owner);
        self.step.send_replace((step, home));
    }

    /// Publish a task whose time to answer is a minute.
    async fn publish(&self) -> NexusHttpDispatchLease {
        self.broker
            .publish_http(NAMESPACE, self.queue.clone(), "waiter".into(), cancel())
            .await
            .unwrap()
    }

    fn open(&self) -> usize {
        self.peers.open.load(Ordering::SeqCst)
    }

    fn calls(&self) -> usize {
        self.peers.calls.load(Ordering::SeqCst)
    }

    fn answers(&self) -> usize {
        self.peers.answers.load(Ordering::SeqCst)
    }

    /// The shard of the workflow that sends the task.
    fn caller(&self) -> ShardId {
        ShardId((self.bundle.0 + 1) % BUNDLES)
    }

    /// Publish a workflow's task, whose time to answer is [`TIME_TO_ANSWER`].
    async fn deliver(&self) -> RunKey {
        self.deliver_from(None).await
    }

    /// As [`Self::deliver`], from this place of the endpoint.
    async fn deliver_from(&self, place: Option<WorkerCallPlace>) -> RunKey {
        let caller = self.caller();
        {
            let mut owner = self.owner.write().unwrap();
            owner.record_acquired(caller, ShardEpoch(1));
            owner.mark_active(caller);
        }
        let mut delivery = delivery(&self.owner, caller);
        delivery.attempt.place = place.map(Arc::new);
        let run = delivery.row.incarnation.key.source_run;
        let queue = self
            .broker
            .dispatch_queue(NAMESPACE, self.queue.clone())
            .await
            .unwrap();
        let attempt = NexusWorkflowAttempt {
            generation: 1,
            requested_event_id: Some(6),
        };
        self.broker
            .publish_recoverable_workflow(
                queue,
                run,
                "id".into(),
                EVENT,
                attempt,
                cancel(),
                delivery,
                Default::default(),
            )
            .await;
        run
    }

    async fn calling(&self) {
        while self.open() == 0 {
            yield_now().await;
        }
    }

    /// Neither a call nor anything of the task is left.
    async fn cleared(&self) {
        while self.open() != 0 || self.broker.route_counts().await != (0, 0) {
            yield_now().await;
        }
    }
}

/// Let the clock run up to `at`.
async fn pass_until(at: Instant) {
    let _ = timeout_at(at, pending::<()>()).await;
}

fn cancel() -> NexusTaskRequest {
    NexusTaskRequest::CancelOperation {
        endpoint: "endpoint".into(),
        service: "service".into(),
        operation: "operation".into(),
        operation_id: "id".into(),
        operation_token: "token".into(),
    }
}

fn relayed(queue: &str) -> RelayedNexusTask {
    RelayedNexusTask {
        namespace_id: NAMESPACE,
        task_queue: TaskQueueName(queue.into()),
        request: Request::default(),
        remaining: TIME_TO_ANSWER,
        counted_as: None,
    }
}

fn paused<T>(test: impl Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
        .block_on(test)
}

const WINDOW: u64 = 60_000;

/// Milliseconds after which each step ends. No two ends, and no end and a later try, fall
/// on the same millisecond, because their distance is never a whole number of seconds.
fn ends(steps: &[(Home, u64)]) -> Vec<u64> {
    let mut end = 0;
    steps
        .iter()
        .zip(1..)
        .map(|((_, seconds), step)| {
            end += seconds * 1000 + 10 * step;
            end
        })
        .collect()
}

/// How the window ends according to the requirement, or `None` with an answer.
fn expected(steps: &[(Home, u64)]) -> Option<NexusWindowEnd> {
    use NexusWindowEnd as End;
    let ends = ends(steps);
    let mut now = 0;
    let mut end = End::Unreachable;
    // The last call followed another one without a wait.
    let mut followed = false;
    while now < WINDOW {
        let step = ends.iter().position(|end| now < *end);
        let (home, until) = match step {
            Some(step) => (steps[step].0, ends[step]),
            None => (steps[steps.len() - 1].0, WINDOW),
        };
        let again = now + 1000;
        // The last home stays to the end.
        let stays = step.is_none_or(|step| step + 1 == steps.len()) || until >= WINDOW;
        (end, now) = match home {
            Home::Answers => return None,
            Home::Failing => return Some(End::Failed),
            Home::Own | Home::Silent if stays => return Some(End::Unanswered),
            // The task goes on to the next home the moment this one gives it up.
            Home::Own => (End::Unreachable, until),
            Home::Silent if !followed => {
                followed = true;
                (End::Unreachable, until)
            }
            Home::Silent => (End::Unreachable, until + 1000),
            Home::NoRoom => (End::NoRoom, again),
            Home::Unreachable => (End::Unreachable, again),
            Home::EarlierRelease => (End::Unsupported, again),
            Home::Nobody if end == End::Unanswered => (End::Unreachable, again),
            Home::Nobody => (end, again),
        };
        followed &= now == until;
    }
    Some(end)
}

fn homes() -> impl Strategy<Value = Vec<(Home, u64)>> {
    let home = prop_oneof![
        2 => Just(Home::Nobody),
        2 => Just(Home::Own),
        3 => Just(Home::Silent),
        1 => Just(Home::Answers),
        2 => Just(Home::NoRoom),
        2 => Just(Home::Unreachable),
        2 => Just(Home::EarlierRelease),
        1 => Just(Home::Failing),
    ];
    prop::collection::vec((home, 0u64..20), 1..8)
}

proptest! {
    // Feature: v132-nexus, Property 19: One window counts at most one attempt
    // Whatever homes a queue has during a window, it ends with one result, which the last
    // call decides, and nothing of the task is left.
    #[test]
    fn a_window_ends_with_one_result(steps in homes()) {
        let (end, answers, left) = paused(async {
            let stage = Stage::new(steps[0].0);
            let began = Instant::now();
            let lease = stage.publish().await;
            let at = |after| began + Duration::from_millis(after);
            for ((after, step), (home, _)) in ends(&steps).into_iter().zip(2..).zip(&steps[1..]) {
                if after < WINDOW {
                    let _ = timeout_at(at(after), pending::<()>()).await;
                    stage.enter(step, *home);
                }
            }
            let _ = timeout_at(at(WINDOW), pending::<()>()).await;
            while stage.open() != 0 {
                yield_now().await;
            }
            let end = lease.cancel().await;
            let answers = stage.peers.answers.load(Ordering::SeqCst);
            (end, answers, stage.broker.route_counts().await)
        });
        let expected = expected(&steps);
        prop_assert_eq!(answers, usize::from(expected.is_none()));
        prop_assert_eq!(end, expected.unwrap_or_default());
        prop_assert_eq!(left, (0, 0));
    }
}

// A worker may wait at the new home already. Only the second of two moves in a row costs a
// second, because two nodes can each take the other for the home.
#[tokio::test(start_paused = true)]
async fn a_task_follows_its_queue_at_once() {
    let stage = Stage::new(Home::Silent);
    let _request = stage.publish().await;
    stage.calling().await;
    for (step, at_once, later) in [(2, 2, 2), (3, 2, 3), (4, 4, 4)] {
        stage.enter(step, Home::Silent);
        pass_until(Instant::now() + MOMENT).await;
        assert_eq!(stage.calls(), at_once, "move to home {step}");
        pass_until(Instant::now() + SEND_AGAIN).await;
        assert_eq!(stage.calls(), later, "move to home {step}");
    }
}

// An operation that was scheduled in the middle of an upgrade waits for the new node
// instead of a backoff.
#[test]
fn a_home_of_an_earlier_release_costs_no_attempt() {
    use Home::{Answers, EarlierRelease, Nobody};
    for (steps, end) in [
        (
            vec![(EarlierRelease, 60)],
            Some(NexusWindowEnd::Unsupported),
        ),
        (
            vec![(EarlierRelease, 5), (Nobody, 60)],
            Some(NexusWindowEnd::Unsupported),
        ),
        (vec![(EarlierRelease, 5), (Nobody, 5), (Answers, 60)], None),
    ] {
        assert_eq!(expected(&steps), end, "{steps:?}");
    }
    assert_eq!(NexusWindowEnd::Unsupported.handler_error(), None);

    paused(async {
        let stage = Stage::new(EarlierRelease);
        let lease = stage.publish().await;
        let _ = timeout_at(
            Instant::now() + Duration::from_millis(30_500),
            pending::<()>(),
        )
        .await;
        assert_eq!(stage.calls(), 1);
        drop(lease);
    });
}

fn delivery(owner: &Arc<RwLock<ShardOwner>>, caller: ShardId) -> NexusDeliveryAuthority {
    let now = OffsetDateTime::UNIX_EPOCH;
    let row = OperationRow {
        incarnation: OperationIncarnation {
            key: OperationKey {
                source_run: RunKey(Uuid::from_u128(2)),
                kind: OperationKind::NexusCancel,
                initiating_event: EVENT,
            },
            requested_event: 6,
            attempt: 1,
        },
        source_home: caller,
        due_at: now,
        target: None,
    };
    let attempt = Attempt::capture(owner, caller).unwrap();
    NexusDeliveryAuthority::new(row, attempt, now, Duration::from_secs(10))
}

// The shard's next owner sends the operation again, so a worker must not get it from here.
#[tokio::test(start_paused = true)]
async fn the_call_ends_when_its_caller_is_gone() {
    let began = Instant::now();
    let stage = Stage::new(Home::Silent);
    stage.deliver().await;
    stage.calling().await;
    stage.owner.write().unwrap().remove(stage.caller());
    stage.cleared().await;

    let request = stage.publish().await;
    stage.calling().await;
    drop(request);
    stage.cleared().await;
    assert_eq!(Instant::now(), began);
}

/// What ends an operation whose task another node has.
#[derive(Clone, Copy, Debug)]
enum Over {
    Operation,
    Run,
}

impl Over {
    async fn happens(self, stage: &Stage, run: RunKey) {
        match self {
            Self::Operation => stage.broker.remove_operation(run, EVENT).await,
            Self::Run => stage.broker.remove_run(run).await,
        }
    }
}

// A worker may be at work on it. Its answer reaches this node, as in v1.32.0, and is
// dropped here (`tests/nexus_workflow_test.go:1457-1474 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_call_outlives_its_operation() {
    for over in [Over::Operation, Over::Run] {
        let stage = Stage::new(Home::Silent);
        let run = stage.deliver().await;
        stage.calling().await;
        over.happens(&stage, run).await;
        pass_until(Instant::now() + TIME_TO_ANSWER / 2).await;
        assert_eq!(stage.open(), 1, "{over:?}");
        stage.peers.answer.notify_one();
        stage.cleared().await;
        assert_eq!(stage.answers(), 0, "{over:?}");

        let run = stage.deliver().await;
        let ends = Instant::now() + TIME_TO_ANSWER;
        stage.calling().await;
        over.happens(&stage, run).await;
        pass_until(ends).await;
        stage.cleared().await;
        assert_eq!(Instant::now(), ends, "{over:?}");
    }
}

// A waiting task that is answered has to leave its queue, and the search for it holds up the
// broker for as long as the queue is. Another node's answer has nothing to look for here.
#[tokio::test(start_paused = true)]
async fn another_nodes_answer_looks_through_no_queue() {
    let stage = Stage::new(Home::Answers);
    stage.deliver().await;
    stage.cleared().await;
    assert_eq!(stage.answers(), 1);
    assert!(!stage.peers.answered_waiting.load(Ordering::SeqCst));
}

#[tokio::test(start_paused = true)]
async fn a_task_that_no_other_node_has_goes_with_its_operation() {
    for (home, over) in [
        (Home::Nobody, Over::Operation),
        (Home::Unreachable, Over::Run),
        (Home::Own, Over::Operation),
        (Home::Own, Over::Run),
    ] {
        let stage = Stage::new(home);
        let run = stage.deliver().await;
        pass_until(Instant::now() + Duration::from_millis(2500)).await;
        let now = Instant::now();
        over.happens(&stage, run).await;
        stage.cleared().await;
        assert_eq!(Instant::now(), now, "{home:?}, {over:?}");
    }
}

// The operation ends during a call that a move of the queue ends as well. No other worker
// may begin with it then.
#[tokio::test(start_paused = true)]
async fn a_task_whose_operation_is_over_goes_to_no_other_home() {
    let stage = Stage::new(Home::Silent);
    let run = stage.deliver().await;
    stage.calling().await;
    Over::Operation.happens(&stage, run).await;
    stage.enter(2, Home::Silent);
    stage.cleared().await;
    assert_eq!(stage.calls(), 1);
}

// The outcome is asked for only once the window is over, and also then it has one value
// however often it is read.
#[tokio::test(start_paused = true)]
async fn a_delivery_tells_its_end_once_it_is_over() {
    for (home, end) in [
        (Home::Nobody, NexusWindowEnd::Unreachable),
        (Home::Own, NexusWindowEnd::Unanswered),
        (Home::Silent, NexusWindowEnd::Unanswered),
        (Home::NoRoom, NexusWindowEnd::NoRoom),
        (Home::Unreachable, NexusWindowEnd::Unreachable),
        (Home::EarlierRelease, NexusWindowEnd::Unsupported),
        (Home::Failing, NexusWindowEnd::Failed),
    ] {
        let stage = Stage::new(home);
        stage.deliver().await;
        let ends = Instant::now() + TIME_TO_ANSWER;
        let row = delivery(&stage.owner, stage.caller()).row;
        let state = || stage.broker.delivery_state(&row);
        assert!(
            matches!(state().await, NexusDeliveryState::Open),
            "{home:?}"
        );
        pass_until(ends + MOMENT).await;
        assert_eq!(stage.open(), 0, "{home:?}");
        let calls = stage.calls();
        for (step, later) in (2..).zip([home, Home::NoRoom, Home::Own, Home::Nobody]) {
            let NexusDeliveryState::Over(delivery, how) = state().await else {
                panic!("{home:?}: the result is still to be written");
            };
            assert_eq!(how, end, "{home:?}");
            assert_eq!(delivery.row, row);
            stage.enter(step, later);
            pass_until(Instant::now() + SEND_AGAIN * 2).await;
        }
        assert_eq!(stage.calls(), calls, "{home:?}");
    }
}

// The end of the window can pass while a carrier is about to say how a call went. The
// driver may have read the result by then.
#[tokio::test(start_paused = true)]
async fn an_outcome_stays_after_the_end() {
    let stage = Stage::new(Home::Nobody);
    let carrier = Carrier {
        broker: stage.broker.clone(),
        fleet: stage.broker.fleet.get().unwrap().clone(),
        task_id: "task".into(),
        namespace_id: NAMESPACE,
        task_queue: stage.queue.clone(),
        window: Window::of(TIME_TO_ANSWER),
        counted_as: None,
        progress: Arc::default(),
    };
    carrier.ends_as(NexusWindowEnd::Unanswered);
    pass_until(carrier.window.ends).await;
    carrier.ends_as(NexusWindowEnd::Failed);
    assert_eq!(progress(&carrier.progress).end, NexusWindowEnd::Unanswered);
}

// The record of a failed attempt stays until storage has taken it. The endpoint's next
// operation doesn't wait for that.
#[tokio::test(start_paused = true)]
async fn a_delivery_holds_its_place_for_its_window_only() {
    for home in [Home::Own, Home::Silent] {
        let stage = Stage::new(home);
        let places = WorkerCallPlaces::default();
        let take = || places.take(NAMESPACE, "endpoint", false);
        let _others: Vec<_> = (1..OPEN_CALLS).map(|_| take().unwrap()).collect();
        stage.deliver_from(Some(take().unwrap())).await;
        let ends = Instant::now() + TIME_TO_ANSWER;
        let full = take().unwrap_err();

        pass_until(ends - Duration::from_millis(1)).await;
        assert!(full.lasts(), "{home:?}");
        pass_until(ends).await;
        assert!(!full.lasts(), "{home:?}");
        let row = delivery(&stage.owner, stage.caller()).row;
        let state = stage.broker.delivery_state(&row).await;
        assert!(matches!(state, NexusDeliveryState::Over(..)), "{home:?}");
    }
}

#[test]
fn query_and_nexus_relay_limits_are_independent() {
    let broker = NexusTaskBroker::default();
    let nexus_bytes = broker
        .relayed
        .bytes
        .clone()
        .try_acquire_many_owned(RELAYED_BYTES as u32)
        .unwrap();
    let nexus_calls = broker
        .relayed
        .calls
        .clone()
        .try_acquire_many_owned(RELAYED_AT_ONCE as u32)
        .unwrap();
    let full = broker.query_permits(RELAYED_BYTES).unwrap();
    assert!(broker.query_permits(1).is_none());
    let others: Vec<_> = (1..RELAYED_AT_ONCE)
        .map(|_| broker.query_permits(0).unwrap())
        .collect();
    assert!(broker.query_permits(0).is_none());
    drop((nexus_calls, nexus_bytes));
    assert_eq!(broker.relayed.bytes.available_permits(), RELAYED_BYTES);
    assert_eq!(broker.relayed.calls.available_permits(), RELAYED_AT_ONCE);
    drop((full, others));
    assert!(broker.query_permits(RELAYED_BYTES).is_some());
}

// Feature: v132-nexus, Property 21: The limits hold, and a waiting worker is served beyond them
#[tokio::test(start_paused = true)]
async fn beyond_the_limits_only_a_waiting_worker_gets_a_task() {
    let broker = NexusTaskBroker::default();
    let served = TaskQueueName("served".into());
    let publish = |queue: &str| broker.publish_relayed(relayed(queue), "waiter".into());
    let beyond = || async {
        assert_eq!(
            publish("served").await.unwrap_err(),
            NexusHomeRefusal::NoRoom
        );
        let poll = tokio::spawn({
            let (broker, served) = (broker.clone(), served.clone());
            async move {
                broker
                    .poll(NAMESPACE, served, Duration::from_secs(5))
                    .await
                    .is_some()
            }
        });
        while !broker.has_waiter(&NexusQueueKey::unversioned(NAMESPACE, served.clone())) {
            yield_now().await;
        }
        let lease = publish("served").await.unwrap();
        // One worker takes one task, also of two calls that come together.
        assert_eq!(
            publish("served").await.unwrap_err(),
            NexusHomeRefusal::NoRoom
        );
        assert!(poll.await.unwrap());
        lease.end().await;
    };

    let mut calls = Vec::new();
    for _ in 0..RELAYED_AT_ONCE {
        calls.push(publish("idle").await.unwrap());
    }
    beyond().await;
    calls.pop();
    calls.push(publish("idle").await.unwrap());
    drop(calls);
    while broker.route_counts().await != (0, 0) {
        yield_now().await;
    }

    let bytes = broker.relayed.bytes.clone();
    let all = u32::try_from(RELAYED_BYTES).unwrap();
    let taken = bytes.try_acquire_many(all).unwrap();
    let mut large = relayed("served");
    large.request.header.insert("name".into(), "value".into());
    let publish = |task| broker.publish_relayed(task, "waiter".into());
    assert_eq!(
        publish(large.clone()).await.unwrap_err(),
        NexusHomeRefusal::NoRoom
    );
    drop(taken);
    let lease = publish(large).await.unwrap();
    assert!(bytes.available_permits() < RELAYED_BYTES);
    assert!(
        broker
            .poll(NAMESPACE, served.clone(), Duration::ZERO)
            .await
            .is_some()
    );
    assert_eq!(bytes.available_permits(), RELAYED_BYTES);
    lease.end().await;
}

// time.Duration.String in Go 1.26.8, which older Java workers parse.
#[test]
fn durations_are_written_as_go_writes_them() {
    for (millis, text) in [
        (0, "0s"),
        (1, "1ms"),
        (1_500, "1.5s"),
        (59_999, "59.999s"),
        (60_000, "1m0s"),
        (90_000, "1m30s"),
        (90_250, "1m30.25s"),
        (120_005, "2m0.005s"),
        (3_600_000, "1h0m0s"),
        (3_661_500, "1h1m1.5s"),
    ] {
        assert_eq!(go_duration(Duration::from_millis(millis)), text);
    }
    assert_eq!(
        go_duration(Duration::from_nanos(60_000_000_001)),
        "1m0.000000001s"
    );
}
