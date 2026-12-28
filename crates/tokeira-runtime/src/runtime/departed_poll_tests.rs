//! What becomes of a workflow task if the client of the poll that took it goes away.
//!
//! In most cases one poll takes the only task and is dropped while the store stands still
//! at some point of the start, or while another node has the start. Another poll waits
//! meanwhile. Time is paused, so a case reads off how long that one had to wait.

use super::{
    completion_inline_tests,
    discovery_tests::{self, HandedOverStart, HeldOwnerReply},
    repair_tests::{Point, Repo},
    start_routing_tests::{Fixture, settle},
    *,
};
use crate::{
    TaskSource,
    discovery::{DISCOVERY_PERIOD, tests::transition},
    workflow_offers::OFFER_LEASE,
};
use std::sync::atomic::Ordering;
use tokeira_kernel::WorkflowTaskType;
use tokeira_storage::{InMemoryStore, WriteFence};
use tokeira_types::{LogicalTaskSeq, bundle_for_partition, workflow_queue_partition};
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::Instant,
};

type Poll = JoinHandle<Result<Option<WorkflowActivation>>>;
type Node = Arc<TokeiraRuntime<Repo>>;

/// How long a poll waits for a task.
const WAIT: std::time::Duration = std::time::Duration::from_secs(30);

struct Case {
    repo: Arc<Repo>,
    fixture: Fixture<Repo>,
    run_key: RunKey,
    logical_seq: LogicalTaskSeq,
}

impl Case {
    async fn new() -> Self {
        Self::of_run(false).await
    }

    /// Another node, which is returned too, owns the run. What this node asks of it
    /// arrives at the receiver, and the test brings question and answer across.
    async fn of_run_elsewhere() -> (Self, Node, mpsc::UnboundedReceiver<HandedOverStart>) {
        let case = Self::of_run(true).await;
        let (starts, handed_over) = mpsc::unbounded_channel();
        let starter = Arc::new(HeldOwnerReply(starts));
        case.fixture.runtime.set_workflow_task_starter(starter);
        let owner = case.other_node();
        for home in case.fixture.runtime.active_shards() {
            owner.shard_owner.write().unwrap().remove(home);
        }
        (case, owner, handed_over)
    }

    fn other_node(&self) -> Node {
        let clock = tokeira_clock::system_clock();
        Arc::new(discovery_tests::runtime_over(self.repo.clone(), clock))
    }

    async fn of_run(elsewhere: bool) -> Self {
        let store = InMemoryStore::with_shard_count(8);
        let repo = Arc::new(Repo::with_inner(store.clone()));
        let clock = tokeira_clock::system_clock();
        let fixture = Fixture::over(Arc::new(store), repo.clone(), clock);
        let (namespace_id, queue) = (fixture.queue.namespace_id, &fixture.queue.task_queue.0);
        let queue_home = bundle_for_partition(workflow_queue_partition(namespace_id, queue, 8), 8);
        let home_of = |item: &Transition| fixture.runtime.execution_home(&item.next_state);
        let mut item = (0..)
            .map(|n| transition(&fixture.queue, n))
            .find(|item| !elsewhere || home_of(item) != queue_home)
            .unwrap();
        let home = home_of(&item);
        if elsewhere {
            fixture.runtime.shard_owner.write().unwrap().remove(home);
        }
        // No case has the task started anew because its worker took too long.
        item.next_state.workflow_task_timeout = Duration::hours(1);
        let offer = discovery_tests::offer(&item);
        let (run_key, logical_seq) = (offer.run_key, offer.logical_seq);
        let stored = fixture
            .store
            .commit_transition(run_key, item, WriteFence::Unfenced)
            .await
            .unwrap();
        assert!(matches!(stored, CommitResult::Applied { .. }));
        let broker = fixture.runtime.broker();
        broker
            .publish_workflow_task_at_home(offer, TaskSource::Default, None, Some(home))
            .await;
        Self {
            repo,
            fixture,
            run_key,
            logical_seq,
        }
    }

    /// Whether the node still has the task to give out, or has given it to a poll.
    async fn is_offered(&self) -> bool {
        let broker = self.fixture.runtime.broker();
        broker.knows_offer((self.run_key, self.logical_seq)).await
    }

    fn poll(&self) -> Poll {
        let (runtime, queue) = (self.fixture.runtime.clone(), self.fixture.queue.clone());
        tokio::spawn(async move {
            let worker = WorkerIdentity("worker".into());
            runtime
                .poll_workflow_activation(queue, None, worker, WAIT)
                .await
        })
    }

    /// The first poll goes while the store stands still at `point`. Returned are what
    /// holds the store, which fails there once this is dropped, the poll that waits, and
    /// how often a run had been read when the first poll went.
    async fn first_poll_leaves_at(&self, point: Point) -> (oneshot::Sender<()>, Poll, usize) {
        let (reached, stands_still) = self.repo.pause(point);
        let leaving = self.poll();
        reached.await.unwrap();
        let next = self.poll();
        settle().await;
        let reads = self.reads();
        leave(leaving).await;
        (stands_still, next, reads)
    }

    /// Signal the run through `node`, which owns it.
    fn signal(&self, node: &Node) -> JoinHandle<Result<CommitResult>> {
        let now = time::OffsetDateTime::now_utc();
        let signal = Command::Signal(SignalRequest {
            signal_name: "signal".into(),
            input: Payloads::default(),
            header: None,
            links: Vec::new(),
            request: RequestContext {
                request_id: RequestId(Uuid::new_v4().to_string()),
                ..RequestContext::unattributed(now)
            },
            now,
        });
        let (node, run_key) = (node.clone(), self.run_key);
        tokio::spawn(async move { node.submit(run_key, signal).await })
    }

    /// A signal has its turn at the run, and its commit stands still, so whatever comes
    /// after it waits.
    async fn keep_busy(
        &self,
        node: &Node,
    ) -> (JoinHandle<Result<CommitResult>>, oneshot::Sender<()>) {
        let (reached, stands_still) = self.repo.pause(Point::Commit);
        let signalled = self.signal(node);
        reached.await.unwrap();
        (signalled, stands_still)
    }

    /// How often a run was read. Each poll that takes the task reads its run.
    fn reads(&self) -> usize {
        self.repo.loads.load(Ordering::SeqCst) + self.repo.stats_loads.load(Ordering::SeqCst)
    }

    /// The poll was given the task, by the run's first start.
    async fn was_given_the_task(&self, polled: Option<WorkflowActivation>) {
        let Some(WorkflowActivation::WorkflowTask(started)) = polled else {
            panic!("the next poll had {polled:?}");
        };
        assert_eq!(started.run_key, self.run_key);
        assert_eq!(self.started().await, Some(started.token.started_event_id));
    }

    async fn started(&self) -> Option<i64> {
        let pending = self.stored().await.pending_workflow_task;
        pending.unwrap().started_event_id
    }

    async fn stored(&self) -> WorkflowState {
        let loaded = self.fixture.store.load_run(self.run_key).await.unwrap();
        let LoadedRun::Existing(state) = loaded else {
            panic!("run missing");
        };
        state
    }
}

/// The client of a poll goes, so the poll is dropped where it stands.
async fn leave(poll: Poll) {
    poll.abort();
    assert!(poll.await.unwrap_err().is_cancelled());
}

// The run is still being read, so nothing can have been committed. Temporal gives such a
// task back to its matcher at once (service/matching/matching_engine.go:848-849 and
// service/matching/pri_task_reader.go:116-130 @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn the_next_poll_has_the_task_at_once_if_the_run_was_still_being_read() {
    let case = Case::new().await;
    let from = Instant::now();
    let (_stands_still, next, _) = case.first_poll_leaves_at(Point::StatsLoad).await;
    let polled = next.await.unwrap().unwrap();
    assert_eq!(from.elapsed(), std::time::Duration::ZERO);
    case.was_given_the_task(polled).await;
    discovery_tests::stop(&case.fixture.runtime).await;
}

// The store doesn't answer whether the start is committed. The next poll has the task at
// once all the same. Its start waits for its turn at the run, and gets the task because
// the first commit fails here.
#[tokio::test(start_paused = true)]
async fn the_next_poll_has_the_task_at_once_if_the_start_may_be_committed() {
    let case = Case::new().await;
    let from = Instant::now();
    let (stands_still, next, reads) = case.first_poll_leaves_at(Point::Commit).await;
    settle().await;
    assert_eq!(case.reads(), reads + 1, "no poll has taken the task");
    assert_eq!(case.started().await, None);

    drop(stands_still);
    let polled = next.await.unwrap().unwrap();
    assert_eq!(from.elapsed(), std::time::Duration::ZERO);
    case.was_given_the_task(polled).await;
    discovery_tests::stop(&case.fixture.runtime).await;
}

// The start is being committed when its poll goes, or it is committed and only its answer is
// missing. The commit is not broken off. The next poll takes the task, but the run refuses
// it, and the poll waits on for other work. The task belongs to the poll that is gone. Its
// timeout is watched, and only that brings it back.
#[tokio::test(start_paused = true)]
async fn a_task_that_was_started_goes_to_no_other_poll() {
    for point in [Point::Commit, Point::Committed] {
        let case = Case::new().await;
        let from = Instant::now();
        let (stands_still, next, reads) = case.first_poll_leaves_at(point).await;
        assert_eq!(case.started().await.is_some(), point == Point::Committed);
        settle().await;
        assert_eq!(case.reads(), reads + 1, "no poll has taken the task");

        stands_still.send(()).unwrap();
        settle().await;
        let started = case.started().await;
        assert!(started.is_some());
        let watched = case.fixture.runtime.wft_timeout_tracking().snapshot();
        let watched: Vec<_> = watched
            .iter()
            .map(|task| (task.run_key, Some(task.started_event_id)))
            .collect();
        assert_eq!(watched, [(case.run_key, started)]);
        assert!(!case.is_offered().await);
        let reads = case.reads();
        let polled = next.await.unwrap().unwrap();
        assert!(polled.is_none(), "{polled:?}");
        assert_eq!(from.elapsed(), WAIT);
        assert_eq!(case.reads(), reads, "a poll took the task again");
        assert_eq!(case.started().await, started);
        discovery_tests::stop(&case.fixture.runtime).await;
    }
}

// Another command has the run when the poll goes, so its start waits behind that one. If it
// were committed all the same, the task would belong to nobody, and the start of the next
// poll, which waits behind it, would be refused. In v1.32.0 the wait for the workflow ends
// with the poll (service/history/workflow/cache/cache.go:327-357 @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn a_start_that_waits_its_turn_makes_way_for_the_next_poll() {
    let case = Case::new().await;
    let from = Instant::now();
    let node = &case.fixture.runtime;
    let (_, stands_still) = case.keep_busy(node).await;
    let leaving = case.poll();
    settle().await;
    let next = case.poll();
    settle().await;
    leave(leaving).await;
    settle().await;

    stands_still.send(()).unwrap();
    let polled = next.await.unwrap().unwrap();
    assert_eq!(from.elapsed(), std::time::Duration::ZERO);
    case.was_given_the_task(polled).await;
    discovery_tests::stop(node).await;
}

// The start waits for its turn on the node that owns the run. The call that brought it
// there ends with the poll, and what the owner does for the call ends with it.
#[tokio::test(start_paused = true)]
async fn a_start_that_waits_its_turn_at_the_owner_makes_way_for_the_next_poll() {
    let (case, owner, mut asked) = Case::of_run_elsewhere().await;
    let from = Instant::now();
    let (_, stands_still) = case.keep_busy(&owner).await;
    let start = |offered, worker| {
        let owner = owner.clone();
        tokio::spawn(async move { owner.start_forwarded_workflow_task(offered, worker).await })
    };
    let leaving = case.poll();
    let (_, offered, worker, reply) = asked.recv().await.unwrap();
    let first = start(offered, worker);
    let next = case.poll();
    settle().await;
    leave(leaving).await;
    assert!(reply.is_closed(), "someone waits for the first start");
    first.abort();
    let (_, offered, worker, reply) = asked.recv().await.unwrap();
    let second = start(offered, worker);
    settle().await;

    stands_still.send(()).unwrap();
    reply.send(second.await.unwrap()).unwrap();
    let polled = next.await.unwrap().unwrap();
    assert_eq!(from.elapsed(), std::time::Duration::ZERO);
    case.was_given_the_task(polled).await;
    discovery_tests::stop(&case.fixture.runtime).await;
    discovery_tests::stop(&owner).await;
}

// When many workers go at once, the runs whose starts nobody waits for aren't even read.
#[tokio::test(start_paused = true)]
async fn a_run_is_not_read_for_a_start_that_nobody_waits_for() {
    let case = Case::new().await;
    let from = Instant::now();
    let node = &case.fixture.runtime;
    let (signalled, stands_still) = case.keep_busy(node).await;
    let leaving = case.poll();
    settle().await;
    leave(leaving).await;
    // Another node's signal comes first, so this one has to read the run again and can't.
    // Whatever comes next has to read it too.
    let other = case.other_node();
    case.signal(&other).await.unwrap().unwrap();
    let (reads_again, cannot_read) = case.repo.pause(Point::Load);
    stands_still.send(()).unwrap();
    reads_again.await.unwrap();
    let reads = case.reads();
    drop(cannot_read);
    assert!(signalled.await.unwrap().is_err());
    settle().await;
    assert_eq!(case.reads(), reads);
    assert_eq!(case.started().await, None);

    let polled = case.poll().await.unwrap().unwrap();
    assert_eq!(from.elapsed(), std::time::Duration::ZERO);
    case.was_given_the_task(polled).await;
    discovery_tests::stop(node).await;
    discovery_tests::stop(&other).await;
}

// The start has its turn already when the poll goes, but another node's commit comes before
// its own. It would be tried again. The poll goes before that, or while the run is being
// read for it, and so nothing is committed for nobody.
#[tokio::test(start_paused = true)]
async fn a_start_that_has_its_turn_is_not_committed_once_its_poll_is_gone() {
    for goes_during_the_read in [false, true] {
        let case = Case::new().await;
        let from = Instant::now();
        let node = &case.fixture.runtime;
        let (reached, stands_still) = case.repo.pause(Point::Commit);
        let leaving = case.poll();
        reached.await.unwrap();
        let other = case.other_node();
        case.signal(&other).await.unwrap().unwrap();
        if goes_during_the_read {
            let (reads_again, read) = case.repo.pause(Point::Load);
            stands_still.send(()).unwrap();
            reads_again.await.unwrap();
            leave(leaving).await;
            read.send(()).unwrap();
        } else {
            leave(leaving).await;
            stands_still.send(()).unwrap();
        }
        settle().await;
        assert_eq!(case.repo.commit_conflicts.load(Ordering::SeqCst), 1);
        assert_eq!(case.started().await, None);

        let polled = case.poll().await.unwrap().unwrap();
        assert_eq!(from.elapsed(), std::time::Duration::ZERO);
        case.was_given_the_task(polled).await;
        discovery_tests::stop(node).await;
        discovery_tests::stop(&other).await;
    }
}

// A reset holds back everything that writes in the home of its run. Whatever waited reads
// its own run again after that, and during this read the poll goes. Only a look between the
// read and the commit can see it.
#[tokio::test(start_paused = true)]
async fn a_start_that_was_held_back_is_not_committed_once_its_poll_is_gone() {
    let case = Case::new().await;
    let from = Instant::now();
    let node = &case.fixture.runtime;
    let home = node.execution_home(&case.stored().await);
    let writers = node.shard_owner.read().unwrap().write_barrier(home);
    let held_back = writers.write_owned().await;
    let leaving = case.poll();
    settle().await;
    let (reads_again, read) = case.repo.pause(Point::Load);
    let owner = &node.shard_owner;
    owner.write().unwrap().invalidate_published_states();
    drop(held_back);
    reads_again.await.unwrap();
    leave(leaving).await;
    read.send(()).unwrap();
    settle().await;
    assert_eq!(case.started().await, None);

    let polled = case.poll().await.unwrap().unwrap();
    assert_eq!(from.elapsed(), std::time::Duration::ZERO);
    case.was_given_the_task(polled).await;
    discovery_tests::stop(node).await;
}

// A speculative task isn't given back, because its offer isn't kept. Its start isn't
// committed for nobody either, so the five seconds in which a worker may take it run on.
// After them a normal task takes its place
// (service/history/tasks/workflow_task_timer.go:15-18 @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn a_speculative_task_whose_poll_is_gone_is_replaced_in_its_own_time() {
    let case = Case::new().await;
    let node = &case.fixture.runtime;
    let polled = case.poll().await.unwrap().unwrap();
    let Some(WorkflowActivation::WorkflowTask(first)) = polled else {
        panic!("the first poll had {polled:?}");
    };
    let completed = completion_inline_tests::completion(&first, false);
    node.complete_workflow_task(completed).await.unwrap();
    let update = |id: &'static str| {
        let execution = ExecutionRef {
            namespace_id: case.fixture.queue.namespace_id,
            workflow_id: first.workflow_id.clone(),
            run_id: Some(first.run_id),
        };
        let request = RequestContext {
            request_id: RequestId(id.into()),
            ..RequestContext::unattributed(time::OffsetDateTime::now_utc())
        };
        let update = AdmittedUpdateRequest::new(id, "name", Payloads::default());
        let (node, policy) = (node.clone(), UpdateWaitPolicy::Admitted);
        tokio::spawn(async move {
            let wait = Duration::seconds(60);
            node.update_workflow(execution, update, request, wait, policy, 0, false)
                .await
        })
    };
    let (from, really_from) = (Instant::now(), std::time::Instant::now());
    update("first").await.unwrap().unwrap();
    // The second one joins the task of the first.
    let (reached, stands_still) = case.repo.pause(Point::Commit);
    let second = update("second");
    reached.await.unwrap();
    let reads = case.reads();
    let leaving = case.poll();
    settle().await;
    assert_eq!(case.reads(), reads + 1, "the poll hasn't taken the task");
    leave(leaving).await;
    stands_still.send(()).unwrap();
    second.await.unwrap().unwrap();
    settle().await;
    let pending = case.stored().await.pending_workflow_task.unwrap();
    assert_eq!(pending.task_type, WorkflowTaskType::Speculative);
    assert_eq!(pending.started_event_id, None);

    let polled = case.poll().await.unwrap().unwrap();
    let waited = from.elapsed();
    // The five seconds are counted by the system's clock, which goes on while the case runs.
    // On a slow machine the poll has that much less to wait.
    let counted = waited + really_from.elapsed();
    assert!(counted > std::time::Duration::from_secs(4), "{counted:?}");
    assert!(waited < std::time::Duration::from_secs(6), "{waited:?}");
    case.was_given_the_task(polled).await;
    let pending = case.stored().await.pending_workflow_task.unwrap();
    assert_eq!(pending.task_type, WorkflowTaskType::Normal);
    discovery_tests::stop(node).await;
}

// Every other command counts without its caller. A client that has sent a signal and gone
// away has signalled the run.
#[tokio::test(start_paused = true)]
async fn a_signal_is_committed_though_its_caller_is_gone() {
    let case = Case::new().await;
    let node = &case.fixture.runtime;
    let before = case.stored().await.transition_seq.0;
    let (signalled, stands_still) = case.keep_busy(node).await;
    let waits = case.signal(node);
    settle().await;
    waits.abort();
    assert!(waits.await.unwrap_err().is_cancelled());
    stands_still.send(()).unwrap();
    signalled.await.unwrap().unwrap();
    settle().await;
    assert_eq!(case.stored().await.transition_seq.0, before + 2);
    discovery_tests::stop(node).await;
}

// Another node owns the run, and only that node knows whether it has started the task. It
// is asked again at once, and gives the task out once.
#[tokio::test(start_paused = true)]
async fn the_next_poll_asks_the_owner_again_at_once() {
    for first_is_committed in [false, true] {
        let (case, owner, mut asked) = Case::of_run_elsewhere().await;
        let from = Instant::now();
        let leaving = case.poll();
        let (_, offered, worker, reply) = asked.recv().await.unwrap();
        let next = case.poll();
        settle().await;
        leaving.abort();
        assert!(leaving.await.unwrap_err().is_cancelled());
        let (_, again, other_worker, other_reply) = asked.recv().await.unwrap();
        assert_eq!(from.elapsed(), std::time::Duration::ZERO);

        if first_is_committed {
            let first = owner.start_forwarded_workflow_task(offered, worker).await;
            assert!(first.is_ok(), "{first:?}");
        }
        let started = case.started().await;
        assert_eq!(started.is_some(), first_is_committed);
        assert!(reply.is_closed(), "someone waits for the first start");
        let second = owner
            .start_forwarded_workflow_task(again, other_worker)
            .await;
        other_reply.send(second).unwrap();
        settle().await;
        assert!(!case.is_offered().await);

        let polled = next.await.unwrap().unwrap();
        if first_is_committed {
            assert!(polled.is_none(), "{polled:?}");
            assert_eq!(from.elapsed(), WAIT);
            assert_eq!(case.started().await, started);
        } else {
            assert_eq!(from.elapsed(), std::time::Duration::ZERO);
            case.was_given_the_task(polled).await;
        }
        assert!(asked.try_recv().is_err(), "the owner was asked once more");
        discovery_tests::stop(&case.fixture.runtime).await;
        discovery_tests::stop(&owner).await;
    }
}

// The poll is still there when its start fails, and another one waits. If the task went to
// one of them at once, they would ask the owner again and again without a pause.
#[tokio::test(start_paused = true)]
async fn a_start_that_fails_keeps_the_task_until_its_lease_ends() {
    let (case, owner, mut asked) = Case::of_run_elsewhere().await;
    let from = Instant::now();
    let polls = [case.poll(), case.poll()];
    let (_, _, _, reply) = asked.recv().await.unwrap();
    settle().await;
    let unavailable = crate::RetryableWorkflowTaskStart("owner unavailable".into());
    reply.send(Err(unavailable.into())).unwrap();

    let (_, again, _, _held) = asked.recv().await.unwrap();
    let waited = from.elapsed();
    let latest = OFFER_LEASE + DISCOVERY_PERIOD;
    assert!((OFFER_LEASE..=latest).contains(&waited), "{waited:?}");
    assert_eq!(again.run_key, case.run_key);
    for poll in polls {
        poll.abort();
    }
    discovery_tests::stop(&case.fixture.runtime).await;
    discovery_tests::stop(&owner).await;
}
