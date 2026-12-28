//! An unstarted speculative workflow task whose shard moves, through whole nodes
//! over one store.
//!
//! The task stays with the run, but the update that it carries goes with the
//! memory of the shard's last owner, whose caller is told to ask again. What the
//! caller finds then depends on what the next owner has done with the run.

use tokeira_clock::Clock;
use tokeira_kernel::{
    HistoryEventKind, UpdateProtocolBody, WorkflowCommand, WorkflowTaskTimeoutType,
    WorkflowTaskType,
};
use tokeira_storage::InMemoryStore;
use tokeira_types::LogicalTaskSeq;
use tokio::{task::JoinHandle, time::Instant};

use super::{
    completion_inline_tests::completion,
    lease_fence_tests::{
        HOME, NODE_A, NODE_B, PausedTokioClock, fenced_node, signal, start_request,
    },
    start_routing_tests::settle,
    *,
};

type Node = Arc<TokeiraRuntime<InMemoryStore>>;
type Answer = JoinHandle<Result<UpdateLifecycleSnapshot>>;

/// How long an unstarted speculative task may wait on a normal queue
/// (`service/history/tasks/workflow_task_timer.go:15-18 @ v1.32.0`).
const WINDOW: std::time::Duration = std::time::Duration::from_secs(5);
/// Longer than any wait in these tests.
const LONG: std::time::Duration = std::time::Duration::from_secs(60);

/// A run that waits for its next task, on the first of two nodes.
struct Fleet {
    store: Arc<InMemoryStore>,
    clock: Arc<dyn Clock>,
    first: Node,
    second: Node,
    queue: QueueKey,
    execution: ExecutionRef,
    run: RunKey,
}

impl Fleet {
    async fn new() -> Self {
        let store = Arc::new(InMemoryStore::default());
        let clock: Arc<dyn Clock> = Arc::new(PausedTokioClock::new());
        let [first, second] = [NODE_A, NODE_B]
            .map(|owner| Arc::new(fenced_node(store.clone(), owner, clock.clone())));
        first.acquire_shard(HOME).await.unwrap();
        let request = start_request();
        let queue = QueueKey {
            namespace_id: request.namespace_id,
            task_queue: request.task_queue.clone(),
            task_kind: TaskKind::Workflow,
            deployment: None,
            build_id: None,
        };
        let execution = ExecutionRef {
            namespace_id: request.namespace_id,
            workflow_id: request.workflow_id.clone(),
            run_id: Some(request.run_id),
        };
        let run = request.run_key;
        first.start_workflow(request).await.unwrap();
        let fleet = Self {
            store,
            clock,
            first,
            second,
            queue,
            execution,
            run,
        };
        let task = fleet.poll(&fleet.first).await;
        fleet
            .first
            .complete_workflow_task(completion(&task, false))
            .await
            .unwrap();
        assert!(fleet.state().await.pending_workflow_task.is_none());
        fleet
    }

    fn request() -> AdmittedUpdateRequest {
        AdmittedUpdateRequest::new("update", "handler", Payloads::default())
    }

    /// Ask `node` for the update, whose caller waits for its result.
    fn update(&self, node: &Node) -> Answer {
        let (node, execution, now) = (node.clone(), self.execution.clone(), self.clock.now());
        tokio::spawn(async move {
            node.update_workflow(
                execution,
                Self::request(),
                RequestContext {
                    request_id: RequestId(Uuid::new_v4().to_string()),
                    ..RequestContext::unattributed(now)
                },
                Duration::try_from(LONG).unwrap(),
                UpdateWaitPolicy::Completed,
                0,
                false,
            )
            .await
        })
    }

    /// Have the first node admit the update. Its task waits on the queue.
    async fn admit(&self) -> (Answer, LogicalTaskSeq) {
        let answer = self.update(&self.first);
        settle().await;
        (answer, self.speculative().await)
    }

    /// The run's task, which is speculative and which no worker has started.
    async fn speculative(&self) -> LogicalTaskSeq {
        let task = self.state().await.pending_workflow_task.unwrap();
        assert_eq!(task.task_type, WorkflowTaskType::Speculative);
        assert_eq!(task.started_event_id, None);
        task.logical_seq
    }

    /// Move the shard from the first node to the second, whose update's `caller`
    /// is told at once to ask again.
    async fn leave_the_first(&self, caller: Answer) {
        let left = Instant::now();
        Self::hand_over(&self.first, &self.second).await;
        let error = caller.await.unwrap().unwrap_err();
        assert!(error.is::<crate::UpdateAbortedByServer>(), "{error:?}");
        assert!(left.elapsed().is_zero());
    }

    async fn hand_over(from: &Node, to: &Node) {
        MembershipShardLifecycle::relinquish_shard(from.as_ref(), HOME)
            .await
            .unwrap();
        to.acquire_shard(HOME).await.unwrap();
    }

    /// Who has the shard in the end: the second node, or the first one again
    /// when `back`.
    async fn owner(&self, back: bool) -> &Node {
        if !back {
            return &self.second;
        }
        Self::hand_over(&self.second, &self.first).await;
        &self.first
    }

    /// Lose the offer that `node` holds, as when the worker that it went to is
    /// gone before it starts the task.
    async fn lose_the_offer(&self, node: &Node) {
        let claimed = node
            .broker
            .try_claim_workflow_task(&self.queue, self.run)
            .await;
        assert!(claimed.is_some(), "the new owner offers the task");
        let again = node
            .broker
            .try_claim_workflow_task(&self.queue, self.run)
            .await;
        assert!(again.is_none(), "it offers the task once");
    }

    async fn poll(&self, node: &Node) -> StartedWorkflowTask {
        node.poll_workflow_task(self.queue.clone(), WorkerIdentity("worker".into()), LONG)
            .await
            .unwrap()
            .expect("a worker gets a task")
    }

    async fn state(&self) -> WorkflowState {
        let LoadedRun::Existing(state) = self.store.load_run(self.run).await.unwrap() else {
            panic!("the run exists");
        };
        state
    }

    /// How many events of the run are of this kind.
    async fn recorded(&self, kind: impl Fn(&HistoryEventKind) -> bool) -> usize {
        let history = self.store.read_history_to_end(self.run, 0).await.unwrap();
        history.iter().filter(|event| kind(&event.kind)).count()
    }

    /// Have the worker answer the update with `task`, and `answer`'s caller get
    /// the result. The run records the update once.
    async fn answer(&self, node: &Node, task: &StartedWorkflowTask, answer: Answer) {
        assert_eq!(node.pending_update_transports(self.run, false).len(), 1);
        let mut completed = completion(task, false);
        completed.now = self.clock.now();
        completed.commands = vec![
            WorkflowCommand::ProtocolMessage {
                message_id: "accept".into(),
                body: UpdateProtocolBody::Accepted {
                    update_id: "update".into(),
                    accepted_request: Some(Self::request()),
                    sequencing_event_id: task.token.started_event_id - 1,
                },
            },
            WorkflowCommand::ProtocolMessage {
                message_id: "respond".into(),
                body: UpdateProtocolBody::Completed {
                    update_id: "update".into(),
                    result: Payloads::default(),
                    failure: None,
                    identity: String::new(),
                    meta_update_id: Some("update".into()),
                },
            },
        ];
        node.complete_workflow_task(completed).await.unwrap();
        let snapshot = answer.await.unwrap().unwrap();
        assert_eq!(snapshot.stage, UpdateLifecycleStage::Completed);
        let accepted = |kind: &HistoryEventKind| {
            matches!(
                kind,
                HistoryEventKind::WorkflowExecutionUpdateAccepted { .. }
                    | HistoryEventKind::WorkflowExecutionUpdateAcceptedV2 { .. }
            )
        };
        assert_eq!(self.recorded(accepted).await, 1);
    }

    async fn stop(self) {
        for node in [self.first, self.second] {
            discovery_tests::stop(&node).await;
        }
    }
}

// The next owner offers the stored task once, and here that offer is lost. While
// nobody asks for the update, the task counts for nothing: nothing ends it, and
// nothing is written, as v1.32.0 has neither of them in memory by then
// (`service/history/api/updateworkflow/api.go:180-203 @ v1.32.0`). A caller who
// asks again gets the update admitted with the stored task, whose deadline holds:
// with time left the task ends then, and an overdue one at once.
#[tokio::test(start_paused = true)]
async fn an_update_sent_again_meets_the_stored_deadline_of_its_task() {
    for (back, away) in [false, true]
        .into_iter()
        .flat_map(|back| [0, 2, 20].map(|away| (back, std::time::Duration::from_secs(away))))
    {
        let case = format!("back {back}, away {away:?}");
        let fleet = Fleet::new().await;
        let scheduled = Instant::now();
        let (caller, waiting) = fleet.admit().await;
        let stored = fleet.state().await;
        fleet.leave_the_first(caller).await;
        let owner = fleet.owner(back).await;
        fleet.lose_the_offer(owner).await;
        tokio::time::sleep(away).await;
        assert_eq!(fleet.state().await, stored, "{case}");

        let caller = fleet.update(owner);
        settle().await;
        if away < WINDOW {
            assert_eq!(fleet.speculative().await, waiting, "{case}");
        }
        let task = fleet.poll(owner).await;
        let (waited, due) = (scheduled.elapsed(), WINDOW.max(away));
        let soon_after = due + std::time::Duration::from_millis(10);
        assert!(waited >= due && waited < soon_after, "{case}: {waited:?}");
        assert_ne!(task.token.logical_seq, waiting, "{case}");
        let started = fleet.state().await.pending_workflow_task.unwrap();
        assert_eq!(started.task_type, WorkflowTaskType::Normal, "{case}");
        let untaken = |kind: &HistoryEventKind| {
            matches!(
                kind,
                HistoryEventKind::WorkflowTaskTimedOut {
                    timeout_type: WorkflowTaskTimeoutType::ScheduleToStart,
                    ..
                }
            )
        };
        assert_eq!(fleet.recorded(untaken).await, 1, "{case}");

        fleet.answer(owner, &task, caller).await;
        fleet.stop().await;
    }
}

// The next owner's first commit on the run drops the update with its task,
// because it has no request for either. An entry that the first node kept while
// the shard was away would then know an update that the run doesn't have: a
// caller who asks again would wait for it, and no task would carry it.
#[tokio::test(start_paused = true)]
async fn an_update_that_the_next_owner_dropped_is_admitted_again() {
    for back in [false, true] {
        let fleet = Fleet::new().await;
        let (caller, waiting) = fleet.admit().await;
        fleet.leave_the_first(caller).await;
        fleet.second.submit(fleet.run, signal(0)).await.unwrap();
        let state = fleet.state().await;
        assert!(state.admitted_updates.is_empty());
        assert_ne!(state.pending_workflow_task.unwrap().logical_seq, waiting);

        let owner = fleet.owner(back).await;
        let caller = fleet.update(owner);
        settle().await;
        let task = fleet.poll(owner).await;
        fleet.answer(owner, &task, caller).await;
        fleet.stop().await;
    }
}
