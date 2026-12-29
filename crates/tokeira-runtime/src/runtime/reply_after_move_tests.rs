//! A worker's reply to a task that was running when its execution home moved to
//! another node: the run's stored state alone decides it, whatever epoch its
//! token carries, and only the home's present owner can write it.

use tokeira_kernel::{
    HistoryEvent, Reject, UpdateProtocolBody, WorkflowTaskFailedCause, WorkflowTaskType,
};
use tokeira_storage::InMemoryStore;

use super::{
    completion_eager_tests::schedule,
    completion_inline_tests::{admit, completion},
    lease_fence_tests::{HOME, NODE_A, NODE_B, fenced_node, start_request},
    repair_tests::{Point, Repo},
    timer_deadline_tests::fixture_on,
    *,
};

const WAIT: std::time::Duration = std::time::Duration::from_secs(5);
const ACTIVITY: &str = "activity";

type Node = TokeiraRuntime<InMemoryStore>;

/// Two nodes over one store. `a` holds the home of every run at first.
struct Nodes {
    store: Arc<InMemoryStore>,
    a: Node,
    b: Node,
}

impl Nodes {
    async fn new(eager: bool) -> Self {
        let store = Arc::new(InMemoryStore::with_shard_count(1));
        let a = fenced_node(store.clone(), NODE_A, tokeira_clock::system_clock())
            .with_activity_eager_execution(eager);
        let b = fenced_node(store.clone(), NODE_B, tokeira_clock::system_clock());
        a.acquire_shard(HOME).await.unwrap();
        Self { store, a, b }
    }

    /// Move the home to `b`, and back to `a` when `back`. Returns the owner and
    /// the node that held the home before it.
    async fn moved(&self, back: bool) -> (&Node, &Node) {
        hand_over(&self.a, &self.b).await;
        if !back {
            return (&self.b, &self.a);
        }
        hand_over(&self.b, &self.a).await;
        (&self.a, &self.b)
    }

    /// Give the home to `b` while `a` still believes it holds it.
    async fn taken_over(&self) -> ShardEpoch {
        let released = self
            .store
            .relinquish_bundle(HOME, NODE_A.to_owned(), epoch(&self.a).unwrap())
            .await
            .unwrap();
        assert!(
            matches!(released, LeaseOutcome::Acquired { .. }),
            "{released:?}"
        );
        let taken = self.b.acquire_shard(HOME).await.unwrap();
        assert!(self.a.shard_owner.read().unwrap().is_active(HOME));
        taken
    }

    async fn state(&self, run_key: RunKey) -> WorkflowState {
        match self.store.load_run(run_key).await.unwrap() {
            LoadedRun::Existing(state) => state,
            other => panic!("the run: {other:?}"),
        }
    }

    async fn history(&self, run_key: RunKey) -> Vec<HistoryEvent> {
        self.store.read_history_to_end(run_key, 0).await.unwrap()
    }
}

fn epoch(node: &Node) -> Option<ShardEpoch> {
    node.shard_owner.read().unwrap().epoch_of(HOME)
}

async fn hand_over(from: &Node, to: &Node) {
    let before = epoch(from).unwrap();
    MembershipShardLifecycle::relinquish_shard(from, HOME)
        .await
        .unwrap();
    assert_eq!(epoch(from), None);
    let after = to.acquire_shard(HOME).await.unwrap();
    assert!(after.0 > before.0, "{before:?} to {after:?}");
}

/// The outcome of `work`, which must come long before its callers' time is up.
/// Boxed, because two calls side by side take up much of a test thread's stack.
pub(super) fn in_time<T>(case: &str, work: impl Future<Output = T>) -> impl Future<Output = T> {
    let work = tokio::time::timeout(WAIT, Box::pin(work));
    async move { work.await.unwrap_or_else(|_| panic!("{case}: no answer")) }
}

fn worker() -> WorkerIdentity {
    WorkerIdentity("worker".into())
}

fn request() -> RequestContext {
    RequestContext::unattributed(OffsetDateTime::now_utc())
}

fn payloads(data: &str) -> Payloads {
    Payloads(vec![Payload::new(data.as_bytes().to_vec())])
}

/// Start a run on `node` and return its workflow-task queue.
pub(super) async fn start<R: RunRepository + 'static>(node: &TokeiraRuntime<R>) -> QueueKey {
    let mut start = start_request();
    // A reset refuses a run whose key isn't its IDs'.
    start.run_key = RunKey::derive(start.namespace_id, &start.workflow_id, start.run_id);
    let queue = QueueKey {
        namespace_id: start.namespace_id,
        task_queue: start.task_queue.clone(),
        task_kind: TaskKind::Workflow,
        deployment: None,
        build_id: None,
    };
    node.start_workflow(start).await.unwrap();
    queue
}

pub(super) async fn workflow_task<R: RunRepository + 'static>(
    node: &TokeiraRuntime<R>,
    queue: &QueueKey,
) -> StartedWorkflowTask {
    node.poll_workflow_task(queue.clone(), worker(), WAIT)
        .await
        .unwrap()
        .expect("a workflow task")
}

async fn activity_task(node: &Node, queue: &QueueKey) -> StartedActivityTask {
    let queue = QueueKey {
        task_kind: TaskKind::Activity,
        task_queue: TaskQueueName("activities".into()),
        ..queue.clone()
    };
    node.poll_activity_task(queue, worker(), WAIT)
        .await
        .unwrap()
        .expect("an activity task")
}

/// Schedule an activity on `node`. Returns the eager task, when there is one.
async fn scheduled_activity(node: &Node, retry: bool) -> (QueueKey, Option<StartedActivityTask>) {
    let queue = start(node).await;
    let first = workflow_task(node, &queue).await;
    let mut reply = completion(&first, false);
    reply.commands = vec![schedule(ACTIVITY, retry)];
    let outcome = node
        .complete_workflow_task_with_result(reply)
        .await
        .unwrap();
    (queue, outcome.activity_tasks.into_iter().next())
}

async fn running_activity(node: &Node, retry: bool) -> (QueueKey, StartedActivityTask) {
    let (queue, eager) = scheduled_activity(node, retry).await;
    let task = match eager {
        Some(task) => task,
        None => activity_task(node, &queue).await,
    };
    (queue, task)
}

fn signal_request() -> SignalRequest {
    SignalRequest {
        signal_name: "signal".into(),
        input: Payloads::default(),
        header: None,
        links: Vec::new(),
        request: request(),
        now: OffsetDateTime::now_utc(),
    }
}

pub(super) fn signal() -> Command {
    Command::Signal(signal_request())
}

async fn request_cancel(node: &Node, queue: &QueueKey, token: &ActivityTaskToken) {
    node.submit(token.run_key, signal()).await.unwrap();
    let task = workflow_task(node, queue).await;
    let mut reply = completion(&task, false);
    reply.commands = vec![WorkflowCommand::RequestCancelActivity {
        scheduled_event_id: token.schedule_event_id,
    }];
    node.complete_workflow_task(reply).await.unwrap();
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum ActivityReply {
    Heartbeat,
    Completed,
    Failed,
    Canceled,
}

const ACTIVITY_REPLIES: [ActivityReply; 4] = [
    ActivityReply::Heartbeat,
    ActivityReply::Completed,
    ActivityReply::Failed,
    ActivityReply::Canceled,
];

impl ActivityReply {
    async fn send(self, node: &Node, token: &ActivityTaskToken) -> Result<()> {
        let token = token.clone();
        let worker = Some(worker());
        let commit = match self {
            Self::Heartbeat => {
                return node
                    .record_activity_heartbeat(token, Some(payloads("progress")), worker)
                    .await
                    .map(|_| ());
            }
            Self::Completed => {
                node.complete_activity_task(token, payloads("result"), worker, request())
                    .await?
            }
            Self::Failed => {
                return node
                    .fail_activity_task(
                        token,
                        Payload::new(b"failure".to_vec()),
                        crate::retry::ActivityFailure::Other,
                        None,
                        worker,
                        request(),
                    )
                    .await;
            }
            Self::Canceled => {
                node.cancel_activity_task(token, None, worker, request())
                    .await?
            }
        };
        assert!(matches!(commit, CommitResult::Applied { .. }), "{commit:?}");
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum TaskReply {
    Completed,
    Failed,
    /// A completion whose command fails the task.
    BadCommand,
}

impl TaskReply {
    async fn send(self, node: &Node, task: &StartedWorkflowTask) -> Result<()> {
        let commit = match self {
            Self::Completed => node.complete_workflow_task(completion(task, false)).await?,
            Self::Failed => {
                node.fail_workflow_task(
                    task.token.clone(),
                    WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure,
                    None,
                    worker(),
                    request(),
                    OffsetDateTime::now_utc(),
                )
                .await?
            }
            Self::BadCommand => {
                let mut reply = completion(task, false);
                reply.commands = vec![WorkflowCommand::RequestCancelActivity {
                    scheduled_event_id: 1,
                }];
                node.complete_workflow_task(reply).await?
            }
        };
        assert!(matches!(commit, CommitResult::Applied { .. }), "{commit:?}");
        Ok(())
    }
}

fn assert_not_owner(answer: Result<()>, case: &str) {
    let error = answer.expect_err(case);
    assert!(error.is::<NotShardOwner>(), "{case}: {error:?}");
}

/// `node` resolves no activity of the run by ID, whatever the activity's state.
async fn assert_answers_for_no_activity(node: &Node, run_key: RunKey) {
    match node.resolve_activity_token(run_key, ACTIVITY).await {
        Err(crate::ActivityTokenResolutionError::Runtime(error)) => {
            assert!(error.is::<NotShardOwner>(), "{error:?}");
        }
        other => panic!("{other:?}"),
    }
}

fn assert_activity_gone(answer: Result<()>, case: &str) {
    let error = answer.expect_err(case);
    assert!(error.is::<ActivityTaskNotFound>(), "{case}: {error:?}");
}

/// v1.32.0's `ErrWorkflowTaskNotFound`, which the edge words.
fn assert_workflow_task_gone(answer: Result<()>, case: &str) {
    let error = answer.expect_err(case);
    assert!(
        matches!(
            error.downcast_ref::<crate::KernelRejected>(),
            Some(crate::KernelRejected(
                Reject::NoPendingWorkflowTask
                    | Reject::WorkflowTaskSeqMismatch { .. }
                    | Reject::WorkflowTaskTokenMismatch
                    | Reject::WorkflowTaskNotStarted { .. }
            ))
        ),
        "{case}: {error:?}"
    );
}

fn count(history: &[HistoryEvent], kind: impl Fn(&HistoryEventKind) -> bool) -> usize {
    history.iter().filter(|event| kind(&event.kind)).count()
}

/// The new owner records an activity's outcome once, with the start that the
/// former owner recorded, and refuses every further reply to that attempt.
#[tokio::test]
async fn an_activity_reply_from_before_a_move_is_recorded_once() {
    for back in [false, true] {
        for (reply, retry, eager) in [
            (ActivityReply::Completed, false, false),
            (ActivityReply::Completed, true, false),
            (ActivityReply::Completed, true, true),
            (ActivityReply::Failed, false, false),
            (ActivityReply::Failed, true, false),
            (ActivityReply::Canceled, true, false),
        ] {
            let case = format!("{reply:?}, back {back}, retry {retry}, eager {eager}");
            let nodes = Nodes::new(eager).await;
            let (queue, task) = running_activity(&nodes.a, retry).await;
            let run_key = task.run_key;
            let canceled = reply == ActivityReply::Canceled;
            if canceled {
                request_cancel(&nodes.a, &queue, &task.token).await;
            }
            let (owner, former) = nodes.moved(back).await;
            assert_ne!(epoch(owner), Some(task.token.shard_epoch));

            assert_not_owner(reply.send(former, &task.token).await, &case);
            let heartbeat = owner
                .record_activity_heartbeat(task.token.clone(), None, None)
                .await
                .unwrap_or_else(|error| panic!("{case}: {error:?}"));
            assert_eq!(heartbeat.cancel_requested, canceled, "{case}");
            reply
                .send(owner, &task.token)
                .await
                .unwrap_or_else(|error| panic!("{case}: {error:?}"));

            let retried = reply == ActivityReply::Failed && retry;
            let state = nodes.state(run_key).await;
            let history = nodes.history(run_key).await;
            let outcomes = count(&history, |kind| {
                matches!(
                    kind,
                    HistoryEventKind::ActivityTaskCompleted { .. }
                        | HistoryEventKind::ActivityTaskFailed { .. }
                        | HistoryEventKind::ActivityTaskCanceled { .. }
                )
            });
            if retried {
                assert_eq!(outcomes, 0, "{case}");
                assert_eq!(state.activities[ACTIVITY].attempt, 2, "{case}");
            } else {
                assert_eq!(outcomes, 1, "{case}");
                assert!(!state.activities.contains_key(ACTIVITY), "{case}");
                let starts: Vec<_> = history
                    .iter()
                    .filter_map(|event| match &event.kind {
                        HistoryEventKind::ActivityTaskStarted { identity, .. } => {
                            Some((event.happened_at, identity.clone()))
                        }
                        _ => None,
                    })
                    .collect();
                assert_eq!(starts, [(task.started_time, worker())], "{case}");
            }
            for repeated in ACTIVITY_REPLIES {
                let case = format!("{case}, then {repeated:?}");
                assert_activity_gone(repeated.send(owner, &task.token).await, &case);
                // Only the owner answers for the task, also once it is gone.
                assert_not_owner(repeated.send(former, &task.token).await, &case);
            }
            assert_answers_for_no_activity(former, run_key).await;
            assert_eq!(nodes.state(run_key).await, state, "{case}");

            if retried {
                let next = activity_task(owner, &queue).await;
                assert_eq!(next.attempt, 2, "{case}");
                for late in ACTIVITY_REPLIES {
                    let case = format!("{case}, then {late:?} to the first attempt");
                    assert_activity_gone(late.send(owner, &task.token).await, &case);
                }
                ActivityReply::Completed
                    .send(owner, &next.token)
                    .await
                    .unwrap();
            }
        }
    }
}

/// The details of the last heartbeat reach the next attempt, whether the former
/// owner recorded it or the new one.
#[tokio::test]
async fn heartbeat_details_survive_a_move() {
    for back in [false, true] {
        for later in [false, true] {
            let nodes = Nodes::new(false).await;
            let (queue, task) = running_activity(&nodes.a, true).await;
            nodes
                .a
                .record_activity_heartbeat(task.token.clone(), Some(payloads("before")), None)
                .await
                .unwrap();
            let (owner, _) = nodes.moved(back).await;
            if later {
                owner
                    .record_activity_heartbeat(task.token.clone(), Some(payloads("after")), None)
                    .await
                    .unwrap();
            }
            ActivityReply::Failed
                .send(owner, &task.token)
                .await
                .unwrap();
            let next = activity_task(owner, &queue).await;
            assert_eq!(next.attempt, 2);
            assert_eq!(
                next.heartbeat_details,
                Some(payloads(if later { "after" } else { "before" })),
                "back {back}, later {later}"
            );
        }
    }
}

/// The new owner accepts a workflow-task reply once, for a first attempt and for
/// a retry whose start no history event records.
#[tokio::test]
async fn a_workflow_task_reply_from_before_a_move_is_accepted_once() {
    for back in [false, true] {
        for (reply, attempt) in [
            (TaskReply::Completed, 1),
            (TaskReply::Completed, 2),
            (TaskReply::Failed, 1),
            (TaskReply::BadCommand, 1),
        ] {
            let case = format!("{reply:?}, back {back}, attempt {attempt}");
            let nodes = Nodes::new(false).await;
            let queue = start(&nodes.a).await;
            let mut task = workflow_task(&nodes.a, &queue).await;
            if attempt == 2 {
                TaskReply::Failed.send(&nodes.a, &task).await.unwrap();
                task = workflow_task(&nodes.a, &queue).await;
            }
            assert_eq!(task.token.attempt, attempt);
            let (owner, former) = nodes.moved(back).await;
            assert_ne!(epoch(owner), Some(task.token.shard_epoch));

            assert_not_owner(reply.send(former, &task).await, &case);
            let answer = reply.send(owner, &task).await;
            if reply == TaskReply::BadCommand {
                let error = answer.expect_err(&case);
                let refused = error
                    .downcast_ref::<crate::errors::InvalidWorkflowCommand>()
                    .unwrap_or_else(|| panic!("{case}: {error:?}"));
                assert!(refused.task_failed, "{case}");
            } else {
                answer.unwrap_or_else(|error| panic!("{case}: {error:?}"));
            }

            let state = nodes.state(task.run_key).await;
            let history = nodes.history(task.run_key).await;
            let completed = count(&history, |kind| {
                matches!(kind, HistoryEventKind::WorkflowTaskCompleted { .. })
            });
            let started = count(&history, |kind| {
                matches!(kind, HistoryEventKind::WorkflowTaskStarted { .. })
            });
            assert_eq!(started, attempt as usize, "{case}");
            if reply == TaskReply::Completed {
                assert_eq!(completed, 1, "{case}");
                assert!(state.pending_workflow_task.is_none(), "{case}");
            } else {
                assert_eq!(completed, 0, "{case}");
                let next = state.pending_workflow_task.as_ref().unwrap();
                assert_eq!((next.attempt, next.started_event_id), (2, None), "{case}");
            }
            let repeats = [
                TaskReply::Completed,
                TaskReply::Failed,
                TaskReply::BadCommand,
            ];
            for repeated in repeats {
                let case = format!("{case}, then {repeated:?}");
                assert_workflow_task_gone(repeated.send(owner, &task).await, &case);
                assert_not_owner(repeated.send(former, &task).await, &case);
            }
            assert_eq!(nodes.state(task.run_key).await, state, "{case}");

            // The next task is another attempt, or another task altogether.
            if reply == TaskReply::Completed {
                owner.submit(task.run_key, signal()).await.unwrap();
            }
            let next = workflow_task(owner, &queue).await;
            let attempt = if reply == TaskReply::Completed { 1 } else { 2 };
            assert_eq!(next.token.attempt, attempt, "{case}");
            for late in repeats {
                let case = format!("{case}, then {late:?} during the next task");
                assert_workflow_task_gone(late.send(owner, &task).await, &case);
            }
            TaskReply::Completed.send(owner, &next).await.unwrap();
        }
    }
}

pub(super) fn execution(task: &StartedWorkflowTask) -> ExecutionRef {
    ExecutionRef {
        namespace_id: task.origin.namespace_id,
        workflow_id: task.workflow_id.clone(),
        run_id: Some(task.run_id),
    }
}

fn update() -> AdmittedUpdateRequest {
    AdmittedUpdateRequest::new(
        "update".to_string(),
        "handler".to_string(),
        Payloads::default(),
    )
}

/// Send the update that [`admit`] sends, and wait until it has completed.
async fn send_update<R: RunRepository + 'static>(
    node: &TokeiraRuntime<R>,
    task: &StartedWorkflowTask,
) -> Result<UpdateLifecycleSnapshot> {
    update_until(node, task, UpdateWaitPolicy::Completed).await
}

async fn update_until<R: RunRepository + 'static>(
    node: &TokeiraRuntime<R>,
    task: &StartedWorkflowTask,
    stage: UpdateWaitPolicy,
) -> Result<UpdateLifecycleSnapshot> {
    node.update_workflow(
        execution(task),
        update(),
        RequestContext {
            request_id: RequestId(uuid::Uuid::new_v4().to_string()),
            ..request()
        },
        Duration::seconds(30),
        stage,
        0,
        false,
    )
    .await
}

/// Send the update again, as its caller does, and return its outcome.
async fn ask_again(node: &Node, task: &StartedWorkflowTask) -> crate::UpdateOutcome {
    let answer = send_update(node, task).await.unwrap();
    answer.outcome.expect("the update's outcome")
}

fn update_accepted() -> WorkflowCommand {
    WorkflowCommand::ProtocolMessage {
        message_id: "accept".into(),
        body: UpdateProtocolBody::Accepted {
            update_id: "update".into(),
            accepted_request: Some(update()),
            sequencing_event_id: 1,
        },
    }
}

fn update_completed() -> WorkflowCommand {
    WorkflowCommand::ProtocolMessage {
        message_id: "complete".into(),
        body: UpdateProtocolBody::Completed {
            update_id: "update".into(),
            result: payloads("result"),
            failure: None,
            identity: String::new(),
            meta_update_id: Some("update".into()),
        },
    }
}

fn update_rejected() -> WorkflowCommand {
    WorkflowCommand::ProtocolMessage {
        message_id: "reject".into(),
        body: UpdateProtocolBody::Rejected {
            update_id: "update".into(),
            failure: Payload::new(b"no".to_vec()),
            has_request: true,
        },
    }
}

fn assert_update_completed(outcome: &crate::UpdateOutcome, case: &str) {
    assert!(
        matches!(outcome, crate::UpdateOutcome::Completed { result, .. }
            if *result == payloads("result")),
        "{case}: {outcome:?}"
    );
}

/// A speculative task is stored with its run, so its reply is accepted after a
/// move as well, and the finished update isn't lost. The update's request went
/// with the former owner's memory, and the acceptance brings it back. Its
/// caller gets the one outcome, whether it asks the new owner before the reply
/// or after it, and history records the update once.
#[tokio::test]
async fn a_speculative_task_from_before_a_move_completes_its_update() {
    for (back, waiting) in [(false, false), (false, true), (true, false), (true, true)] {
        let case = format!("back {back}, caller waiting {waiting}");
        let nodes = Nodes::new(false).await;
        let queue = start(&nodes.a).await;
        let first = workflow_task(&nodes.a, &queue).await;
        admit(&nodes.a, &first, "update").await;
        let task = nodes
            .a
            .complete_workflow_task_with_result(completion(&first, true))
            .await
            .unwrap()
            .workflow_task
            .expect("a task for the update");
        assert_eq!(
            nodes
                .state(task.run_key)
                .await
                .pending_workflow_task
                .unwrap()
                .task_type,
            WorkflowTaskType::Speculative
        );
        let (owner, _) = nodes.moved(back).await;
        let mut reply = completion(&task, false);
        reply.commands = vec![update_accepted(), update_completed()];
        let before = nodes.state(task.run_key).await.transition_seq;
        let caller = async {
            if waiting {
                assert_update_completed(&ask_again(owner, &task).await, &case);
            }
        };
        let worker = async {
            // The caller waits before the reply arrives. The owner admits the
            // update again first, also where it was admitted before: a node
            // forgets its updates with its home.
            while waiting
                && (owner
                    .update_registry
                    .waiting_callers(task.run_key, "update")
                    == 0
                    || nodes.state(task.run_key).await.transition_seq == before)
            {
                tokio::task::yield_now().await;
            }
            owner.complete_workflow_task(reply.clone()).await.unwrap()
        };
        let ((), accepted) = in_time(&case, async { tokio::join!(caller, worker) }).await;
        assert!(
            matches!(accepted, CommitResult::Applied { .. }),
            "{case}: {accepted:?}"
        );

        let state = nodes.state(task.run_key).await;
        assert!(state.pending_workflow_task.is_none(), "{case}");
        assert!(state.admitted_updates.is_empty(), "{case}");
        let history = nodes.history(task.run_key).await;
        let accepted = count(&history, |kind| {
            matches!(
                kind,
                HistoryEventKind::WorkflowExecutionUpdateAccepted { .. }
                    | HistoryEventKind::WorkflowExecutionUpdateAcceptedV2 { .. }
            )
        });
        let completed = count(&history, |kind| {
            matches!(
                kind,
                HistoryEventKind::WorkflowExecutionUpdateCompleted { .. }
                    | HistoryEventKind::WorkflowExecutionUpdateCompletedV2 { .. }
                    | HistoryEventKind::WorkflowExecutionUpdateCompletedV3 { .. }
            )
        });
        assert_eq!((accepted, completed), (1, 1), "{case}");
        let repeated = owner.complete_workflow_task(reply).await.map(|_| ());
        assert_workflow_task_gone(repeated, &case);
        assert_update_completed(&ask_again(owner, &task).await, &case);
        assert_eq!(nodes.history(task.run_key).await, history, "{case}");
        assert_eq!(nodes.state(task.run_key).await, state, "{case}");
    }
}

/// A reply that the run refuses records nothing for a speculative task from
/// before a move, whose owner has sent the run no update. v1.32.0's next owner
/// doesn't know such a task
/// (service/history/api/respondworkflowtaskcompleted/api.go:201-212 @ v1.32.0).
/// A query that waited behind it goes to a worker at once, or with the task that
/// follows if the owner has admitted the update again by then. A node that has
/// its home back counts as a new owner: it forgot what it sent with its home.
#[tokio::test]
async fn a_refused_reply_from_before_a_move_frees_the_query_behind_its_task() {
    let answered = QueryResult::Completed {
        result: payloads("state"),
    };
    for (back, admitted_again) in [(false, false), (false, true), (true, false), (true, true)] {
        let case = format!("back {back}, admitted again {admitted_again}");
        let nodes = Nodes::new(false).await;
        let (queue, run) = idle_run(&nodes).await;
        let admitted = UpdateWaitPolicy::Admitted;
        update_until(&nodes.a, &run, admitted.clone())
            .await
            .unwrap();
        let task = workflow_task(&nodes.a, &queue).await;
        let (owner, former) = nodes.moved(back).await;
        if admitted_again {
            update_until(owner, &run, admitted).await.unwrap();
        }
        let started = nodes.state(run.run_key).await.pending_workflow_task;
        let started = started.expect(&case);
        assert_eq!(started.task_type, WorkflowTaskType::Speculative, "{case}");
        assert_eq!(started.logical_seq, task.token.logical_seq, "{case}");
        let history = nodes.history(run.run_key).await;

        let queries = owner.buffered_queries();
        let steps = async {
            while !queries.has_buffered(run.run_key) {
                tokio::task::yield_now().await;
            }
            assert_not_owner(TaskReply::BadCommand.send(former, &task).await, &case);
            assert!(queries.has_buffered(run.run_key), "{case}");
            assert_workflow_task_gone(TaskReply::BadCommand.send(owner, &task).await, &case);
            if admitted_again {
                let next = workflow_task(owner, &queue).await;
                assert_ne!(next.token.logical_seq, task.token.logical_seq, "{case}");
                // The task's transport takes the query out of the buffer.
                let [query] = queries
                    .drain_all(run.run_key)
                    .try_into()
                    .unwrap_or_else(|queries: Vec<_>| panic!("{case}: {} queries", queries.len()));
                query.response_tx.send(Ok(answered.clone())).unwrap();
            } else {
                let pending = nodes.state(run.run_key).await.pending_workflow_task;
                assert!(pending.is_none(), "{case}: {pending:?}");
                let query = owner
                    .broker()
                    .poll_query_task(&queue, &worker(), WAIT)
                    .await;
                query
                    .expect(&case)
                    .response_tx
                    .send(answered.clone())
                    .unwrap();
            }
            assert_eq!(nodes.history(run.run_key).await, history, "{case}");
        };
        let (name, arguments) = ("query".to_string(), Payloads::default());
        let query = owner.query_workflow(execution(&run), name, arguments, Duration::seconds(30));
        let asked = async { tokio::join!(query, steps) };
        let (answer, ()) = in_time(&case, asked).await;
        assert_eq!(answer.unwrap(), answered, "{case}");
    }
}

/// Bring a run on `a` past its first workflow task, so that its next one is
/// whatever a caller asks for. Returns the task that is done.
async fn idle_run(nodes: &Nodes) -> (QueueKey, StartedWorkflowTask) {
    let queue = start(&nodes.a).await;
    let first = workflow_task(&nodes.a, &queue).await;
    TaskReply::Completed.send(&nodes.a, &first).await.unwrap();
    (queue, first)
}

/// An update that another node decided is never refused by the node that admitted
/// it. Its first caller, who still waits there when the home leaves, is told to
/// ask again, and gets the stored outcome even from that node when the home is
/// back.
#[tokio::test]
async fn a_caller_from_before_a_move_learns_the_outcome_stored_elsewhere() {
    let nodes = Nodes::new(false).await;
    let (queue, run) = idle_run(&nodes).await;
    let caller = send_update(&nodes.a, &run);
    let steps = async {
        let task = workflow_task(&nodes.a, &queue).await;
        hand_over(&nodes.a, &nodes.b).await;
        let mut reply = completion(&task, false);
        reply.commands = vec![update_accepted(), update_completed()];
        nodes.b.complete_workflow_task(reply).await.unwrap();
        hand_over(&nodes.b, &nodes.a).await;
        nodes.a.submit(run.run_key, signal()).await.unwrap();
        let next = workflow_task(&nodes.a, &queue).await;
        TaskReply::Completed.send(&nodes.a, &next).await.unwrap();
    };
    let asked = async { tokio::join!(caller, steps) };
    let (answer, ()) = in_time("the first caller", asked).await;
    let error = answer.expect_err("the first caller");
    assert!(error.is::<crate::UpdateAbortedByServer>(), "{error:?}");
    assert_update_completed(&ask_again(&nodes.a, &run).await, "asked again");
}

/// How a home leaves the node that callers wait at.
#[derive(Clone, Copy, Debug)]
enum Departure {
    /// The node gives it up.
    GivenUp,
    /// The node gives up all that it holds, as a process on its own does at its
    /// end.
    AllGivenUp,
    /// The lease runs out by the node's clock.
    Lapsed,
    /// The node learns that it lost the lease.
    LeaseLost,
    /// The node lost the lease and takes a new one before it noticed.
    TakenAnew,
    /// The node's background work ends, which holds its homes.
    WorkEnded,
}

impl Departure {
    /// Those after which the node can hold the home again.
    const ALL: [Self; 5] = [
        Self::GivenUp,
        Self::AllGivenUp,
        Self::Lapsed,
        Self::LeaseLost,
        Self::TakenAnew,
    ];

    async fn leave_a(self, nodes: &Nodes) {
        match self {
            Self::GivenUp => MembershipShardLifecycle::relinquish_shard(&nodes.a, HOME)
                .await
                .unwrap(),
            Self::AllGivenUp => nodes.a.release_self_assigned_shards().await.unwrap(),
            Self::Lapsed => {
                let acquisition = nodes.a.shard_owner.read().unwrap().acquisition(HOME);
                *acquisition.unwrap().deadline.lock().unwrap() = Some(tokio::time::Instant::now());
            }
            Self::WorkEnded => nodes.a.runtime_shutdown.begin_shutdown(),
            Self::LeaseLost => {
                let held = epoch(&nodes.a).unwrap();
                nodes.taken_over().await;
                let owner = nodes.a.shard_owner.read().unwrap();
                owner.cancel_lost_acquisition(HOME, held);
            }
            Self::TakenAnew => {
                nodes.taken_over().await;
                hand_over(&nodes.b, &nodes.a).await;
            }
        }
    }
}

/// A caller who waits for an update when its home leaves is answered at once, not
/// when its time is up. An accepted update is in history, so its caller gets that
/// stage; any other caller is told to ask again.
#[tokio::test]
async fn an_update_caller_is_answered_when_the_home_leaves() {
    for departure in Departure::ALL.into_iter().chain([Departure::WorkEnded]) {
        for accepted in [false, true] {
            let case = format!("{departure:?}, accepted {accepted}");
            let nodes = Nodes::new(false).await;
            let (queue, run) = idle_run(&nodes).await;
            let caller = send_update(&nodes.a, &run);
            let steps = async {
                let task = workflow_task(&nodes.a, &queue).await;
                if accepted {
                    let mut reply = completion(&task, false);
                    reply.commands = vec![update_accepted()];
                    nodes.a.complete_workflow_task(reply).await.unwrap();
                }
                departure.leave_a(&nodes).await;
            };
            let (answer, ()) = in_time(&case, async { tokio::join!(caller, steps) }).await;
            if accepted {
                let answer = answer.unwrap_or_else(|error| panic!("{case}: {error:?}"));
                assert_eq!(answer.stage, UpdateLifecycleStage::Accepted, "{case}");
                assert_eq!(answer.outcome, None, "{case}");
            } else {
                let error = answer.expect_err(&case);
                assert!(
                    error.is::<crate::UpdateAbortedByServer>(),
                    "{case}: {error:?}"
                );
            }
            assert!(
                !nodes
                    .a
                    .update_registry
                    .contains_registered_update(run.run_key, "update"),
                "{case}"
            );
        }
    }
}

/// A run whose update was accepted before its home moved to `b`, and back to `a`
/// when `back`. The owner, returned last, knows the update from the run's state
/// alone.
async fn accepted_before_a_move(
    nodes: &Nodes,
    back: bool,
) -> (QueueKey, StartedWorkflowTask, &Node) {
    let (queue, run) = idle_run(nodes).await;
    accept_update(&nodes.a, &queue, &run).await;
    let (owner, _) = nodes.moved(back).await;
    assert!(!owner.update_registry.contains(run.run_key, "update"));
    (queue, run, owner)
}

async fn accept_update<R: RunRepository + 'static>(
    node: &TokeiraRuntime<R>,
    queue: &QueueKey,
    run: &StartedWorkflowTask,
) {
    update_until(node, run, UpdateWaitPolicy::Admitted)
        .await
        .unwrap();
    reply_with(node, queue, update_accepted()).await;
}

/// Take the next workflow task and complete it with `command`.
async fn reply_with<R: RunRepository + 'static>(
    node: &TokeiraRuntime<R>,
    queue: &QueueKey,
    command: WorkflowCommand,
) {
    let task = workflow_task(node, queue).await;
    let mut reply = completion(&task, false);
    reply.commands = vec![command];
    node.complete_workflow_task(reply).await.unwrap();
}

async fn poll_update<R: RunRepository + 'static>(
    node: &TokeiraRuntime<R>,
    run: &StartedWorkflowTask,
    timeout: Duration,
) -> Result<UpdateLifecycleSnapshot> {
    let (id, stage) = ("update".to_string(), UpdateWaitPolicy::Completed);
    node.poll_workflow_update(execution(run), id, stage, timeout)
        .await
}

async fn until_callers_wait<R: RunRepository + 'static>(
    node: &TokeiraRuntime<R>,
    run: &StartedWorkflowTask,
    callers: usize,
) {
    while node.update_registry.waiting_callers(run.run_key, "update") < callers {
        tokio::task::yield_now().await;
    }
}

/// How a caller waits for an update that was accepted already.
#[derive(Clone, Copy, Debug)]
enum Ask {
    Poll,
    SendAgain,
}

impl Ask {
    const ALL: [Self; 2] = [Self::Poll, Self::SendAgain];

    async fn wait(self, node: &Node, run: &StartedWorkflowTask) -> Result<UpdateLifecycleSnapshot> {
        match self {
            Self::Poll => poll_update(node, run, Duration::seconds(30)).await,
            Self::SendAgain => send_update(node, run).await,
        }
    }
}

/// Callers at a later owner wait for an update that was accepted before the move
/// as they would have at the first owner. The commit of its outcome answers them,
/// and their wait leaves nothing behind.
#[tokio::test]
async fn a_later_owner_tells_its_callers_the_outcome() {
    for back in [false, true] {
        let nodes = Nodes::new(false).await;
        let (queue, run, owner) = accepted_before_a_move(&nodes, back).await;
        let steps = async {
            until_callers_wait(owner, &run, 2).await;
            owner.submit(run.run_key, signal()).await.unwrap();
            reply_with(owner, &queue, update_completed()).await;
        };
        let asked = async {
            tokio::join!(
                Ask::Poll.wait(owner, &run),
                Ask::SendAgain.wait(owner, &run),
                steps
            )
        };
        let (polled, sent, ()) = in_time(&format!("back {back}"), asked).await;
        for (ask, answer) in Ask::ALL.into_iter().zip([polled, sent]) {
            let case = format!("{ask:?}, back {back}");
            let answer = answer.unwrap_or_else(|error| panic!("{case}: {error:?}"));
            assert_update_completed(&answer.outcome.expect(&case), &case);
        }
        assert!(!owner.update_registry.contains(run.run_key, "update"));
    }
}

/// Such a wait ends with the node's hold of the home, not when its time is up.
/// The caller gets the stage that history keeps, and the node leaves every later
/// call to the owner.
#[tokio::test]
async fn a_later_owners_callers_are_answered_when_the_home_leaves_again() {
    for departure in Departure::ALL {
        for ask in Ask::ALL {
            let case = format!("{departure:?}, {ask:?}");
            let nodes = Nodes::new(false).await;
            let (_, run, _) = accepted_before_a_move(&nodes, true).await;
            let steps = async {
                until_callers_wait(&nodes.a, &run, 1).await;
                departure.leave_a(&nodes).await;
            };
            let asked = async { tokio::join!(ask.wait(&nodes.a, &run), steps) };
            let (answer, ()) = in_time(&case, asked).await;
            let answer = answer.unwrap_or_else(|error| panic!("{case}: {error:?}"));
            assert_eq!(answer.stage, UpdateLifecycleStage::Accepted, "{case}");
            assert_eq!(answer.outcome, None, "{case}");
            if !matches!(departure, Departure::TakenAnew) {
                let case = format!("{case}, asked again");
                assert_not_owner(ask.wait(&nodes.a, &run).await.map(|_| ()), &case);
            }
            let registry = &nodes.a.update_registry;
            assert!(!registry.contains(run.run_key, "update"), "{case}");
        }
    }
}

/// The run can move on between a caller's look at it and the entry that is made
/// for the caller. The caller looks again, so it neither waits for what has
/// happened already nor loses an acceptance.
#[tokio::test]
async fn a_change_before_the_entry_is_made_reaches_the_caller() {
    let nodes = Nodes::new(false).await;
    let (queue, run, _) = accepted_before_a_move(&nodes, true).await;
    let node = &nodes.a;
    // The caller's second half, after a look that found `accepted`.
    let wait_from = async |id: &str, accepted: bool| {
        let (tx, wait) = node.update_registry.open_wait(run.run_key, id);
        let stage = UpdateWaitPolicy::Completed;
        node.join_update(
            run.run_key,
            &execution(&run),
            id,
            accepted,
            stage.clone(),
            tx,
        )?;
        let (id, timeout) = (id.to_string(), Duration::seconds(30));
        node.wait_for_update_stage_with_receiver(
            run.run_key,
            execution(&run),
            id,
            stage,
            timeout,
            wait,
        )
        .await
    };

    // Accepted since: the caller gets that stage when the home leaves.
    let steps = async {
        while !node.update_registry.is_accepted(run.run_key, "update") {
            tokio::task::yield_now().await;
        }
        hand_over(&nodes.a, &nodes.b).await;
    };
    let asked = async { tokio::join!(wait_from("update", false), steps) };
    let (answer, ()) = in_time("accepted since", asked).await;
    assert_eq!(answer.unwrap().stage, UpdateLifecycleStage::Accepted);

    // Gone since, as an admitted update is that its worker rejects.
    hand_over(&nodes.b, &nodes.a).await;
    let answer = in_time("gone since", wait_from("gone", false)).await;
    let error = answer.unwrap_err();
    assert!(
        matches!(
            error.downcast_ref::<crate::errors::UpdateLifecycleError>(),
            Some(crate::errors::UpdateLifecycleError::UpdateNotFound { .. })
        ),
        "{error:?}"
    );
    assert!(!node.update_registry.contains(run.run_key, "gone"));

    // Completed since.
    node.submit(run.run_key, signal()).await.unwrap();
    reply_with(node, &queue, update_completed()).await;
    let answer = in_time("completed since", wait_from("update", true)).await;
    assert_update_completed(&answer.unwrap().outcome.unwrap(), "completed since");
    assert!(!node.update_registry.contains(run.run_key, "update"));
}

/// One node over a store that counts its calls and can fail them.
pub(super) async fn node_on_repo(repo: &Arc<Repo>) -> TokeiraRuntime<Repo> {
    fixture_on(repo.clone(), tokeira_clock::system_clock()).await
}

/// A caller who waits for an accepted update at a node that didn't take it reads
/// nothing from the store while nothing happens, however long that is.
#[tokio::test(start_paused = true)]
async fn waiting_for_an_update_accepted_earlier_reads_nothing() {
    let repo = Arc::new(Repo::with_inner(InMemoryStore::default()));
    let earlier = node_on_repo(&repo).await;
    let queue = start(&earlier).await;
    let run = workflow_task(&earlier, &queue).await;
    earlier
        .complete_workflow_task(completion(&run, false))
        .await
        .unwrap();
    accept_update(&earlier, &queue, &run).await;

    let node = node_on_repo(&repo).await;
    let mut reads = Vec::new();
    for time in [Duration::milliseconds(10), Duration::hours(1)] {
        let count = || {
            let counters = [&repo.loads, &repo.history_reads];
            counters.map(|counter| counter.load(std::sync::atomic::Ordering::SeqCst))
        };
        let (before, asked) = (count(), tokio::time::Instant::now());
        let answer = poll_update(&node, &run, time).await.unwrap();
        assert_eq!(answer.stage, UpdateLifecycleStage::Accepted);
        assert!(asked.elapsed() >= time.unsigned_abs());
        let after = count();
        reads.push([after[0] - before[0], after[1] - before[1]]);
    }
    assert_eq!(reads[0], reads[1]);
}

/// A stopping node ends its waits while it gives up its shards. A caller whose
/// shard leaves while the node looks up what to tell it still hears of its update,
/// and never that there is none.
#[tokio::test(start_paused = true)]
async fn a_stop_never_denies_an_update_that_leaves_with_its_shard() {
    for accepted in [false, true] {
        let repo = Arc::new(Repo::with_inner(InMemoryStore::default()));
        let (node, queue, run) = idle_run_on(&repo).await;
        let home = node.home_for_identity(run.origin.namespace_id, &run.workflow_id);
        if accepted {
            accept_update(&node, &queue, &run).await;
        }
        let steps = async {
            until_callers_wait(&node, &run, 1).await;
            // The paused clock moves on only once the caller has nothing left to
            // do but wait, so its next read is the one after the stop.
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            let (looks, go_on) = repo.pause(Point::Loaded);
            node.stop_polls().await;
            looks.await.unwrap();
            node.relinquish_shard(home).await;
            go_on.send(()).unwrap();
        };
        let asked = async { tokio::join!(send_update(&node, &run), steps) };
        let (answer, ()) = in_time(&format!("accepted {accepted}"), asked).await;
        if accepted {
            assert_eq!(answer.unwrap().stage, UpdateLifecycleStage::Accepted);
        } else {
            let error = answer.expect_err("the update isn't accepted");
            assert!(error.is::<crate::UpdateAbortedByServer>(), "{error:?}");
        }
    }
}

/// A stopping node still takes the replies of workers. The caller of an update that one
/// rejects meanwhile hears of it, since no other node could tell.
#[tokio::test(start_paused = true)]
async fn a_rejection_during_a_stop_reaches_its_caller() {
    let repo = Arc::new(Repo::with_inner(InMemoryStore::default()));
    let (node, queue, run) = idle_run_on(&repo).await;
    let steps = async {
        until_callers_wait(&node, &run, 1).await;
        let mut reply = completion(&workflow_task(&node, &queue).await, false);
        reply.commands = vec![update_rejected()];
        // As above, the caller's next read is the one after the stop.
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        let (looks, go_on) = repo.pause(Point::Loaded);
        node.stop_polls().await;
        looks.await.unwrap();
        node.complete_workflow_task(reply).await.unwrap();
        go_on.send(()).unwrap();
    };
    let asked = async { tokio::join!(send_update(&node, &run), steps) };
    let (answer, ()) = in_time("a rejection", asked).await;
    let outcome = answer.unwrap().outcome;
    assert!(
        matches!(outcome, Some(crate::UpdateOutcome::Rejected { .. })),
        "{outcome:?}"
    );
}

/// A home can leave while the store's word that an update has completed is still
/// on its way. The node doesn't know the outcome then, so it tells the caller to
/// ask again, who finds it at the next owner. Once the node has heard, its callers
/// have the outcome, whatever becomes of the home.
#[tokio::test]
async fn a_caller_gets_the_outcome_that_is_known_when_the_home_leaves() {
    for known in [false, true] {
        let case = format!("known {known}");
        let repo = Arc::new(Repo::with_inner(InMemoryStore::default()));
        let (node, queue, run) = idle_run_on(&repo).await;
        let home = node.home_for_identity(run.origin.namespace_id, &run.workflow_id);
        let steps = async {
            let task = workflow_task(&node, &queue).await;
            let mut reply = completion(&task, false);
            reply.commands = vec![update_accepted(), update_completed()];
            let (stored, go_on) = repo.pause(Point::Committed);
            let leaves = async {
                stored.await.unwrap();
                if !known {
                    node.relinquish_shard(home).await;
                }
                go_on.send(()).unwrap();
            };
            let (replied, ()) = tokio::join!(node.complete_workflow_task(reply), leaves);
            replied.unwrap();
            node.relinquish_shard(home).await;
        };
        let asked = async { tokio::join!(send_update(&node, &run), steps) };
        let (answer, ()) = in_time(&case, asked).await;
        if known {
            assert_update_completed(&answer.unwrap().outcome.unwrap(), &case);
        } else {
            let error = answer.expect_err(&case);
            assert!(error.is::<crate::UpdateAbortedByServer>(), "{error:?}");
        }
        let next = node_on_repo(&repo).await;
        let again = in_time(&case, send_update(&next, &run)).await;
        assert_update_completed(&again.unwrap().outcome.unwrap(), &case);
    }
}

/// A caller can attach to an update that another caller is still admitting. When
/// that fails there is no update to wait for, and the caller is told to ask
/// again. v1.32.0 lets no one attach before the update is admitted
/// (service/history/api/updateworkflow/api.go:161-166 @ v1.32.0).
#[tokio::test]
async fn a_caller_of_a_failed_admission_is_told_to_ask_again() {
    let repo = Arc::new(Repo::with_inner(InMemoryStore::default()));
    let node = node_on_repo(&repo).await;
    let queue = start(&node).await;
    let run = workflow_task(&node, &queue).await;
    node.complete_workflow_task(completion(&run, false))
        .await
        .unwrap();

    let (storing, stored) = repo.pause(Point::Commit);
    let steps = async {
        storing.await.unwrap();
        let fail = async {
            until_callers_wait(&node, &run, 2).await;
            drop(stored);
        };
        tokio::join!(send_update(&node, &run), fail).0
    };
    let asked = async { tokio::join!(send_update(&node, &run), steps) };
    let (first, second) = in_time("both callers", asked).await;
    let error = first.expect_err("the admitting caller");
    assert!(error.to_string().contains("injected"), "{error:?}");
    let error = second.expect_err("the attached caller");
    assert!(error.is::<crate::UpdateAbortedByServer>(), "{error:?}");
    assert!(!node.update_registry.contains(run.run_key, "update"));

    let again = update_until(&node, &run, UpdateWaitPolicy::Admitted).await;
    assert_eq!(again.unwrap().stage, UpdateLifecycleStage::Admitted);
}

/// A run past its first workflow task on a node over `repo`.
pub(super) async fn idle_run_on(
    repo: &Arc<Repo>,
) -> (TokeiraRuntime<Repo>, QueueKey, StartedWorkflowTask) {
    let node = node_on_repo(repo).await;
    let queue = start(&node).await;
    let run = workflow_task(&node, &queue).await;
    node.complete_workflow_task(completion(&run, false))
        .await
        .unwrap();
    (node, queue, run)
}

/// Let `calls` run until `steps` are done. None of them may end before.
async fn meanwhile<T: std::fmt::Debug>(
    calls: &mut [std::pin::Pin<Box<dyn Future<Output = T> + '_>>],
    steps: impl Future<Output = ()>,
) {
    let mut steps = std::pin::pin!(steps);
    let work = std::future::poll_fn(|context| {
        for call in calls.iter_mut() {
            if let std::task::Poll::Ready(answer) = call.as_mut().poll(context) {
                panic!("a call has ended: {answer:?}");
            }
        }
        steps.as_mut().poll(context)
    });
    in_time("the steps", work).await;
}

/// The worker's next task carries the update's request.
async fn assert_worker_gets_the_update(
    node: &TokeiraRuntime<Repo>,
    queue: &QueueKey,
    case: &str,
) -> StartedWorkflowTask {
    let task = workflow_task(node, queue).await;
    let requests = node.pending_update_transports(task.run_key, false);
    assert_eq!(requests, [update()], "{case}");
    task
}

/// How an update isn't admitted.
#[derive(Clone, Copy, Debug)]
enum NotAdmitted {
    /// The call ends before its command is in the lane.
    LeftEarly,
    /// The lane refuses the command.
    Refused,
    /// The store fails the commit.
    CommitFailed,
}

/// The call that is to admit an update can end at any time, while others already
/// wait for the update. If no one admits it, they are told to ask again, and the
/// first who does so gets it admitted and delivered.
#[tokio::test]
async fn callers_learn_of_a_failed_admission_whose_caller_has_gone() {
    for how in [
        NotAdmitted::LeftEarly,
        NotAdmitted::Refused,
        NotAdmitted::CommitFailed,
    ] {
        let case = format!("{how:?}");
        let repo = Arc::new(Repo::with_inner(InMemoryStore::default()));
        let (earlier, queue, run) = idle_run_on(&repo).await;
        // A lane that hasn't seen the run reads it before it takes the command.
        let node = match how {
            NotAdmitted::LeftEarly => node_on_repo(&repo).await,
            NotAdmitted::Refused | NotAdmitted::CommitFailed => earlier,
        };
        let lane = node.pick_lane(run.run_key);
        // The kernel refuses callbacks without a request ID last of all.
        let refused = matches!(how, NotAdmitted::Refused);
        let first = node.update_workflow(
            execution(&run),
            update(),
            request(),
            Duration::seconds(30),
            UpdateWaitPolicy::Completed,
            0,
            refused,
        );
        let mut calls: Vec<std::pin::Pin<Box<dyn Future<Output = _> + '_>>> = Vec::new();
        let go_on = match how {
            NotAdmitted::LeftEarly => {
                let (looking, look) = repo.pause(Point::Load);
                calls.push(Box::pin(first));
                meanwhile(&mut calls, async { looking.await.unwrap() }).await;
                let (submitting, submit) = repo.pause(Point::Load);
                look.send(()).unwrap();
                meanwhile(&mut calls, async { submitting.await.unwrap() }).await;
                assert_eq!(lane.queued_depth() + lane.active_activations(), 0);
                submit
            }
            NotAdmitted::Refused => {
                let (storing, store) = repo.pause(Point::Commit);
                let earlier = node.submit(run.run_key, signal());
                tokio::select! {
                    answer = earlier => panic!("{case}: {answer:?}"),
                    paused = storing => paused.unwrap(),
                }
                calls.push(Box::pin(first));
                let queued = async {
                    while lane.queued_depth() == 0 {
                        tokio::task::yield_now().await;
                    }
                };
                meanwhile(&mut calls, queued).await;
                store
            }
            NotAdmitted::CommitFailed => {
                let (storing, store) = repo.pause(Point::Commit);
                calls.push(Box::pin(first));
                meanwhile(&mut calls, async { storing.await.unwrap() }).await;
                store
            }
        };
        calls.push(Box::pin(send_update(&node, &run)));
        meanwhile(&mut calls, until_callers_wait(&node, &run, 2)).await;

        let second = calls.pop().unwrap();
        drop(calls);
        match how {
            NotAdmitted::LeftEarly | NotAdmitted::CommitFailed => drop(go_on),
            NotAdmitted::Refused => go_on.send(()).unwrap(),
        }
        let error = in_time(&case, second).await.expect_err(&case);
        assert!(
            error.is::<crate::UpdateAbortedByServer>(),
            "{case}: {error:?}"
        );
        assert!(
            !node.update_registry.contains(run.run_key, "update"),
            "{case}"
        );

        let again = update_until(&node, &run, UpdateWaitPolicy::Admitted).await;
        assert_eq!(again.unwrap().stage, UpdateLifecycleStage::Admitted);
        assert_worker_gets_the_update(&node, &queue, &case).await;
    }
}

/// An update that is admitted after its caller has gone reaches the worker all
/// the same, and whoever else waits for it gets the outcome.
#[tokio::test]
async fn an_admitted_update_outlives_its_caller() {
    for attached in [false, true] {
        let case = format!("attached {attached}");
        let repo = Arc::new(Repo::with_inner(InMemoryStore::default()));
        let (node, queue, run) = idle_run_on(&repo).await;
        let (storing, store) = repo.pause(Point::Commit);
        let mut calls: Vec<std::pin::Pin<Box<dyn Future<Output = _> + '_>>> =
            vec![Box::pin(send_update(&node, &run))];
        meanwhile(&mut calls, async { storing.await.unwrap() }).await;
        if attached {
            calls.push(Box::pin(send_update(&node, &run)));
            meanwhile(&mut calls, until_callers_wait(&node, &run, 2)).await;
        }
        drop(calls.remove(0));
        store.send(()).unwrap();

        let steps = async {
            let task = assert_worker_gets_the_update(&node, &queue, &case).await;
            let mut reply = completion(&task, false);
            reply.commands = vec![update_accepted(), update_completed()];
            node.complete_workflow_task(reply).await.unwrap();
        };
        let answer = match calls.pop() {
            Some(second) => {
                let both = async { tokio::join!(second, steps) };
                in_time(&case, both).await.0
            }
            None => {
                steps.await;
                in_time(&case, send_update(&node, &run)).await
            }
        };
        assert_update_completed(&answer.unwrap().outcome.expect(&case), &case);
        assert!(
            !node.update_registry.contains(run.run_key, "update"),
            "{case}"
        );
    }
}

/// A commit can be applied and still answer with an error. Then nobody tells the callers
/// what it did with their update, until the next command reads the run again. A task
/// after that which doesn't mention the update must not end it as one that the worker
/// ignored.
#[tokio::test]
async fn callers_learn_what_a_commit_did_although_its_answer_was_lost() {
    for completed in [true, false] {
        let case = format!("completed {completed}");
        let repo = Arc::new(Repo::with_inner(InMemoryStore::default()));
        let (node, queue, run) = idle_run_on(&repo).await;
        let lost_and_ignored = Box::pin(async {
            until_callers_wait(&node, &run, 2).await;
            let task = workflow_task(&node, &queue).await;
            let mut reply = completion(&task, false);
            reply.commands = vec![update_accepted()];
            if completed {
                reply.commands.push(update_completed());
            }
            *repo.fail.lock().unwrap() = Some(Point::Committed);
            node.complete_workflow_task(reply).await.unwrap_err();

            node.submit(run.run_key, signal()).await.unwrap();
            let task = workflow_task(&node, &queue).await;
            node.complete_workflow_task(completion(&task, false))
                .await
                .unwrap();
        });
        let until_accepted = Box::pin(async {
            let first = Box::pin(update_until(&node, &run, UpdateWaitPolicy::Accepted));
            let (first, ()) = tokio::join!(first, lost_and_ignored);
            if !completed {
                let mut again = signal_request();
                again.request.request_id = RequestId("again".into());
                let again = Command::Signal(again);
                node.submit(run.run_key, again).await.unwrap();
                reply_with(&node, &queue, update_completed()).await;
            }
            first.unwrap()
        });
        let last = Box::pin(send_update(&node, &run));
        let both = async { tokio::join!(last, until_accepted) };
        let (last, first) = in_time(&case, both).await;
        if completed {
            assert_update_completed(&first.outcome.expect(&case), &case);
        } else {
            assert_eq!(first.stage, UpdateLifecycleStage::Accepted);
        }
        assert_update_completed(&last.unwrap().outcome.expect(&case), &case);
        assert!(
            !node.update_registry.contains(run.run_key, "update"),
            "{case}"
        );
    }
}

/// A reset ends its base run without a lane, right after a commit whose answer was lost.
/// The commit completed an update, so its caller gets the result and not the message that
/// the workflow closed.
#[tokio::test]
async fn a_reset_answers_the_caller_of_an_update_that_the_run_had_completed() {
    let repo = Arc::new(Repo::with_inner(InMemoryStore::default()));
    let (node, queue, run) = idle_run_on(&repo).await;
    let steps = Box::pin(async {
        until_callers_wait(&node, &run, 1).await;
        let task = workflow_task(&node, &queue).await;
        let mut reply = completion(&task, false);
        reply.commands = vec![update_accepted(), update_completed()];
        *repo.fail.lock().unwrap() = Some(Point::Committed);
        node.complete_workflow_task(reply).await.unwrap_err();
        reset_past_the_first_task(&node, &run).await
    });
    let call = Box::pin(send_update(&node, &run));
    let both = async { tokio::join!(call, steps) };
    let (answer, _) = in_time("the reset", both).await;
    assert_update_completed(&answer.unwrap().outcome.expect("an outcome"), "the reset");
    assert!(!node.update_registry.contains(run.run_key, "update"));
}

/// The run can get an update between a caller's look at it and the caller's own
/// command, which the lane then refuses as a duplicate. The entry stays: when
/// the home has left and come back since, the request in it is the only one.
#[tokio::test]
async fn a_duplicate_admission_leaves_the_callers_entry() {
    let repo = Arc::new(Repo::with_inner(InMemoryStore::default()));
    let (node, queue, run) = idle_run_on(&repo).await;
    let home = node.home_for_identity(run.origin.namespace_id, &run.workflow_id);
    let (looked, go_on) = repo.pause(Point::Loaded);
    let steps = async {
        looked.await.unwrap();
        update_until(&node, &run, UpdateWaitPolicy::Admitted)
            .await
            .unwrap();
        node.update_registry.clear_shard(home);
        go_on.send(()).unwrap();
        until_callers_wait(&node, &run, 1).await;
        let task = assert_worker_gets_the_update(&node, &queue, "a duplicate").await;
        let mut reply = completion(&task, false);
        reply.commands = vec![update_accepted(), update_completed()];
        node.complete_workflow_task(reply).await.unwrap();
    };
    let asked = async { tokio::join!(send_update(&node, &run), steps) };
    let (answer, ()) = in_time("a duplicate", asked).await;
    assert_update_completed(&answer.unwrap().outcome.unwrap(), "a duplicate");
}

/// Send the run's update again, alone or with a start. Its caller waits 30 seconds.
async fn repeat_update(
    node: &TokeiraRuntime<Repo>,
    queue: &QueueKey,
    run: &StartedWorkflowTask,
    with_start: bool,
) -> Result<UpdateLifecycleSnapshot> {
    if !with_start {
        return send_update(node, run).await;
    }
    let start = StartRequest {
        namespace_id: run.origin.namespace_id,
        workflow_id: run.workflow_id.clone(),
        task_queue: queue.task_queue.clone(),
        conflict_policy: WorkflowIdConflictPolicy::UseExisting,
        ..start_request()
    };
    let (timeout, stage) = (Duration::seconds(30), UpdateWaitPolicy::Completed);
    Box::pin(node.execute_multi_operation(start, update(), request(), timeout, stage, 0, false))
        .await
        .map(|both| both.update)
}

/// Reject the run's update after its repeat has looked it up. The read of the run that
/// begins the repeat's wait takes `read` and finds the update gone. Call this before
/// the repeat.
fn reject_meanwhile<'a>(
    node: &'a TokeiraRuntime<Repo>,
    repo: &'a Repo,
    queue: &'a QueueKey,
    with_start: bool,
    read: std::time::Duration,
) -> impl Future<Output = ()> + 'a {
    // With a start, the lookup reads the run twice.
    let held = hold_read_after(repo, 1 + usize::from(with_start));
    async move {
        let look = held.await;
        reply_with(node, queue, update_rejected()).await;
        tokio::time::advance(read).await;
        look.send(()).unwrap();
    }
}

/// Let `reads` reads of the run pass and hold the next one before it begins. Returns
/// what lets that one go on. Call this before the first read.
fn hold_read_after(repo: &Repo, reads: usize) -> impl Future<Output = oneshot::Sender<()>> + '_ {
    let mut passing = repo.pause(Point::Loaded);
    async move {
        for _ in 1..reads {
            let (read, go_on) = passing;
            read.await.unwrap();
            passing = repo.pause(Point::Loaded);
            go_on.send(()).unwrap();
        }
        let (read, go_on) = passing;
        read.await.unwrap();
        let (held, release) = repo.pause(Point::Load);
        go_on.send(()).unwrap();
        held.await.unwrap();
        release
    }
}

/// A repeat can find an update that the worker rejects before the repeat is at its
/// entry. A rejection leaves nothing in the run, so the repeat is admitted as an
/// update that the run never had. v1.32.0 looks an update up and joins or creates it
/// under one lock (`FindOrCreate`,
/// service/history/workflow/update/registry.go:226-237 @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn a_repeat_of_an_update_rejected_meanwhile_is_admitted_anew() {
    for with_start in [false, true] {
        let case = format!("with start {with_start}");
        let repo = Arc::new(Repo::with_inner(InMemoryStore::default()));
        let (node, queue, run) = idle_run_on(&repo).await;
        update_until(&node, &run, UpdateWaitPolicy::Admitted)
            .await
            .unwrap();
        let at_once = std::time::Duration::ZERO;
        let rejected = reject_meanwhile(&node, &repo, &queue, with_start, at_once);
        let steps = async {
            rejected.await;
            let task = assert_worker_gets_the_update(&node, &queue, &case).await;
            let mut reply = completion(&task, false);
            reply.commands = vec![update_accepted(), update_completed()];
            node.complete_workflow_task(reply).await.unwrap();
        };
        let repeat = repeat_update(&node, &queue, &run, with_start);
        let asked = async { tokio::join!(repeat, steps) };
        let (answer, ()) = in_time(&case, asked).await;
        let answer = answer.unwrap_or_else(|error| panic!("{case}: {error:?}"));
        assert_update_completed(&answer.outcome.expect(&case), &case);
    }
}

/// Such a repeat waits no longer than its caller asked for. Its new admission has the
/// time that is left, not the full time again.
#[tokio::test(start_paused = true)]
async fn a_repeat_admitted_anew_has_the_time_that_is_left() {
    for with_start in [false, true] {
        let case = format!("with start {with_start}");
        let repo = Arc::new(Repo::with_inner(InMemoryStore::default()));
        let (node, queue, run) = idle_run_on(&repo).await;
        update_until(&node, &run, UpdateWaitPolicy::Admitted)
            .await
            .unwrap();
        let slow = std::time::Duration::from_secs(20);
        let rejected = reject_meanwhile(&node, &repo, &queue, with_start, slow);
        let asked = tokio::time::Instant::now();
        let repeat = Box::pin(repeat_update(&node, &queue, &run, with_start));
        let (answer, ()) = tokio::join!(repeat, rejected);
        let answer = answer.unwrap_or_else(|error| panic!("{case}: {error:?}"));
        assert_eq!(answer.stage, UpdateLifecycleStage::Admitted, "{case}");
        assert_eq!(asked.elapsed().as_secs(), 30, "{case}");
    }
}

/// The worker can reject an update just after a caller's time has ended, before the
/// caller's last read of the run, which then doesn't find the update. The caller gets
/// the stage that the update had when the time ended
/// (service/history/workflow/update/update.go:244-248 @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn an_update_rejected_after_its_callers_time_is_answered_as_admitted() {
    let mut answers = Vec::new();
    // How often each call reads the run before its time ends.
    for (call, reads) in [("poll", 2), ("repeat", 3), ("repeat with a start", 4)] {
        let repo = Arc::new(Repo::with_inner(InMemoryStore::default()));
        let (node, queue, run) = idle_run_on(&repo).await;
        update_until(&node, &run, UpdateWaitPolicy::Admitted)
            .await
            .unwrap();
        let last_read = hold_read_after(&repo, reads);
        let asked = tokio::time::Instant::now();
        let steps = async {
            let look = last_read.await;
            assert_eq!(asked.elapsed().as_secs(), 30, "{call}");
            reply_with(&node, &queue, update_rejected()).await;
            look.send(()).unwrap();
        };
        let waits = Box::pin(async {
            match call {
                "poll" => poll_update(&node, &run, Duration::seconds(30)).await,
                _ => repeat_update(&node, &queue, &run, call != "repeat").await,
            }
        });
        let (answer, ()) = tokio::join!(waits, steps);
        let answer = answer.map(|update| (update.stage, update.outcome));
        answers.push((call, answer.map_err(|error| error.to_string())));
    }
    let admitted = Ok((UpdateLifecycleStage::Admitted, None));
    assert!(
        answers.iter().all(|(_, answer)| *answer == admitted),
        "{answers:?}"
    );
}

/// Reset a run to a point before its update. The new run holds the update as
/// admitted, and an event of its history delivers it.
async fn reset_run_with_an_update<R: RunRepository + 'static>(
    node: &TokeiraRuntime<R>,
) -> (QueueKey, StartedWorkflowTask) {
    let queue = start(node).await;
    let mut run = workflow_task(node, &queue).await;
    node.complete_workflow_task(completion(&run, false))
        .await
        .unwrap();
    accept_update(node, &queue, &run).await;
    run.run_id = reset_past_the_first_task(node, &run).await;
    run.run_key = RunKey::derive(run.origin.namespace_id, &run.workflow_id, run.run_id);
    (queue, run)
}

/// Reset the run to the end of its first workflow task. Returns the new run's ID.
pub(super) async fn reset_past_the_first_task<R: RunRepository + 'static>(
    node: &TokeiraRuntime<R>,
    run: &StartedWorkflowTask,
) -> RunId {
    try_reset_past_the_first_task(node, run).await.unwrap()
}

pub(super) async fn try_reset_past_the_first_task<R: RunRepository + 'static>(
    node: &TokeiraRuntime<R>,
    run: &StartedWorkflowTask,
) -> Result<RunId> {
    let reset = tokeira_kernel::ResetRequest {
        fork_event_id: 4,
        new_run_id: RunId::new(),
        reapply_exclude_signal: false,
        reapply_exclude_update: false,
        reapply_exclude_nexus: false,
        reapply_exclude_all: false,
        post_reset_options: Vec::new(),
        expected_current_run_key: None,
        reason: "reset".into(),
        request: RequestContext {
            request_id: RequestId("reset".into()),
            ..request()
        },
        now: OffsetDateTime::now_utc(),
    };
    let answer = Box::pin(node.reset_workflow(execution(run), reset)).await?;
    Ok(answer.successor_run_id)
}

/// A worker that completes a task without a word about an update that the task's
/// history delivered has ignored it. The update is rejected and its callers are
/// told, as for an update that a message carried. A heartbeat rejects nothing
/// (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:222-262,
/// service/history/workflow/update/update.go:563-591 @ v1.32.0).
#[tokio::test]
async fn an_ignored_update_from_the_history_is_rejected() {
    /// When a caller asks for the update.
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Asks {
        BeforeTheTask,
        DuringTheTask,
        /// During the task, and the caller leaves before the task is done.
        AndLeaves,
    }
    for asks in [Asks::BeforeTheTask, Asks::DuringTheTask, Asks::AndLeaves] {
        let case = format!("{asks:?}");
        let repo = Arc::new(Repo::with_inner(InMemoryStore::default()));
        let node = node_on_repo(&repo).await;
        let (queue, run) = reset_run_with_an_update(&node).await;
        let held = async || match repo.load_run(run.run_key).await.unwrap() {
            LoadedRun::Existing(state) => state.admitted_updates.contains("update"),
            other => panic!("the run: {other:?}"),
        };
        let mut calls: Vec<std::pin::Pin<Box<dyn Future<Output = _> + '_>>> =
            vec![Box::pin(send_update(&node, &run))];
        if asks == Asks::BeforeTheTask {
            meanwhile(&mut calls, until_callers_wait(&node, &run, 1)).await;
        }
        let task = workflow_task(&node, &queue).await;
        assert_eq!(task.run_key, run.run_key, "{case}");
        assert!(
            node.pending_update_transports(run.run_key, false)
                .is_empty()
        );
        meanwhile(&mut calls, until_callers_wait(&node, &run, 1)).await;

        let mut heartbeat = completion(&task, false);
        heartbeat.force_new_workflow_task = true;
        node.complete_workflow_task(heartbeat).await.unwrap();
        assert!(held().await, "{case}");
        let task = workflow_task(&node, &queue).await;
        if asks == Asks::AndLeaves {
            calls.clear();
        }
        node.complete_workflow_task(completion(&task, false))
            .await
            .unwrap();
        assert!(!held().await, "{case}");
        assert!(
            !node.update_registry.contains(run.run_key, "update"),
            "{case}"
        );
        if let Some(call) = calls.pop() {
            let answer = in_time(&case, call).await.expect(&case);
            assert_eq!(answer.stage, UpdateLifecycleStage::Completed, "{case}");
            let outcome = answer.outcome.expect(&case);
            assert_eq!(outcome, crate::UpdateOutcome::RejectedUnprocessed, "{case}");
        }

        // The next request is a new update, which a message carries.
        update_until(&node, &run, UpdateWaitPolicy::Admitted)
            .await
            .unwrap();
        assert_worker_gets_the_update(&node, &queue, &case).await;
    }
}

/// An update from the history that the worker does process leaves no entry behind.
#[tokio::test]
async fn a_processed_update_from_the_history_leaves_no_entry() {
    let repo = Arc::new(Repo::with_inner(InMemoryStore::default()));
    let node = node_on_repo(&repo).await;
    let (queue, run) = reset_run_with_an_update(&node).await;
    let steps = async {
        reply_with(&node, &queue, update_accepted()).await;
        assert!(node.update_registry.contains(run.run_key, "update"));
        node.submit(run.run_key, signal()).await.unwrap();
        reply_with(&node, &queue, update_completed()).await;
    };
    let asked = async { tokio::join!(send_update(&node, &run), steps) };
    let (answer, ()) = in_time("the update", asked).await;
    assert_update_completed(&answer.unwrap().outcome.unwrap(), "the update");
    assert!(!node.update_registry.contains(run.run_key, "update"));
}

/// Callbacks that come for an update after a task's history has delivered it wait
/// for its acceptance, as they do when a message has delivered it
/// (`AttachCallbacks`, service/history/workflow/update/update.go:384-433 @ v1.32.0).
#[tokio::test]
async fn callbacks_for_an_update_from_the_history_are_attached_with_its_acceptance() {
    let repo = Arc::new(Repo::with_inner(InMemoryStore::default()));
    let node = node_on_repo(&repo).await;
    let (queue, run) = reset_run_with_an_update(&node).await;
    let task = workflow_task(&node, &queue).await;
    let mut attaching = update();
    attaching.request_id = "attached".into();
    attaching.completion_callbacks = vec![b"callback".to_vec()];
    let again = RequestContext {
        request_id: RequestId("attached".into()),
        ..request()
    };
    let (timeout, stage) = (Duration::seconds(30), UpdateWaitPolicy::Admitted);
    node.update_workflow(execution(&run), attaching, again, timeout, stage, 0, false)
        .await
        .unwrap();
    let attached = async || {
        let history = repo.read_history_to_end(run.run_key, 0).await.unwrap();
        count(&history, |kind| {
            matches!(
                kind,
                HistoryEventKind::WorkflowUpdateCallbacksAttached { .. }
            )
        })
    };
    assert_eq!(attached().await, 0);
    let mut reply = completion(&task, false);
    reply.commands = vec![update_accepted()];
    node.complete_workflow_task(reply).await.unwrap();
    assert_eq!(attached().await, 1);
}

/// A task that starts while the home leaves makes no entry for the updates in its
/// history: the node's entries have been cleared by then, and nothing would clear
/// this one.
#[tokio::test]
async fn a_task_started_while_the_home_leaves_makes_no_entry() {
    for leaves in [false, true] {
        let repo = Arc::new(Repo::with_inner(InMemoryStore::default()));
        let node = node_on_repo(&repo).await;
        let (queue, run) = reset_run_with_an_update(&node).await;
        let home = node.home_for_identity(run.origin.namespace_id, &run.workflow_id);

        let (committed, go_on) = repo.pause(Point::Committed);
        let steps = async {
            committed.await.unwrap();
            if leaves {
                node.shard_owner.write().unwrap().mark_draining(home);
                node.update_registry.clear_shard(home);
            }
            go_on.send(()).unwrap();
        };
        let polled = node.poll_workflow_task(queue.clone(), worker(), WAIT);
        let _ = tokio::join!(polled, steps);
        assert_eq!(
            node.update_registry.contains(run.run_key, "update"),
            !leaves
        );
    }
}

fn close() -> WorkflowCommand {
    WorkflowCommand::CompleteWorkflow {
        result: Payloads::default(),
    }
}

/// A worker's attempt to close a run past a signal keeps new signals and updates
/// out while the next task runs. The run's memory holds that mark in v1.32.0, so
/// it goes with the home (service/history/workflow/mutable_state_impl.go:195 @
/// v1.32.0). A node that gets the home back takes them again.
#[tokio::test]
async fn a_refused_close_is_forgotten_with_the_home() {
    for departure in Departure::ALL {
        let nodes = Nodes::new(false).await;
        let node = &nodes.a;
        let queue = start(node).await;
        let task = workflow_task(node, &queue).await;
        let run_key = task.run_key;
        node.submit(run_key, signal()).await.unwrap();
        let mut reply = completion(&task, false);
        reply.commands = vec![close()];
        node.complete_workflow_task(reply).await.unwrap_err();
        workflow_task(node, &queue).await;

        let ask = async || {
            let mut signal = signal_request();
            signal.request.request_id = RequestId(uuid::Uuid::new_v4().to_string());
            let signal = node.signal_workflow(execution(&task), signal).await;
            let signal = signal.map(|_| ());
            let update = update_until(node, &task, UpdateWaitPolicy::Admitted).await;
            [("signal", signal), ("update", update.map(|_| ()))]
        };
        for (what, answer) in ask().await {
            let error = answer.expect_err(what);
            assert!(error.is::<crate::WorkflowClosing>(), "{what}: {error:?}");
        }

        let marked = || node.close_attempt_tracking.contains(run_key);
        assert!(marked());
        let leaving = async {
            departure.leave_a(&nodes).await;
            while marked() {
                tokio::task::yield_now().await;
            }
        };
        in_time(&format!("{departure:?}, the mark"), leaving).await;
        match departure {
            Departure::GivenUp | Departure::AllGivenUp | Departure::Lapsed => {
                node.acquire_shard(HOME).await.unwrap();
            }
            Departure::LeaseLost => hand_over(&nodes.b, node).await,
            Departure::TakenAnew => {}
            Departure::WorkEnded => unreachable!("this node holds no home again"),
        }
        for (what, answer) in ask().await {
            answer.unwrap_or_else(|error| panic!("{departure:?}, {what}: {error:?}"));
        }
    }
}

/// A close that is refused while the home leaves sets no mark: the node's marks
/// have been cleared by then, and nothing would clear this one.
#[tokio::test]
async fn a_close_refused_while_the_home_leaves_sets_no_mark() {
    for leaves in [false, true] {
        let repo = Arc::new(Repo::with_inner(InMemoryStore::default()));
        let node = node_on_repo(&repo).await;
        let queue = start(&node).await;
        let task = workflow_task(&node, &queue).await;
        node.submit(task.run_key, signal()).await.unwrap();
        let home = node.home_for_identity(task.origin.namespace_id, &task.workflow_id);

        let (committed, go_on) = repo.pause(Point::Committed);
        let mut reply = completion(&task, false);
        reply.commands = vec![close()];
        let steps = async {
            committed.await.unwrap();
            if leaves {
                node.shard_owner.write().unwrap().mark_draining(home);
                node.close_attempt_tracking.clear_shard(home);
            }
            go_on.send(()).unwrap();
        };
        let replied = async { tokio::join!(node.complete_workflow_task(reply), steps) };
        let (answer, ()) = in_time("the refused close", replied).await;
        answer.unwrap_err();
        let marked = node.close_attempt_tracking.contains(task.run_key);
        assert_eq!(marked, !leaves);
    }
}

/// A buffered query waits for a workflow task that only the home's owner
/// completes. Its caller is told to ask again when the home leaves, whether the
/// query is still in the buffer or already with the task that a worker runs. A
/// node without the home buffers none.
#[tokio::test]
async fn a_buffered_query_is_answered_when_the_home_leaves() {
    let ask = async |node: &Node, run: &StartedWorkflowTask| {
        let (query, arguments) = ("query".to_string(), Payloads::default());
        node.query_workflow(execution(run), query, arguments, Duration::seconds(30))
            .await
            .map(|_| ())
    };
    for departure in Departure::ALL {
        for with_task in [false, true] {
            let case = format!("{departure:?}, with the task {with_task}");
            let nodes = Nodes::new(false).await;
            let (queue, run) = idle_run(&nodes).await;
            nodes.a.submit(run.run_key, signal()).await.unwrap();
            workflow_task(&nodes.a, &queue).await;
            let queries = nodes.a.buffered_queries();
            let steps = async {
                while !queries.has_buffered(run.run_key) {
                    tokio::task::yield_now().await;
                }
                // The task takes the query out of the buffer, and holds its
                // answer's sender until the worker replies.
                let taken = with_task.then(|| queries.drain_all(run.run_key));
                departure.leave_a(&nodes).await;
                taken
            };
            let asked = async { tokio::join!(ask(&nodes.a, &run), steps) };
            let (answer, _taken) = in_time(&case, asked).await;
            let error = answer.expect_err(&case);
            assert!(
                error.is::<crate::BufferedQueryCleared>(),
                "{case}: {error:?}"
            );
            assert!(!queries.has_buffered(run.run_key), "{case}");
            if !matches!(departure, Departure::TakenAnew) {
                let case = format!("{case}, asked again");
                assert_not_owner(ask(&nodes.a, &run).await, &case);
            }
        }
    }
}

/// The second copy of a reply answers no later activity: the attempt tells a
/// retry from the one before it, and the scheduled event tells a new activity
/// from an old one of the same ID and attempt. These are v1.32.0's checks. Its
/// third, the start version, is the namespace's failover version, which a
/// single cluster leaves empty (service/history/api/activity_util.go:58-80 @
/// v1.32.0).
#[tokio::test]
async fn a_second_copy_of_a_reply_answers_no_later_activity() {
    for back in [false, true] {
        let nodes = Nodes::new(false).await;
        let (queue, first) = running_activity(&nodes.a, true).await;
        let (owner, _) = nodes.moved(back).await;
        let refused_by = async |check: &str| {
            let before = nodes.state(first.run_key).await;
            for copy in ACTIVITY_REPLIES {
                let case = format!("{copy:?}, back {back}, by {check}");
                let error = copy.send(owner, &first.token).await.expect_err(&case);
                let gone = error
                    .downcast_ref::<ActivityTaskNotFound>()
                    .unwrap_or_else(|| panic!("{case}: {error:?}"));
                assert!(gone.reason.ends_with(check), "{case}: {gone:?}");
            }
            assert_eq!(nodes.state(first.run_key).await, before, "back {back}");
        };

        ActivityReply::Failed
            .send(owner, &first.token)
            .await
            .unwrap();
        let retry = activity_task(owner, &queue).await;
        assert_eq!(retry.token.schedule_event_id, first.token.schedule_event_id);
        refused_by("attempt mismatch").await;

        ActivityReply::Completed
            .send(owner, &retry.token)
            .await
            .unwrap();
        let task = workflow_task(owner, &queue).await;
        let mut reply = completion(&task, false);
        reply.commands = vec![schedule(ACTIVITY, true)];
        owner.complete_workflow_task(reply).await.unwrap();
        let again = activity_task(owner, &queue).await;
        assert_eq!(again.token.attempt, first.token.attempt);
        refused_by("schedule_event_id mismatch").await;
        ActivityReply::Completed
            .send(owner, &again.token)
            .await
            .unwrap();
    }
}

/// A reset starts an activity again at attempt 1 under its scheduled event, so
/// v1.32.0's checks can't tell the new first attempt from the old one: a late
/// reply to the old one is recorded while the new one runs, and the new one's own
/// reply is refused (service/history/workflow/activity.go:319,
/// service/history/api/activity_util.go:58-80 @ v1.32.0). Before a worker has
/// started the new attempt, the late reply is refused.
#[tokio::test]
async fn a_late_reply_answers_the_attempt_that_a_reset_started() {
    for moved in [false, true] {
        let nodes = Nodes::new(false).await;
        let (queue, first) = running_activity(&nodes.a, true).await;
        let owner = if moved {
            nodes.moved(false).await.0
        } else {
            &nodes.a
        };
        ActivityReply::Failed
            .send(owner, &first.token)
            .await
            .unwrap();
        assert_eq!(
            nodes.state(first.run_key).await.activities[ACTIVITY].attempt,
            2
        );
        let reset = ResetActivitiesRequest {
            target: ActivityControlTarget::Id(ACTIVITY.into()),
            reset_heartbeat: false,
            keep_paused: false,
            jitter: None,
            restore_original_options: false,
            request: request(),
            now: OffsetDateTime::now_utc(),
        };
        owner.reset_activities(first.run_key, reset).await.unwrap();
        for late in ACTIVITY_REPLIES {
            let case = format!("{late:?} before the new start, moved {moved}");
            assert_activity_gone(late.send(owner, &first.token).await, &case);
        }

        let again = activity_task(owner, &queue).await;
        assert_eq!(
            (again.token.schedule_event_id, again.token.attempt),
            (first.token.schedule_event_id, first.token.attempt)
        );
        ActivityReply::Completed
            .send(owner, &first.token)
            .await
            .unwrap();
        let case = format!("the new attempt's reply, moved {moved}");
        let answer = ActivityReply::Completed.send(owner, &again.token).await;
        assert_activity_gone(answer, &case);
        let completed = count(&nodes.history(first.run_key).await, |kind| {
            matches!(kind, HistoryEventKind::ActivityTaskCompleted { .. })
        });
        assert_eq!(completed, 1, "moved {moved}");
    }
}

/// A reply that a workflow task failed must name the attempt that runs, as a
/// completion must (service/history/api/respondworkflowtaskfailed/api.go:61-69 @
/// v1.32.0), whether the failure starts another attempt or ends the run.
#[tokio::test]
async fn a_failed_task_reply_names_the_running_attempt() {
    for cause in [
        WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure,
        WorkflowTaskFailedCause::GrpcMessageTooLarge,
    ] {
        let nodes = Nodes::new(false).await;
        let queue = start(&nodes.a).await;
        let first = workflow_task(&nodes.a, &queue).await;
        TaskReply::Failed.send(&nodes.a, &first).await.unwrap();
        let task = workflow_task(&nodes.a, &queue).await;
        assert_eq!(task.token.attempt, 2);
        let before = nodes.state(task.run_key).await;
        let fail = async |attempt: u32| {
            let token = WorkflowTaskToken {
                attempt,
                ..task.token.clone()
            };
            let (cause, now) = (cause.clone(), OffsetDateTime::now_utc());
            nodes
                .a
                .fail_workflow_task(token, cause, None, worker(), request(), now)
                .await
        };
        for attempt in [1, 3] {
            let case = format!("{cause:?}, attempt {attempt}");
            assert_workflow_task_gone(fail(attempt).await.map(|_| ()), &case);
            assert_eq!(nodes.state(task.run_key).await, before, "{case}");
        }
        let failed = fail(2).await.unwrap();
        assert!(
            matches!(failed, CommitResult::Applied { .. }),
            "{cause:?}: {failed:?}"
        );
    }
}

/// A reply that reaches two nodes at once, while the former owner still believes
/// it holds the home, is recorded by the owner alone.
#[tokio::test]
async fn a_reply_through_two_nodes_is_recorded_once() {
    for reply in [
        ActivityReply::Completed,
        ActivityReply::Failed,
        ActivityReply::Canceled,
    ] {
        let case = format!("{reply:?}");
        let nodes = Nodes::new(false).await;
        let (queue, task) = running_activity(&nodes.a, false).await;
        if reply == ActivityReply::Canceled {
            request_cancel(&nodes.a, &queue, &task.token).await;
        }
        nodes.taken_over().await;
        let (former, owner) = tokio::join!(
            reply.send(&nodes.a, &task.token),
            reply.send(&nodes.b, &task.token)
        );
        owner.unwrap_or_else(|error| panic!("{case}: {error:?}"));
        // The former owner loses its commit, or finds the owner's in the store.
        let error = former.expect_err(&case);
        assert!(
            error.is::<NotShardOwner>() || error.is::<ActivityTaskNotFound>(),
            "{case}: {error:?}"
        );
        let outcomes = count(&nodes.history(task.run_key).await, |kind| {
            matches!(
                kind,
                HistoryEventKind::ActivityTaskCompleted { .. }
                    | HistoryEventKind::ActivityTaskFailed { .. }
                    | HistoryEventKind::ActivityTaskCanceled { .. }
            )
        });
        assert_eq!(outcomes, 1, "{case}");
    }

    let nodes = Nodes::new(false).await;
    let queue = start(&nodes.a).await;
    let task = workflow_task(&nodes.a, &queue).await;
    nodes.taken_over().await;
    let (former, owner) = tokio::join!(
        TaskReply::Completed.send(&nodes.a, &task),
        TaskReply::Completed.send(&nodes.b, &task)
    );
    owner.unwrap();
    let error = former.expect_err("a completion at the former owner");
    if !error.is::<NotShardOwner>() {
        assert_workflow_task_gone(Err(error), "a completion at the former owner");
    }
    let completed = count(&nodes.history(task.run_key).await, |kind| {
        matches!(kind, HistoryEventKind::WorkflowTaskCompleted { .. })
    });
    assert_eq!(completed, 1);
}

/// A node whose lease has run out by its own clock answers for no task, running
/// or gone, though it hasn't dropped the home yet: another node may own it.
#[tokio::test]
async fn a_node_whose_lease_ran_out_answers_for_no_task() {
    let nodes = Nodes::new(false).await;
    let (queue, running) = running_activity(&nodes.a, true).await;
    request_cancel(&nodes.a, &queue, &running.token).await;
    let (_, gone) = running_activity(&nodes.a, false).await;
    ActivityReply::Completed
        .send(&nodes.a, &gone.token)
        .await
        .unwrap();
    let other = start(&nodes.a).await;
    let task = workflow_task(&nodes.a, &other).await;
    let acquisition = nodes.a.shard_owner.read().unwrap().acquisition(HOME);
    *acquisition.unwrap().deadline.lock().unwrap() = Some(tokio::time::Instant::now());
    assert!(epoch(&nodes.a).is_some());

    for activity in [&running, &gone] {
        for reply in ACTIVITY_REPLIES {
            let case = format!("{reply:?} to {:?}", activity.run_key);
            assert_not_owner(reply.send(&nodes.a, &activity.token).await, &case);
        }
        assert_answers_for_no_activity(&nodes.a, activity.run_key).await;
    }
    for reply in [
        TaskReply::Completed,
        TaskReply::Failed,
        TaskReply::BadCommand,
    ] {
        assert_not_owner(reply.send(&nodes.a, &task).await, &format!("{reply:?}"));
    }
}

/// A node whose lease another node took records no reply, though it still
/// believes it holds the home and the token carries its own epoch. The worker
/// is told to send the reply again, and the owner accepts it then.
// Feature: bundle-lease-fence, Property 4: A lost fence is final
#[tokio::test]
async fn an_owner_that_lost_its_home_records_no_reply() {
    for reply in ACTIVITY_REPLIES {
        let case = format!("{reply:?}");
        let nodes = Nodes::new(false).await;
        let (queue, task) = running_activity(&nodes.a, true).await;
        if reply == ActivityReply::Canceled {
            request_cancel(&nodes.a, &queue, &task.token).await;
        }
        let before = nodes.state(task.run_key).await;
        let taken = nodes.taken_over().await;
        let error = reply.send(&nodes.a, &task.token).await.expect_err(&case);
        let not_owner = error
            .downcast_ref::<NotShardOwner>()
            .unwrap_or_else(|| panic!("{case}: {error:?}"));
        assert_eq!(not_owner.current_epoch, taken, "{case}");
        assert_eq!(nodes.state(task.run_key).await, before, "{case}");
        assert!(
            !nodes.a.shard_owner.read().unwrap().is_active(HOME),
            "{case}"
        );
        reply
            .send(&nodes.b, &task.token)
            .await
            .unwrap_or_else(|error| panic!("{case}: {error:?}"));
    }
    for reply in [
        TaskReply::Completed,
        TaskReply::Failed,
        TaskReply::BadCommand,
    ] {
        let case = format!("{reply:?}");
        let nodes = Nodes::new(false).await;
        let queue = start(&nodes.a).await;
        let task = workflow_task(&nodes.a, &queue).await;
        let before = nodes.state(task.run_key).await;
        let taken = nodes.taken_over().await;
        let error = reply.send(&nodes.a, &task).await.expect_err(&case);
        let not_owner = error
            .downcast_ref::<NotShardOwner>()
            .unwrap_or_else(|| panic!("{case}: {error:?}"));
        assert_eq!(not_owner.current_epoch, taken, "{case}");
        assert_eq!(nodes.state(task.run_key).await, before, "{case}");
        assert!(
            !nodes.a.shard_owner.read().unwrap().is_active(HOME),
            "{case}"
        );
        let answer = reply.send(&nodes.b, &task).await;
        if reply == TaskReply::BadCommand {
            assert!(
                answer
                    .expect_err(&case)
                    .is::<crate::errors::InvalidWorkflowCommand>()
            );
        } else {
            answer.unwrap_or_else(|error| panic!("{case}: {error:?}"));
        }
    }
}

/// A token with a newer epoch than its node holds the home at was given out by a
/// later owner. The node answers for no such task, running or gone, though it
/// hasn't noticed its loss and a refusal would write nothing. It learns that loss
/// from its lease, not from a client's token.
#[tokio::test]
async fn a_token_from_a_later_owner_shows_that_the_home_moved() {
    let nodes = Nodes::new(false).await;
    let (activities, _) = scheduled_activity(&nodes.a, true).await;
    let queue = start(&nodes.a).await;
    let held = epoch(&nodes.a).unwrap();
    nodes.taken_over().await;
    let activity = activity_task(&nodes.b, &activities).await;
    let task = workflow_task(&nodes.b, &queue).await;
    let refused = |answer: Result<()>, case: &str| {
        let error = answer.expect_err(case);
        assert_eq!(
            error.downcast_ref::<NotShardOwner>(),
            Some(&NotShardOwner::local(HOME, held)),
            "{case}: {error:?}"
        );
    };
    for gone in [false, true] {
        if gone {
            ActivityReply::Completed
                .send(&nodes.b, &activity.token)
                .await
                .unwrap();
            TaskReply::Completed.send(&nodes.b, &task).await.unwrap();
        }
        for reply in ACTIVITY_REPLIES {
            let case = format!("{reply:?}, gone {gone}");
            refused(reply.send(&nodes.a, &activity.token).await, &case);
        }
        for reply in [
            TaskReply::Completed,
            TaskReply::Failed,
            TaskReply::BadCommand,
        ] {
            let case = format!("{reply:?}, gone {gone}");
            refused(reply.send(&nodes.a, &task).await, &case);
        }
        assert!(nodes.a.shard_owner.read().unwrap().is_active(HOME));
    }
}

/// A node that lost its home still has the run as it was then, without the task
/// that the new owner started. It must not call that task gone, because a worker
/// told so drops its result. The tokens here carry an epoch that shows nothing,
/// so the node has only the stored state to go by.
#[tokio::test]
async fn a_former_owner_calls_no_running_task_gone() {
    for reply in [
        TaskReply::Completed,
        TaskReply::Failed,
        TaskReply::BadCommand,
    ] {
        let case = format!("{reply:?}");
        let nodes = Nodes::new(false).await;
        let queue = start(&nodes.a).await;
        nodes.taken_over().await;
        let mut task = workflow_task(&nodes.b, &queue).await;
        task.token.shard_epoch = ShardEpoch::ZERO;
        assert_not_owner(reply.send(&nodes.a, &task).await, &case);
        let pending = nodes.state(task.run_key).await.pending_workflow_task;
        assert_eq!(
            pending.unwrap().started_event_id,
            Some(task.token.started_event_id),
            "{case}"
        );
    }
    for reply in ACTIVITY_REPLIES {
        // No cancel is requested of this activity, and the stored state says so.
        if reply == ActivityReply::Canceled {
            continue;
        }
        let case = format!("{reply:?}");
        let nodes = Nodes::new(false).await;
        let (queue, _) = scheduled_activity(&nodes.a, true).await;
        nodes.taken_over().await;
        let mut task = activity_task(&nodes.b, &queue).await;
        task.token.shard_epoch = ShardEpoch::ZERO;
        let before = nodes.state(task.run_key).await;
        assert_not_owner(reply.send(&nodes.a, &task.token).await, &case);
        assert_eq!(nodes.state(task.run_key).await, before, "{case}");
    }
}

/// A command that its node accepted just before the home left it is refused by
/// the lane as the node's entry check refuses it, not as a conflict that the
/// node could retry.
#[tokio::test]
async fn a_command_in_the_lane_when_its_home_leaves_finds_no_owner() {
    let nodes = Nodes::new(false).await;
    let queue = start(&nodes.a).await;
    let run_key = workflow_task(&nodes.a, &queue).await.run_key;
    hand_over(&nodes.a, &nodes.b).await;
    let answer = nodes.a.pick_lane(run_key).submit(run_key, signal()).await;
    assert_not_owner(answer.map(|_| ()), "a signal");
    assert_eq!(nodes.state(run_key).await.signal_count, 0);
}

/// While no node holds the home, and while its next owner is still recovering
/// it, every reply is one to send again. None is lost: the owner accepts them
/// once it serves the home.
#[tokio::test]
async fn a_reply_between_two_owners_is_sent_again() {
    let nodes = Nodes::new(false).await;
    let (queue, activity) = running_activity(&nodes.a, true).await;
    request_cancel(&nodes.a, &queue, &activity.token).await;
    let other = start(&nodes.a).await;
    let task = workflow_task(&nodes.a, &other).await;
    let before = (
        nodes.state(activity.run_key).await,
        nodes.state(task.run_key).await,
    );
    MembershipShardLifecycle::relinquish_shard(&nodes.a, HOME)
        .await
        .unwrap();
    let send_all = async |node: &Node, when: &str| {
        for reply in ACTIVITY_REPLIES {
            let case = format!("{reply:?} {when}");
            assert_not_owner(reply.send(node, &activity.token).await, &case);
        }
        for reply in [
            TaskReply::Completed,
            TaskReply::Failed,
            TaskReply::BadCommand,
        ] {
            assert_not_owner(reply.send(node, &task).await, &format!("{reply:?} {when}"));
        }
        let state = (
            nodes.state(activity.run_key).await,
            nodes.state(task.run_key).await,
        );
        assert_eq!(state, before, "{when}");
    };
    send_all(&nodes.a, "without an owner").await;
    send_all(&nodes.b, "without an owner").await;
    assert_answers_for_no_activity(&nodes.b, activity.run_key).await;

    let acquired = nodes
        .store
        .try_acquire_bundle(HOME, NODE_B.to_owned(), "127.0.0.1:7233".to_owned())
        .await
        .unwrap();
    let LeaseOutcome::Acquired { epoch } = acquired else {
        panic!("{acquired:?}")
    };
    nodes
        .b
        .shard_owner
        .write()
        .unwrap()
        .record_acquired(HOME, epoch);
    send_all(&nodes.b, "during recovery").await;

    nodes.b.acquire_shard(HOME).await.unwrap();
    ActivityReply::Canceled
        .send(&nodes.b, &activity.token)
        .await
        .unwrap();
    TaskReply::Completed.send(&nodes.b, &task).await.unwrap();
}
