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
        let a = fenced_node(store.clone(), NODE_A).with_activity_eager_execution(eager);
        let b = fenced_node(store.clone(), NODE_B);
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
async fn start(node: &Node) -> QueueKey {
    let start = start_request();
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

async fn workflow_task(node: &Node, queue: &QueueKey) -> StartedWorkflowTask {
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

fn signal() -> Command {
    Command::Signal(SignalRequest {
        signal_name: "signal".into(),
        input: Payloads::default(),
        header: None,
        links: Vec::new(),
        request: request(),
        now: OffsetDateTime::now_utc(),
    })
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
    let by_id = node.resolve_activity_token(run_key, ACTIVITY).await;
    assert!(
        matches!(by_id, Err(crate::ActivityTokenResolutionError::NotOwner(_))),
        "{by_id:?}"
    );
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

/// Send the update that [`admit`] sent, as its caller does again, and wait for
/// its outcome.
async fn ask_again(node: &Node, task: &StartedWorkflowTask) -> crate::UpdateOutcome {
    let answer = node
        .update_workflow(
            ExecutionRef {
                namespace_id: task.origin.namespace_id,
                workflow_id: task.workflow_id.clone(),
                run_id: Some(task.run_id),
            },
            AdmittedUpdateRequest::new(
                "update".to_string(),
                "handler".to_string(),
                Payloads::default(),
            ),
            RequestContext {
                request_id: RequestId(uuid::Uuid::new_v4().to_string()),
                ..request()
            },
            Duration::seconds(30),
            crate::UpdateWaitPolicy::Completed,
            0,
            false,
        )
        .await
        .unwrap();
    answer.outcome.expect("the update's outcome")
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
        reply.commands = vec![
            WorkflowCommand::ProtocolMessage {
                message_id: "accept".into(),
                body: UpdateProtocolBody::Accepted {
                    update_id: "update".into(),
                    accepted_request: Some(AdmittedUpdateRequest::new(
                        "update".to_string(),
                        "handler".to_string(),
                        Payloads::default(),
                    )),
                    sequencing_event_id: 1,
                },
            },
            WorkflowCommand::ProtocolMessage {
                message_id: "complete".into(),
                body: UpdateProtocolBody::Completed {
                    update_id: "update".into(),
                    result: payloads("result"),
                    failure: None,
                    identity: String::new(),
                    meta_update_id: Some("update".into()),
                },
            },
        ];
        let expected = |outcome: &crate::UpdateOutcome| {
            assert!(
                matches!(outcome, crate::UpdateOutcome::Completed { result, .. }
                    if *result == payloads("result")),
                "{case}: {outcome:?}"
            );
        };
        let before = nodes.state(task.run_key).await.transition_seq;
        let caller = async {
            if waiting {
                expected(&ask_again(owner, &task).await);
            }
        };
        let worker = async {
            // The caller waits before the reply arrives. A node that never held
            // the update admits it again first; the one that admitted it still
            // has it, and the caller joins it without a write.
            while waiting
                && (!owner
                    .update_registry
                    .has_waiting_caller(task.run_key, "update")
                    || (!back && nodes.state(task.run_key).await.transition_seq == before))
            {
                tokio::task::yield_now().await;
            }
            owner.complete_workflow_task(reply.clone()).await.unwrap()
        };
        let ((), accepted) = tokio::time::timeout(WAIT, async { tokio::join!(caller, worker) })
            .await
            .unwrap_or_else(|_| panic!("{case}: no answer"));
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
        expected(&ask_again(owner, &task).await);
        assert_eq!(nodes.history(task.run_key).await, history, "{case}");
        assert_eq!(nodes.state(task.run_key).await, state, "{case}");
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

/// A node that lost its home still has the run as it was then, without the task
/// that the new owner started. It must not call that task gone, because a worker
/// told so drops its result.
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
        let task = workflow_task(&nodes.b, &queue).await;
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
        let task = activity_task(&nodes.b, &queue).await;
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
