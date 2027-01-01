//! Parents and their children, and what a crash between them does.

use tokeira_kernel::{ContinueAsNewInitiator, HistoryEventKind, ParentClosePolicy, RetryState};

use super::*;
use crate::{
    child::child_run,
    testing::workflows::{
        CHILD, NEXT, attempts, complete_workflow, continue_as_new, fail_workflow, start_child,
        start_request,
    },
};

/// The event with which [`WORKFLOW`] asks for [`CHILD`]. It does so with its first task.
const INITIATED: i64 = 5;

const POLICIES: [ParentClosePolicy; 3] = [
    ParentClosePolicy::Terminate,
    ParentClosePolicy::RequestCancel,
    ParentClosePolicy::Abandon,
];

impl Server {
    /// [`WORKFLOW`] asks for [`CHILD`] with its first task.
    async fn asks_for_a_child(
        &self,
        policy: ParentClosePolicy,
        change: impl FnOnce(&mut WorkflowCommand),
    ) {
        self.begin().await;
        self.task().await;
        self.complete(vec![start_child(policy, change)]).await;
    }

    /// Both run. The parent waits, and a worker has the first task of the child.
    async fn parent_and_child(policy: ParentClosePolicy) -> Self {
        Self::parent_and_child_in(LONG, policy).await
    }

    /// [`Self::parent_and_child`], with room for so much in the tails of the server.
    pub(super) async fn parent_and_child_in(tail: TailBound, policy: ParentClosePolicy) -> Self {
        let server = Self::of(tail);
        server.asks_for_a_child(policy, |_| {}).await;
        let both = vec![run_key(WORKFLOW, RUN), child()];
        server.tasks_go_to(both).await;
        server.complete(Vec::new()).await;
        server
    }

    pub(super) async fn terminates(&self, run: RunKey) {
        let request = self.terminate_request("terminate");
        self.terminate(run, request).await.unwrap();
    }

    /// The worker that has the task of the child completes it with `command`.
    async fn child_answers(&self, command: WorkflowCommand) {
        let state = self.state_of(child()).await;
        let answer = completion(&state, vec![command], self.now());
        self.answer(answer).await.unwrap();
    }

    /// The parent has closed, and its `policy` has got to the child. That leaves a child alone
    /// which goes on without its parent, so then there is nothing to see.
    pub(super) async fn policy_arrives(&self, policy: ParentClosePolicy) {
        let is_so = async || {
            let child = self.state_of(child()).await;
            match policy {
                ParentClosePolicy::Terminate => !child.is_open(),
                ParentClosePolicy::RequestCancel => child.cancel_requested,
                ParentClosePolicy::Abandon => true,
            }
        };
        self.until("the policy of the parent", is_so).await;
        if policy == ParentClosePolicy::Abandon {
            time_passes(Duration::from_secs(1)).await;
        }
    }

    /// The parent has closed, and the child is as `policy` has it. If that lets it go on, it gets
    /// a worker for its first task, unless it `has_a_worker`, and ends by itself.
    async fn child_follows(&self, policy: ParentClosePolicy, has_a_worker: bool) {
        self.policy_arrives(policy).await;
        let state = self.state_of(child()).await;
        if policy == ParentClosePolicy::Terminate {
            assert_eq!(state.status, ExecutionStatus::Terminated);
            let close = self.close_of(child()).await.kind;
            let HistoryEventKind::WorkflowExecutionTerminated {
                reason, identity, ..
            } = close
            else {
                panic!("{close:?}");
            };
            assert_eq!(reason, "by parent close policy");
            assert_eq!(identity, "history-service");
            return;
        }
        assert_eq!(state.status, ExecutionStatus::Running);
        let asked = policy == ParentClosePolicy::RequestCancel;
        assert_eq!(state.cancel_requested, asked);
        if !has_a_worker {
            self.tasks_go_to(vec![child()]).await;
        }
        if asked && has_a_worker {
            // The request came while the worker had the first task, and a workflow doesn't close
            // before it has seen that.
            let state = self.state_of(child()).await;
            let answer = completion(&state, Vec::new(), self.now());
            self.answer(answer).await.unwrap();
            self.tasks_go_to(vec![child()]).await;
        }
        self.child_answers(complete_workflow()).await;
    }
}

/// The run that [`WORKFLOW`] gets if it asks for [`CHILD`].
pub(super) fn child() -> RunKey {
    let run = child_run(run_key(WORKFLOW, RUN), INITIATED);
    RunKey::derive(NAMESPACE_ID, &WorkflowId(CHILD.into()), run).on_fast_path()
}

// The child's first task waits for the parent's record of the start
// (`transfer_queue_active_task_executor.go:374-509,817-1177,1674-1761 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_child_starts_and_reports_its_result() {
    let server = Server::new();
    let parent = run_key(WORKFLOW, RUN);
    server
        .asks_for_a_child(ParentClosePolicy::Terminate, |_| {})
        .await;
    server.tasks_go_to(vec![parent, child()]).await;
    assert!(child().is_on_fast_path());
    let recorded = [
        "StartChildWorkflowExecutionInitiatedV2",
        "ChildWorkflowExecutionStarted",
        "WorkflowTaskScheduled",
        "WorkflowTaskStarted",
    ];
    server.ends_with(parent, &recorded).await;
    let HistoryEventKind::WorkflowExecutionStartedV2 {
        identity,
        parent_workflow_id,
        parent_run_id,
        parent_initiated_event_id,
        root_workflow_id,
        ..
    } = server.event(child(), 1).await.kind
    else {
        panic!("the child has no start");
    };
    // v1.32.0's request for the start names nobody.
    assert_eq!(identity, "");
    assert_eq!(parent_workflow_id.unwrap().0, WORKFLOW);
    assert_eq!(parent_run_id, Some(server.run().await.run_id));
    assert_eq!(parent_initiated_event_id, INITIATED);
    assert_eq!(root_workflow_id.unwrap().0, WORKFLOW);

    server.complete(Vec::new()).await;
    server.child_answers(complete_workflow()).await;
    server.tasks_go_to(vec![parent]).await;
    let told = [
        "ChildWorkflowExecutionCompleted",
        "WorkflowTaskScheduled",
        "WorkflowTaskStarted",
    ];
    server.ends_with(parent, &told).await;
}

// `transfer_queue_active_task_executor.go:1112-1143 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn a_child_whose_id_is_taken_does_not_start() {
    let server = Server::new();
    let taken = start_request(CHILD, 4, server.now());
    server.send(taken).await.unwrap();
    let taken = run_key(CHILD, 4);
    server.complete_run(taken, Vec::new()).await;
    let before = server.kinds_in(taken).await;
    server
        .asks_for_a_child(ParentClosePolicy::Terminate, |_| {})
        .await;
    server.tasks_go_to(vec![run_key(WORKFLOW, RUN)]).await;
    assert_eq!(server.causes().await, ["WORKFLOW_ALREADY_EXISTS"]);
    assert_eq!(server.kinds_in(taken).await, before);
    assert!(server.load_run(child()).await.unwrap().is_none());
}

// The request ID of a child's start is made from what every client can know
// (`mutable_state_impl.go:6381-6384 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_workflow_that_a_client_has_started_is_never_taken_for_the_child() {
    for has_closed in [false, true] {
        let server = Server::new();
        let parent = run_key(WORKFLOW, RUN);
        let run_id = server.start_request().run_id.0;
        let same = format!("{run_id}:{INITIATED}:0");
        let taken = StartRequest {
            request: request(&same, server.now()),
            ..start_request(CHILD, 4, server.now())
        };
        server.send(taken).await.unwrap();
        let taken = run_key(CHILD, 4);
        server.complete_run(taken, Vec::new()).await;
        if has_closed {
            server.terminates(taken).await;
        }
        server
            .asks_for_a_child(ParentClosePolicy::Terminate, |_| {})
            .await;
        // An ID whose workflow has closed is free for a child.
        let (runs, causes) = match has_closed {
            true => (vec![parent, child()], vec![]),
            false => (vec![parent], vec!["WORKFLOW_ALREADY_EXISTS"]),
        };
        server.tasks_go_to(runs).await;
        assert_eq!(server.causes().await, causes);
        if has_closed {
            let started = server.state_of(child()).await.request_id_infos;
            assert!(started.contains_key(&same), "{started:?}");
        }
    }
}

// `transfer_queue_active_task_executor.go:1854-1999 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn a_closing_parent_decides_what_its_child_does() {
    for policy in POLICIES {
        let server = Server::parent_and_child(policy).await;
        let parent = run_key(WORKFLOW, RUN);
        server.nudge("nudge").await;
        server.complete_run(parent, vec![complete_workflow()]).await;
        let before = server.kinds().await;
        server.child_follows(policy, true).await;
        time_passes(Duration::from_secs(1)).await;
        assert!(!server.state_of(child()).await.is_open(), "{policy:?}");
        // The parent has closed, so it doesn't hear how the child has ended.
        assert_eq!(server.kinds().await, before);
    }
}

// If a worker has the parent's task, what happens to the child waits behind it. A termination
// ends that task, and then the start of the child is in the history.
#[tokio::test(start_paused = true)]
async fn a_child_whose_start_waits_behind_a_task_gets_the_policy_too() {
    for policy in POLICIES {
        let server = Server::new();
        let parent = run_key(WORKFLOW, RUN);
        server.begin().await;
        server.task().await;
        server.nudge("nudge").await;
        let asks = vec![start_child(policy, |_| {})];
        let next = wants_the_next(server.completion(asks).await);
        let answer = server.answer(next).await.unwrap();
        assert!(answer.workflow_task.is_some());
        let waits = async || !server.run().await.buffered_events.is_empty();
        server.until("the start of the child", waits).await;
        server.ends_with(parent, &["WorkflowTaskStarted"]).await;

        server.terminates(parent).await;
        let kinds = server.kinds().await;
        let recorded = kinds.iter().any(|it| it == "ChildWorkflowExecutionStarted");
        assert!(recorded, "{kinds:?}");
        server.child_follows(policy, false).await;
    }
}

// `transfer_queue_active_task_executor.go:864-888 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn a_parent_that_closes_at_once_starts_no_child() {
    for policy in POLICIES {
        let server = Server::new();
        server.begin().await;
        server.task().await;
        let commands = vec![start_child(policy, |_| {}), complete_workflow()];
        server.complete(commands).await;
        time_passes(Duration::from_secs(1)).await;
        assert_eq!(server.status().await, ExecutionStatus::Completed);
        assert!(server.load_run(child()).await.unwrap().is_none());
    }
}

#[tokio::test(start_paused = true)]
async fn a_parent_that_closes_while_its_child_starts_records_the_start_first() {
    for policy in POLICIES {
        let server = Server::new();
        server.takes_time.store(true, Ordering::Relaxed);
        server.asks_for_a_child(policy, |_| {}).await;
        let parent = run_key(WORKFLOW, RUN);
        server.terminates(parent).await;
        let last = [
            "ChildWorkflowExecutionStarted",
            "WorkflowTaskScheduled",
            "WorkflowExecutionTerminated",
        ];
        server.ends_with(parent, &last).await;
        server.child_follows(policy, false).await;
    }
}

// The child has begun when its parent closes, and a crash has kept the parent from recording that.
// Nothing else would let the child's first task go, or end the child.
#[tokio::test(start_paused = true)]
async fn a_parent_that_closes_after_a_crash_leaves_no_child_behind() {
    for policy in POLICIES {
        let server = Server::new();
        server.takes_time.store(true, Ordering::Relaxed);
        server.asks_for_a_child(policy, |_| {}).await;
        server.loses_an_answer.store(true, Ordering::Relaxed);
        server.breaks_off().await;
        // The next server can't make that good before the parent closes.
        let (answers, names) = watch::channel(false);
        let server = Server::with(server.store, server.clock, |config| {
            config.namespace_names = Some(Arc::new(SlowNames(names)));
        });
        server.ready().await.unwrap();
        time_passes(Duration::from_secs(1)).await;
        let begun = server.state_of(child()).await;
        assert_eq!(begun.status, ExecutionStatus::Running);
        server.terminates(run_key(WORKFLOW, RUN)).await;
        let kinds = server.kinds().await;
        let recorded = kinds.iter().any(|it| it == "ChildWorkflowExecutionStarted");
        assert!(!recorded, "the parent has closed too late: {kinds:?}");
        server.child_follows(policy, false).await;
        let before = server.kinds_in(child()).await;
        answers.send(true).unwrap();
        time_passes(Duration::from_secs(60)).await;
        assert_eq!(server.kinds_in(child()).await, before);
    }
}

// The start of the child was on its way when the parent closed. That is too late, whatever is to
// become of the child then (case 3 in `transfer_queue_active_task_executor.go:864-886 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_parent_that_closes_before_its_child_starts_gets_none() {
    for policy in POLICIES {
        let (answers, names) = watch::channel(true);
        let store = InMemoryFastPathStore::default();
        let server = Server::with(store, clock(), |config| {
            config.namespace_names = Some(Arc::new(SlowNames(names)));
        });
        server.begin().await;
        server.task().await;
        answers.send(false).unwrap();
        server.complete(vec![start_child(policy, |_| {})]).await;
        looks_for_a_name(&answers).await;
        server.terminates(run_key(WORKFLOW, RUN)).await;
        assert!(server.load_run(child()).await.unwrap().is_none());
        answers.send(true).unwrap();
        time_passes(Duration::from_secs(60)).await;
        assert!(server.load_run(child()).await.unwrap().is_none());
    }
}

#[tokio::test(start_paused = true)]
async fn a_crash_after_the_start_of_a_child_starts_no_second_one() {
    let server = Server::new();
    server.takes_time.store(true, Ordering::Relaxed);
    server
        .asks_for_a_child(ParentClosePolicy::Terminate, |_| {})
        .await;
    server.loses_an_answer.store(true, Ordering::Relaxed);
    server.breaks_off().await;
    let parent = run_key(WORKFLOW, RUN);
    let asked = ["StartChildWorkflowExecutionInitiatedV2"];
    server.ends_with(parent, &asked).await;
    let crashed_at = server.now();
    let server = server.replaced();
    server.ready().await.unwrap();
    assert!(server.state_of(child()).await.started_at < crashed_at);
    server.tasks_go_to(vec![parent, child()]).await;
    assert!(server.causes().await.is_empty());
}

/// Restart, give everything time to happen, and compare the histories of `runs`.
async fn restart_changes_nothing(server: Server, runs: &[RunKey]) {
    let mut before = Vec::new();
    for run in runs {
        before.push(server.kinds_in(*run).await);
    }
    let server = server.restarted().await;
    server.ready().await.unwrap();
    time_passes(Duration::from_secs(5)).await;
    for (run, before) in runs.iter().zip(before) {
        assert_eq!(server.kinds_in(*run).await, before);
    }
}

// A closed run can't record that it has done what it owed. The other run shows it.
#[tokio::test(start_paused = true)]
async fn a_restart_repeats_nothing_that_a_closed_run_has_done() {
    let runs = [run_key(WORKFLOW, RUN), child()];
    for tail in TAILS {
        for policy in POLICIES {
            let server = Server::parent_and_child_in(tail, policy).await;
            server.terminates(runs[0]).await;
            server.policy_arrives(policy).await;
            restart_changes_nothing(server, &runs).await;
        }
        let server = Server::parent_and_child_in(tail, ParentClosePolicy::Terminate).await;
        server.terminates(runs[1]).await;
        let told = [
            "ChildWorkflowExecutionTerminatedV2",
            "WorkflowTaskScheduled",
        ];
        server.has(runs[0], told[0]).await;
        server.ends_with(runs[0], &told).await;
        restart_changes_nothing(server, &runs).await;
    }
}

// The last run of the child doesn't show the request, because an earlier one had it.
#[tokio::test(start_paused = true)]
async fn a_child_that_goes_on_after_a_request_to_cancel_gets_no_second_one() {
    let server = Server::parent_and_child(ParentClosePolicy::RequestCancel).await;
    server.terminates(run_key(WORKFLOW, RUN)).await;
    server
        .policy_arrives(ParentClosePolicy::RequestCancel)
        .await;
    let asked = server.state_of(child()).await;
    let sees_it = completion(&asked, Vec::new(), server.now());
    server.answer(sees_it).await.unwrap();
    let goes_on = vec![continue_as_new(None)];
    server.complete_run(child(), goes_on).await;
    let next = run_key(CHILD, NEXT);
    server.complete_run(next, Vec::new()).await;
    assert!(!server.state_of(next).await.cancel_requested);
    restart_changes_nothing(server, &[child(), next]).await;
}

impl Server {
    /// A client asks the child to cancel itself. Its worker sees that.
    pub(super) async fn a_client_asks_the_child(&self) {
        let request = self.cancel_request("cancel");
        self.request_cancel(child(), request).await.unwrap();
        let asked = self.state_of(child()).await;
        let sees_it = completion(&asked, Vec::new(), self.now());
        self.answer(sees_it).await.unwrap();
    }

    /// The child goes on in another run, which waits then.
    pub(super) async fn child_goes_on(&self) -> RunKey {
        let goes_on = vec![continue_as_new(None)];
        self.complete_run(child(), goes_on).await;
        let next = run_key(CHILD, NEXT);
        self.complete_run(next, Vec::new()).await;
        next
    }
}

// The parent closes after the child has gone on, but its close has the time at which the client's
// call came in, and that is earlier. So no time can tell the client's request from the policy.
#[tokio::test(start_paused = true)]
async fn a_client_that_has_asked_a_child_to_cancel_does_not_stand_for_its_parent() {
    let server = Server::parent_and_child(ParentClosePolicy::RequestCancel).await;
    server.a_client_asks_the_child().await;
    let request = server.terminate_request("terminate");
    let next = server.child_goes_on().await;
    // The parent's close is written, and the server is gone before it could do more.
    server.loses_an_answer.store(true, Ordering::Relaxed);
    let closes = server.terminate(run_key(WORKFLOW, RUN), request);
    timeout(Duration::from_secs(1), closes).await.unwrap_err();
    let server = server.replaced();
    server.ready().await.unwrap();
    assert_eq!(server.status().await, ExecutionStatus::Terminated);
    let is_asked = async || server.state_of(next).await.cancel_requested;
    server.until("the request to cancel", is_asked).await;
}

// The child was asked already, so the policy changes nothing in it. After a restart it is still
// known that it was applied.
#[tokio::test(start_paused = true)]
async fn a_policy_for_a_child_that_was_asked_already_is_not_repeated_either() {
    for tail in TAILS {
        let server = Server::parent_and_child_in(tail, ParentClosePolicy::RequestCancel).await;
        server.a_client_asks_the_child().await;
        server.terminates(run_key(WORKFLOW, RUN)).await;
        let is_noted = async || server.notes(child()).await == 1;
        server.until("the policy of the parent", is_noted).await;
        let next = server.child_goes_on().await;
        assert!(!server.state_of(next).await.cancel_requested);
        restart_changes_nothing(server, &[child(), next]).await;
    }
}

// The parent hears only from the run that ends the chain
// (`transfer_queue_active_task_executor.go:415 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_retried_child_reports_only_how_its_chain_ends() {
    let server = Server::new();
    let parent = run_key(WORKFLOW, RUN);
    let twice = |command: &mut WorkflowCommand| {
        if let WorkflowCommand::StartChildWorkflow { retry_policy, .. } = command {
            *retry_policy = Some(attempts(2));
        }
    };
    server
        .asks_for_a_child(ParentClosePolicy::Terminate, twice)
        .await;
    server.tasks_go_to(vec![parent, child()]).await;
    server.complete(Vec::new()).await;
    let before = server.kinds().await;
    server.child_answers(fail_workflow()).await;
    let close = server.close_of(child()).await.kind;
    let HistoryEventKind::WorkflowExecutionFailed {
        retry_state: RetryState::InProgress,
        new_execution_run_id: Some(next),
        ..
    } = close
    else {
        panic!("{close:?}");
    };
    let next = RunKey::derive(NAMESPACE_ID, &WorkflowId(CHILD.into()), next).on_fast_path();
    server.complete_run(next, vec![complete_workflow()]).await;
    let HistoryEventKind::WorkflowExecutionStartedV2 {
        attempt,
        parent_workflow_id,
        parent_initiated_event_id,
        ..
    } = server.event(next, 1).await.kind
    else {
        panic!("the next attempt has no start");
    };
    assert_eq!((attempt, parent_initiated_event_id), (2, INITIATED));
    assert_eq!(parent_workflow_id.unwrap().0, WORKFLOW);
    server.tasks_go_to(vec![parent]).await;
    let told = [
        "ChildWorkflowExecutionCompleted",
        "WorkflowTaskScheduled",
        "WorkflowTaskStarted",
    ];
    let kinds = server.kinds().await;
    assert_eq!(kinds[..before.len()], before);
    assert_eq!(kinds[before.len()..], told);
}

// `CreateHistoryStartWorkflowRequest`, `common/util.go:557-600 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn a_cron_child_waits_for_its_schedule() {
    let server = Server::new();
    let each_minute = |command: &mut WorkflowCommand| {
        if let WorkflowCommand::StartChildWorkflow { cron_schedule, .. } = command {
            *cron_schedule = Some("@every 60s".into());
        }
    };
    server
        .asks_for_a_child(ParentClosePolicy::Terminate, each_minute)
        .await;
    server.tasks_go_to(vec![run_key(WORKFLOW, RUN)]).await;
    server.complete(Vec::new()).await;
    let HistoryEventKind::WorkflowExecutionStartedV2 {
        initiator,
        workflow_start_delay: Some(delay),
        cron_schedule,
        ..
    } = server.event(child(), 1).await.kind
    else {
        panic!("the child has no start with a delay");
    };
    assert_eq!(initiator, Some(ContinueAsNewInitiator::CronSchedule));
    assert_eq!(cron_schedule.as_deref(), Some("@every 60s"));
    assert!(delay.is_positive() && delay <= time::Duration::minutes(1));
    let task = server.poll_at(QUEUE, Duration::from_secs(61)).await;
    assert_eq!(task_of(task).run_key, child());
    let started = server.event(child(), 1).await.happened_at;
    assert!(server.now() >= started + delay);
}
