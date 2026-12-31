//! What a workflow is doing to another one when it closes. v1.32.0 keeps the lock of the caller
//! until history says how a call went, so it never closes in between, and once it has closed it
//! calls nobody (`transfer_queue_active_task_executor.go:511-1177 @ v1.32.0`).

use tokeira_kernel::{ParentClosePolicy, WorkflowTaskFailedCause};
use tokeira_runtime::InvalidWorkflowCommand;

use super::{
    cross_run::{TARGET, TARGET_RUN, calls},
    log_of as log,
    updates::asks_to_try_again,
    *,
};
use crate::{
    residents,
    testing::workflows::{
        CHILD, attempts, complete_workflow, signal, start_child, start_request, token,
    },
};

/// A workflow ID that `fits`.
fn id_that(fits: impl Fn(&str) -> bool) -> String {
    let mut ids = (0..).map(|n| format!("another-{n}"));
    ids.find(|id| fits(id)).unwrap()
}

impl Server {
    /// `workflow_id` runs, and a worker has a task of it. No other task waits.
    async fn with_a_worker(&self, workflow_id: &str, run: u128) -> RunKey {
        let start = start_request(workflow_id, run, self.now());
        self.send(start).await.unwrap();
        let run = run_key(workflow_id, run);
        assert_eq!(self.task().await.run_key, run);
        run
    }

    /// The worker of `run` completes its task with `commands`, and gets the next one with that.
    async fn goes_on_with(&self, run: RunKey, commands: Vec<WorkflowCommand>) {
        self.signal(run, signal_request("another-task", self.now()))
            .await
            .unwrap();
        let done = completion(&self.state_of(run).await, commands, self.now());
        let next = self.answer(wants_the_next(done)).await.unwrap();
        assert!(next.workflow_task.is_some());
    }

    /// [`WORKFLOW`] makes the call `command` to [`TARGET`], whose log can't be reached, so that
    /// nobody knows whether the call has arrived. A worker has its next task. After five seconds
    /// the log refuses changes, and after two it can't be back before that.
    async fn with_a_call_in_doubt(command: WorkflowCommand) -> (Self, RunKey) {
        let (server, target) = Self::with_a_target().await;
        assert_ne!(log(WORKFLOW), log(TARGET));
        server.log_down.store(log(TARGET), Ordering::Relaxed);
        server
            .goes_on_with(run_key(WORKFLOW, RUN), vec![command])
            .await;
        server.has_under_way(WORKFLOW, 1).await;
        (server, target)
    }

    fn reaches_all_logs(&self) {
        self.log_down.store(LOGS, Ordering::Relaxed);
    }

    /// Where the history of [`WORKFLOW`] has its first event of this kind.
    async fn place_of(&self, kind: &str) -> usize {
        let kinds = self.kinds().await;
        let found = kinds.iter().position(|it| it == kind);
        found.unwrap_or_else(|| panic!("there is no {kind}: {kinds:?}"))
    }
}

/// Who closes [`WORKFLOW`] in a test.
#[derive(Clone, Copy, Debug)]
enum By {
    Client,
    /// The worker's completion is too large to be sent.
    FailedTask,
    /// A command of its completion is over a limit. Only the kernel knows that this ends the run.
    Command,
}

impl Server {
    /// [`WORKFLOW`] is to be closed, whoever waits for that.
    async fn is_closed_by(&self, by: By) -> JoinHandle<Result<()>> {
        let run = run_key(WORKFLOW, RUN);
        let (fast, now) = (self.fast.clone(), self.now());
        let terminate = self.terminate_request("terminate");
        let token = token(&self.run().await);
        let completion = self.completion_over_a_limit().await;
        tokio::spawn(async move {
            match by {
                By::Client => fast.terminate(run, terminate).await.map(drop),
                By::FailedTask => {
                    let too_large = WorkflowTaskFailedCause::GrpcMessageTooLarge;
                    let request = request("fail", now);
                    fast.fail_workflow_task(token, too_large, None, worker(), request)
                        .await
                }
                By::Command => {
                    let (none, answers) = (CompletionDeployment::None, QueryAnswers::new());
                    let refused = fast.complete_workflow_task(completion, none, None, answers);
                    let error = refused.await.unwrap_err();
                    match error.is::<InvalidWorkflowCommand>() {
                        true => Ok(()),
                        false => Err(error),
                    }
                }
            }
        })
    }
}

// Whoever closes the run waits for the call.
#[tokio::test(start_paused = true)]
async fn a_workflow_closes_only_once_its_history_says_how_its_calls_went() {
    for (command, arrives, recorded) in calls() {
        for by in [By::Client, By::FailedTask, By::Command] {
            let (server, target) = Server::with_a_call_in_doubt(command.clone()).await;
            let closes = server.is_closed_by(by).await;
            time_passes(Duration::from_secs(1)).await;
            assert_eq!(server.status().await, ExecutionStatus::Running);
            server.reaches_all_logs();
            closes.await.unwrap().unwrap();
            assert_eq!(server.count_of(target, arrives).await, 1);
            let recorded = server.place_of(recorded).await;
            assert!(recorded < server.place_of("WorkflowExecutionTerminated").await);
        }
    }
}

// The log of the call takes nothing, so nobody can say how long the wait would be. The clients come
// back, as with a change of that log, and what they have given up never happens.
#[tokio::test(start_paused = true)]
async fn a_close_is_refused_while_its_calls_can_not_come_to_their_end() {
    for (command, arrives, recorded) in calls() {
        for by in [By::Client, By::FailedTask, By::Command] {
            let (server, target) = Server::with_a_call_in_doubt(command.clone()).await;
            let run = run_key(WORKFLOW, RUN);
            time_passes(Duration::from_secs(3)).await;
            let before = server.is_closed_by(by).await;
            time_passes(Duration::from_secs(1)).await;
            assert!(!before.is_finished(), "it can still be over soon");
            for closes in [before, server.is_closed_by(by).await] {
                let refused = timeout(Duration::from_secs(2), closes).await;
                asks_to_try_again(refused.expect("it waits no longer").unwrap());
            }
            let at_once = server.is_closed_by(by).await;
            soon("the refusal", || at_once.is_finished()).await;
            asks_to_try_again(at_once.await.unwrap());
            server.reaches_all_logs();
            server.has(run, recorded).await;
            nothing_follows().await;
            assert_eq!(server.status().await, ExecutionStatus::Running);
            assert_eq!(server.count_of(target, arrives).await, 1);
            let request = server.terminate_request("terminate-again");
            server.terminate(run, request).await.unwrap();
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_close_that_waits_ends_with_its_server() {
    let (server, _) = Server::with_a_call_in_doubt(signal(TARGET, None, false)).await;
    let closes = server.is_closed_by(By::Client).await;
    server.has_under_way(WORKFLOW, 2).await;
    let logs = server.logs().clone();
    let stops = tokio::spawn(async move { logs.shut_down().await });
    soon("the end of the wait", || closes.is_finished()).await;
    asks_to_try_again(closes.await.unwrap());
    stops.await.unwrap();
}

// The target has the call, and the caller's own log can't take that. When it is back, a close comes
// before the next attempt to record it.
#[tokio::test(start_paused = true)]
async fn a_call_that_has_arrived_is_recorded_before_the_run_closes() {
    for (command, arrives, recorded) in calls() {
        let (server, target) = Server::with_a_call_in_doubt(command).await;
        let other = id_that(|id| log(id) == log(WORKFLOW));
        let other = server.with_a_worker(&other, RUN).await;
        server.down.store(true, Ordering::Relaxed);
        let (fast, request) = (server.fast.clone(), signal_request("doubt", server.now()));
        let in_doubt = tokio::spawn(async move { fast.signal(other, request).await });
        time_passes(Duration::from_secs(6)).await;
        server.log_down.store(log(WORKFLOW), Ordering::Relaxed);
        server.down.store(false, Ordering::Relaxed);
        server.has(target, arrives).await;
        time_passes(Duration::from_secs(1)).await;
        server.reaches_all_logs();
        in_doubt.await.unwrap().unwrap();
        let request = server.terminate_request("terminate");
        let run = run_key(WORKFLOW, RUN);
        server.terminate(run, request).await.unwrap();
        let recorded = server.place_of(recorded).await;
        assert!(recorded < server.place_of("WorkflowExecutionTerminated").await);
        assert_eq!(server.count_of(target, arrives).await, 1);
    }
}

// The target has the call, and the log is well, but the store refuses the one record that says so.
// Nobody can say when that ends. So a close doesn't wait for it either.
#[tokio::test(start_paused = true)]
async fn a_close_is_refused_while_the_store_refuses_how_a_call_went() {
    for (command, arrives, recorded) in calls() {
        let (server, target) = Server::with_a_target().await;
        let limited = StartRequest {
            workflow_run_timeout: Some(time::Duration::seconds(15)),
            request: request("limited", server.now()),
            ..start_request("limited", RUN, server.now())
        };
        server.send(limited).await.unwrap();
        let run = run_key("limited", RUN);
        server.takes_time.store(true, Ordering::Relaxed);
        server.complete_run(run, vec![command]).await;
        *server.refused_run.lock().unwrap() = Some(run);
        server.has(target, arrives).await;
        let closes = || {
            let (fast, request) = (server.fast.clone(), server.terminate_request("terminate"));
            tokio::spawn(async move { fast.terminate(run, request).await })
        };
        time_passes(Duration::from_secs(3)).await;
        let before = closes();
        time_passes(Duration::from_secs(1)).await;
        assert!(!before.is_finished(), "it can still be over soon");
        for closes in [before, closes()] {
            let refused = timeout(Duration::from_secs(2), closes).await;
            asks_to_try_again(refused.expect("it waits no longer").unwrap());
        }
        let neighbour = id_that(|id| log(id) == log("limited"));
        let neighbour = start_request(&neighbour, RUN, server.now());
        server.send(neighbour).await.unwrap();
        time_passes(Duration::from_secs(30)).await;
        assert!(server.state_of(run).await.is_open());
        *server.refused_run.lock().unwrap() = None;
        server.has(run, "WorkflowExecutionTimedOut").await;
        nothing_follows().await;
        assert_eq!(server.count_of(target, arrives).await, 1);
        assert_eq!(server.count_of(run, recorded).await, 1);
        let last = [
            recorded,
            "WorkflowTaskScheduled",
            "WorkflowExecutionTimedOut",
        ];
        server.ends_with(run, &last).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_run_times_out_only_once_its_history_says_how_its_calls_went() {
    let (server, target) = Server::with_a_target().await;
    let limited = StartRequest {
        workflow_run_timeout: Some(time::Duration::seconds(4)),
        request: request("limited", server.now()),
        ..start_request("limited", RUN, server.now())
    };
    assert_ne!(log("limited"), log(TARGET));
    server.send(limited).await.unwrap();
    server.log_down.store(log(TARGET), Ordering::Relaxed);
    let run = run_key("limited", RUN);
    server
        .complete_run(run, vec![signal(TARGET, None, false)])
        .await;
    // Long enough for the timeout to be refused as well. It comes again by itself.
    time_passes(Duration::from_secs(20)).await;
    assert!(server.state_of(run).await.is_open());
    server.reaches_all_logs();
    server.has(run, "WorkflowExecutionTimedOut").await;
    assert_eq!(
        server.count_of(target, "WorkflowExecutionSignaled").await,
        1
    );
    let last = [
        "ExternalWorkflowExecutionSignaledV2",
        "WorkflowTaskScheduled",
        "WorkflowExecutionTimedOut",
    ];
    server.ends_with(run, &last).await;
}

impl Server {
    /// [`WORKFLOW`] has a child that `change` has made. Its policy is to terminate that. The child
    /// calls [`TARGET`], whose log can't be reached.
    async fn with_a_child_in_doubt(change: impl FnOnce(&mut WorkflowCommand)) -> (Self, RunKey) {
        let (server, _) = Self::with_a_target().await;
        let asks = vec![start_child(ParentClosePolicy::Terminate, change)];
        server.complete(asks).await;
        let parent = run_key(WORKFLOW, RUN);
        let tasks = [server.task().await, server.task().await];
        let child = tasks.iter().find(|task| task.run_key != parent).unwrap();
        server.log_down.store(log(TARGET), Ordering::Relaxed);
        let calls = vec![signal(TARGET, None, false)];
        server.goes_on_with(child.run_key, calls).await;
        (server, child.run_key)
    }
}

// The child is a caller as well. Its parent's policy closes it.
#[tokio::test(start_paused = true)]
async fn a_child_is_terminated_only_once_its_history_says_how_its_calls_went() {
    let (server, child) = Server::with_a_child_in_doubt(|_| {}).await;
    let request = server.terminate_request("terminate");
    let parent = run_key(WORKFLOW, RUN);
    server.terminate(parent, request).await.unwrap();
    time_passes(Duration::from_secs(3)).await;
    assert!(server.state_of(child).await.is_open());
    server.reaches_all_logs();
    let closes = "WorkflowExecutionTerminated";
    server.has(child, closes).await;
    let kinds = server.kinds_in(child).await;
    let recorded = kinds
        .iter()
        .any(|kind| kind == "ExternalWorkflowExecutionSignaledV2");
    assert!(recorded, "{kinds:?}");
    assert_eq!(kinds.last().unwrap(), closes);
}

// The policy waits behind the timeout, and comes to a run that has closed. It is for the last run
// of the child.
#[tokio::test(start_paused = true)]
async fn a_child_that_goes_on_before_its_parent_can_end_it_is_ended_all_the_same() {
    let tried_again = |command: &mut WorkflowCommand| {
        let WorkflowCommand::StartChildWorkflow {
            workflow_run_timeout,
            retry_policy,
            ..
        } = command
        else {
            unreachable!("{command:?} starts no child");
        };
        *workflow_run_timeout = Some(time::Duration::seconds(2));
        *retry_policy = Some(attempts(2));
    };
    let (server, first) = Server::with_a_child_in_doubt(tried_again).await;
    // The call and the timeout, and then the policy.
    time_passes(Duration::from_secs(3)).await;
    server.has_under_way(CHILD, 2).await;
    let request = server.terminate_request("terminate");
    let parent = run_key(WORKFLOW, RUN);
    server.terminate(parent, request).await.unwrap();
    server.has_under_way(CHILD, 3).await;
    server.reaches_all_logs();
    server.has(first, "WorkflowExecutionTimedOut").await;
    let child = WorkflowId(CHILD.into());
    let second = server.resolve(NAMESPACE_ID, &child, None).await.unwrap();
    let second = second.filter(|second| *second != first).unwrap();
    server.has(second, "WorkflowExecutionTerminated").await;
}

// What the worker didn't know when it decided to close comes first
// (`workflow_task_completed_handler.go:797-831 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_worker_hears_how_its_calls_went_before_it_can_close_the_run() {
    let (server, target) = Server::with_a_call_in_doubt(signal(TARGET, None, false)).await;
    let done = server.completion(vec![complete_workflow()]).await;
    let fast = server.fast.clone();
    let closes = tokio::spawn(async move {
        let deployment = CompletionDeployment::default();
        fast.complete_workflow_task(done, deployment, None, QueryAnswers::new())
            .await
    });
    time_passes(Duration::from_secs(1)).await;
    assert!(!closes.is_finished());
    server.reaches_all_logs();
    closes.await.unwrap().unwrap_err();
    assert_eq!(server.status().await, ExecutionStatus::Running);
    let both = vec![run_key(WORKFLOW, RUN), target];
    server.tasks_go_to(both).await;
    server.complete(vec![complete_workflow()]).await;
    assert_eq!(server.status().await, ExecutionStatus::Completed);
    let recorded = server.place_of("ExternalWorkflowExecutionSignaledV2").await;
    assert!(recorded < server.place_of("WorkflowExecutionCompleted").await);
}

// The caller doesn't wait longer than it wants to, and what it has given up never happens.
#[tokio::test(start_paused = true)]
async fn a_client_that_gives_up_waiting_for_a_call_closes_nothing() {
    for (command, arrives, recorded) in calls() {
        let (server, target) = Server::with_a_call_in_doubt(command).await;
        let run = run_key(WORKFLOW, RUN);
        let request = server.terminate_request("terminate");
        let gives_up = timeout(Duration::from_secs(3), server.terminate(run, request));
        assert!(gives_up.await.is_err(), "the call is in doubt");
        server.reaches_all_logs();
        server.has(run, recorded).await;
        nothing_follows().await;
        assert_eq!(server.status().await, ExecutionStatus::Running);
        assert_eq!(server.count_of(target, arrives).await, 1);
        assert_eq!(server.count_of(run, recorded).await, 1);
        let request = server.terminate_request("terminate-again");
        server.terminate(run, request).await.unwrap();
    }
}

// Otherwise a run that calls others all the time could never close.
#[tokio::test(start_paused = true)]
async fn a_close_that_waits_comes_before_later_calls() {
    let (server, target) = Server::with_a_call_in_doubt(signal(TARGET, None, false)).await;
    let later = id_that(|id| log(id) == log(WORKFLOW));
    let run = run_key(WORKFLOW, RUN);
    let request = server.terminate_request("terminate");
    let fast = server.fast.clone();
    let closes = tokio::spawn(async move { fast.terminate(run, request).await });
    server.has_under_way(WORKFLOW, 2).await;
    let start = start_request(&later, TARGET_RUN, server.now());
    server.send(start).await.unwrap();
    server.complete(vec![signal(&later, None, false)]).await;
    server.has_under_way(WORKFLOW, 3).await;
    let later = run_key(&later, TARGET_RUN);
    let before = server.kinds_in(later).await;
    server.reaches_all_logs();
    closes.await.unwrap().unwrap();
    nothing_follows().await;
    assert_eq!(
        server.count_of(target, "WorkflowExecutionSignaled").await,
        1
    );
    assert_eq!(server.kinds_in(later).await, before);
}

// The call was on its way when its caller closed. It never arrives, also not at a workflow that
// begins after that (`transfer_queue_active_task_executor.go:526-528,664-667 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_call_that_comes_after_the_close_of_its_caller_is_not_made() {
    for (command, ..) in calls() {
        let (answers, names) = watch::channel(true);
        let store = InMemoryFastPathStore::default();
        let server = Server::with(store, clock(), |config| {
            config.namespace_names = Some(Arc::new(SlowNames(names)));
        });
        server.begin().await;
        server.task().await;
        answers.send(false).unwrap();
        server.complete(vec![command]).await;
        looks_for_a_name(&answers).await;
        let request = server.terminate_request("terminate");
        let run = run_key(WORKFLOW, RUN);
        server.terminate(run, request).await.unwrap();
        let start = start_request(TARGET, TARGET_RUN, server.now());
        server.send(start).await.unwrap();
        answers.send(true).unwrap();
        time_passes(Duration::from_secs(60)).await;
        let target = run_key(TARGET, TARGET_RUN);
        let begun = ["WorkflowExecutionStartedV2", "WorkflowTaskScheduled"];
        assert_eq!(server.kinds_in(target).await, begun);
    }
}

// Each needs something of the other one, and a close waits for the calls of its own run. The two
// can be in one log, and can even have the same lock.
#[tokio::test(start_paused = true)]
async fn two_workflows_that_call_each_other_can_close_at_once() {
    let lock = |it: &str| (log(it), residents::place(hash_of(it)));
    let others = [
        id_that(|it| log(it) != log(WORKFLOW)),
        id_that(|it| log(it) == log(WORKFLOW)),
        id_that(|it| lock(it) == lock(WORKFLOW)),
    ];
    for other in others {
        let server = Server::new();
        let one = server.with_a_worker(WORKFLOW, RUN).await;
        let two = server.with_a_worker(&other, RUN).await;
        server.takes_time.store(true, Ordering::Relaxed);
        let calls = |target: &str| vec![signal(target, None, false); 20];
        let there = completion(&server.state_of(one).await, calls(&other), server.now());
        let back = completion(&server.state_of(two).await, calls(WORKFLOW), server.now());
        let (there, back) = tokio::join!(server.answer(there), server.answer(back));
        there.unwrap();
        back.unwrap();
        let ids = [WORKFLOW, &other].map(hash_of);
        let calls = |id: &IdHash| server.logs().residents().under_way(*id) > 0;
        soon("a call on both sides", || ids.iter().all(calls)).await;
        let close = |run| server.terminate(run, server.terminate_request("terminate"));
        let both = async { tokio::join!(close(one), close(two)) };
        let (first, second) = timeout(Duration::from_secs(5), both)
            .await
            .expect("neither waits for the other");
        first.unwrap();
        second.unwrap();
        for run in [one, two] {
            let asked = "SignalExternalWorkflowExecutionInitiated";
            assert_eq!(server.count_of(run, asked).await, 20, "{other}");
        }
    }
}
