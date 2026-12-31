//! Updates, and the speculative tasks that bring them to a worker. Until a worker has accepted an
//! update, only memory knows of it.

use std::collections::HashMap;

use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use tokeira_kernel::{
    HistoryEventKind, WorkflowTaskFailedCause, WorkflowTaskHeartbeat, WorkflowTaskType,
};
use tokeira_runtime::{
    BufferedQueryCleared, InvalidWorkflowCommand, SPECULATIVE_START_TO_CLOSE_TIMEOUT_TOTAL,
    SPECULATIVE_TIMER_TASK_REQUESTS_TOTAL, SPECULATIVE_WFT_COMMITS_TOTAL,
    SPECULATIVE_WFT_ROLLBACKS_TOTAL, UPDATE_WORKFLOW_TASK_FAILED, UPDATE_WORKFLOW_TASK_FAILING,
    UpdateAbortedByClosingWorkflow, UpdateAbortedByServer, UpdateLifecycleError,
    UpdateLifecycleSnapshot, UpdateLifecycleStage, UpdateOutcome, UpdateWaitPolicy,
    WorkflowClosing, WorkflowNotReady, retry::ActivityFailure,
};
use tokeira_types::Uuid;

use super::*;
use crate::{
    testing::workflows::{
        accept, complete_workflow, payload, reject, respond, schedule_activity, set, token,
    },
    workflow::FailOutcome,
};

type Waiting = JoinHandle<Result<UpdateLifecycleSnapshot>>;

/// A command that no server can carry out.
fn cancel_a_timer_that_never_was() -> WorkflowCommand {
    let timer_id = "never-started".into();
    WorkflowCommand::CancelTimer { timer_id }
}

pub(super) fn is_done(snapshot: &UpdateLifecycleSnapshot, with: &str) -> bool {
    snapshot.stage == UpdateLifecycleStage::Completed
        && matches!(
            &snapshot.outcome,
            Some(UpdateOutcome::Completed { result, .. }) if *result == payloads(with)
        )
}

impl Server {
    /// An update that waits until it is done, or for a minute.
    pub(super) fn update_call(&self, update_id: &str) -> UpdateCall {
        UpdateCall {
            update: set(update_id),
            request: request(update_id, self.now()),
            request_bytes: 64,
            callbacks_without_request_id: false,
            policy: UpdateWaitPolicy::Completed,
            timeout: Duration::from_secs(60),
        }
    }

    /// Send [`WORKFLOW`] an update, and let that go as far as it can without a worker.
    async fn sends(&self, call: UpdateCall) -> Waiting {
        let fast = self.fast.clone();
        let sent = tokio::spawn(async move { fast.update(run_key(WORKFLOW, RUN), call).await });
        turns().await;
        sent
    }

    pub(super) async fn updates(&self, update_id: &str) -> Waiting {
        self.sends(self.update_call(update_id)).await
    }

    /// Ask how far an update of [`WORKFLOW`] is, and wait for more.
    async fn asks_for(&self, update_id: &str, policy: UpdateWaitPolicy) -> Waiting {
        let (fast, update_id) = (self.fast.clone(), update_id.to_owned());
        let (run, wait) = (run_key(WORKFLOW, RUN), Duration::from_secs(60));
        let asked =
            tokio::spawn(async move { fast.wait_for_update(run, &update_id, policy, wait).await });
        turns().await;
        asked
    }

    /// The updates that the worker of the task that runs now gets with it.
    pub(super) async fn updates_of_the_task(&self) -> Vec<String> {
        let updates = self.updates_of_task(&token(&self.run().await)).await;
        let updates = updates.unwrap().into_iter();
        updates.map(|update| update.update_id).collect()
    }

    /// The updates that the next workflow task has.
    pub(super) async fn next_updates(&self) -> Vec<String> {
        self.task().await;
        self.updates_of_the_task().await
    }

    /// The worker accepts the update `update_id`. The edge puts its request in.
    pub(super) async fn accept(&self, update_id: &str) -> WorkflowCommand {
        let own = self.update_info(run_key(WORKFLOW, RUN), update_id);
        let request = own.unwrap_or_else(|| set(update_id));
        accept(request, self.run().await.last_event_id)
    }

    /// The worker does what the updates `update_ids` ask for, and completes its task with that.
    pub(super) async fn does(&self, update_ids: &[&str]) {
        let mut commands = Vec::new();
        for update_id in update_ids {
            commands.push(self.accept(update_id).await);
            commands.push(respond(update_id, "done"));
        }
        self.complete(commands).await;
    }

    /// The worker needs more time for its task.
    pub(super) async fn more_time(&self) -> WorkflowTaskCompletedRequest {
        WorkflowTaskCompletedRequest {
            force_new_workflow_task: true,
            heartbeat: WorkflowTaskHeartbeat {
                wire_empty: true,
                ..Default::default()
            },
            ..self.completion(Vec::new()).await
        }
    }

    async fn task_type(&self) -> Option<WorkflowTaskType> {
        self.run()
            .await
            .pending_workflow_task
            .map(|it| it.task_type)
    }
}

// Who waits for the acceptance alone is told the outcome too, if one completion has both
// (`WaitLifecycleStage`, `update/update.go:204-219 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn an_update_is_accepted_and_done_on_a_speculative_task() {
    let server = Server::new();
    server.begin_and_wait().await;
    let waits = [
        UpdateWaitPolicy::Completed,
        UpdateWaitPolicy::Accepted,
        UpdateWaitPolicy::Admitted,
    ];
    let mut sent = Vec::new();
    for (n, policy) in waits.into_iter().enumerate() {
        let call = server.update_call(&format!("u{n}"));
        sent.push(server.sends(UpdateCall { policy, ..call }).await);
    }
    let admitted = sent.pop().unwrap().await.unwrap().unwrap();
    assert_eq!(admitted.stage, UpdateLifecycleStage::Admitted);
    assert_eq!(admitted.update_name, "set");

    assert_eq!(server.next_updates().await, ["u0", "u1", "u2"]);
    let speculative = Some(WorkflowTaskType::Speculative);
    assert_eq!(server.task_type().await, speculative);
    server.does(&["u0", "u1", "u2"]).await;
    for update in sent {
        let update = update.await.unwrap().unwrap();
        assert!(is_done(&update, "done"), "{update:?}");
    }
    let events = server.kinds().await;
    assert_eq!(events.last().unwrap(), "WorkflowExecutionUpdateCompletedV3");
}

// v1.32.0 gives the next task what has come meanwhile, also in the answer to the completion.
#[tokio::test(start_paused = true)]
async fn an_update_that_comes_during_a_task_goes_with_the_next_one() {
    let server = Server::new();
    server.begin().await;
    server.task().await;
    let update = server.updates("u1").await;
    let completion = wants_the_next(server.completion(Vec::new()).await);
    let answer = server.answer(completion).await.unwrap();
    let task = answer.workflow_task.expect("it has started");
    let speculative = Some(WorkflowTaskType::Speculative);
    assert_eq!(server.task_type().await, speculative);
    let updates = server.updates_of_task(&task.token).await.unwrap();
    assert_eq!(updates, [set("u1")]);
    server.does(&["u1"]).await;
    let update = update.await.unwrap().unwrap();
    assert!(is_done(&update, "done"), "{update:?}");
    // The answer to a task that has ended comes too late for any update.
    let _another = server.updates("u2").await;
    server.task().await;
    assert!(
        server
            .updates_of_task(&task.token)
            .await
            .unwrap()
            .is_empty()
    );
}

// v1.32.0 chooses what a task carries while it starts it and has the run
// (`recordworkflowtaskstarted/api.go:220-232, 452-460`,
// `respondworkflowtaskcompleted/api.go:784-792 @ v1.32.0`). So it makes no difference when the
// answer for the worker is put together.
#[tokio::test(start_paused = true)]
async fn an_update_that_comes_after_the_start_of_a_task_never_goes_with_it() {
    for inline in [false, true] {
        let server = Server::new();
        server.begin().await;
        let mut task = server.task().await;
        if inline {
            let more = wants_the_next(server.more_time().await);
            task = server.answer(more).await.unwrap().workflow_task.unwrap();
        }
        let update = server.updates("u1").await;
        let carried = server.updates_of_task(&task.token).await.unwrap();
        assert_eq!(carried, [], "inline {inline}");
        // The worker hasn't seen the update, so it hasn't ignored it either.
        server.complete(Vec::new()).await;
        assert_eq!(server.next_updates().await, ["u1"], "inline {inline}");
        server.does(&["u1"]).await;
        let update = update.await.unwrap().unwrap();
        assert!(is_done(&update, "done"), "{update:?}");
    }
}

// `TestSpeculativeWorkflowTask_Heartbeat`; `update.go:551-592`,
// `recordworkflowtaskstarted/api.go:452-457 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn a_heartbeat_leaves_an_update_with_its_worker_until_another_poll() {
    let server = Server::new();
    server.begin_and_wait().await;
    let update = server.updates("u1").await;
    assert_eq!(server.next_updates().await, ["u1"]);
    let heartbeat = wants_the_next(server.more_time().await);
    let answer = server.answer(heartbeat).await.unwrap();
    assert!(answer.workflow_task.is_some());
    assert!(server.updates_of_the_task().await.is_empty());
    // This one doesn't ask for the next task, so somebody has to poll for it.
    server.answer(server.more_time().await).await.unwrap();
    assert_eq!(server.next_updates().await, ["u1"]);
    server.complete(vec![reject("u1")]).await;
    let update = update.await.unwrap().unwrap();
    let refused = UpdateOutcome::Rejected {
        accepted_event_id: 0,
        failure: payload("refused"),
    };
    assert_eq!(update.outcome, Some(refused));
}

// `skipWorkflowTaskCompletedEvent`, `workflow_task_state_machine.go:687-760 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn an_update_that_is_rejected_or_ignored_leaves_no_trace() {
    let server = Server::new();
    server.begin_and_wait().await;
    let before = server.kinds().await;
    for (update_id, answer) in [("u1", Some(reject("u1"))), ("u2", None)] {
        let update = server.updates(update_id).await;
        assert_eq!(server.next_updates().await, [update_id]);
        let ignored = answer.is_none();
        server.complete(answer.into_iter().collect()).await;
        let update = update.await.unwrap().unwrap();
        assert_eq!(update.stage, UpdateLifecycleStage::Completed);
        assert_eq!(
            update.outcome == Some(UpdateOutcome::RejectedUnprocessed),
            ignored
        );
        assert_eq!(server.kinds().await, before);
        let run = server.run().await;
        assert!(run.pending_workflow_task.is_none());
        assert!(run.admitted_updates.is_empty());
        let again = server.asks_for(update_id, UpdateWaitPolicy::Completed);
        let error = again.await.await.unwrap().unwrap_err();
        assert!(error.is::<UpdateLifecycleError>(), "{error:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn an_update_sent_twice_is_made_once() {
    let server = Server::new();
    server.begin_and_wait().await;
    let first = server.updates("u1").await;
    let mut others = vec![server.updates("u1").await];
    assert_eq!(server.next_updates().await, ["u1"]);
    others.push(server.updates("u1").await);
    others.push(server.asks_for("u1", UpdateWaitPolicy::Completed).await);
    let accept = server.accept("u1").await;
    server.complete(vec![accept]).await;
    others.push(server.updates("u1").await);
    let accepted = server.asks_for("u1", UpdateWaitPolicy::Accepted).await;
    let accepted = accepted.await.unwrap().unwrap();
    assert_eq!(accepted.stage, UpdateLifecycleStage::Accepted);

    server.nudge("nudge").await;
    assert!(server.next_updates().await.is_empty());
    server.complete(vec![respond("u1", "once")]).await;
    others.push(server.updates("u1").await);
    others.push(first);
    for update in others {
        let update = update.await.unwrap().unwrap();
        assert!(is_done(&update, "once"), "{update:?}");
    }
    let events = server.kinds().await;
    let accepted = |it: &&String| it.starts_with("WorkflowExecutionUpdateAccepted");
    assert_eq!(events.iter().filter(accepted).count(), 1);
}

/// The client is told that it can send its call again.
pub(super) fn asks_to_try_again<T: fmt::Debug>(answer: Result<T>) {
    let error = answer.unwrap_err();
    let status = error.downcast_ref::<tonic::Status>();
    let code = status.map(tonic::Status::code);
    assert_eq!(code, Some(tonic::Code::Unavailable), "{error:?}");
}

// Nobody knows whether the store has the update, so nobody may say that it was admitted. The client
// asks again, and then meets its own update.
#[tokio::test(start_paused = true)]
async fn a_call_ends_in_time_although_its_update_is_in_doubt() {
    let server = Server::new();
    server.begin_and_wait().await;
    server.down.store(true, Ordering::Relaxed);
    let (began, second) = (Instant::now(), Duration::from_secs(1));
    let call = |id| UpdateCall {
        timeout: second,
        ..server.update_call(id)
    };
    let run = run_key(WORKFLOW, RUN);
    let (first, second_one) = tokio::join!(
        async { (server.update(run, call("u1")).await, began.elapsed()) },
        // It waits for the workflow, which the first one has.
        async { (server.update(run, call("u2")).await, began.elapsed()) },
    );
    for (answer, after) in [first, second_one] {
        asks_to_try_again(answer);
        assert_eq!(after, second);
    }
    server.down.store(false, Ordering::Relaxed);
    let again = server.updates("u1").await;
    // The writer tries again after a pause.
    task_of(server.poll_at(QUEUE, Duration::from_secs(5)).await);
    assert_eq!(server.updates_of_the_task().await, ["u1"]);
    let accept = server.accept("u1").await;
    server.complete(vec![accept, respond("u1", "done")]).await;
    assert!(is_done(&again.await.unwrap().unwrap(), "done"));
}

// How far the update is by then is the answer, and not an error (`update/update.go:244-255 @
// v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_call_is_answered_when_its_time_is_over() {
    let server = Server::new();
    server.begin_and_wait().await;
    let began = Instant::now();
    let update = server.updates("u1").await.await.unwrap().unwrap();
    assert_eq!(update.stage, UpdateLifecycleStage::Admitted);
    assert_eq!(began.elapsed(), Duration::from_secs(60));
    assert_eq!(server.next_updates().await, ["u1"]);
    let update = server.updates("u1").await;
    let accept = server.accept("u1").await;
    server.complete(vec![accept]).await;
    let update = update.await.unwrap().unwrap();
    assert_eq!(update.stage, UpdateLifecycleStage::Accepted);
}

// The task is repeated, and the updates aren't, or their answers would fail one task after the
// other. A client whose update no worker has seen is told to send it again, and the update of one
// that has gone is lost (`respondworkflowtaskcompleted/api.go:487-515, 776-779, 1114-1127`,
// `abort_reason.go:86-103`, `update.go:234-240 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_task_that_the_server_fails_takes_the_updates_with_it() {
    let server = Server::new();
    server.begin_and_wait().await;
    let accepted = server.updates("accepted").await;
    assert_eq!(server.next_updates().await, ["accepted"]);
    let accept = server.accept("accepted").await;
    server.complete(vec![accept]).await;
    let sent = server.updates("sent").await;
    assert_eq!(server.next_updates().await, ["sent"]);
    let new = server.updates("new").await;
    let gone = server.updates("gone").await;
    gone.abort();
    assert!(gone.await.unwrap_err().is_cancelled());
    let error = server.try_complete(vec![cancel_a_timer_that_never_was()]);
    let error = error.await.unwrap_err();
    assert!(error.is::<InvalidWorkflowCommand>(), "{error:?}");
    let error = sent.await.unwrap().unwrap_err();
    let failed = error.downcast_ref::<WorkflowNotReady>().unwrap();
    assert_eq!(failed.message, UPDATE_WORKFLOW_TASK_FAILED);
    let error = new.await.unwrap().unwrap_err();
    assert!(error.is::<UpdateAbortedByServer>(), "{error:?}");
    assert!(server.run().await.admitted_updates.is_empty());
    // The speculative task is written because it has failed.
    let events = [
        "WorkflowTaskScheduled",
        "WorkflowTaskStarted",
        "WorkflowTaskFailed",
    ];
    let kinds = server.kinds().await;
    assert_eq!(kinds[kinds.len() - 3..], events);

    // Either can be sent again.
    let again = [server.updates("new").await, server.updates("sent").await];
    assert_eq!(server.next_updates().await, ["new", "sent"]);
    server.does(&["new", "sent"]).await;
    for update in again {
        let update = update.await.unwrap().unwrap();
        assert!(is_done(&update, "done"), "{update:?}");
    }
    let update = accepted.await.unwrap().unwrap();
    assert_eq!(update.stage, UpdateLifecycleStage::Accepted);
}

// The run knows an accepted update whatever fails after it. But v1.32.0 throws its copy of the run
// away then, and whoever waits with it. They hear how far the update is, and ask again
// (`respondworkflowtaskcompleted/api.go:511-516, 1114-1124`, `workflow/context.go:145-157`,
// `abort_reason.go:36-44`, `update.go:173-219 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn who_waits_for_an_accepted_update_asks_again_after_a_failure() {
    let server = Server::new();
    server.begin_and_wait().await;
    let mut waits = server.updates("u1").await;
    assert_eq!(server.next_updates().await, ["u1"]);
    let accept = server.accept("u1").await;
    server.complete(vec![accept]).await;
    server.nudge("nudge").await;
    // The second failure isn't in history. The worker keeps its task until that times out.
    for attempt in [1, 2] {
        assert_eq!(server.task().await.token.attempt, attempt);
        let error = server.try_complete(vec![cancel_a_timer_that_never_was()]);
        error.await.unwrap_err();
        turns().await;
        assert!(waits.is_finished(), "{attempt}");
        let update = waits.await.unwrap().unwrap();
        assert_eq!(update.stage, UpdateLifecycleStage::Accepted, "{attempt}");
        waits = server.asks_for("u1", UpdateWaitPolicy::Completed).await;
    }
    server.task_after_its_timeout().await;
    server.complete(vec![respond("u1", "done")]).await;
    let update = waits.await.unwrap().unwrap();
    assert!(is_done(&update, "done"), "{update:?}");
}

// The worker says itself that its task has failed, and v1.32.0 sends the updates again then
// (`abort_reason.go:86-88 @ v1.32.0`). After a few such failures a run takes no new update
// (`updateworkflow/api.go:131-146 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_task_that_its_worker_fails_leaves_its_updates_to_the_next_one() {
    let server = Server::new();
    server.begin_and_wait().await;
    let update = server.updates("u1").await;
    for _ in 0..3 {
        let task = task_of(server.poll_at(QUEUE, Duration::from_secs(30)).await);
        assert_eq!(server.updates_of_the_task().await, ["u1"]);
        let failed = server.fail_workflow_task(
            task.token,
            WorkflowTaskFailedCause::NonDeterminismError,
            None,
            worker(),
            request("fail", server.now()),
        );
        failed.await.unwrap();
    }
    let error = server.updates("u2").await.await.unwrap().unwrap_err();
    let failing = error.downcast_ref::<WorkflowNotReady>().unwrap();
    assert_eq!(failing.message, UPDATE_WORKFLOW_TASK_FAILING);
    server
        .poll_at(QUEUE, Duration::from_secs(30))
        .await
        .unwrap();
    server.does(&["u1"]).await;
    let update = update.await.unwrap().unwrap();
    assert!(is_done(&update, "done"), "{update:?}");
}

// `updateworkflow/api.go:148-155 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn a_run_that_is_about_to_close_takes_no_update() {
    let server = Server::new();
    server.begin().await;
    server.task().await;
    server.nudge("signal").await;
    let closes = async || server.try_complete(vec![complete_workflow()]).await;
    closes().await.unwrap_err();
    server.task().await;
    let error = server.updates("u1").await.await.unwrap().unwrap_err();
    assert!(error.is::<WorkflowClosing>(), "{error:?}");
    closes().await.unwrap();
    let error = server.updates("u1").await.await.unwrap().unwrap_err();
    assert!(is_closed(&error, ExecutionStatus::Completed), "{error:?}");
}

// However a run closes, those who wait hear of it at once. An update that a worker has accepted
// has a failure for its outcome then, and any other isn't one (`abort_reason.go:49-68 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_close_ends_every_update_of_the_run() {
    for how in ["terminated", "timed out", "completed"] {
        let server = Server::new();
        let start = StartRequest {
            workflow_run_timeout: Some(time::Duration::seconds(20)),
            ..server.start_request()
        };
        server.send(start).await.unwrap();
        server.task().await;
        server.complete(Vec::new()).await;
        let accepted = server.updates("accepted").await;
        assert_eq!(server.next_updates().await, ["accepted"]);
        let accept = server.accept("accepted").await;
        server.complete(vec![accept]).await;
        let sent = server.updates("sent").await;
        assert_eq!(server.next_updates().await, ["sent"]);
        let new = server.updates("new").await;
        match how {
            "terminated" => {
                let terminate = server.terminate_request("terminate");
                let run = run_key(WORKFLOW, RUN);
                server.terminate(run, terminate).await.unwrap();
            }
            "completed" => {
                // The worker has something to say to an update only after it has closed the run.
                let late = server.accept("sent").await;
                server.complete(vec![complete_workflow(), late]).await;
            }
            _ => {}
        }
        let update = accepted.await.unwrap().unwrap();
        let closed = Some(UpdateOutcome::AcceptedRunClosed);
        assert_eq!(update.outcome, closed, "{how}");
        for update in [sent, new] {
            let error = update.await.unwrap().unwrap_err();
            assert!(error.is::<UpdateAbortedByClosingWorkflow>(), "{error:?}");
        }
        assert!(!server.status().await.is_open(), "{how}");
        // Who asks later hears the same.
        let update = server.updates("accepted").await.await.unwrap().unwrap();
        assert_eq!(update.outcome, closed, "{how}");
    }
}

// v1.32.0 has an update that no worker has accepted only in memory, and the speculative task for
// it as well (`NewRegistry`, `update/registry.go:189-215 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_restart_forgets_the_updates_that_no_worker_has_accepted() {
    let server = Server::new();
    server.begin_and_wait().await;
    let events = server.kinds().await;
    let lost = server.updates("u1").await;
    assert_eq!(server.next_updates().await, ["u1"]);
    let late = server.completion(vec![respond("u1", "late")]).await;
    let server = server.restarted().await;
    let error = lost.await.unwrap().unwrap_err();
    assert!(error.is::<UpdateAbortedByServer>(), "{error:?}");
    assert!(server.run().await.admitted_updates.is_empty());
    // The worker still has the task, and answers something that nobody knows any more.
    let error = server.answer(late).await.unwrap_err();
    let gone = |by: &Reject| matches!(by, Reject::NoPendingWorkflowTask);
    assert!(is_rejected(&error, gone), "{error:?}");
    assert!(server.run().await.pending_workflow_task.is_none());
    assert_eq!(server.kinds().await, events);

    let again = server.updates("u1").await;
    assert_eq!(server.next_updates().await, ["u1"]);
    server.does(&["u1"]).await;
    let update = again.await.unwrap().unwrap();
    assert!(is_done(&update, "done"), "{update:?}");
}

// The speculative task goes with the update, also if a worker has started it: its start isn't
// stored, and neither is its timeout (`recordworkflowtaskstarted/api.go:180-191`,
// `task_generator.go:527-544 @ v1.32.0`). A completion of it finds no task, whatever it says.
#[tokio::test(start_paused = true)]
async fn a_restart_forgets_a_speculative_task_that_a_worker_has() {
    let server = Server::new();
    server.begin_and_wait().await;
    let events = server.kinds().await;
    drop(server.updates("u1").await);
    assert_eq!(server.next_updates().await, ["u1"]);
    let late = server.completion(Vec::new()).await;
    let server = server.restarted().await;
    let polled = server.poll_at(QUEUE, Duration::from_secs(60)).await;
    assert!(polled.is_none(), "{polled:?}");
    assert_eq!(server.kinds().await, events);
    let error = server.answer(late).await.unwrap_err();
    let gone = |by: &Reject| matches!(by, Reject::NoPendingWorkflowTask);
    assert!(is_rejected(&error, gone), "{error:?}");
    assert_eq!(server.kinds().await, events);
}

// Any other change of the run makes the speculative task a normal one, which is stored
// (`closeTransactionHandleSpeculativeWorkflowTask`, `mutable_state_impl.go:7832-7844 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_restart_keeps_a_speculative_task_that_a_signal_has_made_a_normal_one() {
    let server = Server::new();
    server.begin_and_wait().await;
    drop(server.updates("u1").await);
    assert_eq!(server.next_updates().await, ["u1"]);
    server.nudge("nudge").await;
    let late = server.completion(Vec::new()).await;
    let server = server.restarted().await;
    server.answer(late).await.unwrap();
    server.task().await;
    let events = server.kinds().await;
    let since = [
        "WorkflowTaskScheduled",
        "WorkflowTaskStarted",
        "WorkflowTaskCompleted",
        "WorkflowExecutionSignaled",
        "WorkflowTaskScheduled",
        "WorkflowTaskStarted",
    ];
    assert_eq!(events[events.len() - since.len()..], since);
}

/// [`WORKFLOW`] waits for an activity, which a worker has. It says every ten seconds that it is
/// still there, and has done so after three. Six more have passed since then.
async fn with_a_running_activity() -> (Server, Attempt) {
    let server = Server::new();
    server.begin().await;
    server.task().await;
    let mut command = schedule_activity();
    if let WorkflowCommand::ScheduleActivity {
        heartbeat_timeout, ..
    } = &mut command
    {
        *heartbeat_timeout = Some(time::Duration::seconds(10));
    }
    server.complete(vec![command]).await;
    let token = server.activity_task().await.unwrap().token;
    let attempt = Attempt::Token(token);
    time_passes(Duration::from_secs(3)).await;
    let beat = server.record_heartbeat(attempt.clone(), None, None).await;
    beat.unwrap();
    time_passes(Duration::from_secs(6)).await;
    (server, attempt)
}

/// The attempt `attempt` has failed, and the next one comes after a second.
async fn fails(server: &Server, attempt: Attempt) {
    let (failure, request) = (payload("boom"), request("fail", server.now()));
    let failed = server.fail_activity(
        attempt,
        failure,
        ActivityFailure::default(),
        None,
        None,
        request,
    );
    let failed = failed.await.unwrap();
    assert!(matches!(failed, FailOutcome::Retrying { .. }), "{failed:?}");
}

impl Server {
    /// The request ID with which the last workflow task of [`WORKFLOW`] was started.
    async fn request_of_the_last_start(&self) -> String {
        let run = run_key(WORKFLOW, RUN);
        let history = self.history(run, 0, usize::MAX).await.unwrap();
        let request = history.into_iter().rev().find_map(|(event, _)| {
            let HistoryEventKind::WorkflowTaskStarted { request_id, .. } = event.kind else {
                return None;
            };
            Some(request_id)
        });
        request.unwrap()
    }
}

// Of a heartbeat, a retry and a deadline that moves nothing is in history. They are stored all the
// same, and the task with them (`closeTransactionHandleSpeculativeWorkflowTask`,
// `mutable_state_impl.go:7832-7844`, `timer_queue_active_task_executor.go:233-278 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn whatever_is_stored_of_a_run_keeps_its_speculative_task() {
    for started in [false, true] {
        for what in ["heartbeat", "retry", "deadline", "signal"] {
            let (server, attempt) = with_a_running_activity().await;
            let run = run_key(WORKFLOW, RUN);
            drop(server.updates("u1").await);
            if started {
                assert_eq!(server.next_updates().await, ["u1"]);
            }
            let speculative = Some(WorkflowTaskType::Speculative);
            assert_eq!(server.task_type().await, speculative);
            let events = server.kinds().await;
            let last = i64::try_from(events.len()).unwrap();
            let mut reader = server.waits.receiver(run, last).await;
            match what {
                "heartbeat" => {
                    let beat = server.record_heartbeat(attempt, None, None).await;
                    beat.unwrap();
                }
                "retry" => fails(&server, attempt).await,
                // It comes after a second.
                "deadline" => {
                    let comes = timeout(Duration::from_secs(5), reader.changed()).await;
                    comes.expect("nobody hears of the deadline").unwrap();
                }
                _ => server.nudge("nudge").await,
            }
            let stored = server.kinds().await;
            let mut since = vec!["WorkflowTaskScheduled"];
            since.extend(started.then_some("WorkflowTaskStarted"));
            since.extend((what == "signal" && !started).then_some("WorkflowExecutionSignaled"));
            assert_eq!(stored[events.len()..], since, "{what} {started}");
            let read = i64::try_from(stored.len()).unwrap();
            assert_eq!(*reader.borrow(), read, "{what} {started}");
            let normal = Some(WorkflowTaskType::Normal);
            assert_eq!(server.task_type().await, normal, "{what} {started}");

            let before = server.run().await.pending_workflow_task;
            let request = server.request_of_the_last_start().await;
            let server = server.restarted().await;
            if started {
                let after = server.run().await.pending_workflow_task;
                assert_eq!(after, before, "{what}");
                assert!(Uuid::parse_str(&request).is_ok(), "{what} {request}");
                assert_eq!(server.request_of_the_last_start().await, request);
            } else {
                server.task().await;
            }
            server.complete(Vec::new()).await;
        }
    }
}

// v1.32.0 does these in memory only, or not to the run at all (`updateworkflow/api.go:178-228`,
// `recordworkflowtaskstarted/api.go:180-191`, `timer_queue_active_task_executor.go:527-643 @
// v1.32.0`).
#[tokio::test(start_paused = true)]
async fn what_is_not_stored_leaves_a_speculative_task_as_it_is() {
    let (server, attempt) = with_a_running_activity().await;
    fails(&server, attempt).await;
    let events = server.kinds().await;
    let _first = server.updates("u1").await;
    let _second = server.updates("u2").await;
    // The next attempt goes into its queue.
    sleep(Duration::from_secs(1)).await;
    server.hands_out(QUEUE, TaskKind::Activity, 1).await;
    assert_eq!(server.next_updates().await, ["u1", "u2"]);
    let _third = server.updates("u3").await;
    let speculative = Some(WorkflowTaskType::Speculative);
    assert_eq!(server.task_type().await, speculative);
    assert_eq!(server.kinds().await, events);
}

#[tokio::test(start_paused = true)]
async fn an_accepted_update_is_waited_for_across_a_restart() {
    let server = Server::new();
    server.begin_and_wait().await;
    let waits = server.updates("u1").await;
    assert_eq!(server.next_updates().await, ["u1"]);
    let accept = server.accept("u1").await;
    server.complete(vec![accept]).await;
    let server = server.restarted().await;
    // The server that stops says how far the update is, so its client asks the next one.
    let update = waits.await.unwrap().unwrap();
    assert_eq!(update.stage, UpdateLifecycleStage::Accepted);
    let waits = [
        server.updates("u1").await,
        server.asks_for("u1", UpdateWaitPolicy::Completed).await,
    ];
    server.nudge("nudge").await;
    assert!(server.next_updates().await.is_empty());
    let calls = server.calls.load(Ordering::Relaxed);
    server.complete(vec![respond("u1", "after all")]).await;
    for update in waits {
        let update = update.await.unwrap().unwrap();
        assert!(is_done(&update, "after all"), "{update:?}");
    }
    // They were told, and nobody had to look for it.
    assert_eq!(server.calls.load(Ordering::Relaxed), calls + 1);
}

#[tokio::test(start_paused = true)]
async fn what_is_known_of_an_update_is_answered_while_the_store_is_away() {
    let server = Server::new();
    server.begin_and_wait().await;
    let update = server.updates("u1").await;
    assert_eq!(server.next_updates().await, ["u1"]);
    server.does(&["u1"]).await;
    update.await.unwrap().unwrap();
    server.down.store(true, Ordering::Relaxed);
    let new = server.updates("u2").await;
    let began = Instant::now();
    let asked = server.asks_for("u1", UpdateWaitPolicy::Completed).await;
    let update = asked.await.unwrap().unwrap();
    assert!(is_done(&update, "done"), "{update:?}");
    assert_eq!(began.elapsed(), Duration::ZERO);
    // Nobody knows of the other one before it is durable.
    let asked = server.asks_for("u2", UpdateWaitPolicy::Admitted).await;
    asked.await.unwrap().unwrap_err();
    assert!(server.poll().await.is_none());
    server.down.store(false, Ordering::Relaxed);
    let task = server.poll_at(QUEUE, Duration::from_secs(10)).await;
    task_of(task);
    assert_eq!(server.updates_of_the_task().await, ["u2"]);
    server.does(&["u2"]).await;
    let update = new.await.unwrap().unwrap();
    assert!(is_done(&update, "done"), "{update:?}");
}

// The worker that hears the refusal drops the run from its cache. v1.32.0 reads the run again to end
// its stickiness, and so loses what it has only in memory
// (`respondworkflowtaskcompleted/api.go:163-197, 1159-1177`, `workflow/context.go:145-157 @
// v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_refused_completion_of_a_speculative_task_ends_the_stickiness() {
    for only_looks in [false, true] {
        let server = Server::new();
        server.begin().await;
        server.task().await;
        let sticky_and_goes_on = async |commands| WorkflowTaskCompletedRequest {
            sticky: Some(sticky(Duration::from_secs(10))),
            ..wants_the_next(server.completion(commands).await)
        };
        let accepted = server.updates("accepted").await;
        let completion = sticky_and_goes_on(Vec::new()).await;
        server.answer(completion).await.unwrap();
        let sent = server.updates("u1").await;
        let accept = server.accept("accepted").await;
        let completion = sticky_and_goes_on(vec![accept]).await;
        server.answer(completion).await.unwrap();
        assert_eq!(server.updates_of_the_task().await, ["u1"]);
        let speculative = Some(WorkflowTaskType::Speculative);
        assert_eq!(server.task_type().await, speculative);
        assert!(server.is_sticky().await);
        let new = server.updates("u2").await;
        let asked = server.ask().await;

        let mut late = server.completion(Vec::new()).await;
        late.token.attempt += 1;
        if only_looks {
            let deployment = CompletionDeployment::None;
            server
                .reject_paginated_workflow_task(late, "fast", deployment)
                .await;
        } else {
            server.answer(late).await.unwrap_err();
        }
        assert!(!server.is_sticky().await);
        turns().await;
        assert!(accepted.is_finished() && sent.is_finished() && new.is_finished());
        let update = accepted.await.unwrap().unwrap();
        assert_eq!(update.stage, UpdateLifecycleStage::Accepted);
        for update in [sent, new] {
            let error = update.await.unwrap().unwrap_err();
            assert!(error.is::<UpdateAbortedByServer>(), "{error:?}");
        }
        assert!(asked.is_finished());
        let error = asked.await.unwrap().unwrap_err();
        assert!(error.is::<BufferedQueryCleared>(), "{error:?}");

        // So whoever sends an update again needn't wait until the old task has timed out.
        assert_eq!(server.task_type().await, None);
        let again = server.updates("u1").await;
        assert_eq!(server.next_updates().await, ["u1"]);
        server.does(&["u1"]).await;
        let update = again.await.unwrap().unwrap();
        assert!(is_done(&update, "done"), "{update:?}");
    }
}

// `tests/update_workflow_test.go`, `workflow_task_state_machine.go:687-760 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn speculative_tasks_are_counted_once_they_are_durable() {
    struct Names;

    #[async_trait::async_trait]
    impl NexusNamespaceResolver for Names {
        async fn name_for_id(&self, namespace_id: NamespaceId) -> Result<Option<String>> {
            Ok((namespace_id == NAMESPACE_ID).then(|| "namespace".to_owned()))
        }
    }

    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let counts = async || {
        turns().await;
        let mut found = HashMap::new();
        for (key, _, _, value) in snapshotter.snapshot().into_vec() {
            if let DebugValue::Counter(count) = value {
                found.insert(key.key().name().to_owned(), count);
            }
        }
        [
            SPECULATIVE_WFT_COMMITS_TOTAL,
            SPECULATIVE_WFT_ROLLBACKS_TOTAL,
            SPECULATIVE_TIMER_TASK_REQUESTS_TOTAL,
            SPECULATIVE_START_TO_CLOSE_TIMEOUT_TOTAL,
        ]
        .map(|name| found.get(name).copied().unwrap_or(0))
    };
    let server = Server::with(InMemoryFastPathStore::default(), clock(), |config| {
        config.namespace_names = Some(Arc::new(Names));
    });
    server.begin_and_wait().await;
    // Once the events of an accepted update follow the last task, a rejection doesn't undo its
    // task any more. So this one comes first.
    let _rejected = server.updates("u1").await;
    assert_eq!(server.next_updates().await, ["u1"]);
    server.complete(vec![reject("u1")]).await;
    assert_eq!(counts().await, [0, 1, 0, 0]);
    let _done = server.updates("u2").await;
    assert_eq!(server.next_updates().await, ["u2"]);
    server.does(&["u2"]).await;
    assert_eq!(counts().await, [1, 1, 0, 0]);
    let _timed_out = server.updates("u3").await;
    assert_eq!(server.next_updates().await, ["u3"]);
    server.task_after_its_timeout().await;
    assert_eq!(server.updates_of_the_task().await, ["u3"]);
    assert_eq!(counts().await, [1, 1, 1, 1]);
    server.does(&["u3"]).await;
    // It is durable before it ends, and then its end counts no more.
    let _kept = server.updates("u4").await;
    assert_eq!(server.next_updates().await, ["u4"]);
    server.nudge("nudge").await;
    assert_eq!(counts().await, [2, 1, 1, 1]);
    server.complete(vec![reject("u4")]).await;
    assert_eq!(counts().await, [2, 1, 1, 1]);
}
