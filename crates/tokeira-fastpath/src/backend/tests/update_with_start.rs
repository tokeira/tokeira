//! An update that starts its workflow if need be (`multioperation/api.go @ v1.32.0`).

use tokeira_kernel::{
    WorkflowIdConflictPolicy::{self, Fail, UseExisting},
    WorkflowIdReusePolicy::RejectDuplicate,
    WorkflowTaskType,
    limits::MAX_IN_FLIGHT_UPDATE_PAYLOADS,
};
use tokeira_runtime::{
    MultiOperationError, MultiOperationResult, NewRunRefusals, StartRejectReason,
    UpdateCallbacksWithoutRequestId, UpdateWaitPolicy, WorkflowClosing,
};
use tokeira_types::BuildId;

use super::{
    updates::{asks_to_try_again, is_done},
    *,
};
use crate::testing::workflows::{complete_workflow, respond, start_request};

type Waiting = JoinHandle<Result<MultiOperationResult>>;

impl Server {
    /// A start that would begin the run `run` of [`WORKFLOW`], for the request `request_id`.
    fn another_start(&self, run: u128, request_id: &str) -> StartRequest {
        StartRequest {
            request: request(request_id, self.now()),
            ..start_request(WORKFLOW, run, self.now())
        }
    }

    async fn starts_and_updates(&self, start: StartRequest, update_id: &str) -> Waiting {
        self.starts_and_updates_unless(start, update_id, NewRunRefusals::default())
            .await
    }

    async fn starts_and_updates_unless(
        &self,
        start: StartRequest,
        update_id: &str,
        refusals: NewRunRefusals,
    ) -> Waiting {
        let (fast, call) = (self.fast.clone(), self.update_call(update_id));
        let sent = tokio::spawn(async move { fast.start_and_update(start, call, refusals).await });
        turns().await;
        sent
    }

    fn has_run(&self, run: u128) -> bool {
        let key = run_key(WORKFLOW, run);
        (0..LOGS).any(|log| self.logs().residents().table(log).get(key).is_some())
    }
}

fn failed(error: &anyhow::Error) -> &MultiOperationError {
    error.downcast_ref().unwrap_or_else(|| panic!("{error:?}"))
}

// It never runs eagerly, because its answer has no place for the task (`errMultiOpEagerWorkflow`,
// `workflow_handler.go:868-869 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn the_first_task_of_the_new_run_has_the_update() {
    let server = Server::new();
    let start = StartRequest {
        eager_execution_accepted: true,
        ..server.start_request()
    };
    let sent = server.starts_and_updates(start, "u1").await;
    assert_eq!(server.next_updates().await, ["u1"]);
    let task = server.run().await.pending_workflow_task.unwrap();
    assert_eq!(task.task_type, WorkflowTaskType::Normal);
    server.does(&["u1"]).await;
    let result = sent.await.unwrap().unwrap();
    assert!(result.started && !result.update_already_completed);
    assert_eq!(result.run_key, run_key(WORKFLOW, RUN));
    assert!(is_done(&result.update, "done"), "{result:?}");
    let history = server.history(result.run_key, 0, 1).await.unwrap();
    assert!(!history[0].0.kind.eager_execution_accepted());
}

// The start and its update are one change, so there is nothing in between, and the update counts
// although its client has gone.
#[tokio::test(start_paused = true)]
async fn no_run_begins_without_its_update() {
    let server = Server::new();
    server.ready().await.unwrap();
    server.log_down.store(EVERY_LOG, Ordering::Relaxed);
    let sent = server.starts_and_updates(server.start_request(), "u1");
    let sent = sent.await;
    assert!(!server.has_run(RUN));
    sent.abort();
    assert!(sent.await.unwrap_err().is_cancelled());
    server.log_down.store(LOGS, Ordering::Relaxed);
    assert_eq!(server.next_updates().await, ["u1"]);
}

// Nobody knows whether the store has the start, so nobody may say that the workflow runs. The
// client asks again, and then meets its own run.
#[tokio::test(start_paused = true)]
async fn a_call_ends_in_time_although_its_start_is_in_doubt() {
    let server = Server::new();
    server.ready().await.unwrap();
    server.log_down.store(EVERY_LOG, Ordering::Relaxed);
    let (began, second) = (Instant::now(), Duration::from_secs(1));
    let call = UpdateCall {
        timeout: second,
        ..server.update_call("u1")
    };
    let start = server.start_request();
    let sent = server.start_and_update(start, call, NewRunRefusals::default());
    asks_to_try_again(sent.await);
    assert_eq!(began.elapsed(), second);
    server.log_down.store(LOGS, Ordering::Relaxed);
    let start = server.another_start(3, "start");
    let sent = server.starts_and_updates(start, "u1").await;
    // The writer tries again after a pause.
    task_of(server.poll_at(QUEUE, Duration::from_secs(5)).await);
    assert_eq!(server.updates_of_the_task().await, ["u1"]);
    server.does(&["u1"]).await;
    let result = sent.await.unwrap().unwrap();
    assert_eq!(result.run_key, run_key(WORKFLOW, RUN));
    assert!(is_done(&result.update, "done"), "{result:?}");
}

// `multioperation/api.go:193-232, 303-342 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn a_running_workflow_takes_the_update_only_if_the_call_means_it() {
    let server = Server::new();
    server.begin_and_wait().await;
    let uses = |policy: WorkflowIdConflictPolicy, request_id| StartRequest {
        conflict_policy: policy,
        ..server.another_start(3, request_id)
    };
    // It isn't meant, neither by its policy nor by its request ID.
    let sent = server.starts_and_updates(uses(Fail, "another"), "u1").await;
    let error = sent.await.unwrap().unwrap_err();
    let MultiOperationError::StartRejected {
        run_key, reason, ..
    } = failed(&error)
    else {
        panic!("{error:?}");
    };
    assert_eq!(*run_key, super::run_key(WORKFLOW, RUN));
    assert_eq!(*reason, StartRejectReason::ConflictPolicyFail);

    let sent = [
        server
            .starts_and_updates(uses(UseExisting, "a"), "u1")
            .await,
        // The request ID is that of the start that began the run.
        server.starts_and_updates(uses(Fail, "start"), "u2").await,
        // The run knows the update already.
        server.starts_and_updates(uses(Fail, "b"), "u1").await,
    ];
    assert_eq!(server.next_updates().await, ["u1", "u2"]);
    server.does(&["u1", "u2"]).await;
    let done = server.starts_and_updates(uses(Fail, "c"), "u1").await;
    let done = done.await.unwrap().unwrap();
    assert!(done.update_already_completed);
    for result in sent {
        let result = result.await.unwrap().unwrap();
        assert!(!result.update_already_completed);
        assert!(!result.started);
        assert_eq!(result.run_key, *run_key);
        assert!(is_done(&result.update, "done"), "{result:?}");
    }
    assert!(is_done(&done.update, "done"), "{done:?}");
    assert!(!server.has_run(3));
}

// An update that a run has done is answered from there, also after the run has closed. Any other
// call begins a run after a closed one, if the policies let it (`multioperation/api.go:225-232,
// 354-367 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_closed_workflow_is_started_again_for_an_update_that_it_hasnt_done() {
    let server = Server::new();
    server.begin().await;
    for update_id in ["done", "accepted"] {
        let call = UpdateCall {
            policy: UpdateWaitPolicy::Admitted,
            ..server.update_call(update_id)
        };
        let run = run_key(WORKFLOW, RUN);
        server.update(run, call).await.unwrap();
    }
    assert_eq!(server.next_updates().await, ["done", "accepted"]);
    let commands = vec![
        server.accept("done").await,
        respond("done", "done"),
        server.accept("accepted").await,
        complete_workflow(),
    ];
    server.complete(commands).await;

    let start = server.another_start(3, "another");
    let sent = server.starts_and_updates(start.clone(), "done").await;
    let result = sent.await.unwrap().unwrap();
    assert!(result.update_already_completed && !result.started);
    assert_eq!(result.execution_status, ExecutionStatus::Completed);
    // The start itself, sent again, finds that its run is over.
    let again = server.another_start(3, "start");
    let sent = server.starts_and_updates(again, "new").await;
    let error = sent.await.unwrap().unwrap_err();
    assert!(matches!(failed(&error), MultiOperationError::StartDeduped));
    let once = StartRequest {
        reuse_policy: RejectDuplicate,
        ..start.clone()
    };
    let sent = server.starts_and_updates(once, "new").await;
    let error = sent.await.unwrap().unwrap_err();
    assert!(matches!(
        failed(&error),
        MultiOperationError::StartRejected {
            reason: StartRejectReason::ReuseRejectDuplicate,
            ..
        }
    ));
    assert!(!server.has_run(3));

    // The last run has accepted this one, and that is no outcome.
    let sent = server.starts_and_updates(start, "accepted").await;
    let task = server.task().await;
    assert_eq!(task.run_key, run_key(WORKFLOW, 3));
    let updates = server.updates_of_task(&task.token).await.unwrap();
    assert_eq!(updates[0].update_id, "accepted");
    let terminate = server.terminate_request("terminate");
    server.terminate(task.run_key, terminate).await.unwrap();
    let error = sent.await.unwrap().unwrap_err();
    // The run began, so nothing starts a second one for the update.
    assert!(matches!(
        failed(&error),
        MultiOperationError::UpdateFailed { started: true, .. }
    ));
}

// v1.32.0 checks the start and then the update before it looks at the policies
// (`multioperation/api.go:183-283`, `startworkflow/api.go:119-221 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_call_is_judged_before_the_policies_and_only_if_it_starts() {
    let server = Server::new();
    server.begin_and_wait().await;
    let refuses = NewRunRefusals {
        history: Some("the memo is too large".into()),
        own: Some("an own refusal".into()),
        ..NewRunRefusals::default()
    };
    let start = server.another_start(3, "another");
    let sent = server.starts_and_updates_unless(start.clone(), "u1", refuses.clone());
    let error = sent.await.await.unwrap().unwrap_err();
    assert!(
        matches!(
            failed(&error),
            MultiOperationError::StartRefused { message } if message == "the memo is too large"
        ),
        "{error:?}"
    );
    let mut large = server.update_call("u1");
    large.request_bytes = MAX_IN_FLIGHT_UPDATE_PAYLOADS as u64;
    let sent = server.start_and_update(start.clone(), large, NewRunRefusals::default());
    let error = sent.await.unwrap_err();
    let MultiOperationError::UpdateFailed { started, source } = failed(&error) else {
        panic!("{error:?}");
    };
    assert!(!started && is_rejected(source, |by| matches!(by, Reject::UpdateLimitExceeded(_))));
    let mut nameless = server.update_call("u1");
    nameless.callbacks_without_request_id = true;
    let sent = server.start_and_update(start.clone(), nameless, NewRunRefusals::default());
    let error = sent.await.unwrap_err();
    let MultiOperationError::UpdateFailed { started, source } = failed(&error) else {
        panic!("{error:?}");
    };
    assert!(!started && source.is::<UpdateCallbacksWithoutRequestId>());

    // The running workflow takes this one, and nothing starts.
    let uses = StartRequest {
        conflict_policy: UseExisting,
        ..start.clone()
    };
    let sent = server.starts_and_updates_unless(uses, "u1", refuses.clone());
    let sent = sent.await;
    assert_eq!(server.next_updates().await, ["u1"]);
    server.does(&["u1"]).await;
    assert!(!sent.await.unwrap().unwrap().started);

    // The own refusal comes last, when everything else is right.
    server.nudge("nudge").await;
    server.task().await;
    server.complete(vec![complete_workflow()]).await;
    let own = NewRunRefusals {
        history: None,
        ..refuses
    };
    let sent = server.starts_and_updates_unless(start, "u2", own).await;
    let error = sent.await.unwrap().unwrap_err();
    assert!(
        matches!(
            failed(&error),
            MultiOperationError::StartRefused { message } if message == "an own refusal"
        ),
        "{error:?}"
    );
    assert!(!server.has_run(3));
}

// `multioperation/api.go:126-180 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn an_update_whose_workflow_closes_starts_the_next_one() {
    let server = Server::new();
    server.begin().await;
    server.task().await;
    let start = StartRequest {
        conflict_policy: UseExisting,
        ..server.another_start(3, "another")
    };
    let sent = server.starts_and_updates(start.clone(), "u1").await;
    assert!(!server.has_run(3));
    server.complete(vec![complete_workflow()]).await;
    let task = server.task().await;
    assert_eq!(task.run_key, run_key(WORKFLOW, 3));
    let updates = server.updates_of_task(&task.token).await.unwrap();
    assert_eq!(updates[0].update_id, "u1");
    drop(sent);

    // One that is about to close refuses it.
    let signal = signal_request("signal", server.now());
    server.signal(task.run_key, signal).await.unwrap();
    let state = server.state_of(task.run_key).await;
    let closes = completion(&state, vec![complete_workflow()], server.now());
    server.answer(closes).await.unwrap_err();
    server.task().await;
    let sent = server.starts_and_updates(start, "u2").await;
    let error = sent.await.unwrap().unwrap_err();
    let MultiOperationError::UpdateFailed { started, source } = failed(&error) else {
        panic!("{error:?}");
    };
    assert!(!started && source.is::<WorkflowClosing>(), "{source:?}");
}

#[tokio::test(start_paused = true)]
async fn what_isnt_there_is_refused_and_writes_nothing() {
    let server = Server::new();
    let versioned = StartRequest {
        build_id: Some(BuildId("v1".into())),
        ..server.start_request()
    };
    let sent = server.starts_and_updates(versioned, "u1").await;
    let error = sent.await.unwrap().unwrap_err();
    assert!(lacks(&error, "worker versioning"), "{error:?}");
    assert!(!server.has_run(RUN));
}
