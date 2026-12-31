//! What clients ask of a workflow: to start, to take a signal, to cancel, to end. A call that is
//! sent again changes nothing a second time.

use tokeira_kernel::{
    CancelRequest, HistoryEventKind, OnConflictOptions, VersioningOverride,
    WorkflowIdConflictPolicy,
    WorkflowIdReusePolicy::{AllowDuplicate, AllowDuplicateFailedOnly, RejectDuplicate},
};
use tokeira_runtime::{NewRunRefused, StartRejectReason, WorkflowClosing};
use tokeira_types::{BuildId, DeploymentId};

use super::*;
use crate::testing::workflows::{complete_workflow, start_request};

/// The first workflow task that came with the answer to a start.
fn eager_task_of(result: StartWorkflowResult) -> Option<StartedWorkflowTask> {
    match result {
        StartWorkflowResult::Started {
            eager_workflow_task,
            ..
        }
        | StartWorkflowResult::Deduped {
            eager_workflow_task,
            ..
        } => eager_workflow_task,
        other => panic!("the start wasn't carried out: {other:?}"),
    }
}

impl Server {
    fn eager_start(&self) -> StartRequest {
        StartRequest {
            eager_execution_accepted: true,
            ..self.start_request()
        }
    }

    async fn takes_place_eagerly(&self) -> bool {
        let history = self.history(run_key(WORKFLOW, RUN), 0, 1).await.unwrap();
        history[0].0.kind.eager_execution_accepted()
    }

    pub(super) fn cancel_request(&self, request_id: &str) -> CancelRequest {
        CancelRequest {
            reason: "no longer needed".into(),
            external_initiator: None,
            external_initiated_event_id: 0,
            links: Vec::new(),
            first_execution_run_id: None,
            request: request(request_id, self.now()),
            now: self.now(),
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_started_run_is_found_read_and_polled() {
    let server = Server::new();
    server.begin().await;
    let run = run_key(WORKFLOW, RUN);
    let id = WorkflowId(WORKFLOW.into());
    let run_id = RunId(tokeira_types::Uuid::from_u128(RUN));
    for named in [None, Some(run_id)] {
        let found = server.resolve(NAMESPACE_ID, &id, named).await.unwrap();
        assert_eq!(found, Some(run));
    }
    let other = RunId(tokeira_types::Uuid::from_u128(9));
    let found = server.resolve(NAMESPACE_ID, &id, Some(other)).await;
    assert_eq!(found.unwrap(), None);
    assert_eq!(server.run().await.workflow_id, id);
    let other = run_key(WORKFLOW, 9);
    assert!(server.load_run(other).await.unwrap().is_none());
    let error = server.history(other, 0, 1).await.unwrap_err();
    assert!(is_missing(&error), "{error:?}");
    assert_eq!(server.task().await.run_key, run);
}

// The number that a describe shows is the one that the workflow tasks get.
#[tokio::test(start_paused = true)]
async fn a_run_says_how_large_its_history_is() {
    let server = Server::new();
    server.begin().await;
    let size = async || {
        server
            .load_run(run_key(WORKFLOW, RUN))
            .await
            .unwrap()
            .unwrap()
            .1
    };
    let started = size().await;
    assert!(started > 0);
    server.task().await;
    let history = server.history(run_key(WORKFLOW, RUN), 0, 9).await.unwrap();
    let Some((
        HistoryEvent {
            kind:
                HistoryEventKind::WorkflowTaskStarted {
                    history_size_bytes, ..
                },
            ..
        },
        _,
    )) = history.last()
    else {
        panic!("the task has no event: {history:?}");
    };
    assert_eq!(*history_size_bytes, started);
    server.complete(Vec::new()).await;
    assert!(size().await > started);
}

// `startworkflow/api.go:144-158,803-868`, `create_workflow_util.go:90-118 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn an_eager_start_brings_its_first_task_with_it() {
    let server = Server::new();
    let task = eager_task_of(server.send(server.eager_start()).await.unwrap()).unwrap();
    assert_eq!((task.token.started_event_id, task.token.attempt), (3, 1));
    assert_eq!(task.previous_started_event_id, 0);
    assert_eq!(task.last_event_id_at_start, 3);
    assert!(!task.is_sticky_match);
    let events = [
        "WorkflowExecutionStartedV2",
        "WorkflowTaskScheduled",
        "WorkflowTaskStarted",
    ];
    assert_eq!(server.kinds().await, events);
    assert!(server.takes_place_eagerly().await);
    let run = run_key(WORKFLOW, RUN);
    let started = server.history(run, 2, 1).await.unwrap().remove(0).0.kind;
    assert!(matches!(
        started,
        HistoryEventKind::WorkflowTaskStarted { identity, .. } if identity.0 == "tester"
    ));
    assert_eq!(server.task_after_its_timeout().await.token.attempt, 2);
    server.complete(vec![complete_workflow()]).await;
    assert_eq!(server.status().await, ExecutionStatus::Completed);
}

// `startworkflow/api.go:153-157 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn a_start_with_a_delay_isnt_an_eager_one() {
    let server = Server::new();
    let start = StartRequest {
        workflow_start_delay: Some(time::Duration::seconds(30)),
        ..server.eager_start()
    };
    assert!(eager_task_of(server.send(start).await.unwrap()).is_none());
    assert_eq!(server.kinds().await, ["WorkflowExecutionStartedV2"]);
    assert!(!server.takes_place_eagerly().await);
    let polled = server.poll_at(QUEUE, Duration::from_secs(29)).await;
    assert!(polled.is_none());
    server.task().await;
}

// `respondToRetriedRequest`, `startworkflow/api.go:571-612 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn an_eager_start_sent_again_gets_its_task_while_that_is_in_its_first_attempt() {
    let server = Server::new();
    let start = server.eager_start();
    let first = eager_task_of(server.send(start.clone()).await.unwrap()).unwrap();
    let again = eager_task_of(server.send(start.clone()).await.unwrap()).unwrap();
    assert_eq!(again.token, first.token);

    let not_eager = StartRequest {
        eager_execution_accepted: false,
        ..start.clone()
    };
    assert!(eager_task_of(server.send(not_eager).await.unwrap()).is_none());
    server.complete(Vec::new()).await;
    assert!(eager_task_of(server.send(start).await.unwrap()).is_none());
}

// v1.32.0 looks at the run and not at the clock, so the task is there until its timeout is carried
// out (`startworkflow/api.go:586-612, 642-655`, `workflow_task_state_machine.go:1198-1210 @
// v1.32.0`).
#[tokio::test(start_paused = true)]
async fn an_eager_start_sent_again_gets_its_task_until_that_has_timed_out() {
    let server = Server::new();
    let again = async || {
        let start = StartRequest {
            now: server.now(),
            ..server.eager_start()
        };
        eager_task_of(server.send(start).await.unwrap())
    };
    let first = again().await.unwrap();
    server.refuses.store(1, Ordering::Relaxed);
    let polled = server.poll_at(QUEUE, Duration::from_millis(10_500)).await;
    assert!(polled.is_none(), "the store hasn't taken the timeout");
    assert_eq!(again().await.expect("it is there").token, first.token);
    assert_eq!(server.task_after_its_timeout().await.token.attempt, 2);
    assert!(again().await.is_none());
}

// What Tokeira refuses by itself counts only if a run would begin, after the policies.
#[tokio::test(start_paused = true)]
async fn an_own_refusal_counts_only_if_a_run_would_begin() {
    let server = Server::new();
    let refused = async |start| {
        let why = Some("time skipping isn't served".to_owned());
        server.start(start, None, why).await
    };
    let error = refused(server.start_request()).await.unwrap_err();
    let why = error.downcast_ref::<NewRunRefused>().unwrap();
    assert_eq!(why.message, "time skipping isn't served");
    let run = run_key(WORKFLOW, RUN);
    assert!(server.load_run(run).await.unwrap().is_none());

    server.begin().await;
    let again = refused(server.start_request()).await.unwrap();
    assert!(matches!(again, StartWorkflowResult::Deduped { .. }));
    let another = StartRequest {
        request: request("another", server.now()),
        ..server.start_request()
    };
    let rejected = refused(another).await.unwrap();
    assert!(matches!(
        rejected,
        StartWorkflowResult::Rejected {
            reason: StartRejectReason::ConflictPolicyFail,
            ..
        }
    ));
}

// `handleConflict`, `startworkflow/api.go:324-384 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn of_two_starts_at_once_one_begins_and_the_other_meets_it() {
    let server = Server::new();
    let start = |run: u128| StartRequest {
        conflict_policy: WorkflowIdConflictPolicy::UseExisting,
        request: request(&format!("start-{run}"), server.now()),
        ..start_request(WORKFLOW, run, server.now())
    };
    let (first, second) = tokio::join!(server.send(start(10)), server.send(start(11)));
    // Whoever gets the lock first begins.
    let (began, met) = match (first.unwrap(), second.unwrap()) {
        (began @ StartWorkflowResult::Started { .. }, met) => (began, met),
        (met, began) => (began, met),
    };
    let StartWorkflowResult::Started { run_key, .. } = began else {
        panic!("none of them has begun: {began:?}, {met:?}");
    };
    assert!(
        matches!(met, StartWorkflowResult::UsedExisting { run_key: it, .. } if it == run_key),
        "{met:?}"
    );
}

// Which starts a closed run lets through (`applyWorkflowIDReusePolicy`,
// `startworkflow/api.go @ v1.32.0`), and that a repeated start is known by its first request.
#[tokio::test(start_paused = true)]
async fn the_policy_for_reuse_decides_by_how_the_last_run_ended() {
    let only_failed = StartRejectReason::ReuseAllowFailedOnly;
    let none = StartRejectReason::ReuseRejectDuplicate;
    for (policy, completed, terminated) in [
        (AllowDuplicate, None, None),
        (AllowDuplicateFailedOnly, Some(only_failed), None),
        (RejectDuplicate, Some(none), Some(none)),
    ] {
        for (terminates, expected) in [(false, completed), (true, terminated)] {
            let server = Server::new();
            server.begin().await;
            server.task().await;
            if terminates {
                let terminate = server.terminate_request("terminate");
                let run = run_key(WORKFLOW, RUN);
                server.terminate(run, terminate).await.unwrap();
            } else {
                server.complete(vec![complete_workflow()]).await;
            }
            let repeated = server.send(server.start_request()).await.unwrap();
            assert!(
                matches!(
                    repeated,
                    StartWorkflowResult::Deduped {
                        started_by_request: true,
                        ..
                    }
                ),
                "{repeated:?}"
            );
            let next = StartRequest {
                reuse_policy: policy,
                request: request("next", server.now()),
                ..start_request(WORKFLOW, 3, server.now())
            };
            let answer = server.send(next).await.unwrap();
            let rejected = match &answer {
                StartWorkflowResult::Started { run_key: it, .. } => {
                    assert_eq!(*it, run_key(WORKFLOW, 3));
                    None
                }
                StartWorkflowResult::Rejected { reason, .. } => Some(*reason),
                other => panic!("{other:?}"),
            };
            assert_eq!(
                rejected, expected,
                "{policy:?} after a termination: {terminates}"
            );
        }
    }
}

// `handleUseExistingWorkflowOnConflictOptions`, `startworkflow/api.go:696-787 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn a_start_that_uses_the_running_workflow_leaves_its_request_id_there() {
    let server = Server::new();
    server.begin().await;
    let start = StartRequest {
        request: request("start-again", server.now()),
        conflict_policy: WorkflowIdConflictPolicy::UseExisting,
        on_conflict_options: Some(OnConflictOptions {
            attach_request_id: true,
            attach_completion_callbacks: false,
            attach_links: false,
        }),
        ..start_request(WORKFLOW, 9, server.now())
    };
    let used = server.send(start.clone()).await.unwrap();
    assert!(
        matches!(used, StartWorkflowResult::UsedExisting { .. }),
        "{used:?}"
    );
    let events = server.kinds().await;
    assert_eq!(events.last().unwrap(), "WorkflowExecutionOptionsUpdated");

    // The same start again is known by its request ID, and changes nothing
    // (`startworkflow/api.go:338-359 @ v1.32.0`).
    let repeated = server.send(start).await.unwrap();
    assert!(
        matches!(
            repeated,
            StartWorkflowResult::Deduped {
                run_key: it,
                started_by_request: false,
                ..
            } if it == run_key(WORKFLOW, RUN)
        ),
        "{repeated:?}"
    );
    assert_eq!(server.kinds().await, events);
}

// `signalworkflow/api.go:45-57 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn a_signal_sent_twice_is_written_once() {
    let server = Server::new();
    server.begin_and_wait().await;
    let signals = async || {
        let events = server.kinds().await;
        let signals = events
            .iter()
            .filter(|it| *it == "WorkflowExecutionSignaled");
        signals.count()
    };
    tokio::join!(server.nudge("signal-1"), server.nudge("signal-1"));
    assert_eq!(signals().await, 1);
    server.task().await;
    server.complete(vec![complete_workflow()]).await;
    assert_eq!(server.status().await, ExecutionStatus::Completed);
    server.nudge("signal-1").await;
    assert_eq!(signals().await, 1);

    let new = signal_request("signal-2", server.now());
    let error = server
        .signal(run_key(WORKFLOW, RUN), new)
        .await
        .unwrap_err();
    assert!(is_closed(&error, ExecutionStatus::Completed), "{error:?}");
}

// Only earlier signals count for a signal's ID (`IsSignalRequested`,
// `mutable_state_impl.go:2511-2530 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_signal_with_the_request_id_of_the_start_is_a_new_one() {
    let server = Server::new();
    server.begin_and_wait().await;
    server.nudge("start").await;
    let events = server.kinds().await;
    let last = ["WorkflowExecutionSignaled", "WorkflowTaskScheduled"];
    assert_eq!(events[events.len() - 2..], last);
}

// A worker wants to close its run while a signal is on its way to it, so its task fails. From the
// start of the next one until that ends, the run takes no new signal
// (`signalworkflow/api.go:45-57`, `signal_workflow_util.go:63-70 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_run_that_is_about_to_close_takes_no_new_signal() {
    let server = Server::new();
    server.begin().await;
    server.task().await;
    server.nudge("signal-1").await;
    let error = server.try_complete(vec![complete_workflow()]).await;
    let error = error.unwrap_err();
    let failed = error.downcast_ref::<tokeira_runtime::InvalidWorkflowCommand>();
    assert_eq!(failed.unwrap().message, "UnhandledCommand");
    let events = server.kinds().await;
    assert_eq!(events.last().unwrap(), "WorkflowTaskScheduled");
    assert!(events.iter().any(|it| it == "WorkflowTaskFailed"));

    server.nudge("signal-2").await;
    server.task().await;
    let new = signal_request("signal-3", server.now());
    let error = server
        .signal(run_key(WORKFLOW, RUN), new)
        .await
        .unwrap_err();
    assert!(error.is::<WorkflowClosing>(), "{error:?}");
    server.nudge("signal-1").await;
    server.complete(vec![complete_workflow()]).await;
    assert_eq!(server.status().await, ExecutionStatus::Completed);
}

// `terminateworkflow/api.go:46-75`, `workflow/util.go:98-140`,
// `workflow_lease.go:33-36 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn a_termination_closes_the_run_at_once() {
    let server = Server::new();
    server.begin().await;
    let task = server.task().await;
    let run = run_key(WORKFLOW, RUN);
    let mut history = server.waits.receiver(run, 3).await;
    let others = server.completion(Vec::new()).await;

    let terminate = server.terminate_request("terminate");
    let state = server.terminate(run, terminate).await.unwrap();
    assert_eq!(state.status, ExecutionStatus::Terminated);
    assert!(history.has_changed().unwrap());
    assert_eq!(*history.borrow_and_update(), state.last_event_id);
    let events = server.kinds().await;
    let last = ["WorkflowTaskFailed", "WorkflowExecutionTerminated"];
    assert_eq!(events[events.len() - 2..], last);

    let again = server.terminate_request("terminate-again");
    let error = server.terminate(run, again).await.unwrap_err();
    assert!(is_closed(&error, ExecutionStatus::Terminated), "{error:?}");
    // The worker hears that its task is gone (`respondworkflowtaskcompleted/api.go:201-212
    // @ v1.32.0`).
    assert_eq!(others.token, task.token);
    let error = server.answer(others).await.unwrap_err();
    let error = tonic::Status::from(tokeira_edge::EdgeError::from(error));
    assert_eq!(error.code(), tonic::Code::NotFound);
    assert_eq!(error.message(), "Workflow task not found.");
}

// `requestcancelworkflow/api.go:46-80 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn a_request_to_cancel_is_written_once_and_the_worker_closes_the_run() {
    let server = Server::new();
    server.begin_and_wait().await;
    let run = run_key(WORKFLOW, RUN);
    let cancel = async |id| {
        let cancel = server.cancel_request(id);
        server.request_cancel(run, cancel).await.unwrap().status
    };
    assert_eq!(cancel("cancel-1").await, ExecutionStatus::Running);
    let asked = server.kinds().await;
    let last = ["WorkflowExecutionCancelRequested", "WorkflowTaskScheduled"];
    assert_eq!(asked[asked.len() - 2..], last);
    assert_eq!(cancel("cancel-2").await, ExecutionStatus::Running);
    assert_eq!(server.kinds().await, asked);

    server.task().await;
    let details = Some(payloads("cancelled"));
    server
        .complete(vec![WorkflowCommand::CancelWorkflow { details }])
        .await;
    let closed = server.kinds().await;
    assert_eq!(closed.last().unwrap(), "WorkflowExecutionCanceled");
    assert_eq!(cancel("cancel-3").await, ExecutionStatus::Cancelled);
    assert_eq!(server.kinds().await, closed);
    let terminate = server.terminate_request("terminate");
    let error = server.terminate(run, terminate).await.unwrap_err();
    assert!(is_closed(&error, ExecutionStatus::Cancelled), "{error:?}");
}

// What the fast path doesn't do is refused by name, and nothing of the start is written.
#[tokio::test(start_paused = true)]
async fn a_start_with_something_that_isnt_there_is_refused_and_writes_nothing() {
    let server = Server::new();
    let plain = server.start_request();
    let starts = [
        (
            "worker versioning",
            StartRequest {
                versioning_override: Some(VersioningOverride::AutoUpgrade),
                ..plain.clone()
            },
        ),
        (
            "worker versioning",
            StartRequest {
                deployment: Some(DeploymentId("deployment".into())),
                build_id: Some(BuildId("v1".into())),
                ..plain.clone()
            },
        ),
    ];
    for (feature, start) in starts {
        let error = server.send(start).await.unwrap_err();
        assert!(lacks(&error, feature), "{feature}: {error:?}");
        let run = run_key(WORKFLOW, RUN);
        assert!(server.load_run(run).await.unwrap().is_none());
    }
    server.begin().await;

    let terminates = StartRequest {
        conflict_policy: WorkflowIdConflictPolicy::TerminateExisting,
        request: request("another", server.now()),
        ..start_request(WORKFLOW, 3, server.now())
    };
    let error = server.send(terminates).await.unwrap_err();
    let feature = "terminating a running workflow to start a new one";
    assert!(lacks(&error, feature), "{error:?}");
    assert_eq!(server.status().await, ExecutionStatus::Running);
}
