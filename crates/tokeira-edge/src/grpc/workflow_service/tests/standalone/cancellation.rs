//! Cancelling and terminating a standalone activity: what each repeat of a call
//! answers, by its request ID and the activity's status, and what a canceled
//! activity then reports.

use super::*;
use std::{future::Future, pin::Pin, sync::atomic::AtomicUsize};
use tokeira_chasm::ComponentRef;
use tokeira_chasm_activity::ActivityEvent;
use tokeira_proto::{
    common::Payloads,
    failure::{ApplicationFailureInfo, CanceledFailureInfo, Failure, failure::FailureInfo},
};
use tokeira_storage::test_hooks::{
    StoreCall, StoreCompletion, StoreDecision, StoreHook, TaskKey, in_task,
    repository::HookedRepository,
};

const ID: &str = "act";
const RUN: &str = "00000000-0000-4000-8000-0000000000c1";

/// The closed statuses and the names that Go prints for them
/// (chasm/lib/activity/gen/activitypb/v1/activity_state.pb.go:121-153 @ v1.32.0).
const CLOSED: [(ActivityStatus, &str); 5] = [
    (ActivityStatus::Completed, "Completed"),
    (ActivityStatus::Failed, "Failed"),
    (ActivityStatus::Canceled, "Canceled"),
    (ActivityStatus::Terminated, "Terminated"),
    (ActivityStatus::TimedOut, "TimedOut"),
];

async fn cancel(h: &Harness, request_id: &str, reason: &str) -> Result<(), Status> {
    h.grpc
        .request_cancel_activity_execution(Request::new(
            workflowservice::RequestCancelActivityExecutionRequest {
                namespace: "default".into(),
                activity_id: ID.into(),
                run_id: RUN.into(),
                request_id: request_id.into(),
                identity: "client".into(),
                reason: reason.into(),
                ..Default::default()
            },
        ))
        .await
        .map(|_| ())
}

async fn terminate(h: &Harness, request_id: &str) -> Result<(), Status> {
    h.grpc
        .terminate_activity_execution(Request::new(
            workflowservice::TerminateActivityExecutionRequest {
                namespace: "default".into(),
                activity_id: ID.into(),
                run_id: RUN.into(),
                request_id: request_id.into(),
                identity: "client".into(),
                reason: "stop".into(),
                ..Default::default()
            },
        ))
        .await
        .map(|_| ())
}

fn assert_refused(answer: Result<(), Status>, message: &str) {
    let error = answer.unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error:?}");
    assert_eq!(error.message(), message);
}

async fn describe(h: &Harness) -> workflowservice::DescribeActivityExecutionResponse {
    h.grpc
        .describe_activity_execution(Request::new(
            workflowservice::DescribeActivityExecutionRequest {
                namespace: "default".into(),
                activity_id: ID.into(),
                run_id: RUN.into(),
                include_outcome: true,
                ..Default::default()
            },
        ))
        .await
        .unwrap()
        .into_inner()
}

async fn status(h: &Harness) -> ActivityStatus {
    let key = ExecutionKey::new(&h.namespace, ID, RUN);
    h.bridge.describe(key).await.unwrap().status
}

/// Start the activity and let a worker pick it up.
async fn picked_up(h: &Harness) -> Vec<u8> {
    let mut trace = Trace::default();
    h.start(ID, RUN, &mut trace).await;
    h.poll(&mut trace, "pickup").await
}

/// Close the picked-up activity with the given status. A worker can only
/// acknowledge a cancellation that a client requested.
async fn close(h: &Harness, task_token: Vec<u8>, closed: ActivityStatus) {
    match closed {
        ActivityStatus::Completed => {
            h.grpc
                .respond_activity_task_completed(Request::new(
                    workflowservice::RespondActivityTaskCompletedRequest {
                        namespace: "default".into(),
                        task_token,
                        ..Default::default()
                    },
                ))
                .await
                .unwrap();
        }
        ActivityStatus::Failed => {
            h.grpc
                .respond_activity_task_failed(Request::new(
                    workflowservice::RespondActivityTaskFailedRequest {
                        namespace: "default".into(),
                        task_token,
                        failure: Some(Failure {
                            message: "failed".into(),
                            failure_info: Some(FailureInfo::ApplicationFailureInfo(
                                ApplicationFailureInfo {
                                    non_retryable: true,
                                    ..Default::default()
                                },
                            )),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                ))
                .await
                .unwrap();
        }
        ActivityStatus::Canceled => {
            h.grpc
                .respond_activity_task_canceled(Request::new(
                    workflowservice::RespondActivityTaskCanceledRequest {
                        namespace: "default".into(),
                        task_token,
                        ..Default::default()
                    },
                ))
                .await
                .unwrap();
        }
        ActivityStatus::Terminated => terminate(h, "terminate").await.unwrap(),
        ActivityStatus::TimedOut => {
            h.advance(61 * SEC);
            let key = ExecutionKey::new(&h.namespace, ID, RUN);
            h.bridge
                .evaluate_timeouts(&key, h.clock.load(Ordering::SeqCst))
                .await
                .unwrap();
        }
        other => panic!("{other:?} is not a closed status"),
    }
    assert_eq!(status(h).await, closed);
}

fn canceled_failure(reason: &str) -> Failure {
    Failure {
        message: "Activity canceled".into(),
        failure_info: Some(FailureInfo::CanceledFailureInfo(CanceledFailureInfo {
            details: Some(Payloads {
                payloads: vec![Payload {
                    metadata: [("encoding".into(), b"json/plain".to_vec())].into(),
                    data: reason.into(),
                    ..Default::default()
                }],
            }),
            identity: "client".into(),
        })),
        ..Default::default()
    }
}

fn failure(outcome: Option<activity_v1::ActivityExecutionOutcome>) -> Failure {
    use activity_v1::activity_execution_outcome::Value;
    let Some(Value::Failure(failure)) = outcome.unwrap().value else {
        panic!("a canceled activity has a failure")
    };
    failure
}

// The recorded request comes first, then the status, then any other request
// (chasm/lib/activity/activity.go:954-967 @ v1.32.0).
#[tokio::test]
async fn a_closed_activity_accepts_the_recorded_cancel_again_and_no_other() {
    for (closed, name) in CLOSED {
        for recorded in [true, false] {
            if closed == ActivityStatus::Canceled && !recorded {
                continue;
            }
            let h = Harness::new();
            let token = picked_up(&h).await;
            if recorded {
                cancel(&h, "first", "stop").await.unwrap();
            }
            close(&h, token, closed).await;
            let before = describe(&h).await;
            for request_id in ["first", "second", ""] {
                let answer = cancel(&h, request_id, "again").await;
                if recorded && request_id == "first" {
                    answer.unwrap();
                } else {
                    assert_refused(answer, &format!("activity is in terminal state {name}"));
                }
            }
            assert_eq!(describe(&h).await, before, "{name}, recorded: {recorded}");
        }
    }
}

// Termination compares the request only with an earlier termination. Any other
// closed status has no transition to Terminated
// (chasm/lib/activity/activity.go:694-720, chasm/statemachine.go:14,71 @ v1.32.0).
#[tokio::test]
async fn a_closed_activity_accepts_only_the_termination_that_closed_it() {
    for (closed, name) in CLOSED {
        let h = Harness::new();
        let token = picked_up(&h).await;
        cancel(&h, "first", "stop").await.unwrap();
        close(&h, token, closed).await;
        let before = describe(&h).await;
        for request_id in ["terminate", "first", ""] {
            let answer = terminate(&h, request_id).await;
            match closed {
                ActivityStatus::Terminated if request_id == "terminate" => answer.unwrap(),
                ActivityStatus::Terminated => {
                    assert_refused(answer, "already terminated with request ID terminate");
                }
                _ => assert_refused(answer, &format!("invalid transition from {name}")),
            }
        }
        assert_eq!(describe(&h).await, before, "{name}");
    }
}

// The expected data is what Go's `json.Marshal` gives for the reason
// (chasm/lib/activity/activity.go:979-997, common/payload/payload.go:20-24 @ v1.32.0).
#[tokio::test]
async fn a_cancel_without_a_worker_closes_at_once_with_its_reason_as_details() {
    for (reason, data) in [
        ("stop", r#""stop""#),
        ("", r#""""#),
        (
            "<a> & \"b\"\\\n\u{8}\u{1f}\u{7f}é\u{2028}\u{2029}",
            "\"\\u003ca\\u003e \\u0026 \\\"b\\\"\\\\\\n\\b\\u001f\u{7f}é\\u2028\\u2029\"",
        ),
    ] {
        let h = Harness::new();
        h.start(ID, RUN, &mut Trace::default()).await;
        cancel(&h, "first", reason).await.unwrap();

        let expected = canceled_failure(data);
        let described = describe(&h).await;
        assert_eq!(failure(described.outcome), expected);
        let info = described.info.unwrap();
        assert_eq!(info.canceled_reason, reason);
        // The start, and one step for the request and the close together.
        assert_eq!(info.state_transition_count, 2);
        let polled = h
            .grpc
            .poll_activity_execution(Request::new(
                workflowservice::PollActivityExecutionRequest {
                    namespace: "default".into(),
                    activity_id: ID.into(),
                    run_id: RUN.into(),
                    ..Default::default()
                },
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(failure(polled.outcome), expected);

        cancel(&h, "first", "again").await.unwrap();
        assert_refused(
            cancel(&h, "second", "again").await,
            "activity is in terminal state Canceled",
        );
        assert_eq!(failure(describe(&h).await.outcome), expected);
    }
}

// Two requests without an ID are two requests: each gets one of its own, which
// the refusal of the next one names (chasm/lib/activity/validator.go:812-821 @ v1.32.0).
#[tokio::test]
async fn a_request_without_an_id_is_never_taken_for_another() {
    let h = Harness::new();
    picked_up(&h).await;
    let made = |answer: Result<(), Status>, text: &str| {
        let error = answer.unwrap_err();
        let id = error.message().strip_prefix(text).unwrap().to_owned();
        assert_refused(Err(error), &format!("{text}{id}"));
        Uuid::parse_str(&id).unwrap();
        id
    };

    cancel(&h, "", "stop").await.unwrap();
    let canceled = made(
        cancel(&h, "", "stop").await,
        "cancellation already requested with request ID ",
    );
    cancel(&h, &canceled, "stop").await.unwrap();
    assert_eq!(status(&h).await, ActivityStatus::CancelRequested);

    terminate(&h, "").await.unwrap();
    let terminated = made(
        terminate(&h, "").await,
        "already terminated with request ID ",
    );
    terminate(&h, &terminated).await.unwrap();
    assert_ne!(canceled, terminated);
}

// Both checks take the fields in one order: activity ID, request ID, identity,
// run ID (chasm/lib/activity/validator.go:441-463,676-698 @ v1.32.0).
#[tokio::test]
async fn a_long_request_id_is_refused_before_a_malformed_run_id() {
    let h = Harness::new();
    let request_id = "x".repeat(1_001);
    let cancel = h
        .grpc
        .request_cancel_activity_execution(Request::new(
            workflowservice::RequestCancelActivityExecutionRequest {
                namespace: "default".into(),
                activity_id: ID.into(),
                run_id: "malformed".into(),
                request_id: request_id.clone(),
                ..Default::default()
            },
        ))
        .await
        .unwrap_err();
    let terminate = h
        .grpc
        .terminate_activity_execution(Request::new(
            workflowservice::TerminateActivityExecutionRequest {
                namespace: "default".into(),
                activity_id: ID.into(),
                run_id: "malformed".into(),
                request_id,
                ..Default::default()
            },
        ))
        .await
        .unwrap_err();
    for error in [cancel, terminate] {
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert_eq!(
            error.message(),
            "request ID exceeds length limit. Length=1001 Limit=1000"
        );
    }
}

/// Closes the activity after a call read it and before that call writes.
#[derive(Default)]
struct CloseInBetween {
    reads: AtomicUsize,
    close: Mutex<Option<Pin<Box<dyn Future<Output = ()> + Send>>>>,
}

impl std::fmt::Debug for CloseInBetween {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CloseInBetween").finish_non_exhaustive()
    }
}

#[async_trait]
impl StoreHook for CloseInBetween {
    async fn before(&self, call: &StoreCall) -> StoreDecision {
        // The engine loads the activity once to decide and once to write.
        if call.method == "load_execution" && self.reads.fetch_add(1, Ordering::SeqCst) == 1 {
            let close = self.close.lock().unwrap().take();
            if let Some(close) = close {
                close.await;
            }
        }
        StoreDecision::Apply
    }

    fn after(&self, _: &StoreCall, _: &StoreCompletion) {}

    fn synchronous(&self, _: &StoreCall, _: &StoreCompletion) {}
}

// v1.32.0 decides under the execution's lock. A close that wins the race must
// give the closed activity's answer here too.
#[tokio::test]
async fn an_activity_that_closes_during_the_call_gives_the_closed_answer() {
    in_task(TaskKey::root("race"), async {
        for terminating in [false, true] {
            let hook = Arc::new(CloseInBetween::default());
            let h = Harness::with_runtime_store(
                ActivityConfig::default(),
                Arc::new(EmptyVisibilityApi),
                Arc::new(PollNoneRuntime),
                Arc::new(HookedRepository::new(
                    Arc::new(InMemoryChasmNodeStore::new()),
                    hook.clone(),
                )),
            );
            picked_up(&h).await;
            let bridge = h.bridge.clone();
            let key = ExecutionKey::new(&h.namespace, ID, RUN);
            *hook.close.lock().unwrap() = Some(Box::pin(async move {
                bridge
                    .record_completed(key, vec![], "worker".into())
                    .await
                    .unwrap();
            }));
            hook.reads.store(0, Ordering::SeqCst);
            if terminating {
                assert_refused(
                    terminate(&h, "late").await,
                    "invalid transition from Completed",
                );
            } else {
                assert_refused(
                    cancel(&h, "late", "stop").await,
                    "activity is in terminal state Completed",
                );
            }
            assert!(hook.close.lock().unwrap().is_none(), "the close never ran");
            assert_eq!(status(&h).await, ActivityStatus::Completed);
        }
    })
    .await;
}

/// Commit the events one by one, as release 0.9.1 did for a cancellation.
async fn commit(h: &Harness, reference: &ComponentRef, events: Vec<ActivityEvent>) {
    let typed = TypedEngine::<ActivityExecution>::new(h.engine.clone());
    for event in events {
        typed
            .update(reference, |activity, ctx| {
                activity.apply(event.clone(), ctx)
            })
            .await
            .unwrap();
    }
}

fn requested(request_id: &str) -> ActivityEvent {
    ActivityEvent::CancelRequested {
        identity: "client".into(),
        request_id: request_id.into(),
        reason: "stop".into(),
    }
}

// If the second commit failed, no worker could pick the activity up any more, and
// without a schedule-to-close timeout nothing else would close it.
#[tokio::test]
async fn the_repeated_cancel_closes_an_activity_that_release_0_9_1_left_half_canceled() {
    let h = Harness::new();
    let started = h.bridge.start(h.start_request(ID, RUN)).await.unwrap();
    commit(&h, &started.reference, vec![requested("first")]).await;
    assert_refused(
        cancel(&h, "second", "stop").await,
        "cancellation already requested with request ID first",
    );
    assert_eq!(status(&h).await, ActivityStatus::CancelRequested);
    cancel(&h, "first", "stop").await.unwrap();
    assert_eq!(
        failure(describe(&h).await.outcome),
        canceled_failure(r#""stop""#)
    );
}

// Release 0.9.1 also recorded a cancel without a request ID, which no client can
// repeat by its ID.
#[tokio::test]
async fn any_cancel_repeats_the_one_that_release_0_9_1_recorded_without_an_id() {
    for request_id in ["", "second"] {
        let h = Harness::new();
        let started = h.bridge.start(h.start_request(ID, RUN)).await.unwrap();
        commit(&h, &started.reference, vec![requested("")]).await;
        cancel(&h, request_id, "stop").await.unwrap();
        assert_eq!(
            failure(describe(&h).await.outcome),
            canceled_failure(r#""stop""#)
        );

        // Where a worker holds the activity, nothing changes, and the worker closes it.
        let h = Harness::new();
        let token = picked_up(&h).await;
        let typed = TypedEngine::<ActivityExecution>::new(h.engine.clone());
        let reference = typed.reference(&h.namespace, ID).await.unwrap().unwrap();
        commit(&h, &reference, vec![requested("")]).await;
        let before = describe(&h).await;
        cancel(&h, request_id, "stop").await.unwrap();
        assert_eq!(describe(&h).await, before);
        close(&h, token, ActivityStatus::Canceled).await;
    }
}

// Release 0.9.1 kept an absent request ID as an empty one, and stored no details.
#[tokio::test]
async fn an_activity_that_release_0_9_1_canceled_keeps_its_outcome() {
    let h = Harness::new();
    let started = h.bridge.start(h.start_request(ID, RUN)).await.unwrap();
    let canceled = ActivityEvent::Canceled { details: vec![] };
    commit(&h, &started.reference, vec![requested(""), canceled]).await;
    let before = describe(&h).await;
    let Some(FailureInfo::CanceledFailureInfo(info)) = failure(before.outcome.clone()).failure_info
    else {
        panic!("a canceled failure")
    };
    assert_eq!(info.details, None);
    assert_refused(
        cancel(&h, "", "stop").await,
        "activity is in terminal state Canceled",
    );
    assert_eq!(describe(&h).await, before);
}

async fn delete(h: &Harness) -> Result<(), Status> {
    h.grpc
        .delete_activity_execution(Request::new(
            workflowservice::DeleteActivityExecutionRequest {
                namespace: "default".into(),
                activity_id: ID.into(),
                run_id: RUN.into(),
            },
        ))
        .await
        .map(|_| ())
}

// Everyone who waits for a running activity learns how it ended before it goes, and
// the end counts as a termination. A closed activity just goes
// (service/history/chasm_engine.go:583-624, chasm/lib/activity/handler.go:296-317 @ v1.32.0).
#[tokio::test]
async fn deleting_a_running_activity_terminates_it_first() {
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};
    use tokeira_proto::failure::TerminatedFailureInfo;
    for before in [
        ActivityStatus::Scheduled,
        ActivityStatus::Started,
        ActivityStatus::CancelRequested,
        ActivityStatus::Completed,
    ] {
        let h = Harness::new();
        h.metric_namespaces
            .insert(ResolvedNamespace::default())
            .await
            .unwrap();
        if before == ActivityStatus::Scheduled {
            h.start(ID, RUN, &mut Trace::default()).await;
        } else {
            let token = picked_up(&h).await;
            match before {
                ActivityStatus::CancelRequested => cancel(&h, "first", "stop").await.unwrap(),
                ActivityStatus::Completed => close(&h, token, before).await,
                _ => {}
            }
        }
        assert_eq!(status(&h).await, before);
        let running = before != ActivityStatus::Completed;
        let since = describe(&h).await.long_poll_token;
        let grpc = h.grpc.clone();
        let poll = tokio::spawn(async move {
            grpc.poll_activity_execution(Request::new(
                workflowservice::PollActivityExecutionRequest {
                    namespace: "default".into(),
                    activity_id: ID.into(),
                    run_id: RUN.into(),
                },
            ))
            .await
        });
        let grpc = h.grpc.clone();
        let change = tokio::spawn(async move {
            grpc.describe_activity_execution(with_grpc_timeout(
                workflowservice::DescribeActivityExecutionRequest {
                    namespace: "default".into(),
                    activity_id: ID.into(),
                    run_id: RUN.into(),
                    long_poll_token: since,
                    include_outcome: true,
                    ..Default::default()
                },
                "10S",
            ))
            .await
        });
        // Both calls run until they wait for a change.
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert_eq!(poll.is_finished(), !running, "{before:?}");
        assert!(!change.is_finished(), "{before:?}");

        let recorder = DebuggingRecorder::new();
        let guard = ::metrics::set_default_local_recorder(&recorder);
        delete(&h).await.unwrap();
        drop(guard);
        let terminated = recorder
            .snapshotter()
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(key, ..)| key.key().name() == tokeira_runtime::ACTIVITY_TERMINATE_TOTAL)
            .map(|(.., value)| value)
            .collect::<Vec<_>>();

        let polled = poll.await.unwrap().unwrap().into_inner();
        let changed = change.await.unwrap();
        if running {
            let expected = Failure {
                message: "Delete activity execution".into(),
                failure_info: Some(FailureInfo::TerminatedFailureInfo(
                    TerminatedFailureInfo::default(),
                )),
                ..Default::default()
            };
            assert_eq!(failure(polled.outcome), expected);
            assert_eq!(failure(changed.unwrap().into_inner().outcome), expected);
            assert_eq!(terminated, [DebugValue::Counter(1)]);
        } else {
            assert_eq!(changed.unwrap_err().code(), tonic::Code::NotFound);
            assert_eq!(terminated, []);
        }
        let missing = delete(&h).await.unwrap_err();
        assert_eq!(missing.code(), tonic::Code::NotFound);
        assert_eq!(missing.message(), "activity not found for ID: act");
    }
}

// The two commits of a delete can be torn apart. The activity is closed then, and
// the repeated call deletes it.
#[tokio::test]
async fn a_delete_that_fails_after_the_termination_can_be_repeated() {
    in_task(TaskKey::root("delete"), async {
        let outage = Arc::new(crate::workflow_service::Outage::default());
        let h = Harness::with_runtime_store(
            ActivityConfig::default(),
            Arc::new(EmptyVisibilityApi),
            Arc::new(PollNoneRuntime),
            Arc::new(HookedRepository::new(
                Arc::new(InMemoryChasmNodeStore::new()),
                outage.clone(),
            )),
        );
        outage.only("nothing");
        picked_up(&h).await;
        outage.only("delete_execution");
        let lost = delete(&h).await.unwrap_err();
        assert_eq!(lost.code(), tonic::Code::Unavailable);
        assert_eq!(status(&h).await, ActivityStatus::Terminated);
        outage.only("nothing");
        delete(&h).await.unwrap();
        assert_eq!(delete(&h).await.unwrap_err().code(), tonic::Code::NotFound);
    })
    .await;
}
