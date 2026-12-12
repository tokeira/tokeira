//! Observe the persisted attempt and the terminal outcome through the wire handlers.
//! The two diverge when the remaining schedule budget rules out another attempt.

use super::*;
use tokeira_chasm_activity::{TimeoutType, timeout_event};
use tokeira_proto::{
    common::Payloads,
    enums::TimeoutType as WireTimeout,
    failure::{Failure, TimeoutFailureInfo, failure::FailureInfo},
    public::temporal::api::activity::v1::activity_execution_outcome::Value,
};

const ID: &str = "timeout";
const RUN: &str = "00000000-0000-4000-8000-000000000073";
const EXPIRED: &str = "Not enough time to schedule next retry before activity ScheduleToClose timeout, giving up retrying";

fn timeout(
    kind: WireTimeout,
    message: &str,
    details: Option<Payloads>,
    cause: Option<Failure>,
) -> Failure {
    Failure {
        message: message.into(),
        cause: cause.map(Box::new),
        failure_info: Some(FailureInfo::TimeoutFailureInfo(TimeoutFailureInfo {
            timeout_type: kind as i32,
            last_heartbeat_details: details,
        })),
        ..Default::default()
    }
}

async fn describe(h: &Harness) -> workflowservice::DescribeActivityExecutionResponse {
    h.grpc
        .describe_activity_execution(Request::new(
            workflowservice::DescribeActivityExecutionRequest {
                namespace: "default".into(),
                activity_id: ID.into(),
                run_id: RUN.into(),
                include_last_failure: true,
                include_heartbeat_details: true,
                include_outcome: true,
                ..Default::default()
            },
        ))
        .await
        .unwrap()
        .into_inner()
}

async fn assert_outcome(
    h: &Harness,
    described: &workflowservice::DescribeActivityExecutionResponse,
    reason: RetryState,
    failure: Failure,
) {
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
    assert_eq!(polled.outcome, described.outcome);
    let outcome = polled.outcome.unwrap();
    assert_eq!(outcome.retry_state, reason as i32);
    assert_eq!(outcome.value, Some(Value::Failure(failure)));
}

async fn heartbeat_timeout(
    attempts: i32,
    interval: i64,
    prior: bool,
    details: Option<Payloads>,
) -> Harness {
    let h = Harness::new();
    let mut start = h.start_request(ID, RUN);
    start.heartbeat_nanos = SEC;
    start.schedule_to_close_nanos = 10 * SEC;
    start.start_to_close_nanos = 60 * SEC;
    start.maximum_attempts = attempts;
    start.retry_initial_interval_nanos = interval;
    h.bridge.start(start).await.unwrap();
    let mut trace = Trace::default();
    if prior {
        let token = h.poll(&mut trace, "prior").await;
        token_action(&h.grpc, token, 1).await.unwrap();
        h.advance(interval);
    }
    let token = h.poll(&mut trace, "worker").await;
    if details.is_some() {
        h.grpc
            .record_activity_task_heartbeat(Request::new(
                workflowservice::RecordActivityTaskHeartbeatRequest {
                    namespace: "default".into(),
                    task_token: token,
                    details,
                    ..Default::default()
                },
            ))
            .await
            .unwrap();
    }
    h.advance(SEC);
    let sweeper = ChasmTimerSweeper::new(h.engine.clone()).with_evaluator(
        tokeira_chasm::archetype_id_for_fqn(<ActivityExecution as tokeira_chasm::Component>::FQN),
        h.bridge.clone(),
    );
    assert!(sweeper.sweep_once().await > 0);
    h
}

#[tokio::test]
async fn heartbeat_timeout_reports_schedule_to_close_when_retry_cannot_fit() {
    let h = heartbeat_timeout(2, 30 * SEC, false, None).await;
    let response = describe(&h).await;
    assert_eq!(
        response.info.as_ref().unwrap().last_failure,
        Some(timeout(
            WireTimeout::Heartbeat,
            "activity Heartbeat timeout",
            None,
            None
        ))
    );
    assert_outcome(
        &h,
        &response,
        RetryState::Timeout,
        timeout(WireTimeout::ScheduleToClose, EXPIRED, None, None),
    )
    .await;
}

#[tokio::test]
async fn heartbeat_details_surfaced_on_timeout() {
    let details = Some(payloads(b"progress before timeout"));
    let h = heartbeat_timeout(1, SEC, false, details.clone()).await;
    let response = describe(&h).await;
    let info = response.info.as_ref().unwrap();
    assert_eq!(info.heartbeat_details, details);
    let expected = timeout(
        WireTimeout::Heartbeat,
        "activity Heartbeat timeout",
        details,
        None,
    );
    assert_eq!(info.last_failure.as_ref(), Some(&expected));
    assert_outcome(&h, &response, RetryState::MaximumAttemptsReached, expected).await;
}

#[tokio::test]
async fn heartbeat_timeout_before_retry_omits_details_and_prior_failure() {
    let details = Some(payloads(b"progress on attempt two"));
    let h = heartbeat_timeout(3, SEC, true, details.clone()).await;
    let response = describe(&h).await;
    let info = response.info.unwrap();
    assert_eq!(info.attempt, 3);
    assert!(info.next_attempt_schedule_time.is_some());
    assert_eq!(info.heartbeat_details, details);
    assert_eq!(
        info.last_failure,
        Some(timeout(
            WireTimeout::Heartbeat,
            "activity Heartbeat timeout",
            None,
            None
        ))
    );
    assert!(response.outcome.is_none());
}

async fn fail_first_attempt(maximum_attempts: i32, failure: Option<Failure>) -> Harness {
    let h = Harness::new();
    let mut start = h.start_request(ID, RUN);
    start.maximum_attempts = maximum_attempts;
    h.bridge.start(start).await.unwrap();
    let token = h.poll(&mut Trace::default(), "worker").await;
    h.grpc
        .respond_activity_task_failed(Request::new(
            workflowservice::RespondActivityTaskFailedRequest {
                namespace: "default".into(),
                task_token: token,
                failure,
                ..Default::default()
            },
        ))
        .await
        .unwrap();
    h
}

#[tokio::test]
async fn standalone_by_id_failure_uses_outer_kind_and_exclusions() {
    let server = |non_retryable| {
        FailureInfo::ServerFailureInfo(tokeira_proto::failure::ServerFailureInfo { non_retryable })
    };
    let app = |non_retryable| {
        FailureInfo::ApplicationFailureInfo(tokeira_proto::failure::ApplicationFailureInfo {
            r#type: "Example".into(),
            non_retryable,
            ..Default::default()
        })
    };
    let timed_out = |kind: WireTimeout| {
        FailureInfo::TimeoutFailureInfo(TimeoutFailureInfo {
            timeout_type: kind as i32,
            ..Default::default()
        })
    };
    for (info, excluded, retry) in [
        (None, "", true),
        (
            Some(FailureInfo::CanceledFailureInfo(Default::default())),
            "",
            false,
        ),
        (
            Some(FailureInfo::TerminatedFailureInfo(Default::default())),
            "",
            false,
        ),
        (Some(timed_out(WireTimeout::StartToClose)), "", true),
        (Some(timed_out(WireTimeout::Heartbeat)), "", true),
        (
            Some(timed_out(WireTimeout::StartToClose)),
            "TemporalTimeout:StartToClose",
            false,
        ),
        (
            Some(timed_out(WireTimeout::Heartbeat)),
            "TemporalTimeout:Heartbeat",
            false,
        ),
        (Some(timed_out(WireTimeout::ScheduleToStart)), "", false),
        (Some(timed_out(WireTimeout::ScheduleToClose)), "", false),
        (Some(timed_out(WireTimeout::Unspecified)), "", false),
        (Some(server(false)), "", true),
        (Some(server(true)), "", false),
        (Some(app(false)), "", true),
        (Some(app(true)), "", false),
        (Some(app(false)), "Example", false),
        (
            Some(FailureInfo::ResetWorkflowFailureInfo(Default::default())),
            "",
            true,
        ),
        (
            Some(FailureInfo::ActivityFailureInfo(Default::default())),
            "",
            true,
        ),
        (
            Some(FailureInfo::ChildWorkflowExecutionFailureInfo(
                Default::default(),
            )),
            "",
            true,
        ),
        (
            Some(FailureInfo::NexusOperationExecutionFailureInfo(
                Default::default(),
            )),
            "",
            true,
        ),
        (
            Some(FailureInfo::NexusHandlerFailureInfo(Default::default())),
            "",
            true,
        ),
    ] {
        let h = Harness::new();
        let mut start = h.start_request(ID, RUN);
        let mut policy = defaulted_retry_policy(None);
        if !excluded.is_empty() {
            policy.non_retryable_error_types.push(excluded.into());
        }
        start.retry_policy = policy.encode_to_vec();
        h.bridge.start(start).await.unwrap();
        h.poll(&mut Trace::default(), "worker").await;
        let failure = Failure {
            message: "failure".into(),
            failure_info: info,
            ..Default::default()
        };
        h.grpc
            .respond_activity_task_failed_by_id(Request::new(
                workflowservice::RespondActivityTaskFailedByIdRequest {
                    namespace: "default".into(),
                    activity_id: ID.into(),
                    run_id: RUN.into(),
                    failure: Some(failure.clone()),
                    ..Default::default()
                },
            ))
            .await
            .unwrap();
        let response = describe(&h).await;
        let info = response.info.as_ref().unwrap();
        assert_eq!(info.last_failure.as_ref(), Some(&failure));
        assert_eq!(
            info.attempt,
            if retry { 2 } else { 1 },
            "{failure:?} {excluded}"
        );
        assert_eq!(info.next_attempt_schedule_time.is_some(), retry);
        if retry {
            assert!(response.outcome.is_none());
        } else {
            assert_outcome(&h, &response, RetryState::NonRetryableFailure, failure).await;
        }
    }
}

#[tokio::test]
async fn missing_worker_failure_uses_retry_budget() {
    let h = fail_first_attempt(1, None).await;
    let response = describe(&h).await;
    let expected = Failure {
        message: "activity task failed without failure details".into(),
        ..Default::default()
    };
    assert_eq!(
        response.info.as_ref().unwrap().last_failure.as_ref(),
        Some(&expected)
    );
    assert_outcome(&h, &response, RetryState::MaximumAttemptsReached, expected).await;

    let h = fail_first_attempt(3, None).await;
    let response = describe(&h).await;
    let info = response.info.unwrap();
    assert_eq!(info.attempt, 2);
    assert!(info.next_attempt_schedule_time.is_some());
    assert!(info.last_failure.is_none());
    assert!(response.outcome.is_none());
}

#[tokio::test]
async fn retry_failure_cap_applies_only_above_limit_and_before_close() {
    let mut failure = Failure {
        message: "x".repeat(4096),
        failure_info: Some(FailureInfo::ApplicationFailureInfo(Default::default())),
        ..Default::default()
    };
    let overhead = failure.encoded_len() - failure.message.len();
    failure.message.truncate(4096 - overhead);
    assert_eq!(failure.encoded_len(), 4096);
    let h = fail_first_attempt(3, Some(failure.clone())).await;
    assert_eq!(
        describe(&h).await.info.unwrap().last_failure.as_ref(),
        Some(&failure)
    );

    failure.message.push_str(&"x".repeat(1024));
    assert_eq!(failure.encoded_len(), 5120);
    let h = fail_first_attempt(1, Some(failure.clone())).await;
    let response = describe(&h).await;
    assert_eq!(
        response.info.as_ref().unwrap().last_failure.as_ref(),
        Some(&failure)
    );
    assert_outcome(
        &h,
        &response,
        RetryState::MaximumAttemptsReached,
        failure.clone(),
    )
    .await;

    let h = fail_first_attempt(3, Some(failure.clone())).await;
    let response = describe(&h).await;
    assert!(response.outcome.is_none());
    let retained = response.info.unwrap().last_failure.unwrap();
    assert!(retained.encoded_len() <= 4096);
    assert_eq!(retained.message, "Failure exceeds size limit.");
    assert!(
        matches!(retained.failure_info.as_ref(), Some(FailureInfo::ServerFailureInfo(info)) if !info.non_retryable)
    );
    let cause = retained.cause.as_deref().unwrap();
    assert_eq!(cause.failure_info, failure.failure_info);
    assert!(!cause.message.is_empty() && cause.message.len() < failure.message.len());
    assert!(failure.message.starts_with(&cause.message));

    h.advance(6 * SEC);
    let sweeper = ChasmTimerSweeper::new(h.engine.clone()).with_evaluator(
        tokeira_chasm::archetype_id_for_fqn(<ActivityExecution as tokeira_chasm::Component>::FQN),
        h.bridge.clone(),
    );
    assert!(sweeper.sweep_once().await > 0);
    let response = describe(&h).await;
    assert_eq!(
        response.info.as_ref().unwrap().last_failure.as_ref(),
        Some(&retained)
    );
    assert_outcome(
        &h,
        &response,
        RetryState::Timeout,
        timeout(
            WireTimeout::ScheduleToStart,
            "activity ScheduleToStart timeout",
            None,
            Some(retained),
        ),
    )
    .await;
}

#[tokio::test]
async fn legacy_retry_message_survives_schedule_timeout() {
    let h = Harness::new();
    let reference = h
        .bridge
        .start(h.start_request(ID, RUN))
        .await
        .unwrap()
        .reference;
    let engine = TypedEngine::<ActivityExecution>::new(h.engine.clone());
    engine
        .update(&reference, |activity, _| {
            let state =
                ActivityState::decode(&b"\x08\x01\x10\x02\x18\x02\x6a\x04boom"[..]).unwrap();
            assert_eq!(state.status(), ActivityStatus::Scheduled);
            assert_eq!(state.attempt, 2);
            assert!(state.failure_payload.is_empty() && state.attempt_failure_payload.is_none());
            *activity = ActivityExecution::new(state);
            Ok(())
        })
        .await
        .unwrap();
    let prior = Failure {
        message: "boom".into(),
        ..Default::default()
    };
    let before = describe(&h).await;
    assert_eq!(before.info.unwrap().last_failure.as_ref(), Some(&prior));
    assert!(before.outcome.is_none());
    engine
        .update(&reference, |activity, ctx| {
            let event = timeout_event(
                activity.activity_state().unwrap(),
                TimeoutType::ScheduleToClose,
                ctx.now_unix_nanos(),
            );
            activity.apply(event, ctx)
        })
        .await
        .unwrap();
    let after = describe(&h).await;
    assert_eq!(
        after.info.as_ref().unwrap().last_failure.as_ref(),
        Some(&prior)
    );
    assert_outcome(
        &h,
        &after,
        RetryState::Timeout,
        timeout(
            WireTimeout::ScheduleToClose,
            "activity ScheduleToClose timeout",
            None,
            Some(prior),
        ),
    )
    .await;
}

#[tokio::test]
async fn legacy_record_without_attempt_field_describes_its_stored_failure() {
    assert_legacy_closed_failure("legacy".into()).await;
}

async fn assert_legacy_closed_failure(message: String) {
    let h = Harness::new();
    let reference = h
        .bridge
        .start(h.start_request(ID, RUN))
        .await
        .unwrap()
        .reference;
    let failure = Failure {
        message,
        failure_info: Some(FailureInfo::ApplicationFailureInfo(Default::default())),
        ..Default::default()
    };
    TypedEngine::<ActivityExecution>::new(h.engine.clone())
        .update(&reference, |activity, _| {
            let mut state = activity.activity_state().unwrap().clone();
            state.set_status(ActivityStatus::Failed);
            state.failure = failure.message.clone();
            state.failure_payload = failure.encode_to_vec();
            assert!(state.attempt_failure_payload.is_none());
            *activity = ActivityExecution::new(state);
            Ok(())
        })
        .await
        .unwrap();
    let response = describe(&h).await;
    assert_eq!(
        response.info.as_ref().unwrap().last_failure.as_ref(),
        Some(&failure)
    );
    assert_outcome(&h, &response, RetryState::Unspecified, failure).await;
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    // Feature: v132-standalone-activities, Property 16: timeout outcomes
    // Schedule expiry cannot replace the attempt failure or become its own cause.
    #[test]
    fn timeout_outcomes(
        kind in prop::sample::select(vec![
            TimeoutType::ScheduleToStart, TimeoutType::ScheduleToClose,
            TimeoutType::StartToClose, TimeoutType::Heartbeat,
        ]),
        prior in prop::option::of("[a-z]{1,32}"),
        heartbeat in prop::option::of(prop::collection::vec(any::<u8>(), 1..64)),
        decision in prop::sample::select(vec![
            RetryState::InProgress, RetryState::MaximumAttemptsReached, RetryState::Timeout,
        ]),
        legacy in any::<bool>(),
    ) {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            let h = Harness::new();
            if legacy && let Some(message) = &prior {
                assert_legacy_closed_failure(message.clone()).await;
            }
            let prior = prior.map(|message| Failure {
                message,
                failure_info: (!legacy).then(|| FailureInfo::ApplicationFailureInfo(Default::default())),
                ..Default::default()
            });
            let details = heartbeat.map(|bytes| payloads(&bytes));
            let (wire, message, schedule) = match kind {
                TimeoutType::ScheduleToStart => (WireTimeout::ScheduleToStart, "activity ScheduleToStart timeout", true),
                TimeoutType::ScheduleToClose => (WireTimeout::ScheduleToClose, "activity ScheduleToClose timeout", true),
                TimeoutType::StartToClose => (WireTimeout::StartToClose, "activity StartToClose timeout", false),
                TimeoutType::Heartbeat => (WireTimeout::Heartbeat, "activity Heartbeat timeout", false),
            };
            let reference = h.bridge.start(h.start_request(ID, RUN)).await.unwrap().reference;
            TypedEngine::<ActivityExecution>::new(h.engine.clone()).update(&reference, |activity, ctx| {
                let mut state = activity.activity_state().unwrap().clone();
                if !schedule {
                    state.set_status(ActivityStatus::Started);
                }
                if let Some(failure) = &prior {
                    state.attempt = 2;
                    state.failure = failure.message.clone();
                    if !legacy {
                        state.attempt_failure_payload = Some(failure.encode_to_vec());
                    }
                }
                state.last_heartbeat_details = details.as_ref().map(prost::Message::encode_to_vec).unwrap_or_default();
                state.maximum_attempts = if decision == RetryState::MaximumAttemptsReached { state.attempt } else { 0 };
                state.retry_initial_interval_nanos = if decision == RetryState::Timeout { 60 * SEC } else { SEC };
                let event = timeout_event(&state, kind, ctx.now_unix_nanos());
                *activity = ActivityExecution::new(state);
                activity.apply(event, ctx)
            }).await.unwrap();
            let response = describe(&h).await;
            let info = response.info.as_ref().unwrap();
            prop_assert_eq!(&info.heartbeat_details, &details);
            let enriched = timeout(wire, message, details.clone(), prior.clone());
            if schedule {
                prop_assert_eq!(&info.last_failure, &prior);
                assert_outcome(&h, &response, RetryState::Timeout, enriched).await;
            } else if decision == RetryState::InProgress {
                prop_assert_eq!(info.last_failure.clone(), Some(timeout(wire, message, None, None)));
                prop_assert!(response.outcome.is_none());
            } else {
                prop_assert_eq!(info.last_failure.as_ref(), Some(&enriched));
                if decision == RetryState::Timeout {
                    let expired = timeout(WireTimeout::ScheduleToClose, EXPIRED, details, prior);
                    assert_outcome(&h, &response, RetryState::Timeout, expired).await;
                } else {
                    assert_outcome(&h, &response, RetryState::MaximumAttemptsReached, enriched).await;
                }
            }
            Ok(())
        })?;
    }
}
