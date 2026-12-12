//! Retry classification on the encoded failure and retry policy saved by the edge.

use super::*;
use proptest::prelude::*;
use tokeira_proto::{
    common::RetryPolicy,
    failure::{ApplicationFailureInfo, ServerFailureInfo, TimeoutFailureInfo},
};

// An independent decision table for the outer failure only
// (common/retrypolicy/retry_policy.go:27-63 @ v1.32.0).
fn reference(failure: Option<&Failure>, excluded: &[String]) -> bool {
    let Some(info) = failure.and_then(|f| f.failure_info.as_ref()) else {
        return true;
    };
    if matches!(
        info,
        FailureInfo::CanceledFailureInfo(_) | FailureInfo::TerminatedFailureInfo(_)
    ) {
        return false;
    }
    if let FailureInfo::TimeoutFailureInfo(timeout) = info {
        return matches!(
            timeout.timeout_type(),
            TimeoutType::Heartbeat | TimeoutType::StartToClose
        ) && !excluded.contains(&format!("TemporalTimeout:{:?}", timeout.timeout_type()));
    }
    if let FailureInfo::ServerFailureInfo(server) = info {
        return !server.non_retryable;
    }
    if let FailureInfo::ApplicationFailureInfo(app) = info {
        return !app.non_retryable && !excluded.contains(&app.r#type);
    }
    true
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]
    // Feature: v132-standalone-activities, Property 17: worker failure retryability
    // The stored wire form preserves the retry decision and eligible delay override.
    #[test]
    fn worker_failure_retryability(
        kind in 0u8..12,
        non_retryable in any::<bool>(),
        timeout_type in -1i32..7,
        name in prop::sample::select(vec!["", "Retry", "Stop"]),
        excluded in prop::collection::vec(prop::sample::select(vec![
            "", "Stop", "Other", "TemporalTimeout:StartToClose", "TemporalTimeout:Heartbeat",
            "TemporalTimeout:ScheduleToStart", "TemporalTimeout:heartbeat",
        ]), 0..8),
        delay in 0i32..100_000,
    ) {
        let info = match kind {
            0 | 1 => None,
            2 => Some(FailureInfo::ApplicationFailureInfo(ApplicationFailureInfo {
                r#type: name.into(), non_retryable,
                next_retry_delay: Some(prost_types::Duration { seconds: 0, nanos: delay }),
                ..Default::default()
            })),
            3 => Some(FailureInfo::ServerFailureInfo(ServerFailureInfo { non_retryable })),
            4 => Some(FailureInfo::TimeoutFailureInfo(TimeoutFailureInfo {
                timeout_type, ..Default::default()
            })),
            5 => Some(FailureInfo::CanceledFailureInfo(Default::default())),
            6 => Some(FailureInfo::TerminatedFailureInfo(Default::default())),
            7 => Some(FailureInfo::ResetWorkflowFailureInfo(Default::default())),
            8 => Some(FailureInfo::ActivityFailureInfo(Default::default())),
            9 => Some(FailureInfo::ChildWorkflowExecutionFailureInfo(Default::default())),
            10 => Some(FailureInfo::NexusOperationExecutionFailureInfo(Default::default())),
            _ => Some(FailureInfo::NexusHandlerFailureInfo(Default::default())),
        };
        let failure = (kind != 0).then(|| Failure {
            message: "failed".into(),
            failure_info: info,
            cause: Some(Box::new(Failure {
                failure_info: Some(FailureInfo::TerminatedFailureInfo(Default::default())),
                ..Default::default()
            })),
            ..Default::default()
        });
        let policy = RetryPolicy {
            non_retryable_error_types: excluded.into_iter().map(String::from).collect(),
            ..Default::default()
        };
        let retry = reference(failure.as_ref(), &policy.non_retryable_error_types);
        let bytes = failure.as_ref().map(prost::Message::encode_to_vec).unwrap_or_default();
        let expected_delay = if retry && kind == 2 { i64::from(delay) } else { 0 };
        prop_assert_eq!(classify_worker_failure(&bytes, &policy.encode_to_vec()), (retry, expected_delay));
    }
}
