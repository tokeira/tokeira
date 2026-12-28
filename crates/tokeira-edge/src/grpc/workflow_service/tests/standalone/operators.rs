//! Wire checks for activity operators with and without a standalone bridge.

use super::*;
use crate::grpc::admin_service::AdminServiceGrpc;
use tokeira_proto::{
    adminservice::{DescribeMutableStateRequest, admin_service_server::AdminService as _},
    common::{RetryPolicy, WorkflowExecution},
    public::temporal::api::update::v1 as update,
};
use workflowservice::{
    PauseActivityExecutionRequest, PauseActivityRequest, ResetActivityExecutionRequest,
    ResetActivityRequest, UnpauseActivityExecutionRequest, UnpauseActivityRequest,
    UpdateActivityExecutionOptionsRequest, UpdateActivityOptionsRequest, pause_activity_request,
    reset_activity_request, unpause_activity_request, update_activity_options_request,
    update_activity_options_request::Activity,
};

const INTERVAL_ERROR: &str = "MaximumInterval cannot be less than InitialInterval on retry policy.";

async fn update_retry_policy(
    grpc: &WorkflowServiceGrpc,
    execution: &WorkflowExecution,
    target: Activity,
    embedded: bool,
    paths: &[&str],
    policy: RetryPolicy,
) -> Result<RetryPolicy, Status> {
    let activity_options = Some(activity_v1::ActivityOptions {
        retry_policy: Some(policy),
        ..Default::default()
    });
    let update_mask = Some(prost_types::FieldMask {
        paths: paths.iter().map(|s| s.to_string()).collect(),
    });
    let options = if embedded {
        let Activity::Id(activity_id) = target else {
            panic!("execution requires one activity")
        };
        grpc.update_activity_execution_options(Request::new(
            UpdateActivityExecutionOptionsRequest {
                namespace: "default".into(),
                workflow_id: execution.workflow_id.clone(),
                run_id: execution.run_id.clone(),
                activity_id,
                activity_options,
                update_mask,
                ..Default::default()
            },
        ))
        .await?
        .into_inner()
        .activity_options
    } else {
        grpc.update_activity_options(Request::new(UpdateActivityOptionsRequest {
            namespace: "default".into(),
            execution: Some(execution.clone()),
            activity: Some(target),
            activity_options,
            update_mask,
            ..Default::default()
        }))
        .await?
        .into_inner()
        .activity_options
    };
    Ok(options.unwrap().retry_policy.unwrap())
}

#[tokio::test]
async fn activity_retry_mask_returns_merged_policy_but_persists_only_numbers() -> Result<()> {
    let (service, runtime, wf, run, token) =
        crate::workflow_service::started_heartbeat_activity().await?;
    let grpc = WorkflowServiceGrpc::new(service);
    let execution = WorkflowExecution {
        workflow_id: wf.0,
        run_id: run.0.to_string(),
    };
    let target = Activity::Id(token.activity_id.clone());
    let mut policy = RetryPolicy {
        initial_interval: Some(prost_types::Duration {
            seconds: 2,
            nanos: 0,
        }),
        maximum_interval: Some(prost_types::Duration {
            seconds: 20,
            nanos: 0,
        }),
        maximum_attempts: 7,
        backoff_coefficient: 3.0,
        non_retryable_error_types: vec!["ignored".into()],
    };
    for path in [
        "retry_policy",
        "retryPolicy.initialInterval",
        "retry_policy.maximum_interval",
        "retryPolicy.maximumAttempts",
        "retry_policy.backoff_coefficient",
        "retry_policy.non_retryable_error_types",
    ] {
        match path {
            "retryPolicy.initialInterval" => policy.initial_interval.as_mut().unwrap().seconds = 3,
            "retry_policy.maximum_interval" => {
                policy.maximum_interval.as_mut().unwrap().seconds = 30
            }
            "retryPolicy.maximumAttempts" => policy.maximum_attempts = 8,
            "retry_policy.backoff_coefficient" => policy.backoff_coefficient = 4.0,
            _ => {}
        }
        let answer = update_retry_policy(
            &grpc,
            &execution,
            target.clone(),
            false,
            &[path],
            policy.clone(),
        )
        .await?;
        let mut expected = policy.clone();
        if path != "retry_policy" {
            expected.non_retryable_error_types.clear();
        }
        assert_eq!(answer, expected, "{path}");
        let LoadedRun::Existing(state) = runtime.repo().load_run(token.run_key).await? else {
            unreachable!()
        };
        let stored = state.activities[&token.activity_id]
            .retry_policy
            .as_ref()
            .unwrap();
        assert!(stored.non_retryable_error_types.is_empty(), "{path}");
        assert_eq!(stored.maximum_attempts, policy.maximum_attempts as u32);
    }
    let restored = grpc
        .update_activity_options(Request::new(UpdateActivityOptionsRequest {
            namespace: "default".into(),
            execution: Some(execution),
            activity: Some(target),
            restore_original: true,
            ..Default::default()
        }))
        .await?
        .into_inner()
        .activity_options
        .unwrap();
    assert_eq!(restored.task_queue.unwrap().name, "activity-q");
    assert_eq!(restored.heartbeat_timeout.unwrap().seconds, 20);
    let original = restored.retry_policy.unwrap();
    assert_eq!(original.initial_interval.unwrap().seconds, 1);
    assert_eq!(original.maximum_attempts, 0);
    assert_eq!(original.backoff_coefficient, 2.0);
    Ok(())
}

#[tokio::test]
async fn restore_activity_options_repeated_request_id_uses_current_selection() -> Result<()> {
    let (service, runtime, wf, run, token) =
        crate::workflow_service::started_workflow_activities(&[1, 10]).await?;
    let grpc = WorkflowServiceGrpc::new(service);
    let restore = || {
        let mut request = Request::new(UpdateActivityOptionsRequest {
            namespace: "default".into(),
            execution: Some(WorkflowExecution {
                workflow_id: wf.0.clone(),
                run_id: run.0.to_string(),
            }),
            activity: Some(Activity::MatchAll(true)),
            restore_original: true,
            ..Default::default()
        });
        request
            .metadata_mut()
            .insert("x-request-id", "restore-all".parse().unwrap());
        request
    };
    // Each call is carried out, also with the ID of an earlier one
    // (service/history/api/updateactivityoptions/api.go:56-90 @ v1.32.0).
    for (activity, seconds) in [("activity-2", 10), ("activity-1", 1)] {
        let LoadedRun::Existing(before) = runtime.repo().load_run(token.run_key).await? else {
            unreachable!()
        };
        let response = grpc.update_activity_options(restore()).await?.into_inner();
        let policy = response.activity_options.unwrap().retry_policy.unwrap();
        assert_eq!(policy.initial_interval.unwrap().seconds, seconds);
        let LoadedRun::Existing(after) = runtime.repo().load_run(token.run_key).await? else {
            unreachable!()
        };
        assert_eq!(after.transition_seq.0, before.transition_seq.0 + 1);
        runtime
            .complete_activity_task_by_id(
                token.run_key,
                activity,
                Default::default(),
                None,
                RequestContext {
                    request_id: tokeira_types::RequestId(format!("complete-{activity}")),
                    ..RequestContext::unattributed(OffsetDateTime::now_utc())
                },
            )
            .await?;
    }
    let error = grpc.update_activity_options(restore()).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::NotFound);
    assert_eq!(
        error.message(),
        "Can't find pending activity with such ID. Invalid activityID or activity already completed"
    );
    Ok(())
}

#[tokio::test]
async fn retry_policy_replacement_depends_on_api_and_mask() -> Result<()> {
    let (service, runtime, wf, run, token) =
        crate::workflow_service::started_heartbeat_activity().await?;
    let grpc = WorkflowServiceGrpc::new(service);
    let execution = WorkflowExecution {
        workflow_id: wf.0,
        run_id: run.0.to_string(),
    };
    let target = Activity::Id(token.activity_id);
    let policy = RetryPolicy {
        initial_interval: Some(prost_types::Duration {
            seconds: 10,
            nanos: 0,
        }),
        maximum_interval: Some(prost_types::Duration {
            seconds: 1,
            nanos: 0,
        }),
        backoff_coefficient: 2.0,
        maximum_attempts: 3,
        ..Default::default()
    };
    let before = runtime.repo().load_run(token.run_key).await?;
    for (embedded, paths) in [
        (true, &["retry_policy"][..]),
        (
            false,
            &["retry_policy", "retry_policy.maximum_interval"][..],
        ),
    ] {
        let error = update_retry_policy(
            &grpc,
            &execution,
            target.clone(),
            embedded,
            paths,
            policy.clone(),
        )
        .await
        .unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert_eq!(error.message(), INTERVAL_ERROR);
        assert_eq!(runtime.repo().load_run(token.run_key).await?, before);
    }
    let invalid_type = RetryPolicy {
        maximum_interval: None,
        non_retryable_error_types: vec!["TemporalTimeout:Unknown".into()],
        ..policy.clone()
    };
    let error = update_retry_policy(
        &grpc,
        &execution,
        target.clone(),
        false,
        &["retry_policy", "retry_policy.maximum_attempts"],
        invalid_type,
    )
    .await
    .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert_eq!(error.message(), "Invalid timeout type value: Unknown.");
    assert_eq!(runtime.repo().load_run(token.run_key).await?, before);
    let accepted = update_retry_policy(
        &grpc,
        &execution,
        target.clone(),
        false,
        &["retry_policy"],
        policy.clone(),
    )
    .await?;
    assert_eq!(accepted, policy);
    let defaulted = update_retry_policy(
        &grpc,
        &execution,
        target,
        true,
        &["retry_policy"],
        RetryPolicy::default(),
    )
    .await?;
    assert_eq!(defaulted.initial_interval.unwrap().seconds, 1);
    assert_eq!(defaulted.maximum_interval.unwrap().seconds, 100);
    assert_eq!(defaulted.backoff_coefficient, 2.0);
    Ok(())
}

#[tokio::test]
async fn retry_policy_subfield_rejection_preserves_every_target() -> Result<()> {
    let (service, runtime, wf, run, token) =
        crate::workflow_service::started_workflow_activities(&[1, 10]).await?;
    let grpc = WorkflowServiceGrpc::new(service);
    let execution = WorkflowExecution {
        workflow_id: wf.0,
        run_id: run.0.to_string(),
    };
    let before = runtime.repo().load_run(token.run_key).await?;
    for (embedded, target) in [
        (true, Activity::Id("activity-2".into())),
        (false, Activity::Id("activity-2".into())),
        (false, Activity::Type("activity-type".into())),
        (false, Activity::MatchAll(true)),
    ] {
        let policy = RetryPolicy {
            maximum_interval: Some(prost_types::Duration {
                seconds: 1,
                nanos: 0,
            }),
            ..Default::default()
        };
        let error = update_retry_policy(
            &grpc,
            &execution,
            target,
            embedded,
            &["retry_policy.maximum_interval"],
            policy,
        )
        .await
        .unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert_eq!(error.message(), INTERVAL_ERROR);
        assert_eq!(runtime.repo().load_run(token.run_key).await?, before);
    }
    Ok(())
}

#[tokio::test]
async fn retry_policy_validates_only_selected_fields_in_server_order() -> Result<()> {
    let (service, runtime, wf, run, token) =
        crate::workflow_service::started_heartbeat_activity().await?;
    let grpc = WorkflowServiceGrpc::new(service);
    let execution = WorkflowExecution {
        workflow_id: wf.0,
        run_id: run.0.to_string(),
    };
    let target = Activity::Id(token.activity_id);
    let bad = RetryPolicy {
        initial_interval: Some(prost_types::Duration {
            seconds: 1,
            nanos: -1,
        }),
        backoff_coefficient: 0.0,
        maximum_interval: Some(prost_types::Duration {
            seconds: -1,
            nanos: 0,
        }),
        maximum_attempts: -1,
        ..Default::default()
    };
    let before = runtime.repo().load_run(token.run_key).await?;
    for (path, expected) in [
        (
            "retry_policy.initial_interval",
            "invalid InitialInterval set on retry policy: duration has seconds and nanos with different signs",
        ),
        (
            "retryPolicy.backoffCoefficient",
            "BackoffCoefficient cannot be less than 1 on retry policy.",
        ),
        (
            "retry_policy.maximum_interval",
            "invalid MaximumInterval set on retry policy: negative duration",
        ),
        (
            "retry_policy.maximum_attempts",
            "MaximumAttempts cannot be negative on retry policy.",
        ),
    ] {
        for embedded in [false, true] {
            let error = update_retry_policy(
                &grpc,
                &execution,
                target.clone(),
                embedded,
                &[path],
                bad.clone(),
            )
            .await
            .unwrap_err();
            assert_eq!(error.code(), tonic::Code::InvalidArgument);
            assert_eq!(error.message(), expected);
            assert_eq!(runtime.repo().load_run(token.run_key).await?, before);
        }
    }
    let policy = RetryPolicy {
        maximum_attempts: 1,
        ..Default::default()
    };
    update_retry_policy(
        &grpc,
        &execution,
        target.clone(),
        true,
        &["retry_policy"],
        policy,
    )
    .await?;
    let accepted = update_retry_policy(
        &grpc,
        &execution,
        target.clone(),
        false,
        &["retry_policy.backoff_coefficient"],
        bad.clone(),
    )
    .await?;
    assert_eq!(accepted.backoff_coefficient, 0.0);
    let error = update_retry_policy(
        &grpc,
        &execution,
        target,
        true,
        &["retry_policy.backoff_coefficient"],
        bad,
    )
    .await
    .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert_eq!(
        error.message(),
        "BackoffCoefficient cannot be less than 1 on retry policy."
    );
    Ok(())
}

async fn operator_errors(
    grpc: &WorkflowServiceGrpc,
    workflow: &str,
    id: &str,
    request: &str,
    identity: &str,
    run: &str,
) -> [Status; 4] {
    let bad = Some(prost_types::Duration {
        seconds: 1,
        nanos: -1,
    });
    [
        grpc.pause_activity_execution(Request::new(PauseActivityExecutionRequest {
            namespace: "default".into(),
            workflow_id: workflow.into(),
            activity_id: id.into(),
            request_id: request.into(),
            identity: identity.into(),
            run_id: run.into(),
            ..Default::default()
        }))
        .await
        .unwrap_err(),
        grpc.unpause_activity_execution(Request::new(UnpauseActivityExecutionRequest {
            namespace: "default".into(),
            workflow_id: workflow.into(),
            activity_id: id.into(),
            request_id: request.into(),
            identity: identity.into(),
            run_id: run.into(),
            jitter: bad,
            ..Default::default()
        }))
        .await
        .unwrap_err(),
        grpc.reset_activity_execution(Request::new(ResetActivityExecutionRequest {
            namespace: "default".into(),
            workflow_id: workflow.into(),
            activity_id: id.into(),
            request_id: request.into(),
            identity: identity.into(),
            run_id: run.into(),
            jitter: bad,
            ..Default::default()
        }))
        .await
        .unwrap_err(),
        grpc.update_activity_execution_options(Request::new(
            UpdateActivityExecutionOptionsRequest {
                namespace: "default".into(),
                workflow_id: workflow.into(),
                activity_id: id.into(),
                request_id: request.into(),
                identity: identity.into(),
                run_id: run.into(),
                ..Default::default()
            },
        ))
        .await
        .unwrap_err(),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]
    // Feature: v132-standalone-activities, Property 3: the standalone path refuses without looking
    // Invalid ids, options and durations never reach the validators on a standalone target.
    #[test]
    fn standalone_operator_refusal(enabled in any::<bool>(), id in any::<String>(), long in any::<bool>(), run in any::<String>()) {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap()
            .block_on(check_standalone_operator_refusal(enabled, id, long, run));
    }

    // Feature: v132-standalone-activities, Property 4: embedded path validation order
    // A later malformed field cannot hide an earlier id or identity error.
    #[test]
    fn embedded_operator_order(request in any::<bool>(), id in 0..3u8, identity in any::<bool>(), invalid_run in any::<bool>()) {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap()
            .block_on(check_embedded_operator_order(request, id, identity, invalid_run));
    }

    // Feature: v132-standalone-activities, Property 5: embedded path equals the legacy RPC
    // The two wire forms produce the same pause, reset and options on a running activity.
    #[test]
    fn embedded_matches_legacy(id in "[a-z]{1,8}", keep in any::<bool>(), clear in any::<bool>(), exact in any::<bool>(), seconds in 2i64..60) {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap()
            .block_on(check_embedded_matches_legacy(id, keep, clear, exact, seconds));
    }
}

async fn check_standalone_operator_refusal(enabled: bool, id: String, long: bool, run: String) {
    let h = Harness::with_config(ActivityConfig {
        enable_standalone: enabled,
        ..Default::default()
    });
    let request = if long {
        "x".repeat(1001)
    } else {
        String::new()
    };
    for error in operator_errors(&h.grpc, "", &id, &request, "", &run).await {
        assert_eq!(error.code(), tonic::Code::Unimplemented);
        assert_eq!(
            error.message(),
            if enabled {
                "Standalone activity operator commands are disabled"
            } else {
                "Standalone activity is disabled"
            }
        );
    }
}

async fn check_embedded_operator_order(request: bool, id: u8, identity: bool, invalid_run: bool) {
    let h = Harness::new();
    let long = "é".repeat(501);
    let errors = operator_errors(
        &h.grpc,
        "wf",
        ["", "a", &long][id as usize],
        if request { &long } else { "" },
        if identity { &long } else { "" },
        if invalid_run { "bad" } else { "" },
    )
    .await;
    let expected = if request {
        "request ID exceeds length limit. Length=1002 Limit=1000"
    } else if id == 0 {
        "activity ID is required"
    } else if id == 2 {
        "activity ID exceeds length limit. Length=1002 Limit=1000"
    } else if identity {
        "identity exceeds length limit. Length=1002 Limit=1000"
    } else if invalid_run {
        "invalid run id: must be a valid UUID"
    } else {
        ""
    };
    for (i, error) in errors.iter().enumerate() {
        if expected.is_empty() && i == 0 {
            assert_eq!(error.code(), tonic::Code::NotFound);
            continue;
        }
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert_eq!(
            error.message(),
            if !expected.is_empty() {
                expected
            } else if i == 3 {
                "ActivityOptions are not provided"
            } else {
                "invalid jitter: duration has seconds and nanos with different signs"
            }
        );
    }
}

async fn check_embedded_matches_legacy(
    id: String,
    keep: bool,
    clear: bool,
    exact: bool,
    seconds: i64,
) {
    let mut observed = Vec::new();
    for embedded in [false, true] {
        let (service, runtime, wf, run, token) =
            crate::workflow_service::started_heartbeat_activity()
                .await
                .unwrap();
        let grpc = WorkflowServiceGrpc::new(service);
        let run_id = if exact {
            run.0.to_string()
        } else {
            String::new()
        };
        let execution = Some(WorkflowExecution {
            workflow_id: wf.0.clone(),
            run_id: run_id.clone(),
        });
        let activity = token.activity_id;
        let options = Some(activity_v1::ActivityOptions {
            heartbeat_timeout: Some(prost_types::Duration { seconds, nanos: 0 }),
            ..Default::default()
        });
        let mask = Some(prost_types::FieldMask {
            paths: vec!["heartbeat_timeout".into()],
        });
        let updated = if embedded {
            grpc.pause_activity_execution(Request::new(PauseActivityExecutionRequest {
                namespace: "default".into(),
                workflow_id: wf.0.clone(),
                run_id: run_id.clone(),
                activity_id: activity.clone(),
                request_id: id.clone(),
                identity: "client".into(),
                reason: "wait".into(),
                ..Default::default()
            }))
            .await
            .unwrap();
            grpc.update_activity_execution_options(Request::new(
                UpdateActivityExecutionOptionsRequest {
                    namespace: "default".into(),
                    workflow_id: wf.0.clone(),
                    run_id: run_id.clone(),
                    activity_id: activity.clone(),
                    activity_options: options,
                    update_mask: mask,
                    ..Default::default()
                },
            ))
            .await
            .unwrap()
            .into_inner()
            .activity_options
        } else {
            grpc.pause_activity(Request::new(PauseActivityRequest {
                namespace: "default".into(),
                execution: execution.clone(),
                activity: Some(pause_activity_request::Activity::Id(activity.clone())),
                request_id: id.clone(),
                identity: "client".into(),
                reason: "wait".into(),
            }))
            .await
            .unwrap();
            grpc.update_activity_options(Request::new(UpdateActivityOptionsRequest {
                namespace: "default".into(),
                execution: execution.clone(),
                activity: Some(update_activity_options_request::Activity::Id(
                    activity.clone(),
                )),
                activity_options: options,
                update_mask: mask,
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner()
            .activity_options
        };
        let LoadedRun::Existing(state) = runtime.repo().load_run(token.run_key).await.unwrap()
        else {
            panic!("missing run")
        };
        let paused = &state.activities[&activity];
        assert_eq!(paused.pause_request_id, id);
        let info = paused.pause_info.as_ref().unwrap();
        assert_eq!(
            (info.identity.as_str(), info.reason.as_str()),
            ("client", "wait")
        );
        if embedded {
            grpc.reset_activity_execution(Request::new(ResetActivityExecutionRequest {
                namespace: "default".into(),
                workflow_id: wf.0.clone(),
                run_id: run_id.clone(),
                activity_id: activity.clone(),
                keep_paused: keep,
                reset_heartbeat: clear,
                ..Default::default()
            }))
            .await
            .unwrap();
        } else {
            grpc.reset_activity(Request::new(ResetActivityRequest {
                namespace: "default".into(),
                execution: execution.clone(),
                activity: Some(reset_activity_request::Activity::Id(activity.clone())),
                keep_paused: keep,
                reset_heartbeat: clear,
                ..Default::default()
            }))
            .await
            .unwrap();
        }
        let LoadedRun::Existing(state) = runtime.repo().load_run(token.run_key).await.unwrap()
        else {
            panic!("missing run")
        };
        let reset = &state.activities[&activity];
        assert_eq!(reset.pause_info.is_some(), keep);
        assert_eq!(reset.reset_heartbeats, clear);
        if embedded {
            grpc.unpause_activity_execution(Request::new(UnpauseActivityExecutionRequest {
                namespace: "default".into(),
                workflow_id: wf.0,
                run_id,
                activity_id: activity.clone(),
                ..Default::default()
            }))
            .await
            .unwrap();
        } else {
            grpc.unpause_activity(Request::new(UnpauseActivityRequest {
                namespace: "default".into(),
                execution,
                activity: Some(unpause_activity_request::Activity::Id(activity.clone())),
                ..Default::default()
            }))
            .await
            .unwrap();
        }
        let LoadedRun::Existing(state) = runtime.repo().load_run(token.run_key).await.unwrap()
        else {
            panic!("missing run")
        };
        let after = &state.activities[&activity];
        assert!(after.pause_info.is_none() && after.pause_request_id.is_empty());
        observed.push((updated, after.stamp, after.attempt, after.heartbeat_timeout));
    }
    assert_eq!(observed[0], observed[1]);
}

#[tokio::test]
async fn reset_heartbeat_reaches_workflow_activity() -> Result<()> {
    for started in [false, true] {
        for clear in [false, true] {
            let (service, runtime, wf, _, token) =
                crate::workflow_service::started_heartbeat_activity().await?;
            let grpc = WorkflowServiceGrpc::new(service);
            let task_token =
                crate::task_token::encode(&token, tokeira_types::DEFAULT_NAMESPACE_ID)?;
            grpc.record_activity_task_heartbeat(Request::new(
                workflowservice::RecordActivityTaskHeartbeatRequest {
                    namespace: "default".into(),
                    task_token: task_token.clone(),
                    details: Some(payloads(b"progress")),
                    ..Default::default()
                },
            ))
            .await?;
            if !started {
                token_action(&grpc, task_token.clone(), 1).await?;
            }
            grpc.reset_activity_execution(Request::new(ResetActivityExecutionRequest {
                namespace: "default".into(),
                workflow_id: wf.0,
                activity_id: token.activity_id.clone(),
                reset_heartbeat: clear,
                ..Default::default()
            }))
            .await?;
            if started {
                let LoadedRun::Existing(run) = runtime.repo().load_run(token.run_key).await? else {
                    panic!("missing run")
                };
                assert!(
                    run.activities[&token.activity_id]
                        .heartbeat_details
                        .is_some()
                );
                token_action(&grpc, task_token, 1).await?;
            }
            let LoadedRun::Existing(run) = runtime.repo().load_run(token.run_key).await? else {
                panic!("missing run")
            };
            assert_eq!(
                run.activities[&token.activity_id]
                    .heartbeat_details
                    .is_none(),
                clear
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn pause_ownership_and_closed_workflow_errors() -> Result<()> {
    let (service, runtime, wf, run, token) =
        crate::workflow_service::started_heartbeat_activity().await?;
    let grpc = WorkflowServiceGrpc::new(service);
    let pause = |id: &str| {
        Request::new(PauseActivityExecutionRequest {
            namespace: "default".into(),
            workflow_id: wf.0.clone(),
            activity_id: token.activity_id.clone(),
            request_id: id.into(),
            ..Default::default()
        })
    };
    grpc.pause_activity_execution(pause("one")).await?;
    grpc.pause_activity_execution(pause("one")).await?;
    for id in ["two", ""] {
        let error = grpc.pause_activity_execution(pause(id)).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert_eq!(error.message(), "activity is already paused");
    }
    let execution = Some(WorkflowExecution {
        workflow_id: wf.0.clone(),
        run_id: run.0.to_string(),
    });
    grpc.unpause_activity(Request::new(UnpauseActivityRequest {
        namespace: "default".into(),
        execution,
        activity: Some(unpause_activity_request::Activity::UnpauseAll(true)),
        ..Default::default()
    }))
    .await?;
    grpc.pause_activity_execution(pause("one")).await?;
    let now = OffsetDateTime::now_utc();
    runtime
        .terminate_workflow(
            tokeira_types::ExecutionRef {
                namespace_id: tokeira_types::DEFAULT_NAMESPACE_ID,
                workflow_id: wf.clone(),
                run_id: Some(run),
            },
            tokeira_kernel::TerminateRequest {
                first_execution_run_id: None,
                reason: "done".into(),
                identity: "client".into(),
                details: None,
                links: Vec::new(),
                request: RequestContext::unattributed(now),
                now,
            },
        )
        .await?;
    let errors = [
        grpc.pause_activity_execution(pause("one"))
            .await
            .unwrap_err(),
        grpc.unpause_activity_execution(Request::new(UnpauseActivityExecutionRequest {
            namespace: "default".into(),
            workflow_id: wf.0.clone(),
            activity_id: token.activity_id.clone(),
            ..Default::default()
        }))
        .await
        .unwrap_err(),
        grpc.reset_activity_execution(Request::new(ResetActivityExecutionRequest {
            namespace: "default".into(),
            workflow_id: wf.0.clone(),
            activity_id: token.activity_id.clone(),
            ..Default::default()
        }))
        .await
        .unwrap_err(),
        grpc.update_activity_execution_options(Request::new(
            UpdateActivityExecutionOptionsRequest {
                namespace: "default".into(),
                workflow_id: wf.0,
                activity_id: token.activity_id,
                activity_options: Some(Default::default()),
                update_mask: Some(prost_types::FieldMask {
                    paths: vec!["heartbeat_timeout".into()],
                }),
                ..Default::default()
            },
        ))
        .await
        .unwrap_err(),
    ];
    for error in errors {
        assert_eq!(error.code(), tonic::Code::NotFound);
        assert_eq!(error.message(), "workflow execution already completed");
    }
    Ok(())
}

// These calls leave a run ID's form to the workflow's history, which takes
// any form google/uuid validates, an upper-case URN prefix included, and
// refuses the rest as it loads the run
// (service/history/api/pauseactivity/api.go:26-33;
// service/history/api/pollupdate/api.go:29-36;
// service/history/workflow/cache/cache.go:435-437 @ v1.32.0).
#[tokio::test]
async fn activity_operators_and_update_polls_take_every_form_history_validates() -> Result<()> {
    let (service, runtime, wf, run, token) =
        crate::workflow_service::started_heartbeat_activity().await?;
    let grpc = WorkflowServiceGrpc::new(service);
    let upper_urn = format!("URN:UUID:{}", run.0.to_string().to_uppercase());
    let unbraced = format!("x{}y", run.0);
    grpc.pause_activity_execution(Request::new(PauseActivityExecutionRequest {
        namespace: "default".into(),
        workflow_id: wf.0.clone(),
        run_id: upper_urn.clone(),
        activity_id: token.activity_id.clone(),
        identity: "client".into(),
        ..Default::default()
    }))
    .await?;
    grpc.unpause_activity(Request::new(UnpauseActivityRequest {
        namespace: "default".into(),
        execution: Some(WorkflowExecution {
            workflow_id: wf.0.clone(),
            run_id: upper_urn.clone(),
        }),
        activity: Some(unpause_activity_request::Activity::Id(
            token.activity_id.clone(),
        )),
        ..Default::default()
    }))
    .await?;
    let LoadedRun::Existing(state) = runtime.repo().load_run(token.run_key).await? else {
        panic!("missing run")
    };
    assert!(state.activities[&token.activity_id].pause_info.is_none());
    let refused = grpc
        .pause_activity(Request::new(PauseActivityRequest {
            namespace: "default".into(),
            execution: Some(WorkflowExecution {
                workflow_id: wf.0.clone(),
                run_id: unbraced.clone(),
            }),
            activity: Some(pause_activity_request::Activity::Id(
                token.activity_id.clone(),
            )),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::InvalidArgument);
    assert_eq!(refused.message(), "RunId is not valid UUID.");

    let poll = |run_id: &str| {
        Request::new(workflowservice::PollWorkflowExecutionUpdateRequest {
            namespace: "default".into(),
            update_ref: Some(update::UpdateRef {
                workflow_execution: Some(WorkflowExecution {
                    workflow_id: wf.0.clone(),
                    run_id: run_id.into(),
                }),
                update_id: "no-such-update".into(),
            }),
            ..Default::default()
        })
    };
    let unknown = grpc
        .poll_workflow_execution_update(poll(&upper_urn))
        .await
        .unwrap_err();
    assert_eq!(unknown.code(), tonic::Code::NotFound, "{unknown:?}");
    let refused = grpc
        .poll_workflow_execution_update(poll(&unbraced))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::InvalidArgument);
    assert_eq!(refused.message(), "RunId is not valid UUID.");
    Ok(())
}

// The admin call checks the execution as the frontend's `validateExecution`
// does, before any lookup (service/frontend/admin_handler.go:440;
// service/frontend/validators.go:15-28 @ v1.32.0).
#[tokio::test]
async fn describe_mutable_state_validates_the_execution_first() -> Result<()> {
    let (service, _runtime, wf, run, _token) =
        crate::workflow_service::started_heartbeat_activity().await?;
    let admin = AdminServiceGrpc::new(service);
    let describe = |execution: Option<WorkflowExecution>| {
        Request::new(DescribeMutableStateRequest {
            namespace: "default".into(),
            execution,
            ..Default::default()
        })
    };
    let execution = |workflow_id: &str, run_id: String| {
        Some(WorkflowExecution {
            workflow_id: workflow_id.into(),
            run_id,
        })
    };
    for (request, message) in [
        (describe(None), "Execution is not set on request."),
        (
            describe(execution("", "x".into())),
            "WorkflowId is not set on request.",
        ),
        (
            describe(execution(&wf.0, format!("x{}y", run.0))),
            "Invalid RunId.",
        ),
    ] {
        let status = admin.describe_mutable_state(request).await.unwrap_err();
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert_eq!(status.message(), message);
    }
    let upper_urn = format!("URN:UUID:{}", run.0.to_string().to_uppercase());
    let found = admin
        .describe_mutable_state(describe(execution(&wf.0, upper_urn)))
        .await?
        .into_inner();
    assert!(found.database_mutable_state.is_some());
    Ok(())
}
