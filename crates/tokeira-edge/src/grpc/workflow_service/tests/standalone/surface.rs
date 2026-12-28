//! Standalone execution fields and worker replies under the harness clock.

use super::*;
use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use tokeira_proto::{
    common::{
        Link, OnConflictOptions,
        link::{Activity, Variant},
    },
    enums::ActivityIdConflictPolicy,
};

fn activity_link(id: &str, run: &str) -> Link {
    Link {
        variant: Some(Variant::Activity(Activity {
            namespace: "default".into(),
            activity_id: id.into(),
            run_id: run.into(),
        })),
    }
}

async fn start(
    h: &Harness,
    req: workflowservice::StartActivityExecutionRequest,
) -> Result<workflowservice::StartActivityExecutionResponse, Status> {
    Ok(h.grpc
        .start_activity_execution(Request::new(req))
        .await?
        .into_inner())
}

#[tokio::test]
async fn activity_links_preserve_each_request_and_deduplicate_replays() {
    let h = Harness::new();
    let link = activity_link("parent", "run");
    let mut req = wire_start(vec![], vec![]);
    req.links = vec![link.clone()];
    req.id_conflict_policy = ActivityIdConflictPolicy::UseExisting as i32;
    let created = start(&h, req.clone()).await.unwrap();
    assert!(created.started);
    assert_eq!(
        created.link,
        Some(activity_link("generated", &created.run_id))
    );
    req.request_id = "second".into();
    req.links.push(link.clone());
    let reused = start(&h, req.clone()).await.unwrap();
    assert!(!reused.started);
    assert_eq!(created.link, reused.link);
    assert_eq!(
        wire_description(&h, &created.run_id)
            .await
            .info
            .unwrap()
            .links
            .len(),
        1
    );
    req.on_conflict_options = Some(OnConflictOptions {
        attach_links: true,
        ..Default::default()
    });
    for _ in 0..2 {
        assert_eq!(start(&h, req.clone()).await.unwrap(), reused);
        let info = wire_description(&h, &created.run_id).await.info.unwrap();
        assert_eq!(info.links, vec![link.clone(); 3]);
        assert_eq!(info.state_transition_count, 2);
    }
    req.links = vec![activity_link("other", "")];
    req.on_conflict_options
        .as_mut()
        .unwrap()
        .attach_completion_callbacks = true;
    let error = start(&h, req.clone()).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert_eq!(
        error.message(),
        "activity link must not have an empty run ID field"
    );
    req.links = vec![link; 11];
    assert_eq!(
        start(&h, req).await.unwrap_err().message(),
        "cannot attach more than 10 links per request, got 11"
    );
}

#[cfg(feature = "conformance")]
#[tokio::test]
async fn activity_links_limit_applies_only_to_persisted_links() {
    crate::conformance::overrides::install_registry_reads();
    let key = "chasm.maxLinksPerComponent";
    let overrides = tokeira_conformance::overrides();
    overrides
        .set(key, tokeira_conformance::OverrideValue::Int(2))
        .unwrap();
    let h = Harness::new();
    let mut req = wire_start(vec![], vec![]);
    req.links = vec![activity_link("parent", "run"); 3];
    req.id_conflict_policy = ActivityIdConflictPolicy::UseExisting as i32;
    let error = start(&h, req.clone()).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        error.message(),
        "cannot attach more than 2 links to an activity (0 links already attached)"
    );
    req.links.pop();
    let first = start(&h, req.clone()).await.unwrap();
    assert!(first.started);
    req.request_id = "second".into();
    assert!(!start(&h, req.clone()).await.unwrap().started);
    req.on_conflict_options = Some(OnConflictOptions {
        attach_links: true,
        ..Default::default()
    });
    let error = start(&h, req.clone()).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        error.message(),
        "cannot attach more than 2 links to an activity (2 links already attached)"
    );
    assert_eq!(
        wire_description(&h, &first.run_id)
            .await
            .info
            .unwrap()
            .state_transition_count,
        1
    );
    overrides.clear(key);
    assert!(!start(&h, req).await.unwrap().started);
    assert_eq!(
        wire_description(&h, &first.run_id)
            .await
            .info
            .unwrap()
            .links
            .len(),
        4
    );
}

#[tokio::test]
async fn activity_size_tracks_the_same_execution_before_and_after_force_completion() {
    let h = Harness::new();
    let mut req = wire_start(vec![], vec![5; 1000]);
    req.links = vec![activity_link("parent", "run")];
    req.on_conflict_options = Some(OnConflictOptions {
        attach_links: true,
        ..Default::default()
    });
    let run = start(&h, req.clone()).await.unwrap().run_id;
    let key = ExecutionKey::new(&h.namespace, "generated", &run);
    for closed in [false, true] {
        let expected = h
            .store
            .load_execution(&key)
            .await
            .unwrap()
            .into_iter()
            .map(|(path, node)| {
                path.len()
                    + tokeira_storage::codec::encode(&node.metadata)
                        .unwrap()
                        .len()
                    + node.data.unwrap().len()
            })
            .sum::<usize>();
        for include in [false, true] {
            let response = h
                .grpc
                .describe_activity_execution(Request::new(
                    workflowservice::DescribeActivityExecutionRequest {
                        namespace: "default".into(),
                        activity_id: "generated".into(),
                        include_input: include,
                        include_outcome: include,
                        ..Default::default()
                    },
                ))
                .await
                .unwrap()
                .into_inner();
            let info = response.info.unwrap();
            assert_eq!(info.state_size_bytes, expected as i64);
            assert!(expected > 1000);
            if closed {
                assert!(info.close_time.is_some());
                assert_eq!(info.last_started_time, info.close_time);
                assert_eq!(info.last_attempt_complete_time, info.close_time);
                if include {
                    assert_eq!(
                        response.outcome.unwrap().value,
                        Some(activity_v1::activity_execution_outcome::Value::Result(
                            payloads(b"ready")
                        ))
                    );
                }
            }
        }
        if !closed {
            h.grpc
                .respond_activity_task_completed_by_id(Request::new(
                    workflowservice::RespondActivityTaskCompletedByIdRequest {
                        namespace: "default".into(),
                        activity_id: "generated".into(),
                        result: Some(payloads(b"ready")),
                        ..Default::default()
                    },
                ))
                .await
                .unwrap();
            assert!(
                h.bridge
                    .poll_activity_task(&h.namespace, QUEUE, "late", None)
                    .await
                    .unwrap()
                    .is_none()
            );
            assert!(!start(&h, req.clone()).await.unwrap().started);
        }
    }
}

#[tokio::test]
async fn replies_without_a_running_attempt_name_the_activity() {
    let h = Harness::new();
    let run = start(&h, wire_start(vec![], vec![])).await.unwrap().run_id;
    let missing_attempt = |error: Status| {
        assert_eq!(error.code(), tonic::Code::NotFound);
        assert_eq!(error.message(), "activity not found for ID: generated");
    };
    missing_attempt(
        h.grpc
            .respond_activity_task_failed_by_id(Request::new(
                workflowservice::RespondActivityTaskFailedByIdRequest {
                    namespace: "default".into(),
                    activity_id: "generated".into(),
                    ..Default::default()
                },
            ))
            .await
            .unwrap_err(),
    );
    missing_attempt(
        h.grpc
            .respond_activity_task_canceled_by_id(Request::new(
                workflowservice::RespondActivityTaskCanceledByIdRequest {
                    namespace: "default".into(),
                    activity_id: "generated".into(),
                    ..Default::default()
                },
            ))
            .await
            .unwrap_err(),
    );
    missing_attempt(
        h.grpc
            .record_activity_task_heartbeat_by_id(Request::new(
                workflowservice::RecordActivityTaskHeartbeatByIdRequest {
                    namespace: "default".into(),
                    activity_id: "generated".into(),
                    ..Default::default()
                },
            ))
            .await
            .unwrap_err(),
    );

    let token = h.poll(&mut Trace::default(), "pickup").await;
    token_action(&h.grpc, token.clone(), 1).await.unwrap();
    let key = ExecutionKey::new(&h.namespace, "generated", run);
    assert_eq!(
        h.bridge.describe(key.clone()).await.unwrap().status,
        ActivityStatus::Scheduled
    );
    for action in 0..=3 {
        missing_attempt(
            token_action(&h.grpc, token.clone(), action)
                .await
                .unwrap_err(),
        );
    }
    assert_eq!(
        h.bridge.describe(key).await.unwrap().status,
        ActivityStatus::Scheduled
    );
}

#[tokio::test]
async fn activity_replies_by_id_follow_retry_and_count_failure_checkpoints() {
    for action in 0..3 {
        let h = Harness::new();
        let run = start(&h, wire_start(vec![], vec![])).await.unwrap().run_id;
        let first = h
            .grpc
            .poll_activity_task_queue(with_grpc_timeout(
                workflowservice::PollActivityTaskQueueRequest {
                    namespace: "default".into(),
                    task_queue: queued_start(QUEUE).task_queue,
                    ..Default::default()
                },
                "70S",
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(first.retry_policy, Some(defaulted_retry_policy(None)));
        h.grpc
            .record_activity_task_heartbeat(Request::new(
                workflowservice::RecordActivityTaskHeartbeatRequest {
                    namespace: "default".into(),
                    task_token: first.task_token.clone(),
                    ..Default::default()
                },
            ))
            .await
            .unwrap();
        h.grpc
            .respond_activity_task_failed(Request::new(
                workflowservice::RespondActivityTaskFailedRequest {
                    namespace: "default".into(),
                    task_token: first.task_token.clone(),
                    last_heartbeat_details: Some(Default::default()),
                    ..Default::default()
                },
            ))
            .await
            .unwrap();
        h.advance(SEC);
        let token = h.poll(&mut Trace::default(), "retry").await;
        for error in [
            token_action(&h.grpc, token, 2).await.unwrap_err(),
            h.grpc
                .respond_activity_task_canceled_by_id(Request::new(
                    workflowservice::RespondActivityTaskCanceledByIdRequest {
                        namespace: "default".into(),
                        activity_id: "generated".into(),
                        ..Default::default()
                    },
                ))
                .await
                .unwrap_err(),
        ] {
            assert_eq!(error.code(), tonic::Code::InvalidArgument);
            assert_eq!(
                error.message(),
                "unable to mark activity as canceled without activity being request canceled first"
            );
        }
        assert_eq!(
            token_action(&h.grpc, first.task_token, 0)
                .await
                .unwrap_err()
                .code(),
            tonic::Code::NotFound
        );
        h.bridge
            .heartbeat_by_id(
                &h.namespace,
                "generated",
                &run,
                payloads(b"progress").encode_to_vec(),
            )
            .await
            .unwrap();
        let info = wire_description(&h, &run).await.info.unwrap();
        assert_eq!(info.total_heartbeat_count, 3);
        assert!(info.heartbeat_details.is_none());
        assert_eq!(info.attempt, 2);
        let key = ExecutionKey::new(&h.namespace, "generated", &run);
        match action {
            0 => h
                .bridge
                .complete_by_id(&h.namespace, "generated", "", vec![], "w".into())
                .await
                .unwrap(),
            1 => h
                .bridge
                .fail_by_id(
                    &h.namespace,
                    "generated",
                    &run,
                    "failed".into(),
                    vec![],
                    Some(payloads(b"final").encode_to_vec()),
                    "w".into(),
                )
                .await
                .unwrap(),
            _ => {
                h.bridge
                    .request_cancel(key.clone(), "caller".into(), "cancel".into(), String::new())
                    .await
                    .unwrap();
                h.bridge
                    .cancel_by_id(&h.namespace, "generated", &run, vec![])
                    .await
                    .unwrap();
            }
        }
        let result = h.bridge.describe(key).await.unwrap();
        assert_eq!(
            result.total_heartbeat_count,
            if action == 1 { 4 } else { 3 }
        );
        assert_eq!(
            result.status,
            [
                ActivityStatus::Completed,
                ActivityStatus::Scheduled,
                ActivityStatus::Canceled
            ][action]
        );
    }
}

/// The first retry is due after the initial interval, about six years. Each later one is due
/// after the maximum, which is the default one here.
#[tokio::test]
async fn a_start_describes_and_uses_the_default_maximum_that_was_checked() {
    let h = Harness::new();
    let maximum = 553_255_926_290_448_384;
    let mut req = wire_start(vec![], vec![]);
    req.retry_policy = Some(tokeira_proto::common::RetryPolicy {
        initial_interval: Some(prost_types::Duration {
            seconds: 190_000_000,
            nanos: 0,
        }),
        backoff_coefficient: f64::INFINITY,
        ..Default::default()
    });
    let run = start(&h, req).await.unwrap().run_id;
    let key = ExecutionKey::new(&h.namespace, "generated", &run);
    for interval in [190_000_000 * SEC, maximum] {
        let polled = h
            .grpc
            .poll_activity_task_queue(with_grpc_timeout(
                workflowservice::PollActivityTaskQueueRequest {
                    namespace: "default".into(),
                    task_queue: queued_start(QUEUE).task_queue,
                    ..Default::default()
                },
                "70S",
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            polled.retry_policy.unwrap().maximum_interval,
            Some(prost_types::Duration {
                seconds: 553_255_926,
                nanos: 290_448_384,
            })
        );
        token_action(&h.grpc, polled.task_token, 1).await.unwrap();
        let described = h.bridge.describe(key.clone()).await.unwrap();
        assert_eq!(described.current_retry_interval_nanos, interval);
        h.advance(interval);
    }
}

#[tokio::test]
async fn activity_metrics_count_each_pickup_and_only_terminal_timeout_latency() {
    let h = Harness::new();
    h.metric_namespaces
        .insert(ResolvedNamespace::default())
        .await
        .unwrap();
    let mut req = wire_start(vec![], vec![]);
    let mut policy = defaulted_retry_policy(None);
    policy.maximum_attempts = 2;
    req.retry_policy = Some(policy);
    let run = start(&h, req).await.unwrap().run_id;
    let key = ExecutionKey::new(&h.namespace, "generated", &run);
    let recorder = DebuggingRecorder::new();
    let _guard = ::metrics::set_default_local_recorder(&recorder);
    for attempt in 1..=2 {
        h.advance(SEC);
        h.poll(&mut Trace::default(), "pickup").await;
        h.metric_namespaces
            .replace_name(
                "default",
                ResolvedNamespace {
                    name: "renamed".into(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        h.advance(10 * SEC);
        for _ in 0..2 {
            h.bridge
                .evaluate_timeouts(&key, h.clock.load(Ordering::SeqCst))
                .await
                .unwrap();
        }
        assert_eq!(
            h.bridge.describe(key.clone()).await.unwrap().status,
            if attempt == 1 {
                ActivityStatus::Scheduled
            } else {
                ActivityStatus::TimedOut
            }
        );
        h.metric_namespaces
            .replace_name("renamed", ResolvedNamespace::default())
            .await
            .unwrap();
    }
    let samples = recorder.snapshotter().snapshot().into_vec();
    let sample = |name: &str| {
        let (k, _, _, value) = samples
            .iter()
            .find(|(k, ..)| k.key().name() == name)
            .unwrap();
        let namespace = if name == tokeira_runtime::TASK_SCHEDULE_TO_START_LATENCY_SECONDS {
            "default"
        } else {
            "renamed"
        };
        assert!(
            k.key()
                .labels()
                .any(|l| l.key() == "namespace" && l.value() == namespace)
        );
        value
    };
    assert_eq!(
        sample(tokeira_runtime::ACTIVITY_TASK_TIMEOUT_TOTAL),
        &DebugValue::Counter(2)
    );
    assert_eq!(
        sample(tokeira_runtime::ACTIVITY_TIMEOUT_TOTAL),
        &DebugValue::Counter(1)
    );
    assert!(
        matches!(sample(tokeira_runtime::TASK_SCHEDULE_TO_START_LATENCY_SECONDS),DebugValue::Histogram(v) if v.len()==2 && v[0].into_inner()==1. && v[1].into_inner()==0.)
    );
    assert!(
        matches!(sample(tokeira_runtime::ACTIVITY_SCHEDULE_TO_CLOSE_LATENCY_SECONDS),DebugValue::Histogram(v) if v.len()==1 && v[0].into_inner()==22.)
    );
}
