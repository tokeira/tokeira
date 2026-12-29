//! Successor contracts exercised through the real runtime, kernel and memory store.
//! Explicit scanner calls and request times make failures reproducible without sleeps.

use super::{
    activity::tests::{register_activity_version, set_current_activity_version},
    repair_tests::{Point, Repo},
    *,
};
use crate::{
    successor::{SuccessorPlan, build_successor_start, started_event_inputs},
    timeout::{WorkflowTimeoutViolation, evaluate_workflow_timeout, submit_workflow_timeout},
    update::{UpdateResolution, UpdateWaitPolicy},
};
use metrics_util::debugging::DebuggingRecorder;
use proptest::prelude::*;
use prost::Message as _;
use std::sync::atomic::Ordering;
use time::macros::datetime;
use tokeira_kernel::{
    BasicKernel, CallbackSpec, CallbackState, CallbackTrigger, CompletionCallback, HistoryEvent,
    Kernel, Link, OfferedBuild, ReplayContext, RetryState, StartWorkflowTaskRequest, UserMetadata,
    VersioningBehavior, VersioningOverride, WorkerDeploymentVersionRef, WorkerVersionStamp,
    WorkflowStartDelayElapsedRequest, WorkflowTaskWorkerVersion, WorkflowVersioningInfo,
};
use tokeira_proto::failure::{ApplicationFailureInfo, Failure, failure::FailureInfo};
use tokeira_storage::{InMemoryStore, WorkerDeploymentRepository, WriteFence};
use tokeira_types::{Memo, SearchAttrValue, SearchAttributes};

fn clock() -> OffsetDateTime {
    OffsetDateTime::UNIX_EPOCH + Duration::seconds(20)
}

fn executor() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap()
}

async fn runtime() -> TokeiraRuntime<InMemoryStore> {
    let mut runtime = TokeiraRuntime::new_with_config(
        Arc::new(InMemoryStore::default()),
        RuntimeConfig::default(),
    );
    runtime.shutdown_timer_scanner().await.unwrap();
    runtime.shutdown_workflow_timeout_scanner().await.unwrap();
    runtime.shutdown_wft_timeout_scanner().await.unwrap();
    runtime
}

fn request(bytes: Vec<u8>) -> StartRequest {
    let mut request = tests::sample_start_request(None, None);
    request.now = clock();
    request.request.received_at = request.now;
    request.input = Payloads(vec![Payload::new(bytes.clone())]);
    request.header = Some(Headers(
        [("header".into(), Payload::new(bytes.clone()))].into(),
    ));
    request.memo = Memo([("memo".into(), Payload::new(bytes))].into());
    request.search_attributes =
        SearchAttributes([("search".into(), SearchAttrValue::Int(7))].into());
    request.links = vec![Link::BatchJob {
        job_id: "original".into(),
    }];
    request.retry_policy = Some(RetryPolicy {
        initial_interval: Duration::milliseconds(100),
        backoff_coefficient: 1.0,
        maximum_interval: None,
        maximum_attempts: 3,
        non_retryable_error_types: Vec::new(),
    });
    request
}

fn failure() -> Payload {
    failure_asking(None)
}

fn failure_asking(delay: Option<i64>) -> Payload {
    Payload::new(
        Failure {
            message: "failed attempt".into(),
            failure_info: Some(FailureInfo::ApplicationFailureInfo(
                ApplicationFailureInfo {
                    r#type: "retryable".into(),
                    next_retry_delay: delay
                        .map(|seconds| prost_types::Duration { seconds, nanos: 0 }),
                    ..Default::default()
                },
            )),
            ..Default::default()
        }
        .encode_to_vec(),
    )
}

async fn seed_history(
    runtime: &TokeiraRuntime<InMemoryStore>,
    request: &StartRequest,
    history_mode: u8,
) -> WorkflowTaskCompletedRequest {
    let mut transition = BasicKernel
        .apply(LoadedRun::Absent, Command::Start(request.clone()))
        .unwrap();
    match history_mode {
        1 => {
            let mut value = serde_json::to_value(&transition.history_events[0].kind).unwrap();
            let mut fields = value
                .as_object_mut()
                .unwrap()
                .remove("WorkflowExecutionStartedV2")
                .unwrap();
            fields
                .as_object_mut()
                .unwrap()
                .remove("eager_execution_accepted");
            transition.history_events[0].kind =
                serde_json::from_value(serde_json::json!({"WorkflowExecutionStarted": fields}))
                    .unwrap();
        }
        2 => {
            transition.history_events.remove(0);
            transition.event_principals.remove(0);
        }
        3 => {
            // A non-start event exercises the malformed history read without
            // violating storage's independent open-to-closed invariant.
            transition.history_events[0].kind = HistoryEventKind::WorkflowExecutionSignaled {
                signal_name: "malformed-start".into(),
                input: Payloads::default(),
                header: None,
                links: Vec::new(),
                request_id: "malformed-start".into(),
                identity: None,
            };
        }
        _ => {}
    }
    runtime
        .repo
        .commit_transition(request.run_key, transition, WriteFence::Unfenced)
        .await
        .unwrap();
    start_task(runtime, request).await
}

async fn start_task(
    runtime: &TokeiraRuntime<InMemoryStore>,
    request: &StartRequest,
) -> WorkflowTaskCompletedRequest {
    start_task_on(runtime, request, None).await
}

async fn start_task_on(
    runtime: &TokeiraRuntime<InMemoryStore>,
    request: &StartRequest,
    target_deployment_version: Option<WorkerDeploymentVersionRef>,
) -> WorkflowTaskCompletedRequest {
    start_task_with_stamp(runtime, request, target_deployment_version, None).await
}

async fn start_task_with_stamp(
    runtime: &TokeiraRuntime<InMemoryStore>,
    request: &StartRequest,
    target_deployment_version: Option<WorkerDeploymentVersionRef>,
    worker_version: Option<WorkerVersionStamp>,
) -> WorkflowTaskCompletedRequest {
    let LoadedRun::Existing(state) = runtime.repo.load_run(request.run_key).await.unwrap() else {
        panic!("missing run")
    };
    let pending = state.pending_workflow_task.unwrap();
    let result = runtime
        .submit_for_owned_shard(
            request.run_key,
            Command::WorkflowTaskStarted(StartWorkflowTaskRequest {
                worker_version,
                logical_seq: pending.logical_seq,
                worker_identity: WorkerIdentity("worker".into()),
                request_id: format!("start-task:{}:{}", request.run_id.0, pending.logical_seq.0),
                history_size_bytes: 0,
                advice_policy: continue_as_new_advice_policy(),
                deployment_transition: None,
                deployment_transition_revision_number: None,
                polled_task_queue: request.task_queue.clone(),
                now: request.now + Duration::milliseconds(1),
                target_version_changed_enabled: false,
                target_revision_number: 0,
                target_deployment_version,
            }),
        )
        .await
        .unwrap();
    let CommitResult::Applied { new_state } = result else {
        panic!("task start rejected")
    };
    let pending = new_state.pending_workflow_task.unwrap();
    completion_request(
        WorkflowTaskToken {
            run_key: request.run_key,
            logical_seq: pending.logical_seq,
            started_event_id: pending.started_event_id.unwrap(),
            attempt: pending.attempt,
            shard_epoch: ShardEpoch::ZERO,
        },
        request,
    )
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]
    // Feature: v132-lifecycle-fidelity, Property 32
    // Admission preserves independent zero fields while only positive limits reach state.
    #[test]
    fn zero_timeout_admission_and_deadlines(
        execution in prop_oneof![Just(None), Just(Some(0i64)), (1i64..300).prop_map(Some)],
        run in prop_oneof![Just(None), Just(Some(0i64)), (1i64..300).prop_map(Some)],
    ) {
        let admitted = crate::resolve_workflow_start_timeouts(
            execution.map(Duration::seconds), run.map(Duration::seconds),
        );
        let bound = match (execution, run) {
            (None | Some(0), _) => run,
            (_, None | Some(0)) => execution,
            (Some(e), Some(r)) => Some(e.min(r)),
        };
        prop_assert_eq!(admitted, (execution.map(Duration::seconds), bound.map(Duration::seconds)));
        let start = tests::sample_start_request(admitted.0, admitted.1);
        let opened = BasicKernel.apply(LoadedRun::Absent, Command::Start(start)).unwrap();
        let state = opened.next_state;
        prop_assert_eq!(state.workflow_execution_timeout, execution.filter(|s| *s > 0).map(Duration::seconds));
        prop_assert_eq!(state.workflow_run_timeout, bound.filter(|s| *s > 0).map(Duration::seconds));
    }
}

#[tokio::test(start_paused = true)]
async fn zero_timeout_retry_and_cron_copy_the_started_event() {
    for (execution, run) in [
        (None, None),
        (Some(0), Some(0)),
        (None, Some(0)),
        (Some(0), None),
        (Some(0), Some(30)),
        (Some(30), Some(0)),
    ] {
        for retry in [true, false] {
            let runtime = runtime().await;
            let mut start = request(vec![1]);
            (start.workflow_execution_timeout, start.workflow_run_timeout) =
                crate::resolve_workflow_start_timeouts(
                    execution.map(Duration::seconds),
                    run.map(Duration::seconds),
                );
            if !retry {
                start.retry_policy = None;
                start.cron_schedule = Some("@every 2s".into());
            }
            runtime.start_workflow(start.clone()).await.unwrap();
            let expected = (
                execution.map(Duration::seconds),
                run.map(|s| Duration::seconds(if s == 0 { execution.unwrap_or(0) } else { s })),
            );
            let tracked = runtime.workflow_timeout_tracking.snapshot();
            if expected.1.is_some_and(|d| d.is_positive()) {
                assert_eq!(tracked.len(), 1);
                assert_eq!(
                    evaluate_workflow_timeout(&tracked[0], start.now + Duration::seconds(1)),
                    None
                );
            } else {
                assert!(tracked.is_empty());
            }
            runtime
                .complete_workflow_task(completion(&runtime, &start).await)
                .await
                .unwrap();
            let (state, event) = successor(&runtime, &start).await.unwrap();
            assert_eq!(
                matches!(
                    event.kind,
                    HistoryEventKind::WorkflowExecutionStartedV3 { .. }
                ),
                execution.is_some_and(|s| s > 0),
            );
            let (HistoryEventKind::WorkflowExecutionStartedV2 {
                workflow_execution_timeout,
                workflow_run_timeout,
                initiator,
                ..
            }
            | HistoryEventKind::WorkflowExecutionStartedV3 {
                workflow_execution_timeout,
                workflow_run_timeout,
                initiator,
                ..
            }) = event.kind
            else {
                panic!("start")
            };
            assert_eq!(
                initiator,
                Some(if retry {
                    tokeira_kernel::ContinueAsNewInitiator::Retry
                } else {
                    tokeira_kernel::ContinueAsNewInitiator::CronSchedule
                })
            );
            assert_eq!((workflow_execution_timeout, workflow_run_timeout), expected);
            assert_eq!(
                state.workflow_execution_timeout,
                expected.0.filter(|d| d.is_positive())
            );
            assert_eq!(
                state.workflow_run_timeout,
                expected.1.filter(|d| d.is_positive())
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn no_later_run_gets_the_summary_and_details_of_the_first() {
    for kind in ["continue-as-new", "retry", "cron"] {
        let runtime = runtime().await;
        let mut start = request(vec![1]);
        start.user_metadata = Some(UserMetadata {
            summary: Some(Payload::new(b"Ship order 7".to_vec())),
            details: None,
        });
        if kind == "cron" {
            start.retry_policy = None;
            start.cron_schedule = Some("@every 2s".into());
        }
        runtime.start_workflow(start.clone()).await.unwrap();
        let mut task = completion(&runtime, &start).await;
        if kind == "continue-as-new" {
            task.commands = vec![continue_command(&start)];
        }
        runtime.complete_workflow_task(task).await.unwrap();
        let first = load(&runtime.repo, &start).await;
        assert_eq!(first.user_metadata, start.user_metadata, "{kind}");
        let (state, event) = successor(&runtime, &start).await.unwrap();
        assert_eq!(state.user_metadata, None, "{kind}");
        let (HistoryEventKind::WorkflowExecutionStartedV2 { user_metadata, .. }
        | HistoryEventKind::WorkflowExecutionStartedV3 { user_metadata, .. }) = event.kind
        else {
            panic!("start")
        };
        assert_eq!(user_metadata, None, "{kind}");
    }
}

/// A cron run's close completes the callbacks that its start registered, so the
/// next run has none. A retry goes on with the same attempt chain and keeps them
/// (service/history/workflow/retry.go:191-197 and
/// service/history/workflow/mutable_state_impl.go:4860-4875,4918-4926 @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn a_retry_keeps_the_completion_callbacks_and_a_cron_run_gets_none() {
    for retry in [true, false] {
        let runtime = runtime().await;
        let mut start = request(vec![1]);
        if !retry {
            start.retry_policy = None;
            start.cron_schedule = Some("@every 2s".into());
        }
        let callback = CompletionCallback {
            spec: CallbackSpec::Nexus {
                url: "https://callback.example/first".into(),
                header: Default::default(),
            },
            links: Vec::new(),
            trigger: CallbackTrigger::WorkflowClosed,
            registration_time: Some(start.now),
            state: CallbackState::Standby,
            attempt: 0,
            last_attempt_failure: None,
            last_attempt_complete_time: None,
            next_attempt_at: None,
        };
        start.completion_callbacks = vec![callback.clone()];
        runtime.start_workflow(start.clone()).await.unwrap();
        runtime
            .complete_workflow_task(completion(&runtime, &start).await)
            .await
            .unwrap();
        let closed = load(&runtime.repo, &start).await;
        assert_eq!(
            closed.completion_callbacks[0].state == CallbackState::Standby,
            retry,
            "the close of a run that is not retried fires its callback"
        );
        let (state, event) = successor(&runtime, &start).await.unwrap();
        let expected = if retry { vec![callback] } else { Vec::new() };
        assert_eq!(state.completion_callbacks, expected, "retry: {retry}");
        let (HistoryEventKind::WorkflowExecutionStartedV2 {
            completion_callbacks,
            ..
        }
        | HistoryEventKind::WorkflowExecutionStartedV3 {
            completion_callbacks,
            ..
        }) = event.kind
        else {
            panic!("start")
        };
        assert_eq!(completion_callbacks, expected, "retry: {retry}");
    }
}

/// Only a pin outlives the run that it was set on (OverrideIsPinned in
/// service/history/workflow/retry.go:199-203 and
/// common/worker_versioning/worker_versioning.go:654-658 @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn only_a_pin_passes_to_a_retry_or_cron_run() {
    let pin = VersioningOverride::Pinned {
        version: version("b"),
    };
    for set in [
        pin.clone(),
        VersioningOverride::AutoUpgrade,
        VersioningOverride::OneTime {
            target: version("b"),
        },
        VersioningOverride::PinnedUnrecognised {
            version: version("b"),
            behavior: 7,
        },
    ] {
        for retry in [true, false] {
            let runtime = runtime().await;
            let mut start = request(vec![1]);
            start.workflow_run_timeout = Some(Duration::seconds(5));
            if !retry {
                start.retry_policy = None;
                start.cron_schedule = Some("@every 2s".into());
            }
            runtime.start_workflow(start.clone()).await.unwrap();
            runtime
                .update_workflow_execution_options(
                    execution_of(&start),
                    VersioningOverrideChange::Set(set.clone()),
                    FieldChange::Unchanged,
                    RequestContext::unattributed(start.now),
                    None,
                    crate::VersionReactivation::Unchecked,
                )
                .await
                .unwrap();
            timeout_at(
                &runtime,
                &start,
                start.now + Duration::seconds(5),
                WorkflowTimeoutViolation::RunTimeout,
            )
            .await;
            let closed = load(&runtime.repo, &start).await;
            assert_eq!(closed.versioning_override(), Some(&set));
            let (state, event) = successor(&runtime, &start).await.unwrap();
            let expected = (set == pin).then_some(&pin);
            assert_eq!(
                state.versioning_override(),
                expected,
                "{set:?}, retry: {retry}"
            );
            let HistoryEventKind::WorkflowExecutionStartedV2 {
                versioning_info, ..
            } = event.kind
            else {
                panic!("start")
            };
            let info = versioning_info.as_ref();
            assert_eq!(
                info.and_then(|info| info.versioning_override.as_ref()),
                expected,
                "{set:?}, retry: {retry}"
            );
        }
    }
}

/// A retry and a cron run begin again with the priority of the start that they
/// repeat (service/history/workflow/retry.go:262 @ v1.32.0). A continued run goes
/// on with the current one
/// (service/history/workflow/mutable_state_impl.go:2755-2757 @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn a_retry_or_cron_run_has_the_priority_of_the_start_it_repeats() {
    let key = |key| {
        Some(tokeira_kernel::Priority {
            priority_key: key,
            fairness_key: String::new(),
            fairness_weight: 0.0,
        })
    };
    for started in [None, key(1)] {
        for kind in ["continue-as-new", "retry", "cron"] {
            let runtime = runtime().await;
            let mut start = request(vec![1]);
            start.priority = started.clone();
            if kind == "cron" {
                start.retry_policy = None;
                start.cron_schedule = Some("@every 2s".into());
            }
            runtime.start_workflow(start.clone()).await.unwrap();
            runtime
                .update_workflow_execution_options(
                    execution_of(&start),
                    VersioningOverrideChange::Unchanged,
                    FieldChange::Set(tokeira_kernel::PriorityPatch {
                        priority_key: Some(4),
                        ..Default::default()
                    }),
                    RequestContext::unattributed(start.now),
                    None,
                    crate::VersionReactivation::Unchecked,
                )
                .await
                .unwrap();
            let mut task = completion(&runtime, &start).await;
            if kind == "continue-as-new" {
                task.commands = vec![continue_command(&start)];
            }
            runtime.complete_workflow_task(task).await.unwrap();
            assert_eq!(load(&runtime.repo, &start).await.priority, key(4));
            let (state, event) = successor(&runtime, &start).await.unwrap();
            let expected = if kind == "continue-as-new" {
                key(4)
            } else {
                started.clone()
            };
            assert_eq!(state.priority, expected, "{kind} after {started:?}");
            let (HistoryEventKind::WorkflowExecutionStartedV2 { priority, .. }
            | HistoryEventKind::WorkflowExecutionStartedV3 { priority, .. }) = event.kind
            else {
                panic!("start")
            };
            assert_eq!(priority, expected, "{kind} after {started:?}");
        }
    }
}

#[test]
fn zero_timeout_on_legacy_unlimited_command_starts_is_copied() {
    for child in [false, true] {
        let mut start = request(vec![]);
        if child {
            start.parent_workflow_id = Some(tokeira_types::WorkflowId("parent".into()));
            start.parent_run_id = Some(RunId::new());
        } else {
            start.initiator = Some(tokeira_kernel::ContinueAsNewInitiator::Workflow);
        }
        let opened = BasicKernel
            .apply(LoadedRun::Absent, Command::Start(start))
            .unwrap();
        let event = &opened.history_events[0];
        let inputs = started_event_inputs(event).unwrap();
        assert_eq!(inputs.workflow_execution_timeout, None);
        assert_eq!(inputs.workflow_run_timeout, Some(Duration::ZERO));
    }
}

#[tokio::test(start_paused = true)]
async fn zero_timeout_continue_as_new_and_its_successors() {
    for (execution, prior, requested, expected) in [
        (None, None, None, 0),
        (Some(0), None, Some(0), 0),
        (Some(0), Some(30), None, 30),
        (Some(0), Some(30), Some(10), 10),
    ] {
        let runtime = runtime().await;
        let mut start = request(vec![1]);
        start.workflow_execution_timeout = execution.map(Duration::seconds);
        start.workflow_run_timeout = prior.map(Duration::seconds);
        runtime.start_workflow(start.clone()).await.unwrap();
        let mut task = completion(&runtime, &start).await;
        let mut command = start.clone();
        command.workflow_execution_timeout = None;
        command.workflow_run_timeout = requested.map(Duration::seconds);
        task.commands = vec![continue_command(&command)];
        runtime.complete_workflow_task(task).await.unwrap();
        let (state, event) = successor(&runtime, &start).await.unwrap();
        let HistoryEventKind::WorkflowExecutionStartedV2 {
            workflow_execution_timeout,
            workflow_run_timeout,
            ..
        } = event.kind
        else {
            panic!("start")
        };
        let expected = (
            start.workflow_execution_timeout,
            Some(Duration::seconds(expected)),
        );
        assert_eq!((workflow_execution_timeout, workflow_run_timeout), expected);
        assert_eq!(state.workflow_execution_timeout, None);
        assert_eq!(
            state.workflow_run_timeout,
            expected.1.filter(|d| d.is_positive())
        );
        let inputs = started_event_inputs(&event).unwrap();
        let timing = crate::successor::SuccessorTiming {
            now: state.started_at,
            backoff: Duration::seconds(1),
        };
        let retry = workflow_task::build_retry_successor_start(
            &state,
            &inputs,
            state.retry_policy.as_ref().unwrap(),
            RunId::new(),
            timing,
            None,
            None,
        );
        let cron = workflow_task::build_cron_successor_start(
            &state,
            "@every 2s",
            &inputs,
            RunId::new(),
            timing,
            None,
            None,
        );
        for next in [retry, cron] {
            assert_eq!(
                (next.workflow_execution_timeout, next.workflow_run_timeout),
                expected
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn timed_out_successor_carries_server_failure() {
    // Retry and cron receive the same timeout failure (timer_queue_active_task_executor.go:685,750-760;
    // common/failure/failure.go:36-46 @ v1.32.0).
    for retry in [true, false] {
        let runtime = runtime().await;
        let mut start = request(vec![1]);
        start.workflow_run_timeout = Some(Duration::seconds(5));
        if !retry {
            start.retry_policy = None;
            start.cron_schedule = Some("@every 2s".into());
        }
        runtime.start_workflow(start.clone()).await.unwrap();
        timeout_at(
            &runtime,
            &start,
            start.now + Duration::seconds(5),
            WorkflowTimeoutViolation::RunTimeout,
        )
        .await;
        let (_, event) = successor(&runtime, &start).await.unwrap();
        let HistoryEventKind::WorkflowExecutionStartedV2 {
            continued_failure: Some(failure),
            ..
        } = event.kind
        else {
            panic!("successor start with timeout failure");
        };
        let failure = Failure::decode(failure.data.as_slice()).unwrap();
        assert_eq!(
            failure,
            Failure {
                message: "workflow timeout".into(),
                source: "Server".into(),
                failure_info: Some(FailureInfo::TimeoutFailureInfo(
                    tokeira_proto::failure::TimeoutFailureInfo {
                        timeout_type: tokeira_proto::enums::TimeoutType::StartToClose as i32,
                        ..Default::default()
                    }
                )),
                ..Default::default()
            }
        );
    }
}

async fn timeout_at(
    runtime: &TokeiraRuntime<InMemoryStore>,
    request: &StartRequest,
    now: OffsetDateTime,
    violation: WorkflowTimeoutViolation,
) {
    let entry = runtime
        .workflow_timeout_tracking
        .snapshot()
        .into_iter()
        .find(|e| e.run_key == request.run_key)
        .unwrap();
    submit_workflow_timeout(
        runtime.repo.clone(),
        runtime.lanes.clone(),
        runtime.lanes.len(),
        entry,
        violation,
        now,
    )
    .await
    .unwrap();
}

pub(super) fn continue_command(start: &StartRequest) -> WorkflowCommand {
    WorkflowCommand::ContinueAsNew {
        inherit_build_id: false,
        new_run_id: RunId::new(),
        workflow_type: start.workflow_type.clone(),
        task_queue: start.task_queue.clone(),
        input: start.input.clone(),
        memo: start.memo.clone(),
        search_attributes: start.search_attributes.clone(),
        workflow_execution_timeout: start.workflow_execution_timeout,
        workflow_run_timeout: start.workflow_run_timeout,
        workflow_task_timeout: start.workflow_task_timeout,
        retry_policy: start.retry_policy.clone(),
        header: start.header.clone(),
        initial_versioning_behavior: Default::default(),
        successor_versioning_info: None,
    }
}

async fn release_delay(
    runtime: &TokeiraRuntime<InMemoryStore>,
    run_key: RunKey,
    fired_at: OffsetDateTime,
) {
    runtime
        .submit_for_owned_shard(
            run_key,
            Command::WorkflowStartDelayElapsed(WorkflowStartDelayElapsedRequest { fired_at }),
        )
        .await
        .unwrap();
}

async fn cron_runtime(now: OffsetDateTime) -> TokeiraRuntime<InMemoryStore> {
    let clock: Arc<dyn Clock> = Arc::new(crate::test_clock::TestClock::new());
    tokio::time::advance((now - clock.now()).try_into().unwrap()).await;
    let store = Arc::new(InMemoryStore::default().with_clock(clock.clone()));
    timer_deadline_tests::fixture_on(store, clock).await
}

#[tokio::test(start_paused = true)]
async fn leap_day_cron_delays_both_client_starts_until_the_same_instant() {
    for signal in [false, true] {
        let runtime = cron_runtime(datetime!(2026-03-01 00:00:00.500 UTC)).await;
        let mut start = request(vec![1]);
        start.now = runtime.clock.now();
        start.request.received_at = start.now;
        start.cron_schedule = Some("0 0 29 FEB *".into());
        start.client_cron_schedule = start.cron_schedule.clone();
        if signal {
            runtime
                .signal_with_start_workflow(repair_tests::signal_start(start.clone()))
                .await
                .unwrap();
        } else {
            runtime.start_workflow(start.clone()).await.unwrap();
        }
        let history = runtime
            .repo
            .read_history(start.run_key, 0, 64)
            .await
            .unwrap();
        let HistoryEventKind::WorkflowExecutionStartedV2 {
            workflow_start_delay,
            cron_schedule,
            ..
        } = &history[0].kind
        else {
            panic!("start")
        };
        assert_eq!(cron_schedule, &start.cron_schedule);
        assert_eq!(
            start.now + workflow_start_delay.unwrap(),
            datetime!(2028-02-29 00:00:00.500 UTC)
        );
        assert!(
            !history
                .iter()
                .any(|event| matches!(event.kind, HistoryEventKind::WorkflowTaskScheduled { .. }))
        );
    }
}

#[tokio::test(start_paused = true)]
async fn history_starts_immediately_when_the_next_leap_day_is_out_of_reach() {
    let runtime = cron_runtime(datetime!(2096-02-29 00:00 UTC)).await;
    let mut start = request(vec![1]);
    start.now = runtime.clock.now();
    start.request.received_at = start.now;
    start.cron_schedule = Some("0 0 29 FEB *".into());
    start.client_cron_schedule = start.cron_schedule.clone();
    runtime.start_workflow(start.clone()).await.unwrap();
    let history = runtime
        .repo
        .read_history(start.run_key, 0, 64)
        .await
        .unwrap();
    assert!(matches!(
        &history[0].kind,
        HistoryEventKind::WorkflowExecutionStartedV2 {
            workflow_start_delay: None, cron_schedule, ..
        } if cron_schedule == &start.cron_schedule
    ));
    assert!(
        history
            .iter()
            .any(|event| matches!(event.kind, HistoryEventKind::WorkflowTaskScheduled { .. }))
    );
}

#[tokio::test(start_paused = true)]
async fn leap_day_cron_completion_links_the_next_run_two_years_away() {
    let runtime = cron_runtime(datetime!(2030-03-01 00:00:00.100 UTC)).await;
    let mut start = request(vec![1]);
    start.now = datetime!(2028-02-29 00:00 UTC);
    start.request.received_at = start.now;
    start.cron_schedule = Some("0 0 29 2 *".into());
    runtime.start_workflow(start.clone()).await.unwrap();
    start.now = runtime.clock.now() - Duration::milliseconds(100);
    let mut close = start_task(&runtime, &start).await;
    close.commands = vec![WorkflowCommand::CompleteWorkflow {
        result: Payloads::default(),
    }];
    runtime.complete_workflow_task(close).await.unwrap();
    let history = runtime
        .repo
        .read_history(start.run_key, 0, 64)
        .await
        .unwrap();
    let (next, event) = successor(&runtime, &start).await.unwrap();
    assert!(
        matches!(history.last().unwrap().kind, HistoryEventKind::WorkflowExecutionCompleted { new_execution_run_id: Some(id), .. } if id == next.run_id)
    );
    assert!(matches!(
        event.kind,
        HistoryEventKind::WorkflowExecutionStartedV2 {
            initiator: Some(tokeira_kernel::ContinueAsNewInitiator::CronSchedule),
            ..
        }
    ));
    assert_eq!(
        next.started_at + next.workflow_start_delay.unwrap(),
        datetime!(2032-02-29 00:00:00.100 UTC)
    );
}

#[tokio::test(start_paused = true)]
async fn leap_day_cron_ends_at_the_century_gap_on_completion_failure_or_timeout() {
    for outcome in ["complete", "fail", "timeout"] {
        let runtime = cron_runtime(datetime!(2096-02-29 00:00 UTC)).await;
        let mut start = request(vec![1]);
        start.now = runtime.clock.now();
        start.request.received_at = start.now;
        start.cron_schedule = Some("0 0 29 2 *".into());
        start.retry_policy.as_mut().unwrap().maximum_attempts = 1;
        start.workflow_run_timeout = Some(Duration::seconds(10));
        runtime.start_workflow(start.clone()).await.unwrap();
        if outcome == "timeout" {
            timeout_at(
                &runtime,
                &start,
                start.now + Duration::seconds(10),
                WorkflowTimeoutViolation::RunTimeout,
            )
            .await;
        } else {
            let mut close = start_task(&runtime, &start).await;
            if outcome == "complete" {
                close.commands = vec![WorkflowCommand::CompleteWorkflow {
                    result: Payloads::default(),
                }];
            }
            runtime.complete_workflow_task(close).await.unwrap();
        }
        let history = runtime
            .repo
            .read_history(start.run_key, 0, 64)
            .await
            .unwrap();
        assert!(matches!(
            (outcome, &history.last().unwrap().kind),
            (
                "complete",
                HistoryEventKind::WorkflowExecutionCompleted {
                    new_execution_run_id: None,
                    ..
                }
            ) | (
                "fail",
                HistoryEventKind::WorkflowExecutionFailed {
                    new_execution_run_id: None,
                    retry_state: RetryState::MaximumAttemptsReached,
                    ..
                }
            ) | (
                "timeout",
                HistoryEventKind::WorkflowExecutionTimedOut {
                    new_execution_run_id: None,
                    ..
                }
            )
        ));
        assert!(successor(&runtime, &start).await.is_none());
    }
}

#[tokio::test(start_paused = true)]
async fn history_failure_preserves_close_and_update_waiter() {
    for history_mode in 0..4 {
        let runtime = runtime().await;
        let start = request(vec![1]);
        let mut completion = seed_history(&runtime, &start, history_mode).await;
        let (tx, mut rx) = tokio::sync::oneshot::channel();
        runtime.update_registry.register(
            ShardId(0),
            start.run_key,
            tokeira_kernel::AdmittedUpdateRequest {
                update_id: "update".into(),
                update_name: "name".into(),
                input: Some(Payloads::default()),
                header: None,
                identity: "worker".into(),
                ..Default::default()
            },
            0,
            UpdateWaitPolicy::Completed,
            tx,
        );
        completion.commands.insert(
            0,
            WorkflowCommand::UpdateRejected {
                update_id: "update".into(),
                failure: failure(),
            },
        );
        let before = runtime.repo.snapshot().await.unwrap();
        if history_mode < 2 {
            runtime.repo.fail_history_event_reads(1).await;
        }
        let error = runtime
            .complete_workflow_task(completion)
            .await
            .unwrap_err();
        assert!(format!("{error:#}").contains("successor start history"));
        assert_eq!(runtime.repo.snapshot().await.unwrap(), before);
        assert!(matches!(
            rx.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));
        let waiters = runtime
            .update_registry
            .take_entry_waiters(start.run_key, "update");
        assert_eq!(waiters.len(), 1);
        runtime
            .update_registry
            .resolve_waiters(waiters, UpdateResolution::Rejected { failure: failure() });
        assert!(matches!(
            rx.await.unwrap(),
            UpdateResolution::Rejected { .. }
        ));
    }
}

// From the second retry on, a factor that is not a number gives no interval. Without a
// maximum to wait instead, the chain ends (service/history/workflow/retry.go:100-102 @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn a_retry_without_an_interval_ends_the_chain() {
    let run_timeout = Duration::seconds(10);
    for times_out in [false, true] {
        let runtime = runtime().await;
        let mut first = request(vec![1]);
        first.workflow_run_timeout = Some(run_timeout);
        first.retry_policy.as_mut().unwrap().backoff_coefficient = f64::NAN;
        runtime.start_workflow(first.clone()).await.unwrap();
        let failed = completion(&runtime, &first).await;
        runtime.complete_workflow_task(failed).await.unwrap();
        let (retry, _) = successor(&runtime, &first).await.expect("the first retry");
        let begins =
            retry.started_at + retry.workflow_start_delay.expect("the first retry's delay");
        release_delay(&runtime, retry.run_key, begins).await;
        let mut second = first.clone();
        second.run_key = retry.run_key;
        second.run_id = retry.run_id;
        second.now = begins;
        if times_out {
            let violation = WorkflowTimeoutViolation::RunTimeout;
            timeout_at(&runtime, &second, begins + run_timeout, violation).await;
        } else {
            let failed = start_task(&runtime, &second).await;
            runtime.complete_workflow_task(failed).await.unwrap();
        }
        assert!(successor(&runtime, &second).await.is_none());
        let history = runtime
            .repo
            .read_history(second.run_key, 0, 64)
            .await
            .unwrap();
        let closed = &history.last().unwrap().kind;
        assert!(
            matches!(
                (times_out, closed),
                (
                    false,
                    HistoryEventKind::WorkflowExecutionFailed {
                        retry_state: RetryState::Timeout,
                        ..
                    }
                ) | (
                    true,
                    HistoryEventKind::WorkflowExecutionTimedOut {
                        retry_state: RetryState::Timeout,
                        ..
                    }
                )
            ),
            "{closed:?}"
        );
    }
}

fn policy(maximum_attempts: u32, excluded: Option<&str>) -> RetryPolicy {
    RetryPolicy {
        initial_interval: Duration::milliseconds(100),
        backoff_coefficient: 1.0,
        maximum_interval: None,
        maximum_attempts,
        non_retryable_error_types: excluded.map(String::from).into_iter().collect(),
    }
}

// How the run closed: the retry state that its last event records, and the next run.
async fn close(
    runtime: &TokeiraRuntime<InMemoryStore>,
    start: &StartRequest,
) -> (RetryState, Option<RunId>) {
    let history = runtime
        .repo
        .read_history(start.run_key, 0, 64)
        .await
        .unwrap();
    match &history.last().unwrap().kind {
        HistoryEventKind::WorkflowExecutionFailed {
            retry_state,
            new_execution_run_id,
            ..
        }
        | HistoryEventKind::WorkflowExecutionTimedOut {
            retry_state,
            new_execution_run_id,
            ..
        } => (retry_state.clone(), *new_execution_run_id),
        other => panic!("{other:?}"),
    }
}

// Feature: runtime-workflow-timeouts, Property 2: a run timeout is answered by the retry
// policy as a failure is, and records the answer also when a cron run follows
// (service/history/timer_queue_active_task_executor.go:680-719 @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn a_run_timeout_records_what_the_retry_policy_says() {
    let run_timeout = Duration::seconds(5);
    // The last of the chain's time is shorter than the policy's interval.
    let nearly_over = run_timeout + Duration::milliseconds(50);
    for (retry_policy, execution_timeout, expected) in [
        (None, None, RetryState::RetryPolicyNotSet),
        (Some(policy(0, None)), None, RetryState::InProgress),
        (
            Some(policy(0, Some("TemporalTimeout:Heartbeat"))),
            None,
            RetryState::InProgress,
        ),
        (
            Some(policy(1, None)),
            None,
            RetryState::MaximumAttemptsReached,
        ),
        (
            Some(policy(0, Some("TemporalTimeout:StartToClose"))),
            None,
            RetryState::NonRetryableFailure,
        ),
        (
            Some(policy(1, Some("TemporalTimeout:StartToClose"))),
            None,
            RetryState::NonRetryableFailure,
        ),
        (
            Some(policy(0, None)),
            Some(nearly_over),
            RetryState::Timeout,
        ),
    ] {
        for cron in [false, true] {
            let case = format!("{retry_policy:?}, chain {execution_timeout:?}, cron {cron}");
            let runtime = runtime().await;
            let mut start = request(vec![1]);
            start.retry_policy = retry_policy.clone();
            start.workflow_run_timeout = Some(run_timeout);
            start.workflow_execution_timeout = execution_timeout;
            start.cron_schedule = cron.then(|| "@every 2s".into());
            runtime.start_workflow(start.clone()).await.unwrap();
            let violation = WorkflowTimeoutViolation::RunTimeout;
            timeout_at(&runtime, &start, start.now + run_timeout, violation).await;

            let (retry_state, next) = close(&runtime, &start).await;
            assert_eq!(retry_state, expected, "{case}");
            let retried = expected == RetryState::InProgress;
            assert_eq!(next.is_some(), retried || cron, "{case}");
            if let Some((next, _)) = successor(&runtime, &start).await {
                // A cron run is a first attempt again.
                assert_eq!(next.attempt, if retried { 2 } else { 1 }, "{case}");
            }
        }
    }
}

// The chain's deadline is rounded to a millisecond, so it can come after that of a run
// that has all of the chain's time. A scan between the two gives the same answer as a
// later one (common/util.go:585-588 and service/history/timer_queue_active_task_executor.go:
// 687-701,834 @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn nothing_follows_a_run_that_had_all_of_the_chains_time() {
    let timeout = Duration::seconds(5);
    for (late, violation) in [
        (
            Duration::microseconds(1),
            WorkflowTimeoutViolation::RunTimeout,
        ),
        (
            Duration::milliseconds(1),
            WorkflowTimeoutViolation::ExecutionTimeout,
        ),
    ] {
        for retry_policy in [None, Some(policy(0, None))] {
            for cron in [false, true] {
                let runtime = runtime().await;
                let mut start = request(vec![1]);
                start.now += Duration::microseconds(600);
                start.request.received_at = start.now;
                start.retry_policy = retry_policy.clone();
                start.workflow_run_timeout = Some(timeout);
                start.workflow_execution_timeout = Some(timeout);
                start.cron_schedule = cron.then(|| "@every 2s".into());
                runtime.start_workflow(start.clone()).await.unwrap();
                let now = start.now + timeout + late;
                let entry = runtime.workflow_timeout_tracking.snapshot().remove(0);
                assert_eq!(
                    evaluate_workflow_timeout(&entry, now),
                    Some(violation.clone())
                );
                timeout_at(&runtime, &start, now, violation.clone()).await;
                assert_eq!(
                    close(&runtime, &start).await,
                    (RetryState::Timeout, None),
                    "{late} late, {retry_policy:?}, cron {cron}"
                );
            }
        }
    }
}

// A failure's requested delay takes the place of the policy's interval in the decision
// itself, after the failure's type and the attempts
// (service/history/workflow/retry.go:42-52,95-111 @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn the_delay_that_a_failure_asks_for_decides_the_retry() {
    let day = Duration::days(1);
    for (asked, maximum_interval, retry_policy, execution_timeout, expected) in [
        (30, None, policy(0, None), day, Ok(30)),
        (30, Some(10), policy(0, None), day, Ok(10)),
        (0, Some(10), policy(0, None), day, Ok(10)),
        (0, None, policy(0, None), day, Err(RetryState::Timeout)),
        (
            30,
            None,
            policy(0, None),
            Duration::seconds(30),
            Err(RetryState::Timeout),
        ),
        (
            30,
            None,
            policy(1, None),
            day,
            Err(RetryState::MaximumAttemptsReached),
        ),
        (
            30,
            None,
            policy(0, Some("retryable")),
            day,
            Err(RetryState::NonRetryableFailure),
        ),
    ] {
        let case = format!("{asked} s up to {maximum_interval:?}, {retry_policy:?}");
        let runtime = runtime().await;
        let mut start = request(vec![1]);
        start.workflow_execution_timeout = Some(execution_timeout);
        start.retry_policy = Some(RetryPolicy {
            maximum_interval: maximum_interval.map(Duration::seconds),
            ..retry_policy
        });
        runtime.start_workflow(start.clone()).await.unwrap();
        let mut failed = completion(&runtime, &start).await;
        failed.commands = vec![WorkflowCommand::FailWorkflow {
            failure: failure_asking(Some(asked)),
        }];
        runtime.complete_workflow_task(failed).await.unwrap();
        let next = successor(&runtime, &start).await;
        let delay = next.map(|(next, _)| next.workflow_start_delay.unwrap().whole_seconds());
        let (retry_state, _) = close(&runtime, &start).await;
        assert_eq!(delay.ok_or(retry_state), expected, "{case}");
    }
}

#[tokio::test(start_paused = true)]
async fn timeout_history_read_failure_remains_retryable() {
    for cron in [false, true] {
        let runtime = runtime().await;
        let mut start = request(vec![1]);
        start.workflow_run_timeout = Some(Duration::seconds(5));
        if cron {
            start.retry_policy = None;
            start.cron_schedule = Some("@every 2s".into());
        }
        runtime.start_workflow(start.clone()).await.unwrap();
        let entry = runtime
            .workflow_timeout_tracking
            .snapshot()
            .into_iter()
            .find(|entry| entry.run_key == start.run_key)
            .unwrap();
        let before = runtime.repo.snapshot().await.unwrap();
        runtime.repo.fail_history_event_reads(1).await;
        let result = submit_workflow_timeout(
            runtime.repo.clone(),
            runtime.lanes.clone(),
            runtime.lanes.len(),
            entry.clone(),
            WorkflowTimeoutViolation::RunTimeout,
            start.now + Duration::seconds(5),
        )
        .await;
        assert!(result.is_err());
        assert_eq!(runtime.repo.snapshot().await.unwrap(), before);
        assert!(
            runtime
                .workflow_timeout_tracking
                .snapshot()
                .contains(&entry)
        );
        timeout_at(
            &runtime,
            &start,
            start.now + Duration::seconds(6),
            WorkflowTimeoutViolation::RunTimeout,
        )
        .await;
        assert!(successor(&runtime, &start).await.is_some());
    }
}

#[tokio::test(start_paused = true)]
async fn commands_after_close_are_still_rejected() {
    let runtime = runtime().await;
    let start = request(vec![1]);
    runtime.start_workflow(start.clone()).await.unwrap();
    let mut completion = completion(&runtime, &start).await;
    completion.commands.push(WorkflowCommand::CompleteWorkflow {
        result: Payloads::default(),
    });
    assert!(runtime.complete_workflow_task(completion).await.is_err());
    assert!(successor(&runtime, &start).await.is_none());
    assert_eq!(
        runtime
            .repo
            .list_runs_for_namespace(start.namespace_id)
            .await
            .unwrap(),
        vec![start.run_key]
    );
}

async fn completion(
    runtime: &TokeiraRuntime<InMemoryStore>,
    start: &StartRequest,
) -> WorkflowTaskCompletedRequest {
    let task = runtime
        .poll_workflow_task(
            QueueKey {
                namespace_id: start.namespace_id,
                task_queue: start.task_queue.clone(),
                task_kind: TaskKind::Workflow,
                deployment: None,
                build_id: None,
            },
            WorkerIdentity("worker".into()),
            std::time::Duration::ZERO,
        )
        .await
        .unwrap()
        .unwrap();
    completion_request(task.token, start)
}

fn completion_request(
    token: WorkflowTaskToken,
    start: &StartRequest,
) -> WorkflowTaskCompletedRequest {
    WorkflowTaskCompletedRequest {
        client_discards_speculative_with_events: false,
        token,
        identity: WorkerIdentity("worker".into()),
        sdk_metadata: None,
        metering_metadata: None,
        worker_version: None,
        versioning_behavior: Default::default(),
        deployment_version: None,
        worker_deployment_name: None,
        sticky: None,
        commands: vec![WorkflowCommand::FailWorkflow { failure: failure() }],
        eager_activities: Default::default(),
        inline_workflow_task: None,
        heartbeat: Default::default(),
        force_new_workflow_task: false,
        limits: Default::default(),
        delivered_update_ids: Vec::new(),
        request: RequestContext::unattributed(start.now + Duration::milliseconds(100)),
        now: start.now + Duration::milliseconds(100),
        command_annotations: Default::default(),
        command_sizes: Vec::new(),
    }
}

async fn successor(
    runtime: &TokeiraRuntime<InMemoryStore>,
    start: &StartRequest,
) -> Option<(WorkflowState, HistoryEvent)> {
    let history = runtime
        .repo
        .read_history(start.run_key, 0, 64)
        .await
        .unwrap();
    let id = history.iter().find_map(|event| match event.kind {
        HistoryEventKind::WorkflowExecutionFailed {
            new_execution_run_id,
            ..
        }
        | HistoryEventKind::WorkflowExecutionCompleted {
            new_execution_run_id,
            ..
        }
        | HistoryEventKind::WorkflowExecutionTimedOut {
            new_execution_run_id,
            ..
        } => new_execution_run_id,
        HistoryEventKind::WorkflowExecutionContinuedAsNew { new_run_id, .. } => Some(new_run_id),
        _ => None,
    })?;
    let key = RunKey::derive(start.namespace_id, &start.workflow_id, id);
    let LoadedRun::Existing(state) = runtime.repo.load_run(key).await.unwrap() else {
        panic!("paired successor missing")
    };
    let event = runtime
        .repo
        .read_history(key, 0, 1)
        .await
        .unwrap()
        .remove(0);
    Some((state, event))
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    // Feature: successor-semantics, Property 1: history-owned metadata survives mutations and either start encoding.
    #[test]
    fn original_metadata_survives(kind in 0u8..5, legacy in any::<bool>(), shape in 0u8..3, bytes in prop::collection::vec(any::<u8>(), 0..48)) {
        executor().block_on(async {
            let runtime = runtime().await;
            let mut start = request(bytes);
            if shape < 2 { start.header = (shape == 1).then(Headers::default); start.memo = Memo::default(); start.search_attributes = SearchAttributes::default(); start.links.clear(); }
            start.cron_schedule = Some("@every 2s".into());
            if kind == 1 || kind == 2 || kind == 4 { start.retry_policy = None; }
            start.workflow_run_timeout = Some(Duration::seconds(5));
            let mut completion = seed_history(&runtime, &start, u8::from(legacy)).await;
            completion.commands = vec![
                WorkflowCommand::UpsertMemo(Memo([("memo".into(), Payload::new(b"changed"))].into())),
                WorkflowCommand::UpsertSearchAttributes(SearchAttributes([("search".into(), SearchAttrValue::Int(99))].into())),
            ];
            if kind < 3 {
                completion.commands.push(if kind == 1 { WorkflowCommand::CompleteWorkflow { result: Payloads::default() } } else { WorkflowCommand::FailWorkflow { failure: failure() } });
            }
            runtime.complete_workflow_task(completion).await.unwrap();
            if kind >= 3 {
                runtime.workflow_timeout_tracking.insert(crate::timeout::WorkflowTimeoutEntry {
                    recorded_execution_expiration: None,
                    run_key: start.run_key, shard_id: ShardId(0), workflow_execution_timeout: start.workflow_execution_timeout,
                    workflow_run_timeout: start.workflow_run_timeout, started_at: start.now, workflow_start_delay: start.workflow_start_delay,
                    first_run_started_at: start.first_run_started_at, has_retry_policy: start.retry_policy.is_some(),
                });
                timeout_at(&runtime, &start, start.now + Duration::seconds(5), WorkflowTimeoutViolation::RunTimeout).await;
            }
            let (_, event) = successor(&runtime, &start).await.unwrap();
            let actual = started_event_inputs(&event).unwrap();
            prop_assert_eq!(actual.header, start.header);
            prop_assert_eq!(actual.memo, start.memo);
            prop_assert_eq!(actual.search_attributes, start.search_attributes);
            prop_assert_eq!(actual.links, start.links);
            prop_assert_eq!(actual.input, start.input);
            prop_assert_eq!(actual.cron_schedule, start.cron_schedule);
            Ok(())
        })?;
    }

    // Feature: successor-semantics, Property 2: the actual close selects failure and result presence.
    #[test]
    fn outcome_follows_cause(kind in 0u8..5, prior in 0u8..3, empty_result in any::<bool>(), bytes in prop::collection::vec(any::<u8>(), 1..48)) {
        executor().block_on(async {
            let runtime = runtime().await;
            let mut start = request(bytes.clone());
            start.cron_schedule = Some("@every 2s".into());
            start.last_completion_result = match prior { 0 => None, 1 => Some(Payloads::default()), _ => Some(Payloads(vec![Payload::new(bytes)])) };
            if kind == 1 || kind == 2 || kind == 4 { start.retry_policy = None; }
            start.workflow_run_timeout = Some(Duration::seconds(5));
            runtime.start_workflow(start.clone()).await.unwrap();
            let result = if empty_result { Payloads::default() } else { Payloads(vec![Payload::new(b"new result")]) };
            if kind >= 3 { timeout_at(&runtime, &start, start.now + Duration::seconds(5), WorkflowTimeoutViolation::RunTimeout).await; }
            else {
                let mut completion = completion(&runtime, &start).await;
                if kind == 1 { completion.commands = vec![WorkflowCommand::CompleteWorkflow { result: result.clone() }]; }
                runtime.complete_workflow_task(completion).await.unwrap();
            }
            let (_, event) = successor(&runtime, &start).await.unwrap();
            let (actual_failure, actual_result) = match event.kind {
                HistoryEventKind::WorkflowExecutionStartedV2 { continued_failure, last_completion_result, .. } => (continued_failure, last_completion_result),
                _ => panic!("unlimited starts must be V2"),
            };
            let expected_failure = match kind { 1 => None, 3 | 4 => Some(workflow_task::workflow_run_timeout_failure()), _ => Some(failure()) };
            prop_assert_eq!(actual_failure.as_ref().map(|p| Failure::decode(p.data.as_slice()).unwrap()), expected_failure.as_ref().map(|p| Failure::decode(p.data.as_slice()).unwrap()));
            prop_assert_eq!(actual_result, match kind { 0 => None, 1 => Some(result), _ => start.last_completion_result });
            Ok(())
        })?;
    }

    // Feature: successor-semantics, Property 3: terminal retry decisions can still select a cron successor.
    #[test]
    fn selection_matches_table(policy_case in 0u8..4, cron in any::<bool>()) {
        executor().block_on(async {
            let runtime = runtime().await;
            let mut start = request(vec![1]);
            start.cron_schedule = cron.then(|| "@every 2s".into());
            match policy_case {
                0 => start.retry_policy = None,
                2 => start.retry_policy.as_mut().unwrap().maximum_attempts = 1,
                3 => start.retry_policy.as_mut().unwrap().non_retryable_error_types = vec!["retryable".into()],
                _ => {}
            }
            runtime.start_workflow(start.clone()).await.unwrap();
            runtime.complete_workflow_task(completion(&runtime, &start).await).await.unwrap();
            let history = runtime.repo.read_history(start.run_key, 0, 64).await.unwrap();
            let recorded = history.iter().find_map(|event| match &event.kind { HistoryEventKind::WorkflowExecutionFailed { retry_state, .. } => Some(retry_state.clone()), _ => None }).unwrap();
            prop_assert_eq!(recorded, match policy_case { 0 => RetryState::RetryPolicyNotSet, 1 => RetryState::InProgress, 2 => RetryState::MaximumAttemptsReached, _ => RetryState::NonRetryableFailure });
            let next = successor(&runtime, &start).await;
            prop_assert_eq!(next.is_some(), policy_case == 1 || cron);
            if let Some((state, event)) = next {
                prop_assert_eq!(state.attempt, if policy_case == 1 { 2 } else { 1 });
                let HistoryEventKind::WorkflowExecutionStartedV2 { initiator, .. } = event.kind else { panic!("start") };
                prop_assert_eq!(initiator, Some(if policy_case == 1 { tokeira_kernel::ContinueAsNewInitiator::Retry } else { tokeira_kernel::ContinueAsNewInitiator::CronSchedule }));
            }
            Ok(())
        })?;
    }

    // Feature: successor-semantics, Property 3: retry completion or exhaustion returns to the original cron chain.
    #[test]
    fn retry_chain_returns_to_cron(completes in any::<bool>(), backoff_ms in 1i64..2000) {
        executor().block_on(async {
            let runtime = runtime().await;
            let mut start = request(vec![1]);
            start.cron_schedule = Some("@every 2s".into());
            start.retry_policy.as_mut().unwrap().maximum_attempts = 2;
            start.retry_policy.as_mut().unwrap().initial_interval = Duration::milliseconds(backoff_ms);
            runtime.start_workflow(start.clone()).await.unwrap();
            runtime.complete_workflow_task(completion(&runtime, &start).await).await.unwrap();
            let (retry, _) = successor(&runtime, &start).await.unwrap();
            let execution_time = retry.started_at + retry.workflow_start_delay.unwrap();
            release_delay(&runtime, retry.run_key, execution_time).await;
            let mut next = start.clone(); next.run_key = retry.run_key; next.run_id = retry.run_id; next.now = execution_time;
            let mut completion = start_task(&runtime, &next).await;
            if completes { completion.commands = vec![WorkflowCommand::CompleteWorkflow { result: Payloads::default() }]; }
            runtime.complete_workflow_task(completion).await.unwrap();
            let (cron, event) = successor(&runtime, &next).await.unwrap();
            prop_assert_eq!(cron.attempt, 1);
            prop_assert_eq!(cron.first_execution_run_id, Some(start.run_id));
            let HistoryEventKind::WorkflowExecutionStartedV2 { cron_schedule, initiator, .. } = event.kind else { panic!("start") };
            prop_assert_eq!(cron_schedule, start.cron_schedule);
            prop_assert_eq!(initiator, Some(tokeira_kernel::ContinueAsNewInitiator::CronSchedule));
            if !completes {
                let history = runtime.repo.read_history(retry.run_key, 0, 64).await.unwrap();
                let retry_state = history.iter().find_map(|event| match &event.kind { HistoryEventKind::WorkflowExecutionFailed { retry_state, .. } => Some(retry_state), _ => None });
                prop_assert_eq!(retry_state, Some(&RetryState::MaximumAttemptsReached));
            }
            Ok(())
        })?;
    }

    // Feature: successor-semantics, Property 4: execution-age minimum, scanner clock and timer eligibility agree.
    #[test]
    fn minimum_and_timer_agree(kind in 0u8..3, age_ms in 1i64..2000, delay_ms in 1i64..2000, backoff_ms in 1i64..1500, lag_ms in 0i64..2000) {
        executor().block_on(async {
            let runtime = runtime().await;
            let mut start = request(vec![1]);
            start.workflow_start_delay = Some(Duration::milliseconds(delay_ms));
            start.workflow_run_timeout = Some(Duration::milliseconds(age_ms));
            start.retry_policy.as_mut().unwrap().initial_interval = Duration::milliseconds(backoff_ms);
            if kind == 2 { start.retry_policy = None; start.cron_schedule = Some("@every 2s".into()); }
            runtime.start_workflow(start.clone()).await.unwrap();
            let execution_time = start.now + Duration::milliseconds(delay_ms);
            let now = execution_time + Duration::milliseconds(age_ms + if kind == 0 { 0 } else { lag_ms });
            let before_start = OffsetDateTime::now_utc();
            if kind == 0 {
                release_delay(&runtime, start.run_key, execution_time).await;
                let mut completion = completion(&runtime, &start).await;
                completion.now = now;
                runtime.complete_workflow_task(completion).await.unwrap();
            } else { timeout_at(&runtime, &start, now, WorkflowTimeoutViolation::RunTimeout).await; }
            let (state, _) = successor(&runtime, &start).await.unwrap();
            let raw = if kind == 2 { crate::schedule::cron_backoff_for_next_schedule("@every 2s", execution_time, now).unwrap() } else { Duration::milliseconds(backoff_ms) };
            let age = now - execution_time;
            let expected = if age + raw < Duration::seconds(1) { Duration::seconds(1) - age } else { raw };
            prop_assert!(state.started_at >= before_start && state.started_at <= OffsetDateTime::now_utc());
            prop_assert_eq!(state.workflow_start_delay, Some(expected));
            let deadline = state.started_at + expected;
            if expected > Duration::ZERO {
                prop_assert!(state.pending_workflow_task.is_none());
                prop_assert!(!runtime.repo.list_due_timers(deadline - Duration::nanoseconds(1), 64).await.unwrap().iter().any(|t| t.run_key == state.run_key));
                let due = runtime.repo.list_due_timers(deadline, 64).await.unwrap();
                prop_assert!(due.iter().any(|t| t.run_key == state.run_key && t.fire_at == deadline));
                release_delay(&runtime, state.run_key, deadline).await;
                let LoadedRun::Existing(ready) = runtime.repo.load_run(state.run_key).await.unwrap() else { panic!("successor") };
                prop_assert!(ready.pending_workflow_task.is_some());
            } else { prop_assert!(state.pending_workflow_task.is_some()); }
            Ok(())
        })?;
    }

    // Feature: successor-semantics, Property 6: an execution deadline ends the chain regardless of policy or cron.
    #[test]
    fn expired_chain_is_terminal(timeout_ms in 1i64..10000, lag_ms in 0i64..2000, policy in any::<bool>(), cron in any::<bool>()) {
        executor().block_on(async {
            let runtime = runtime().await;
            let mut start = request(vec![1]);
            start.workflow_execution_timeout = Some(Duration::milliseconds(timeout_ms));
            start.workflow_run_timeout = Some(Duration::milliseconds(timeout_ms));
            if !policy { start.retry_policy = None; }
            start.cron_schedule = cron.then(|| "@every 1s".into());
            runtime.start_workflow(start.clone()).await.unwrap();
            timeout_at(&runtime, &start, start.now + Duration::milliseconds(timeout_ms + lag_ms), WorkflowTimeoutViolation::ExecutionTimeout).await;
            prop_assert!(successor(&runtime, &start).await.is_none());
            prop_assert_eq!(runtime.repo.find_latest_run(start.namespace_id, &start.workflow_id).await.unwrap(), Some(start.run_key));
            prop_assert_eq!(runtime.repo.list_runs_for_namespace(start.namespace_id).await.unwrap(), vec![start.run_key]);
            let LoadedRun::Existing(state) = runtime.repo.load_run(start.run_key).await.unwrap() else { panic!("closed run") };
            prop_assert_eq!(state.status, tokeira_types::ExecutionStatus::TimedOut);
            Ok(())
        })?;
    }

    // Feature: successor-semantics, Property 7: continue-as-new uses command metadata and original links.
    #[test]
    fn continue_as_new_uses_command_metadata(age_ms in 1i64..2000, bytes in prop::collection::vec(any::<u8>(), 0..48), absent in any::<bool>()) {
        executor().block_on(async {
            let runtime = runtime().await;
            let start = request(vec![0]);
            runtime.start_workflow(start.clone()).await.unwrap();
            let mut command_start = request(bytes);
            command_start.search_attributes = SearchAttributes([("search".into(), SearchAttrValue::Int(23))].into());
            if absent { command_start.header = None; command_start.memo = Memo::default(); command_start.search_attributes = SearchAttributes::default(); }
            let mut completion = completion(&runtime, &start).await;
            completion.now = start.now + Duration::milliseconds(age_ms);
            completion.commands = vec![WorkflowCommand::UpsertMemo(Memo([("memo".into(), Payload::new(b"current"))].into())), WorkflowCommand::UpsertSearchAttributes(SearchAttributes([("search".into(), SearchAttrValue::Int(99))].into())), continue_command(&command_start)];
            runtime.complete_workflow_task(completion).await.unwrap();
            let (state, event) = successor(&runtime, &start).await.unwrap();
            let actual = started_event_inputs(&event).unwrap();
            prop_assert_eq!(actual.header, command_start.header);
            prop_assert_eq!(actual.memo, command_start.memo);
            prop_assert_eq!(actual.search_attributes, command_start.search_attributes);
            prop_assert_eq!(actual.input, command_start.input);
            prop_assert_eq!(actual.links, start.links);
            prop_assert_eq!(state.workflow_start_delay, (age_ms < 1000).then(|| Duration::milliseconds(1000 - age_ms)));
            prop_assert!(state.started_at > start.now + Duration::milliseconds(age_ms));
            Ok(())
        })?;
    }

    // Feature: successor-semantics, exploration: original start metadata survives retry.
    #[test]
    fn exploration_original_metadata(bytes in prop::collection::vec(any::<u8>(), 1..8)) {
        let (expected, actual) = executor().block_on(async {
            let runtime = runtime().await;
            let request = request(bytes);
            runtime.start_workflow(request.clone()).await.unwrap();
            runtime.complete_workflow_task(completion(&runtime, &request).await).await.unwrap();
            let (_, event) = successor(&runtime, &request).await.unwrap();
            let metadata = match event.kind {
                HistoryEventKind::WorkflowExecutionStarted { header, links, .. }
                | HistoryEventKind::WorkflowExecutionStartedV2 { header, links, .. } => (header, links),
                _ => panic!("started event expected"),
            };
            ((request.header, request.links), metadata)
        });
        prop_assert_eq!(actual, expected);
    }

    // Feature: successor-semantics, exploration: a retry retains its cron schedule.
    #[test]
    fn exploration_retry_preserves_cron(minutes in 1u8..10) {
        let (actual, expected) = executor().block_on(async {
            let runtime = runtime().await;
            let mut request = request(vec![1]);
            request.cron_schedule = Some(format!("*/{minutes} * * * *"));
            runtime.start_workflow(request.clone()).await.unwrap();
            runtime.complete_workflow_task(completion(&runtime, &request).await).await.unwrap();
            let (_, event) = successor(&runtime, &request).await.unwrap();
            let cron = match event.kind {
                HistoryEventKind::WorkflowExecutionStarted { cron_schedule, .. }
                | HistoryEventKind::WorkflowExecutionStartedV2 { cron_schedule, .. } => cron_schedule,
                _ => panic!("started event expected"),
            };
            (cron, request.cron_schedule)
        });
        prop_assert_eq!(actual, expected);
    }

    // Feature: successor-semantics, exploration: a timeout retry carries its error and prior result.
    #[test]
    fn exploration_timeout_outcome(bytes in prop::collection::vec(any::<u8>(), 1..8)) {
        let (actual, expected) = executor().block_on(async {
            let runtime = runtime().await;
            let mut request = request(vec![1]);
            request.workflow_run_timeout = Some(Duration::seconds(5));
            request.last_completion_result = Some(Payloads(vec![Payload::new(bytes)]));
            runtime.start_workflow(request.clone()).await.unwrap();
            let entry = runtime.workflow_timeout_tracking.snapshot().into_iter().find(|e| e.run_key == request.run_key).unwrap();
            submit_workflow_timeout(runtime.repo.clone(), runtime.lanes.clone(), runtime.lanes.len(), entry,
                WorkflowTimeoutViolation::RunTimeout, request.now + Duration::seconds(5)).await.unwrap();
            let (_, event) = successor(&runtime, &request).await.unwrap();
            let outcome = match event.kind {
                HistoryEventKind::WorkflowExecutionStarted { continued_failure, last_completion_result, .. }
                | HistoryEventKind::WorkflowExecutionStartedV2 { continued_failure, last_completion_result, .. } => (continued_failure, last_completion_result),
                _ => panic!("started event expected"),
            };
            (outcome, (Some(workflow_task::workflow_run_timeout_failure()), request.last_completion_result))
        });
        prop_assert_eq!(actual, expected);
    }

    // Feature: successor-semantics, exploration: declining retry does not end an eligible cron chain.
    #[test]
    fn exploration_declined_retry_resumes_cron(minutes in 1u8..10) {
        let has_successor = executor().block_on(async {
            let runtime = runtime().await;
            let mut request = request(vec![1]);
            request.retry_policy.as_mut().unwrap().maximum_attempts = 1;
            request.cron_schedule = Some(format!("*/{minutes} * * * *"));
            runtime.start_workflow(request.clone()).await.unwrap();
            runtime.complete_workflow_task(completion(&runtime, &request).await).await.unwrap();
            successor(&runtime, &request).await.is_some()
        });
        prop_assert!(has_successor, "retry exhaustion must resume cron");
    }

    // Feature: successor-semantics, exploration: rapid retries respect the minimum execution interval.
    #[test]
    fn exploration_minimum_delay(age_ms in 1i64..400, backoff_ms in 1i64..400) {
        let delay = executor().block_on(async {
            let runtime = runtime().await;
            let mut request = request(vec![1]);
            request.retry_policy.as_mut().unwrap().initial_interval = Duration::milliseconds(backoff_ms);
            runtime.start_workflow(request.clone()).await.unwrap();
            let mut completion = completion(&runtime, &request).await;
            completion.now = request.now + Duration::milliseconds(age_ms);
            runtime.complete_workflow_task(completion).await.unwrap();
            successor(&runtime, &request).await.unwrap().0.workflow_start_delay
        });
        prop_assert_eq!(delay, Some(Duration::milliseconds(1000 - age_ms)));
    }

    // Feature: successor-semantics, exploration: an exact cron tick still observes the minimum interval.
    #[test]
    fn exploration_cron_minimum_delay(age_ms in 1i64..1000) {
        let delay = executor().block_on(async {
            let runtime = runtime().await;
            let mut request = request(vec![1]);
            request.now = clock() + Duration::seconds(1) - Duration::milliseconds(age_ms);
            request.request.received_at = request.now;
            request.retry_policy = None;
            request.cron_schedule = Some("@every 1s".into());
            runtime.start_workflow(request.clone()).await.unwrap();
            let mut completion = completion(&runtime, &request).await;
            completion.now = clock() + Duration::seconds(1);
            completion.commands = vec![WorkflowCommand::CompleteWorkflow { result: Payloads::default() }];
            runtime.complete_workflow_task(completion).await.unwrap();
            successor(&runtime, &request).await.unwrap().0.workflow_start_delay
        });
        prop_assert_eq!(delay, Some(Duration::milliseconds(1000 - age_ms)));
    }
}

#[tokio::test(start_paused = true)]
async fn invalid_duration_commands_fail_and_reschedule_atomically() {
    for cause in [
        tokeira_kernel::WorkflowTaskFailedCause::BadStartTimerAttributes,
        tokeira_kernel::WorkflowTaskFailedCause::BadScheduleActivityAttributes,
        tokeira_kernel::WorkflowTaskFailedCause::BadStartChildExecutionAttributes,
        tokeira_kernel::WorkflowTaskFailedCause::BadContinueAsNewAttributes,
        tokeira_kernel::WorkflowTaskFailedCause::BadScheduleNexusOperationAttributes,
    ] {
        let runtime = runtime().await;
        let start = request(vec![1]);
        let mut completion = seed_history(&runtime, &start, 0).await;
        completion.commands = vec![
            WorkflowCommand::StartTimer {
                timer_id: "discarded".into(),
                fire_at: clock() + Duration::seconds(10),
            },
            WorkflowCommand::InvalidDuration {
                cause: cause.clone(),
                message: "negative duration".into(),
                workflow_type: String::new(),
                task_queue: String::new(),
            },
        ];
        let error = runtime
            .complete_workflow_task(completion)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("negative duration"));
        let history = runtime
            .repo
            .read_history(start.run_key, 0, 64)
            .await
            .unwrap();
        let failure = history
            .iter()
            .find_map(|event| match &event.kind {
                HistoryEventKind::WorkflowTaskFailed {
                    failure_cause,
                    failure_details,
                    ..
                } => Some((failure_cause, failure_details)),
                _ => None,
            })
            .unwrap();
        assert_eq!(failure.0, &cause);
        let payload = failure.1.as_ref().unwrap();
        let failure = tokeira_proto::conversions::common::payload_to_failure(payload);
        assert!(failure.message.contains("negative duration"));
        let LoadedRun::Existing(state) = runtime.repo.load_run(start.run_key).await.unwrap() else {
            panic!("missing run")
        };
        assert!(state.pending_workflow_task.is_some());
        assert!(!state.timers.contains_key("discarded"));
        assert!(!history.iter().any(|event| matches!(
            event.kind,
            HistoryEventKind::TimerStarted { .. } | HistoryEventKind::WorkflowTaskCompleted { .. }
        )));
    }
}

#[tokio::test(start_paused = true)]
async fn continue_as_new_timeouts_reach_both_events_and_the_run_deadline() {
    for (requested_run, requested_task, expected_run, expected_task) in [
        (None, 0, 30, 7),
        (Some(5), 0, 5, 5),
        (Some(90), 80, 60, 60),
        (Some(40), 10, 40, 10),
    ] {
        let (_, runtime) = timer_deadline_tests::fixture().await;
        let mut start = timer_deadline_tests::start(&runtime, false);
        start.workflow_execution_timeout = Some(Duration::seconds(60));
        start.workflow_run_timeout = Some(Duration::seconds(30));
        start.workflow_task_timeout = Duration::seconds(7);
        runtime.start_workflow(start.clone()).await.unwrap();
        let mut completion = completion(&runtime, &start).await;
        let mut requested = start.clone();
        requested.workflow_run_timeout = requested_run.map(Duration::seconds);
        requested.workflow_task_timeout = Duration::seconds(requested_task);
        let command = continue_command(&requested);
        completion.commands = vec![if requested_run.is_none() {
            WorkflowCommand::ContinueAsNewWithBackoff {
                command: Box::new(command),
                backoff: Duration::seconds(2),
            }
        } else {
            command
        }];
        runtime.complete_workflow_task(completion).await.unwrap();
        let (state, started) = successor(&runtime, &start).await.unwrap();
        let history = runtime
            .repo
            .read_history(start.run_key, 0, 64)
            .await
            .unwrap();
        let HistoryEventKind::WorkflowExecutionContinuedAsNew {
            workflow_run_timeout,
            workflow_task_timeout,
            ..
        } = history.last().unwrap().kind
        else {
            panic!("expected continued-as-new close")
        };
        let expected = (
            Some(Duration::seconds(expected_run)),
            Duration::seconds(expected_task),
        );
        assert_eq!((workflow_run_timeout, workflow_task_timeout), expected);
        let HistoryEventKind::WorkflowExecutionStartedV3 {
            workflow_run_timeout,
            workflow_task_timeout,
            ..
        } = started.kind
        else {
            panic!("expected successor start")
        };
        assert_eq!((workflow_run_timeout, workflow_task_timeout), expected);
        assert_eq!(
            (state.workflow_run_timeout, state.workflow_task_timeout),
            expected
        );
        let tracked = runtime
            .workflow_timeout_tracking
            .snapshot()
            .into_iter()
            .find(|entry| entry.run_key == state.run_key)
            .unwrap();
        assert_eq!(tracked.workflow_run_timeout, expected.0);
        if requested_run.is_none() {
            let due = state.started_at + Duration::seconds(32);
            assert_eq!(
                evaluate_workflow_timeout(&tracked, due - Duration::NANOSECOND),
                None
            );
            assert_eq!(
                evaluate_workflow_timeout(&tracked, due + Duration::NANOSECOND),
                Some(WorkflowTimeoutViolation::RunTimeout)
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn replay_preserves_a_continued_as_new_event_without_a_run_timeout() {
    let runtime = runtime().await;
    let mut start = request(vec![1]);
    start.workflow_execution_timeout = Some(Duration::minutes(1));
    start.workflow_run_timeout = Some(Duration::seconds(30));
    start.workflow_task_timeout = Duration::seconds(7);
    let mut completion = seed_history(&runtime, &start, 0).await;
    completion.commands = vec![continue_command(&start)];
    let mut close = BasicKernel
        .apply(
            runtime.repo.load_run(start.run_key).await.unwrap(),
            Command::WorkflowTaskCompleted(completion),
        )
        .unwrap();
    let HistoryEventKind::WorkflowExecutionContinuedAsNew {
        workflow_run_timeout,
        workflow_task_timeout,
        ..
    } = &mut close.history_events.last_mut().unwrap().kind
    else {
        panic!("expected continued-as-new close")
    };
    *workflow_run_timeout = None;
    *workflow_task_timeout = Duration::seconds(10);
    let successor = build_successor_start(
        &close,
        Some(&SuccessorPlan::ContinueAsNew {
            links: Vec::new(),
            recorded_expiration: None,
            zero_execution_timeout: false,
        }),
        clock() + Duration::seconds(1),
    )
    .unwrap()
    .unwrap();
    assert_eq!(successor.workflow_run_timeout, None);
    assert_eq!(successor.workflow_task_timeout, Duration::seconds(10));
    let context = ReplayContext {
        run_key: successor.run_key,
        namespace_id: successor.namespace_id,
        workflow_id: successor.workflow_id.clone(),
        run_id: successor.run_id,
        deployment: None,
        build_id: None,
        parent_run_key: None,
        parent_workflow_id: None,
        first_run_started_at: successor.first_run_started_at,
    };
    let opened = BasicKernel
        .apply(LoadedRun::Absent, Command::Start(successor))
        .unwrap();
    let replayed = BasicKernel
        .replay_history_prefix(context, &opened.history_events)
        .unwrap();
    assert_eq!(replayed.workflow_run_timeout, None);
    assert_eq!(replayed.workflow_task_timeout, Duration::seconds(10));
}

#[tokio::test(start_paused = true)]
async fn continue_as_new_records_capped_backoff_in_successor_history() {
    let runtime = runtime().await;
    let start = request(vec![1]);
    let mut completion = seed_history(&runtime, &start, 0).await;
    let backoff = Duration::seconds(3_153_600_000);
    completion.commands = vec![WorkflowCommand::ContinueAsNewWithBackoff {
        command: Box::new(continue_command(&start)),
        backoff,
    }];
    runtime.complete_workflow_task(completion).await.unwrap();
    let (state, _) = successor(&runtime, &start).await.unwrap();
    assert_eq!(state.workflow_start_delay, Some(backoff));
    let history = runtime
        .repo
        .read_history(start.run_key, 0, 64)
        .await
        .unwrap();
    assert!(history.iter().any(|event| matches!(
        &event.kind,
        HistoryEventKind::WorkflowExecutionContinuedAsNew {
            backoff_start_interval: Some(recorded),
            ..
        } if *recorded == backoff
    )));
}

fn retry_window_policy() -> RetryPolicy {
    RetryPolicy {
        initial_interval: Duration::seconds(2),
        backoff_coefficient: 1.0,
        maximum_interval: None,
        maximum_attempts: 3,
        non_retryable_error_types: Vec::new(),
    }
}

async fn workflow_retry_window_outcome(
    run_timeout: bool,
    policy: RetryPolicy,
    execution_timeout: Duration,
    expected: RetryState,
) {
    let (_, runtime) = timer_deadline_tests::fixture().await;
    let mut start = timer_deadline_tests::start(&runtime, false);
    start.workflow_execution_timeout = Some(execution_timeout);
    start.workflow_run_timeout = run_timeout.then_some(Duration::seconds(5));
    start.workflow_task_timeout = Duration::minutes(1);
    start.retry_policy = Some(policy);
    runtime.start_workflow(start.clone()).await.unwrap();
    let mut task = if run_timeout {
        None
    } else {
        Some(completion(&runtime, &start).await)
    };
    tokio::time::advance(std::time::Duration::from_secs(10)).await;
    let now = runtime.clock.now();
    if run_timeout {
        timeout_at(&runtime, &start, now, WorkflowTimeoutViolation::RunTimeout).await;
    } else {
        let mut task = task.take().unwrap();
        task.now = now;
        task.request.received_at = now;
        runtime.complete_workflow_task(task).await.unwrap();
    }
    let history = runtime
        .repo
        .read_history_to_end(start.run_key, 0)
        .await
        .unwrap();
    let (retry_state, next_run_id) = history
        .iter()
        .find_map(|event| match &event.kind {
            HistoryEventKind::WorkflowExecutionFailed {
                retry_state,
                new_execution_run_id,
                ..
            } if !run_timeout => Some((retry_state, new_execution_run_id)),
            HistoryEventKind::WorkflowExecutionTimedOut {
                retry_state,
                new_execution_run_id,
                ..
            } if run_timeout => Some((retry_state, new_execution_run_id)),
            _ => None,
        })
        .expect("the predecessor must close through the selected path");
    assert_eq!(retry_state, &expected);
    let retrying = expected == RetryState::InProgress;
    assert_eq!(next_run_id.is_some(), retrying);
    let next = successor(&runtime, &start).await;
    assert_eq!(next.is_some(), retrying);
    if let Some((next, event)) = next {
        assert_ne!(next.run_id, start.run_id);
        assert_eq!(Some(next.run_id), *next_run_id);
        assert_eq!(next.attempt, 2);
        assert_eq!(next.first_run_started_at, Some(start.now));
        assert!(matches!(
            event.kind,
            HistoryEventKind::WorkflowExecutionStartedV3 {
                initiator: Some(tokeira_kernel::ContinueAsNewInitiator::Retry),
                ..
            }
        ));
    } else {
        assert_eq!(
            runtime
                .repo
                .list_runs_for_namespace(start.namespace_id)
                .await
                .unwrap(),
            vec![start.run_key]
        );
    }
    discovery_tests::stop(&runtime).await;
}

#[tokio::test(start_paused = true)]
async fn workflow_failure_retry_at_expiration_starts_new_run() {
    // The workflow failure caller uses the inclusive retry deadline
    // (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:887-913,
    // service/history/workflow/mutable_state_impl.go:1773-1783,
    // service/history/workflow/retry.go:108 @ v1.32.0).
    workflow_retry_window_outcome(
        false,
        retry_window_policy(),
        Duration::seconds(12),
        RetryState::InProgress,
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn workflow_failure_retry_rounds_expiration_up_to_next_start() {
    workflow_retry_window_outcome(
        false,
        retry_window_policy(),
        Duration::seconds(12) - Duration::NANOSECOND,
        RetryState::InProgress,
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn workflow_failure_retry_after_rounded_expiration_ends_chain() {
    workflow_retry_window_outcome(
        false,
        retry_window_policy(),
        Duration::seconds(12) - Duration::milliseconds(1),
        RetryState::Timeout,
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn workflow_failure_retry_one_nanosecond_before_expiration_starts_new_run() {
    // A next start before expiration remains retryable
    // (service/history/workflow/retry.go:108-111 @ v1.32.0).
    workflow_retry_window_outcome(
        false,
        retry_window_policy(),
        Duration::seconds(12) + Duration::nanoseconds(1),
        RetryState::InProgress,
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn run_timeout_retry_at_expiration_starts_new_run() {
    // Expiration is still after now; the shared retry check admits equality
    // for the next run (service/history/timer_queue_active_task_executor.go:690-710,
    // service/history/workflow/mutable_state_impl.go:1773-1783,
    // service/history/workflow/retry.go:108 @ v1.32.0).
    workflow_retry_window_outcome(
        true,
        retry_window_policy(),
        Duration::seconds(12),
        RetryState::InProgress,
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn run_timeout_retry_rounds_expiration_up_to_next_start() {
    workflow_retry_window_outcome(
        true,
        retry_window_policy(),
        Duration::seconds(12) - Duration::NANOSECOND,
        RetryState::InProgress,
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn run_timeout_retry_after_rounded_expiration_ends_chain() {
    workflow_retry_window_outcome(
        true,
        retry_window_policy(),
        Duration::seconds(12) - Duration::milliseconds(1),
        RetryState::Timeout,
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn run_timeout_retry_one_nanosecond_before_expiration_starts_new_run() {
    // The next run remains within the execution's retry window
    // (service/history/timer_queue_active_task_executor.go:692-704,
    // service/history/workflow/retry.go:108-111 @ v1.32.0).
    workflow_retry_window_outcome(
        true,
        retry_window_policy(),
        Duration::seconds(12) + Duration::nanoseconds(1),
        RetryState::InProgress,
    )
    .await;
}

fn execution_of(start: &StartRequest) -> ExecutionRef {
    ExecutionRef {
        namespace_id: start.namespace_id,
        workflow_id: start.workflow_id.clone(),
        run_id: Some(start.run_id),
    }
}

fn version(build: &str) -> WorkerDeploymentVersionRef {
    WorkerDeploymentVersionRef {
        deployment_name: "d".into(),
        build_id: build.into(),
    }
}

#[tokio::test(start_paused = true)]
async fn pending_one_time_override_refuses_each_close_as_unhandled() {
    for kind in 0..3 {
        let runtime = runtime().await;
        let start = request(vec![1]);
        let mut reply = seed_history(&runtime, &start, 0).await;
        reply.commands = vec![match kind {
            0 => continue_command(&start),
            1 => WorkflowCommand::FailWorkflow { failure: failure() },
            _ => WorkflowCommand::CompleteWorkflow {
                result: Payloads::default(),
            },
        }];
        let movement = VersioningOverride::OneTime {
            target: version("b"),
        };
        runtime
            .update_workflow_execution_options(
                execution_of(&start),
                VersioningOverrideChange::Set(movement.clone()),
                FieldChange::Unchanged,
                RequestContext::unattributed(start.now),
                None,
                crate::VersionReactivation::Unchecked,
            )
            .await
            .unwrap();
        let error = runtime.complete_workflow_task(reply).await.unwrap_err();
        assert_eq!(
            error
                .downcast_ref::<crate::InvalidWorkflowCommand>()
                .unwrap()
                .message,
            "UnhandledCommand"
        );
        let LoadedRun::Existing(stored) = runtime.repo.load_run(start.run_key).await.unwrap()
        else {
            panic!("missing run")
        };
        assert!(stored.is_open());
        assert_eq!(stored.versioning_override(), Some(&movement));
        assert!(successor(&runtime, &start).await.is_none());
        assert!(runtime.repo.history_snapshot().await[&start.run_key].iter().any(|event|
            matches!(&event.kind, HistoryEventKind::WorkflowExecutionOptionsUpdated {
                versioning_override: FieldChange::Set(value), .. } if value == &movement)));
    }
}

fn legacy_worker() -> WorkflowTaskWorkerVersion {
    WorkflowTaskWorkerVersion {
        binary_checksum: String::new(),
        stamp: Some(WorkerVersionStamp::versioned(&BuildId("b".into()))),
    }
}

async fn legacy_completion(
    runtime: &TokeiraRuntime<InMemoryStore>,
    start: &StartRequest,
) -> WorkflowTaskCompletedRequest {
    let task = runtime
        .poll_workflow_task(
            QueueKey {
                namespace_id: start.namespace_id,
                task_queue: start.task_queue.clone(),
                task_kind: TaskKind::Workflow,
                deployment: None,
                build_id: start.build_id.clone(),
            },
            WorkerIdentity("worker".into()),
            std::time::Duration::from_secs(1),
        )
        .await
        .unwrap()
        .expect("workflow task");
    let mut completion = completion_inline_tests::completion(&task, false);
    completion.now = runtime.clock.now();
    completion.request.received_at = completion.now;
    completion.worker_version = Some(legacy_worker());
    completion
}

fn legacy_activity(id: &str, linked: bool, attempts: u32) -> WorkflowCommand {
    let mut activity = completion_eager_tests::schedule(id, true);
    let WorkflowCommand::ScheduleActivity {
        use_workflow_build_id,
        request_eager_execution,
        start_to_close_timeout,
        retry_policy,
        ..
    } = &mut activity
    else {
        unreachable!()
    };
    *use_workflow_build_id = linked;
    *request_eager_execution = false;
    *start_to_close_timeout = Some(Duration::seconds(1));
    *retry_policy = Some(RetryPolicy {
        initial_interval: Duration::milliseconds(100),
        maximum_attempts: attempts,
        ..retry_window_policy()
    });
    activity
}

async fn poll_legacy_activity(
    runtime: &TokeiraRuntime<InMemoryStore>,
    start: &StartRequest,
    linked: bool,
    attempt: u32,
) -> ActivityTaskToken {
    let current = !linked && runtime.deployment_registry().is_some();
    let queue = QueueKey {
        namespace_id: start.namespace_id,
        task_queue: TaskQueueName("activities".into()),
        task_kind: TaskKind::Activity,
        deployment: current.then(|| DeploymentId("deployment".into())),
        build_id: if current {
            Some(BuildId("current".into()))
        } else {
            linked.then(|| BuildId("b".into()))
        },
    };
    let task = runtime
        .poll_activity_task(
            queue,
            WorkerIdentity("worker".into()),
            std::time::Duration::from_secs(1),
        )
        .await
        .unwrap()
        .expect("activity on its selected queue");
    assert_eq!(
        task.activity_id,
        if linked { "linked" } else { "independent" }
    );
    assert_eq!(task.attempt, attempt);
    if linked {
        let LoadedRun::Existing(state) = runtime.repo.load_run(start.run_key).await.unwrap() else {
            panic!("missing run")
        };
        assert_eq!(state.versioning_info.as_ref().unwrap().revision_number, 7);
        assert_eq!(state.activity_start_receipts["linked"].dispatch_revision, 0);
    }
    task.token
}

async fn fail_legacy_activity(runtime: &TokeiraRuntime<InMemoryStore>, token: ActivityTaskToken) {
    runtime
        .fail_activity_task(
            token,
            failure(),
            crate::retry::ActivityFailure::Application {
                error_type: "retryable".into(),
                non_retryable: false,
                next_retry_delay: None,
            },
            None,
            None,
            RequestContext::unattributed(runtime.clock.now()),
        )
        .await
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn legacy_build_activity_polls_follow_the_schedule_through_retry_timeout_and_restart() {
    for (registry, inherited) in [(false, true), (true, true), (false, false), (true, false)] {
        let (store, runtime) = timer_deadline_tests::fixture().await;
        let runtime = if registry {
            runtime.with_worker_deployment_repository(store.clone())
        } else {
            runtime
        };
        let mut start = timer_deadline_tests::start(&runtime, false);
        start.inherited_versioning_info = Some(WorkflowVersioningInfo {
            revision_number: 7,
            ..Default::default()
        });
        if let Some(registry) = runtime.deployment_registry() {
            register_activity_version(
                &registry,
                start.namespace_id,
                "deployment",
                "current",
                "activities",
            )
            .await;
            set_current_activity_version(&registry, start.namespace_id, "deployment", "current")
                .await;
        }
        if inherited {
            start.continued_execution_run_id = Some(RunId::new());
            start.build_id = Some(BuildId("b".into()));
        }
        runtime.start_workflow(start.clone()).await.unwrap();
        let mut reply = legacy_completion(&runtime, &start).await;
        reply.commands = vec![
            legacy_activity("linked", true, 3),
            legacy_activity("independent", false, 3),
        ];
        runtime.complete_workflow_task(reply).await.unwrap();
        for attempt in 1..=2 {
            let linked = poll_legacy_activity(&runtime, &start, true, attempt).await;
            let independent = poll_legacy_activity(&runtime, &start, false, attempt).await;
            let failed = if attempt == 1 { linked } else { independent };
            fail_legacy_activity(&runtime, failed).await;
            tokio::time::advance(std::time::Duration::from_secs(2)).await;
            crate::activity_timeout::scan_activity_timeouts_once(
                &runtime.activity_retry_deps(),
                Some(ShardId(0)),
                &runtime.lanes,
                runtime.lanes.len(),
                &ActivityTimeoutScannerConfig::default(),
            )
            .await;
            tokio::time::advance(std::time::Duration::from_millis(100)).await;
            crate::activity_eligibility::scan_activity_eligibility_once(
                &runtime.activity_retry_deps(),
                ShardId(0),
                runtime.clock.now(),
            )
            .await;
        }
        let clock = runtime.clock.clone();
        discovery_tests::stop(&runtime).await;
        let restarted = timer_deadline_tests::fixture_on(store.clone(), clock).await;
        let restarted = if registry {
            restarted.with_worker_deployment_repository(store)
        } else {
            restarted
        };
        restarted.ready().await.unwrap();
        for linked in [false, true] {
            poll_legacy_activity(&restarted, &start, linked, 3).await;
        }
        discovery_tests::stop(&restarted).await;
    }
}

fn activity_queue(start: &StartRequest, build: Option<&str>) -> QueueKey {
    QueueKey {
        namespace_id: start.namespace_id,
        task_queue: TaskQueueName("activities".into()),
        task_kind: TaskKind::Activity,
        deployment: None,
        build_id: build.map(|build| BuildId(build.into())),
    }
}

// A negative check alone cannot tell a missing offer from one not yet
// published. Each one below is followed by a poll that waits for the same
// attempt on the build it belongs to.
async fn offered_now(runtime: &TokeiraRuntime<InMemoryStore>, queue: &QueueKey) -> bool {
    runtime
        .poll_activity_task(
            queue.clone(),
            WorkerIdentity("worker".into()),
            std::time::Duration::ZERO,
        )
        .await
        .unwrap()
        .is_some()
}

async fn take_offer(
    runtime: &TokeiraRuntime<InMemoryStore>,
    queue: &QueueKey,
    attempt: u32,
) -> ActivityTaskToken {
    let task = runtime
        .poll_activity_task(
            queue.clone(),
            WorkerIdentity("worker".into()),
            std::time::Duration::from_secs(1),
        )
        .await
        .unwrap()
        .expect("attempt offered on its build");
    assert_eq!(
        (task.activity_id.as_str(), task.attempt),
        ("linked", attempt)
    );
    task.token
}

async fn retry_after_backoff(runtime: &TokeiraRuntime<InMemoryStore>, token: ActivityTaskToken) {
    fail_legacy_activity(runtime, token).await;
    tokio::time::advance(std::time::Duration::from_millis(100)).await;
    crate::activity_eligibility::scan_activity_eligibility_once(
        &runtime.activity_retry_deps(),
        ShardId(0),
        runtime.clock.now(),
    )
    .await;
}

fn stamped(build: Option<&str>, use_versioning: bool) -> WorkflowTaskWorkerVersion {
    WorkflowTaskWorkerVersion {
        binary_checksum: String::new(),
        stamp: build.map(|build| WorkerVersionStamp {
            build_id: build.into(),
            use_versioning,
        }),
    }
}

async fn load(store: &InMemoryStore, start: &StartRequest) -> WorkflowState {
    let LoadedRun::Existing(run) = store.load_run(start.run_key).await.unwrap() else {
        panic!("missing run")
    };
    run
}

// A restart rebuilds the broker from durable state alone, as any rebuild
// of a queue home does.
async fn restart(
    runtime: &TokeiraRuntime<InMemoryStore>,
    store: &InMemoryStore,
) -> (Arc<InMemoryStore>, TokeiraRuntime<InMemoryStore>) {
    let clock = runtime.clock.clone();
    discovery_tests::stop(runtime).await;
    let restored = Arc::new(
        InMemoryStore::from_snapshot(&store.snapshot().await.unwrap())
            .unwrap()
            .with_clock(clock.clone()),
    );
    let restarted = timer_deadline_tests::fixture_on(restored.clone(), clock).await;
    restarted.ready().await.unwrap();
    (restored, restarted)
}

// Completes an inline workflow task with an opted-in stamp, asking for
// another inline task so the run can move its stamp again without a poll.
async fn move_stamp(
    runtime: &TokeiraRuntime<InMemoryStore>,
    task: &StartedWorkflowTask,
    build: &str,
) -> Option<StartedWorkflowTask> {
    let mut moved = completion_inline_tests::completion(task, false);
    moved.now = runtime.clock.now();
    moved.request.received_at = moved.now;
    moved.worker_version = Some(stamped(Some(build), true));
    moved.force_new_workflow_task = true;
    moved.inline_workflow_task = Some(tokeira_kernel::CompletionWorkflowTaskStart {
        scope: None,
        history_size_bytes: 0,
        advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
    });
    runtime
        .complete_workflow_task_with_result(moved)
        .await
        .unwrap()
        .workflow_task
}

// An activity scheduled without a workflow assignment follows the old
// compatible-version directive. When the opted-in stamp moves, matching
// keeps the offered task in its backlog, and the retry takes a fresh
// directive when its timer fires. A retry already due when the stamp
// moves again stays on the build it was offered on
// (service/history/worker_versioning_util.go:213-236,
// service/matching/task_queue_partition_manager.go:889-950 and
// service/history/timer_queue_active_task_executor.go:591-610 @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn legacy_build_redelivery_keeps_the_offered_build_and_retry_uses_the_new_stamp() {
    let (store, runtime) = timer_deadline_tests::fixture().await;
    let start = timer_deadline_tests::start(&runtime, false);
    runtime.start_workflow(start.clone()).await.unwrap();
    // The first task is polled from the unversioned queue and the others
    // start inline, so no start assigns a build.
    let mut reply = legacy_completion(&runtime, &start).await;
    reply.commands = vec![legacy_activity("linked", true, 3)];
    reply.force_new_workflow_task = true;
    reply.inline_workflow_task = Some(tokeira_kernel::CompletionWorkflowTaskStart {
        scope: None,
        history_size_bytes: 0,
        advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
    });
    let inline = runtime
        .complete_workflow_task_with_result(reply)
        .await
        .unwrap()
        .workflow_task
        .expect("inline workflow task");
    let run = load(&store, &start).await;
    assert_eq!(run.assigned_build_id(), None);
    assert_eq!(
        run.activities["linked"].worker_versioning,
        Default::default()
    );
    let inline = move_stamp(&runtime, &inline, "c")
        .await
        .expect("second inline workflow task");
    let run = load(&store, &start).await;
    assert_eq!(run.assigned_build_id(), None);
    assert_eq!(
        run.activities["linked"].worker_versioning.offered_build,
        Some(OfferedBuild::Build(BuildId("b".into())))
    );

    let (store, restarted) = restart(&runtime, &store).await;
    let (on_b, on_c, on_d) = (
        activity_queue(&start, Some("b")),
        activity_queue(&start, Some("c")),
        activity_queue(&start, Some("d")),
    );
    assert!(!offered_now(&restarted, &on_c).await);
    let token = take_offer(&restarted, &on_b, 1).await;
    retry_after_backoff(&restarted, token).await;
    assert!(!offered_now(&restarted, &on_b).await);

    // The retry is due on c when the stamp moves to d.
    move_stamp(&restarted, &inline, "d").await;
    let run = load(&store, &start).await;
    assert_eq!(
        run.activities["linked"].worker_versioning.offered_build,
        Some(OfferedBuild::Build(BuildId("c".into())))
    );
    let (_store, again) = restart(&restarted, &store).await;
    assert!(!offered_now(&again, &on_d).await);
    take_offer(&again, &on_c, 2).await;
    discovery_tests::stop(&again).await;
}

// An unversioned run resolves no legacy build, so it records no offer and
// its retry writes nothing when it becomes due. v1.32.0 likewise sends an
// unversioned retry with a nil directive and leaves mutable state alone
// (service/history/worker_versioning_util.go:213-238 and
// service/history/timer_queue_active_task_executor.go:603,627-631 @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn unversioned_compatible_retry_records_no_offer_and_commits_nothing_when_due() {
    let (store, runtime) = timer_deadline_tests::fixture().await;
    let start = timer_deadline_tests::start(&runtime, false);
    runtime.start_workflow(start.clone()).await.unwrap();
    let mut reply = legacy_completion(&runtime, &start).await;
    // The Go SDK reports its build with versioning off and asks activities
    // to follow the workflow's build by default.
    reply.worker_version = Some(stamped(Some("b"), false));
    reply.commands = vec![legacy_activity("linked", true, 3)];
    runtime.complete_workflow_task(reply).await.unwrap();
    let unversioned = activity_queue(&start, None);
    let token = take_offer(&runtime, &unversioned, 1).await;
    fail_legacy_activity(&runtime, token).await;
    let scheduled = load(&store, &start).await;
    tokio::time::advance(std::time::Duration::from_millis(100)).await;
    crate::activity_eligibility::scan_activity_eligibility_once(
        &runtime.activity_retry_deps(),
        ShardId(0),
        runtime.clock.now(),
    )
    .await;
    let due = load(&store, &start).await;
    assert_eq!(due.transition_seq, scheduled.transition_seq);
    assert_eq!(
        due.activities["linked"].worker_versioning,
        Default::default()
    );
    let stored = tokeira_storage::codec::encode_workflow_state(&due).unwrap();
    assert!(
        !tokeira_storage::codec::workflow_state_sections(&stored)
            .contains(&tokeira_storage::codec::BUILDS_SECTION)
    );
    take_offer(&runtime, &unversioned, 2).await;
    discovery_tests::stop(&runtime).await;
}

#[tokio::test(start_paused = true)]
async fn legacy_build_successors_after_activity_failure_run_timeout_and_cron_close() {
    for (timeout, cron) in [(false, false), (true, false), (true, true), (false, true)] {
        for inherited in [true, false] {
            let (store, runtime) = timer_deadline_tests::fixture().await;
            let mut start = timer_deadline_tests::start(&runtime, false);
            start.workflow_run_timeout = Some(Duration::seconds(5));
            if inherited {
                start.continued_execution_run_id = Some(RunId::new());
                start.build_id = Some(BuildId("b".into()));
            }
            if cron {
                start.cron_schedule = Some("@every 2s".into());
            } else {
                start.retry_policy = Some(retry_window_policy());
            }
            runtime.start_workflow(start.clone()).await.unwrap();
            let mut reply = legacy_completion(&runtime, &start).await;
            if timeout {
                runtime.complete_workflow_task(reply).await.unwrap();
                timeout_at(
                    &runtime,
                    &start,
                    start.now + Duration::seconds(5),
                    WorkflowTimeoutViolation::RunTimeout,
                )
                .await;
            } else {
                if cron {
                    reply.commands.push(WorkflowCommand::CompleteWorkflow {
                        result: Payloads::default(),
                    });
                } else {
                    reply.worker_version = inherited.then(legacy_worker);
                    reply
                        .commands
                        .push(legacy_activity("independent", false, 1));
                    runtime.complete_workflow_task(reply).await.unwrap();
                    let token = poll_legacy_activity(&runtime, &start, false, 1).await;
                    fail_legacy_activity(&runtime, token).await;
                    let history = store.read_history_to_end(start.run_key, 0).await.unwrap();
                    assert!(
                        history
                            .iter()
                            .any(|e| matches!(e.kind, HistoryEventKind::ActivityTaskFailed { .. }))
                    );
                    reply = legacy_completion(&runtime, &start).await;
                    reply
                        .commands
                        .push(WorkflowCommand::FailWorkflow { failure: failure() });
                }
                runtime.complete_workflow_task(reply).await.unwrap();
            }
            let (next, event) = successor(&runtime, &start).await.unwrap();
            assert_eq!(event.kind.inherited_build_id(), start.build_id.as_ref());
            assert_eq!(next.assigned_build_id(), start.build_id.as_ref());
            let source = if inherited || cron {
                None
            } else {
                legacy_worker().stamp
            };
            assert_eq!(event.kind.source_version_stamp(), source.as_ref());
            assert_eq!(
                next.versioning_info
                    .as_ref()
                    .and_then(|info| info.most_recent_worker_version_stamp.as_ref()),
                source.as_ref()
            );
            let HistoryEventKind::WorkflowExecutionStartedV2 { initiator, .. } = event.kind else {
                panic!("start")
            };
            assert_eq!(
                initiator,
                Some(if cron {
                    tokeira_kernel::ContinueAsNewInitiator::CronSchedule
                } else {
                    tokeira_kernel::ContinueAsNewInitiator::Retry
                })
            );
            discovery_tests::stop(&runtime).await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn legacy_build_queries_share_the_worker_directive() {
    for inherited in [false, true] {
        let runtime = runtime().await;
        let mut start = request(vec![1]);
        if inherited {
            start.continued_execution_run_id = Some(RunId::new());
            start.build_id = Some(BuildId("b".into()));
        }
        runtime.start_workflow(start.clone()).await.unwrap();
        let mut reply = start_task_on(
            &runtime,
            &start,
            inherited.then(|| WorkerDeploymentVersionRef {
                deployment_name: String::new(),
                build_id: "b".into(),
            }),
        )
        .await;
        reply.commands.clear();
        reply.worker_version = Some(legacy_worker());
        runtime.complete_workflow_task(reply).await.unwrap();
        let queue = QueueKey {
            namespace_id: start.namespace_id,
            task_queue: start.task_queue.clone(),
            task_kind: TaskKind::Workflow,
            deployment: None,
            build_id: Some(BuildId("b".into())),
        };
        let (result, ()) = tokio::join!(
            runtime.query_workflow(
                execution_of(&start),
                "read".into(),
                Payloads::default(),
                Duration::seconds(5)
            ),
            async {
                let task = runtime
                    .broker()
                    .poll_query_task(
                        &queue,
                        &WorkerIdentity("worker".into()),
                        std::time::Duration::from_secs(1),
                    )
                    .await
                    .unwrap();
                assert_eq!(task.queue, queue);
                task.response_tx
                    .send(QueryResult::Completed {
                        result: Payloads::default(),
                    })
                    .unwrap();
            }
        );
        assert!(matches!(result.unwrap(), QueryResult::Completed { .. }));
    }
}

/// Each `outcome` the completion counter recorded, with its count.
fn completion_outcomes(
    recorder: &DebuggingRecorder,
) -> Vec<(String, metrics_util::debugging::DebugValue)> {
    recorder
        .snapshotter()
        .snapshot()
        .into_vec()
        .into_iter()
        .filter(|(key, ..)| key.key().name() == crate::metrics::WORKFLOW_TASK_COMPLETED_TOTAL)
        .map(|(key, .., value)| {
            let outcome = key
                .key()
                .labels()
                .find(|label| label.key() == "outcome")
                .map(|label| label.value().to_owned())
                .unwrap_or_default();
            (outcome, value)
        })
        .collect()
}

#[tokio::test(start_paused = true)]
async fn ordinary_completion_version_refusals_preserve_stored_task_and_effects() {
    for expected in [
        crate::WorkflowTaskPageError::MissingDeployment,
        crate::WorkflowTaskPageError::WrongBuild {
            expected: "old".into(),
            actual: "new".into(),
        },
        crate::WorkflowTaskPageError::VersioningRequired,
    ] {
        let runtime = runtime().await;
        let mut start = request(vec![1]);
        start.continued_execution_run_id = Some(RunId::new());
        if expected != crate::WorkflowTaskPageError::VersioningRequired {
            start.build_id = Some(BuildId("new".into()));
        }
        start.inherited_versioning_info = Some(WorkflowVersioningInfo {
            most_recent_worker_version_stamp: Some(WorkerVersionStamp {
                build_id: "old".into(),
                use_versioning: true,
            }),
            ..Default::default()
        });
        runtime.start_workflow(start.clone()).await.unwrap();
        runtime
            .update_workflow(
                execution_of(&start),
                AdmittedUpdateRequest::new("update", "name", Payloads::default()),
                RequestContext::unattributed(start.now),
                Duration::ZERO,
                UpdateWaitPolicy::Admitted,
                0,
                false,
            )
            .await
            .unwrap();
        runtime
            .update_registry
            .clear_waiter(start.run_key, "update");
        let mut reply = start_task_on(
            &runtime,
            &start,
            Some(WorkerDeploymentVersionRef {
                deployment_name: String::new(),
                build_id: "old".into(),
            }),
        )
        .await;
        if expected == crate::WorkflowTaskPageError::MissingDeployment {
            reply.versioning_behavior = VersioningBehavior::Pinned;
        }
        reply.worker_version = Some(WorkflowTaskWorkerVersion {
            binary_checksum: String::new(),
            stamp: Some(WorkerVersionStamp {
                build_id: "new".into(),
                use_versioning: false,
            }),
        });
        let (tx, mut rx) = tokio::sync::oneshot::channel();
        assert!(runtime.update_registry.attach_waiter(
            start.run_key,
            "update",
            UpdateWaitPolicy::Completed,
            tx,
        ));
        assert_eq!(
            runtime
                .update_registry
                .take_task_updates(&reply.token)
                .len(),
            1
        );
        let (response_tx, mut query) = tokio::sync::oneshot::channel();
        runtime
            .buffered_queries
            .buffer(
                start.run_key,
                crate::buffered_queries::BufferedQuery {
                    query_id: "q".into(),
                    query_type: "query".into(),
                    query_args: Payloads::default(),
                    required_barrier: reply.token.started_event_id,
                    deadline: runtime.clock.now() + Duration::minutes(1),
                    enqueued_at: std::time::Instant::now(),
                    response_tx,
                },
            )
            .unwrap();
        reply.commands = vec![WorkflowCommand::UpdateRejected {
            update_id: "update".into(),
            failure: failure(),
        }];
        let stored = runtime.repo.load_run(start.run_key).await.unwrap();
        let history = runtime.repo.history_snapshot().await;
        let effects = runtime.repo.snapshot().await.unwrap();
        let recorder = DebuggingRecorder::new();
        let _guard = ::metrics::set_default_local_recorder(&recorder);
        let error = runtime
            .complete_workflow_task_with_deployment(reply.clone(), CompletionDeployment::None)
            .await
            .unwrap_err();
        assert_eq!(
            error.downcast_ref::<crate::WorkflowTaskPageError>(),
            Some(&expected),
            "{error}"
        );
        assert_eq!(runtime.repo.load_run(start.run_key).await.unwrap(), stored);
        assert_eq!(runtime.repo.history_snapshot().await, history);
        assert_eq!(runtime.repo.snapshot().await.unwrap(), effects);
        assert_eq!(
            runtime.update_registry.sent_update_ids(start.run_key),
            ["update"]
        );
        assert!(runtime.buffered_queries.has_buffered(start.run_key));
        assert!(matches!(
            query.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));
        assert!(matches!(
            rx.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));
        assert_eq!(
            runtime
                .update_registry
                .take_entry_waiters(start.run_key, "update")
                .len(),
            1
        );
        // A refusal that commits nothing counts once as rejected.
        assert_eq!(
            completion_outcomes(&recorder),
            [(
                "rejected".to_owned(),
                metrics_util::debugging::DebugValue::Counter(1)
            )]
        );
        if matches!(expected, crate::WorkflowTaskPageError::WrongBuild { .. }) {
            reply.commands.clear();
            reply.worker_version.as_mut().unwrap().stamp = Some(WorkerVersionStamp {
                build_id: "old".into(),
                use_versioning: true,
            });
            runtime
                .complete_workflow_task_with_deployment(reply, CompletionDeployment::None)
                .await
                .unwrap();
        }
    }
}

// A storage read that fails before the commit leaves the call's effect
// unknown, so it counts as a failure, once.
#[tokio::test(start_paused = true)]
async fn a_completion_whose_storage_read_fails_counts_as_failure() {
    let runtime = runtime().await;
    let start = request(vec![1]);
    runtime.start_workflow(start.clone()).await.unwrap();
    let mut reply = start_task(&runtime, &start).await;
    reply.commands = vec![WorkflowCommand::CompleteWorkflow {
        result: Payloads::default(),
    }];
    let history = runtime.repo.history_snapshot().await;
    runtime.repo.fail_history_event_reads(1).await;
    let recorder = DebuggingRecorder::new();
    let _guard = ::metrics::set_default_local_recorder(&recorder);
    runtime
        .complete_workflow_task_with_deployment(reply, CompletionDeployment::None)
        .await
        .expect_err("the successor's start event cannot be read");
    assert_eq!(runtime.repo.history_snapshot().await, history);
    assert_eq!(
        completion_outcomes(&recorder),
        [(
            "failure".to_owned(),
            metrics_util::debugging::DebugValue::Counter(1)
        )]
    );
}

#[tokio::test]
async fn legacy_task_without_a_recorded_target_expects_an_empty_build() {
    let runtime = runtime().await;
    let mut start = request(vec![1]);
    start.continued_execution_run_id = Some(RunId::new());
    start.build_id = Some(BuildId("assigned".into()));
    runtime.start_workflow(start.clone()).await.unwrap();
    let mut reply = start_task(&runtime, &start).await;
    reply.commands.clear();
    reply.worker_version = Some(WorkflowTaskWorkerVersion {
        binary_checksum: String::new(),
        stamp: Some(WorkerVersionStamp {
            build_id: "assigned".into(),
            use_versioning: true,
        }),
    });
    let error = runtime
        .complete_workflow_task_with_deployment(reply.clone(), CompletionDeployment::None)
        .await
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<crate::WorkflowTaskPageError>(),
        Some(&crate::WorkflowTaskPageError::WrongBuild {
            expected: String::new(),
            actual: "assigned".into()
        })
    );
    reply.worker_version = None;
    runtime
        .complete_workflow_task_with_deployment(reply, CompletionDeployment::None)
        .await
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn implied_pin_checks_the_filled_version_before_the_mask() {
    for behavior in [1, 42, -1] {
        for case in 0..5 {
            let runtime = runtime().await;
            let repo = runtime.repo.clone();
            let runtime = runtime.with_worker_deployment_repository(repo.clone());
            let mut start = request(vec![1]);
            start.workflow_id = tokeira_types::WorkflowId("w".into());
            start.run_key = RunKey::derive(start.namespace_id, &start.workflow_id, start.run_id);
            start.task_queue = TaskQueueName("q".into());
            start.inherited_versioning_info = Some(WorkflowVersioningInfo {
                behavior: match case {
                    0 => VersioningBehavior::AutoUpgrade,
                    1 => VersioningBehavior::Unspecified,
                    _ => VersioningBehavior::Pinned,
                },
                deployment_version: (case != 4).then(|| version("b")),
                ..Default::default()
            });
            if case == 2 {
                runtime
                    .deployment_registry()
                    .unwrap()
                    .register_polled_deployment(crate::RegisterPolledDeployment {
                        namespace_id: start.namespace_id,
                        deployment_name: tokeira_storage::DeploymentName("d".into()),
                        build_id: tokeira_storage::BuildId("b".into()),
                        task_queue: "q".into(),
                        task_queue_type: tokeira_storage::DeploymentTaskQueueType::Workflow,
                        identity: "worker".into(),
                    })
                    .await
                    .unwrap();
            }
            runtime.start_workflow(start.clone()).await.unwrap();
            let partial = "error applying update_options: versioning_override doesn't support partial updates";
            if case == 2 {
                let CommitResult::Applied { new_state } = runtime
                    .update_workflow_execution_options(
                        execution_of(&start),
                        VersioningOverrideChange::Unchanged,
                        FieldChange::Set(tokeira_kernel::PriorityPatch {
                            priority_key: Some(1),
                            ..Default::default()
                        }),
                        RequestContext {
                            request_id: RequestId("priority-only".into()),
                            ..RequestContext::unattributed(start.now)
                        },
                        Some(ImpliedPin {
                            behavior,
                            merge_fault: None,
                        }),
                        crate::VersionReactivation::Unchecked,
                    )
                    .await
                    .unwrap()
                else {
                    panic!("priority refused")
                };
                assert!(new_state.versioning_override().is_none());
                assert_eq!(new_state.priority.unwrap().priority_key, 1);
            }
            let before = repo.load_run(start.run_key).await.unwrap();
            for merge_fault in [Some(partial.to_owned()), None] {
                let check = Some(ImpliedPin {
                    behavior,
                    merge_fault: merge_fault.clone(),
                });
                let change = if merge_fault.is_none() {
                    VersioningOverrideChange::SetImpliedPinned
                } else {
                    VersioningOverrideChange::Unchanged
                };
                let result = runtime
                    .update_workflow_execution_options(
                        execution_of(&start),
                        change,
                        FieldChange::Unchanged,
                        RequestContext::unattributed(start.now),
                        check,
                        crate::VersionReactivation::Unchecked,
                    )
                    .await;
                if case == 2 && merge_fault.is_none() {
                    let CommitResult::Applied { new_state } = result.unwrap() else {
                        panic!("pin refused")
                    };
                    let expected = if behavior == 1 {
                        VersioningOverride::Pinned {
                            version: version("b"),
                        }
                    } else {
                        VersioningOverride::PinnedUnrecognised {
                            version: version("b"),
                            behavior,
                        }
                    };
                    assert_eq!(new_state.versioning_override(), Some(&expected));
                    assert_eq!(expected.target().is_some(), behavior == 1);
                    continue;
                }
                let error = result.unwrap_err();
                match case {
                    0 | 1 => {
                        let name = if case == 0 { "AutoUpgrade" } else { "Unspecified" };
                        assert!(matches!(error.downcast_ref::<crate::KernelRejected>(),
                            Some(crate::KernelRejected(tokeira_kernel::Reject::InvalidVersioningOverride(message)))
                            if *message == format!("must specify a specific pinned override version because workflow with id w has behavior {name} and is not yet pinned to any version")), "{error}");
                    }
                    2 => assert_eq!(error.to_string(), partial),
                    3 => assert_eq!(
                        error.downcast_ref::<crate::RegistryError>(),
                        Some(&crate::RegistryError::FailedPrecondition(
                            "Pinned version 'd:b' is not present in task queue 'q' of type 'Workflow'".into()
                        ))
                    ),
                    _ => assert_eq!(error.to_string(), "must provide version if override is pinned."),
                }
                assert_eq!(repo.load_run(start.run_key).await.unwrap(), before);
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn implied_pin_reloads_a_new_version_after_conflict() {
    let repo = Arc::new(Repo::with_inner(InMemoryStore::default()));
    let runtime = TokeiraRuntime::new_with_config(repo.clone(), RuntimeConfig::default())
        .with_worker_deployment_repository(Arc::new(repo.inner.clone()));
    let mut start = request(vec![1]);
    start.versioning_override = Some(VersioningOverride::Pinned {
        version: version("old"),
    });
    runtime
        .deployment_registry()
        .unwrap()
        .register_polled_deployment(crate::RegisterPolledDeployment {
            namespace_id: start.namespace_id,
            deployment_name: tokeira_storage::DeploymentName("d".into()),
            build_id: tokeira_storage::BuildId("old".into()),
            task_queue: start.task_queue.0.clone(),
            task_queue_type: tokeira_storage::DeploymentTaskQueueType::Workflow,
            identity: "worker".into(),
        })
        .await
        .unwrap();
    runtime.start_workflow(start.clone()).await.unwrap();
    let racing = BasicKernel
        .apply(
            repo.load_run(start.run_key).await.unwrap(),
            Command::UpdateExecutionOptions(UpdateExecutionOptionsRequest {
                versioning_override: VersioningOverrideChange::Set(VersioningOverride::Pinned {
                    version: version("new"),
                }),
                completion_callbacks: FieldChange::Unchanged,
                priority: FieldChange::Unchanged,
                attached_completion_callbacks: vec![],
                attached_links: vec![],
                attached_request_id: None,
                request: RequestContext::unattributed(start.now),
                now: start.now,
                completion_callback_limit: None,
            }),
        )
        .unwrap();
    let (entered, resume) = repo.pause(Point::Commit);
    let race = async {
        entered.await.unwrap();
        assert!(matches!(
            repo.inner
                .commit_transition(start.run_key, racing, WriteFence::Unfenced)
                .await
                .unwrap(),
            CommitResult::Applied { .. }
        ));
        let before = repo.load_run(start.run_key).await.unwrap();
        resume.send(()).unwrap();
        before
    };
    let update = runtime.update_workflow_execution_options(
        execution_of(&start),
        VersioningOverrideChange::SetImpliedPinned,
        FieldChange::Unchanged,
        RequestContext::unattributed(start.now),
        Some(ImpliedPin {
            behavior: 42,
            merge_fault: None,
        }),
        crate::VersionReactivation::Unchecked,
    );
    let (before, result) = tokio::join!(race, update);
    assert_eq!(repo.commit_conflicts.load(Ordering::SeqCst), 1);
    let error = result.unwrap_err();
    assert!(
        matches!(error.downcast_ref::<crate::RegistryError>(),Some(crate::RegistryError::FailedPrecondition(text)) if text.contains("'d:new'")),
        "{error}"
    );
    assert_eq!(repo.load_run(start.run_key).await.unwrap(), before);
}

#[tokio::test(start_paused = true)]
async fn priority_update_after_concurrent_clear_does_not_reactivate_the_old_pin() {
    let repo = Arc::new(Repo::with_inner(InMemoryStore::default()));
    let runtime = TokeiraRuntime::new_with_config(repo.clone(), RuntimeConfig::default())
        .with_worker_deployment_repository(Arc::new(repo.inner.clone()));
    let mut start = request(vec![1]);
    start.versioning_override = Some(VersioningOverride::Pinned {
        version: version("old"),
    });
    let key = tokeira_storage::DeploymentKey {
        namespace_id: start.namespace_id,
        deployment_name: tokeira_storage::DeploymentName("d".into()),
    };
    let build = tokeira_storage::BuildId("old".into());
    let registry = runtime.deployment_registry().unwrap();
    registry
        .register_polled_deployment(crate::RegisterPolledDeployment {
            namespace_id: key.namespace_id,
            deployment_name: key.deployment_name.clone(),
            build_id: build.clone(),
            task_queue: start.task_queue.0.clone(),
            task_queue_type: tokeira_storage::DeploymentTaskQueueType::Workflow,
            identity: "worker".into(),
        })
        .await
        .unwrap();
    runtime.start_workflow(start.clone()).await.unwrap();
    registry
        .apply_version_drainage(
            key.namespace_id,
            key.deployment_name.clone(),
            build.clone(),
            tokeira_storage::VersionDrainageStatus::Drained,
        )
        .await
        .unwrap();
    let clear = BasicKernel
        .apply(
            repo.load_run(start.run_key).await.unwrap(),
            Command::UpdateExecutionOptions(UpdateExecutionOptionsRequest {
                versioning_override: VersioningOverrideChange::Clear,
                priority: FieldChange::Unchanged,
                completion_callbacks: FieldChange::Unchanged,
                attached_completion_callbacks: vec![],
                attached_links: vec![],
                attached_request_id: None,
                request: RequestContext::unattributed(start.now),
                now: start.now,
                completion_callback_limit: None,
            }),
        )
        .unwrap();
    let (entered, resume) = repo.pause(Point::Commit);
    let race = async {
        entered.await.unwrap();
        assert!(matches!(
            repo.inner
                .commit_transition(start.run_key, clear, WriteFence::Unfenced)
                .await
                .unwrap(),
            CommitResult::Applied { .. }
        ));
        resume.send(()).unwrap();
    };
    let update = runtime.update_workflow_execution_options(
        execution_of(&start),
        VersioningOverrideChange::Unchanged,
        FieldChange::Set(tokeira_kernel::PriorityPatch {
            priority_key: Some(2),
            ..Default::default()
        }),
        RequestContext {
            request_id: RequestId("priority".into()),
            ..RequestContext::unattributed(start.now)
        },
        None,
        crate::VersionReactivation::Unchecked,
    );
    let ((), result) = tokio::join!(race, update);
    assert_eq!(repo.commit_conflicts.load(Ordering::SeqCst), 1);
    let CommitResult::Applied { new_state } = result.unwrap() else {
        panic!("priority refused")
    };
    assert!(new_state.versioning_override().is_none());
    assert_eq!(new_state.priority.unwrap().priority_key, 2);
    let shutdown = runtime.shutdown_handle();
    shutdown.begin_shutdown();
    drop(runtime);
    shutdown
        .wait(std::time::Instant::now() + std::time::Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(
        repo.inner
            .load_deployment(&key)
            .await
            .unwrap()
            .unwrap()
            .versions[&build]
            .status,
        tokeira_storage::WorkerDeploymentVersionStatus::Drained
    );
}
