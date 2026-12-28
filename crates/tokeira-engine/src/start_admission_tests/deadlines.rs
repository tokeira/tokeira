//! Compare the recorded start with the live description over the in-process
//! service. Only explicit advances move the injected clock between runs.

use super::*;
use prost_types::Timestamp;
use tokeira_proto::history::{History, history_event::Attributes};

const EPOCH: i64 = 1_700_000_000;

fn stamp(seconds: i64, nanos: i32) -> Option<Timestamp> {
    Some(Timestamp {
        seconds: EPOCH + seconds,
        nanos,
    })
}

async fn advance(seconds: u64) {
    tokio::time::advance(Duration::from_secs(seconds)).await;
}

async fn begin(
    execution: Option<i64>,
    run: Option<i64>,
    delay: Option<i64>,
    kind: Call,
) -> ManualStack {
    let stack = manual_stack(123, StartAdmission::Off).await;
    tokio::time::advance(Duration::from_micros(600)).await;
    let mut request = start_request("w0", "deadline");
    request.workflow_execution_timeout = execution.and_then(duration);
    request.workflow_run_timeout = run.and_then(duration);
    request.workflow_start_delay = delay.and_then(duration);
    match kind {
        Call::Retry => {
            request.retry_policy = Some(common::RetryPolicy {
                initial_interval: duration(1),
                backoff_coefficient: 2.0,
                maximum_attempts: 3,
                ..Default::default()
            })
        }
        Call::Cron => request.cron_schedule = "* * * * *".into(),
        _ => {}
    }
    start(&stack, request).await;
    stack
}

fn recorded(history: History) -> Option<Timestamp> {
    let start = history
        .events
        .into_iter()
        .find(|event| event.event_id == 1)
        .unwrap();
    let Some(Attributes::WorkflowExecutionStartedEventAttributes(start)) = start.attributes else {
        panic!("event one must be a start")
    };
    start.workflow_execution_expiration_time
}

async fn history(stack: &ManualStack, id: &str) -> Option<Timestamp> {
    recorded(
        stack
            .workflow
            .get_workflow_execution_history(Request::new(api::GetWorkflowExecutionHistoryRequest {
                namespace: NAMESPACE.into(),
                execution: execution(id),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner()
            .history
            .unwrap(),
    )
}

async fn deadlines(stack: &ManualStack, id: &str) -> (Option<Timestamp>, Option<Timestamp>) {
    let info = describe(stack, id)
        .await
        .unwrap()
        .workflow_extended_info
        .unwrap();
    (info.execution_expiration_time, info.run_expiration_time)
}

async fn assert_original_start(stack: &ManualStack, seconds: i64) {
    let info = describe(stack, "w0")
        .await
        .unwrap()
        .workflow_extended_info
        .unwrap();
    assert_eq!(info.original_start_time, stamp(seconds, 600_000));
}

#[tokio::test(start_paused = true)]
async fn delay_only_extends_the_run_and_only_execution_rounds() {
    let stack = begin(Some(60), Some(30), Some(7), Call::StartWorkflow).await;
    assert_eq!(
        deadlines(&stack, "w0").await,
        (stamp(60, 1_000_000), stamp(37, 600_000))
    );
    assert_eq!(history(&stack, "w0").await, stamp(60, 1_000_000));
    stack.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn unlimited_run_has_go_zero_time_and_execution_is_absent() {
    let stack = begin(Some(0), None, None, Call::StartWorkflow).await;
    assert_eq!(
        deadlines(&stack, "w0").await,
        (
            None,
            Some(Timestamp {
                seconds: -62_135_596_800,
                nanos: 0
            })
        )
    );
    assert_eq!(history(&stack, "w0").await, None);
    stack.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn forward_reverse_and_poll_serve_the_recorded_deadline() {
    let stack = begin(Some(60), None, None, Call::StartWorkflow).await;
    let forward = history(&stack, "w0").await;
    let reverse = recorded(
        stack
            .workflow
            .get_workflow_execution_history_reverse(Request::new(
                api::GetWorkflowExecutionHistoryReverseRequest {
                    namespace: NAMESPACE.into(),
                    execution: execution("w0"),
                    ..Default::default()
                },
            ))
            .await
            .unwrap()
            .into_inner()
            .history
            .unwrap(),
    );
    let task = recorded(poll(&stack, "w0").await.history.unwrap());
    assert_eq!([forward, reverse, task], [stamp(60, 1_000_000); 3]);
    stack.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn continue_as_new_caps_a_later_run_at_the_chain_deadline() {
    let mut stack = begin(Some(60), Some(55), Some(1), Call::ContinueAsNew).await;
    advance(10).await;
    stack.passes.timers.run_once().await;
    run(&mut stack, Call::ContinueAsNew, 0).await.unwrap();
    let end = stamp(60, 1_000_000);
    assert_eq!(deadlines(&stack, "w0").await, (end, end));
    assert_eq!(history(&stack, "w0").await, end);
    assert_original_start(&stack, 10).await;
    stack.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn retry_keeps_the_deadline_and_includes_retry_backoff() {
    let mut stack = begin(Some(60), Some(30), Some(1), Call::Retry).await;
    advance(5).await;
    stack.passes.timers.run_once().await;
    run(&mut stack, Call::Retry, 0).await.unwrap();
    assert_eq!(
        deadlines(&stack, "w0").await,
        (stamp(60, 1_000_000), stamp(36, 600_000))
    );
    assert_eq!(history(&stack, "w0").await, stamp(60, 1_000_000));
    assert_original_start(&stack, 5).await;
    stack.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn cron_keeps_the_chain_deadline_across_ticks() {
    let mut stack = begin(Some(120), Some(100), None, Call::Cron).await;
    advance(61).await;
    stack.passes.timers.run_once().await;
    run(&mut stack, Call::Cron, 0).await.unwrap();
    let end = stamp(120, 1_000_000);
    assert_eq!(deadlines(&stack, "w0").await, (end, end));
    assert_eq!(history(&stack, "w0").await, end);
    assert_original_start(&stack, 61).await;
    stack.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn child_deadline_uses_its_own_start_and_limit() {
    let mut stack = begin(Some(60), None, Some(1), Call::Child).await;
    advance(5).await;
    stack.passes.timers.run_once().await;
    let task = poll(&stack, "w0").await;
    complete(
        &stack,
        task,
        vec![command(
            CommandType::StartChildWorkflowExecution,
            command::command::Attributes::StartChildWorkflowExecutionCommandAttributes(
                command::StartChildWorkflowExecutionCommandAttributes {
                    workflow_id: "child".into(),
                    workflow_type: Some(common::WorkflowType {
                        name: "child".into(),
                    }),
                    task_queue: queue("child"),
                    workflow_execution_timeout: duration(20),
                    ..Default::default()
                },
            ),
        )],
    )
    .await;
    for _ in 0..50 {
        if describe(&stack, "child").await.is_ok() {
            break;
        }
        stack.passes.outbound.run_once().await;
        stack.passes.outbound.join_in_flight().await;
        tokio::task::yield_now().await;
    }
    assert_eq!(history(&stack, "child").await, stamp(25, 1_000_000));
    assert_eq!(deadlines(&stack, "child").await.0, stamp(25, 1_000_000));
    stack.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn reset_of_successor_keeps_history_after_deletion_and_refreshes_live_deadlines() {
    let mut stack = begin(Some(60), Some(30), Some(1), Call::Retry).await;
    let first = run_id(&describe(&stack, "w0").await.unwrap());
    advance(10).await;
    stack.passes.timers.run_once().await;
    run(&mut stack, Call::Retry, 0).await.unwrap();
    let second = run_id(&describe(&stack, "w0").await.unwrap());
    advance(2).await;
    stack.passes.timers.run_once().await;
    complete(&stack, poll(&stack, "w0").await, vec![]).await;
    advance(8).await;
    let reset = stack
        .workflow
        .reset_workflow_execution(Request::new(api::ResetWorkflowExecutionRequest {
            namespace: NAMESPACE.into(),
            workflow_execution: execution("w0"),
            reason: "deadline".into(),
            workflow_task_finish_event_id: 4,
            request_id: "reset".into(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert_ne!(reset.run_id, second);
    for run_id in [first, second] {
        let target = Some(common::WorkflowExecution {
            workflow_id: "w0".into(),
            run_id,
        });
        stack
            .workflow
            .delete_workflow_execution(Request::new(api::DeleteWorkflowExecutionRequest {
                namespace: NAMESPACE.into(),
                workflow_execution: target.clone(),
            }))
            .await
            .unwrap();
        assert_eq!(
            code(
                stack
                    .workflow
                    .describe_workflow_execution(Request::new(
                        api::DescribeWorkflowExecutionRequest {
                            namespace: NAMESPACE.into(),
                            execution: target
                        }
                    ))
                    .await
            ),
            Err(Code::NotFound)
        );
    }
    assert_eq!(
        deadlines(&stack, "w0").await,
        (stamp(80, 600_000), stamp(50, 600_000))
    );
    assert_eq!(history(&stack, "w0").await, stamp(60, 1_000_000));
    assert_original_start(&stack, 10).await;
    assert_eq!(
        describe(&stack, "w0")
            .await
            .unwrap()
            .workflow_extended_info
            .unwrap()
            .last_reset_time,
        stamp(20, 600_000)
    );
    for seconds in [22, 24] {
        let previous = run_id(&describe(&stack, "w0").await.unwrap());
        let pending = stack.workflow.poll_workflow_task_queue(worker_poll(
            api::PollWorkflowTaskQueueRequest {
                namespace: NAMESPACE.into(),
                identity: "worker".into(),
                task_queue: queue("w0"),
                ..Default::default()
            },
        ));
        let discovery = async {
            for _ in 0..10 {
                tokio::task::yield_now().await;
                stack.passes.discovery.run_once().await;
                stack.passes.discovery.join_in_flight().await;
            }
        };
        let (task, ()) = tokio::join!(pending, discovery);
        let task = task.unwrap().into_inner();
        assert!(!task.task_token.is_empty(), "poll before second {seconds}");
        advance(2).await;
        complete(
            &stack,
            task,
            vec![command(
                CommandType::ContinueAsNewWorkflowExecution,
                command::command::Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(
                    Default::default(),
                ),
            )],
        )
        .await;
        assert_ne!(run_id(&describe(&stack, "w0").await.unwrap()), previous);
        assert_eq!(deadlines(&stack, "w0").await.0, stamp(80, 600_000));
        assert_eq!(
            describe(&stack, "w0")
                .await
                .unwrap()
                .workflow_extended_info
                .unwrap()
                .last_reset_time,
            None
        );
        assert_eq!(
            history(&stack, "w0").await,
            stamp(80, 600_000),
            "successor at {seconds}"
        );
    }
    stack.tasks.cancel_and_join().await;
}
