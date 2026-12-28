//! What follows a run that failed or ran out of time, asked for and answered on the wire.
//! Every answer is read, and every next run started, on a stack built from the stored rows
//! alone, as after a restart.

use super::*;
use tokeira_proto::{
    enums::RetryState,
    failure::{ApplicationFailureInfo, Failure, failure::FailureInfo},
    history::HistoryEvent,
};

pub(super) fn seconds(seconds: i64) -> prost_types::Duration {
    prost_types::Duration { seconds, nanos: 0 }
}

pub(super) fn policy(maximum_attempts: i32, excluded: &[&str]) -> common::RetryPolicy {
    common::RetryPolicy {
        initial_interval: Some(seconds(1)),
        backoff_coefficient: 2.0,
        maximum_interval: Some(seconds(100)),
        maximum_attempts,
        non_retryable_error_types: excluded.iter().map(ToString::to_string).collect(),
    }
}

/// One node on a store, with the clock that the node after it goes on with.
pub(super) struct Node {
    clock: Arc<TestClock>,
    pub(super) store: InMemoryStore,
    pub(super) stack: ManualStack,
}

impl Node {
    pub(super) async fn new() -> Self {
        Self::on(InMemoryStore::default(), Arc::new(TestClock::new())).await
    }

    async fn on(store: InMemoryStore, clock: Arc<TestClock>) -> Self {
        let options = ManualOptions {
            store: Some(store.clone()),
            ..Default::default()
        };
        let stack = build_manual_stack_with_options(
            clock.clone(),
            Arc::new(tokeira_types::RandomIdentities),
            options,
        )
        .await
        .unwrap();
        Self {
            clock,
            store,
            stack,
        }
    }

    pub(super) async fn restart(self) -> Self {
        self.stack.tasks.cancel_and_join().await;
        let stored = self.store.snapshot().await.unwrap();
        Self::on(InMemoryStore::from_snapshot(&stored).unwrap(), self.clock).await
    }

    pub(super) async fn start(&self, limits: api::StartWorkflowExecutionRequest) -> String {
        self.stack
            .workflow
            .start_workflow_execution(Request::new(api::StartWorkflowExecutionRequest {
                namespace: "default".into(),
                workflow_id: "invoice".into(),
                request_id: "invoice".into(),
                workflow_type: Some(common::WorkflowType {
                    name: "invoice".into(),
                }),
                task_queue: Some(taskqueue::TaskQueue {
                    name: "invoice".into(),
                    ..Default::default()
                }),
                ..limits
            }))
            .await
            .unwrap()
            .into_inner()
            .run_id
    }

    async fn events(&self, run_id: &str) -> Vec<HistoryEvent> {
        self.stack
            .workflow
            .get_workflow_execution_history(Request::new(api::GetWorkflowExecutionHistoryRequest {
                namespace: "default".into(),
                execution: Some(common::WorkflowExecution {
                    workflow_id: "invoice".into(),
                    run_id: run_id.into(),
                }),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner()
            .history
            .unwrap()
            .events
    }

    /// The retry state that the run closed with, and the ID of the run after it.
    async fn close(&self, run_id: &str) -> (RetryState, String) {
        let last = self.events(run_id).await.pop().unwrap();
        match last.attributes.unwrap() {
            EventAttributes::WorkflowExecutionFailedEventAttributes(failed) => {
                (failed.retry_state(), failed.new_execution_run_id)
            }
            EventAttributes::WorkflowExecutionTimedOutEventAttributes(timed_out) => {
                (timed_out.retry_state(), timed_out.new_execution_run_id)
            }
            other => panic!("{other:?}"),
        }
    }

    /// The run that a request without a run ID means.
    async fn latest_run(&self) -> String {
        self.stack
            .workflow
            .describe_workflow_execution(Request::new(api::DescribeWorkflowExecutionRequest {
                namespace: "default".into(),
                execution: Some(common::WorkflowExecution {
                    workflow_id: "invoice".into(),
                    ..Default::default()
                }),
            }))
            .await
            .unwrap()
            .into_inner()
            .workflow_execution_info
            .unwrap()
            .execution
            .unwrap()
            .run_id
    }
}

pub(super) fn fail(delay: Option<i64>) -> command::Command {
    command::Command {
        command_type: CommandType::FailWorkflowExecution as i32,
        attributes: Some(
            command::command::Attributes::FailWorkflowExecutionCommandAttributes(
                command::FailWorkflowExecutionCommandAttributes {
                    failure: Some(Failure {
                        message: "the bank is closed".into(),
                        failure_info: Some(FailureInfo::ApplicationFailureInfo(
                            ApplicationFailureInfo {
                                r#type: "Closed".into(),
                                next_retry_delay: delay.map(seconds),
                                ..Default::default()
                            },
                        )),
                        ..Default::default()
                    }),
                },
            ),
        ),
        ..Default::default()
    }
}

// service/history/workflow/retry.go:46-68,99-107 @ v1.32.0
#[tokio::test(start_paused = true)]
async fn a_failed_run_is_retried_after_the_delay_that_its_failure_asks_for() {
    for (asked, waits) in [(Some(30), 30), (Some(300), 100), (Some(0), 100), (None, 1)] {
        let node = Node::new().await;
        let first = node
            .start(api::StartWorkflowExecutionRequest {
                retry_policy: Some(policy(0, &[])),
                ..Default::default()
            })
            .await;
        let task = poll(&node.stack, "invoice").await;
        complete(&node.stack, task, vec![fail(asked)]).await;

        let mut node = node.restart().await;
        let (retry_state, second) = node.close(&first).await;
        assert_eq!(retry_state, RetryState::InProgress, "{asked:?}");
        assert_eq!(node.latest_run().await, second, "{asked:?}");
        let events = node.events(&second).await;
        let Some(EventAttributes::WorkflowExecutionStartedEventAttributes(started)) =
            &events[0].attributes
        else {
            panic!("{events:?}");
        };
        assert_eq!(started.attempt, 2);
        assert_eq!(
            started.first_workflow_task_backoff,
            Some(seconds(waits)),
            "{asked:?}"
        );

        let scheduled = EventType::WorkflowTaskScheduled;
        tokio::time::advance(Duration::from_secs(waits as u64) - Duration::from_millis(10)).await;
        node.stack.passes.timers.run_once().await;
        assert_eq!(
            count(&node.events(&second).await, scheduled),
            0,
            "{asked:?}"
        );
        tokio::time::advance(Duration::from_millis(20)).await;
        node.stack.passes.timers.run_once().await;
        assert_eq!(
            count(&node.events(&second).await, scheduled),
            1,
            "{asked:?}"
        );
        let task = poll(&node.stack, "invoice").await;
        assert_eq!(task.workflow_execution.unwrap().run_id, second, "{asked:?}");
        node.stack.tasks.cancel_and_join().await;
    }
}

// service/history/timer_queue_active_task_executor.go:680-719 and
// common/retrypolicy/retry_policy.go:27-64 @ v1.32.0
#[tokio::test(start_paused = true)]
async fn the_retry_policy_says_whether_a_run_that_timed_out_is_retried() {
    for (retry_policy, expected) in [
        (Some(policy(0, &[])), RetryState::InProgress),
        (
            Some(policy(0, &["TemporalTimeout:StartToClose"])),
            RetryState::NonRetryableFailure,
        ),
        (Some(policy(1, &[])), RetryState::MaximumAttemptsReached),
        (None, RetryState::RetryPolicyNotSet),
    ] {
        let node = Node::new().await;
        let first = node
            .start(api::StartWorkflowExecutionRequest {
                retry_policy,
                workflow_run_timeout: Some(seconds(5)),
                ..Default::default()
            })
            .await;
        let mut node = node.restart().await;
        tokio::time::advance(Duration::from_millis(5_010)).await;
        node.stack.passes.workflow_timeouts.run_once().await;

        let node = node.restart().await;
        let (retry_state, second) = node.close(&first).await;
        assert_eq!(retry_state, expected);
        let retried = expected == RetryState::InProgress;
        assert_eq!(!second.is_empty(), retried, "{expected:?}");
        let latest = if retried { second } else { first };
        assert_eq!(node.latest_run().await, latest, "{expected:?}");
        node.stack.tasks.cancel_and_join().await;
    }
}

// service/history/timer_queue_active_task_executor.go:834 @ v1.32.0
#[tokio::test(start_paused = true)]
async fn an_execution_that_ran_out_of_time_is_never_retried() {
    for retry_policy in [None, Some(policy(0, &[])), Some(policy(1, &[]))] {
        let case = format!("{retry_policy:?}");
        let node = Node::new().await;
        let first = node
            .start(api::StartWorkflowExecutionRequest {
                retry_policy,
                workflow_execution_timeout: Some(seconds(5)),
                ..Default::default()
            })
            .await;
        let mut node = node.restart().await;
        tokio::time::advance(Duration::from_millis(5_010)).await;
        node.stack.passes.workflow_timeouts.run_once().await;

        let node = node.restart().await;
        assert_eq!(
            node.close(&first).await,
            (RetryState::Timeout, String::new()),
            "{case}"
        );
        assert_eq!(node.latest_run().await, first, "{case}");
        node.stack.tasks.cancel_and_join().await;
    }
}
