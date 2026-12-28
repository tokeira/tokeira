//! The runs that a run's start event names: the first run of its chain, its original run and
//! the run that it continues. Workers and SDKs read them there, so the tests do so too, on
//! the wire and on a stack built from the stored rows alone, as after a restart.
//!
//! A start, whatever asks for it, begins its own chain. A retry, cron or continue-as-new run
//! carries the first run on and is its own original run. A run made by a reset has a copy of
//! the start event of the run it was made from (`service/history/workflow/
//! mutable_state_impl.go:2893-2904,2929-2936,6256`, `service/history/workflow/retry.go:158`
//! and `service/history/historybuilder/event_factory.go:30-70 @ v1.32.0`).

use super::{
    workflow_retry::{Node, fail, policy, seconds},
    *,
};
use tokeira_kernel::{LoadedRun, Transition};
use tokeira_proto::{
    enums::{ParentClosePolicy, WorkflowExecutionStatus},
    history::HistoryEvent,
    public::temporal::api::{schedule::v1 as schedule, workflow::v1 as workflow},
};
use tokeira_storage::{CommitResult, WriteFence};
use tokeira_types::{DEFAULT_NAMESPACE_ID, RunId, RunKey, WorkflowId};

/// The first, the original and the continued run that a history's start event names.
fn named(events: &[HistoryEvent]) -> [&str; 3] {
    let Some(EventAttributes::WorkflowExecutionStartedEventAttributes(started)) =
        &events[0].attributes
    else {
        panic!("{events:?}");
    };
    [
        &started.first_execution_run_id,
        &started.original_execution_run_id,
        &started.continued_execution_run_id,
    ]
}

fn execution(workflow: &str, run: &str) -> Option<common::WorkflowExecution> {
    Some(common::WorkflowExecution {
        workflow_id: workflow.into(),
        run_id: run.into(),
    })
}

fn queue(name: &str) -> Option<taskqueue::TaskQueue> {
    Some(taskqueue::TaskQueue {
        name: name.into(),
        ..Default::default()
    })
}

fn kind(name: &str) -> Option<common::WorkflowType> {
    Some(common::WorkflowType { name: name.into() })
}

fn finish() -> command::Command {
    command::Command {
        command_type: CommandType::CompleteWorkflowExecution as i32,
        attributes: Some(
            command::command::Attributes::CompleteWorkflowExecutionCommandAttributes(
                Default::default(),
            ),
        ),
        ..Default::default()
    }
}

fn continue_as_new(name: &str) -> command::Command {
    command::Command {
        command_type: CommandType::ContinueAsNewWorkflowExecution as i32,
        attributes: Some(
            command::command::Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(
                command::ContinueAsNewWorkflowExecutionCommandAttributes {
                    workflow_type: kind(name),
                    task_queue: queue(name),
                    ..Default::default()
                },
            ),
        ),
        ..Default::default()
    }
}

fn child(policy: ParentClosePolicy, retry_policy: Option<common::RetryPolicy>) -> command::Command {
    command::Command {
        command_type: CommandType::StartChildWorkflowExecution as i32,
        attributes: Some(
            command::command::Attributes::StartChildWorkflowExecutionCommandAttributes(
                command::StartChildWorkflowExecutionCommandAttributes {
                    workflow_id: "child".into(),
                    workflow_type: kind("child"),
                    task_queue: queue("child"),
                    parent_close_policy: policy as i32,
                    retry_policy,
                    ..Default::default()
                },
            ),
        ),
        ..Default::default()
    }
}

impl Node {
    async fn read(&self, workflow: &str, run: &str) -> Vec<HistoryEvent> {
        self.stack
            .workflow
            .get_workflow_execution_history(Request::new(api::GetWorkflowExecutionHistoryRequest {
                namespace: "default".into(),
                execution: execution(workflow, run),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner()
            .history
            .unwrap()
            .events
    }

    async fn info(&self, workflow: &str, run: &str) -> workflow::WorkflowExecutionInfo {
        self.stack
            .workflow
            .describe_workflow_execution(Request::new(api::DescribeWorkflowExecutionRequest {
                namespace: "default".into(),
                execution: execution(workflow, run),
            }))
            .await
            .unwrap()
            .into_inner()
            .workflow_execution_info
            .unwrap()
    }

    async fn latest(&self, workflow: &str) -> String {
        self.info(workflow, "").await.execution.unwrap().run_id
    }

    /// The task on the queue, after the wait before a run's first one.
    async fn task(&mut self, name: &str) -> api::PollWorkflowTaskQueueResponse {
        tokio::time::advance(Duration::from_secs(100)).await;
        let ManualStack {
            workflow, passes, ..
        } = &mut self.stack;
        passes.timers.run_once().await;
        let request = worker_poll(api::PollWorkflowTaskQueueRequest {
            namespace: "default".into(),
            identity: "worker".into(),
            task_queue: queue(name),
            ..Default::default()
        });
        let discovery = async {
            for _ in 0..10 {
                tokio::task::yield_now().await;
                passes.discovery.run_once().await;
                passes.discovery.join_in_flight().await;
            }
        };
        let (task, ()) = tokio::join!(workflow.poll_workflow_task_queue(request), discovery);
        task.unwrap().into_inner()
    }

    /// Answer a run's workflow task. `expected` is what the worker, the history and Describe
    /// have to name.
    async fn work(
        &mut self,
        workflow: &str,
        run: &str,
        expected: [&str; 3],
        commands: Vec<command::Command>,
    ) {
        let task = self.task(workflow).await;
        assert_eq!(task.workflow_execution, execution(workflow, run));
        let received = task.history.clone().unwrap().events;
        assert_eq!(named(&received), expected, "the worker's task");
        assert_eq!(
            named(&self.read(workflow, run).await),
            expected,
            "the history"
        );
        assert_eq!(
            self.info(workflow, run).await.first_run_id,
            expected[0],
            "Describe"
        );
        complete(&self.stack, task, commands).await;
    }

    /// Reset the run to its last workflow task that was completed.
    async fn reset(&self, workflow: &str, run: &str) -> String {
        let finished = self
            .read(workflow, run)
            .await
            .iter()
            .rfind(|event| event.event_type() == EventType::WorkflowTaskCompleted)
            .unwrap()
            .event_id;
        self.stack
            .workflow
            .reset_workflow_execution(Request::new(api::ResetWorkflowExecutionRequest {
                namespace: "default".into(),
                workflow_execution: execution(workflow, run),
                reason: "again".into(),
                workflow_task_finish_event_id: finished,
                request_id: format!("reset-{run}"),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner()
            .run_id
    }

    async fn outbound(&mut self) {
        for _ in 0..3 {
            self.stack.passes.outbound.run_once().await;
            self.stack.passes.outbound.join_in_flight().await;
        }
    }

    /// Start a parent whose child has begun. Gives the child's first run.
    async fn begin_child(&mut self, command: command::Command) -> String {
        let parent = start(&self.stack, "parent", 10_000).await;
        self.work("parent", &parent, [&parent, &parent, ""], vec![command])
            .await;
        self.outbound().await;
        self.latest("child").await
    }
}

#[tokio::test(start_paused = true)]
async fn a_run_that_continues_a_chain_is_its_own_original_run() {
    let retried = api::StartWorkflowExecutionRequest {
        retry_policy: Some(policy(0, &[])),
        ..Default::default()
    };
    let cron = api::StartWorkflowExecutionRequest {
        cron_schedule: "* * * * *".into(),
        ..Default::default()
    };
    for (request, command) in [
        (retried, fail(None)),
        (cron, finish()),
        (Default::default(), continue_as_new("invoice")),
    ] {
        let mut node = Node::new().await;
        let first = node.start(request).await;
        node.work(
            "invoice",
            &first,
            [&first, &first, ""],
            vec![command.clone()],
        )
        .await;
        let mut node = node.restart().await;
        let second = node.latest("invoice").await;
        node.work(
            "invoice",
            &second,
            [&first, &second, &first],
            vec![command.clone()],
        )
        .await;
        let mut node = node.restart().await;
        let third = node.latest("invoice").await;
        assert_ne!(third, second);
        node.work("invoice", &third, [&first, &third, &second], vec![])
            .await;
        node.stack.tasks.cancel_and_join().await;
    }
}

/// Also after a second reset, and for a reset within a chain. The run after a reset one is
/// its own original run again.
#[tokio::test(start_paused = true)]
async fn a_reset_keeps_the_names_of_the_start_that_it_copies() {
    for continued in [false, true] {
        let mut node = Node::new().await;
        let first = node.start(Default::default()).await;
        let (base, before) = if continued {
            node.work(
                "invoice",
                &first,
                [&first, &first, ""],
                vec![continue_as_new("invoice")],
            )
            .await;
            (node.latest("invoice").await, first.clone())
        } else {
            (first.clone(), String::new())
        };
        let copied = [first.as_str(), &base, &before];
        node.work("invoice", &base, copied, vec![]).await;
        let once = node.reset("invoice", &base).await;

        let mut node = node.restart().await;
        node.work("invoice", &once, copied, vec![]).await;
        let twice = node.reset("invoice", &once).await;
        assert_ne!(twice, once);

        let mut node = node.restart().await;
        node.work("invoice", &twice, copied, vec![continue_as_new("invoice")])
            .await;
        let mut node = node.restart().await;
        let after = node.latest("invoice").await;
        node.work("invoice", &after, [&first, &after, &twice], vec![])
            .await;
        node.stack.tasks.cancel_and_join().await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_start_with_a_signal_begins_its_own_chain() {
    let node = Node::new().await;
    let run = node
        .stack
        .workflow
        .signal_with_start_workflow_execution(Request::new(
            api::SignalWithStartWorkflowExecutionRequest {
                namespace: "default".into(),
                workflow_id: "invoice".into(),
                workflow_type: kind("invoice"),
                task_queue: queue("invoice"),
                request_id: "invoice".into(),
                signal_name: "paid".into(),
                ..Default::default()
            },
        ))
        .await
        .unwrap()
        .into_inner()
        .run_id;
    let mut node = node.restart().await;
    node.work("invoice", &run, [&run, &run, ""], vec![]).await;
    node.stack.tasks.cancel_and_join().await;
}

/// The schedule goes on naming the run that it started, and hears when the last run of its
/// chain is over, whether a retry or a reset made that run
/// (`service/worker/scheduler/activities.go:116-147 @ v1.32.0`). The node isn't restarted
/// here, since the copy of the store has no schedules in it. A pass reads the rows anew.
#[tokio::test(start_paused = true)]
async fn a_schedule_follows_the_chain_that_its_start_began() {
    let mut node = Node::new().await;
    let action = workflow::NewWorkflowExecutionInfo {
        workflow_id: "report".into(),
        workflow_type: kind("report"),
        task_queue: queue("report"),
        retry_policy: Some(policy(0, &[])),
        ..Default::default()
    };
    node.stack
        .workflow
        .create_schedule(Request::new(api::CreateScheduleRequest {
            namespace: "default".into(),
            schedule_id: "nightly".into(),
            request_id: "create".into(),
            schedule: Some(schedule::Schedule {
                spec: Some(schedule::ScheduleSpec {
                    interval: vec![schedule::IntervalSpec {
                        interval: Some(seconds(864_000)),
                        phase: None,
                    }],
                    ..Default::default()
                }),
                action: Some(schedule::ScheduleAction {
                    action: Some(schedule::schedule_action::Action::StartWorkflow(action)),
                }),
                ..Default::default()
            }),
            initial_patch: Some(schedule::SchedulePatch {
                trigger_immediately: Some(Default::default()),
                ..Default::default()
            }),
            ..Default::default()
        }))
        .await
        .unwrap();
    node.stack.passes.schedules.run_once().await;

    let started = watched(&mut node).await.start_workflow_result.unwrap();
    let (id, first) = (started.workflow_id, started.run_id);
    let mut current = (first.clone(), String::new(), first.clone());
    for step in ["fail", "reset", "finish"] {
        let (run, before, original) = current.clone();
        let task = node.task("report").await;
        assert_eq!(task.workflow_execution, execution(&id, &run), "{step}");
        assert_eq!(
            named(&task.history.clone().unwrap().events),
            [&first, &original, &before],
            "{step}"
        );
        assert_eq!(node.info(&id, &run).await.first_run_id, first, "{step}");
        let commands = match step {
            "fail" => vec![fail(None)],
            "reset" => vec![],
            _ => vec![finish()],
        };
        complete(&node.stack, task, commands).await;
        match step {
            "fail" => {
                let next = node.latest(&id).await;
                current = (next.clone(), run, next);
            }
            "reset" => current = (node.reset(&id, &run).await, before, original),
            _ => {}
        }
        let followed = watched(&mut node).await;
        assert_eq!(
            followed.start_workflow_result,
            execution(&id, &first),
            "{step}"
        );
        let over = step == "finish";
        let status = if over {
            WorkflowExecutionStatus::Completed
        } else {
            WorkflowExecutionStatus::Running
        };
        assert_eq!(followed.start_workflow_status(), status, "{step}");
    }
    node.stack.tasks.cancel_and_join().await;
}

/// The schedule's only action. A Describe that finds its run closed asks the schedule to look
/// at it, and answers without what that finds
/// (`service/frontend/workflow_handler.go:4510-4551 @ v1.32.0`).
async fn watched(node: &mut Node) -> schedule::ScheduleActionResult {
    let mut actions = Vec::new();
    for _ in 0..3 {
        actions = node
            .stack
            .workflow
            .describe_schedule(Request::new(api::DescribeScheduleRequest {
                namespace: "default".into(),
                schedule_id: "nightly".into(),
            }))
            .await
            .unwrap()
            .into_inner()
            .info
            .unwrap()
            .recent_actions;
        tokio::task::yield_now().await;
        node.stack.passes.schedules.run_once().await;
    }
    assert_eq!(actions.len(), 1);
    actions.remove(0)
}

/// A parent knows its child by the first run of the child's chain, so it hears the result
/// of a run that a reset or a retry of the child made
/// (`service/history/api/recordchildworkflowcompleted/api.go:132-135` and
/// `service/history/transfer_queue_active_task_executor.go:450-463 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_parent_hears_the_result_of_a_child_that_was_reset() {
    for retried in [false, true] {
        let mut node = Node::new().await;
        let retry_policy = retried.then(|| policy(0, &[]));
        let first = node
            .begin_child(child(ParentClosePolicy::Terminate, retry_policy))
            .await;
        let (base, before) = if retried {
            node.work("child", &first, [&first, &first, ""], vec![fail(None)])
                .await;
            (node.latest("child").await, first.clone())
        } else {
            (first.clone(), String::new())
        };
        let copied = [first.as_str(), &base, &before];
        let mut node = node.restart().await;
        node.work("child", &base, copied, vec![]).await;
        let again = node.reset("child", &base).await;
        node.outbound().await;

        let mut node = node.restart().await;
        node.work("child", &again, copied, vec![finish()]).await;
        node.outbound().await;
        let node = node.restart().await;
        let events = node.read("parent", "").await;
        assert_eq!(
            count(&events, EventType::ChildWorkflowExecutionTerminated),
            0,
            "retried: {retried}"
        );
        let results: Vec<_> = events
            .into_iter()
            .filter_map(|event| match event.attributes {
                Some(EventAttributes::ChildWorkflowExecutionCompletedEventAttributes(done)) => {
                    Some(done.workflow_execution)
                }
                _ => None,
            })
            .collect();
        assert_eq!(results, [execution("child", &again)], "retried: {retried}");
        node.stack.tasks.cancel_and_join().await;
    }
}

/// 0.9.1 stored no first run for a child that it started, nor for a run that it reset from one.
/// Describe shows it all the same, and the parent hears the result.
#[tokio::test(start_paused = true)]
async fn a_child_that_the_release_before_reset_keeps_its_first_run() {
    let mut node = Node::new().await;
    let first = node
        .begin_child(child(ParentClosePolicy::Terminate, None))
        .await;
    node.work("child", &first, [&first, &first, ""], vec![])
        .await;
    let again = node.reset("child", &first).await;
    node.outbound().await;
    for run in [&first, &again] {
        let key = RunKey::derive(
            DEFAULT_NAMESPACE_ID,
            &WorkflowId("child".into()),
            RunId(run.parse().unwrap()),
        );
        let LoadedRun::Existing(mut next_state) = node.store.load_run(key).await.unwrap() else {
            panic!("{run} isn't stored");
        };
        let expected_seq = next_state.transition_seq;
        next_state.transition_seq.0 += 1;
        next_state.first_execution_run_id = None;
        let transition = Transition {
            expected_seq,
            next_state,
            history_events: Default::default(),
            event_principals: Default::default(),
            request_dedupe_ops: Default::default(),
            activity_ops: Default::default(),
            timer_ops: Default::default(),
            dispatch_ops: Default::default(),
            events_numbered_at_close: 0,
            workflow_task_heartbeat_timed_out: false,
            growth_limits: None,
            current_run_seen: None,
        };
        let written = node
            .store
            .commit_transition(key, transition, WriteFence::Unfenced)
            .await
            .unwrap();
        assert!(matches!(written, CommitResult::Applied { .. }));
    }

    let mut node = node.restart().await;
    for run in [&first, &again] {
        assert_eq!(node.info("child", run).await.first_run_id, first);
    }
    let task = node.task("child").await;
    assert_eq!(task.workflow_execution, execution("child", &again));
    complete(&node.stack, task, vec![finish()]).await;
    node.outbound().await;
    let events = node.read("parent", "").await;
    assert_eq!(
        count(&events, EventType::ChildWorkflowExecutionCompleted),
        1
    );
    node.stack.tasks.cancel_and_join().await;
}

/// `applyParentClosePolicy` in
/// `service/history/transfer_queue_active_task_executor.go:1928-1999 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn a_parent_that_closes_ends_a_child_that_was_reset() {
    let mut node = Node::new().await;
    let first = node
        .begin_child(child(ParentClosePolicy::Terminate, None))
        .await;
    node.work("child", &first, [&first, &first, ""], vec![])
        .await;
    let again = node.reset("child", &first).await;
    node.outbound().await;

    let mut node = node.restart().await;
    let parent = node.latest("parent").await;
    node.stack
        .workflow
        .terminate_workflow_execution(Request::new(api::TerminateWorkflowExecutionRequest {
            namespace: "default".into(),
            workflow_execution: execution("parent", &parent),
            reason: "over".into(),
            ..Default::default()
        }))
        .await
        .unwrap();
    node.outbound().await;
    let ended = node.info("child", &again).await;
    assert_eq!(ended.status(), WorkflowExecutionStatus::Terminated);
    node.stack.tasks.cancel_and_join().await;
}

/// A run made by a reset takes over the children of the run it was made from. A child that
/// an earlier run of the chain left behind isn't one of them, so its workflow ID is in use
/// (`verifyChildWorkflow` in `service/history/transfer_queue_active_task_executor.go:
/// 1179-1245 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_reset_takes_over_no_child_of_an_earlier_run() {
    let mut node = Node::new().await;
    let left = child(ParentClosePolicy::Abandon, None);
    let kept = node.begin_child(left.clone()).await;
    let first = node.latest("parent").await;
    signal(&node, "parent").await;
    node.work(
        "parent",
        &first,
        [&first, &first, ""],
        vec![continue_as_new("parent")],
    )
    .await;
    node.outbound().await;

    // The run is reset before its own child has begun.
    let mut node = node.restart().await;
    let second = node.latest("parent").await;
    let names = [first.as_str(), &second, &first];
    node.work("parent", &second, names, vec![left]).await;
    signal(&node, "parent").await;
    node.work("parent", &second, names, vec![]).await;
    let again = node.reset("parent", &second).await;

    let mut node = node.restart().await;
    node.outbound().await;
    let events = node.read("parent", &again).await;
    let begun = |kind| count(&events, kind);
    assert_eq!(begun(EventType::StartChildWorkflowExecutionInitiated), 1);
    assert_eq!(begun(EventType::ChildWorkflowExecutionStarted), 0);
    assert_eq!(begun(EventType::StartChildWorkflowExecutionFailed), 1);
    assert_eq!(node.latest("child").await, kept);
    node.stack.tasks.cancel_and_join().await;
}

async fn signal(node: &Node, workflow: &str) {
    node.stack
        .workflow
        .signal_workflow_execution(Request::new(api::SignalWorkflowExecutionRequest {
            namespace: "default".into(),
            workflow_execution: execution(workflow, ""),
            signal_name: "next".into(),
            ..Default::default()
        }))
        .await
        .unwrap();
}
