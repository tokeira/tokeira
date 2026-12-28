//! Drive child starts through the workflow service with the real outbound
//! driver paused between attempts. Replies and close intents can then race
//! without relying on scheduler order or elapsed wall time.

use super::*;
use std::sync::{Mutex, atomic::AtomicBool};
use tokeira_kernel::{LoadedRun, OperationKind};
use tokeira_proto::{
    enums::{
        ParentClosePolicy, StartChildWorkflowExecutionFailedCause, WorkflowExecutionStatus,
        WorkflowIdReusePolicy,
    },
    history::{HistoryEvent, history_event::Attributes as Event},
    public::temporal::api::sdk::v1::UserMetadata,
    workflow::PendingChildExecutionInfo,
};
use tokeira_storage::{
    IntentPayload, ScanBound,
    test_hooks::{
        ResourceKey, StoreCall, StoreCompletion, StoreDecision, StoreFault, StoreHook, TaskKey,
        in_task,
    },
};
use tokeira_types::ShardId;

#[derive(Debug, Default)]
struct Delivery {
    hold_start: Mutex<Option<ResourceKey>>,
    pair_fault: Mutex<Option<StoreFault>>,
    pair_calls: AtomicU64,
    hold_result: AtomicBool,
}

#[async_trait]
impl StoreHook for Delivery {
    async fn before(&self, call: &StoreCall) -> StoreDecision {
        match call.method.as_str() {
            "commit_outbound_transition_pair" => {
                self.pair_calls.fetch_add(1, Ordering::SeqCst);
                if let Some(fault) = self.pair_fault.lock().unwrap().take() {
                    return StoreDecision::Fault(fault);
                }
            }
            "commit_outbound_transition"
                if self
                    .hold_start
                    .lock()
                    .unwrap()
                    .as_ref()
                    .is_some_and(|key| call.resources.contains(key)) =>
            {
                return StoreDecision::Fault(StoreFault::TimeoutBeforeApply);
            }
            "load_intent" if self.hold_result.load(Ordering::SeqCst) => {
                return StoreDecision::Fault(StoreFault::TimeoutBeforeApply);
            }
            _ => {}
        }
        StoreDecision::Apply
    }

    fn after(&self, _: &StoreCall, _: &StoreCompletion) {}
    fn synchronous(&self, _: &StoreCall, _: &StoreCompletion) {}
}

async fn node(store: &InMemoryStore, delivery: Arc<Delivery>) -> ManualStack {
    build_manual_stack_with_options(
        Arc::new(TestClock::new()),
        Arc::new(SeededIdentities::new(722)),
        ManualOptions {
            store: Some(store.clone()),
            store_hook: Some(delivery),
            ..Default::default()
        },
    )
    .await
    .unwrap()
}

fn execution(id: &str, run: &str) -> common::WorkflowExecution {
    common::WorkflowExecution {
        workflow_id: id.into(),
        run_id: run.into(),
    }
}

fn child(kind: &str, policy: ParentClosePolicy, reuse: WorkflowIdReusePolicy) -> command::Command {
    command::Command {
        command_type: CommandType::StartChildWorkflowExecution as i32,
        attributes: Some(
            command::command::Attributes::StartChildWorkflowExecutionCommandAttributes(
                command::StartChildWorkflowExecutionCommandAttributes {
                    workflow_id: "invoice".into(),
                    workflow_type: Some(common::WorkflowType { name: kind.into() }),
                    task_queue: Some(taskqueue::TaskQueue {
                        name: "invoice".into(),
                        ..Default::default()
                    }),
                    parent_close_policy: policy as i32,
                    workflow_id_reuse_policy: reuse as i32,
                    ..Default::default()
                },
            ),
        ),
        ..Default::default()
    }
}

fn finish() -> command::Command {
    command::Command {
        command_type: CommandType::CompleteWorkflowExecution as i32,
        attributes: Some(
            command::command::Attributes::CompleteWorkflowExecutionCommandAttributes(
                command::CompleteWorkflowExecutionCommandAttributes::default(),
            ),
        ),
        ..Default::default()
    }
}

async fn respond(stack: &ManualStack, queue: &str, commands: Vec<command::Command>) {
    let task = poll(stack, queue).await;
    assert!(!task.task_token.is_empty(), "no task for {queue}");
    complete(stack, task, commands).await;
}

async fn outbound(stack: &mut ManualStack) {
    stack.passes.outbound.run_once().await;
    stack.passes.outbound.join_in_flight().await;
}

async fn describe(
    stack: &ManualStack,
    id: &str,
    run: &str,
) -> api::DescribeWorkflowExecutionResponse {
    stack
        .workflow
        .describe_workflow_execution(Request::new(api::DescribeWorkflowExecutionRequest {
            namespace: "default".into(),
            execution: Some(execution(id, run)),
        }))
        .await
        .unwrap()
        .into_inner()
}

fn pending(
    init: i64,
    kind: &str,
    run: &str,
    policy: ParentClosePolicy,
) -> PendingChildExecutionInfo {
    PendingChildExecutionInfo {
        workflow_id: "invoice".into(),
        run_id: run.into(),
        workflow_type_name: kind.into(),
        initiated_id: init,
        parent_close_policy: policy as i32,
    }
}

fn initiations(events: &[HistoryEvent]) -> Vec<i64> {
    events
        .iter()
        .filter_map(|event| match &event.attributes {
            Some(Event::StartChildWorkflowExecutionInitiatedEventAttributes(attrs)) => {
                assert_eq!(attrs.workflow_id, "invoice");
                Some(event.event_id)
            }
            _ => None,
        })
        .collect()
}

fn started(events: &[HistoryEvent], init: i64, kind: &str) -> (i64, String) {
    let starts: Vec<_> = events
        .iter()
        .filter_map(|event| match &event.attributes {
            Some(Event::ChildWorkflowExecutionStartedEventAttributes(attrs))
                if attrs.initiated_event_id == init =>
            {
                assert_eq!(attrs.workflow_type.as_ref().unwrap().name, kind);
                let child = attrs.workflow_execution.as_ref().unwrap();
                assert_eq!(child.workflow_id, "invoice");
                assert!(!child.run_id.is_empty());
                Some((event.event_id, child.run_id.clone()))
            }
            _ => None,
        })
        .collect();
    assert_eq!(starts.len(), 1, "expected one Started for {init}");
    starts.into_iter().next().unwrap()
}

// The child's start event takes the metadata of the initiated event whenever that
// has any, also an empty message, and Describe shows the start event's
// (service/history/transfer_queue_active_task_executor.go,
// service/history/historybuilder/history_builder.go and
// service/history/api/describeworkflow/api.go @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn a_child_shows_the_summary_and_details_that_its_parent_set() {
    let text = |text: &str| common::Payload {
        metadata: [("encoding".into(), b"json/plain".to_vec())].into(),
        data: text.into(),
        ..Default::default()
    };
    for metadata in [
        None,
        Some(UserMetadata::default()),
        Some(UserMetadata {
            summary: Some(text(r#""Ship order 7""#)),
            details: Some(text(r#""Two parcels""#)),
        }),
    ] {
        let mut stack = stack(722).await;
        start(&stack, "parent", 1000).await;
        let mut command = child(
            "Bill",
            ParentClosePolicy::Abandon,
            WorkflowIdReusePolicy::AllowDuplicate,
        );
        command.user_metadata = metadata.clone();
        respond(&stack, "parent", vec![command]).await;
        let events = history(&stack, "parent").await;
        let init = initiations(&events)[0];
        let initiated = events.iter().find(|event| event.event_id == init).unwrap();
        assert_eq!(initiated.user_metadata, metadata);

        outbound(&mut stack).await;
        assert_eq!(history(&stack, "invoice").await[0].user_metadata, metadata);
        let described = describe(&stack, "invoice", "").await;
        assert_eq!(described.execution_config.unwrap().user_metadata, metadata);
        stack.tasks.cancel_and_join().await;
    }
}

#[tokio::test(start_paused = true)]
async fn two_pending_starts_for_one_child_id() {
    in_task(TaskKey::root("child-conflict"), Box::pin(conflict())).await;
}

async fn conflict() {
    let store = InMemoryStore::default();
    let delivery = Arc::new(Delivery::default());
    let mut stack = node(&store, delivery.clone()).await;
    let parent = start(&stack, "parent", 1000).await;
    let policy = ParentClosePolicy::Terminate;
    respond(
        &stack,
        "parent",
        vec![
            child("Bill", policy, WorkflowIdReusePolicy::AllowDuplicate),
            child("Rebill", policy, WorkflowIdReusePolicy::AllowDuplicate),
        ],
    )
    .await;
    let events = history(&stack, "parent").await;
    let [first, second]: [i64; 2] = initiations(&events).try_into().unwrap();
    assert_eq!(count(&events, EventType::ChildWorkflowExecutionStarted), 0);
    assert_eq!(
        describe(&stack, "parent", &parent).await.pending_children,
        [
            pending(first, "Bill", "", policy),
            pending(second, "Rebill", "", policy),
        ]
    );
    let rows = store
        .read_operation_page(
            ShardId(0),
            OperationKind::ChildStart,
            ScanBound::Capture,
            None,
            10,
        )
        .await
        .unwrap()
        .rows;
    assert_eq!(rows.len(), 2);
    let key = rows
        .iter()
        .map(|row| row.incarnation.key)
        .find(|key| key.initiating_event == second)
        .unwrap();
    *delivery.hold_start.lock().unwrap() = Some(ResourceKey::Named {
        domain: "outbound-operation".into(),
        key: format!("{key:?}"),
    });
    outbound(&mut stack).await;
    let (start_id, run) = started(&history(&stack, "parent").await, first, "Bill");
    *delivery.hold_start.lock().unwrap() = None;
    tokio::time::advance(Duration::from_secs(2)).await;
    outbound(&mut stack).await;
    outbound(&mut stack).await;
    let events = history(&stack, "parent").await;
    assert_eq!(count(&events, EventType::ChildWorkflowExecutionStarted), 1);
    assert_eq!(
        count(&events, EventType::StartChildWorkflowExecutionFailed),
        1
    );
    let failed = events
        .iter()
        .find_map(|event| match &event.attributes {
            Some(Event::StartChildWorkflowExecutionFailedEventAttributes(attrs)) => Some(attrs),
            _ => None,
        })
        .unwrap();
    assert_eq!(failed.initiated_event_id, second);
    assert_eq!(
        failed.cause,
        StartChildWorkflowExecutionFailedCause::WorkflowAlreadyExists as i32
    );
    assert_eq!(failed.workflow_type.as_ref().unwrap().name, "Rebill");
    assert_eq!(failed.workflow_id, "invoice");
    assert_eq!(
        describe(&stack, "parent", &parent).await.pending_children,
        [pending(first, "Bill", &run, policy)]
    );
    respond(&stack, "invoice", vec![finish()]).await;
    outbound(&mut stack).await;
    let events = history(&stack, "parent").await;
    assert_eq!(
        count(&events, EventType::ChildWorkflowExecutionCompleted),
        1
    );
    let completed = events
        .iter()
        .find_map(|event| match &event.attributes {
            Some(Event::ChildWorkflowExecutionCompletedEventAttributes(attrs)) => Some(attrs),
            _ => None,
        })
        .unwrap();
    assert_eq!(
        (completed.initiated_event_id, completed.started_event_id),
        (first, start_id)
    );
    assert_eq!(
        completed.workflow_execution,
        Some(execution("invoice", &run))
    );
    assert!(
        describe(&stack, "parent", &parent)
            .await
            .pending_children
            .is_empty()
    );
    stack.tasks.cancel_and_join().await;
}

async fn first_child(stack: &mut ManualStack) -> (String, i64, String) {
    let parent = start(stack, "parent", 1000).await;
    let marker = |name: &str| command::Command {
        command_type: CommandType::RecordMarker as i32,
        attributes: Some(command::command::Attributes::RecordMarkerCommandAttributes(
            command::RecordMarkerCommandAttributes {
                marker_name: name.into(),
                ..Default::default()
            },
        )),
        ..Default::default()
    };
    respond(
        stack,
        "parent",
        vec![
            marker("one"),
            marker("two"),
            child(
                "Bill",
                ParentClosePolicy::Abandon,
                WorkflowIdReusePolicy::AllowDuplicate,
            ),
        ],
    )
    .await;
    outbound(stack).await;
    outbound(stack).await;
    let events = history(stack, "parent").await;
    assert_eq!(initiations(&events), [7]);
    let (id, run) = started(&events, 7, "Bill");
    (parent, id, run)
}

fn both(run: &str) -> [PendingChildExecutionInfo; 2] {
    [
        pending(7, "Bill", run, ParentClosePolicy::Abandon),
        pending(12, "Rebill", "", ParentClosePolicy::Terminate),
    ]
}

async fn pinned_history(stack: &ManualStack, run: &str) -> Vec<HistoryEvent> {
    stack
        .workflow
        .get_workflow_execution_history(Request::new(api::GetWorkflowExecutionHistoryRequest {
            namespace: "default".into(),
            execution: Some(execution("invoice", run)),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner()
        .history
        .unwrap()
        .events
}

#[tokio::test(start_paused = true)]
async fn replace_pending_child_within_one_second() {
    for result_first in [true, false] {
        in_task(
            TaskKey::root("child-replace"),
            Box::pin(replace(Some(result_first))),
        )
        .await;
    }
    in_task(TaskKey::root("child-retry"), Box::pin(replace(None))).await;
}

async fn replace(result_first: Option<bool>) {
    let store = InMemoryStore::default();
    let delivery = Arc::new(Delivery::default());
    let mut stack = node(&store, delivery.clone()).await;
    let (parent, start_id, old) = first_child(&mut stack).await;
    tokio::time::advance(Duration::from_millis(100)).await;
    // The child start command still uses this policy for replacement
    // (service/history/api/workflow_id_dedup.go:260-272 @ v1.32.0).
    #[expect(deprecated)]
    let replace_policy = WorkflowIdReusePolicy::TerminateIfRunning;
    respond(
        &stack,
        "parent",
        vec![child(
            "Rebill",
            ParentClosePolicy::Terminate,
            replace_policy,
        )],
    )
    .await;
    assert_eq!(
        describe(&stack, "parent", &parent).await.pending_children,
        both(&old)
    );
    *delivery.pair_fault.lock().unwrap() = Some(if result_first.is_some() {
        StoreFault::AmbiguousAfterApply
    } else {
        StoreFault::TimeoutBeforeApply
    });
    delivery
        .hold_result
        .store(result_first == Some(false), Ordering::SeqCst);
    outbound(&mut stack).await;
    assert_eq!(delivery.pair_calls.load(Ordering::SeqCst), 1);
    let events = history(&stack, "parent").await;
    assert_eq!(initiations(&events), [7, 12]);
    assert_eq!(count(&events, EventType::ChildWorkflowExecutionStarted), 1);
    let Some(result_first) = result_first else {
        start(&stack, "independent", 1000).await;
        respond(&stack, "independent", vec![finish()]).await;
        assert_eq!(
            count(
                &history(&stack, "independent").await,
                EventType::WorkflowExecutionCompleted
            ),
            1
        );
        stack
            .workflow
            .terminate_workflow_execution(Request::new(api::TerminateWorkflowExecutionRequest {
                namespace: "default".into(),
                workflow_execution: Some(execution("parent", &parent)),
                ..Default::default()
            }))
            .await
            .unwrap();
        let closed = history(&stack, "parent").await;
        assert_eq!(
            closed.last().unwrap().event_type,
            EventType::WorkflowExecutionTerminated as i32
        );
        tokio::time::advance(Duration::from_secs(3)).await;
        outbound(&mut stack).await;
        outbound(&mut stack).await;
        assert_eq!(history(&stack, "parent").await, closed);
        assert_eq!(delivery.pair_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            describe(&stack, "invoice", &old)
                .await
                .workflow_execution_info
                .unwrap()
                .status,
            WorkflowExecutionStatus::Running as i32
        );
        stack.tasks.cancel_and_join().await;
        return;
    };

    let incumbent = pinned_history(&stack, &old).await;
    let successor = history(&stack, "invoice").await;
    let new = describe(&stack, "invoice", "")
        .await
        .workflow_execution_info
        .unwrap()
        .execution
        .unwrap()
        .run_id;
    assert_ne!(old, new);
    let time = |event: &HistoryEvent| {
        let ts = event.event_time.unwrap();
        ts.seconds * 1_000_000_000 + i64::from(ts.nanos)
    };
    assert_eq!(time(&successor[0]) - time(&incumbent[0]), 100_000_000);
    let Some(Event::WorkflowExecutionTerminatedEventAttributes(termination)) =
        &incumbent.last().unwrap().attributes
    else {
        panic!("incumbent is still running");
    };
    assert_eq!(
        termination.reason,
        "TerminateIfRunning WorkflowIdReusePolicy"
    );
    assert_eq!(termination.identity, "history-service");
    let payloads = &termination.details.as_ref().unwrap().payloads;
    assert_eq!(payloads.len(), 1);
    assert_eq!(payloads[0].metadata["encoding"], b"json/plain");
    assert_eq!(
        payloads[0].data,
        format!("\"terminated by new runID: {new}\"").as_bytes()
    );

    outbound(&mut stack).await;
    assert_eq!(
        count(
            &history(&stack, "parent").await,
            EventType::ChildWorkflowExecutionTerminated
        ),
        usize::from(result_first)
    );
    tokio::time::advance(Duration::from_secs(2)).await;
    outbound(&mut stack).await;
    delivery.hold_result.store(false, Ordering::SeqCst);
    tokio::time::advance(Duration::from_secs(4)).await;
    outbound(&mut stack).await;
    outbound(&mut stack).await;
    let events = history(&stack, "parent").await;
    assert_eq!(count(&events, EventType::ChildWorkflowExecutionStarted), 2);
    assert_eq!(
        count(&events, EventType::StartChildWorkflowExecutionFailed),
        0
    );
    assert_eq!(
        count(&events, EventType::ChildWorkflowExecutionTerminated),
        1
    );
    let (replacement_id, run) = started(&events, 12, "Rebill");
    assert_eq!(run, new);
    let (terminal_id, terminal) = events
        .iter()
        .find_map(|event| match &event.attributes {
            Some(Event::ChildWorkflowExecutionTerminatedEventAttributes(attrs)) => {
                Some((event.event_id, attrs))
            }
            _ => None,
        })
        .unwrap();
    assert_eq!(terminal_id < replacement_id, result_first);
    assert_eq!(
        (terminal.initiated_event_id, terminal.started_event_id),
        (7, start_id)
    );
    assert_eq!(
        terminal.workflow_execution,
        Some(execution("invoice", &old))
    );
    assert_eq!(delivery.pair_calls.load(Ordering::SeqCst), 1);
    assert_eq!(pinned_history(&stack, &old).await, incumbent);
    assert_eq!(
        describe(&stack, "parent", &parent).await.pending_children,
        [pending(12, "Rebill", &new, ParentClosePolicy::Terminate)]
    );
    stack.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn describe_closed_parent_keeps_pending_children() {
    in_task(TaskKey::root("closed-parent"), Box::pin(close_parent())).await;
}

async fn close_parent() {
    let store = InMemoryStore::default();
    let mut stack = node(&store, Arc::default()).await;
    let (parent, _, run) = first_child(&mut stack).await;
    respond(
        &stack,
        "parent",
        vec![
            child(
                "Rebill",
                ParentClosePolicy::Terminate,
                WorkflowIdReusePolicy::AllowDuplicate,
            ),
            finish(),
        ],
    )
    .await;
    let closed = describe(&stack, "parent", &parent).await;
    assert_eq!(closed.pending_children, both(&run));
    assert_eq!(
        closed.workflow_execution_info.as_ref().unwrap().status,
        WorkflowExecutionStatus::Completed as i32
    );
    let intents = store
        .read_intent_page(ShardId(0), ScanBound::Capture, None, 10)
        .await
        .unwrap()
        .rows;
    assert_eq!(intents.len(), 1);
    let key = intents[0].key;
    assert!(matches!(
        store.load_intent(key).await.unwrap().unwrap().payload,
        IntentPayload::ParentClose {
            initiating_event: 12,
            first_child_run: None,
            ..
        }
    ));
    outbound(&mut stack).await;
    assert!(store.load_intent(key).await.unwrap().is_none());
    assert_eq!(describe(&stack, "parent", &parent).await, closed);
    stack.tasks.cancel_and_join().await;

    let restored = InMemoryStore::from_snapshot(&store.snapshot().await.unwrap()).unwrap();
    let mut stack = node(&restored, Arc::default()).await;
    outbound(&mut stack).await;
    assert_eq!(describe(&stack, "parent", &parent).await, closed);
    assert_eq!(
        describe(&stack, "invoice", &run)
            .await
            .workflow_execution_info
            .unwrap()
            .status,
        WorkflowExecutionStatus::Running as i32
    );
    let LoadedRun::Existing(state) = restored.load_run(key.source_run).await.unwrap() else {
        panic!("missing parent");
    };
    assert!(state.children.is_empty());
    assert!(
        tokeira_storage::derive_operations(&state, ShardId(0))
            .unwrap()
            .is_empty()
    );
    assert!(
        restored
            .read_intent_page(ShardId(0), ScanBound::Capture, None, 10)
            .await
            .unwrap()
            .rows
            .is_empty()
    );
    for kind in [OperationKind::ChildStart, OperationKind::ChildRelease] {
        assert!(
            restored
                .read_operation_page(ShardId(0), kind, ScanBound::Capture, None, 10)
                .await
                .unwrap()
                .rows
                .is_empty()
        );
    }
    stack.tasks.cancel_and_join().await;
}
