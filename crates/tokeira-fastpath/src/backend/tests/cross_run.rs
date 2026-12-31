//! Workflows that signal and cancel others, and what an outage does to that.

use async_trait::async_trait;
use tokeira_kernel::{HistoryEventKind, ParentClosePolicy};
use tokio::time::sleep;

use super::*;
use crate::testing::workflows::{
    NEXT, cancel, complete_workflow, continue_as_new, signal, start_child, start_request,
};

/// The workflow that [`WORKFLOW`] calls, and its run.
pub(super) const TARGET: &str = "target-workflow";
pub(super) const TARGET_RUN: u128 = 4;

const NOT_FOUND: &str = "EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND";

/// A registry in which no namespace is left.
struct NoNames;

#[async_trait]
impl NexusNamespaceResolver for NoNames {
    async fn name_for_id(&self, _: NamespaceId) -> Result<Option<String>> {
        Ok(None)
    }
}

impl Server {
    /// [`TARGET`] runs and waits, and a worker has a task of [`WORKFLOW`].
    pub(super) async fn with_a_target() -> (Self, RunKey) {
        let server = Self::new();
        let target = server.gets_a_target().await;
        (server, target)
    }

    async fn gets_a_target(&self) -> RunKey {
        let target = run_key(TARGET, TARGET_RUN);
        let start = start_request(TARGET, TARGET_RUN, self.now());
        self.send(start).await.unwrap();
        self.complete_run(target, Vec::new()).await;
        self.begin().await;
        self.task().await;
        target
    }

    /// The next polls get the tasks of `runs`, in any order.
    pub(super) async fn tasks_go_to(&self, mut runs: Vec<RunKey>) {
        let mut found = Vec::new();
        for _ in &runs {
            found.push(self.task().await.run_key);
        }
        found.sort();
        runs.sort();
        assert_eq!(found, runs);
    }

    pub(super) async fn kinds_in(&self, run: RunKey) -> Vec<String> {
        kinds_of(&self.history(run, 0, usize::MAX).await.unwrap())
    }

    /// The history of `run` ends with these kinds of events.
    pub(super) async fn ends_with(&self, run: RunKey, last: &[&str]) {
        let kinds = self.kinds_in(run).await;
        assert_eq!(kinds[kinds.len().saturating_sub(last.len())..], *last);
    }

    /// How often `run` has an event of this kind.
    pub(super) async fn count_of(&self, run: RunKey, kind: &str) -> usize {
        let kinds = self.kinds_in(run).await;
        kinds.iter().filter(|it| *it == kind).count()
    }

    /// Why what [`WORKFLOW`] has asked of others has failed.
    pub(super) async fn causes(&self) -> Vec<String> {
        use HistoryEventKind as Kind;
        let history = self.history(run_key(WORKFLOW, RUN), 0, usize::MAX).await;
        let causes = history
            .unwrap()
            .into_iter()
            .filter_map(|(event, _)| match event.kind {
                Kind::SignalExternalWorkflowExecutionFailedV2 { cause, .. }
                | Kind::RequestCancelExternalWorkflowExecutionFailedV2 { cause, .. }
                | Kind::StartChildWorkflowExecutionFailed { cause, .. } => Some(cause),
                _ => None,
            });
        causes.collect()
    }
}

// `transfer_queue_active_task_executor.go:637-815 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn a_signal_reaches_another_workflow_and_is_recorded() {
    let (server, target) = Server::with_a_target().await;
    let source = run_key(WORKFLOW, RUN);
    server.complete(vec![signal(TARGET, None, false)]).await;
    server.tasks_go_to(vec![source, target]).await;
    let begun = ["WorkflowTaskScheduled", "WorkflowTaskStarted"];
    let got = [&["WorkflowExecutionSignaled"], &begun[..]].concat();
    server.ends_with(target, &got).await;
    let recorded = [
        "SignalExternalWorkflowExecutionInitiated",
        "ExternalWorkflowExecutionSignaledV2",
    ];
    let recorded = [&recorded[..], &begun].concat();
    server.ends_with(source, &recorded).await;
}

// `transfer_queue_active_task_executor.go:511-635,1612-1640 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn a_cancel_request_reaches_another_workflow_with_its_reason() {
    let (server, target) = Server::with_a_target().await;
    let source = run_key(WORKFLOW, RUN);
    server.complete(vec![cancel(TARGET, None, false)]).await;
    server.tasks_go_to(vec![source, target]).await;
    assert!(server.state_of(target).await.cancel_requested);
    let events = server.kinds_in(target).await;
    let asked = i64::try_from(events.len()).unwrap() - 2;
    let HistoryEventKind::WorkflowExecutionCancelRequested {
        reason,
        external_workflow_execution: Some(by),
        external_initiated_event_id,
        ..
    } = server.event(target, asked).await.kind
    else {
        panic!("{events:?}");
    };
    assert_eq!((&*reason, &*by.workflow_id.0), ("superseded", WORKFLOW));
    assert_eq!(external_initiated_event_id, 5);
    let recorded = [
        "RequestCancelExternalWorkflowExecutionInitiatedWithReason",
        "ExternalWorkflowExecutionCancelRequested",
        "WorkflowTaskScheduled",
        "WorkflowTaskStarted",
    ];
    server.ends_with(source, &recorded).await;
}

// A workflow can't call itself, whichever of its runs it names
// (`transfer_queue_active_task_executor.go:572-586,714-734,755-786 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_call_that_finds_nobody_fails() {
    let (server, target) = Server::with_a_target().await;
    let before = server.kinds_in(target).await;
    let mut commands = Vec::new();
    for (workflow_id, run) in [
        ("nobody", None),
        (TARGET, Some(77)),
        (WORKFLOW, None),
        (WORKFLOW, Some(77)),
    ] {
        commands.push(signal(workflow_id, run, false));
        commands.push(cancel(workflow_id, run, false));
    }
    let calls = commands.len();
    server.complete(commands).await;
    sleep(Duration::from_secs(1)).await;
    assert_eq!(server.causes().await, vec![NOT_FOUND; calls]);
    assert_eq!(server.kinds_in(target).await, before);
}

// v1.32.0 gives such a task three seconds, and then tries it again (`taskTimeout`,
// `transfer_queue_task_executor_base.go:36 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_name_that_does_not_come_is_looked_up_again() {
    let (is_back, names) = watch::channel(true);
    let server = Server::with(InMemoryFastPathStore::default(), clock(), |config| {
        config.namespace_names = Some(Arc::new(LostNames(names)));
    });
    let target = server.gets_a_target().await;
    is_back.send(false).unwrap();
    let commands = vec![
        signal(TARGET, None, false),
        cancel(TARGET, None, false),
        start_child(ParentClosePolicy::Terminate, |_| {}),
    ];
    server.complete(commands).await;
    sleep(Duration::from_secs(1)).await;
    is_back.send(true).unwrap();
    sleep(Duration::from_secs(3)).await;
    let source = run_key(WORKFLOW, RUN);
    for (run, kind) in [
        (target, "WorkflowExecutionSignaled"),
        (target, "WorkflowExecutionCancelRequested"),
        (source, "ExternalWorkflowExecutionSignaledV2"),
        (source, "ExternalWorkflowExecutionCancelRequested"),
        (source, "ChildWorkflowExecutionStarted"),
    ] {
        assert_eq!(server.count_of(run, kind).await, 1, "{kind}");
    }
}

// `transfer_queue_active_task_executor.go:544-570,686-712,953-965 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn a_call_into_a_namespace_that_is_gone_fails() {
    let server = Server::with(InMemoryFastPathStore::default(), clock(), |config| {
        config.namespace_names = Some(Arc::new(NoNames));
    });
    server.begin().await;
    server.task().await;
    let commands = vec![
        signal(TARGET, None, false),
        cancel(TARGET, None, false),
        start_child(ParentClosePolicy::Terminate, |_| {}),
    ];
    server.complete(commands).await;
    sleep(Duration::from_secs(1)).await;
    assert_eq!(server.causes().await, ["NAMESPACE_NOT_FOUND"; 3]);
}

// A closed workflow takes no signal. To ask it to cancel succeeds and changes nothing, also if the
// request is for children only and it is none (`signalworkflow/api.go:45-85`,
// `requestcancelworkflow/api.go:46-80`, `ErrWorkflowParent` in `consts/const.go:57 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn whether_a_target_has_closed_is_asked_before_whose_child_it_is() {
    for closed in [false, true] {
        let (server, target) = Server::with_a_target().await;
        if closed {
            let request = server.terminate_request("terminate");
            server.terminate(target, request).await.unwrap();
        }
        let before = server.kinds_in(target).await;
        let commands = vec![signal(TARGET, None, true), cancel(TARGET, None, true)];
        server.complete(commands).await;
        sleep(Duration::from_secs(1)).await;
        let failed = if closed { 1 } else { 2 };
        assert_eq!(server.causes().await, vec![NOT_FOUND; failed]);
        assert_eq!(server.kinds_in(target).await, before);
    }
}

#[tokio::test(start_paused = true)]
async fn a_run_that_is_named_is_meant_although_another_one_follows() {
    let (server, target) = Server::with_a_target().await;
    let request = server.terminate_request("terminate");
    server.terminate(target, request).await.unwrap();
    let start = StartRequest {
        request: request_with("start-again", &server),
        ..start_request(TARGET, 5, server.now())
    };
    server.send(start).await.unwrap();
    let later = run_key(TARGET, 5);
    let before = server.kinds_in(later).await;
    let commands = vec![
        signal(TARGET, Some(TARGET_RUN), false),
        cancel(TARGET, Some(TARGET_RUN), false),
    ];
    server.complete(commands).await;
    sleep(Duration::from_secs(1)).await;
    assert_eq!(server.causes().await, [NOT_FOUND]);
    assert_eq!(server.kinds_in(later).await, before);
}

// v1.32.0 answers `ErrWorkflowClosing`, and its transfer task comes back later
// (`signal_workflow_util.go:63-70`, `transfer_queue_active_task_executor.go:747-754 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_signal_waits_while_its_target_is_about_to_close() {
    let (server, target) = Server::with_a_target().await;
    let nudge = signal_request("nudge", server.now());
    server.signal(target, nudge).await.unwrap();
    assert_eq!(server.task().await.run_key, target);
    let nudge = signal_request("another-nudge", server.now());
    server.signal(target, nudge).await.unwrap();
    let commands = vec![continue_as_new(None)];
    let closes = completion(
        &server.state_of(target).await,
        commands.clone(),
        server.now(),
    );
    server.answer(closes).await.unwrap_err();
    assert_eq!(server.task().await.run_key, target);

    let source = run_key(WORKFLOW, RUN);
    server.complete(vec![signal(TARGET, None, false)]).await;
    sleep(Duration::from_secs(3)).await;
    let waits = ["SignalExternalWorkflowExecutionInitiated"];
    server.ends_with(source, &waits).await;
    let closes = completion(&server.state_of(target).await, commands, server.now());
    server.answer(closes).await.unwrap();
    sleep(Duration::from_secs(10)).await;
    let next = run_key(TARGET, NEXT);
    assert_eq!(server.count_of(next, "WorkflowExecutionSignaled").await, 1);
    let recorded = [
        "ExternalWorkflowExecutionSignaledV2",
        "WorkflowTaskScheduled",
    ];
    server.ends_with(source, &recorded).await;
}

// Whoever waited for the other one's lock while it has its own would wait for ever.
#[tokio::test(start_paused = true)]
async fn two_workflows_can_signal_each_other_at_once() {
    let (server, target) = Server::with_a_target().await;
    let nudge = signal_request("nudge", server.now());
    server.signal(target, nudge).await.unwrap();
    assert_eq!(server.task().await.run_key, target);
    let back = vec![signal(WORKFLOW, None, false)];
    let back = completion(&server.state_of(target).await, back, server.now());
    let there = server.completion(vec![signal(TARGET, None, false)]).await;
    let (back, there) = tokio::join!(server.answer(back), server.answer(there));
    back.unwrap();
    there.unwrap();
    sleep(Duration::from_secs(1)).await;
    for run in [run_key(WORKFLOW, RUN), target] {
        let kinds = server.kinds_in(run).await;
        let recorded = kinds
            .iter()
            .filter(|kind| *kind == "ExternalWorkflowExecutionSignaledV2");
        assert_eq!(recorded.count(), 1, "{kinds:?}");
    }
    assert_eq!(
        server.count_of(target, "WorkflowExecutionSignaled").await,
        2
    );
}

/// What another workflow has to show of each call, and what the caller records of it.
pub(super) fn calls() -> [(WorkflowCommand, &'static str, &'static str); 2] {
    [
        (
            signal(TARGET, None, false),
            "WorkflowExecutionSignaled",
            "ExternalWorkflowExecutionSignaledV2",
        ),
        (
            cancel(TARGET, None, false),
            "WorkflowExecutionCancelRequested",
            "ExternalWorkflowExecutionCancelRequested",
        ),
    ]
}

// If the store goes away while the call is on its way, nobody knows whether it has arrived, and it
// waits. If it comes behind something else in that state, it is refused, and is made again.
#[tokio::test(start_paused = true)]
async fn a_call_is_made_once_the_store_can_be_reached_again() {
    let log = |id: &str| log_for(&NAMESPACE_ID.0.to_string(), id);
    assert_ne!(log(WORKFLOW), log(TARGET));
    let neighbour = (0..)
        .map(|n| format!("neighbour-{n}"))
        .find(|id| log(id) == log(TARGET))
        .unwrap();
    for (command, arrives, recorded) in calls() {
        for comes_behind in [false, true] {
            let (server, target) = Server::with_a_target().await;
            server.takes_time.store(true, Ordering::Relaxed);
            let start = start_request(&neighbour, RUN, server.now());
            let fast = server.fast.clone();
            let first = tokio::spawn(async move {
                if comes_behind {
                    sleep(Duration::from_millis(5)).await;
                    fast.start(start, None, None).await.unwrap();
                }
            });
            server.complete(vec![command.clone()]).await;
            server.down.store(true, Ordering::Relaxed);
            sleep(Duration::from_secs(60)).await;
            assert_eq!(server.count_of(target, arrives).await, 0);
            assert_eq!(first.is_finished(), !comes_behind);
            server.down.store(false, Ordering::Relaxed);
            sleep(Duration::from_secs(20)).await;
            first.await.unwrap();
            assert_eq!(server.count_of(target, arrives).await, 1);
            let source = run_key(WORKFLOW, RUN);
            assert_eq!(server.count_of(source, recorded).await, 1);
        }
    }
}

// The other workflow has got the call, and the caller doesn't know that. The next server makes it
// again, and the other workflow shows that it has it.
#[tokio::test(start_paused = true)]
async fn a_crash_between_the_two_changes_repeats_no_call() {
    for (command, arrives, recorded) in calls() {
        let (server, target) = Server::with_a_target().await;
        let source = run_key(WORKFLOW, RUN);
        server.takes_time.store(true, Ordering::Relaxed);
        server.complete(vec![command]).await;
        server.loses_an_answer.store(true, Ordering::Relaxed);
        sleep(Duration::from_secs(1)).await;
        assert_eq!(server.count_of(source, recorded).await, 0);
        let server = server.replaced();
        server.ready().await.unwrap();
        assert_eq!(server.count_of(target, arrives).await, 1);
        assert_eq!(server.count_of(source, recorded).await, 0);
        sleep(Duration::from_secs(1)).await;
        assert_eq!(server.count_of(target, arrives).await, 1);
        assert_eq!(server.count_of(source, recorded).await, 1);
    }
}

// Its sender has closed, so nobody would hear how the call went
// (`transfer_queue_active_task_executor.go:528-534,671-678 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_workflow_that_closes_at_once_calls_nobody() {
    let (server, target) = Server::with_a_target().await;
    let before = server.kinds_in(target).await;
    let mut commands: Vec<_> = calls().into_iter().map(|(command, ..)| command).collect();
    commands.push(complete_workflow());
    server.complete(commands).await;
    sleep(Duration::from_secs(1)).await;
    assert_eq!(server.kinds_in(target).await, before);
}

fn request_with(id: &str, server: &Server) -> tokeira_types::RequestContext {
    request(id, server.now())
}
