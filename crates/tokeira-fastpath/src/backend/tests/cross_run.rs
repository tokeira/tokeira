//! Workflows that signal and cancel others, and what an outage does to that.

use async_trait::async_trait;
use tokeira_kernel::{HistoryEventKind as Kind, ParentClosePolicy};

use super::*;
use crate::testing::workflows::{
    NEXT, cancel, complete_workflow, continue_as_new, signal, start_child, start_request,
};

/// The workflow that [`WORKFLOW`] calls, and its run.
pub(super) const TARGET: &str = "target-workflow";
pub(super) const TARGET_RUN: u128 = 4;

const NOT_FOUND: &str = "EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND";

/// The events that say how a call to another workflow went.
const HOW_IT_WENT: [&str; 6] = [
    "ExternalWorkflowExecutionSignaledV2",
    "SignalExternalWorkflowExecutionFailedV2",
    "ExternalWorkflowExecutionCancelRequested",
    "RequestCancelExternalWorkflowExecutionFailedV2",
    "ChildWorkflowExecutionStarted",
    "StartChildWorkflowExecutionFailed",
];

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
        Self::with_a_target_in(LONG).await
    }

    /// [`Self::with_a_target`], with room for so much in its tails.
    async fn with_a_target_in(tail: TailBound) -> (Self, RunKey) {
        let server = Self::of(tail);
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

    /// Wait until `run` has an event of this kind.
    pub(super) async fn has(&self, run: RunKey, kind: &str) {
        let is_there = async || self.count_of(run, kind).await > 0;
        self.until(kind, is_there).await;
    }

    /// Wait until the history of `run` says of so many calls to others how they went.
    pub(super) async fn knows_of(&self, run: RunKey, calls: usize) {
        let are_over = async || {
            let kinds = self.kinds_in(run).await;
            let over = kinds.iter().filter(|kind| HOW_IT_WENT.contains(&&***kind));
            over.count() == calls
        };
        self.until("the outcome of its calls", are_over).await;
    }

    /// How many calls `run` has noted as taken.
    pub(super) async fn notes(&self, run: RunKey) -> usize {
        let key = self.fast.key_of(run).await.unwrap();
        let look = |run: &mut WorkflowRun| Ok(run.taken()?.len());
        self.fast.read(&key, look).await.unwrap()
    }

    /// Why what [`WORKFLOW`] has asked of others has failed.
    pub(super) async fn causes(&self) -> Vec<String> {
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
    let Kind::WorkflowExecutionCancelRequested {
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
    server.knows_of(run_key(WORKFLOW, RUN), calls).await;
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
    time_passes(Duration::from_secs(1)).await;
    is_back.send(true).unwrap();
    let source = run_key(WORKFLOW, RUN);
    server.knows_of(source, 3).await;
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
    server.knows_of(run_key(WORKFLOW, RUN), 3).await;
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
        server.knows_of(run_key(WORKFLOW, RUN), 2).await;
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
    server.knows_of(run_key(WORKFLOW, RUN), 2).await;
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
    time_passes(Duration::from_secs(3)).await;
    let waits = ["SignalExternalWorkflowExecutionInitiated"];
    server.ends_with(source, &waits).await;
    let closes = completion(&server.state_of(target).await, commands, server.now());
    server.answer(closes).await.unwrap();
    server.knows_of(source, 1).await;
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
    for run in [run_key(WORKFLOW, RUN), target] {
        server.knows_of(run, 1).await;
        let recorded = "ExternalWorkflowExecutionSignaledV2";
        assert_eq!(server.count_of(run, recorded).await, 1);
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
    assert_ne!(log_of(WORKFLOW), log_of(TARGET));
    let neighbour = &ids_in(log_of(TARGET), 1)[0];
    for (command, arrives, recorded) in calls() {
        for comes_behind in [false, true] {
            let (server, target) = Server::with_a_target().await;
            server.takes_time.store(true, Ordering::Relaxed);
            let start = start_request(neighbour, RUN, server.now());
            let fast = server.fast.clone();
            let first = tokio::spawn(async move {
                if comes_behind {
                    time_passes(Duration::from_millis(5)).await;
                    fast.start(start, None, None).await.unwrap();
                }
            });
            server.complete(vec![command.clone()]).await;
            server.down.store(true, Ordering::Relaxed);
            time_passes(Duration::from_secs(60)).await;
            assert_eq!(server.count_of(target, arrives).await, 0);
            assert_eq!(first.is_finished(), !comes_behind);
            server.down.store(false, Ordering::Relaxed);
            let source = run_key(WORKFLOW, RUN);
            server.knows_of(source, 1).await;
            nothing_follows().await;
            first.await.unwrap();
            assert_eq!(server.count_of(target, arrives).await, 1);
            assert_eq!(server.count_of(source, recorded).await, 1);
        }
    }
}

// The store takes other changes of the target's log, but not this call. v1.32.0 says "too many
// signals" of a change that is too large for its store, and tries again after any other refusal
// (`convertError` in `handler.go:2281-2302 @ v1.32.0`). No change is too large for a log.
#[tokio::test(start_paused = true)]
async fn a_call_that_the_store_refuses_is_made_again() {
    for (command, arrives, recorded) in calls() {
        let (server, target) = Server::with_a_target().await;
        server.log_down.store(log_of(TARGET), Ordering::Relaxed);
        server.complete(vec![command]).await;
        server.has_under_way(WORKFLOW, 1).await;
        server.refuses.store(1, Ordering::Relaxed);
        server.log_down.store(LOGS, Ordering::Relaxed);
        let source = run_key(WORKFLOW, RUN);
        server.knows_of(source, 1).await;
        assert_eq!(server.refuses.load(Ordering::Relaxed), 0);
        assert_eq!(server.count_of(source, recorded).await, 1);
        assert_eq!(server.count_of(target, arrives).await, 1);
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
        server.breaks_off().await;
        assert_eq!(server.count_of(source, recorded).await, 0);
        let server = server.replaced();
        server.ready().await.unwrap();
        assert_eq!(server.count_of(target, arrives).await, 1);
        server.knows_of(source, 1).await;
        nothing_follows().await;
        assert_eq!(server.count_of(target, arrives).await, 1);
        assert_eq!(server.count_of(source, recorded).await, 1);
    }
}

impl Server {
    /// [`WORKFLOW`] has made the call `command`, and [`TARGET`] has taken it. The server is gone
    /// before it could record that. The next one makes the call again once the sender says so.
    async fn with_a_call_to_repeat(
        tail: TailBound,
        command: WorkflowCommand,
        arrives: &str,
    ) -> (Self, watch::Sender<bool>) {
        let (server, target) = Self::with_a_target_in(tail).await;
        server.takes_time.store(true, Ordering::Relaxed);
        server.complete(vec![command]).await;
        *server.refused_run.lock().unwrap() = Some(run_key(WORKFLOW, RUN));
        server.has(target, arrives).await;
        server.down.store(true, Ordering::Relaxed);
        server.followed_by_one_that_calls_nobody().await
    }

    /// The next server has the store. It makes the calls of its workflows once the sender says so.
    async fn followed_by_one_that_calls_nobody(self) -> (Self, watch::Sender<bool>) {
        let (goes_on, names) = watch::channel(false);
        let next = Self::keeps(self.tail, self.store, self.clock, |config| {
            config.namespace_names = Some(Arc::new(SlowNames(names)));
        });
        next.ready().await.unwrap();
        (next, goes_on)
    }
}

// The call names no run, so it is for the last one, and that is another one by now. v1.32.0 holds
// the caller's lock until the call is recorded, so there the call can't come twice without a crash.
#[tokio::test(start_paused = true)]
async fn a_repeated_call_changes_nothing_if_its_target_has_gone_on_in_another_run() {
    for (command, arrives, recorded) in calls() {
        for (tail, continues, restarts) in [
            (LONG, false, false),
            (LONG, true, false),
            // By then only the store has the run that took the call.
            (SHORT, false, false),
            (SHORT, false, true),
            (SHORT, true, true),
        ] {
            let call = Server::with_a_call_to_repeat(tail, command.clone(), arrives);
            let (mut server, mut goes_on) = call.await;
            let (source, target) = (run_key(WORKFLOW, RUN), run_key(TARGET, TARGET_RUN));
            assert_eq!(server.count_of(target, arrives).await, 1);
            assert_eq!(server.count_of(source, recorded).await, 0);
            let last = match continues {
                true => continue_as_new(None),
                false => complete_workflow(),
            };
            server.complete_run(target, vec![last]).await;
            if tail == SHORT {
                server.forgets(log_of(TARGET), target).await;
                // The next start goes by this.
                assert!(continues || server.decides(TARGET, target).await.has_taken);
            }
            if restarts {
                server.logs().shut_down().await;
                (server, goes_on) = server.followed_by_one_that_calls_nobody().await;
                assert_eq!(server.version_in_memory(target), None);
            }
            let next = if continues {
                run_key(TARGET, NEXT)
            } else {
                let start = StartRequest {
                    request: request_with("start-again", &server),
                    ..start_request(TARGET, 5, server.now())
                };
                server.send(start).await.unwrap();
                run_key(TARGET, 5)
            };
            // A workflow that goes on within its first second gets a task only after that.
            time_passes(Duration::from_secs(1)).await;
            let before = server.kinds_in(next).await;
            assert_eq!(server.notes(next).await, 1);
            goes_on.send(true).unwrap();
            server.knows_of(source, 1).await;
            nothing_follows().await;
            assert_eq!(server.kinds_in(next).await, before);
            assert_eq!(server.count_of(target, arrives).await, 1);
            assert_eq!(server.count_of(source, recorded).await, 1);
        }
    }
}

// A caller that has closed can't call again, so nothing of it has to be known any more. Otherwise
// each caller would make every later change of its target a little larger.
#[tokio::test(start_paused = true)]
async fn a_caller_that_is_gone_leaves_no_note() {
    const CALLERS: u128 = 20;
    for tail in TAILS {
        let (server, target) = Server::with_a_target_in(tail).await;
        for caller in 0..CALLERS {
            let name = format!("caller-{caller}");
            let start = start_request(&name, RUN, server.now());
            server.send(start).await.unwrap();
            let run = run_key(&name, RUN);
            let task = async || loop {
                if server.task().await.run_key == run {
                    break;
                }
            };
            for command in [signal(TARGET, None, false), complete_workflow()] {
                task().await;
                let done = completion(&server.state_of(run).await, vec![command], server.now());
                server.answer(done).await.unwrap();
                server.knows_of(run, 1).await;
                assert_eq!(server.notes(target).await, 1);
            }
            assert!(!server.state_of(run).await.is_open());
            if tail == SHORT {
                server.forgets(log_of(&name), run).await;
            }
        }
        // Some wait for the end of the task that a worker has, so they aren't in the history yet.
        let arrived = server.state_of(target).await.signal_count;
        assert_eq!(u128::from(arrived), CALLERS);
        let request = server.terminate_request("terminate");
        server.terminate(target, request).await.unwrap();
        let start = StartRequest {
            request: request_with("start-again", &server),
            ..start_request(TARGET, 5, server.now())
        };
        server.send(start).await.unwrap();
        assert_eq!(server.notes(run_key(TARGET, 5)).await, 0);
    }
}

// The request ID of such a signal can be guessed. v1.32.0 draws it, and forgets it once the sender
// has recorded the answer. The event keeps it (`transfer_queue_active_task_executor.go:789-814,
// 1650-1660`, `event_factory.go:820-838 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_client_and_a_workflow_can_have_the_same_request_id_for_their_signals() {
    for client_first in [true, false] {
        let (server, target) = Server::with_a_target().await;
        let source = run_key(WORKFLOW, RUN);
        let same = format!("ext-signal-{source:?}-5");
        for (nth, from_client) in [client_first, !client_first].into_iter().enumerate() {
            if from_client {
                // The second one is a repeat.
                for _ in 0..2 {
                    let request = signal_request(&same, server.now());
                    server.signal(target, request).await.unwrap();
                }
            } else {
                server.complete(vec![signal(TARGET, None, false)]).await;
                server
                    .has(source, "ExternalWorkflowExecutionSignaledV2")
                    .await;
            }
            let history = server.history(target, 0, usize::MAX).await.unwrap();
            let ids = history
                .into_iter()
                .filter_map(|(event, _)| match event.kind {
                    Kind::WorkflowExecutionSignaled { request_id, .. } => Some(request_id),
                    _ => None,
                });
            let ids = Vec::from_iter(ids);
            assert_eq!(ids, vec![same.clone(); nth + 1], "{client_first}");
        }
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
    time_passes(Duration::from_secs(1)).await;
    assert_eq!(server.kinds_in(target).await, before);
}

fn request_with(id: &str, server: &Server) -> tokeira_types::RequestContext {
    request(id, server.now())
}
