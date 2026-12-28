//! By-ID completion keeps its fabricated start inside the authoritative commit.

use super::{
    repair_tests::{Point, Repo},
    timer_deadline_tests::{fixture_on, start},
    *,
};
use crate::test_clock::TestClock;
use std::{future::Future, sync::atomic::Ordering, task::Poll};
use tokeira_kernel::{ActivityStartMode, ActivityStartRequest, Kernel};
use tokeira_storage::InMemoryStore;

struct Fixture {
    repo: Arc<Repo>,
    runtime: TokeiraRuntime<Repo>,
    run: RunKey,
    queue: QueueKey,
}

impl Fixture {
    async fn new() -> Self {
        let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
        let repo = Arc::new(Repo::with_inner(
            InMemoryStore::default().with_clock(clock.clone()),
        ));
        let runtime = fixture_on(repo.clone(), clock).await;
        let request = start(&runtime, false);
        let run = request.run_key;
        let queue = QueueKey {
            namespace_id: request.namespace_id,
            task_queue: request.task_queue.clone(),
            task_kind: TaskKind::Workflow,
            deployment: None,
            build_id: None,
        };
        runtime.start_workflow(request).await.unwrap();
        let first = runtime
            .poll_workflow_task(
                queue.clone(),
                WorkerIdentity("workflow-worker".into()),
                std::time::Duration::from_secs(1),
            )
            .await
            .unwrap()
            .unwrap();
        let mut completion = completion_inline_tests::completion(&first, false);
        completion.now = runtime.clock.now();
        completion.request.received_at = completion.now;
        completion.commands = vec![completion_eager_tests::schedule("by-id", false)];
        runtime.complete_workflow_task(completion).await.unwrap();
        Self {
            repo,
            runtime,
            run,
            queue,
        }
    }

    fn request(&self) -> RequestContext {
        let mut request = RequestContext::unattributed(self.runtime.clock.now());
        request.request_id = RequestId("by-id-completion".into());
        request
    }

    async fn complete(&self) -> Result<CommitResult> {
        self.runtime
            .complete_unstarted_activity_by_id(
                self.run,
                "by-id",
                Payloads::default(),
                Some(WorkerIdentity("completer".into())),
                self.request(),
            )
            .await
    }

    async fn state(&self) -> WorkflowState {
        let LoadedRun::Existing(state) = self.repo.load_run(self.run).await.unwrap() else {
            panic!("workflow exists");
        };
        state
    }
}

#[tokio::test(start_paused = true)]
async fn by_id_completion_preserves_events_in_one_commit_and_deduplicates() {
    for mode in 0..4 {
        let f = Fixture::new().await;
        if mode == 1 {
            f.runtime
                .submit(
                    f.run,
                    Command::PauseWorkflow(PauseWorkflowRequest {
                        identity: "operator".into(),
                        reason: "paused".into(),
                        request: RequestContext::unattributed(f.runtime.clock.now()),
                        now: f.runtime.clock.now(),
                    }),
                )
                .await
                .unwrap();
        }
        if mode >= 2 {
            f.runtime
                .submit(
                    f.run,
                    Command::Signal(SignalRequest {
                        signal_name: "wake".into(),
                        input: Payloads::default(),
                        header: None,
                        links: Vec::new(),
                        request: RequestContext::unattributed(f.runtime.clock.now()),
                        now: f.runtime.clock.now(),
                    }),
                )
                .await
                .unwrap();
            if mode == 3 {
                f.runtime
                    .poll_workflow_task(
                        f.queue.clone(),
                        WorkerIdentity("workflow-worker".into()),
                        std::time::Duration::from_secs(1),
                    )
                    .await
                    .unwrap()
                    .unwrap();
            }
        }
        let before = f.state().await;
        let audit_len = f.repo.read_transition_audit(f.run).await.unwrap().len();
        let started = BasicKernel
            .apply_activity_started(
                LoadedRun::Existing(before.clone()),
                ActivityStartRequest {
                    request_id: None,
                    activity_id: "by-id".into(),
                    identity: WorkerIdentity("completer".into()),
                    principal: None,
                    deployment: None,
                    worker_version: None,
                    mode: ActivityStartMode::CompletedById,
                    now: f.runtime.clock.now(),
                },
            )
            .unwrap();
        let resolved = BasicKernel
            .apply(
                LoadedRun::Existing(started.next_state),
                Command::ActivityResolved(ActivityResolvedRequest {
                    worker_version: None,
                    activity_id: "by-id".into(),
                    resolution: ActivityResolution::Completed {
                        result: Payloads::default(),
                    },
                    worker_identity: Some(WorkerIdentity("completer".into())),
                    request: f.request(),
                    now: f.runtime.clock.now(),
                }),
            )
            .unwrap();
        let expected_events: Vec<_> = started
            .history_events
            .into_iter()
            .chain(resolved.history_events)
            .collect();
        assert!(matches!(
            f.complete().await.unwrap(),
            CommitResult::Applied { .. }
        ));
        let after = f.state().await;
        let audit = f.repo.read_transition_audit(f.run).await.unwrap();
        assert_eq!(audit.len(), audit_len + 1);
        assert_eq!(audit.last().unwrap().history_events, expected_events);
        assert_eq!(after.buffered_events, resolved.next_state.buffered_events);
        assert_eq!(
            after.pending_workflow_task,
            resolved.next_state.pending_workflow_task
        );
        assert_eq!(after.pending_workflow_task.is_some(), mode != 1);
        if mode >= 2 {
            assert_eq!(after.pending_workflow_task, before.pending_workflow_task);
        }
        assert_eq!(after.transition_seq, before.transition_seq.next());
        assert!(after.activities.is_empty());
        assert!(matches!(
            f.complete().await.unwrap(),
            CommitResult::Duplicate
        ));
        assert_eq!(f.state().await, after);
        assert_eq!(
            f.repo.read_transition_audit(f.run).await.unwrap().len(),
            audit.len()
        );
    }
}

#[tokio::test(start_paused = true)]
async fn concurrent_by_id_completions_with_one_request_id_deduplicate() {
    let f = Fixture::new().await;
    let audit_len = f.repo.read_transition_audit(f.run).await.unwrap().len();
    let (entered, resume) = f.repo.pause(Point::Commit);
    let repeated = async {
        entered.await.unwrap();
        let lookups = f.repo.dedupe_lookups.load(Ordering::SeqCst);
        let second = f.complete();
        tokio::pin!(second);
        std::future::poll_fn(|cx| {
            assert!(second.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        assert_eq!(f.repo.dedupe_lookups.load(Ordering::SeqCst), lookups + 1);
        resume.send(()).unwrap();
        second.await
    };
    let (first, second) = tokio::join!(f.complete(), repeated);
    assert!(matches!(first.unwrap(), CommitResult::Applied { .. }));
    assert!(matches!(second.unwrap(), CommitResult::Duplicate));
    assert_eq!(
        f.repo.read_transition_audit(f.run).await.unwrap().len(),
        audit_len + 1
    );
}

#[tokio::test(start_paused = true)]
async fn by_id_completion_refusal_leaves_the_activity_unstarted() {
    let f = Fixture::new().await;
    let before = f.state().await;
    let audit = f.repo.read_transition_audit(f.run).await.unwrap();
    *f.repo.fail.lock().unwrap() = Some(Point::Commit);
    assert!(f.complete().await.is_err());
    assert_eq!(f.state().await, before);
    assert_eq!(f.repo.read_transition_audit(f.run).await.unwrap(), audit);
}

#[tokio::test(start_paused = true)]
async fn by_id_completion_retries_against_a_real_worker_start() {
    let f = Fixture::new().await;
    let mut queue = f.queue.clone();
    queue.task_kind = TaskKind::Activity;
    queue.task_queue = TaskQueueName("activities".into());
    let offer = f
        .runtime
        .activity_broker
        .try_claim_activity_offer(&queue, f.run, "by-id")
        .await
        .unwrap();
    let (entered, resume) = f.repo.pause(Point::Commit);
    let start = async {
        entered.await.unwrap();
        f.runtime
            .start_activity_task_offer(offer, WorkerIdentity("real-worker".into()))
            .await
            .unwrap()
            .unwrap();
        resume.send(()).unwrap();
    };
    let (completed, ()) = tokio::join!(f.complete(), start);
    assert!(matches!(completed.unwrap(), CommitResult::Applied { .. }));
    assert!(f.repo.commit_conflicts.load(Ordering::SeqCst) > 0);
    let history = f.repo.read_history_to_end(f.run, 0).await.unwrap();
    let starts: Vec<_> = history
        .iter()
        .filter_map(|event| match &event.kind {
            HistoryEventKind::ActivityTaskStarted { identity, .. } => Some(identity),
            _ => None,
        })
        .collect();
    assert_eq!(starts, vec![&WorkerIdentity("real-worker".into())]);
    assert!(f.state().await.activities.is_empty());
}
