//! A busy server: a call or its lane goes on long after the store has answered, or a lane is full.
//! What the run does by then keeps its timeouts.

use tokeira_kernel::{
    AdmittedUpdateRequest, CompletionActivityStarts, FieldChange, UpdateExecutionOptionsRequest,
    VersioningOverrideChange, WorkflowTaskType,
};
use tokeira_types::Payload;

use super::{super::runs as can_run, *};
use crate::{retry::ActivityFailure, update::UpdateWaitPolicy};

impl Server {
    /// Let the lane do all of `call`, and keep its caller from going on during `meanwhile`.
    async fn late<T>(
        &self,
        run: RunKey,
        call: impl Future<Output = T>,
        meanwhile: impl AsyncFnOnce(),
    ) -> T {
        let before = self.of(run).await.transition_seq;
        let mut call = pin!(call);
        let asks = poll_fn(|context| Poll::Ready(call.as_mut().poll(context).is_pending()));
        assert!(asks.await, "the caller waits for the lane");
        took!("the commit", self.of(run).await.transition_seq > before);
        meanwhile().await;
        call.await
    }
}

/// The signal leaves a task that no worker has started. By the time its caller goes on, one
/// has.
#[test]
fn a_late_caller_leaves_a_workflow_task_its_timeout() {
    paused().block_on(async {
        let server = Server::start().await;
        let run = server.opens_with(|start| start.workflow_task_timeout = LIMIT);
        let run = run.await.run_key;
        let due = server.clock.now() + LIMIT;
        let signals = server.runtime.submit(run, server.signal());
        let starts = async || server.starts_task(run).await;
        server.late(run, signals, starts).await.unwrap();
        server.comes_in_time(run, due, is_task_timeout).await;
    });
}

/// No later commit comes that could take it away. After a signal the run has its next task,
/// which has no deadline before a worker starts it.
#[test]
fn a_workflow_tasks_deadline_goes_with_the_commit_of_its_answer() {
    for signalled in [false, true] {
        paused().block_on(async {
            let server = Server::start().await;
            let run = server.opens("asks", 3).await.run_key;
            server.starts_task(run).await;
            if signalled {
                server.submit(run, server.signal()).await;
            }
            assert!(server.tracked_task(run).is_some());
            let answer = server.task_answer(run, Vec::new(), false).await;
            let ends = server.completes_task(run, answer);
            let gone = async || assert!(server.tracked_task(run).is_none());
            server.late(run, ends, gone).await.unwrap();
            let next = server.of(run).await.pending_workflow_task;
            assert_eq!(next.is_some(), signalled);
        });
    }
}

/// The store has the end of a run and the start of the next one. Before the lane goes on with
/// that commit, a worker has started the next run's first task.
#[test]
fn a_late_lane_leaves_the_next_runs_first_task_its_timeout() {
    paused().block_on(async {
        let server = Server::start().await;
        let first = server.opens_with(|start| {
            start.workflow_task_timeout = LIMIT;
            // Long enough ago for the next run to begin without a pause.
            start.now -= time::Duration::seconds(2);
        });
        let first = first.await;
        let run = first.run_key;
        server.starts_task(run).await;
        let next = continues(&first, Payloads::default());
        let answer = server.task_answer(run, vec![next], false).await;
        let pair = Arc::new(Barrier::new(2));
        *server.repo.held_pair.lock().unwrap() = Some((run, pair.clone()));
        let due = server.clock.now() + LIMIT;
        let starts = async {
            meets(&pair, "the store has both runs").await;
            let next = server.state(&first).await.expect("the next run").run_key;
            assert_ne!(next, run);
            server.starts_task(next).await;
            assert!(server.tracked_task(next).is_some());
            meets(&pair, "the lane goes on").await;
            next
        };
        let (done, next) = tokio::join!(server.completes_task(run, answer), starts);
        done.unwrap();
        server.comes_in_time(next, due, is_task_timeout).await;
    });
}

#[test]
fn a_command_that_writes_nothing_leaves_a_workflow_task_its_timeout() {
    writes_nothing_and_leaves_a_workflow_task_its_timeout(false);
}

/// In the state that the update has read, the task waits for its own worker, with a deadline.
#[test]
fn a_command_that_writes_nothing_brings_no_deadline_back() {
    writes_nothing_and_leaves_a_workflow_task_its_timeout(true);
}

/// The update changes nothing, so it writes nothing. After it has read the run, the store
/// applies the start of the task, and the server finds that.
fn writes_nothing_and_leaves_a_workflow_task_its_timeout(kept_by_its_worker: bool) {
    paused().block_on(async {
        let server = Server::start().await;
        let run = server.opens_with(|start| start.workflow_task_timeout = LIMIT);
        let run = run.await.run_key;
        if kept_by_its_worker {
            server.is_kept_by_its_worker(run).await;
            server.submit(run, server.signal()).await;
            assert!(server.tracked_task(run).is_some());
        }
        let now = server.clock.now();
        let start = server.task_start(run).await;
        server.unanswered(run, Unanswered::Late, start).await;
        server.looks().await;
        let update = Arc::new(Barrier::new(2));
        *server.repo.held_load.lock().unwrap() = Some((run, update.clone()));
        let finds = async {
            meets(&update, "the update reads the run").await;
            server.applies_late(run).await;
            server.finds(run).await;
            assert!(server.tracked_task(run).is_some());
            meets(&update, "the update goes on").await;
        };
        let nothing = Command::UpdateExecutionOptions(UpdateExecutionOptionsRequest {
            versioning_override: VersioningOverrideChange::Unchanged,
            completion_callbacks: FieldChange::Unchanged,
            priority: FieldChange::Unchanged,
            attached_completion_callbacks: Vec::new(),
            attached_links: Vec::new(),
            attached_request_id: None,
            completion_callback_limit: None,
            request: RequestContext::unattributed(now),
            now,
        });
        let before = server.of(run).await.transition_seq;
        let lane = server.runtime.pick_lane(run);
        let (done, ()) = tokio::join!(lane.submit(run, nothing), finds);
        let Ok(CommitResult::Applied { new_state }) = done else {
            panic!("{done:?}");
        };
        assert_eq!(new_state.transition_seq, before, "it wrote something");
        server
            .comes_in_time(run, now + LIMIT, is_task_timeout)
            .await;
    });
}

/// The bit of [`TestRepository::lose_outbound_reply`] for the release of a child.
const RELEASE: u8 = 4;

impl Server {
    /// A parent and its child, which can run. The parent hasn't heard that the child was released,
    /// and releases it once more. That changes nothing.
    async fn releases_again(&self) -> (RunKey, RunKey) {
        let parent = self.opens("parent", 3).await.run_key;
        let mut child = self.request("child", 20);
        child.workflow_task_timeout = LIMIT;
        self.repo
            .lose_outbound_reply
            .store(RELEASE, Ordering::SeqCst);
        let command = child_of(&child, ParentClosePolicy::Abandon);
        self.does(parent, vec![command]).await;
        took!(
            "the child can run",
            can_run(self.state(&child).await.as_ref())
        );
        assert!(!self.loses_a_release());
        (parent, self.state(&child).await.unwrap().run_key)
    }

    /// Whether the answer to the next release will be lost.
    fn loses_a_release(&self) -> bool {
        self.repo.lose_outbound_reply.load(Ordering::SeqCst) == RELEASE
    }
}

/// After the store has compared the child's number, it applies the start of the child's task,
/// and the server finds that.
#[test]
fn a_child_that_is_released_twice_keeps_the_timeout_of_its_task() {
    paused().block_on(async {
        let server = Server::start().await;
        let (_, run) = server.releases_again().await;

        let again = Arc::new(Barrier::new(2));
        *server.repo.held_outbound.lock().unwrap() = Some((run, again.clone()));
        let due = server.clock.now() + LIMIT;
        let start = server.task_start(run).await;
        server.unanswered(run, Unanswered::Late, start).await;
        meets(&again, "the child is released again").await;
        server.applies_late(run).await;
        server.finds(run).await;
        assert!(server.tracked_task(run).is_some());
        meets(&again, "the lane goes on").await;
        server.comes_in_time(run, due, is_task_timeout).await;
    });
}

/// The second release has no answer either. The server still looks for the start of the child's
/// task, which the store applies only after the parent is done. So no later release finds it.
#[test]
fn a_release_without_an_answer_leaves_the_search_for_the_start_of_a_task() {
    paused().block_on(async {
        let server = Server::start().await;
        let (parent, run) = server.releases_again().await;

        let lost = &server.repo.lose_outbound_reply;
        lost.store(RELEASE, Ordering::SeqCst);
        let due = server.clock.now() + LIMIT;
        let start = server.task_start(run).await;
        server.unanswered(run, Unanswered::Late, start).await;
        // At once, and after one second. The third look is two seconds later.
        server.looks().await;
        server.looks().await;
        assert!(server.loses_a_release());
        let release = took!("the second release", !server.loses_a_release());
        assert!(release < Duration::from_secs(2), "{release:?}");
        server.looks().await;
        took!("the parent is done", {
            let outbound = server.of(parent).await.outbound;
            outbound.is_some_and(|it| it.child_releases.is_empty())
        });
        server.applies_late(run).await;
        server.comes_in_time(run, due, is_task_timeout).await;
    });
}

/// The start of the speculative task got no answer, so the sweep has it. The signal waits
/// behind the task, and gives it a timer of its own. That one tries once, when the lane is full.
#[test]
fn a_speculative_task_times_out_though_its_lane_was_full() {
    paused().block_on(async {
        let server = Server::start().await;
        let workflow = server.opens_with(|start| start.workflow_task_timeout = LIMIT);
        let workflow = workflow.await;
        let run = workflow.run_key;
        server.does(run, Vec::new()).await;
        let execution = ExecutionRef {
            namespace_id: workflow.namespace_id,
            workflow_id: workflow.workflow_id.clone(),
            run_id: Some(workflow.run_id),
        };
        let (id, handler) = ("asks".to_owned(), "handler".to_owned());
        let asks = server.runtime.update_workflow(
            execution,
            AdmittedUpdateRequest::new(id, handler, Payloads::default()),
            RequestContext {
                request_id: RequestId("asks".into()),
                ..RequestContext::unattributed(server.clock.now())
            },
            time::Duration::seconds(1),
            UpdateWaitPolicy::Admitted,
            0,
            false,
        );
        asks.await.unwrap();
        let start = server.task_start(run).await;
        server.unanswered(run, Unanswered::Applied, start).await;
        server.finds(run).await;
        server.submit(run, server.signal()).await;
        let task = server.of(run).await.pending_workflow_task.expect("a task");
        assert_eq!(task.task_type, WorkflowTaskType::Speculative);
        assert!(task.started_at.is_some());

        let lane = server.runtime.pick_lane(run);
        let others = (0..).map(|nth| RunKey(uuid::Uuid::from_u128(nth)));
        let full: Vec<_> = others.map_while(|other| lane.reserve(other).ok()).collect();
        // The timeout of a run in another lane says when the task's own has been refused.
        let mut later = (4..SHARDS)
            .map(|shard| server.request("later", shard))
            .find(|later| {
                let lane = server.runtime.pick_lane(later.run_key);
                lane.reserve(later.run_key).is_ok()
            })
            .expect("a run in the other lane");
        let wait = LIMIT + time::Duration::seconds(2);
        later.workflow_task_timeout = wait;
        let (other, due) = (later.run_key, server.clock.now() + wait);
        server.submit(other, Command::Start(later)).await;
        server.starts_task(other).await;
        server.comes_in_time(other, due, is_task_timeout).await;
        assert!(server.written_at(run, is_task_timeout).await.is_none());
        drop(full);
        let now = server.clock.now();
        server.comes_in_time(run, now, is_task_timeout).await;
    });
}

#[derive(Clone, Copy, Debug)]
enum End {
    Completed,
    CompletedUnstarted,
    Failed,
    Canceled,
}

#[test]
fn the_late_caller_of_a_completion_leaves_the_next_activity_its_timeout() {
    leaves_the_next_activity_its_timeout(End::Completed);
}

#[test]
fn the_late_caller_of_a_completion_by_id_leaves_the_next_activity_its_timeout() {
    leaves_the_next_activity_its_timeout(End::CompletedUnstarted);
}

#[test]
fn the_late_caller_of_a_failure_leaves_the_next_activity_its_timeout() {
    leaves_the_next_activity_its_timeout(End::Failed);
}

#[test]
fn the_late_caller_of_a_cancellation_leaves_the_next_activity_its_timeout() {
    leaves_the_next_activity_its_timeout(End::Canceled);
}

/// By the time that the caller goes on, the workflow has scheduled another activity with the
/// same ID.
fn leaves_the_next_activity_its_timeout(end: End) {
    paused().block_on(async {
        let server = Server::start().await;
        let workflow = server.opens("asks", 3).await;
        let run = workflow.run_key;
        server.does(run, vec![activity(&workflow, LONG_WAIT)]).await;
        let token = match end {
            End::CompletedUnstarted => None,
            _ => Some(server.starts_work(&workflow).await),
        };
        if let (End::Canceled, Some(token)) = (end, &token) {
            server.cancels_work(token).await;
        }
        let runtime = &server.runtime;
        let worker = Some(WorkerIdentity("worker".into()));
        let request = RequestContext {
            request_id: RequestId("ends".into()),
            ..RequestContext::unattributed(server.clock.now())
        };
        let ends = async {
            let result = Payloads::default();
            match (end, token) {
                (End::Completed, Some(token)) => runtime
                    .complete_activity_task(token, result, worker, request)
                    .await
                    .map(drop),
                (End::CompletedUnstarted, None) => runtime
                    .complete_unstarted_activity_by_id(run, "work", result, worker, request)
                    .await
                    .map(drop),
                (End::Failed, Some(token)) => {
                    let (failure, kind) = (Payload::new("no"), ActivityFailure::default());
                    runtime
                        .fail_activity_task(token, failure, kind, None, worker, request)
                        .await
                }
                (End::Canceled, Some(token)) => runtime
                    .cancel_activity_task(token, None, worker, request)
                    .await
                    .map(drop),
                _ => unreachable!(),
            }
        };
        let due = server.clock.now() + LIMIT;
        let again = async || server.does(run, vec![activity(&workflow, LIMIT)]).await;
        server.late(run, ends, again).await.unwrap();
        server.comes_in_time(run, due, is_activity_timeout).await;
    });
}

/// The end of an activity waits behind a started workflow task, and is written with the answer
/// to that task. The same answer starts another activity with the same ID.
#[test]
fn the_written_end_of_an_activity_leaves_the_next_one_of_the_id_its_timeout() {
    paused().block_on(async {
        let server = Server::start().await;
        let workflow = server.opens("asks", 3).await;
        let run = workflow.run_key;
        server.does(run, vec![activity(&workflow, LONG_WAIT)]).await;
        let token = server.starts_work(&workflow).await;
        server.submit(run, server.signal()).await;
        server.starts_task(run).await;
        let request = RequestContext::unattributed(server.clock.now());
        let ends = server
            .runtime
            .complete_activity_task(token, Payloads::default(), None, request);
        ends.await.unwrap();
        assert!(server.runtime.activity_tracking().snapshot().is_empty());

        let mut again = activity(&workflow, LONG_WAIT);
        if let WorkflowCommand::ScheduleActivity {
            request_eager_execution,
            ..
        } = &mut again
        {
            *request_eager_execution = true;
        }
        let mut answer = server.task_answer(run, vec![again], false).await;
        answer.eager_activities = CompletionActivityStarts {
            enabled: true,
            scope: None,
            request_ids: BTreeMap::from([("work".into(), uuid::Uuid::from_u128(7))]),
        };
        let due = server.clock.now() + LIMIT;
        server.completes_task(run, answer).await.unwrap();
        assert!(server.of(run).await.activities["work"].started_at.is_some());
        server.comes_in_time(run, due, is_activity_timeout).await;
    });
}
