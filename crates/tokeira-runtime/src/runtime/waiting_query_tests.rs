//! A query that waits for a workflow task never outlives the task unnoticed. It is
//! answered with the task or sent on after it, whatever becomes of the call that ends
//! the task, and however close the query and the task's end come to each other.

use tokeira_kernel::{WorkflowExecutionTimedOutRequest, WorkflowTimeoutType};
use tokeira_storage::InMemoryStore;

use super::{
    completion_inline_tests::completion,
    repair_tests::{Point, Repo},
    reply_after_move_tests::{
        execution, idle_run_on, in_time, node_on_repo, reset_past_the_first_task, signal, start,
        workflow_task,
    },
    *,
};
use crate::buffered_queries::QueryAnswers;

fn answered() -> QueryResult {
    QueryResult::Completed {
        result: Payloads(vec![Payload::new(b"state".to_vec())]),
    }
}

/// A run whose worker has a workflow task other than the run's first.
async fn run_with_a_task(
    repo: &Arc<Repo>,
) -> (TokeiraRuntime<Repo>, QueueKey, StartedWorkflowTask) {
    let (node, queue, run) = idle_run_on(repo).await;
    node.submit(run.run_key, signal()).await.unwrap();
    let task = workflow_task(&node, &queue).await;
    (node, queue, task)
}

async fn ask(node: &TokeiraRuntime<Repo>, run: &StartedWorkflowTask) -> Result<QueryResult> {
    let (name, arguments) = ("state".to_string(), Payloads::default());
    node.query_workflow(execution(run), name, arguments, Duration::seconds(30))
        .await
}

/// Wait until a query waits for the run's task. Returns the worker's answer to it.
async fn answer_to_the_waiting_query(
    node: &TokeiraRuntime<Repo>,
    run: &StartedWorkflowTask,
) -> QueryAnswers {
    loop {
        if let [query] = &node.buffered_queries().snapshot(run.run_key)[..] {
            return QueryAnswers::from([(query.query_id.clone(), answered())]);
        }
        tokio::task::yield_now().await;
    }
}

/// Answer the query that reaches a worker without a workflow task.
async fn answer_the_query_task(node: &TokeiraRuntime<Repo>, queue: &QueueKey) {
    let query = node
        .broker()
        .poll_query_task(
            queue,
            &WorkerIdentity("worker".into()),
            std::time::Duration::from_secs(1),
        )
        .await
        .expect("the query reaches a worker");
    query.response_tx.send(answered()).unwrap();
}

/// One query of a run waits at a time. A second one is refused while a worker has the
/// first, and the next can wait once the first has its answer
/// (service/history/api/queryworkflow/api.go:190-196 @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn a_second_query_is_refused_until_the_first_has_its_answer() {
    let repo = Arc::new(Repo::with_inner(InMemoryStore::default()));
    let (node, queue, run) = idle_run_on(&repo).await;
    node.submit(run.run_key, signal()).await.unwrap();
    for case in ["the first", "the next"] {
        let task = workflow_task(&node, &queue).await;
        let steps = async {
            let given = answer_to_the_waiting_query(&node, &task).await;
            let refused = ask(&node, &task).await.expect_err(case);
            assert!(
                refused.is::<crate::errors::ConsistentQueryBufferExceeded>(),
                "{case}: {refused:#}"
            );
            // The reply asks for another task, which the next query waits for.
            let mut reply = completion(&task, false);
            reply.force_new_workflow_task = true;
            node.complete_workflow_task_with_validation(
                reply,
                CompletionDeployment::None,
                None,
                given,
            )
            .await
            .unwrap();
        };
        let asked = async { tokio::join!(ask(&node, &task), steps) };
        let (answer, ()) = in_time(case, asked).await;
        assert_eq!(answer.unwrap(), answered(), "{case}");
    }
}

/// The task can end after the query has read the run and before the query is in the
/// buffer. The commit that ended it finds no query then, so the query looks again.
/// v1.32.0 does both under the workflow's lock
/// (service/history/api/queryworkflow/api.go:190-204 @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn a_query_that_missed_the_end_of_its_task_goes_to_a_worker() {
    for closes in [false, true] {
        let case = format!("closes {closes}");
        let repo = Arc::new(Repo::with_inner(InMemoryStore::default()));
        let (node, queue, task) = run_with_a_task(&repo).await;
        let (looked, go_on) = repo.pause(Point::Loaded);
        let steps = async {
            looked.await.unwrap();
            let mut reply = completion(&task, false);
            if closes {
                reply.commands = vec![WorkflowCommand::CompleteWorkflow {
                    result: Payloads::default(),
                }];
            }
            node.complete_workflow_task(reply).await.unwrap();
            go_on.send(()).unwrap();
            answer_the_query_task(&node, &queue).await;
        };
        let asked = async { tokio::join!(ask(&node, &task), steps) };
        let (answer, ()) = in_time(&case, asked).await;
        assert_eq!(answer.unwrap(), answered(), "{case}");
    }
}

/// The second look can also find a run that takes no queries. The caller gets that
/// answer, and nothing stays in the buffer.
#[tokio::test(start_paused = true)]
async fn a_run_paused_meanwhile_rejects_the_query() {
    let repo = Arc::new(Repo::with_inner(InMemoryStore::default()));
    let (node, _, task) = run_with_a_task(&repo).await;
    let (looked, go_on) = repo.pause(Point::Loaded);
    let steps = async {
        looked.await.unwrap();
        let now = node.clock.now();
        let pause = tokeira_kernel::PauseWorkflowRequest {
            identity: "operator".into(),
            reason: "pause".into(),
            request: RequestContext::unattributed(now),
            now,
        };
        node.submit(task.run_key, Command::PauseWorkflow(pause))
            .await
            .unwrap();
        go_on.send(()).unwrap();
    };
    let asked = async { tokio::join!(ask(&node, &task), steps) };
    let (answer, ()) = in_time("paused", asked).await;
    assert_eq!(
        answer.unwrap(),
        QueryResult::Rejected {
            status: ExecutionStatus::Paused
        }
    );
    assert!(!node.buffered_queries().has_buffered(task.run_key));
}

/// The worker can hang up while the commit that ends its task is being written. The
/// commit lands all the same, so its answers reach their callers, and a query that it
/// leaves unanswered goes to a worker.
#[tokio::test(start_paused = true)]
async fn a_worker_that_hangs_up_strands_no_query() {
    for (point, answers) in [
        (Point::Commit, false),
        (Point::Commit, true),
        (Point::Committed, false),
        (Point::Committed, true),
    ] {
        let case = format!("{point:?}, answers {answers}");
        let repo = Arc::new(Repo::with_inner(InMemoryStore::default()));
        let (node, queue, task) = run_with_a_task(&repo).await;
        let steps = async {
            let mut given = answer_to_the_waiting_query(&node, &task).await;
            if !answers {
                given.clear();
            }
            let (storing, store) = repo.pause(point);
            tokio::select! {
                outcome = node.complete_workflow_task_with_validation(
                    completion(&task, false),
                    CompletionDeployment::None,
                    None,
                    given,
                ) => panic!("{case}: {outcome:?}"),
                paused = storing => paused.unwrap(),
            }
            store.send(()).unwrap();
            if !answers {
                answer_the_query_task(&node, &queue).await;
            }
        };
        let asked = async { tokio::join!(ask(&node, &task), steps) };
        let (answer, ()) = in_time(&case, asked).await;
        assert_eq!(answer.unwrap(), answered(), "{case}");
    }
}

/// Answers count once the task has ended. A reply that the store fails ends none, so
/// its query waits for the next one. A reply that fails its task ends it, and its
/// answers count
/// (service/history/api/respondworkflowtaskcompleted/api.go:510-519,673-710,768
/// @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn answers_count_once_the_task_has_ended() {
    for bad_command in [false, true] {
        let case = format!("bad command {bad_command}");
        let repo = Arc::new(Repo::with_inner(InMemoryStore::default()));
        let (node, _, task) = run_with_a_task(&repo).await;
        let steps = async {
            let given = answer_to_the_waiting_query(&node, &task).await;
            let reply = || {
                let mut reply = completion(&task, false);
                if bad_command {
                    reply.commands = vec![WorkflowCommand::RequestCancelActivity {
                        scheduled_event_id: 1,
                    }];
                }
                let deployment = CompletionDeployment::None;
                node.complete_workflow_task_with_validation(reply, deployment, None, given.clone())
            };
            *repo.fail.lock().unwrap() = Some(Point::Commit);
            reply().await.expect_err(&case);
            assert!(repo.fail.lock().unwrap().is_none(), "{case}");
            assert!(node.buffered_queries().has_buffered(task.run_key), "{case}");
            assert_eq!(reply().await.is_err(), bad_command, "{case}");
        };
        let asked = async { tokio::join!(ask(&node, &task), steps) };
        let (answer, ()) = in_time(&case, asked).await;
        assert_eq!(answer.unwrap(), answered(), "{case}");
    }
}

/// How a run closes without a call that waits for it.
#[derive(Clone, Copy, Debug)]
enum Closed {
    TimedOut,
    Reset,
}

impl Closed {
    async fn close(self, node: &TokeiraRuntime<Repo>, run: &StartedWorkflowTask) {
        match self {
            // As the timeout scanner does, at the lane.
            Self::TimedOut => {
                let timed_out = WorkflowExecutionTimedOutRequest {
                    timeout_type: WorkflowTimeoutType::RunTimeout,
                    retry_state: RetryState::Timeout,
                    new_execution_run_id: None,
                    now: node.clock.now(),
                };
                node.pick_lane(run.run_key)
                    .submit(run.run_key, Command::WorkflowExecutionTimedOut(timed_out))
                    .await
                    .unwrap();
            }
            Self::Reset => {
                reset_past_the_first_task(node, run).await;
            }
        }
    }
}

/// Such a close ends the run's task, so the waiting query goes to a worker, which
/// answers it from the closed run's history.
#[tokio::test(start_paused = true)]
async fn a_run_that_nobody_closes_strands_no_query() {
    for closed in [Closed::TimedOut, Closed::Reset] {
        let case = format!("{closed:?}");
        let repo = Arc::new(Repo::with_inner(InMemoryStore::default()));
        let (node, queue, task) = run_with_a_task(&repo).await;
        let steps = async {
            answer_to_the_waiting_query(&node, &task).await;
            closed.close(&node, &task).await;
            answer_the_query_task(&node, &queue).await;
        };
        let asked = async { tokio::join!(ask(&node, &task), steps) };
        let (answer, ()) = in_time(&case, asked).await;
        assert_eq!(answer.unwrap(), answered(), "{case}");
    }
}

/// No worker can answer a query of a run that closed before its first workflow task
/// had completed. The caller is told to ask again, and then learns why
/// (service/history/api/queryworkflow/api.go:153-168 @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn a_run_closed_before_its_first_task_has_completed_lets_its_query_go() {
    let repo = Arc::new(Repo::with_inner(InMemoryStore::default()));
    let node = node_on_repo(&repo).await;
    let queue = start(&node).await;
    let task = workflow_task(&node, &queue).await;
    let steps = async {
        answer_to_the_waiting_query(&node, &task).await;
        Closed::TimedOut.close(&node, &task).await;
    };
    let asked = async { tokio::join!(ask(&node, &task), steps) };
    let (answer, ()) = in_time("closed", asked).await;
    let error = answer.unwrap_err();
    assert!(error.is::<crate::BufferedQueryCleared>(), "{error:#}");
    let error = ask(&node, &task).await.unwrap_err();
    assert!(error.is::<crate::errors::WorkflowNotReady>(), "{error:#}");
}
