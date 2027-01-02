//! Queries. They live only in memory and write nothing, so they are answered during an outage as
//! well.

use std::task::Poll;

use tokeira_runtime::{
    BufferedQueryCleared, NoRecentQueryPoller, QueryTask, QueryTimedOut, WorkflowNotReady,
};

use super::*;
use crate::testing::workflows::complete_workflow;

pub(super) fn query_of(activation: Option<WorkflowActivation>) -> QueryTask {
    match activation {
        Some(WorkflowActivation::QueryTask(query)) => query,
        other => panic!("expected a query and got {other:?}"),
    }
}

/// A worker answers `query`, and the client gets that.
pub(super) async fn answered(query: QueryTask, asked: JoinHandle<Result<QueryResult>>) {
    assert_eq!(query.query_type, "state");
    let result = payloads("answer");
    let answer = QueryResult::Completed { result };
    query.response_tx.send(answer.clone()).unwrap();
    assert_eq!(asked.await.unwrap().unwrap(), answer);
}

#[tokio::test(start_paused = true)]
async fn a_query_goes_to_a_worker_at_once_if_none_has_a_task() {
    let server = Server::new();
    server.begin_and_wait().await;
    let asked = server.ask().await;
    assert!(!server.waits_in_the_buffer());
    answered(query_of(server.poll().await), asked).await;
}

#[tokio::test(start_paused = true)]
async fn a_query_waits_while_a_worker_has_a_task() {
    let server = Server::new();
    server.begin().await;
    server.task().await;
    let asked = server.ask().await;
    assert!(server.waits_in_the_buffer());
    server.complete(Vec::new()).await;
    assert!(!server.waits_in_the_buffer());
    answered(query_of(server.poll().await), asked).await;
}

// A worker can answer the query with its task. If the server fails the task, it has thrown away the
// run with its queries by then, and finds none that the answer is for. The client asks again
// (`failWorkflowTask`, `respondworkflowtaskcompleted/api.go:515, 768, 1114-1127`,
// `workflow/context.go:145-151`, `workflow/query_registry.go:154-165 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_worker_answers_a_query_together_with_its_task_unless_that_fails() {
    for (fails, answers_it) in [(false, true), (true, true), (true, false)] {
        let server = Server::new();
        server.begin().await;
        server.task().await;
        let asked = server.ask().await;
        let waiting = server.queries.snapshot(run_key(WORKFLOW, RUN));
        let result = payloads("with the task");
        let answer = QueryResult::Completed { result };
        let answers = [(waiting[0].query_id.clone(), answer.clone())];
        let answers = answers.into_iter().filter(|_| answers_it).collect();
        let timer_id = "never-started".into();
        let commands = match fails {
            true => vec![WorkflowCommand::CancelTimer { timer_id }],
            false => Vec::new(),
        };
        let completion = server.completion(commands).await;
        let completed = server
            .complete_workflow_task(completion, CompletionDeployment::None, None, answers)
            .await;
        assert_eq!(completed.is_err(), fails);
        // A query that nobody answers would wait longer.
        let told = timeout(Duration::from_secs(1), asked).await;
        let told = told.unwrap_or_else(|_| panic!("answers it: {answers_it}"));
        match told.unwrap() {
            Ok(got) => assert_eq!((got, fails), (answer, false)),
            Err(error) => assert!(fails && error.is::<BufferedQueryCleared>(), "{error:?}"),
        }
        assert!(!server.waits_in_the_buffer());
    }
}

/// Let the others go on, and come again before whatever they wake.
async fn step() {
    let mut has_been = false;
    let come_again = std::future::poll_fn(|cx| {
        if std::mem::replace(&mut has_been, true) {
            return Poll::Ready(());
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    });
    come_again.await;
}

// Everybody can read the failure as soon as it is durable. Who asks after that asks about the next
// attempt, because v1.32.0 has begun a new buffer by then (`queryworkflow/api.go:185-204`,
// `respondworkflowtaskcompleted/api.go:1114-1131 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_query_that_comes_after_a_failure_waits_for_the_next_attempt() {
    for older_waits in [false, true] {
        a_query_after_a_failure(older_waits).await;
    }
}

/// `older_waits`: another query has the only place in the buffer until the task fails.
async fn a_query_after_a_failure(older_waits: bool) {
    let server = Server::new();
    server.begin().await;
    server.task().await;
    let mut older = None;
    if older_waits {
        older = Some(server.ask().await);
    }
    let _update = server.updates("u1").await;
    let timer_id = "never-started".into();
    let commands = vec![WorkflowCommand::CancelTimer { timer_id }];
    let completion = server.completion(commands).await;
    let fast = server.fast.clone();
    let newer = tokio::spawn(async move {
        let run = run_key(WORKFLOW, RUN);
        let mut steps = 0;
        while fast.load_run(run).await?.unwrap().0.workflow_task_attempt == 1 {
            steps += 1;
            assert!(steps < 10_000, "the task never fails");
            step().await;
        }
        // The call that has failed the task hasn't gone on yet.
        assert!(fast.updates.info(run, "u1").is_some());
        query(fast).await
    });
    server.answer(completion).await.unwrap_err();
    if let Some(older) = older {
        let error = older.await.unwrap().unwrap_err();
        assert!(error.is::<BufferedQueryCleared>(), "{error:?}");
    }
    soon("the newer query", || server.waits_in_the_buffer()).await;
    assert!(!newer.is_finished(), "{older_waits}");

    server.task().await;
    let run = run_key(WORKFLOW, RUN);
    let [waiting] = &server.queries.snapshot(run)[..] else {
        panic!("one waits");
    };
    let result = payloads("with the next task");
    let answer = QueryResult::Completed { result };
    let answers = QueryAnswers::from_iter([(waiting.query_id.clone(), answer.clone())]);
    let completion = server.completion(Vec::new()).await;
    server
        .complete_workflow_task(completion, CompletionDeployment::None, None, answers)
        .await
        .unwrap();
    assert_eq!(newer.await.unwrap().unwrap(), answer);
}

#[tokio::test(start_paused = true)]
async fn the_query_of_a_sticky_run_goes_to_its_worker() {
    let server = Server::new();
    server.begin().await;
    server.task().await;
    server.sticky_worker_polls().await;
    server.complete_sticky(Duration::from_secs(10)).await;
    let asked = server.ask().await;
    let query = query_of(server.poll_at(STICKY, Duration::from_secs(5)).await);
    // So the edge sends no history with it.
    assert_eq!(query.sticky_preferred, Some(worker()));
    answered(query, asked).await;
    assert!(server.is_sticky().await);
}

// `queryworkflow/api.go:349-394 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn a_query_that_the_sticky_worker_leaves_goes_to_the_normal_queue() {
    for polls in [true, false] {
        let server = Server::new();
        server.begin().await;
        server.task().await;
        if polls {
            server.sticky_worker_polls().await;
        }
        server.complete_sticky(Duration::from_secs(1)).await;
        let began = Instant::now();
        let asked = server.ask().await;
        let query = query_of(server.poll().await);
        assert_eq!(began.elapsed() >= Duration::from_secs(1), polls);
        assert_eq!(query.sticky_preferred, None);
        answered(query, asked).await;
        assert!(!server.is_sticky().await);
    }
}

// `context.Clear`, `workflow/context.go:145-157 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn a_run_that_times_out_lets_its_query_go() {
    let server = Server::new();
    let start = StartRequest {
        workflow_run_timeout: Some(time::Duration::seconds(1)),
        ..server.start_request()
    };
    server.send(start).await.unwrap();
    server.task().await;
    let began = Instant::now();
    let asked = server.ask().await;
    assert!(server.waits_in_the_buffer());
    asked.await.unwrap().unwrap_err();
    assert!(began.elapsed() < Duration::from_secs(2));
    assert_eq!(server.status().await, ExecutionStatus::TimedOut);
}

// `queryworkflow/api.go:88-183`, `pri_matcher.go:452-479 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn a_query_that_no_worker_can_answer_says_why() {
    let server = Server::new();
    server.begin_and_wait().await;
    // The worker's last poll is long ago.
    tokio::time::advance(Duration::from_secs(600)).await;
    let error = server.ask().await.await.unwrap().unwrap_err();
    assert!(error.is::<NoRecentQueryPoller>(), "{error:?}");

    let server = Server::new();
    server.begin().await;
    let run = run_key(WORKFLOW, RUN);
    let terminate = server.terminate_request("terminate");
    server.terminate(run, terminate).await.unwrap();
    let error = server.ask().await.await.unwrap().unwrap_err();
    assert!(error.is::<WorkflowNotReady>(), "{error:?}");
}

// The queries of a client that asks again and again would pile up with all that was sent with them.
#[tokio::test(start_paused = true)]
async fn a_query_that_no_worker_takes_leaves_nothing_behind() {
    let server = Server::new();
    server.begin_and_wait().await;
    // The worker polls once, and not again.
    assert!(server.poll().await.is_none());
    let error = server.ask().await.await.unwrap().unwrap_err();
    assert!(error.is::<QueryTimedOut>(), "{error:?}");
    assert_eq!(server.matching.holds(), [0, 0]);

    let asked = server.ask().await;
    assert_eq!(server.matching.holds(), [0, 1]);
    asked.abort();
    assert!(asked.await.unwrap_err().is_cancelled());
    turns().await;
    assert_eq!(server.matching.holds(), [0, 0]);

    tokio::time::advance(Duration::from_secs(600)).await;
    let error = server.ask().await.await.unwrap().unwrap_err();
    assert!(error.is::<NoRecentQueryPoller>(), "{error:?}");
    assert_eq!(server.matching.holds(), [0, 0]);
}

// A query only reads, and what it reads is in memory.
#[tokio::test(start_paused = true)]
async fn a_query_is_answered_while_the_store_takes_nothing() {
    let server = Server::new();
    server.begin_and_wait().await;
    server.down.store(true, Ordering::Relaxed);
    let signal = signal_request("nudge", server.now());
    let fast = server.fast.clone();
    let signal = tokio::spawn(async move { fast.signal(run_key(WORKFLOW, RUN), signal).await });
    let asked = server.ask().await;
    answered(query_of(server.poll().await), asked).await;
    assert!(!signal.is_finished());
    server.down.store(false, Ordering::Relaxed);
    signal.await.unwrap().unwrap();
    server.task().await;
    server.complete(vec![complete_workflow()]).await;
}
