//! What it costs that a workflow isn't in memory any more, and what is left of it there.

use tokio::task::JoinSet;

use super::{
    queries::{answered, query_of},
    *,
};
use crate::testing::{
    visibility_is_written,
    workflows::{complete_workflow, start_request},
};

impl Server {
    /// How often it has read the row of a workflow ID, and how often a run.
    fn has_read(&self) -> [usize; 2] {
        [0, 1].map(|row| self.reads[row].load(Ordering::Relaxed))
    }

    /// Start `run` of [`WORKFLOW`], also after another one.
    async fn begins_again(&self, run: u128) {
        let start = StartRequest {
            request: request(&format!("start-{run}"), self.now()),
            ..start_request(WORKFLOW, run, self.now())
        };
        self.send(start).await.unwrap();
    }
}

// This is what nearly every workflow does. The one read is there because the ID could have had a
// run that memory doesn't know.
#[tokio::test(start_paused = true)]
async fn a_short_workflow_costs_one_read_of_its_id_row() {
    let server = Server::of(SHORT);
    server.begin_an_activity().await;
    let token = server.activity_task().await.unwrap().token;
    server
        .finish(Attempt::Token(token), "worker")
        .await
        .unwrap();
    server.task().await;
    server.complete(vec![complete_workflow()]).await;
    assert_eq!(server.has_read(), [1, 0]);
    // Another workflow begins with this.
    server
        .forgets(log_of(WORKFLOW), run_key(WORKFLOW, RUN))
        .await;
    assert_eq!(server.has_read(), [2, 0]);

    // Somebody asks for its result once more, and then its ID is used again.
    assert_eq!(server.status().await, ExecutionStatus::Completed);
    assert_eq!(server.has_read(), [2, 1]);
    server
        .forgets(log_of(WORKFLOW), run_key(WORKFLOW, RUN))
        .await;
    assert_eq!(server.has_read(), [3, 1]);
    server.begins_again(9).await;
    assert_eq!(server.has_read(), [4, 2]);
}

// One has the lock of the ID, and the other waits for it. The store has no answer, first for the row
// of the ID, and then for the run that the row names.
#[tokio::test(start_paused = true)]
async fn starts_that_wait_for_each_other_wait_no_longer_than_one() {
    for row in [0, 1] {
        let server = Server::of(SHORT);
        let run = run_key(WORKFLOW, RUN);
        server.begin().await;
        server.terminates(run).await;
        server.forgets(log_of(WORKFLOW), run).await;
        server.silent[row].store(true, Ordering::Relaxed);
        let sent = server.logs().sent(log_of(WORKFLOW));
        let began = Instant::now();
        let starts = [8, 9].map(|run| {
            let (fast, start) = (
                server.fast.clone(),
                start_request(WORKFLOW, run, server.now()),
            );
            tokio::spawn(async move {
                let started = fast.start(start, None, None).await;
                (started.map(drop), began.elapsed())
            })
        });
        for start in starts {
            let (started, waited) = start.await.unwrap();
            let error = started.unwrap_err();
            let status = error.downcast_ref::<tonic::Status>().unwrap();
            assert_eq!(status.code(), tonic::Code::Unavailable, "{status:?}");
            assert_eq!(waited, PATIENCE);
        }
        assert_eq!(server.logs().sent(log_of(WORKFLOW)), sent);
        server.silent[row].store(false, Ordering::Relaxed);
        server.begins_again(10).await;
        assert_eq!(began.elapsed(), PATIENCE);
    }
}

// The worker needs the history for the answer, so the run has to come back for it.
#[tokio::test(start_paused = true)]
async fn a_workflow_that_only_the_store_has_answers_queries() {
    let server = Server::of(SHORT);
    let run = run_key(WORKFLOW, RUN);
    server.begin().await;
    server.task().await;
    server.complete(vec![complete_workflow()]).await;
    let mut queries = Vec::new();
    for forgets in [false, true] {
        if forgets {
            server.forgets(log_of(WORKFLOW), run).await;
        }
        let before = server.has_read()[1];
        let asked = server.ask().await;
        let query = query_of(server.poll().await);
        assert_eq!(server.has_read()[1] - before, usize::from(forgets));
        let history = server.history(run, 0, usize::MAX).await.unwrap();
        let queue = query.queue.clone();
        queries.push((query.run_key, queue, query.required_barrier, history));
        answered(query, asked).await;
    }
    assert_eq!(queries[0], queries[1]);
}

// Each caller has the run that he asks for in memory until he has his answer. So the calls that are
// under way are the limit, and not how many runs the ID has had.
#[tokio::test(start_paused = true)]
async fn runs_in_quick_succession_stay_no_longer_than_somebody_asks_for_them() {
    const RUNS: u128 = 30;
    let server = Server::of(SHORT);
    let log = log_of(WORKFLOW);
    let in_memory = || server.logs().residents().table(log).runs().count();
    for run in RUN..RUN + RUNS {
        server.begins_again(run).await;
        server.terminates(run_key(WORKFLOW, run)).await;
        let mut callers = JoinSet::new();
        for earlier in RUN..=run {
            let fast = server.fast.clone();
            callers.spawn(async move {
                let found = fast.load_run(run_key(WORKFLOW, earlier)).await;
                found.unwrap().unwrap().0.status
            });
        }
        let found = callers.join_all().await;
        assert!(found.iter().all(|it| *it == ExecutionStatus::Terminated));
        visibility_is_written(server.logs()).await;
        // The last one is stored among the finished runs only with the next change of its log.
        assert_eq!(in_memory(), 1);
    }
}
