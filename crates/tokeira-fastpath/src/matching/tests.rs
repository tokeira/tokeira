use std::{collections::BTreeSet, pin::pin, sync::atomic::Ordering, task::Poll};

use tokeira_runtime::{
    DEFAULT_PRIORITY_KEY, QueryResult,
    poller_scaling::{SCALING_BACKLOG_AGE, SCALING_WAIT_TIME},
    scope_poll_match,
};
use tokeira_types::{Payloads, TaskQueueName, Uuid, WorkerTaskClass, WorkerTaskOrigin};
use tokio::sync::oneshot;

use super::*;

impl Matching {
    /// Queue a task of a run that never changes.
    fn add(&self, id: &QueueId, entry: Entry) {
        self.push(id, RunKey(Uuid::nil()), entry, None);
    }

    /// How many tasks and queries all queues together have in memory, also those that no poll
    /// would get.
    pub(crate) fn holds(&self) -> [usize; 2] {
        let queues = self.queues.lock().unwrap();
        let queues = || queues.by_id.values();
        [
            queues()
                .map(|it| it.entries.lock().unwrap().all().count())
                .sum(),
            queues().map(|it| it.queries.lock().unwrap().len()).sum(),
        ]
    }

    /// Each task in a queue is known as one of its run, and nothing else is.
    fn agrees(&self) {
        let queues = self.queues.lock().unwrap();
        let places = |queue: &Arc<Queue>| {
            let entries = queue.entries.lock().unwrap();
            Vec::from_iter(entries.all().map(|queued| queued.place))
        };
        let queued: BTreeSet<Place> = queues.by_id.values().flat_map(places).collect();
        let offers = self.offers.lock().unwrap();
        let known: BTreeSet<Place> = offers
            .values()
            .flat_map(|of_run| of_run.keys().copied())
            .collect();
        assert!(queued == known, "{} and {}", queued.len(), known.len());
        assert!(offers.values().all(|of_run| !of_run.is_empty()));
    }
}

/// How many tasks queue `id` holds, and the oldest one's age.
fn backlog(matching: &Matching, id: &QueueId) -> (usize, Duration) {
    matching
        .stats(id, false)
        .values()
        .fold((0, Duration::ZERO), |(count, oldest), band| {
            (count + band.count, oldest.max(band.oldest_age))
        })
}

fn queue_id() -> QueueId {
    (NamespaceId::new(), "scaling".to_owned(), TaskKind::Workflow)
}

fn entry(n: u64) -> Entry {
    Entry::Workflow {
        key: ExecutionKey::new("namespace", format!("workflow-{n}"), "run"),
        logical_seq: n,
        sticky: false,
    }
}

fn within(wait: Duration) -> Option<tokio::time::Instant> {
    Some(tokio::time::Instant::now() + wait)
}

fn far() -> Option<tokio::time::Instant> {
    within(Duration::from_secs(60))
}

async fn polls_waiting(matching: &Matching, id: &QueueId, polls: usize) {
    while matching.queue(id).waiting.load(Ordering::Relaxed) < polls {
        tokio::task::yield_now().await;
    }
}

/// Take from queue `id` as a poll does, returning the match it recorded.
async fn take(matching: &Matching, id: &QueueId) -> PollMatch {
    let (popped, matched) = scope_poll_match(None, matching.pop(id, far())).await;
    assert!(popped.is_some(), "expected a take");
    matched.expect("a take records its match")
}

// A poll that waited a second or more is told to drop a poller.
#[tokio::test(start_paused = true)]
async fn a_poll_that_waited_a_second_drops_a_poller() {
    let matching = Matching::default();
    let id = queue_id();
    let poll_started = tokio::time::Instant::now();
    tokio::time::advance(SCALING_WAIT_TIME).await;
    matching.add(&id, entry(1));
    let matched = take(&matching, &id).await;
    assert_eq!(
        matching.scaling_decision(&id, &matched, poll_started, 1),
        Some(-1)
    );
}

// v1.32.0 hands a task to a poll already waiting, and such a task is never
// backlog; with balanced rates, the poll gets no decision.
#[tokio::test(start_paused = true)]
async fn a_task_handed_to_a_waiting_poll_is_not_backlog() {
    let matching = Arc::new(Matching::default());
    let id = queue_id();
    let poll_started = tokio::time::Instant::now();
    let (m, i) = (Arc::clone(&matching), id.clone());
    let poll = tokio::spawn(async move {
        let (popped, matched) = scope_poll_match(None, m.pop(&i, far())).await;
        let starting = match popped {
            Some(Popped::Task(_, starting)) => starting.is_some(),
            other => panic!("expected a task, got {other:?}"),
        };
        let matched = matched.expect("a take records its match");
        (
            starting,
            matched,
            m.scaling_decision(&i, &matched, poll_started, 1),
        )
    });
    polls_waiting(&matching, &id, 1).await;
    tokio::time::advance(Duration::from_millis(10)).await;
    matching.add(&id, entry(1));
    assert_eq!(backlog(&matching, &id).0, 0);
    let (starting, matched, decision) = poll.await.expect("poll task failed");
    assert!(!starting);
    assert_eq!(matched.backlog, MatchBacklog::default());
    assert_eq!(decision, None);
}

// A task no poll was waiting for is backlog until its start ends, and the
// poll that took it still counts it when it is decided, as v1.32.0's match
// does.
#[tokio::test(start_paused = true)]
async fn a_backlog_task_counts_until_its_start_ends() {
    let matching = Matching::default();
    let id = queue_id();
    let poll_started = tokio::time::Instant::now();
    matching.add(&id, entry(1));
    tokio::time::advance(SCALING_BACKLOG_AGE + Duration::from_millis(50)).await;
    let (popped, matched) = scope_poll_match(None, matching.pop(&id, far())).await;
    let starting = match popped {
        Some(Popped::Task(_, starting)) => starting,
        other => panic!("expected a task, got {other:?}"),
    };
    assert!(starting.is_some());
    let (count, oldest_age) = backlog(&matching, &id);
    drop(starting);
    assert_eq!(count, 1);
    assert!(oldest_age > SCALING_BACKLOG_AGE);
    assert_eq!(backlog(&matching, &id).0, 0);
    let matched = matched.expect("a take records its match");
    // One task added and one taken: the aged task alone adds the poller.
    assert_eq!(
        matching.scaling_decision(&id, &matched, poll_started, 1),
        Some(1)
    );
}

// Tasks added more than 1.2 times as fast as they are dispatched add a
// poller, however young the backlog. That holds for a worker's sticky queue
// too, which has one partition and so sees all of its work
// (`physical_task_queue_manager.go:922-934` @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn tasks_added_faster_than_dispatched_add_a_poller() {
    let matching = Matching::default();
    let id = queue_id();
    for n in 0..3 {
        matching.add(&id, entry(n));
    }
    tokio::time::advance(Duration::from_millis(10)).await;
    let poll_started = tokio::time::Instant::now();
    let matched = take(&matching, &id).await;
    assert_eq!(
        matching.scaling_decision(&id, &matched, poll_started, 1),
        Some(1)
    );
}

// The limiter grants ten decisions a second at one poller, a decision
// costs less as pollers rise, and a long wait is never limited.
#[tokio::test(start_paused = true)]
async fn the_limiter_spaces_decisions_by_pollers() {
    let matching = Matching::default();
    let id = queue_id();
    for n in 0..24 {
        matching.add(&id, entry(n));
    }
    tokio::time::advance(SCALING_BACKLOG_AGE * 2).await;
    let decide = async |pollers: usize, poll_started: tokio::time::Instant| {
        let matched = take(&matching, &id).await;
        matching.scaling_decision(&id, &matched, poll_started, pollers)
    };
    let now = tokio::time::Instant::now;
    let mut decisions = Vec::new();
    for _ in 0..11 {
        decisions.push(decide(1, now()).await);
    }
    decisions.push(decide(1, now() - SCALING_WAIT_TIME).await);
    // 155 ms refills 1.55 decisions at one poller: one, then none; the rest
    // pays for five at ten pollers.
    tokio::time::advance(Duration::from_millis(155)).await;
    decisions.push(decide(1, now()).await);
    decisions.push(decide(1, now()).await);
    for _ in 0..6 {
        decisions.push(decide(10, now()).await);
    }
    let mut expected = vec![Some(1); 10];
    expected.extend([None, Some(-1), Some(1), None]);
    expected.extend([Some(1); 5]);
    expected.push(None);
    assert_eq!(decisions, expected);
}

// v1.32.0 times each try afresh, so the wait a poll spent before taking a
// stale task does not count.
#[tokio::test(start_paused = true)]
async fn a_stale_task_restarts_the_wait() {
    let matching = Matching::default();
    let id = queue_id();
    let poll_started = tokio::time::Instant::now();
    tokio::time::advance(Duration::from_millis(900)).await;
    matching.add(&id, entry(1));
    matching.add(&id, entry(2));
    let ((), matched) = scope_poll_match(None, async {
        matching.pop(&id, far()).await;
        tokio::time::advance(Duration::from_millis(150)).await;
        matching.pop(&id, far()).await;
    })
    .await;
    let matched = matched.expect("a take records its match");
    assert_eq!(
        matching.scaling_decision(&id, &matched, poll_started, 1),
        None
    );
}

// A poll that takes nothing records no match, so it has nothing to decide.
#[tokio::test(start_paused = true)]
async fn a_poll_that_takes_nothing_records_no_match() {
    let matching = Matching::default();
    let id = queue_id();
    let soon = within(Duration::from_millis(10));
    let (popped, matched) = scope_poll_match(None, matching.pop(&id, soon)).await;
    assert!(popped.is_none());
    assert!(matched.is_none());
}

// A poll that leaves before taking the task it was woken for leaves it
// unmatched, so it is backlog, as v1.32.0 would have written it.
#[tokio::test(start_paused = true)]
async fn a_poll_that_leaves_puts_its_task_in_the_backlog() {
    let matching = Arc::new(Matching::default());
    let id = queue_id();
    let (m, i) = (Arc::clone(&matching), id.clone());
    let poll = tokio::spawn(async move {
        m.pop(&i, far()).await;
    });
    polls_waiting(&matching, &id, 1).await;
    matching.add(&id, entry(1));
    assert_eq!(backlog(&matching, &id).0, 0);
    poll.abort();
    assert!(poll.await.is_err_and(|error| error.is_cancelled()));
    assert_eq!(backlog(&matching, &id).0, 1);
}

// A task put back after a failed start is backlog, even one that was
// handed to a waiting poll, and keeps its age.
#[tokio::test(start_paused = true)]
async fn a_failed_start_puts_the_task_back_as_backlog() {
    let matching = Arc::new(Matching::default());
    let id = queue_id();
    let (m, i) = (Arc::clone(&matching), id.clone());
    let poll = tokio::spawn(async move {
        let queued = match m.pop(&i, far()).await {
            Some(Popped::Task(queued, None)) => queued,
            other => panic!("expected a task handed over, got {other:?}"),
        };
        tokio::time::advance(Duration::from_millis(300)).await;
        m.unpop(&i, *queued);
    });
    polls_waiting(&matching, &id, 1).await;
    matching.add(&id, entry(1));
    poll.await.expect("poll task failed");
    assert_eq!(backlog(&matching, &id), (1, Duration::from_millis(300)));
}

// A queue's rates count what was added and what polls took.
#[tokio::test(start_paused = true)]
async fn rates_count_adds_and_takes() {
    let matching = Matching::default();
    let id = queue_id();
    assert!(matching.stats(&id, true).is_empty());
    for n in 0..3 {
        matching.add(&id, entry(n));
    }
    take(&matching, &id).await;
    tokio::time::advance(Duration::from_millis(100)).await;
    let band = &matching.stats(&id, true)[&DEFAULT_PRIORITY_KEY];
    assert!(band.add_rate > band.dispatch_rate);
    assert!(band.dispatch_rate > 0.0);
}

// Queues that nobody uses any more go when others are made, and no task that somebody still
// needs goes with them.
#[tokio::test(start_paused = true)]
async fn idle_queues_go_once_there_are_many() {
    let matching = Arc::new(Matching::default());
    let namespace = NamespaceId::new();
    let queue = |name: String| (namespace, name, TaskKind::Workflow);
    let id = |n: usize| queue(format!("sticky-{n}"));
    for n in 0..FEW_QUEUES - 2 {
        let soon = within(Duration::from_millis(1));
        assert!(matching.pop(&id(n), soon).await.is_none());
    }
    let sticky = Entry::Workflow {
        key: ExecutionKey::new("namespace", "sticky", "run"),
        logical_seq: 1,
        sticky: true,
    };
    matching.add(&id(0), sticky);
    let (has_a_task, is_polled) = (queue("has-a-task".into()), queue("is-polled".into()));
    matching.add(&has_a_task, entry(1));
    let (m, i) = (Arc::clone(&matching), is_polled.clone());
    let poll = tokio::spawn(async move { m.pop(&i, within(3 * IDLE)).await.is_some() });
    polls_waiting(&matching, &is_polled, 1).await;
    let count = || matching.queues.lock().unwrap().by_id.len();
    assert_eq!(count(), FEW_QUEUES);

    tokio::time::advance(IDLE - Duration::from_secs(1)).await;
    matching.add(&queue("too-early".into()), entry(2));
    assert_eq!(count(), FEW_QUEUES + 1);
    tokio::time::advance(Duration::from_secs(2)).await;
    for n in 0..FEW_QUEUES {
        matching.add(&queue(format!("new-{n}")), entry(3));
    }
    // Once there were twice as many as the look before had left, only those went that were idle.
    assert_eq!(count(), FEW_QUEUES + 3);
    take(&matching, &has_a_task).await;
    matching.add(&is_polled, entry(4));
    assert!(poll.await.unwrap());
}

// A worker that shuts down has its sticky queue unloaded, and it chose the name itself. A task of
// a run that isn't sticky has no deadline that would bring it again.
#[tokio::test(start_paused = true)]
async fn a_queue_with_a_task_that_nothing_brings_again_is_not_unloaded() {
    let (matching, id) = (Matching::default(), queue_id());
    matching.add(&id, entry(1));
    matching.unload(&id);
    let Some(Popped::Task(queued, starting)) = matching.pop(&id, None).await else {
        panic!("the task has gone with the queue");
    };
    let aside = matching.put_aside(&id, *queued);
    drop(starting);
    matching.unload(&id);
    assert_eq!(backlog(&matching, &id).0, 1);
    aside.ends();
    matching.agrees();
    let taken = matching.pop(&id, None).await;
    assert!(matches!(taken, Some(Popped::Task(..))));
    drop(taken);

    let sticky = Entry::Workflow {
        key: ExecutionKey::new("namespace", "sticky", "run"),
        logical_seq: 1,
        sticky: true,
    };
    matching.add(&id, sticky);
    matching.unload(&id);
    assert_eq!(matching.holds(), [0, 0]);
}

// The end of a poll's wait and something for it come at once. v1.32.0 leaves a second at that
// moment to answer the worker, and starts nothing any more (`returnEmptyTaskTimeBudget`,
// `matching_engine.go:3049 @ v1.32.0`). So the next poll gets it.
#[tokio::test(start_paused = true)]
async fn a_poll_takes_nothing_that_comes_after_its_time() {
    let matching = Matching::default();
    let id = queue_id();
    for query in [false, true] {
        let mut late = pin!(matching.pop(&id, within(Duration::from_secs(1))));
        let mut next = pin!(matching.pop(&id, far()));
        std::future::poll_fn(|cx| {
            assert!(late.as_mut().poll(cx).is_pending());
            assert!(next.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        // Nobody has polled the two meanwhile, as on a busy server.
        tokio::time::advance(Duration::from_millis(1_100)).await;
        let (task, _reply) = a_query();
        let _asked = query.then(|| matching.push_query(&id, task));
        if !query {
            matching.add(&id, entry(1));
        }
        assert!(late.await.is_none());
        assert!(next.await.is_some());
    }
}

// An older one comes back just as the poll is to take the newer one. So nobody takes that, and it
// waits in the backlog from then on.
#[tokio::test(start_paused = true)]
async fn what_an_earlier_server_had_comes_first_and_the_rest_is_backlog() {
    let matching = Arc::new(Matching::default());
    let id = queue_id();
    let (m, i) = (Arc::clone(&matching), id.clone());
    let poll = tokio::spawn(async move { m.pop(&i, far()).await });
    polls_waiting(&matching, &id, 1).await;
    let second = Duration::from_secs(1);
    let now = tokio::time::Instant::now();
    matching.add(&id, entry(1));
    assert_eq!(backlog(&matching, &id).0, 0);
    // The clock of that server was ahead, so the later one of the two has a time to come.
    for (n, added) in [(3, now + 2 * second), (2, now - second)] {
        matching.push(&id, RunKey(Uuid::nil()), entry(n), Some(added));
    }
    assert_eq!(backlog(&matching, &id), (2, second));
    let mut order = vec![poll.await.unwrap()];
    assert_eq!(backlog(&matching, &id).0, 3);
    order.push(matching.pop(&id, far()).await);
    order.push(matching.pop(&id, far()).await);
    let order = order.iter().map(|popped| match popped {
        Some(Popped::Task(queued, starting)) => {
            assert!(starting.is_some());
            match queued.entry {
                Entry::Workflow { logical_seq, .. } => logical_seq,
                Entry::Activity { .. } => unreachable!(),
            }
        }
        other => panic!("expected a task, got {other:?}"),
    });
    assert_eq!(Vec::from_iter(order), [2, 3, 1]);
    // Of the three only one was added here.
    tokio::time::advance(Duration::from_millis(100)).await;
    let band = &matching.stats(&id, true)[&DEFAULT_PRIORITY_KEY];
    assert!(0.0 < band.add_rate && band.add_rate < band.dispatch_rate);
}

// Each change of a run takes out the tasks that it doesn't need any more, and all polls and all
// other runs wait for that.
#[tokio::test]
async fn the_tasks_of_a_run_leave_without_a_look_at_each_for_each() {
    let matching = Matching::default();
    let [id, others] = [queue_id(), queue_id()];
    let run = RunKey(Uuid::from_u128(1));
    for n in 0..50_000 {
        matching.push(&id, run, entry(n), None);
    }
    matching.push(&others, run, entry(1), None);
    let began = std::time::Instant::now();
    matching.keep(
        run,
        || (),
        |(), entry| matches!(entry, Entry::Workflow { logical_seq, .. } if *logical_seq == 1),
    );
    assert!(began.elapsed() < Duration::from_secs(5));
    assert_eq!(matching.holds(), [2, 0]);
    matching.agrees();
    matching.keep(run, || (), |(), _| false);
    assert_eq!(matching.holds(), [0, 0]);
    matching.agrees();
}

// Polls take tasks of a run and put them back while the run's changes take them out.
#[test]
fn a_run_knows_where_its_tasks_are_whatever_comes_at_once() {
    let matching = Matching::default();
    let id = queue_id();
    let run = RunKey(Uuid::from_u128(1));
    let runs = || {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
    };
    std::thread::scope(|threads| {
        threads.spawn(|| {
            for n in 0..20_000 {
                matching.push(&id, run, entry(n), None);
            }
        });
        threads.spawn(|| {
            runs().block_on(async {
                for n in 0..20_000 {
                    let taken = matching.pop(&id, None).await;
                    let Some(Popped::Task(queued, _)) = taken else {
                        continue;
                    };
                    match n % 4 {
                        0 => matching.unpop(&id, *queued),
                        1 => matching.put_aside(&id, *queued).ends(),
                        2 => drop(matching.put_aside(&id, *queued)),
                        _ => {}
                    }
                }
            });
        });
        for n in 0..200 {
            let odd = |(): &(), entry: &Entry| matches!(entry, Entry::Workflow { logical_seq, .. } if logical_seq % 200 > n);
            matching.keep(run, || (), odd);
        }
    });
    matching.agrees();
    matching.keep(run, || (), |(), _| false);
    assert_eq!(matching.holds(), [0, 0]);
    matching.agrees();
}

/// A query for nobody, and what its client waits for.
fn a_query() -> (QueryTask, oneshot::Receiver<QueryResult>) {
    let queue = QueueKey {
        namespace_id: NamespaceId(Uuid::nil()),
        task_queue: TaskQueueName("queries".into()),
        task_kind: TaskKind::Workflow,
        build_id: None,
        deployment: None,
    };
    let (name, class) = (queue.task_queue.clone(), WorkerTaskClass::Query);
    let (response_tx, reply) = oneshot::channel();
    let task = QueryTask {
        priority_key: DEFAULT_PRIORITY_KEY,
        run_key: RunKey(Uuid::nil()),
        required_barrier: 0,
        query_type: "state".into(),
        query_args: Payloads::default(),
        origin: WorkerTaskOrigin::from_queue_key(&queue, name, class),
        queue,
        sticky_preferred: None,
        sticky_queue: None,
        deadline: OffsetDateTime::now_utc() + time::Duration::hours(1),
        claim: None,
        response_tx,
    };
    (task, reply)
}
