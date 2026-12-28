//! The pace that a node's batches share while the node is overloaded.

use tokeira_runtime::{
    StartLimit,
    admission::{Decision, SignalReading},
};

use super::*;

/// A limit that is set, in mode `on` or `shadow`.
fn overloaded(refuse: bool) -> Arc<StartLimit> {
    let limit = Arc::new(StartLimit::new(refuse));
    limit.refuse_every_start_for_test();
    limit
}

/// The attempts that `seen` holds in the second that begins `after` the first one.
fn in_the_second(seen: &Observed, began: Instant, after: u64) -> usize {
    let from = began + Duration::from_secs(after);
    let began = seen.began.borrow();
    began
        .iter()
        .filter(|at| (from..from + Duration::from_secs(1)).contains(at))
        .count()
}

/// Two batches share 50 attempts a second while the node is overloaded, and have 50
/// each again as soon as it isn't.
#[tokio::test(start_paused = true)]
async fn batches_share_one_pace_until_the_node_recovers() {
    let limit = overloaded(true);
    let node = Arc::new(NodePace::new(Some(limit.clone())));
    let ((first, _a), (second, _b)) = (batch_on(&node), batch_on(&node));
    let (one, two) = (Observed::default(), Observed::default());
    let began = Instant::now();
    let recover = async {
        tokio::time::sleep(Duration::from_millis(3_999)).await;
        limit.open_for_test();
    };
    tokio::join!(
        send(first, 200, Duration::ZERO, one.clone()),
        send(second, 200, Duration::ZERO, two.clone()),
        recover,
    );
    for second in 0..4 {
        let (a, b) = (
            in_the_second(&one, began, second),
            in_the_second(&two, began, second),
        );
        // The first batch also had the turn before the second one asked for any.
        assert_eq!(a + b, 50, "in second {second}");
        assert!(a.abs_diff(b) <= 2, "{a} and {b} in second {second}");
    }
    assert_eq!(in_the_second(&one, began, 4), 50);
    assert_eq!(in_the_second(&two, began, 4), 50);
}

/// Batches can overload a node on which no client starts anything. No start limit
/// is set there, and they share one pace all the same.
#[tokio::test(start_paused = true)]
async fn batches_that_overload_a_node_without_starts_share_one_pace() {
    let limit = Arc::new(StartLimit::new(true));
    let slow_commits = [SignalReading {
        signal: "commit_time",
        value: Some(2.0),
        target: Some(1.5),
    }];
    for _ in 0..5 {
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_ne!(limit.tick(&slow_commits), Decision::Set);
    }
    assert_eq!(limit.limit(), None);
    let node = Arc::new(NodePace::new(Some(limit)));
    let ((first, _a), (second, _b)) = (batch_on(&node), batch_on(&node));
    let began = Instant::now();
    tokio::join!(
        send(first, 100, Duration::ZERO, Observed::default()),
        send(second, 100, Duration::ZERO, Observed::default()),
    );
    assert_eq!(began.elapsed().as_millis().div_ceil(1000), 4);
}

/// A batch alone on its node has the same pace either way.
#[tokio::test(start_paused = true)]
async fn one_batch_keeps_its_pace_on_an_overloaded_node() {
    for limit in [None, Some(overloaded(true))] {
        let (pace, _ended) = batch_on(&Arc::new(NodePace::new(limit)));
        let began = Instant::now();
        send(pace, 101, Duration::ZERO, Observed::default()).await;
        assert_eq!(began.elapsed(), Duration::from_secs(2));
    }
}

/// Mode `shadow` sets a limit that refuses nothing. Batches share their pace by it. In
/// mode `off` there is no limit, so they never do.
#[tokio::test(start_paused = true)]
async fn a_limit_in_shadow_mode_shares_the_pace_and_no_limit_does_not() {
    for (limit, expected) in [(Some(overloaded(false)), 4), (None, 2)] {
        let node = Arc::new(NodePace::new(limit));
        let ((first, _a), (second, _b)) = (batch_on(&node), batch_on(&node));
        let began = Instant::now();
        tokio::join!(
            send(first, 100, Duration::ZERO, Observed::default()),
            send(second, 100, Duration::ZERO, Observed::default()),
        );
        assert_eq!(began.elapsed().as_millis().div_ceil(1000), expected);
    }
}

/// 400 batches wait far longer for the shared pace than an attempt may take. None of
/// their targets fails by it or spends an attempt.
#[tokio::test(start_paused = true)]
async fn waiting_for_the_shared_pace_costs_a_target_nothing() {
    let node = Arc::new(NodePace::new(Some(overloaded(true))));
    let params = Rc::new(signal());
    let attempts = Rc::new(Cell::new(0));
    let local = tokio::task::LocalSet::new();
    let batches: Vec<_> = (0..400)
        .map(|_| {
            let (node, params, attempts) = (node.clone(), params.clone(), attempts.clone());
            local.spawn_local(async move {
                let (pace, _ended) = batch_on(&node);
                apply_page(&pace, (0..10).collect(), |_: usize, retries| {
                    run_item(&params, &pace, retries, |deadline| {
                        attempts.set(attempts.get() + 1);
                        assert!(deadline - Instant::now() > Duration::from_secs(29));
                        std::future::ready(Some(Ok(())))
                    })
                })
                .await
            })
        })
        .collect();
    let began = Instant::now();
    local.await;
    for batch in batches {
        let counts = batch.await.expect("no batch panics");
        assert_eq!(
            counts,
            Some(PageCounts {
                completed: 10,
                failed: 0
            })
        );
    }
    assert_eq!(attempts.get(), 4_000);
    assert!(began.elapsed() >= Duration::from_secs(79));
}

/// A batch takes one turn at a time, so a small one doesn't wait for a large one that
/// began before it.
#[tokio::test(start_paused = true)]
async fn a_small_batch_finishes_beside_a_large_one() {
    let node = Arc::new(NodePace::new(Some(overloaded(true))));
    let ((large, ended), (small, _b)) = (batch_on(&node), batch_on(&node));
    let began = Instant::now();
    let params = signal();
    let whole = apply_page(&large, (0..1000).collect(), |_: usize, retries| {
        run_item(&params, &large, retries, |_| {
            std::future::ready(Some(Ok(())))
        })
    });
    let quick = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        send(small, 10, Duration::ZERO, Observed::default()).await;
        // The large batch had as many turns as the small one.
        assert!(began.elapsed() <= Duration::from_secs(1));
        ended.cancel();
    };
    let (whole, ()) = tokio::join!(whole, quick);
    assert_eq!(whole, None);
}

/// A batch that is stopped while it waits for its turn ends at once, and its place in
/// the queue costs the others nothing.
#[tokio::test(start_paused = true)]
async fn a_stop_ends_the_wait_for_the_shared_pace() {
    let node = Arc::new(NodePace::new(Some(overloaded(true))));
    let batches: Vec<_> = (0..100).map(|_| batch_on(&node)).collect();
    let (stopped, ended) = batch_on(&node);
    let (after, _keep) = batch_on(&node);
    let began = Instant::now();
    let waits = batches.iter().map(|(pace, _)| {
        let pace = pace.clone();
        tokio::spawn(async move { pace.wait_to_begin().await })
    });
    let waits: Vec<_> = waits.collect();
    // Time moves only once the hundred are in the queue, before the other two.
    tokio::time::sleep(Duration::from_millis(1)).await;
    let stop = async {
        tokio::time::sleep_until(began + Duration::from_millis(500)).await;
        ended.cancel();
    };
    let first = async {
        assert!(!stopped.wait_to_begin().await);
        assert_eq!(began.elapsed(), Duration::from_millis(500));
    };
    let second = async {
        assert!(after.wait_to_begin().await);
        assert_eq!(began.elapsed(), Duration::from_secs(2));
    };
    tokio::join!(stop, first, second);
    for wait in waits {
        assert!(wait.await.expect("no wait panics"));
    }
}
