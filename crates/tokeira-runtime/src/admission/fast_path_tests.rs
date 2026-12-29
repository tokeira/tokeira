//! The fast path's start limit: which measurements set it, that it reports in the log
//! alone, and when its loop ticks and ends.
//!
//! The clock is paused, so a test says itself when a second is over.

use std::{
    io,
    sync::{Arc, Mutex, atomic::Ordering},
    time::Duration,
};

use metrics::with_local_recorder;
use metrics_util::debugging::DebuggingRecorder;
use proptest::prelude::*;
use tokeira_observability::{LatencyHistogram, WorkTimes};
use tokeira_storage::StorageSignals;
use tokio::{sync::mpsc, time::Instant};
use tokio_util::sync::CancellationToken;
use tracing_subscriber::fmt::MakeWriter as _;

use super::{
    Decision, StartLimit,
    signals::{HAND_OVER, SignalReading},
    spawn_for_fast_path,
    tick::FastPathTicks,
};

struct FastPath {
    limit: Arc<StartLimit>,
    appends: Arc<StorageSignals>,
    hand_over: Arc<WorkTimes>,
    ticks: FastPathTicks,
}

impl FastPath {
    fn new() -> Self {
        let limit = Arc::new(StartLimit::new(true));
        let appends = Arc::new(StorageSignals::default());
        let hand_over = Arc::new(WorkTimes::default());
        let ticks = FastPathTicks::new(
            Arc::clone(&limit),
            Arc::clone(&appends),
            Arc::clone(&hand_over),
        );
        Self {
            limit,
            appends,
            hand_over,
            ticks,
        }
    }

    /// One second in which `starts` runs start and 200 requests take `hand_over` each,
    /// and its tick.
    async fn second(&mut self, starts: u64, hand_over: Duration) -> (Decision, Vec<&'static str>) {
        for _ in 0..200 {
            self.hand_over.record(hand_over);
        }
        self.limit.add_counts_for_test(starts, 0);
        tokio::time::advance(Duration::from_secs(1)).await;
        let (decision, readings) = self.ticks.tick_at(Instant::now());
        let over = readings
            .iter()
            .filter(|reading| reading.is_over_target())
            .map(|reading| reading.signal)
            .collect();
        (decision, over)
    }
}

fn paused(test: impl Future<Output = Result<(), TestCaseError>>) -> Result<(), TestCaseError> {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .expect("a runtime")
        .block_on(test)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    // Hand-overs that take more than twice the usual, where that is at least 300 and at
    // most 400 ms, set the limit at the fifth tick in a row. Shorter ones never do.
    #[test]
    fn only_a_hand_over_past_twice_the_usual_sets_the_limit(
        usual in 1u64..=300,
        longer_by in 0u64..=600,
        quiet in 1usize..=10,
    ) {
        paused(async {
            let mut path = FastPath::new();
            let usual = Duration::from_millis(usual);
            for _ in 0..quiet {
                prop_assert_eq!(path.second(50, usual).await, (Decision::Open, vec![]));
            }
            let now = usual + Duration::from_millis(longer_by);
            let end = LatencyHistogram::bucket_end;
            let allowed = end((2 * end(usual)).clamp(
                Duration::from_millis(300),
                Duration::from_millis(400),
            ));
            if end(now) > allowed {
                for _ in 0..4 {
                    prop_assert_eq!(
                        path.second(50, now).await,
                        (Decision::Confirm, vec![HAND_OVER.name])
                    );
                    prop_assert_eq!(path.limit.limit(), None);
                }
                prop_assert_eq!(
                    path.second(50, now).await,
                    (Decision::Set, vec![HAND_OVER.name])
                );
                prop_assert_eq!(path.limit.limit(), Some(45.0));
            } else {
                for _ in 0..10 {
                    prop_assert_eq!(path.second(50, now).await, (Decision::Open, vec![]));
                }
            }
            Ok(())
        })?;
    }
}

#[tokio::test(start_paused = true)]
async fn requests_that_never_reach_the_writer_count_with_their_time_so_far() {
    let mut path = FastPath::new();
    let _stuck = [path.hand_over.begin(), path.hand_over.begin()];
    for seconds in 1..=5 {
        tokio::time::advance(Duration::from_secs(1)).await;
        let (_, readings) = path.ticks.tick_at(Instant::now());
        let so_far = LatencyHistogram::bucket_end(Duration::from_secs(seconds));
        assert_eq!(readings[0].signal, "hand_over");
        assert_eq!(readings[0].value, Some(so_far.as_secs_f64()));
        assert!(readings[0].is_over_target());
    }
    assert!(path.limit.is_overloaded());
}

#[tokio::test(start_paused = true)]
async fn each_measurement_of_the_appends_can_set_the_limit() {
    type Slow = fn(&StorageSignals);
    let slow: [(&str, Slow); 3] = [
        ("commit_time", |appends| {
            appends.commit_time.record(Duration::from_secs(2))
        }),
        ("permit_wait", |appends| {
            appends.permit_wait.record(Duration::from_secs(1))
        }),
        ("commit_failures", |appends| {
            appends.failed_commits.fetch_add(1, Ordering::Relaxed);
        }),
    ];
    for (signal, slow) in slow {
        let mut path = FastPath::new();
        for tick in 1..=5 {
            for _ in 0..200 {
                path.appends.commits.fetch_add(1, Ordering::Relaxed);
                slow(&path.appends);
            }
            let (decision, over) = path.second(50, Duration::from_millis(5)).await;
            assert_eq!(over, [signal]);
            assert_eq!(
                decision == Decision::Set,
                tick == 5,
                "{signal}, tick {tick}"
            );
        }
    }
}

// The gauges and the count of decisions tell of the normal engine. Neither a tick nor the
// end of the fast path's loop may write them, and its log lines name it.
#[test]
fn the_fast_path_reports_in_the_log_alone() {
    let logs: &'static Mutex<Vec<u8>> = Box::leak(Box::default());
    let subscriber = tracing_subscriber::fmt()
        .with_writer(|| logs.make_writer())
        .with_ansi(false)
        .finish();
    let _logging = tracing::dispatcher::set_default(&tracing::Dispatch::new(subscriber));
    let recorder = DebuggingRecorder::new();
    with_local_recorder(&recorder, || {
        paused(async {
            let mut path = FastPath::new();
            for _ in 0..5 {
                path.second(50, Duration::from_secs(1)).await;
            }
            assert!(path.limit.limit().is_some());
            let handle = spawn_for_fast_path(
                Arc::clone(&path.limit),
                path.appends,
                path.hand_over,
                CancellationToken::new(),
            );
            handle.abort();
            assert!(handle.await.expect_err("aborted").is_cancelled());
            assert_eq!(path.limit.limit(), None);
            assert!(!path.limit.is_overloaded());
            Ok(())
        })
        .expect("the loop ran");
    });
    let written: Vec<_> = recorder
        .snapshotter()
        .snapshot()
        .into_vec()
        .into_iter()
        .map(|(key, ..)| key.key().name().to_owned())
        .collect();
    assert_eq!(written, [""; 0]);
    let logs = String::from_utf8(logs.lock().expect("logs").clone()).expect("utf-8 logs");
    let lines: Vec<_> = logs.lines().collect();
    let [set, ended] = lines[..] else {
        panic!("two lines: {logs}");
    };
    assert!(
        set.contains("fast path: start limit set to 45 starts/s; hand_over p99 "),
        "{set}"
    );
    assert!(
        ended.contains("fast path: start admission's tick loop ended"),
        "{ended}"
    );
}

/// Sends on each line that is logged.
struct Lines(mpsc::UnboundedSender<String>);

impl io::Write for Lines {
    fn write(&mut self, line: &[u8]) -> io::Result<usize> {
        let text = String::from_utf8_lossy(line).into_owned();
        self.0.send(text).map_err(io::Error::other)?;
        Ok(line.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn the_loop_ticks_once_a_second_and_stops_on_shutdown() {
    let (sent, mut lines) = mpsc::unbounded_channel();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(move || Lines(sent.clone()))
        .with_ansi(false)
        .finish();
    let _logging = tracing::dispatcher::set_default(&tracing::Dispatch::new(subscriber));
    let limit = Arc::new(StartLimit::new(true));
    limit.set_for_test(limit.now(), 50.0);
    let shutdown = CancellationToken::new();
    let handle = spawn_for_fast_path(
        Arc::clone(&limit),
        Arc::default(),
        Arc::default(),
        shutdown.clone(),
    );
    // The 60th quiet tick opens the limit, and the log says so. Until then the paused
    // clock goes from each moment that the loop waits for to the next one. So the line
    // comes after a minute only if no tick was early, late or left out.
    let began = Instant::now();
    let opened = tokio::time::timeout(Duration::from_secs(120), lines.recv()).await;
    let line = opened.expect("the limit opens").expect("a line");
    assert!(line.contains("fast path: start limit opened"), "{line}");
    assert_eq!(began.elapsed(), Duration::from_secs(60));
    assert_eq!(limit.limit(), None);
    shutdown.cancel();
    handle.await.expect("the loop ends on shutdown");
}

#[test]
fn the_hand_over_has_the_bounds_of_the_wait_for_a_connection() {
    assert_eq!(HAND_OVER.target(None), end(400));
    assert_eq!(HAND_OVER.target(Some(Duration::from_millis(1))), end(300));
    assert_eq!(HAND_OVER.target(Some(Duration::from_millis(175))), end(350));
    assert_eq!(HAND_OVER.target(Some(Duration::from_secs(9))), end(400));
    let reading = |value: Duration| SignalReading {
        signal: HAND_OVER.name,
        value: Some(value.as_secs_f64()),
        target: Some(end(400).as_secs_f64()),
    };
    assert!(!reading(end(400)).is_over_target());
}

fn end(millis: u64) -> Duration {
    LatencyHistogram::bucket_end(Duration::from_millis(millis))
}
