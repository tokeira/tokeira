use std::{
    collections::BTreeMap,
    io::Write,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use metrics::with_local_recorder;
use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use proptest::prelude::*;
use tokeira_observability::LatencyHistogram;
use tokeira_storage::StorageSignals;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::{
    Decision, StartCall, StartLimit,
    rule_tests::{Event, events, overloaded_reading},
    signals::{LoadSignals, Measurements, SignalReading, WorkCounts},
    spawn,
    tick::{PROBE_INTERVAL, SchedulingDelay, TickLoop, lateness, probe_once, tick_and_report},
};
use crate::{
    lane::{ActivationWaits, WaitingRun},
    metrics::{
        ADMISSION_DECISIONS_TOTAL, ADMISSION_OVERLOADED, ADMISSION_SIGNAL_TARGET,
        ADMISSION_SIGNAL_VALUE, ADMISSION_START_LIMIT, ADMISSION_STARTS_REFUSED_TOTAL,
    },
};

const BUCKETS: usize = LatencyHistogram::BUCKETS;

fn millis(durations: &[u64]) -> [u64; BUCKETS] {
    let mut counts = [0; BUCKETS];
    for duration in durations {
        LatencyHistogram::count_into(&mut counts, Duration::from_millis(*duration));
    }
    counts
}

/// The probe's samples at `now`: those of the turns that ended, and those of
/// the turn it is late for.
fn probe_counts(scheduling_delay: &SchedulingDelay, now: Instant) -> WorkCounts {
    let mut counts = WorkCounts::default();
    scheduling_delay.measure(now, &mut counts);
    counts
}

/// The one test here that works for real time, about 0.2 s: how Tokio orders
/// its queue can't be seen on a paused clock.
#[test]
fn the_probe_has_its_turn_behind_everything_that_is_ready() {
    const READY: usize = 200;
    const WORK: Duration = Duration::from_millis(1);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_time()
        .build()
        .expect("a runtime builds");
    let (ran_first, counts) = runtime.block_on(async {
        let probe = tokio::spawn(async {
            let ran = Arc::new(AtomicUsize::new(0));
            for _ in 0..READY {
                let ran = Arc::clone(&ran);
                tokio::spawn(async move {
                    let began = std::time::Instant::now();
                    while began.elapsed() < WORK {
                        std::hint::spin_loop();
                    }
                    ran.fetch_add(1, Ordering::Relaxed);
                });
            }
            // Due now: everything from here on is lateness.
            let scheduling_delay = SchedulingDelay::new(Instant::now() - PROBE_INTERVAL);
            probe_once(&scheduling_delay).await;
            let counts = probe_counts(&scheduling_delay, Instant::now());
            (ran.load(Ordering::Relaxed), counts)
        });
        probe.await.expect("the probe's task")
    });
    assert_eq!(ran_first, READY);
    // A turn late by 200 ms or more leaves at least 200 / 5 samples.
    let samples = LatencyHistogram::samples(&counts.ended);
    assert!(samples >= 40, "{samples} samples");
}

#[tokio::test(start_paused = true)]
async fn a_late_turn_counts_for_all_the_time_it_was_late() {
    let scheduling_delay = SchedulingDelay::new(Instant::now());
    tokio::time::advance(PROBE_INTERVAL + Duration::from_millis(22)).await;
    let counts = probe_counts(&scheduling_delay, Instant::now());
    assert_eq!(counts.ended, millis(&[]));
    assert_eq!(counts.under_way, millis(&[22, 17, 12, 7, 2]));

    probe_once(&scheduling_delay).await;
    let counts = probe_counts(&scheduling_delay, Instant::now());
    assert_eq!(counts.ended, millis(&[22, 17, 12, 7, 2]));
    assert_eq!(counts.under_way, millis(&[]));
}

#[tokio::test(start_paused = true)]
async fn a_turn_on_time_leaves_one_sample_of_zero() {
    let scheduling_delay = SchedulingDelay::new(Instant::now());
    for _ in 0..7 {
        tokio::time::advance(PROBE_INTERVAL).await;
        probe_once(&scheduling_delay).await;
    }
    let counts = probe_counts(&scheduling_delay, Instant::now());
    assert_eq!(counts.ended, millis(&[0; 7]));
    assert_eq!(counts.under_way, millis(&[]));
}

/// How late one turn is: often on time, often a little late, and often far
/// later.
fn late() -> impl Strategy<Value = Duration> {
    prop_oneof![
        1 => Just(0u64),
        2 => 0u64..=20_000,
        2 => 20_000u64..=60_000,
        3 => 60_000u64..=10_000_000,
    ]
    .prop_map(Duration::from_micros)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    // Feature: load-driven-admission, Property 19: The scheduling delay never falls silent
    #[test]
    fn the_scheduling_delay_never_falls_silent(
        turns in prop_oneof![
            prop::collection::vec(late(), 1..=40),
            // Every turn late.
            prop::collection::vec((60_000u64..=10_000_000).prop_map(Duration::from_micros), 1..=40),
        ],
        tick_gaps_ms in prop::collection::vec(1_000u64..=3_000, 3..=12),
    ) {
        for late in &turns {
            let expected = late.as_nanos().div_ceil(PROBE_INTERVAL.as_nanos()).max(1);
            prop_assert_eq!(lateness(*late).count() as u128, expected);
        }

        let origin = Instant::now();
        let scheduling_delay = SchedulingDelay::new(origin);
        let mut signals = LoadSignals::new();
        let mut turns = turns.iter().cycle();
        let mut due = origin + PROBE_INTERVAL;
        let mut late = *turns.next().expect("at least one turn");
        let mut now = origin;
        // For each tick, the samples and the least lateness that ended in it.
        let mut ended: Vec<(u64, Duration)> = Vec::new();
        for gap_ms in tick_gaps_ms {
            now += Duration::from_millis(gap_ms);
            let mut least = Duration::MAX;
            while due + late <= now {
                scheduling_delay.turn_ended(due + late);
                least = least.min(late);
                due += late + PROBE_INTERVAL;
                late = *turns.next().expect("the turns repeat");
            }
            let counts = probe_counts(&scheduling_delay, now);
            ended.push((LatencyHistogram::samples(&counts.ended), least));
            let waiting = LatencyHistogram::samples(&counts.under_way);
            let [reading, ..] = signals.read(&Measurements {
                scheduling_delay: counts,
                ..Measurements::default()
            });
            if ended.len() < 3 {
                continue;
            }
            let window = &ended[ended.len() - 3..];
            let samples = waiting + window.iter().map(|(samples, _)| samples).sum::<u64>();
            prop_assert!(samples >= 100, "{samples} samples in the window");
            let value = reading.value.expect("100 samples are a value");
            let mut least = window.iter().map(|(_, least)| *least).min().expect("three ticks");
            if waiting > 0 {
                least = least.min(now - due);
            }
            // A turn's samples are evenly spaced below its lateness, so 1 in
            // 100 is within a hundredth of it; whole samples need a little more.
            prop_assert!(value >= 0.98 * least.as_secs_f64(), "{value} s, never under {least:?}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_tick_takes_every_measurement_once() {
    let waits = Arc::new(ActivationWaits::default());
    let storage = Arc::new(StorageSignals::default());
    let mut ticks = TickLoop::new(
        Arc::new(StartLimit::new(true)),
        Arc::new(SchedulingDelay::new(Instant::now())),
        Arc::clone(&waits),
        Some(Arc::clone(&storage)),
    );
    let record = |samples: u64, failed: u64| {
        for _ in 0..samples {
            WaitingRun::new(&waits).gets_a_slot();
            storage.commit_time.record(Duration::from_millis(3));
            storage.permit_wait.record(Duration::from_millis(2));
        }
        storage.commits.fetch_add(samples, Ordering::Relaxed);
        storage.failed_commits.fetch_add(failed, Ordering::Relaxed);
    };
    // The probe, which this test never runs, is late and so has a value.
    let mut tick = async || {
        tokio::time::advance(Duration::from_secs(1)).await;
        let (_, readings) = ticks.tick_at(Instant::now());
        readings.map(|reading| (reading.signal, reading.value))
    };

    record(60, 1);
    assert!(tick().await[1..].iter().all(|(_, value)| value.is_none()));
    // Had the first tick's 60 samples been taken twice, the window would now
    // hold 120 and measure.
    assert!(tick().await[1..].iter().all(|(_, value)| value.is_none()));
    record(40, 0);
    let readings = tick().await;
    assert!(
        readings.iter().all(|(_, value)| value.is_some()),
        "{readings:?}"
    );
    assert_eq!(readings[4], ("commit_failures", Some(1.0 / 100.0)));
}

#[tokio::test(start_paused = true)]
async fn work_under_way_counts_with_its_time_so_far() {
    let waits = Arc::new(ActivationWaits::default());
    let storage = Arc::new(StorageSignals::default());
    let mut ticks = TickLoop::new(
        Arc::new(StartLimit::new(true)),
        Arc::new(SchedulingDelay::new(Instant::now())),
        Arc::clone(&waits),
        Some(Arc::clone(&storage)),
    );
    let _waiting = [WaitingRun::new(&waits), WaitingRun::new(&waits)];
    let _commits = [storage.commit_time.begin(), storage.commit_time.begin()];
    let _permits = [storage.permit_wait.begin(), storage.permit_wait.begin()];
    for seconds in 1..=5 {
        tokio::time::advance(Duration::from_secs(1)).await;
        let (_, readings) = ticks.tick_at(Instant::now());
        let so_far = LatencyHistogram::bucket_end(Duration::from_secs(seconds));
        for reading in &readings[1..4] {
            assert_eq!(reading.value, Some(so_far.as_secs_f64()), "{reading:?}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn without_dsql_the_two_signals_that_need_no_store_are_measured() {
    let waits = Arc::new(ActivationWaits::default());
    let mut ticks = TickLoop::new(
        Arc::new(StartLimit::new(true)),
        Arc::new(SchedulingDelay::new(Instant::now())),
        Arc::clone(&waits),
        None,
    );
    for _ in 0..100 {
        WaitingRun::new(&waits).gets_a_slot();
    }
    tokio::time::advance(PROBE_INTERVAL).await;
    let (decision, readings) = ticks.tick_at(Instant::now());
    assert_eq!(decision, Decision::Open);
    let measured: Vec<_> = readings
        .iter()
        .filter(|reading| reading.value.is_some())
        .map(|reading| reading.signal)
        .collect();
    assert_eq!(measured, ["activation_wait"]);

    // One late turn of the probe is measurement enough.
    tokio::time::advance(Duration::from_millis(20)).await;
    let (_, readings) = ticks.tick_at(Instant::now());
    assert_eq!(readings[0].signal, "scheduling_delay");
    assert!(readings[0].value.is_some());
}

/// An engine without a store that keeps up with its runs while its probe is
/// 195 ms late. On one core 131 to 197 ms were recorded, after the load had
/// fallen to half of what the engine finishes.
struct LateProbe {
    limit: Arc<StartLimit>,
    scheduling_delay: Arc<SchedulingDelay>,
    waits: Arc<ActivationWaits>,
    ticks: TickLoop,
}

impl LateProbe {
    fn new() -> Self {
        let limit = Arc::new(StartLimit::new(true));
        let scheduling_delay = Arc::new(SchedulingDelay::new(Instant::now()));
        let waits = Arc::new(ActivationWaits::default());
        let ticks = TickLoop::new(
            Arc::clone(&limit),
            Arc::clone(&scheduling_delay),
            Arc::clone(&waits),
            None,
        );
        Self {
            limit,
            scheduling_delay,
            waits,
            ticks,
        }
    }

    /// One second in which `starts` arrive evenly, and its tick.
    async fn second(&mut self, starts: u64) -> Decision {
        const STEPS: u64 = 100;
        for step in 1..=STEPS {
            tokio::time::advance(Duration::from_millis(1_000 / STEPS)).await;
            if step % 20 == 0 {
                self.scheduling_delay.turn_ended(Instant::now());
            }
            WaitingRun::new(&self.waits).gets_a_slot();
            for _ in (step - 1) * starts / STEPS..step * starts / STEPS {
                // The limit counts a refusal itself.
                let _ = self.limit.admit(StartCall::StartWorkflowExecution);
            }
        }
        let (decision, readings) = self.ticks.tick_at(Instant::now());
        assert_eq!(readings[0].signal, "scheduling_delay");
        assert!(readings[0].value >= Some(0.195), "{readings:?}");
        decision
    }
}

/// Clients repeated about 4,000 refused starts a second. The late probe alone
/// must not cut the limit from 90 to about 30, as it would if it counted.
#[tokio::test(start_paused = true)]
async fn a_late_probe_alone_does_not_lower_the_limit() {
    let mut engine = LateProbe::new();
    engine.limit.set_for_test(engine.limit.now(), 90.0);
    let mut limits = vec![engine.limit.limit()];
    for _ in 0..60 {
        engine.second(4_000).await;
        limits.push(engine.limit.limit());
    }
    assert!(limits.is_sorted(), "{limits:?}");
    assert!(limits.last() > limits.first(), "{limits:?}");
}

#[tokio::test(start_paused = true)]
async fn a_late_probe_alone_is_no_overload() {
    let mut engine = LateProbe::new();
    for _ in 0..20 {
        assert_eq!(engine.second(900).await, Decision::Open);
        assert!(!engine.limit.is_overloaded());
    }
}

#[tokio::test(start_paused = true)]
async fn a_late_probe_alone_does_not_keep_the_limit_or_the_overload() {
    let mut engine = LateProbe::new();
    engine.limit.set_for_test(engine.limit.now(), 90.0);
    for _ in 1..60 {
        assert_eq!(engine.second(80).await, Decision::Hold);
        assert!(engine.limit.is_overloaded());
    }
    assert_eq!(engine.second(80).await, Decision::Reopen);
    assert!(!engine.limit.is_overloaded());
}

/// Five overloaded ticks: the engine is overloaded, with a limit if starts
/// arrive.
fn overload(limit: &StartLimit, starts: u64) {
    let now = limit.now();
    for second in 1..=5 {
        limit.add_counts_for_test(starts, 0);
        limit.tick_at(now + Duration::from_secs(second), &overloaded_reading());
    }
    assert!(limit.is_overloaded());
    assert_eq!(limit.limit().is_some(), starts > 0);
}

#[tokio::test(start_paused = true)]
async fn dropping_the_tick_loop_opens_the_limit_and_ends_the_overload() {
    for starts in [0, 500] {
        let limit = Arc::new(StartLimit::new(true));
        overload(&limit, starts);
        let handle = spawn(
            Arc::clone(&limit),
            Arc::default(),
            None,
            CancellationToken::new(),
        );
        handle.abort();
        assert!(handle.await.expect_err("aborted").is_cancelled());
        assert_eq!(limit.limit(), None);
        assert!(!limit.is_overloaded());
    }
}

#[tokio::test(start_paused = true)]
async fn the_loop_ticks_once_a_second_and_stops_on_shutdown() {
    let limit = Arc::new(StartLimit::new(true));
    let started = Instant::now();
    limit.set_for_test(limit.now(), 50.0);
    let shutdown = CancellationToken::new();
    let handle = spawn(Arc::clone(&limit), Arc::default(), None, shutdown.clone());
    // Nothing is slow and nothing refused, so every tick is quiet and the
    // 60th, at 60 s, opens the limit. The clock is paused: waiting for a
    // virtual instant lets the runtime run every timer due before it, in
    // order, and takes no real time. Stepping with `advance` would instead
    // jump past ticks the loop had not yet run.
    tokio::time::sleep_until(started + Duration::from_millis(59_500)).await;
    assert_eq!(limit.limit(), Some(50.0));
    assert!(limit.is_overloaded());
    tokio::time::sleep_until(started + Duration::from_millis(60_500)).await;
    assert_eq!(limit.limit(), None);
    assert!(!limit.is_overloaded());
    shutdown.cancel();
    handle.await.expect("the loop ends on shutdown");
}

#[derive(Clone, Default)]
struct LogCapture(Arc<Mutex<Vec<u8>>>);

impl Write for LogCapture {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("log capture").extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl LogCapture {
    fn lines(&self) -> Vec<String> {
        String::from_utf8(self.0.lock().expect("log capture").clone())
            .expect("utf-8 logs")
            .lines()
            .map(str::to_owned)
            .collect()
    }
}

/// Every metric as `(name, label value)`, where the label is a metric's only
/// one, if it has one.
fn snapshot(recorder: &DebuggingRecorder) -> BTreeMap<(String, Option<String>), DebugValue> {
    recorder
        .snapshotter()
        .snapshot()
        .into_vec()
        .into_iter()
        .map(|(key, _, _, value)| {
            let label = key
                .key()
                .labels()
                .next()
                .map(|label| label.value().to_owned());
            ((key.key().name().to_owned(), label), value)
        })
        .collect()
}

fn gauge(
    metrics: &BTreeMap<(String, Option<String>), DebugValue>,
    name: &str,
    label: Option<&str>,
) -> f64 {
    match metrics.get(&(name.to_owned(), label.map(str::to_owned))) {
        Some(DebugValue::Gauge(value)) => value.into_inner(),
        other => panic!("{name} {label:?} is not a gauge: {other:?}"),
    }
}

fn counters(
    metrics: &BTreeMap<(String, Option<String>), DebugValue>,
    name: &str,
) -> BTreeMap<String, u64> {
    metrics
        .iter()
        .filter(|((metric, _), _)| metric == name)
        .map(|((_, label), value)| {
            let DebugValue::Counter(count) = value else {
                panic!("{name} is a counter");
            };
            (label.clone().expect("labelled counter"), *count)
        })
        .collect()
}

fn check_gauges(
    metrics: &BTreeMap<(String, Option<String>), DebugValue>,
    readings: &[SignalReading],
    limit: &StartLimit,
) -> Result<(), TestCaseError> {
    for reading in readings {
        let value = gauge(metrics, ADMISSION_SIGNAL_VALUE, Some(reading.signal));
        match reading.value {
            Some(expected) => prop_assert_eq!(value, expected),
            None => prop_assert!(value.is_nan(), "{} has no measurement", reading.signal),
        }
        let target = (
            ADMISSION_SIGNAL_TARGET.to_owned(),
            Some(reading.signal.to_owned()),
        );
        let expected = reading
            .target
            .map(|target| DebugValue::Gauge(target.into()));
        prop_assert_eq!(metrics.get(&target), expected.as_ref());
    }
    prop_assert_eq!(
        gauge(metrics, ADMISSION_START_LIMIT, None),
        limit.limit().unwrap_or(0.0)
    );
    let overloaded = if limit.is_overloaded() { 1.0 } else { 0.0 };
    prop_assert_eq!(gauge(metrics, ADMISSION_OVERLOADED, None), overloaded);
    Ok(())
}

/// The words one tick's log line starts with, or `None` if it logs nothing.
/// `was` and `is` say whether the engine is overloaded before and after it.
fn expected_line(decision: Decision, was: bool, is: bool) -> Option<(&'static str, &'static str)> {
    match (decision, was, is) {
        (Decision::Set, ..) => Some((" WARN ", "start limit set to ")),
        (Decision::Cut, ..) => Some((" WARN ", "start limit cut to ")),
        (Decision::Reopen, ..) => Some((" INFO ", "start limit opened")),
        (_, false, true) => Some((" WARN ", "engine overloaded, no start limit at ")),
        (_, true, false) => Some((" INFO ", "engine no longer overloaded")),
        _ => None,
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    // Feature: load-driven-admission, Property 12: Every decision is reported
    #[test]
    fn every_decision_is_reported(refuse in any::<bool>(), events in events()) {
        let logs = LogCapture::default();
        let writer = logs.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .without_time()
            .with_ansi(false)
            .finish();
        let dispatch = tracing::Dispatch::new(subscriber);
        let _logging = tracing::dispatcher::set_default(&dispatch);
        let recorder = DebuggingRecorder::new();
        let limit = StartLimit::new(refuse);

        with_local_recorder(&recorder, || -> Result<(), TestCaseError> {
            let mut now = Duration::ZERO;
            let mut decisions = BTreeMap::<String, u64>::new();
            let mut refused = BTreeMap::<String, u64>::new();
            for event in &events {
                match event {
                    Event::Admit { gap, call } => {
                        now += *gap;
                        if limit.admit_at(now, *call).is_err() {
                            *refused.entry(call.as_str().to_owned()).or_default() += 1;
                        }
                    }
                    Event::Tick { gap, readings } => {
                        now += *gap;
                        let logged = logs.lines().len();
                        let was = limit.is_overloaded();
                        let decision = tick_and_report(&limit, now, readings);
                        *decisions.entry(decision.as_str().to_owned()).or_default() += 1;

                        let metrics = snapshot(&recorder);
                        check_gauges(&metrics, readings, &limit)?;
                        prop_assert_eq!(&counters(&metrics, ADMISSION_DECISIONS_TOTAL), &decisions);

                        let lines = logs.lines();
                        let new_lines = &lines[logged..];
                        let expected = expected_line(decision, was, limit.is_overloaded());
                        prop_assert_eq!(new_lines.len(), usize::from(expected.is_some()), "{:?}", new_lines);
                        let (Some((level, words)), [line]) = (expected, new_lines) else {
                            continue;
                        };
                        prop_assert!(line.contains(level) && line.contains(words), "{line}");
                        for reading in readings {
                            prop_assert_eq!(
                                line.contains(reading.signal),
                                reading.is_over_target(),
                                "{} in {}", reading.signal, line
                            );
                        }
                    }
                }
            }
            prop_assert_eq!(counters(&snapshot(&recorder), ADMISSION_STARTS_REFUSED_TOTAL), refused);
            Ok(())
        })?;
    }
}
