use std::{
    collections::BTreeMap,
    io::Write,
    sync::{Arc, Mutex, atomic::Ordering},
    time::Duration,
};

use metrics::with_local_recorder;
use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use proptest::prelude::*;
use tokeira_observability::LatencyHistogram;
use tokeira_storage::StorageSignals;
use tokio_util::sync::CancellationToken;

use super::{
    Decision, StartLimit,
    rule_tests::{Event, events},
    signals::SignalReading,
    spawn,
    tick::{TickLoop, probe_once, tick_and_report},
};
use crate::metrics::{
    ADMISSION_DECISIONS_TOTAL, ADMISSION_SIGNAL_TARGET, ADMISSION_SIGNAL_VALUE,
    ADMISSION_START_LIMIT, ADMISSION_STARTS_REFUSED_TOTAL,
};

const BUCKETS: usize = LatencyHistogram::BUCKETS;

fn pending(histogram: &LatencyHistogram) -> u64 {
    let mut counts = [0u64; BUCKETS];
    histogram.drain_into(&mut counts);
    LatencyHistogram::samples(&counts)
}

#[tokio::test(start_paused = true)]
async fn the_probe_records_one_sample_per_yield() {
    let histogram = LatencyHistogram::new();
    for _ in 0..7 {
        probe_once(&histogram).await;
    }
    assert_eq!(pending(&histogram), 7);
}

#[test]
fn a_tick_drains_every_measurement_once() {
    let limit = Arc::new(StartLimit::new(true));
    let scheduling_delay = Arc::new(LatencyHistogram::new());
    let storage = Arc::new(StorageSignals::default());
    let mut ticks = TickLoop::new(
        limit,
        Arc::clone(&scheduling_delay),
        Some(Arc::clone(&storage)),
    );
    let record = |samples: u64, failed: u64| {
        for _ in 0..samples {
            scheduling_delay.record(Duration::from_millis(1));
            storage.commit_time.record(Duration::from_millis(3));
            storage.permit_wait.record(Duration::from_millis(2));
        }
        storage.commits.fetch_add(samples, Ordering::Relaxed);
        storage.failed_commits.fetch_add(failed, Ordering::Relaxed);
    };

    record(60, 1);
    let (_, readings) = ticks.tick_at(Duration::from_secs(1));
    assert!(readings.iter().all(|reading| reading.value.is_none()));
    assert_eq!(pending(&scheduling_delay), 0);
    assert_eq!(pending(&storage.commit_time), 0);
    assert_eq!(pending(&storage.permit_wait), 0);
    assert_eq!(storage.commits.load(Ordering::Relaxed), 0);
    assert_eq!(storage.failed_commits.load(Ordering::Relaxed), 0);

    // Had the first tick's 60 samples been drained twice, the window would
    // now hold 120 and measure.
    let (_, readings) = ticks.tick_at(Duration::from_secs(2));
    assert!(readings.iter().all(|reading| reading.value.is_none()));

    record(40, 0);
    let (_, readings) = ticks.tick_at(Duration::from_secs(3));
    assert!(readings.iter().all(|reading| reading.value.is_some()));
    assert_eq!(readings[3].value, Some(1.0 / 100.0));
}

#[test]
fn without_dsql_only_the_scheduling_delay_is_measured() {
    let limit = Arc::new(StartLimit::new(true));
    let scheduling_delay = Arc::new(LatencyHistogram::new());
    let mut ticks = TickLoop::new(limit, Arc::clone(&scheduling_delay), None);
    for _ in 0..200 {
        scheduling_delay.record(Duration::from_millis(1));
    }
    let (decision, readings) = ticks.tick_at(Duration::from_secs(1));
    assert_eq!(decision, Decision::Open);
    assert!(readings[0].value.is_some());
    assert!(readings[1..].iter().all(|reading| reading.value.is_none()));
}

#[tokio::test(start_paused = true)]
async fn dropping_the_tick_loop_opens_a_set_limit() {
    let limit = Arc::new(StartLimit::new(true));
    limit.set_for_test(limit.now(), 5.0);
    let handle = spawn(Arc::clone(&limit), None, CancellationToken::new());
    handle.abort();
    assert!(handle.await.expect_err("aborted").is_cancelled());
    assert_eq!(limit.limit(), None);
}

#[tokio::test(start_paused = true)]
async fn the_loop_ticks_once_a_second_and_stops_on_shutdown() {
    let limit = Arc::new(StartLimit::new(true));
    let started = tokio::time::Instant::now();
    limit.set_for_test(limit.now(), 5.0);
    let shutdown = CancellationToken::new();
    let handle = spawn(Arc::clone(&limit), None, shutdown.clone());
    // Nothing is measured and nothing refused, so every tick is quiet and the
    // 60th, at 60 s, opens the limit. The clock is paused: waiting for a
    // virtual instant lets the runtime run every timer due before it, in
    // order, and takes no real time. Stepping with `advance` would instead
    // jump past ticks the loop had not yet run.
    tokio::time::sleep_until(started + Duration::from_millis(59_500)).await;
    assert_eq!(limit.limit(), Some(5.0));
    tokio::time::sleep_until(started + Duration::from_millis(60_500)).await;
    assert_eq!(limit.limit(), None);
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

fn check_tick(
    metrics: &BTreeMap<(String, Option<String>), DebugValue>,
    readings: &[SignalReading],
    limit: Option<f64>,
) -> Result<(), TestCaseError> {
    for reading in readings {
        let value = gauge(metrics, ADMISSION_SIGNAL_VALUE, Some(reading.signal));
        match reading.value {
            Some(expected) => prop_assert_eq!(value, expected),
            None => prop_assert!(value.is_nan(), "{} has no measurement", reading.signal),
        }
        prop_assert_eq!(
            gauge(metrics, ADMISSION_SIGNAL_TARGET, Some(reading.signal)),
            reading.target
        );
    }
    prop_assert_eq!(
        gauge(metrics, ADMISSION_START_LIMIT, None),
        limit.unwrap_or(0.0)
    );
    Ok(())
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
                        let decision = tick_and_report(&limit, now, readings);
                        *decisions.entry(decision.as_str().to_owned()).or_default() += 1;

                        let metrics = snapshot(&recorder);
                        check_tick(&metrics, readings, limit.limit())?;
                        prop_assert_eq!(&counters(&metrics, ADMISSION_DECISIONS_TOTAL), &decisions);

                        let lines = logs.lines();
                        let new_lines = &lines[logged..];
                        match decision {
                            Decision::Set | Decision::Cut | Decision::Reopen => {
                                prop_assert_eq!(new_lines.len(), 1, "{:?}", new_lines);
                                let line = &new_lines[0];
                                let level = if decision == Decision::Reopen { " INFO " } else { " WARN " };
                                prop_assert!(line.contains(level), "{line}");
                                for reading in readings {
                                    prop_assert_eq!(
                                        line.contains(reading.signal),
                                        reading.is_over_target(),
                                        "{} in {}", reading.signal, line
                                    );
                                }
                            }
                            Decision::Open | Decision::Hold | Decision::Raise => {
                                prop_assert!(new_lines.is_empty(), "{:?}", new_lines);
                            }
                        }
                    }
                }
            }
            prop_assert_eq!(counters(&snapshot(&recorder), ADMISSION_STARTS_REFUSED_TOTAL), refused);
            Ok(())
        })?;
    }
}
