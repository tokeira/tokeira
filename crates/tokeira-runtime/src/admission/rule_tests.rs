use std::{collections::BTreeMap, time::Duration};

use metrics::with_local_recorder;
use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use proptest::prelude::*;
use tokeira_observability::LatencyHistogram;

use super::{
    Decision, SignalReading, StartCall, StartLimit, StartRefusedForLoad, burst,
    signals::{ACTIVATION_WAIT, COMMIT_TIME, PERMIT_WAIT},
    signals_tests::healthy_seconds,
};
use crate::metrics::{ADMISSION_STARTS_REFUSED_TOTAL, ADMISSION_STARTS_WOULD_REFUSE_TOTAL};

const SIGNALS: [&str; 5] = [
    "scheduling_delay",
    "activation_wait",
    "commit_time",
    "permit_wait",
    "commit_failures",
];

type Readings = [SignalReading; SIGNALS.len()];

fn within_target() -> impl Strategy<Value = (Option<f64>, f64)> {
    prop_oneof![
        (0.001f64..1.0).prop_map(|target| (None, target)),
        (0.001f64..1.0, 0.0f64..=1.0).prop_map(|(target, share)| (Some(target * share), target)),
    ]
}

fn above_target() -> impl Strategy<Value = (Option<f64>, f64)> {
    (0.001f64..1.0, 1.001f64..10.0).prop_map(|(target, factor)| (Some(target * factor), target))
}

/// The scheduling delay can have any value: it has no target.
fn any_delay() -> impl Strategy<Value = Option<f64>> {
    prop::option::of(0.0f64..10.0)
}

/// The scheduling delay's reading, and those of the load signals from their
/// values and targets.
fn readings_from(delay: Option<f64>, load: [(Option<f64>, f64); SIGNALS.len() - 1]) -> Readings {
    let [slot, commit, connection, failures] = load.map(|(value, target)| (value, Some(target)));
    let mut names = SIGNALS.into_iter();
    [(delay, None), slot, commit, connection, failures].map(|(value, target)| SignalReading {
        signal: names.next().expect("a name for each"),
        value,
        target,
    })
}

fn healthy_readings() -> impl Strategy<Value = Readings> {
    (any_delay(), prop::array::uniform4(within_target()))
        .prop_map(|(delay, load)| readings_from(delay, load))
}

fn overloaded_readings() -> impl Strategy<Value = Readings> {
    (
        any_delay(),
        prop::array::uniform4(prop_oneof![within_target(), above_target()]),
        0..SIGNALS.len() - 1,
        above_target(),
    )
        .prop_map(|(delay, mut load, over, reading)| {
            load[over] = reading;
            readings_from(delay, load)
        })
}

fn any_readings() -> impl Strategy<Value = Readings> {
    prop_oneof![healthy_readings(), overloaded_readings()]
}

fn overloaded(readings: &[SignalReading]) -> bool {
    readings
        .iter()
        .any(|reading| match (reading.value, reading.target) {
            (Some(value), Some(target)) => value > target,
            _ => false,
        })
}

/// Mostly a second apart, sometimes a moment after the last or late.
fn tick_gap_ms() -> impl Strategy<Value = u64> {
    prop_oneof![
        1 => 0u64..=999,
        16 => 1_000u64..=1_200,
        3 => 1_200u64..=5_000,
    ]
}

/// Often around ten a second, where a limit starts to be worth setting.
fn admitted() -> impl Strategy<Value = u64> {
    prop_oneof![0u64..=5, 5u64..=40, 0u64..=30_000]
}

#[derive(Clone, Debug)]
struct TickInput {
    gap_ms: u64,
    readings: Readings,
    admitted: u64,
    refused: u64,
}

fn tick_input(
    readings: impl Strategy<Value = Readings>,
    refused: impl Strategy<Value = u64>,
) -> impl Strategy<Value = TickInput> {
    (tick_gap_ms(), readings, admitted(), refused).prop_map(
        |(gap_ms, readings, admitted, refused)| TickInput {
            gap_ms,
            readings,
            admitted,
            refused,
        },
    )
}

/// Runs of quiet, overloaded, binding and mixed ticks, so confirms, sets, cuts,
/// raises and the 60-tick reopen all occur. Overloaded runs are often of 1 to 8
/// ticks, on both sides of the five that set a limit.
fn tick_sequence() -> impl Strategy<Value = Vec<TickInput>> {
    let quiet = prop_oneof![1usize..=70, 58usize..=70].prop_flat_map(|length| {
        prop::collection::vec(tick_input(healthy_readings(), Just(0u64)), length)
    });
    let overloaded = prop_oneof![1usize..=8, 1usize..=30].prop_flat_map(|length| {
        prop::collection::vec(tick_input(overloaded_readings(), 0u64..=3), length)
    });
    let binding = prop::collection::vec(tick_input(healthy_readings(), 1u64..=3), 1..=70);
    let mixed = prop::collection::vec(tick_input(any_readings(), 0u64..=3), 1..=20);
    prop::collection::vec(
        prop_oneof![1 => quiet, 2 => overloaded, 1 => binding, 1 => mixed],
        1..=8,
    )
    .prop_map(|segments| segments.into_iter().flatten().collect())
}

/// One tick as an observer sees it: its starts, how long it took, and whether
/// it was overloaded.
#[derive(Clone, Copy, Debug)]
struct Seen {
    admitted: u64,
    length_ms: u64,
    overloaded: bool,
}

/// Every tick so far, in order. The rates and runs that the rule must follow
/// are worked out from it anew each time, in whole milliseconds.
#[derive(Debug, Default)]
struct Record {
    ticks: Vec<Seen>,
    now_ms: u64,
}

impl Record {
    fn tick(&mut self, tick: &TickInput) {
        self.now_ms += tick.gap_ms;
        self.ticks.push(Seen {
            admitted: tick.admitted,
            length_ms: tick.gap_ms.max(1_000),
            overloaded: overloaded(&tick.readings),
        });
    }

    fn now(&self) -> Duration {
        Duration::from_millis(self.now_ms)
    }

    fn window(&self) -> &[Seen] {
        &self.ticks[self.ticks.len().saturating_sub(3)..]
    }

    fn admitted_rate(&self) -> f64 {
        let starts: u64 = self.window().iter().map(|tick| tick.admitted).sum();
        let took: u64 = self.window().iter().map(|tick| tick.length_ms).sum();
        starts as f64 * 1_000.0 / took as f64
    }

    fn busiest_rate(&self) -> f64 {
        self.window()
            .iter()
            .map(|tick| tick.admitted as f64 * 1_000.0 / tick.length_ms as f64)
            .fold(0.0, f64::max)
    }

    /// How many of the latest ticks in a row were `overloaded`, or healthy.
    fn run(&self, overloaded: bool) -> usize {
        self.ticks
            .iter()
            .rev()
            .take_while(|tick| tick.overloaded == overloaded)
            .count()
    }
}

/// The rule table, written apart from the implementation.
#[derive(Debug, Default)]
struct Model {
    limit: Option<f64>,
    last_cut_ms: u64,
    limit_at_last_cut: f64,
    quiet: u32,
}

impl Model {
    fn tick(&mut self, record: &Record, refused: u64) -> Decision {
        let overloaded = record.run(true) > 0;
        let since_cut = record.now_ms - self.last_cut_ms;
        match self.limit {
            None if !overloaded => Decision::Open,
            None if record.run(true) <= 4 => Decision::Confirm,
            None if record.admitted_rate() < 10.0 => Decision::FewStarts,
            None => {
                self.set(record.now_ms, f64::max(10.0, 0.9 * record.busiest_rate()));
                Decision::Set
            }
            Some(limit) if overloaded => {
                self.quiet = 0;
                let cut = f64::max(0.5 * limit, 0.9 * record.admitted_rate()).max(10.0);
                if since_cut >= 6_000 && cut < limit {
                    self.set(record.now_ms, cut);
                    Decision::Cut
                } else {
                    Decision::Hold
                }
            }
            Some(limit) if refused >= 1 => {
                self.quiet = 0;
                let ramp = since_cut.min(30_000) as f64 / 30_000.0;
                let step = self.limit_at_last_cut * (0.005 + 0.045 * ramp);
                self.limit = Some(limit + f64::max(1.0, step));
                Decision::Raise
            }
            Some(_) => {
                self.quiet += 1;
                if self.quiet == 60 {
                    self.limit = None;
                    self.quiet = 0;
                    Decision::Reopen
                } else {
                    Decision::Hold
                }
            }
        }
    }

    fn set(&mut self, now_ms: u64, limit: f64) {
        self.limit = Some(limit);
        self.last_cut_ms = now_ms;
        self.limit_at_last_cut = limit;
        self.quiet = 0;
    }
}

fn same(actual: f64, expected: f64) -> bool {
    (actual - expected).abs() <= 1e-9 * expected.max(1.0)
}

/// The model computes in milliseconds and the rule in `Duration` seconds, so a
/// limit can differ in its last bits.
fn same_limit(actual: Option<f64>, expected: Option<f64>) -> bool {
    match (actual, expected) {
        (None, None) => true,
        (Some(actual), Some(expected)) => same(actual, expected),
        _ => false,
    }
}

#[derive(Clone, Debug)]
pub(super) enum Event {
    Admit { gap: Duration, call: StartCall },
    Tick { gap: Duration, readings: Readings },
}

fn start_call() -> impl Strategy<Value = StartCall> {
    prop::sample::select(StartCall::ALL.to_vec())
}

/// Starts a few milliseconds apart between ticks about a second apart, so a
/// set limit is often binding. The readings come in runs, so that limits are
/// set and an overload begins and ends.
pub(super) fn events() -> impl Strategy<Value = Vec<Event>> {
    let admit = (0u64..=20_000, start_call())
        .prop_map(|(micros, call)| Event::Admit {
            gap: Duration::from_micros(micros),
            call,
        })
        .boxed();
    let stretch = |readings: BoxedStrategy<Readings>, ticks: std::ops::RangeInclusive<usize>| {
        let tick = (tick_gap_ms(), readings).prop_map(|(gap_ms, readings)| Event::Tick {
            gap: Duration::from_millis(gap_ms),
            readings,
        });
        let starts = prop::collection::vec(admit.clone(), 0..=30);
        prop::collection::vec((starts, tick), ticks).prop_map(|ticks| {
            ticks
                .into_iter()
                .flat_map(|(starts, tick)| starts.into_iter().chain([tick]))
                .collect::<Vec<_>>()
        })
    };
    let stretches = prop_oneof![
        3 => stretch(overloaded_readings().boxed(), 1..=12),
        2 => stretch(healthy_readings().boxed(), 1..=20),
        1 => stretch(healthy_readings().boxed(), 60..=64),
        1 => stretch(any_readings().boxed(), 1..=12),
    ];
    prop::collection::vec(stretches, 0..=5)
        .prop_map(|stretches| stretches.into_iter().flatten().collect())
}

#[derive(Debug, PartialEq)]
enum Outcome {
    Admit(StartCall, Result<(), StartRefusedForLoad>),
    Tick(Decision, Option<f64>, bool),
}

fn run(limit: &StartLimit, events: &[Event]) -> Vec<Outcome> {
    let mut now = Duration::ZERO;
    events
        .iter()
        .map(|event| match event {
            Event::Admit { gap, call } => {
                now += *gap;
                Outcome::Admit(*call, limit.admit_at(now, *call))
            }
            Event::Tick { gap, readings } => {
                now += *gap;
                let decision = limit.tick_at(now, readings);
                Outcome::Tick(decision, limit.limit(), limit.is_overloaded())
            }
        })
        .collect()
}

fn counters_by_call(recorder: &DebuggingRecorder, name: &str) -> BTreeMap<String, u64> {
    recorder
        .snapshotter()
        .snapshot()
        .into_vec()
        .into_iter()
        .filter(|(key, ..)| key.key().name() == name)
        .map(|(key, _, _, value)| {
            let call = key
                .key()
                .labels()
                .find(|label| label.key() == "call")
                .map(|label| label.value().to_owned())
                .expect("call label");
            let DebugValue::Counter(count) = value else {
                panic!("{name} is a counter");
            };
            (call, count)
        })
        .collect()
}

/// Starts with no more than ten in any one second, as close together as that
/// allows wherever a gap is zero.
fn at_most_ten_a_second() -> impl Strategy<Value = Vec<Duration>> {
    let gap = prop_oneof![4 => Just(0u64), 1 => 0u64..=400_000];
    prop::collection::vec(gap, 1..=400).prop_map(|gaps| {
        let mut starts: Vec<Duration> = Vec::with_capacity(gaps.len());
        let mut last = Duration::ZERO;
        for gap in gaps {
            last += Duration::from_micros(gap);
            if let Some(tenth_before) = starts.len().checked_sub(10) {
                last = last.max(starts[tenth_before] + Duration::from_secs(1));
            }
            starts.push(last);
        }
        starts
    })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    // Feature: load-driven-admission, Property 2: The rule matches its reference model
    #[test]
    fn the_rule_matches_its_reference_model(ticks in tick_sequence()) {
        let limit = StartLimit::new(true);
        let mut record = Record::default();
        let mut model = Model::default();
        for tick in &ticks {
            record.tick(tick);
            limit.add_counts_for_test(tick.admitted, tick.refused);
            let decision = limit.tick_at(record.now(), &tick.readings);
            prop_assert_eq!(decision, model.tick(&record, tick.refused));
            prop_assert!(
                same_limit(limit.limit(), model.limit),
                "limit {:?}, model {:?}",
                limit.limit(),
                model.limit
            );
        }
    }

    // Feature: load-driven-admission, Property 3: The rule's safety bounds hold
    #[test]
    fn the_rules_safety_bounds_hold(ticks in tick_sequence()) {
        let limit = StartLimit::new(true);
        let mut record = Record::default();
        let mut last_cut: Option<Duration> = None;
        for tick in &ticks {
            record.tick(tick);
            limit.add_counts_for_test(tick.admitted, tick.refused);
            let now = record.now();
            let before = limit.limit();
            let decision = limit.tick_at(now, &tick.readings);
            let after = limit.limit();
            let overloaded = overloaded(&tick.readings);
            if let Some(after) = after {
                prop_assert!(after >= 10.0, "limit {after} below ten starts a second");
            }
            match decision {
                Decision::Open => {
                    prop_assert!(before.is_none() && after.is_none() && !overloaded);
                }
                Decision::Confirm | Decision::FewStarts => {
                    prop_assert!(before.is_none() && after.is_none() && overloaded);
                }
                Decision::Set => {
                    prop_assert!(before.is_none() && overloaded);
                    prop_assert!(record.run(true) >= 5, "set after {} ticks", record.run(true));
                    prop_assert!(record.admitted_rate() >= 10.0 - 1e-9);
                    let expected = f64::max(10.0, 0.9 * record.busiest_rate());
                    prop_assert!(same(after.expect("set"), expected), "{after:?} not {expected}");
                }
                Decision::Cut => {
                    let (before, after) = (before.expect("cut a set limit"), after.expect("cut"));
                    let since = now - last_cut.expect("a cut follows a set");
                    prop_assert!(overloaded);
                    prop_assert!(since >= Duration::from_secs(6), "cut {since:?} after the last");
                    prop_assert!(after < before, "cut {before} to {after}");
                    prop_assert!(after >= 0.5 * before, "cut {before} to {after}");
                }
                Decision::Hold => prop_assert_eq!(after, before),
                Decision::Raise => {
                    prop_assert!(!overloaded && tick.refused >= 1);
                    prop_assert!(after > before);
                }
                Decision::Reopen => {
                    prop_assert!(before.is_some() && after.is_none() && !overloaded);
                }
            }
            if matches!(decision, Decision::Set | Decision::Cut) {
                last_cut = Some(now);
            }
        }
    }

    // Feature: load-driven-admission, Property 15: The overloaded state follows the ticks
    #[test]
    fn the_overloaded_state_follows_the_ticks(refuse in any::<bool>(), ticks in tick_sequence()) {
        let limit = StartLimit::new(refuse);
        let mut record = Record::default();
        let mut expected = false;
        for tick in &ticks {
            record.tick(tick);
            limit.add_counts_for_test(tick.admitted, tick.refused);
            limit.tick_at(record.now(), &tick.readings);
            if record.run(true) == 5 {
                expected = true;
            } else if limit.limit().is_none() && record.run(false) >= 60 {
                expected = false;
            }
            prop_assert_eq!(limit.is_overloaded(), expected);
            prop_assert!(expected || limit.limit().is_none());
        }
    }

    // Feature: load-driven-admission, Property 1: An open limit admits every start
    #[test]
    fn an_open_limit_admits_every_start(
        refuse in any::<bool>(),
        groups in prop::collection::vec(
            prop::collection::vec((0u64..=50, start_call()), 0..=400),
            1..=3,
        ),
    ) {
        let limit = StartLimit::new(refuse);
        let mut now = Duration::ZERO;
        for group in &groups {
            for (gap_ms, call) in group {
                now += Duration::from_millis(*gap_ms);
                prop_assert_eq!(limit.admit_at(now, *call), Ok(()));
            }
            prop_assert_eq!(limit.counts_since_tick_for_test(), (group.len() as u64, 0));
            prop_assert_eq!(limit.tick_at(now, &healthy_reading()), Decision::Open);
        }
    }

    // Feature: load-driven-admission, Property 4: The bucket admits at the limit, with a bounded burst
    #[test]
    fn the_bucket_admits_no_more_than_the_limit_and_its_burst(
        rate in 10.0f64..5_000.0,
        interval_ms in 50u64..=2_000,
        offsets in prop::collection::vec(
            prop_oneof![0.0f64..=1.0, (0u32..=10).prop_map(|tenth| f64::from(tenth) / 10.0)],
            0..=3_000,
        ),
        call in start_call(),
    ) {
        let set_at = Duration::from_secs(7);
        let limit = StartLimit::new(true);
        limit.set_for_test(set_at, rate);
        let interval = Duration::from_millis(interval_ms).as_secs_f64();
        let mut times: Vec<Duration> = offsets
            .iter()
            .map(|offset| set_at + Duration::from_secs_f64(interval * offset))
            .collect();
        times.sort();
        // `admit_at` is synchronous and takes no lock it could wait on for
        // long: each call returns as it is made.
        let admitted = times.iter().filter(|now| limit.admit_at(**now, call).is_ok()).count();
        let span = times.last().map_or(0.0, |last| (*last - set_at).as_secs_f64());
        let burst = f64::max(10.0, 0.1 * rate);
        prop_assert!(
            admitted as f64 <= rate * span + burst + 1e-6,
            "{admitted} admitted at {rate}/s over {span}s"
        );
    }

    // Feature: load-driven-admission, Property 4: The bucket admits at the limit, with a bounded burst
    #[test]
    fn starts_faster_than_the_limit_are_admitted_at_the_limit(
        rate in 10.0f64..5_000.0,
        interval_ms in 50u64..=2_000,
        factor in 0.25f64..0.999,
        call in start_call(),
    ) {
        let set_at = Duration::from_secs(7);
        let limit = StartLimit::new(true);
        limit.set_for_test(set_at, rate);
        let interval = Duration::from_millis(interval_ms).as_secs_f64();
        let gap = factor / rate;
        let starts = (interval / gap).floor() as u64 + 1;
        let mut admitted = 0u64;
        let mut last = set_at;
        for index in 0..starts {
            last = set_at + Duration::from_secs_f64(index as f64 * gap);
            if limit.admit_at(last, call).is_ok() {
                admitted += 1;
            }
        }
        let span = (last - set_at).as_secs_f64();
        prop_assert!(
            admitted as f64 >= (rate * span).floor() - 1.0,
            "{admitted} admitted at {rate}/s over {span}s"
        );
    }

    // Feature: load-driven-admission, Property 14: Ten starts a second are never refused
    #[test]
    fn ten_starts_a_second_are_never_refused(
        already_set in prop::option::of(10.0f64..300.0),
        starts in at_most_ten_a_second(),
        ticks in prop::collection::vec((tick_gap_ms(), prop_oneof![
            4 => overloaded_readings(),
            1 => healthy_readings(),
        ]), 1..=80),
    ) {
        let limit = StartLimit::new(true);
        if let Some(rate) = already_set {
            limit.set_for_test(Duration::ZERO, rate);
        }
        let mut ticks = ticks.iter().scan(Duration::ZERO, |now, (gap_ms, readings)| {
            *now += Duration::from_millis(*gap_ms);
            Some((*now, readings))
        }).peekable();
        for start in starts {
            while let Some((at, readings)) = ticks.next_if(|(at, _)| *at <= start) {
                limit.tick_at(at, readings);
            }
            let answer = limit.admit_at(start, StartCall::StartWorkflowExecution);
            prop_assert_eq!(answer, Ok(()), "at {:?} with limit {:?}", start, limit.limit());
        }
    }

    // Feature: load-driven-admission, Property 22: Late ticks don't stop the cut
    #[test]
    fn late_ticks_dont_stop_the_cut(
        rate in 10.5f64..500.0,
        gaps_ms in prop::collection::vec(1_000u64..=5_000, 8..=25),
    ) {
        let limit = StartLimit::new(true);
        let mut now = Duration::ZERO;
        let mut arrived = 0u64;
        let mut last_cut = Duration::ZERO;
        for gap_ms in gaps_ms {
            now += Duration::from_millis(gap_ms);
            loop {
                let next = Duration::from_secs_f64(arrived as f64 / rate);
                if next >= now {
                    break;
                }
                let _ = limit.admit_at(next, StartCall::StartWorkflowExecution);
                arrived += 1;
            }
            let before = limit.limit();
            let decision = limit.tick_at(now, &overloaded_reading());
            if let Some(before) = before
                && before > 30.0
                && now - last_cut >= Duration::from_secs(6)
            {
                let after = limit.limit().expect("overloaded ticks open no limit");
                prop_assert!(after < before, "{before} stayed at {now:?}");
            }
            if matches!(decision, Decision::Set | Decision::Cut) {
                last_cut = now;
            }
        }
        prop_assert!(limit.limit().is_some(), "{rate} starts a second set no limit");
    }

    // Feature: load-driven-admission, Property 5: Shadow mode decides as on and refuses nothing
    #[test]
    fn shadow_mode_decides_as_on_and_refuses_nothing(events in events()) {
        let on_recorder = DebuggingRecorder::new();
        let on = with_local_recorder(&on_recorder, || run(&StartLimit::new(true), &events));
        let shadow_recorder = DebuggingRecorder::new();
        let shadow = with_local_recorder(&shadow_recorder, || run(&StartLimit::new(false), &events));

        let mut refused_by_call = BTreeMap::<String, u64>::new();
        for (on, shadow) in on.iter().zip(&shadow) {
            match (on, shadow) {
                (Outcome::Admit(call, on), Outcome::Admit(_, shadow)) => {
                    prop_assert_eq!(shadow, &Ok(()));
                    if on.is_err() {
                        *refused_by_call.entry(call.as_str().to_owned()).or_default() += 1;
                    }
                }
                (on, shadow) => prop_assert_eq!(on, shadow),
            }
        }
        prop_assert_eq!(
            counters_by_call(&shadow_recorder, ADMISSION_STARTS_WOULD_REFUSE_TOTAL),
            refused_by_call.clone()
        );
        prop_assert_eq!(
            counters_by_call(&on_recorder, ADMISSION_STARTS_REFUSED_TOTAL),
            refused_by_call
        );
        prop_assert!(counters_by_call(&shadow_recorder, ADMISSION_STARTS_REFUSED_TOTAL).is_empty());
        prop_assert!(counters_by_call(&on_recorder, ADMISSION_STARTS_WOULD_REFUSE_TOTAL).is_empty());
    }

    // Feature: load-driven-admission, Property 8: Decisions are reproducible
    #[test]
    fn decisions_are_reproducible(refuse in any::<bool>(), events in events()) {
        let first = run(&StartLimit::new(refuse), &events);
        let second = run(&StartLimit::new(refuse), &events);
        prop_assert_eq!(first, second);
    }
}

#[test]
fn the_refusal_carries_the_capacity_message() {
    assert_eq!(
        StartRefusedForLoad.to_string(),
        "The server is at capacity; retry the start after a backoff."
    );
}

#[test]
fn labels_are_distinct() {
    let calls: std::collections::BTreeSet<_> =
        StartCall::ALL.iter().map(|call| call.as_str()).collect();
    assert_eq!(calls.len(), StartCall::ALL.len());
    let decisions: std::collections::BTreeSet<_> = Decision::ALL
        .iter()
        .map(|decision| decision.as_str())
        .collect();
    assert_eq!(decisions.len(), Decision::ALL.len());
}

pub(super) fn overloaded_reading() -> [SignalReading; 1] {
    [SignalReading {
        signal: ACTIVATION_WAIT.name,
        value: Some(1.0),
        target: Some(0.5),
    }]
}

fn healthy_reading() -> [SignalReading; 1] {
    [SignalReading {
        signal: ACTIVATION_WAIT.name,
        value: Some(0.5),
        target: Some(1.0),
    }]
}

/// Overloaded ticks of the given starts and lengths in milliseconds, from an
/// open limit. Returns the last decision and when it was.
fn overloaded_ticks(limit: &StartLimit, ticks: &[(u64, u64)]) -> (Decision, Duration) {
    let mut now = Duration::ZERO;
    let mut last = Decision::Open;
    for (starts, length_ms) in ticks {
        now += Duration::from_millis(*length_ms);
        limit.add_counts_for_test(*starts, 0);
        last = limit.tick_at(now, &overloaded_reading());
    }
    (last, now)
}

#[test]
fn a_first_limit_starts_from_the_busiest_tick() {
    let limit = StartLimit::new(true);
    let second = 1_000;
    let quiet = (0, second);
    let ticks = [quiet, quiet, quiet, quiet, (300, second)];
    assert_eq!(overloaded_ticks(&limit, &ticks).0, Decision::Set);
    assert!(same_limit(limit.limit(), Some(270.0)));

    let limit = StartLimit::new(true);
    let ticks = [quiet, quiet, quiet, quiet, (300, 1_500)];
    assert_eq!(overloaded_ticks(&limit, &ticks).0, Decision::Set);
    assert!(same_limit(limit.limit(), Some(180.0)));
}

#[test]
fn a_cut_counts_starts_by_the_time_that_passed() {
    let limit = StartLimit::new(true);
    limit.set_for_test(Duration::ZERO, 100.0);
    // 450 starts in 4.5 s are 100 a second. Counted as three seconds' they
    // would be 150, and the limit would never be cut.
    let ticks = [(0, 1_500), (150, 1_500), (150, 1_500), (150, 1_500)];
    assert_eq!(overloaded_ticks(&limit, &ticks).0, Decision::Cut);
    assert!(same_limit(limit.limit(), Some(90.0)));
}

#[test]
fn four_overloaded_ticks_in_a_row_set_no_limit() {
    let limit = StartLimit::new(true);
    let mut now = Duration::ZERO;
    for _ in 0..3 {
        for tick in 1..=5 {
            now += Duration::from_secs(1);
            limit.add_counts_for_test(5_000, 0);
            let decision = if tick == 5 {
                limit.tick_at(now, &healthy_reading())
            } else {
                limit.tick_at(now, &overloaded_reading())
            };
            let expected = if tick == 5 {
                Decision::Open
            } else {
                Decision::Confirm
            };
            assert_eq!(decision, expected);
            assert!(!limit.is_overloaded());
        }
    }
    assert_eq!(limit.limit(), None);
}

#[test]
fn an_overload_with_few_starts_sets_no_limit_until_more_arrive() {
    let limit = StartLimit::new(true);
    let few = (4, 1_000);
    let (decision, now) = overloaded_ticks(&limit, &[few; 20]);
    assert_eq!(decision, Decision::FewStarts);
    assert_eq!(limit.limit(), None);
    assert!(limit.is_overloaded());

    limit.add_counts_for_test(400, 0);
    let now = now + Duration::from_secs(1);
    assert_eq!(limit.tick_at(now, &overloaded_reading()), Decision::Set);
    assert!(same_limit(limit.limit(), Some(360.0)));
}

#[test]
fn a_set_limit_starts_with_a_full_bucket() {
    let limit = StartLimit::new(true);
    let (decision, now) = overloaded_ticks(&limit, &[(200, 1_000); 5]);
    assert_eq!(decision, Decision::Set);
    // 0.9 × 200 a second, whose tenth of a second is a burst of 18.
    assert!(same_limit(limit.limit(), Some(180.0)));
    let call = StartCall::StartWorkflowExecution;
    for _ in 0..18 {
        assert_eq!(limit.admit_at(now, call), Ok(()));
    }
    assert_eq!(limit.admit_at(now, call), Err(StartRefusedForLoad));
}

#[test]
fn a_cut_clips_the_bucket_to_the_new_burst() {
    let limit = StartLimit::new(true);
    let set_at = Duration::from_secs(10);
    limit.set_for_test(set_at, 300.0);
    let cut_at = set_at + Duration::from_secs(6);
    // A quiet window: the cut takes the deepest step, to 150 a second.
    assert_eq!(limit.tick_at(cut_at, &overloaded_reading()), Decision::Cut);
    assert_eq!(limit.limit(), Some(150.0));
    let call = StartCall::StartActivityExecution;
    let admitted = (0..30)
        .filter(|_| limit.admit_at(cut_at, call).is_ok())
        .count();
    assert_eq!(admitted, 15);
}

#[test]
fn the_lowest_limit_admits_ten_at_once_and_ten_a_second() {
    let limit = StartLimit::new(true);
    let set_at = Duration::from_secs(1);
    limit.set_for_test(set_at, 10.0);
    let call = StartCall::SignalWithStartWorkflowExecution;
    for _ in 0..10 {
        assert_eq!(limit.admit_at(set_at, call), Ok(()));
    }
    assert_eq!(limit.admit_at(set_at, call), Err(StartRefusedForLoad));
    let tenth = Duration::from_millis(100);
    assert_eq!(limit.admit_at(set_at + tenth, call), Ok(()));
    assert_eq!(
        limit.admit_at(set_at + tenth, call),
        Err(StartRefusedForLoad)
    );
    assert_eq!(burst(10.0), 10.0);
}

#[test]
fn a_shadow_limit_counts_would_be_refusals_as_binding() {
    let limit = StartLimit::new(false);
    let set_at = Duration::from_secs(1);
    limit.set_for_test(set_at, 10.0);
    for _ in 0..11 {
        assert_eq!(
            limit.admit_at(set_at, StartCall::ExecuteMultiOperation),
            Ok(())
        );
    }
    let next = set_at + Duration::from_secs(1);
    assert_eq!(limit.tick_at(next, &healthy_reading()), Decision::Raise);
}

#[test]
fn failing_open_opens_the_limit_and_ends_the_overload() {
    for starts in [0, 500] {
        let limit = StartLimit::new(true);
        let (_, now) = overloaded_ticks(&limit, &[(starts, 1_000); 5]);
        assert_eq!(limit.limit().is_some(), starts > 0);
        assert!(limit.is_overloaded());
        limit.fail_open();
        assert_eq!(limit.limit(), None);
        assert!(!limit.is_overloaded());
        for _ in 0..100 {
            assert_eq!(
                limit.admit_at(now, StartCall::StartWorkflowExecution),
                Ok(())
            );
        }
    }
}

/// The recorded engine finished 100 workflows a second. Second by second, its
/// readings never count as an overload.
#[test]
fn the_recorded_healthy_engine_refuses_nothing() {
    let limit = StartLimit::new(true);
    let mut now = Duration::ZERO;
    let mut lowest = [None::<Duration>; 2];
    let seconds = healthy_seconds();
    assert!(seconds.len() > 40, "{} seconds", seconds.len());
    for values in seconds {
        now += Duration::from_secs(1);
        let mut readings = Vec::new();
        for ((spec, value), lowest) in [COMMIT_TIME, PERMIT_WAIT]
            .iter()
            .zip(values)
            .zip(&mut lowest)
        {
            *lowest = [*lowest, value].into_iter().flatten().min();
            readings.push(SignalReading {
                signal: spec.name,
                value: value.map(|value| LatencyHistogram::bucket_end(value).as_secs_f64()),
                target: Some(spec.target(*lowest).as_secs_f64()),
            });
        }
        for _ in 0..100 {
            assert_eq!(
                limit.admit_at(now, StartCall::StartWorkflowExecution),
                Ok(())
            );
        }
        assert_eq!(limit.tick_at(now, &readings), Decision::Open);
        assert!(!limit.is_overloaded());
    }
}
