use std::{
    collections::{BTreeMap, VecDeque},
    time::Duration,
};

use metrics::with_local_recorder;
use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use proptest::prelude::*;

use super::{Decision, SignalReading, StartCall, StartLimit, StartRefusedForLoad, burst};
use crate::metrics::{ADMISSION_STARTS_REFUSED_TOTAL, ADMISSION_STARTS_WOULD_REFUSE_TOTAL};

pub(super) const SIGNALS: [&str; 4] = [
    "scheduling_delay",
    "commit_time",
    "permit_wait",
    "commit_failures",
];

fn within_target() -> impl Strategy<Value = (Option<f64>, f64)> {
    prop_oneof![
        (0.001f64..1.0).prop_map(|target| (None, target)),
        (0.001f64..1.0, 0.0f64..=1.0).prop_map(|(target, share)| (Some(target * share), target)),
    ]
}

fn above_target() -> impl Strategy<Value = (Option<f64>, f64)> {
    (0.001f64..1.0, 1.001f64..10.0).prop_map(|(target, factor)| (Some(target * factor), target))
}

fn readings_from(pairs: [(Option<f64>, f64); 4]) -> [SignalReading; 4] {
    let mut index = 0;
    pairs.map(|(value, target)| {
        let signal = SIGNALS[index];
        index += 1;
        SignalReading {
            signal,
            value,
            target,
        }
    })
}

pub(super) fn healthy_readings() -> impl Strategy<Value = [SignalReading; 4]> {
    prop::array::uniform4(within_target()).prop_map(readings_from)
}

pub(super) fn overloaded_readings() -> impl Strategy<Value = [SignalReading; 4]> {
    (
        prop::array::uniform4(prop_oneof![within_target(), above_target()]),
        0usize..4,
        above_target(),
    )
        .prop_map(|(mut pairs, over, reading)| {
            pairs[over] = reading;
            readings_from(pairs)
        })
}

pub(super) fn any_readings() -> impl Strategy<Value = [SignalReading; 4]> {
    prop_oneof![healthy_readings(), overloaded_readings()]
}

fn overloaded(readings: &[SignalReading]) -> bool {
    readings
        .iter()
        .any(|reading| reading.value.is_some_and(|value| value > reading.target))
}

/// Mostly a second apart, sometimes at the same instant, sometimes late.
fn tick_gap_ms() -> impl Strategy<Value = u64> {
    prop_oneof![
        1 => Just(0u64),
        16 => 800u64..=1_200,
        2 => 5_000u64..=8_400,
    ]
}

fn admitted() -> impl Strategy<Value = u64> {
    prop_oneof![0u64..=5, 0u64..=30_000]
}

#[derive(Clone, Debug)]
struct TickInput {
    gap_ms: u64,
    readings: [SignalReading; 4],
    admitted: u64,
    refused: u64,
}

fn tick_input(
    readings: impl Strategy<Value = [SignalReading; 4]>,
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

/// Runs of quiet, overloaded, binding and mixed ticks, so sets, cuts, raises
/// and the 60-tick reopen all occur.
fn tick_sequence() -> impl Strategy<Value = Vec<TickInput>> {
    let quiet = prop_oneof![1usize..=70, 58usize..=70].prop_flat_map(|length| {
        prop::collection::vec(tick_input(healthy_readings(), Just(0u64)), length)
    });
    let overloaded = prop::collection::vec(tick_input(overloaded_readings(), 0u64..=3), 1..=20);
    let binding = prop::collection::vec(tick_input(healthy_readings(), 1u64..=3), 1..=40);
    let mixed = prop::collection::vec(tick_input(any_readings(), 0u64..=3), 1..=40);
    prop::collection::vec(prop_oneof![quiet, overloaded, binding, mixed], 1..=8)
        .prop_map(|segments| segments.into_iter().flatten().collect())
}

/// The rule table, written apart from the implementation, with time in whole
/// milliseconds.
#[derive(Debug, Default)]
struct Model {
    limit: Option<f64>,
    last_cut_ms: u64,
    limit_at_last_cut: f64,
    quiet: u32,
    admitted: VecDeque<u64>,
}

impl Model {
    fn tick(
        &mut self,
        now_ms: u64,
        readings: &[SignalReading],
        admitted: u64,
        refused: u64,
    ) -> Decision {
        self.admitted.push_back(admitted);
        if self.admitted.len() > 3 {
            self.admitted.pop_front();
        }
        let rate = self.admitted.iter().sum::<u64>() as f64 / 3.0;
        match self.limit {
            None if overloaded(readings) => {
                self.set(now_ms, f64::max(1.0, 0.9 * rate));
                Decision::Set
            }
            None => Decision::Open,
            Some(limit) if overloaded(readings) => {
                self.quiet = 0;
                let cut = f64::max(1.0, f64::max(0.5 * limit, 0.9 * rate));
                if now_ms - self.last_cut_ms >= 6_000 && cut < limit {
                    self.set(now_ms, cut);
                    Decision::Cut
                } else {
                    Decision::Hold
                }
            }
            Some(limit) if refused >= 1 => {
                self.quiet = 0;
                let ramp = (now_ms - self.last_cut_ms).min(30_000) as f64 / 30_000.0;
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

/// The model computes the ramp in milliseconds and the rule in `Duration`
/// seconds, so a raised limit can differ in its last bits.
fn same_limit(actual: Option<f64>, expected: Option<f64>) -> bool {
    match (actual, expected) {
        (None, None) => true,
        (Some(actual), Some(expected)) => (actual - expected).abs() <= 1e-9 * expected.max(1.0),
        _ => false,
    }
}

#[derive(Clone, Debug)]
pub(super) enum Event {
    Admit {
        gap: Duration,
        call: StartCall,
    },
    Tick {
        gap: Duration,
        readings: [SignalReading; 4],
    },
}

pub(super) fn start_call() -> impl Strategy<Value = StartCall> {
    prop::sample::select(StartCall::ALL.to_vec())
}

/// Starts a few milliseconds apart between ticks about a second apart, so a
/// set limit is often binding.
pub(super) fn events() -> impl Strategy<Value = Vec<Event>> {
    let admit = (0u64..=20_000, start_call()).prop_map(|(micros, call)| Event::Admit {
        gap: Duration::from_micros(micros),
        call,
    });
    let tick = (tick_gap_ms(), any_readings()).prop_map(|(gap_ms, readings)| Event::Tick {
        gap: Duration::from_millis(gap_ms),
        readings,
    });
    prop::collection::vec(prop_oneof![12 => admit, 1 => tick], 0..=600)
}

#[derive(Debug, PartialEq)]
pub(super) enum Outcome {
    Admit(StartCall, Result<(), StartRefusedForLoad>),
    Tick(Decision, Option<f64>),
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
                Outcome::Tick(limit.tick_at(now, readings), limit.limit())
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

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    // Feature: load-driven-admission, Property 2: The rule matches its reference model
    #[test]
    fn the_rule_matches_its_reference_model(ticks in tick_sequence()) {
        let limit = StartLimit::new(true);
        let mut model = Model::default();
        let mut now_ms = 0u64;
        for tick in &ticks {
            now_ms += tick.gap_ms;
            limit.add_counts_for_test(tick.admitted, tick.refused);
            let decision = limit.tick_at(Duration::from_millis(now_ms), &tick.readings);
            let expected = model.tick(now_ms, &tick.readings, tick.admitted, tick.refused);
            prop_assert_eq!(decision, expected);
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
        let mut now = Duration::ZERO;
        let mut last_cut: Option<Duration> = None;
        for tick in &ticks {
            now += Duration::from_millis(tick.gap_ms);
            limit.add_counts_for_test(tick.admitted, tick.refused);
            let before = limit.limit();
            let decision = limit.tick_at(now, &tick.readings);
            let after = limit.limit();
            let overloaded = overloaded(&tick.readings);
            if let Some(after) = after {
                prop_assert!(after >= 1.0, "limit {after} below the floor");
            }
            match decision {
                Decision::Open => {
                    prop_assert!(before.is_none() && after.is_none() && !overloaded);
                }
                Decision::Set => prop_assert!(before.is_none() && after.is_some()),
                Decision::Cut => {
                    let (before, after) = (before.expect("cut a set limit"), after.expect("cut"));
                    let since = now - last_cut.expect("a cut follows a set");
                    prop_assert!(since >= Duration::from_secs(6), "cut {since:?} after the last");
                    prop_assert!(after < before, "cut {before} to {after}");
                    prop_assert!(after >= 0.5 * before, "cut {before} to {after}");
                }
                Decision::Hold => prop_assert_eq!(after, before),
                Decision::Raise => {
                    prop_assert!(!overloaded && tick.refused >= 1);
                    prop_assert!(after > before);
                }
                Decision::Reopen => prop_assert!(before.is_some() && after.is_none()),
            }
            if overloaded {
                prop_assert!(
                    !matches!(decision, Decision::Open | Decision::Raise | Decision::Reopen),
                    "{decision:?} on an overloaded tick"
                );
            }
            if matches!(decision, Decision::Set | Decision::Cut) {
                last_cut = Some(now);
            }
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
        let mut admitted = 0u64;
        for (index, group) in groups.iter().enumerate() {
            for (gap_ms, call) in group {
                now += Duration::from_millis(*gap_ms);
                prop_assert_eq!(limit.admit_at(now, *call), Ok(()));
                admitted += 1;
            }
            // Every start counts as admitted: an overloaded tick after them
            // sets the limit from all of them.
            let last = index + 1 == groups.len();
            let readings = if last {
                [SignalReading { signal: SIGNALS[0], value: Some(1.0), target: 0.5 }]
            } else {
                [SignalReading { signal: SIGNALS[0], value: Some(0.5), target: 1.0 }]
            };
            let decision = limit.tick_at(now, &readings);
            if last {
                prop_assert_eq!(decision, Decision::Set);
                let expected = f64::max(1.0, 0.9 * admitted as f64 / 3.0);
                prop_assert!(same_limit(limit.limit(), Some(expected)));
            } else {
                prop_assert_eq!(decision, Decision::Open);
            }
        }
    }

    // Feature: load-driven-admission, Property 4: The bucket admits at the limit, with a tenth-of-a-second burst
    #[test]
    fn the_bucket_admits_no_more_than_the_limit_and_its_burst(
        rate in 1.0f64..5_000.0,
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
        prop_assert!(
            admitted as f64 <= rate * span + burst(rate) + 1e-9,
            "{admitted} admitted at {rate}/s over {span}s"
        );
    }

    // Feature: load-driven-admission, Property 4: The bucket admits at the limit, with a tenth-of-a-second burst
    #[test]
    fn starts_faster_than_the_limit_are_admitted_at_the_limit(
        rate in 1.0f64..5_000.0,
        interval_ms in 50u64..=2_000,
        factor in 0.25f64..0.999,
        call in start_call(),
    ) {
        let set_at = Duration::from_secs(7);
        let limit = StartLimit::new(true);
        limit.set_for_test(set_at, rate);
        let interval = Duration::from_millis(interval_ms).as_secs_f64();
        let burst = burst(rate);
        // Starts arrive faster than the limit throughout. A bucket that holds
        // two or more tokens never discards one under such a stream. One that
        // holds fewer can discard part of a token's refill on each start it
        // admits, so its stream is made dense enough that all of those parts
        // add up to less than one token.
        let gap = if burst >= 2.0 {
            factor / rate
        } else {
            factor / (rate * (rate * interval + burst + 1.0))
        };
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

fn overloaded_reading() -> [SignalReading; 1] {
    [SignalReading {
        signal: SIGNALS[0],
        value: Some(1.0),
        target: 0.5,
    }]
}

#[test]
fn a_set_limit_starts_with_a_full_bucket() {
    let limit = StartLimit::new(true);
    let now = Duration::from_secs(3);
    limit.add_counts_for_test(333, 0);
    assert_eq!(limit.tick_at(now, &overloaded_reading()), Decision::Set);
    // 0.9 × 333 / 3 s ≈ 100 a second: a burst of 10.
    let set = limit.limit().expect("set");
    assert!((set - 99.9).abs() < 1e-9, "{set}");
    for _ in 0..9 {
        assert_eq!(
            limit.admit_at(now, StartCall::StartWorkflowExecution),
            Ok(())
        );
    }
    assert_eq!(
        limit.admit_at(now, StartCall::StartWorkflowExecution),
        Err(StartRefusedForLoad)
    );
}

#[test]
fn a_cut_clips_the_bucket_to_the_new_burst() {
    let limit = StartLimit::new(true);
    let set_at = Duration::from_secs(10);
    limit.set_for_test(set_at, 100.0);
    let cut_at = set_at + Duration::from_secs(6);
    // A quiet window: the cut takes the deepest step, to 50 a second.
    assert_eq!(limit.tick_at(cut_at, &overloaded_reading()), Decision::Cut);
    assert_eq!(limit.limit(), Some(50.0));
    let admitted = (0..10)
        .filter(|_| {
            limit
                .admit_at(cut_at, StartCall::StartActivityExecution)
                .is_ok()
        })
        .count();
    assert_eq!(admitted, 5);
}

#[test]
fn a_limit_at_its_floor_admits_one_start_a_second() {
    let limit = StartLimit::new(true);
    let set_at = Duration::from_secs(1);
    limit.set_for_test(set_at, 1.0);
    let call = StartCall::SignalWithStartWorkflowExecution;
    assert_eq!(limit.admit_at(set_at, call), Ok(()));
    assert_eq!(
        limit.admit_at(set_at + Duration::from_millis(500), call),
        Err(StartRefusedForLoad)
    );
    assert_eq!(
        limit.admit_at(set_at + Duration::from_secs(1), call),
        Ok(())
    );
}

#[test]
fn a_shadow_limit_counts_would_be_refusals_as_binding() {
    let limit = StartLimit::new(false);
    let set_at = Duration::from_secs(1);
    limit.set_for_test(set_at, 1.0);
    let call = StartCall::ExecuteMultiOperation;
    assert_eq!(limit.admit_at(set_at, call), Ok(()));
    assert_eq!(limit.admit_at(set_at, call), Ok(()));
    let healthy = [SignalReading {
        signal: SIGNALS[0],
        value: Some(0.5),
        target: 1.0,
    }];
    assert_eq!(
        limit.tick_at(set_at + Duration::from_secs(1), &healthy),
        Decision::Raise
    );
}

#[test]
fn failing_open_opens_a_set_limit() {
    let limit = StartLimit::new(true);
    limit.set_for_test(Duration::from_secs(1), 1.0);
    limit.fail_open();
    assert_eq!(limit.limit(), None);
    for _ in 0..100 {
        assert_eq!(
            limit.admit_at(Duration::from_secs(1), StartCall::StartWorkflowExecution),
            Ok(())
        );
    }
}
