//! What the start limit makes of work, from its beginnings and ends.
//!
//! The other tests give the rule readings, or the signals counts. These give
//! the engine's own timers work that begins and ends at chosen moments of a
//! paused clock, and let its tick loop make the rest of it. Where a test says
//! that no start is refused or that the probe changes no decision, the probe
//! is late by anything at all.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use proptest::prelude::*;
use tokeira_observability::{LatencyHistogram, WorkTimer};
use tokeira_storage::StorageSignals;
use tokio::time::Instant;

use super::{
    Decision, StartCall, StartLimit,
    signals::{ACTIVATION_WAIT, COMMIT_TIME, LatencySpec, PERMIT_WAIT, SIGNALS, SignalReading},
    tick::{PROBE_INTERVAL, SchedulingDelay, TickLoop},
};
use crate::lane::{ActivationWaits, WaitingRun};

/// The signals that time pieces of work. Each one's reading follows the
/// scheduling delay's, in this order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Slot,
    Commit,
    Connection,
}

impl Kind {
    const ALL: [Kind; 3] = [Kind::Slot, Kind::Commit, Kind::Connection];

    fn spec(self) -> LatencySpec {
        match self {
            Kind::Slot => ACTIVATION_WAIT,
            Kind::Commit => COMMIT_TIME,
            Kind::Connection => PERMIT_WAIT,
        }
    }
}

/// One piece of work. Without an end it never ends.
#[derive(Clone, Copy, Debug)]
struct Piece {
    kind: Kind,
    begins: Duration,
    ends: Option<Duration>,
    fails: bool,
}

/// Everything that happens to an engine, from its first moment.
#[derive(Clone, Debug, Default)]
struct Stream {
    pieces: Vec<Piece>,
    /// When the probe has its turns.
    turns: Vec<Duration>,
    ticks: Vec<Duration>,
    /// For each tick, the starts that arrive together half-way through it.
    /// None arrive in a tick beyond the last.
    starts: Vec<u64>,
}

/// One tick: how many starts were refused since the last one, and what the
/// tick made of the readings.
#[derive(Clone, Debug)]
struct Seen {
    refused: u64,
    decision: Decision,
    limit: Option<f64>,
    overloaded: bool,
    readings: [SignalReading; SIGNALS],
}

/// In the order in which things that happen at one moment happen.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Event {
    Begins(usize),
    Ends(usize),
    Turn,
    Starts(u64),
    Tick,
}

/// A piece under way, timed by the engine's own code.
enum Timed {
    Slot(WaitingRun),
    Storage(WorkTimer),
}

impl Stream {
    fn events(&self) -> Vec<(Duration, Event)> {
        let mut events = Vec::new();
        for (index, piece) in self.pieces.iter().enumerate() {
            events.push((piece.begins, Event::Begins(index)));
            events.extend(piece.ends.map(|ends| (ends, Event::Ends(index))));
        }
        events.extend(self.turns.iter().map(|turn| (*turn, Event::Turn)));
        let mut last = Duration::ZERO;
        let starts = self.starts.iter().copied().chain(std::iter::repeat(0));
        for (tick, starts) in self.ticks.iter().zip(starts) {
            events.push((last + (*tick - last) / 2, Event::Starts(starts)));
            events.push((*tick, Event::Tick));
            last = *tick;
        }
        // What comes after the last tick shows in none.
        events.retain(|(at, _)| *at <= last);
        events.sort_unstable();
        events
    }

    /// Put the stream on an engine in mode `on`, and let `see` look at each
    /// tick.
    fn run(
        &self,
        mut see: impl FnMut(usize, Seen) -> Result<(), TestCaseError>,
    ) -> Result<(), TestCaseError> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .expect("a runtime with a clock builds");
        runtime.block_on(async {
            let origin = Instant::now();
            let limit = Arc::new(StartLimit::new(true));
            let scheduling_delay = Arc::new(SchedulingDelay::new(origin));
            let waits = Arc::new(ActivationWaits::default());
            let storage = Arc::new(StorageSignals::default());
            let mut ticks = TickLoop::new(
                Arc::clone(&limit),
                Arc::clone(&scheduling_delay),
                Arc::clone(&waits),
                Some(Arc::clone(&storage)),
            );
            let mut under_way = BTreeMap::new();
            let mut ticked = 0;
            let mut refused = 0;
            for (at, event) in self.events() {
                let ahead = origin + at - Instant::now();
                if !ahead.is_zero() {
                    tokio::time::advance(ahead).await;
                }
                match event {
                    Event::Begins(index) => {
                        let timed = match self.pieces[index].kind {
                            Kind::Slot => Timed::Slot(WaitingRun::new(&waits)),
                            Kind::Commit => Timed::Storage(storage.commit_time.begin()),
                            Kind::Connection => Timed::Storage(storage.permit_wait.begin()),
                        };
                        under_way.insert(index, timed);
                    }
                    Event::Ends(index) => {
                        match under_way.remove(&index).expect("it began first") {
                            Timed::Slot(run) => run.gets_a_slot(),
                            Timed::Storage(timer) => drop(timer),
                        }
                        let piece = self.pieces[index];
                        if piece.kind == Kind::Commit {
                            let relaxed = std::sync::atomic::Ordering::Relaxed;
                            storage.commits.fetch_add(1, relaxed);
                            storage
                                .failed_commits
                                .fetch_add(u64::from(piece.fails), relaxed);
                        }
                    }
                    Event::Turn => scheduling_delay.turn_ended(Instant::now()),
                    Event::Starts(starts) => {
                        for _ in 0..starts {
                            let answer = limit.admit(StartCall::StartWorkflowExecution);
                            refused += u64::from(answer.is_err());
                        }
                    }
                    Event::Tick => {
                        let (decision, readings) = ticks.tick_at(Instant::now());
                        let seen = Seen {
                            refused: std::mem::take(&mut refused),
                            decision,
                            limit: limit.limit(),
                            overloaded: limit.is_overloaded(),
                            readings,
                        };
                        see(ticked, seen)?;
                        ticked += 1;
                    }
                }
            }
            Ok(())
        })
    }

    /// Run it, and check that nothing in it is an overload.
    fn overloads_nothing(&self) -> Result<(), TestCaseError> {
        self.run(|tick, seen| {
            prop_assert_eq!(seen.refused, 0, "tick {}", tick);
            prop_assert_eq!(seen.limit, None, "tick {}: {:?}", tick, seen.readings);
            prop_assert!(!seen.overloaded, "tick {tick}: {:?}", seen.readings);
            Ok(())
        })
    }
}

/// Ticks after the given gaps in milliseconds.
fn ticks(gaps_ms: &[u64]) -> Vec<Duration> {
    gaps_ms
        .iter()
        .scan(Duration::ZERO, |now, gap_ms| {
            *now += Duration::from_millis(*gap_ms);
            Some(*now)
        })
        .collect()
}

/// How late the probe's turns are, over and over: on time, usual, or as late
/// as may be.
fn any_lateness() -> impl Strategy<Value = Vec<Duration>> {
    let late_us = prop_oneof![Just(0u64), 0u64..=25_000, 0u64..=10_000_000];
    prop::collection::vec(late_us.prop_map(Duration::from_micros), 1..=20)
}

/// The probe's turns until `until`: each is due an interval after the last
/// one, and late by the next of `late`.
fn turns(until: Duration, late: &[Duration]) -> Vec<Duration> {
    let mut last = Duration::ZERO;
    late.iter()
        .cycle()
        .map(|late| {
            last += PROBE_INTERVAL + *late;
            last
        })
        .take_while(|turn| *turn <= until)
        .collect()
}

/// How often one kind of work begins, and how long it takes as shares of its
/// signal's minimum.
#[derive(Clone, Debug)]
struct Usual {
    a_second: u64,
    /// Where between two evenly spaced moments a piece begins, and its share.
    pieces: Vec<(f64, f64)>,
}

/// Often too few for a p99, and often enough.
fn usual() -> impl Strategy<Value = Usual> {
    let a_second = prop_oneof![0u64..=10, 40u64..=60];
    let share = prop_oneof![Just(0.0), 0.0f64..=1.0, Just(1.0)];
    (
        a_second,
        prop::collection::vec((0.0f64..1.0, share), 1..=30),
    )
        .prop_map(|(a_second, pieces)| Usual { a_second, pieces })
}

/// Work that never takes longer than its minimum, on all signals. In the first
/// `idle` ticks it is plentiful and takes no time at all, which teaches the
/// engine the lowest baselines there are.
fn usual_work(kinds: &[Usual; 3], ticks: &[Duration], idle: usize) -> Vec<Piece> {
    let mut pieces = Vec::new();
    for (kind, usual) in Kind::ALL.into_iter().zip(kinds) {
        let mut began = Duration::ZERO;
        for (index, tick) in ticks.iter().enumerate() {
            let length = *tick - began;
            let count = if index < idle {
                120
            } else {
                (usual.a_second as f64 * length.as_secs_f64()) as u64
            };
            for place in 0..count {
                let (offset, share) = usual.pieces[place as usize % usual.pieces.len()];
                let begins = began + length.mul_f64((place as f64 + offset) / count as f64);
                let share = if index < idle { 0.0 } else { share };
                pieces.push(Piece {
                    kind,
                    begins,
                    ends: Some(begins + kind.spec().minimum.mul_f64(share)),
                    fails: false,
                });
            }
            began = *tick;
        }
    }
    pieces
}

/// For each tick, how many samples of one signal there are and how many of
/// them are longer than its minimum: of what ended since the tick before, and
/// of what is under way.
#[derive(Clone, Copy, Debug, Default)]
struct Tally {
    ended: u64,
    ended_long: u64,
    under_way: u64,
    under_way_long: u64,
}

/// Whether an engine with these samples keeps up: in every window at most one
/// in a hundred is long, or of the samples under way at most one where the
/// window has fewer than a hundred.
fn keeps_up(tallies: &[Tally]) -> bool {
    (0..tallies.len()).all(|tick| {
        let window = &tallies[tick.saturating_sub(2)..=tick];
        let now = tallies[tick];
        let samples = now.under_way + window.iter().map(|tick| tick.ended).sum::<u64>();
        let long = now.under_way_long + window.iter().map(|tick| tick.ended_long).sum::<u64>();
        if samples >= 100 {
            100 * long <= samples
        } else {
            now.under_way_long <= 1
        }
    })
}

/// The tick at which something that happened at `at` is first seen.
fn seen_at(ticks: &[Duration], at: Duration) -> usize {
    ticks.partition_point(|tick| *tick < at)
}

fn work_tallies(ticks: &[Duration], pieces: &[Piece], kind: Kind) -> Vec<Tally> {
    let mut tallies = vec![Tally::default(); ticks.len()];
    let is_long = |took: Duration| u64::from(took > kind.spec().minimum);
    for piece in pieces.iter().filter(|piece| piece.kind == kind) {
        let ends = piece.ends.unwrap_or(Duration::MAX);
        let ended = seen_at(ticks, ends);
        for tick in seen_at(ticks, piece.begins)..ended {
            tallies[tick].under_way += 1;
            tallies[tick].under_way_long += is_long(ticks[tick] - piece.begins);
        }
        if let Some(tally) = tallies.get_mut(ended) {
            tally.ended += 1;
            tally.ended_long += is_long(ends - piece.begins);
        }
    }
    tallies
}

fn failure_tallies(ticks: &[Duration], pieces: &[Piece]) -> Vec<Tally> {
    let mut tallies = vec![Tally::default(); ticks.len()];
    for piece in pieces.iter().filter(|piece| piece.kind == Kind::Commit) {
        let ended = piece.ends.map(|ends| seen_at(ticks, ends));
        if let Some(tally) = ended.and_then(|tick| tallies.get_mut(tick)) {
            tally.ended += 1;
            tally.ended_long += u64::from(piece.fails);
        }
    }
    tallies
}

/// An engine that keeps up, with as much slow and failed work as that allows.
fn keeping_up() -> impl Strategy<Value = Stream> {
    let slow_piece = (
        prop::sample::select(Kind::ALL.to_vec()),
        0.0f64..1.0,
        // How many minimums it takes; the last kind never ends.
        prop_oneof![(1.0f64..=40.0).prop_map(Some), Just(None)],
    );
    (
        prop::array::uniform3(usual()),
        prop::collection::vec(1_000u64..=2_000, 6..=12),
        0usize..=4,
        prop::collection::vec(slow_piece, 0..=12),
        any_lateness(),
        prop::collection::vec(any::<prop::sample::Index>(), 0..=6),
        prop_oneof![0u64..=40, 0u64..=2_000],
    )
        .prop_map(
            |(kinds, gaps_ms, idle, slow, late, failures, starts_a_tick)| {
                let ticks = ticks(&gaps_ms);
                let end = *ticks.last().expect("some ticks");
                let mut pieces = usual_work(&kinds, &ticks, idle);
                for (kind, begins, minimums) in slow {
                    let begins = end.mul_f64(begins);
                    let ends = minimums.map(|times| begins + kind.spec().minimum.mul_f64(times));
                    let fails = false;
                    pieces.push(Piece {
                        kind,
                        begins,
                        ends,
                        fails,
                    });
                    if !keeps_up(&work_tallies(&ticks, &pieces, kind)) {
                        pieces.pop();
                    }
                }
                for failure in failures {
                    if pieces.is_empty() {
                        break;
                    }
                    let index = failure.index(pieces.len());
                    let failed_before = std::mem::replace(&mut pieces[index].fails, true);
                    if !keeps_up(&failure_tallies(&ticks, &pieces)) {
                        pieces[index].fails = failed_before;
                    }
                }
                Stream {
                    pieces,
                    turns: turns(end, &late),
                    starts: vec![starts_a_tick; ticks.len()],
                    ticks,
                }
            },
        )
}

/// One stall: how long after a tick it begins, and the pieces of each kind it
/// holds up. Of each it says at which share of the stall's second it passes
/// its minimum, and at which share of what is then left it ends.
#[derive(Clone, Debug)]
struct Stall {
    ticks_later: usize,
    after_tick: f64,
    pieces: [Vec<(f64, f64)>; 3],
}

fn stall() -> impl Strategy<Value = Stall> {
    let shares = || (0.0f64..1.0, 0.0f64..1.0);
    let pieces = prop_oneof![
        1 => prop::collection::vec(shares(), 0..=0),
        2 => prop::collection::vec(shares(), 1..=150),
    ];
    (0usize..=2, 0.0f64..1.0, prop::array::uniform3(pieces)).prop_map(
        |(ticks_later, after_tick, pieces)| Stall {
            ticks_later,
            after_tick,
            pieces,
        },
    )
}

/// Work within its minimums, but for up to three stalls of less than a second
/// with five ticks or more between them.
fn with_short_stalls() -> impl Strategy<Value = Stream> {
    const SECOND: Duration = Duration::from_secs(1);
    (
        prop::array::uniform3(usual()),
        // Enough ticks for three stalls and what they leave in the window.
        prop::collection::vec(1_000u64..=1_500, 30),
        0usize..=4,
        prop::collection::vec(stall(), 1..=3),
        any_lateness(),
        prop_oneof![0u64..=40, 0u64..=1_000],
    )
        .prop_map(|(kinds, gaps_ms, idle, stalls, late, starts_a_tick)| {
            let ticks = ticks(&gaps_ms);
            let mut pieces = usual_work(&kinds, &ticks, idle);
            // Late enough that a stalled commit begins after the engine does.
            let mut free_from = idle.max(1);
            for stall in stalls {
                let tick = free_from + stall.ticks_later;
                let length = ticks[tick + 1] - ticks[tick];
                let from = ticks[tick] + length.mul_f64(stall.after_tick);
                let until = from + SECOND;
                for (kind, held_up) in Kind::ALL.into_iter().zip(&stall.pieces) {
                    for (passes, ends) in held_up {
                        let passes = from + SECOND.mul_f64(*passes);
                        let ends = passes + (until - passes).mul_f64(*ends);
                        pieces.push(Piece {
                            kind,
                            begins: passes - kind.spec().minimum,
                            ends: Some(ends),
                            fails: false,
                        });
                    }
                }
                // Five whole ticks later at the earliest.
                free_from = seen_at(&ticks, until) + 4;
            }
            Stream {
                pieces,
                turns: turns(*ticks.last().expect("some ticks"), &late),
                starts: vec![starts_a_tick; ticks.len()],
                ticks,
            }
        })
}

/// Any work, most often an overload and then a recovery, and how late the
/// probe's turns are.
fn any_work_and_lateness() -> impl Strategy<Value = (Stream, Vec<Duration>)> {
    let piece = (
        prop::sample::select(Kind::ALL.to_vec()),
        prop_oneof![3 => 0u64..=5_000, 1 => 0u64..=70_000],
        prop_oneof![0u64..=100, 0u64..=10_000],
        any::<bool>(),
    );
    let gap_ms = 1_000u64..=1_050;
    (
        // Often long enough for the 60 quiet ticks that open a limit.
        prop_oneof![
            prop::collection::vec(gap_ms.clone(), 6..=20),
            prop::collection::vec(gap_ms, 80..=90),
        ],
        prop::collection::vec(piece, 0..=60),
        prop_oneof![0u64..=40, 0u64..=1_000],
        any::<prop::sample::Index>(),
        any_lateness(),
    )
        .prop_map(|(gaps_ms, pieces, starts_a_tick, starts_until, late)| {
            let ticks = ticks(&gaps_ms);
            let pieces = pieces
                .into_iter()
                .map(|(kind, begins_ms, lasts_ms, fails)| {
                    let begins = Duration::from_millis(begins_ms);
                    Piece {
                        kind,
                        begins,
                        ends: Some(begins + Duration::from_millis(lasts_ms)),
                        fails,
                    }
                })
                .collect();
            let stream = Stream {
                pieces,
                turns: Vec::new(),
                starts: vec![starts_a_tick; starts_until.index(ticks.len())],
                ticks,
            };
            (stream, late)
        })
}

/// A kind of work, and pieces of it that began so long before the moment from
/// which none ends.
fn stuck() -> impl Strategy<Value = (Kind, Vec<Duration>)> {
    let before = || (0u64..=2_000_000).prop_map(Duration::from_micros);
    (
        prop::sample::select(Kind::ALL.to_vec()),
        prop_oneof![
            prop::collection::vec(before(), 2..=5),
            prop::collection::vec(before(), 2..=150),
        ],
    )
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    // Feature: load-driven-admission, Property 13: An engine that keeps up never refuses a start
    #[test]
    fn an_engine_that_keeps_up_never_refuses_a_start(stream in keeping_up()) {
        for kind in Kind::ALL {
            let tallies = work_tallies(&stream.ticks, &stream.pieces, kind);
            prop_assert!(keeps_up(&tallies), "{kind:?}: {tallies:?}");
        }
        stream.overloads_nothing()?;
    }

    // Feature: load-driven-admission, Property 18: One short stall refuses no start
    #[test]
    fn one_short_stall_refuses_no_start(stream in with_short_stalls()) {
        stream.overloads_nothing()?;
    }

    // Feature: load-driven-admission, Property 21: Work that never ends is seen
    #[test]
    fn work_that_never_ends_is_seen(
        (kind, began) in stuck(),
        // When the history's pieces begin and how long they take, as shares of
        // the time before the moment: any work at all.
        history in prop::collection::vec((0.0f64..1.0, 0.0f64..1.0), 0..=400),
        gaps_ms in prop::collection::vec(1_000u64..=3_000, 8..=14),
        moment in 0.0f64..1.0,
    ) {
        let ticks = ticks(&gaps_ms);
        // Past the longest head start, with at least six ticks to come.
        let moment = Duration::from_secs(2) + (ticks[1] - Duration::from_secs(2)).mul_f64(moment);
        let mut stream = Stream { ticks, ..Stream::default() };
        for (begins, lasts) in history {
            let begins = moment.mul_f64(begins);
            let ends = Some(begins + (moment - begins).mul_f64(lasts));
            stream.pieces.push(Piece { kind, begins, ends, fails: false });
        }
        for before in began {
            let begins = moment - before;
            stream.pieces.push(Piece { kind, begins, ends: None, fails: false });
        }
        let signal = kind.spec();
        let highest_target = LatencyHistogram::bucket_end(signal.ceiling);
        let first = seen_at(&stream.ticks, moment) + 3;
        let ticks = stream.ticks.clone();
        let mut judged = 0;
        stream.run(|tick, seen| {
            if tick < first || ticks[tick] - moment <= highest_target {
                return Ok(());
            }
            let reading = seen
                .readings
                .iter()
                .find(|reading| reading.signal == signal.name)
                .expect("every signal is read");
            prop_assert!(reading.is_over_target(), "tick {tick}: {reading:?}");
            judged += 1;
            Ok(())
        })?;
        prop_assert!(judged > 0, "no tick to judge");
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    // Feature: load-driven-admission, Property 23: The scheduling delay decides nothing
    #[test]
    fn the_scheduling_delay_decides_nothing((mut stream, late) in any_work_and_lateness()) {
        let end = *stream.ticks.last().expect("some ticks");
        stream.turns = turns(end, &[Duration::ZERO]);
        let mut on_time = Vec::new();
        stream.run(|_, seen| {
            on_time.push(seen);
            Ok(())
        })?;
        stream.turns = turns(end, &late);
        stream.run(|tick, seen| {
            let expected = &on_time[tick];
            prop_assert_eq!(seen.decision, expected.decision, "tick {}: {:?}", tick, seen.readings);
            prop_assert_eq!(seen.limit, expected.limit, "tick {}", tick);
            prop_assert_eq!(seen.overloaded, expected.overloaded, "tick {}", tick);
            prop_assert_eq!(seen.refused, expected.refused, "tick {}", tick);
            Ok(())
        })?;
    }
}

#[test]
fn one_commit_that_never_ends_says_nothing_about_a_quiet_node() {
    // 20 starts a second, each with one commit of 10 ms.
    let commit = |begins, ends| Piece {
        kind: Kind::Commit,
        begins,
        ends,
        fails: false,
    };
    let mut pieces: Vec<Piece> = (0..200)
        .map(|index| {
            // Never under way at a tick.
            let begins = Duration::from_millis(50 * index + 20);
            commit(begins, Some(begins + Duration::from_millis(10)))
        })
        .collect();
    pieces.push(commit(Duration::from_millis(1), None));
    let stream = Stream {
        pieces,
        turns: turns(Duration::from_secs(10), &[Duration::ZERO]),
        ticks: ticks(&[1_000; 10]),
        starts: vec![20; 10],
    };
    stream
        .run(|_, seen| {
            prop_assert_eq!(seen.decision, Decision::Open);
            prop_assert_eq!(seen.refused, 0);
            prop_assert_eq!(seen.readings[2].signal, "commit_time");
            prop_assert_eq!(seen.readings[2].value, None);
            Ok(())
        })
        .expect("nothing is refused");
}
