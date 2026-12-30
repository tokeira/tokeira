//! When a background loop looks at a part of its work again.
//!
//! A loop looks after many parts: shards, streams, partitions or task queues. A part with work
//! keeps the loop's pace. One without any rests, which means that it is looked at only when
//! something was written there, when a time has come, or for safety. The safety looks find work
//! whose wake-up was lost. They begin a second apart and spread out to one a minute.
//!
//! [`LookTimes`] is that rule for one part. It reads no clock and no store: the loop tells it
//! what happened and when, on whichever clock the loop reads.

use std::{ops::Add, time::Duration};

/// How long a part rests after the first look that found nothing, unless the pace is longer.
const FIRST_REST: Duration = Duration::from_secs(1);

/// How long a part rests at most. Work whose wake-up was lost waits no longer than this.
const LONGEST_REST: Duration = Duration::from_secs(60);

/// How far ahead a look asks for the time of the next work.
///
/// A part never rests for longer than a minute, so a time further away wouldn't change when
/// the next look is. A later look finds it. That one comes before the range ends. A look takes
/// time itself, and the rest counts from its end, so with a range of one minute every look
/// would cut the rest after it short.
pub const LOOK_AHEAD: Duration = LONGEST_REST.saturating_mul(2);

/// When a loop looks at one part of its work again. It knows no store and no clock.
///
/// The loop calls [`begin`](Self::begin) before each look, and after it either
/// [`busy`](Self::busy) or [`nothing`](Self::nothing). It can call [`wake`](Self::wake) at any
/// time, also during a look.
///
/// ```
/// use std::time::Duration;
///
/// use tokeira_clock::look_times::LookTimes;
///
/// let second = Duration::from_secs(1);
/// // The times of this example count from the start of the loop.
/// let mut part = LookTimes::new(second, second, Duration::ZERO);
/// part.begin(part.next());
/// part.nothing(Duration::ZERO, None);
/// assert_eq!(part.next(), second);
/// part.begin(second);
/// part.nothing(second, None);
/// assert_eq!(part.next(), 3 * second);
/// // Something was written, and the last look is more than the shortest distance ago.
/// part.wake(2 * second);
/// assert_eq!(part.next(), 2 * second);
/// ```
#[derive(Clone, Debug)]
pub struct LookTimes<T> {
    pace: Duration,
    distance: Duration,
    /// When the last look began, or when it ended if it found nothing. The next look keeps its
    /// distance from here.
    last: T,
    /// When the next look is if nothing brings it forward.
    planned: T,
    /// The earliest wake-up that no look has answered. A later one may be merged into it: see
    /// [`wake`](Self::wake).
    wake: Option<T>,
    /// The next time at which there will be work, as the last look that found nothing saw it.
    due: Option<T>,
    /// How long the part rests since the last look, if that found nothing.
    rest: Option<Duration>,
    /// Whether a wake-up or a due time led to the look that is under way or was the last.
    called: bool,
}

impl<T: Copy + Ord + Add<Duration, Output = T>> LookTimes<T> {
    /// A part that nobody has looked at. It is due at `now`.
    ///
    /// `pace` is how far apart the looks at a part with work are. `distance` is how close a
    /// wake-up or a due time may bring the next look to the last one. It is at most the pace.
    ///
    /// A distance is measured from the time of the last look. So a loop that has one counts,
    /// where it can, on a clock that never goes back. On another clock a wake-up can wait for
    /// as long as [`longest_wait`](Self::longest_wait).
    pub fn new(pace: Duration, distance: Duration, now: T) -> Self {
        Self {
            pace,
            distance,
            last: now,
            planned: now,
            wake: None,
            due: None,
            rest: None,
            called: false,
        }
    }

    /// When to look next. A time that is past means at once.
    pub fn next(&self) -> T {
        let Some(called) = self.wake.into_iter().chain(self.due).min() else {
            return self.planned;
        };
        // Without a distance the last look plays no part. Its time is no lower bound: a clock
        // that was put back since then would hold up work that is due by the new time.
        let called = if self.distance.is_zero() {
            called
        } else {
            called.max(self.last + self.distance)
        };
        self.planned.min(called)
    }

    /// How far ahead `next` can be at most while the part rests. A loop that reads a wall clock
    /// never waits longer, so a clock that is put back can't make a rest longer than a minute.
    pub fn longest_wait(&self) -> Duration {
        LONGEST_REST
    }

    /// Whether the last look found nothing.
    pub fn rests(&self) -> bool {
        self.rest.is_some()
    }

    /// A look begins. It sees all that was committed before.
    ///
    /// That answers the wake-ups whose time has come, and no others. What a commit writes from
    /// now on the look may miss, so a wake-up that comes during it leads to another look.
    pub fn begin(&mut self, now: T) {
        self.last = now;
        self.called = false;
        for at in [&mut self.wake, &mut self.due] {
            if at.take_if(|at| *at <= now).is_some() {
                self.called = true;
            }
        }
    }

    /// The look found work, failed or was given up. The loop's own rule says when the next one
    /// is.
    ///
    /// A loop that must be on time for work that is due before `next` puts that time into
    /// `next`. The look may have answered the only wake-up that stood for it.
    pub fn busy(&mut self, next: T) {
        self.planned = next;
        self.rest = None;
    }

    /// The look found nothing. `due` is the next time at which there will be work, if known. It
    /// need not be told if it is more than [`LOOK_AHEAD`] after the beginning of the look.
    ///
    /// The part rests no longer than to the end of that range, because the look says nothing
    /// of what is due behind it. So neither a look that takes long nor a clock that is put
    /// forward meanwhile hides a due time. But the shortest distance between two looks comes
    /// first: if the range ends before that is over, the part rests until it is over.
    pub fn nothing(&mut self, now: T, due: Option<T>) {
        let rest = match self.rest {
            // Nobody asked for this look, and it found nothing either.
            Some(rest) if !self.called => rest * 2,
            _ => FIRST_REST.max(self.pace),
        };
        let rest = rest.min(LONGEST_REST);
        // `last` is still when the look began, and its range counts from there.
        let range_end = self.last + LOOK_AHEAD;
        self.last = now;
        self.planned = (now + rest).min(range_end).max(now + self.distance);
        self.due = due;
        self.rest = Some(rest);
    }

    /// There is something that a look at `at` or later finds.
    ///
    /// Of two wake-ups only the earlier is remembered. Nothing is lost by that. If the later
    /// one's row is committed after the look for the earlier one begins, it wakes the part
    /// again. If it is committed before, the look sees the row, and either finds work or
    /// reports when the row is due.
    pub fn wake(&mut self, at: T) {
        self.wake = Some(self.wake.map_or(at, |earlier| earlier.min(at)));
    }
}

#[cfg(test)]
mod tests {
    use proptest::{collection::vec, prelude::*};

    use super::*;

    const SECOND: Duration = Duration::from_secs(1);

    /// The unit of the generated times. It is coarse, so that they often coincide.
    const TICK: Duration = Duration::from_millis(100);

    fn seconds(seconds: u64) -> Duration {
        Duration::from_secs(seconds)
    }

    /// A part whose looks have found nothing for so long that they are a minute apart.
    fn rested(pace: Duration, distance: Duration) -> LookTimes<Duration> {
        let mut part = LookTimes::new(pace, distance, Duration::ZERO);
        for _ in 0..8 {
            let now = part.next();
            part.begin(now);
            part.nothing(now, None);
        }
        assert_eq!(part.next(), part.last + LONGEST_REST);
        part
    }

    #[test]
    fn looks_that_find_nothing_spread_out_to_one_a_minute() {
        for (pace, waits) in [
            (2 * TICK, [1, 2, 4, 8, 16, 32, 60, 60]),
            (seconds(2), [2, 4, 8, 16, 32, 60, 60, 60]),
        ] {
            let mut part = LookTimes::new(pace, Duration::ZERO, seconds(100));
            assert_eq!(part.next(), seconds(100));
            assert!(!part.rests());
            for wait in waits {
                let now = part.next();
                part.begin(now);
                part.nothing(now, None);
                assert!(part.rests());
                assert_eq!(part.next(), now + seconds(wait));
            }
            let now = part.next();
            part.begin(now);
            part.busy(now + pace);
            assert!(!part.rests());
            assert_eq!(part.next(), now + pace);
            part.begin(now + pace);
            part.nothing(now + pace, None);
            assert_eq!(part.next(), now + pace + seconds(waits[0]));
        }
    }

    #[test]
    fn a_wake_up_keeps_the_shortest_distance_and_starts_the_waits_again() {
        let mut part = rested(SECOND, SECOND);
        let last = part.last;
        part.wake(last + 3 * TICK);
        assert_eq!(part.next(), last + SECOND);
        part.begin(last + SECOND);
        part.nothing(last + SECOND, None);
        assert_eq!(part.next(), last + 2 * SECOND);

        let mut part = rested(SECOND, SECOND);
        part.wake(part.last + seconds(20));
        assert_eq!(part.next(), part.last + seconds(20));
    }

    #[test]
    fn a_wake_up_during_a_look_leads_to_another() {
        let mut part = rested(2 * TICK, Duration::ZERO);
        let now = part.next();
        part.begin(now);
        part.wake(now + TICK);
        part.nothing(now + 2 * TICK, None);
        // That is past, so the look comes at once.
        assert_eq!(part.next(), now + TICK);
    }

    #[test]
    fn a_wake_up_for_later_outlasts_a_look() {
        let mut part = rested(SECOND, SECOND);
        let now = part.next();
        part.wake(now + seconds(10));
        part.begin(now);
        part.nothing(now, None);
        assert_eq!(part.next(), now + seconds(10));
        part.begin(now + seconds(10));
        part.busy(now + seconds(11));
        assert_eq!(part.next(), now + seconds(11));

        // A look that failed can't say what is due, so only the wake-up stands for it.
        let mut part = LookTimes::new(2 * TICK, Duration::ZERO, Duration::ZERO);
        part.wake(seconds(2));
        part.begin(Duration::ZERO);
        part.busy(seconds(5));
        assert_eq!(part.next(), seconds(2));
    }

    #[test]
    fn a_due_time_ends_a_rest_at_that_moment() {
        let mut part = rested(2 * TICK, Duration::ZERO);
        let now = part.next();
        part.begin(now);
        part.nothing(now, Some(now + seconds(59)));
        assert_eq!(part.next(), now + seconds(59));
        // A look before that time says anew what is due.
        part.begin(now + seconds(30));
        part.nothing(now + seconds(30), None);
        assert_eq!(part.next(), now + seconds(90));
    }

    // Each look tells only what is due within its range, and also takes a while.
    #[test]
    fn work_that_a_look_does_not_tell_of_is_found_on_time_by_a_later_one() {
        let (rest, range) = (LONGEST_REST, LOOK_AHEAD);
        // A clock that is put forward during a look makes it long as well.
        for takes in [0, 1, 59, 90, 150].map(seconds) {
            for after in [rest + TICK, range, range + TICK, 10 * rest] {
                let mut part = rested(2 * TICK, Duration::ZERO);
                let first = part.next();
                let due = first + after;
                let (mut now, mut ended) = (first, first);
                while now < due {
                    let began = now;
                    part.begin(began);
                    ended = began + takes;
                    part.nothing(ended, (due <= began + range).then_some(due));
                    now = part.next().max(ended);
                    if began == first {
                        // The rest is the same whether the look has told the time or not.
                        let planned = (ended + rest).min(first + range);
                        assert_eq!(now, due.min(planned).max(ended));
                    }
                }
                // It is late only by what was left of a look that was under way.
                assert_eq!(
                    now,
                    due.max(ended),
                    "due after {after:?}, looks of {takes:?}"
                );
            }
        }
    }

    #[test]
    fn the_shortest_distance_comes_before_the_end_of_the_range() {
        // The look takes two minutes but 200 ms, so its range ends before the next may begin.
        let takes = Duration::from_millis(119_800);
        for (distance, next) in [(SECOND, 120_800), (Duration::ZERO, 120_000)] {
            let mut part = LookTimes::new(SECOND, distance, Duration::ZERO);
            part.begin(Duration::ZERO);
            part.nothing(takes, None);
            assert_eq!(part.next(), Duration::from_millis(next));
        }
    }

    #[test]
    fn a_clock_that_is_put_back_delays_no_known_time_of_a_part_without_a_distance() {
        let mut part = LookTimes::new(2 * TICK, Duration::ZERO, seconds(100));
        part.begin(seconds(100));
        part.nothing(seconds(100), None);
        assert_eq!(part.next(), seconds(101));
        // The clock says 0 now, and a timer is written that is due in a second.
        part.wake(SECOND);
        assert_eq!(part.next(), SECOND);

        // A look that began before the clock was put back can also report such a time.
        part.begin(seconds(100));
        part.nothing(seconds(100), Some(SECOND));
        assert_eq!(part.next(), SECOND);

        // With a distance the last look counts, and the loop's longest wait bounds the rest.
        let mut part = LookTimes::new(SECOND, SECOND, seconds(100));
        part.begin(seconds(100));
        part.nothing(seconds(100), None);
        part.wake(SECOND);
        assert_eq!(part.next(), seconds(101));
    }

    #[test]
    fn a_clock_that_is_put_back_makes_no_rest_longer_than_a_minute() {
        let part = rested(2 * TICK, Duration::ZERO);
        let put_back = part.last - seconds(100);
        assert!(part.next() - put_back > part.longest_wait());
        assert_eq!(part.longest_wait(), seconds(60));
        let mut part = part;
        part.begin(put_back + part.longest_wait());
        part.nothing(put_back + part.longest_wait(), None);
        assert!(part.next() <= put_back + 2 * part.longest_wait());
    }

    /// A row that a loop looks for. A commit writes it, and the part is woken for the moment
    /// from which it can be worked on.
    #[derive(Clone, Debug)]
    struct Row {
        at: Duration,
        /// Whether it is still there. Most rows are gone before a look finds them.
        there: bool,
    }

    #[derive(Clone, Debug)]
    enum Step {
        /// Time passes, or the clock is put forward: a part can't tell one from the other.
        Pass(u32),
        PutBack(u32),
        Write(u32),
        /// One of the rows is worked on by somebody else, or taken back.
        Gone(prop::sample::Index),
        Look {
            /// How long after its time the look begins. Without one it is before its time.
            late: Option<u32>,
            /// The rows that are written while it goes on, each with the time that passes first.
            writes: Vec<(u32, u32)>,
            /// How long it still takes then.
            takes: u32,
            outcome: Outcome,
        },
    }

    #[derive(Clone, Copy, Debug)]
    enum Outcome {
        /// The look says what it saw. It may also know a time that no wake-up has told.
        Honest {
            finishes: bool,
            other_due: Option<u32>,
        },
        /// The loop's own rule says when the next look is.
        Fails { next: u32 },
    }

    fn step() -> impl Strategy<Value = Step> {
        // Mostly short times, and some beyond a minute.
        let time = || prop_oneof![4 => 0_u32..30, 1 => 0_u32..900];
        // Mostly no time, and sometimes more than a look asks ahead.
        let long = || prop_oneof![6 => Just(0), 1 => 0_u32..3_000];
        let outcome = prop_oneof![
            4 => (any::<bool>(), prop::option::weighted(0.2, time()))
                .prop_map(|(finishes, other_due)| Outcome::Honest { finishes, other_due }),
            1 => time().prop_map(|next| Outcome::Fails { next }),
        ];
        prop_oneof![
            4 => (time(), long()).prop_map(|(passes, more)| Step::Pass(passes + more)),
            1 => time().prop_map(Step::PutBack),
            8 => (time(), long()).prop_map(|(after, more)| Step::Write(after + more)),
            4 => any::<prop::sample::Index>().prop_map(Step::Gone),
            16 => (
                prop::option::weighted(0.9, 0_u32..4),
                vec((0_u32..5, time()), 0..3),
                long(),
                outcome,
            )
                .prop_map(|(late, writes, takes, outcome)| Step::Look {
                    late,
                    writes,
                    takes,
                    outcome,
                }),
        ]
    }

    /// What has happened to a part, with nothing forgotten and nothing merged.
    ///
    /// Where a merged wake-up stood for a row that is gone, the part needn't look, but may. So
    /// the model has what must be answered and what may be, and the waits that both allow.
    struct Model {
        pace: Duration,
        distance: Duration,
        now: Duration,
        rows: Vec<Row>,
        last: Duration,
        planned: Vec<Duration>,
        rests: Vec<Duration>,
        /// Wake-ups that no look has answered. A look that answers one answers the later ones
        /// too, because they may have been merged into it.
        must: Vec<Duration>,
        /// The due time that the last look which found nothing reported.
        due: Option<Duration>,
        /// Every wake-up whose time hadn't come when a look began.
        may: Vec<Duration>,
    }

    impl Model {
        fn new(pace: Duration, distance: Duration) -> Self {
            Self {
                pace,
                distance,
                now: Duration::ZERO,
                rows: Vec::new(),
                last: Duration::ZERO,
                planned: vec![Duration::ZERO],
                rests: Vec::new(),
                must: Vec::new(),
                due: None,
                may: Vec::new(),
            }
        }

        fn write(&mut self, part: &mut LookTimes<Duration>, after: u32) {
            let at = self.now + after * TICK;
            self.rows.push(Row { at, there: true });
            self.must.push(at);
            self.may.push(at);
            part.wake(at);
        }

        fn look(
            &mut self,
            part: &mut LookTimes<Duration>,
            late: Option<u32>,
            writes: &[(u32, u32)],
            takes: u32,
            outcome: Outcome,
        ) {
            if let Some(late) = late {
                self.now = self.now.max(part.next()) + late * TICK;
            }
            let began = self.now;
            part.begin(began);
            let must_call = self.must.iter().chain(&self.due).any(|at| *at <= began);
            let may_call = must_call || self.may.iter().any(|at| *at <= began);
            self.may.retain(|at| *at > began);
            self.due = self.due.filter(|at| *at > began);
            if self.must.iter().any(|at| *at <= began) {
                self.must.clear();
            }
            let seen = self.rows.len();
            for (passes, after) in writes {
                self.now += *passes * TICK;
                self.write(part, *after);
            }
            self.now += takes * TICK;

            let there = self.rows[..seen].iter_mut().filter(|row| row.there);
            let (found, later): (Vec<_>, Vec<_>) = there.partition(|row| row.at <= began);
            let next = match outcome {
                Outcome::Fails { next } => Some(self.now + next * TICK),
                Outcome::Honest { finishes, .. } if !found.is_empty() => {
                    for row in found {
                        row.there = !finishes;
                    }
                    Some(self.now + self.pace)
                }
                Outcome::Honest { .. } => None,
            };
            if let Some(next) = next {
                part.busy(next);
                self.last = began;
                self.planned = vec![next];
                self.rests.clear();
                return;
            }

            let other = match outcome {
                Outcome::Honest { other_due, .. } => other_due.map(|due| self.now + due * TICK),
                Outcome::Fails { .. } => None,
            };
            // A look tells nothing of a row that is due behind its range.
            let range_end = began + LOOK_AHEAD;
            let told = later.iter().map(|row| row.at).filter(|at| *at <= range_end);
            self.due = told.chain(other).min();
            part.nothing(self.now, self.due);
            let first = SECOND.max(self.pace);
            let mut rests = Vec::new();
            if may_call || self.rests.is_empty() {
                rests.push(first);
            }
            if !must_call {
                rests.extend(self.rests.iter().map(|rest| (*rest * 2).min(seconds(60))));
            }
            self.rests = rests;
            self.last = self.now;
            let nearest = self.now + self.distance;
            let planned = |rest: &Duration| (self.now + *rest).min(range_end).max(nearest);
            self.planned = self.rests.iter().map(planned).collect();
        }

        fn check(&self, part: &LookTimes<Duration>) -> Result<(), TestCaseError> {
            let next = part.next();
            // Without a distance the last look holds nothing up, whatever the clock said then.
            let called = |at: &Duration| match self.distance {
                Duration::ZERO => *at,
                distance => (*at).max(self.last + distance),
            };
            let must = self.must.iter().chain(&self.due).map(called).min();
            let may = self.may.iter().map(called);
            // The earliest and the latest that the table allows. They are the same unless a
            // wake-up was merged whose row is gone.
            let latest = self.planned.iter().copied().max().into_iter().chain(must);
            let earliest = self.planned.iter().copied().chain(must).chain(may).min();
            let (latest, earliest) = (latest.min().unwrap(), earliest.unwrap());
            prop_assert!(next >= earliest, "{next:?} is before {earliest:?}");
            prop_assert!(next <= latest, "{next:?} is after {latest:?}");
            prop_assert_eq!(part.rests(), !self.rests.is_empty());
            if part.rests() {
                prop_assert!(next <= self.last + part.longest_wait());
                prop_assert!(
                    self.distance.is_zero() || next >= self.last + self.distance,
                    "{next:?} is too close to {:?}",
                    self.last
                );
                for row in self.rows.iter().filter(|row| row.there) {
                    prop_assert!(next <= called(&row.at), "{next:?} is too late for {row:?}");
                }
            }
            Ok(())
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(2_000))]

        // Feature: quiet-scanners, Property 1
        // The next look is the one that the outcomes, the wake-ups and the due times ask for.
        #[test]
        fn the_next_look_is_the_one_that_was_asked_for(
            (pace, distance) in (1_u32..25).prop_flat_map(|pace| (Just(pace), 0..=pace)),
            steps in vec(step(), 1..60),
        ) {
            let (pace, distance) = (pace * TICK, distance * TICK);
            let mut part = LookTimes::new(pace, distance, Duration::ZERO);
            let mut model = Model::new(pace, distance);
            model.check(&part)?;
            for step in steps {
                match step {
                    Step::Pass(ticks) => model.now += ticks * TICK,
                    Step::PutBack(ticks) => model.now = model.now.saturating_sub(ticks * TICK),
                    Step::Write(after) => model.write(&mut part, after),
                    Step::Gone(row) => if !model.rows.is_empty() {
                        let row = row.index(model.rows.len());
                        model.rows[row].there = false;
                    },
                    Step::Look { late, writes, takes, outcome } => {
                        model.look(&mut part, late, &writes, takes, outcome);
                    }
                }
                model.check(&part)?;
            }
        }
    }
}
