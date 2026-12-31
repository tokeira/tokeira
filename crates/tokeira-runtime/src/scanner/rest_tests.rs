//! When a shard is looked at again: at rest, in trouble, and when the wall clock jumps.

use std::{pin::pin, time::Duration};

use metrics_util::debugging::DebuggingRecorder;
use proptest::prelude::*;
use tokeira_types::ShardEpoch;
use tokio::time::Instant;

use super::*;
use crate::{
    loop_counts::{at_rest, loop_counts},
    runtime::repair_tests::{Point, Repo},
    test_clock::TestClock,
};

const SECOND: Duration = Duration::from_secs(1);
/// The shard that has the timers and the trouble. The others have neither.
const BUSY: ShardId = ShardId(0);
/// Few enough that a test can have more due timers than this.
const PAGE: usize = 2;

/// A wall clock that goes with tokio's until a test sets it.
#[derive(Debug, Default)]
struct WallClock {
    steady: TestClock,
    ahead: Mutex<time::Duration>,
}

impl WallClock {
    fn jump(&self, by: time::Duration) {
        *self.ahead.lock().unwrap() += by;
    }
}

impl Clock for WallClock {
    fn now(&self) -> OffsetDateTime {
        self.steady.now() + *self.ahead.lock().unwrap()
    }
}

#[derive(Clone, Copy, Debug)]
struct Look {
    /// On tokio's clock, since the start.
    at: Duration,
    shard: ShardId,
    /// Whether a timer was due, or the timers couldn't be listed.
    found: bool,
}

/// The scanner's loop, gone through by hand, so that the test knows when each look was.
struct Scanner {
    repo: Repo,
    owner: Arc<RwLock<ShardOwner>>,
    clock: WallClock,
    cancel: CancellationToken,
    pass: TimerPass,
    start: Instant,
    looks: Vec<Look>,
    /// Each timer that fired, and when on tokio's clock.
    fired: Mutex<Vec<(String, Duration)>>,
    /// While this is set, every command fails.
    refuse: bool,
}

impl Scanner {
    fn new(shards: u32) -> Self {
        let mut owner = ShardOwner::new(shards);
        for shard in (0..shards).map(ShardId) {
            owner.record_acquired(shard, ShardEpoch(1));
            owner.mark_active(shard);
        }
        let repo = Repo::default();
        *repo.timer_fixture.lock().unwrap() = Some([(BUSY, Vec::new())].into());
        Self {
            repo,
            owner: Arc::new(RwLock::new(owner)),
            clock: WallClock::default(),
            cancel: CancellationToken::new(),
            pass: TimerPass::new(PACE),
            start: Instant::now(),
            looks: Vec::new(),
            fired: Mutex::default(),
            refuse: false,
        }
    }

    /// Go on for `time`, with the looks that are due at its end.
    async fn go_on(&mut self, time: Duration) {
        let end = Instant::now() + time;
        loop {
            let wait = self.pass.plan(&self.owner, &self.clock);
            assert!(wait <= PACE, "the loop compares its clock at the pace");
            let left = end - Instant::now();
            if wait > left {
                return tokio::time::advance(left).await;
            }
            tokio::time::advance(wait).await;
            self.look().await;
        }
    }

    /// One round of the loop, at the shards that are due.
    async fn look(&mut self) {
        let (repo, fired, refuse) = (&self.repo, &self.fired, self.refuse);
        let unlisted = !repo.unlisted.lock().unwrap().is_empty();
        let now = self.clock.now();
        let due = rows(repo, |rows| rows.iter().any(|row| row.fire_at <= now));
        let at = self.start.elapsed();
        let submit = |timer: DueTimer, _| {
            std::future::ready(if refuse {
                Err(anyhow::anyhow!("injected refusal"))
            } else {
                rows(repo, |rows| rows.retain(|row| *row != timer));
                fired.lock().unwrap().push((timer.timer_id, at));
                Ok(())
            })
        };
        self.pass
            .run_once(
                &self.repo,
                &self.owner,
                &TimerScannerConfig {
                    max_timers_per_scan: PAGE,
                    ..TimerScannerConfig::default()
                },
                &self.clock,
                &self.cancel,
                4,
                &submit,
            )
            .await;
        let looks = std::mem::take(&mut *self.repo.timer_reads.lock().unwrap());
        self.looks.extend(looks.into_iter().map(|shard| Look {
            at,
            shard,
            found: shard == BUSY && (unlisted || due),
        }));
    }

    /// Make the look that is due, and do `meanwhile` once it has read its rows.
    async fn look_during(&mut self, meanwhile: impl FnOnce(&RwLock<ShardOwner>)) {
        let owner = self.owner.clone();
        let (read, answer) = self.repo.pause(Point::TimerPageRead);
        let meanwhile = async {
            read.await.unwrap();
            meanwhile(&owner);
            answer.send(()).unwrap();
        };
        tokio::join!(self.go_on(Duration::ZERO), meanwhile);
    }

    /// Write a timer that is due `after` now. The returned time is when it is.
    fn write(&self, id: &str, after: Duration) -> OffsetDateTime {
        let fire_at = self.clock.now() + time::Duration::try_from(after).unwrap();
        rows(&self.repo, |rows| {
            rows.push(DueTimer {
                run_key: RunKey::new(),
                timer_id: id.into(),
                fire_at,
            });
        });
        fire_at
    }

    fn announce(&self, due: OffsetDateTime) {
        self.owner.read().unwrap().timer_wake.changed(BUSY, due);
    }

    /// When the looks at `shard` were.
    fn looks_at(&self, shard: ShardId) -> Vec<Duration> {
        let looks = self.looks.iter().filter(|look| look.shard == shard);
        looks.map(|look| look.at).collect()
    }

    fn fired(&self) -> Vec<(String, Duration)> {
        self.fired.lock().unwrap().clone()
    }
}

/// The timers of [`BUSY`] in the store.
fn rows<T>(repo: &Repo, change: impl FnOnce(&mut Vec<DueTimer>) -> T) -> T {
    let mut fixture = repo.timer_fixture.lock().unwrap();
    change(fixture.as_mut().unwrap().get_mut(&BUSY).unwrap())
}

/// What keeps a shard from resting.
#[derive(Clone, Copy, Debug)]
enum Trouble {
    /// Its timers can't be listed.
    Unlisted,
    /// The commands of this many due timers fail. The announcement of the timers may be lost.
    Refused { timers: usize, announced: bool },
}

fn trouble() -> impl Strategy<Value = Trouble> {
    prop_oneof![
        Just(Trouble::Unlisted),
        (1..3 * PAGE, any::<bool>())
            .prop_map(|(timers, announced)| Trouble::Refused { timers, announced }),
    ]
}

fn millis(range: std::ops::Range<u64>) -> impl Strategy<Value = Duration> {
    range.prop_map(Duration::from_millis)
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(200))]

    // Feature: quiet-scanners, Property 4: a shard in trouble is looked at by today's pace until
    // a look succeeds and finds nothing, and the others go on resting
    #[test]
    fn trouble_keeps_the_pace_of_a_shard(
        phases in prop::collection::vec((millis(0..70_000), trouble(), millis(1..1_500)), 1..4),
        rest in millis(0..70_000),
    ) {
        runtime().block_on(async {
            let mut scanner = Scanner::new(3);
            let mut written = 0;
            for (quiet, trouble, lasts) in phases {
                scanner.go_on(quiet).await;
                match trouble {
                    Trouble::Unlisted => {
                        scanner.repo.unlisted.lock().unwrap().insert(BUSY);
                    }
                    Trouble::Refused { timers, announced } => {
                        scanner.refuse = true;
                        for _ in 0..timers {
                            let due = scanner.write(&format!("{written}"), Duration::ZERO);
                            written += 1;
                            if announced {
                                scanner.announce(due);
                            }
                        }
                        if announced {
                            let written_at = scanner.start.elapsed();
                            scanner.go_on(Duration::ZERO).await;
                            let last = scanner.looks_at(BUSY).pop();
                            prop_assert_eq!(last, Some(written_at), "it is looked at at once");
                        }
                    }
                }
                // Until a look has met with it, nobody knows of the trouble.
                let known = scanner.looks.len();
                while !scanner.looks[known..].iter().any(|look| look.found) {
                    scanner.go_on(SECOND).await;
                }
                scanner.go_on(lasts).await;
                scanner.repo.unlisted.lock().unwrap().clear();
                scanner.refuse = false;
                scanner.go_on(PACE).await;
                prop_assert_eq!(scanner.fired().len(), written, "they fire when they can");
            }
            scanner.go_on(rest).await;

            let end = scanner.start.elapsed();
            for quiet in [ShardId(1), ShardId(2)] {
                prop_assert_eq!(scanner.looks_at(quiet), at_rest(end));
            }
            let looks: Vec<_> = scanner.looks.iter().filter(|look| look.shard == BUSY).collect();
            for (index, look) in looks.iter().enumerate() {
                let next = looks.get(index + 1);
                let wait = next.map_or(end, |next| next.at) - look.at;
                // The page behind a full one is at the same time and not from the first timer on.
                let from_the_first = index == 0 || looks[index - 1].at < look.at;
                if look.found {
                    prop_assert!(wait <= PACE, "the look after {look:?} is {wait:?} later");
                } else if let Some(next) = next
                    && !next.found
                    && from_the_first
                {
                    prop_assert!(wait >= SECOND, "the shard rests after {look:?}");
                }
            }
            Ok(())
        })?;
    }
}

#[tokio::test(start_paused = true)]
async fn an_idle_minute_costs_one_look_for_each_shard() {
    let recorder = DebuggingRecorder::new();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let mut scanner = Scanner::new(32);
    // The rests have grown to a minute.
    scanner.go_on(63 * SECOND).await;
    let before = loop_counts(&recorder, BackgroundLoopLabel::Timers);
    assert_eq!(before.looks, scanner.looks.len());
    scanner.go_on(60 * SECOND).await;
    let after = loop_counts(&recorder, BackgroundLoopLabel::Timers);
    assert_eq!(after.looks, scanner.looks.len());
    assert_eq!(after.looks - before.looks, 32);
    assert_eq!(after.resting, 32);
}

// The look at the start of the rest sees a timer that this process was never told of. An
// announcement tells it of one that is written while it rests.
#[tokio::test(start_paused = true)]
async fn a_timer_that_is_due_in_the_59th_second_of_a_rest_fires_on_time() {
    let (rest_begins, due) = (63 * SECOND, 122 * SECOND);
    for announced in [false, true] {
        let mut scanner = Scanner::new(2);
        let written = rest_begins
            + if announced {
                7 * SECOND
            } else {
                Duration::ZERO
            };
        scanner.go_on(written - Duration::from_millis(1)).await;
        let at = scanner.write("timer", due - scanner.start.elapsed());
        if announced {
            scanner.announce(at);
        }
        scanner.go_on(70 * SECOND).await;
        assert_eq!(scanner.fired(), [("timer".into(), due)]);
        // It is the look for that timer, and the shard rests again after the next one.
        let mut expected = at_rest(rest_begins);
        expected.extend([due, due + PACE, due + PACE + SECOND]);
        assert_eq!(scanner.looks_at(BUSY)[..expected.len()], expected);
        assert_eq!(
            scanner.looks_at(ShardId(1)),
            at_rest(scanner.start.elapsed())
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_clock_that_is_put_forward_during_a_rest_makes_no_timer_late() {
    let mut scanner = Scanner::new(2);
    scanner.write("timer", 400 * SECOND);
    scanner.go_on(70 * SECOND).await;
    assert_eq!(scanner.looks_at(BUSY), at_rest(63 * SECOND));
    scanner.clock.jump(time::Duration::minutes(10));
    scanner.go_on(PACE).await;
    let fired = scanner.fired();
    assert_eq!(fired.len(), 1);
    assert!(fired[0].1 <= 70 * SECOND + PACE);
}

#[tokio::test(start_paused = true)]
async fn a_clock_that_is_put_back_makes_no_wait_longer_than_a_minute() {
    let hour = time::Duration::HOUR;
    for refuse in [false, true] {
        let mut scanner = Scanner::new(2);
        scanner.refuse = refuse;
        scanner.go_on(70 * SECOND).await;
        if refuse {
            // It keeps the shard at work, and by the new time it isn't due for an hour.
            let due = scanner.write("refused", Duration::ZERO);
            scanner.announce(due);
            scanner.go_on(PACE).await;
        }
        scanner.clock.jump(-hour);
        let put_back = scanner.start.elapsed();
        scanner.go_on(PACE).await;
        for shard in [BUSY, ShardId(1)] {
            let last = *scanner.looks_at(shard).last().unwrap();
            assert!(last >= put_back, "{shard:?} is looked at by the new time");
        }
        // Timers by the new time are on time.
        scanner.refuse = false;
        let written = scanner.start.elapsed();
        let due = scanner.write("timer", 90 * SECOND);
        scanner.announce(due);
        scanner.go_on(300 * SECOND).await;
        assert_eq!(scanner.fired(), [("timer".into(), written + 90 * SECOND)]);
        for shard in [BUSY, ShardId(1)] {
            let looks = scanner.looks_at(shard);
            assert!(looks.windows(2).all(|two| two[1] - two[0] <= 60 * SECOND));
        }
    }
}

// Each step leaves less than a minute until the look by the new time, so nothing shows that the
// clock was put back. The look is due 123 seconds after the start.
#[tokio::test(start_paused = true)]
async fn a_rest_ends_in_time_however_often_the_clock_is_put_back() {
    let once = vec![(113, 40)];
    let again_and_again = (80..400).step_by(10).map(|at| (at, 10)).collect();
    for steps in [once, again_and_again] {
        let mut scanner = Scanner::new(2);
        for (at, back) in steps {
            scanner.go_on(at * SECOND - scanner.start.elapsed()).await;
            scanner.clock.jump(-time::Duration::seconds(back));
        }
        scanner.go_on(400 * SECOND - scanner.start.elapsed()).await;
        for shard in [BUSY, ShardId(1)] {
            let looks = scanner.looks_at(shard);
            assert_eq!(looks[..8], at_rest(123 * SECOND), "{shard:?}");
            assert!(looks.windows(2).all(|two| two[1] - two[0] <= 60 * SECOND));
            assert!(looks[looks.len() - 1] >= 340 * SECOND);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_look_counts_from_when_its_read_is_sent() {
    let recorder = DebuggingRecorder::new();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let mut counted = 0;
    for sent in [false, true] {
        let mut scanner = Scanner::new(1);
        let cancel = scanner.cancel.clone();
        let wait = scanner.pass.plan(&scanner.owner, &scanner.clock);
        assert_eq!(wait, Duration::ZERO, "the shard is due");
        if sent {
            // The scanner stops before the answer.
            let (read, _answer) = scanner.repo.pause(Point::TimerPageRead);
            let stops = async {
                read.await.unwrap();
                cancel.cancel();
            };
            tokio::join!(scanner.look(), stops);
        } else {
            cancel.cancel();
            scanner.look().await;
        }
        assert_eq!(scanner.looks.len(), usize::from(sent));
        counted += scanner.looks.len();
        let looks = loop_counts(&recorder, BackgroundLoopLabel::Timers).looks;
        assert_eq!(looks, counted, "sent: {sent}");
    }
}

// The look has read the rows before the timer was written. So it can't answer for it.
#[tokio::test(start_paused = true)]
async fn a_timer_that_is_announced_during_a_look_leads_to_another() {
    let mut scanner = Scanner::new(1);
    let written = |owner: &RwLock<ShardOwner>| {
        let owner = owner.read().unwrap();
        owner.timer_wake.changed(BUSY, OffsetDateTime::UNIX_EPOCH);
    };
    scanner.look_during(written).await;
    assert_eq!(scanner.looks_at(BUSY), [Duration::ZERO; 2]);
}

#[tokio::test(start_paused = true)]
async fn a_shard_that_goes_away_leaves_the_gauge_and_comes_back_due() {
    let recorder = DebuggingRecorder::new();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let resting = || loop_counts(&recorder, BackgroundLoopLabel::Timers).resting;
    let mut scanner = Scanner::new(3);
    scanner.go_on(10 * SECOND).await;
    assert_eq!(resting(), 3);

    scanner.owner.write().unwrap().mark_draining(BUSY);
    scanner.go_on(SECOND).await;
    assert_eq!(resting(), 2);

    // It comes back, and goes away again during the first look at it.
    let take = |owner: &RwLock<ShardOwner>| {
        let mut owner = owner.write().unwrap();
        owner.record_acquired(BUSY, ShardEpoch(2));
        owner.mark_active(BUSY);
    };
    take(&scanner.owner);
    let looks = scanner.looks.len();
    let lose = |owner: &RwLock<ShardOwner>| owner.write().unwrap().remove(BUSY);
    scanner.look_during(lose).await;
    assert_eq!(scanner.looks.len(), looks + 1);
    assert_eq!(resting(), 2, "the look doesn't bring the shard back");

    take(&scanner.owner);
    let taken = scanner.start.elapsed();
    scanner.go_on(Duration::ZERO).await;
    assert_eq!(scanner.looks_at(BUSY).last(), Some(&taken));
    assert_eq!(resting(), 3);
    drop(scanner);
    assert_eq!(resting(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_scanner_at_rest_ends_at_once() {
    let scanner = Scanner::new(3);
    let (start, cancel) = (scanner.start, scanner.cancel);
    // Its store has no timer, and says when it was read.
    *scanner.repo.timer_fixture.lock().unwrap() = None;
    let (finds, mut found) = tokio::sync::mpsc::unbounded_channel();
    *scanner.repo.timers_found.lock().unwrap() = Some(finds);
    let running = tokio::spawn(run_timer_scanner_with_submit(
        Arc::new(scanner.repo),
        scanner.owner,
        TimerScannerConfig::default(),
        cancel.clone(),
        Arc::new(scanner.clock),
        4,
        |_, _| std::future::ready(Ok(())),
    ));
    for _ in 0..3 * at_rest(63 * SECOND).len() {
        found.recv().await.unwrap();
    }
    let stopped = Instant::now();
    assert_eq!(stopped - start, 63 * SECOND);
    cancel.cancel();
    running.await.unwrap();
    assert_eq!(stopped.elapsed(), Duration::ZERO);
}

#[tokio::test(start_paused = true)]
async fn a_commit_without_an_answer_announces_its_timer_ten_times_a_second() {
    let wake = TimerWake::default();
    let clock = TestClock::new();
    // A timer that is due sooner is announced at its time as well.
    for (left, expected) in [
        (-1, [100, 200, 300].as_slice()),
        (0, &[100, 200, 300]),
        (50, &[50, 100, 200, 300]),
        (100, &[100, 200, 300]),
        (9_000, &[100, 200, 300]),
    ] {
        let due = clock.now() + time::Duration::milliseconds(left);
        let (answer, answered) = tokio::sync::oneshot::channel();
        let mut commit = pin!(wake.until_answered(BUSY, Some(due), &clock, answered));
        let sent = Instant::now();
        let mut announced = Vec::new();
        for millis in 1..=350 {
            let until = sent + Duration::from_millis(millis);
            let waited = tokio::time::timeout_at(until, &mut commit).await;
            waited.expect_err("there is no answer");
            let changed = wake.take_changed();
            if !changed.is_empty() {
                assert_eq!(changed, BTreeMap::from([(BUSY, due)]));
                announced.push(millis);
            }
        }
        assert_eq!(announced, expected, "due in {left} ms");
        answer.send("applied").unwrap();
        assert_eq!(commit.await, Ok("applied"));
        assert!(
            wake.take_changed().is_empty(),
            "the caller knows the answer"
        );
    }

    let nothing = wake.until_answered(BUSY, None, &clock, std::future::pending::<()>());
    let waited = tokio::time::timeout(5 * PACE, nothing).await;
    waited.expect_err("there is no answer");
    assert!(wake.take_changed().is_empty());
}
