//! When a home's sticky tasks are read again: at rest, in trouble, and after a commit.

use metrics_util::debugging::DebuggingRecorder;
use proptest::prelude::*;
use time::OffsetDateTime;
use tokeira_kernel::{BasicKernel, Command, Kernel, ResetStickyRequest};
use tokeira_storage::{CallFault, InMemoryStore, LeaseCall, PlannedFault, WriteFence};
use tokeira_types::{ShardEpoch, WorkerIdentity};
use tokio::sync::{mpsc, oneshot};

use super::{
    tests::{seed, seed_for, stop},
    *,
};
use crate::{
    loop_counts::{at_rest, loop_counts},
    runtime::repair_tests::{Point, Repo, StickyPageGate},
    wake_gate::OneWay,
    workflow_delivery::tests::{clock, home, node, queue, runtime},
};

/// The home that [`seed`] writes its tasks for, and that has the trouble.
const BUSY: ShardId = ShardId(0);

/// A clock that is ahead of another, as on a server that then writes tasks from the future.
#[derive(Debug)]
struct Ahead(Arc<dyn Clock>, Duration);

impl Clock for Ahead {
    fn now(&self) -> OffsetDateTime {
        self.0.now() + self.1
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Met {
    Nothing,
    Task,
    Failure,
}

#[derive(Clone, Copy, Debug)]
struct Look {
    /// Since the start.
    at: Duration,
    home: ShardId,
    met: Met,
}

/// A node whose sweeps run, with a test that holds each read until it has noted it.
struct Sweeping {
    repo: Arc<Repo>,
    delivery: Arc<WorkflowDelivery<Repo>>,
    clock: Arc<dyn Clock>,
    reads: mpsc::UnboundedReceiver<(ShardId, Option<RunKey>, u32, Instant, oneshot::Sender<()>)>,
    start: Instant,
    looks: Vec<Look>,
    tasks: u128,
}

impl Sweeping {
    /// `homes` and no other belong to the node.
    fn new(homes: impl IntoIterator<Item = ShardId>) -> Self {
        let (entered, reads) = mpsc::unbounded_channel();
        let repo = Arc::new(Repo::with_inner(InMemoryStore::default()));
        *repo.sticky_gate.lock().unwrap() = Some(Arc::new(StickyPageGate {
            entered,
            active: Default::default(),
        }));
        let clock = clock();
        let homes: Vec<_> = homes.into_iter().collect();
        let delivery = node(repo.clone(), &homes, clock.clone());
        let sweeping = Self {
            repo,
            delivery,
            clock,
            reads,
            start: Instant::now(),
            looks: Vec::new(),
            tasks: 0,
        };
        for home in homes {
            sweeping.sweep(home);
        }
        sweeping
    }

    fn sweep(&self, home: ShardId) {
        let acquisition = self.delivery.acquisition(home).unwrap();
        self.delivery.start_sticky_sweep(acquisition);
    }

    /// Go on for `time`, with the looks that begin meanwhile.
    async fn go_on(&mut self, time: Duration) {
        let end = Instant::now() + time;
        while let Ok(read) = tokio::time::timeout_at(end, self.reads.recv()).await {
            self.note(read.unwrap()).await;
        }
    }

    /// Wait for the next look, and note it before it reads.
    async fn next_look(&mut self) -> Look {
        let read = self.reads.recv().await.unwrap();
        self.note(read).await
    }

    async fn note(
        &mut self,
        (home, after, _, at, go_on): (ShardId, Option<RunKey>, u32, Instant, oneshot::Sender<()>),
    ) -> Look {
        assert_eq!(after, None, "no test here has more than a page");
        let met = if self.repo.unlisted.lock().unwrap().contains(&home) {
            Met::Failure
        } else {
            let first = NonZeroU32::MIN;
            let tasks = self
                .repo
                .inner
                .list_sticky_workflow_dispatch(home, None, first);
            match tasks.await.unwrap().last_examined {
                Some(_) => Met::Task,
                None => Met::Nothing,
            }
        };
        let look = Look {
            at: at - self.start,
            home,
            met,
        };
        self.looks.push(look);
        // The home may have gone away meanwhile, and its sweep with it.
        let _ = go_on.send(());
        look
    }

    /// Commit a sticky task, which is `ahead` of this node's clock.
    async fn write(&mut self, ahead: Duration) -> RunKey {
        self.tasks += 1;
        let clock = Ahead(self.clock.clone(), ahead);
        let offer = seed(&self.repo.inner, self.tasks, &clock, Duration::ZERO).await;
        offer.hint.task.run_key
    }

    /// Commit that the run's task isn't sticky any more.
    async fn clear(&self, run: RunKey) {
        let loaded = self.repo.inner.load_run(run).await.unwrap();
        let now = self.clock.now() + Duration::from_secs(60);
        let command = Command::ResetSticky(ResetStickyRequest { now });
        let transition = BasicKernel.apply(loaded, command).unwrap();
        let cleared = self
            .repo
            .inner
            .commit_transition(run, transition, WriteFence::Unfenced);
        cleared.await.unwrap();
    }

    fn looks_at(&self, home: ShardId) -> Vec<Look> {
        let looks = self.looks.iter().copied();
        looks.filter(|look| look.home == home).collect()
    }

    fn times_at(&self, home: ShardId) -> Vec<Duration> {
        self.looks_at(home).iter().map(|look| look.at).collect()
    }
}

/// What keeps a home from resting, and for how many looks.
#[derive(Clone, Copy, Debug)]
enum Trouble {
    /// Its tasks can't be listed.
    Unlisted { looks: usize },
    /// A task that is too young for so long, and that nobody accepts afterwards.
    Task { young: Duration, looks: usize },
}

fn trouble() -> impl Strategy<Value = Trouble> {
    prop_oneof![
        (1..7_usize).prop_map(|looks| Trouble::Unlisted { looks }),
        (millis(0..4_000), 1..7_usize).prop_map(|(young, looks)| Trouble::Task { young, looks }),
    ]
}

fn millis(range: std::ops::Range<u64>) -> impl Strategy<Value = Duration> {
    range.prop_map(Duration::from_millis)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(200))]

    // Feature: quiet-scanners, Property 4: a home in trouble is read by today's pace and back-off
    // until a read succeeds and finds nothing, and the others go on resting
    #[test]
    fn trouble_keeps_the_pace_of_a_home(
        phases in prop::collection::vec((millis(0..70_000), trouble()), 1..4),
        rest in millis(0..70_000),
    ) {
        runtime().block_on(async {
            // Nobody accepts a task here, because its queue has another home.
            let others = [ShardId(1), ShardId(2), ShardId(3)];
            let others = others.into_iter().filter(|other| *other != home(&queue(0))).take(2);
            let others: Vec<_> = others.collect();
            let mut sweeping = Sweeping::new([vec![BUSY], others.clone()].concat());
            let mut written = Vec::new();
            for (quiet, trouble) in phases {
                sweeping.go_on(quiet).await;
                let known = sweeping.looks.len();
                let met = |looks: &[Look]| {
                    looks[known..].iter().filter(|look| look.met != Met::Nothing).count()
                };
                match trouble {
                    Trouble::Unlisted { looks } => {
                        sweeping.repo.unlisted.lock().unwrap().insert(BUSY);
                        while met(&sweeping.looks) < looks {
                            sweeping.next_look().await;
                        }
                        // The read under way still has to fail.
                        tokio::task::yield_now().await;
                        sweeping.repo.unlisted.lock().unwrap().clear();
                    }
                    Trouble::Task { young, looks } => {
                        written.push(sweeping.start.elapsed());
                        let run = sweeping.write(young).await;
                        while met(&sweeping.looks) < looks {
                            sweeping.next_look().await;
                        }
                        sweeping.clear(run).await;
                    }
                }
            }
            sweeping.go_on(rest).await;

            let end = sweeping.start.elapsed();
            for other in others {
                prop_assert_eq!(sweeping.times_at(other), at_rest(end));
            }
            let looks = sweeping.looks_at(BUSY);
            // When the next read is, by today's rule.
            let mut failures = 0;
            let pauses_end: Vec<_> = looks.iter().map(|look| {
                failures = if look.met == Met::Failure { (failures + 1).min(5) } else { 0 };
                look.at + PERIOD * (1 << failures)
            }).collect();
            for (index, look) in looks.iter().enumerate() {
                let next = looks.get(index + 1).map(|next| next.at);
                if look.met == Met::Nothing {
                    prop_assert!(next.is_none_or(|next| next >= pauses_end[index]));
                } else if next.is_some() || end > pauses_end[index] {
                    prop_assert_eq!(next, Some(pauses_end[index]), "after {:?}", look);
                }
            }
            for at in written {
                let first = looks.iter().position(|look| look.at >= at + PERIOD).unwrap();
                prop_assert_eq!(looks[first].at, pauses_end[first - 1].max(at + PERIOD));
            }
            stop(&sweeping.delivery).await;
            Ok(())
        })?;
    }
}

#[tokio::test(start_paused = true)]
async fn an_idle_minute_costs_one_read_for_each_home() {
    let recorder = DebuggingRecorder::new();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let mut sweeping = Sweeping::new((0..32).map(ShardId));
    // The rests have grown to a minute.
    sweeping.go_on(Duration::from_millis(63_500)).await;
    let before = loop_counts(&recorder, BackgroundLoopLabel::Sticky);
    assert_eq!(before.looks, sweeping.looks.len());
    sweeping.go_on(Duration::from_secs(60)).await;
    let after = loop_counts(&recorder, BackgroundLoopLabel::Sticky);
    assert_eq!(after.looks, sweeping.looks.len());
    assert_eq!(after.looks - before.looks, 32);
    assert_eq!(after.resting, 32);
    // A home at rest ends at once.
    let stopped = Instant::now();
    stop(&sweeping.delivery).await;
    assert_eq!(stopped.elapsed(), Duration::ZERO);
    assert_eq!(
        loop_counts(&recorder, BackgroundLoopLabel::Sticky).resting,
        0
    );
}

// A read a moment after the commit would leave the task alone, and it would have to be read
// again. The other home isn't woken.
#[tokio::test(start_paused = true)]
async fn a_committed_task_is_read_one_second_later() {
    let mut sweeping = Sweeping::new([BUSY, ShardId(1)]);
    sweeping.go_on(Duration::from_millis(70_250)).await;
    let known = sweeping.looks.len();
    let committed = sweeping.start.elapsed();
    sweeping.write(Duration::ZERO).await;
    let look = sweeping.next_look().await;
    assert_eq!(
        (look.at, look.home, look.met),
        (committed + PERIOD, BUSY, Met::Task)
    );
    assert_eq!(sweeping.looks.len(), known + 1);
    stop(&sweeping.delivery).await;
}

// The sweep has no other wake-up than the one that goes through the gate.
#[tokio::test(start_paused = true)]
async fn the_wake_up_for_a_task_goes_through_the_gate() {
    let kind = "stored_sticky_task";
    for way in [Some(kind), None] {
        let gate = Arc::new(OneWay::new(way));
        let mut sweeping = Sweeping::new([BUSY]);
        let wakes = sweeping.repo.inner.wakes();
        wakes.set_hint_gate(Some(gate.clone()));
        // It rests for a minute at a time, and has looked at 63 seconds.
        sweeping.go_on(Duration::from_millis(70_250)).await;
        let committed = sweeping.start.elapsed();
        assert!(gate.asked().is_empty());
        sweeping.write(Duration::ZERO).await;
        let look = sweeping.next_look().await;
        let expected = match way {
            Some(_) => committed + PERIOD,
            None => Duration::from_secs(123),
        };
        assert_eq!((look.at, look.met), (expected, Met::Task), "{way:?}");
        assert_eq!(gate.asked(), [kind.to_owned()].into());
        stop(&sweeping.delivery).await;
    }
}

// Its node never hears of the commit and can't hand the task on, so only the sweep can. The
// home was at rest. The loops are told of the task before anybody can read it. If it is there
// only after the look that this brings, it waits for the next one, which comes at the sweep's
// pace of a second.
#[tokio::test(start_paused = true)]
async fn a_task_whose_commit_isnt_answered_reaches_its_worker_in_time() {
    // How long before its commit the task was scheduled, how long after its commit it is there,
    // and when the connection breaks. Then for how long the worker's queue takes it, and when
    // the home is read until it is offered. These two count from its scheduling.
    for (age, applied, broken, window, looks) in [
        (0, 300, 1_200, 2, [1_010].as_slice()),
        // It is there after a second, and told a moment later.
        (950, 50, 950, 2, &[1_050]),
        (0, 1_050, 1_900, 3, &[1_010, 2_010]),
    ] {
        let [age, applied, answered] = [age, applied, broken].map(Duration::from_millis);
        // The worker's queue has a home of its own.
        let mut sweeping = Sweeping::new((0..8).map(ShardId));
        sweeping.go_on(Duration::from_millis(70_250)).await;
        let (repo, delivery) = (sweeping.repo.clone(), sweeping.delivery.clone());
        let (repo, clock) = (&repo.inner, sweeping.clock.clone());

        let lost = CallFault::HeldBack {
            applied,
            answered,
            lost: true,
        };
        repo.plan_lease_fault(PlannedFault::next(LeaseCall::Commit, lost));
        let scheduled = Instant::now() - age;
        let window = time::Duration::seconds(window);
        let known = sweeping.looks.len();
        let commit = seed_for(repo, 1, clock.as_ref(), age, window);
        let (worker, cached) = (WorkerIdentity("worker".into()), queue(100));
        let poll = async {
            let task = delivery
                .broker
                .poll_workflow_task(&cached, &worker, Duration::from_secs(5));
            (task.await.unwrap(), scheduled.elapsed())
        };
        let goes_on = sweeping.go_on(Duration::from_secs(6));
        let ((_, committed), (task, polled), ()) = tokio::join!(commit, poll, goes_on);
        committed.unwrap_err();
        assert!(task.is_some(), "{lost}");
        let read = sweeping.looks[known..].iter().map(|look| {
            let at = sweeping.start + look.at - scheduled;
            (at.as_millis(), look.home, look.met)
        });
        let read = read.filter(|(at, ..)| *at <= polled.as_millis());
        let (offered, empty) = looks.split_last().unwrap();
        let expected = empty.iter().map(|at| (*at, BUSY, Met::Nothing));
        let expected = expected.chain([(*offered, BUSY, Met::Task)]);
        assert_eq!(read.collect::<Vec<_>>(), expected.collect::<Vec<_>>());
        assert_eq!(polled.as_millis(), *offered, "{lost}");
        stop(&delivery).await;
    }
}

// The read has its rows before the commit, so it can't answer for it.
#[tokio::test(start_paused = true)]
async fn a_task_that_is_committed_during_a_read_leads_to_another() {
    let mut sweeping = Sweeping::new([BUSY]);
    sweeping.go_on(Duration::from_secs(70)).await;
    let (read, answer) = sweeping.repo.pause(Point::StickyRead);
    let look = sweeping.next_look().await;
    assert_eq!(look.at, Duration::from_secs(123));
    read.await.unwrap();
    sweeping.write(Duration::ZERO).await;
    answer.send(()).unwrap();
    let next = sweeping.next_look().await;
    assert_eq!((next.at, next.met), (look.at + PERIOD, Met::Task));
    stop(&sweeping.delivery).await;
}

#[tokio::test(start_paused = true)]
async fn a_home_that_goes_away_leaves_the_gauge_and_comes_back_due() {
    let recorder = DebuggingRecorder::new();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let resting = || loop_counts(&recorder, BackgroundLoopLabel::Sticky).resting;
    let mut sweeping = Sweeping::new([BUSY, ShardId(1)]);
    sweeping.go_on(Duration::from_secs(10)).await;
    assert_eq!(resting(), 2);

    let lose = |sweeping: &Sweeping| {
        let mut owner = sweeping.delivery.homes.owner.write().unwrap();
        owner.remove(BUSY);
    };
    let take = |sweeping: &Sweeping| {
        let mut owner = sweeping.delivery.homes.owner.write().unwrap();
        owner.record_acquired(BUSY, ShardEpoch(2));
        owner.mark_active(BUSY);
        drop(owner);
        sweeping.sweep(BUSY);
    };
    lose(&sweeping);
    sweeping.go_on(Duration::from_millis(1)).await;
    assert_eq!(resting(), 1);

    // It comes back, and goes away again while the first page is read.
    take(&sweeping);
    let taken = sweeping.start.elapsed();
    let (read, answer) = sweeping.repo.pause(Point::StickyRead);
    assert_eq!(sweeping.next_look().await.at, taken);
    read.await.unwrap();
    lose(&sweeping);
    sweeping.go_on(Duration::from_millis(1)).await;
    let _ = answer.send(());
    sweeping.go_on(Duration::from_millis(1)).await;
    assert_eq!(resting(), 1, "the read doesn't bring the home back");

    // It keeps its distance from the last read also across owners.
    take(&sweeping);
    assert_eq!(sweeping.next_look().await.at, taken + PERIOD);
    sweeping.go_on(Duration::from_millis(1)).await;
    assert_eq!(resting(), 2);
    // Each read counts from when it is sent, also the one that the home's end has cut short.
    let counted = loop_counts(&recorder, BackgroundLoopLabel::Sticky).looks;
    assert_eq!(counted, sweeping.looks.len());
    stop(&sweeping.delivery).await;
    assert_eq!(resting(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_home_that_never_rests_is_read_every_second() {
    let mut sweeping = Sweeping::new([BUSY]);
    sweeping.repo.inner.wakes().never_rest();
    sweeping.go_on(Duration::from_millis(9_500)).await;
    let expected: Vec<_> = (0..10).map(Duration::from_secs).collect();
    assert_eq!(sweeping.times_at(BUSY), expected);
    stop(&sweeping.delivery).await;
}
