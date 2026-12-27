//! What the wait for a connection leaves for the engine's start admission.

use std::{
    collections::BTreeMap,
    sync::Arc,
    task::{Context, Poll, Waker},
    time::Duration,
};

use metrics::with_local_recorder;
use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use proptest::prelude::*;
use tokeira_observability::LatencyHistogram;
use tokio::time::Instant;

use super::{
    CLASSES, ClassAdmission, ClassPermit, db_class_label,
    tests::{Acquire, acquiring, holding},
};
use crate::{DbClass, metrics::DSQL_CLASS_PERMIT_WAIT_DURATION_SECONDS};

type Counts = [u64; LatencyHistogram::BUCKETS];

/// Run `test` on a paused clock.
///
/// Without Tokio's limit on how much one task may do before it pauses: the
/// tests poll each waiting operation by hand, and past the limit Tokio would
/// answer that one which has its connection still waits.
fn on_a_paused_clock<T>(test: impl Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .expect("a runtime with a clock builds")
        .block_on(tokio::task::unconstrained(test))
}

/// The operations that wait and those that run, and what each wait so far
/// should have left behind.
struct Operations {
    admission: Arc<ClassAdmission>,
    waiting: Vec<(DbClass, Instant, Acquire)>,
    running: Vec<ClassPermit>,
    /// The wait of every commit and read whose wait has ended.
    ended: Counts,
    /// The wait of every operation whose wait has ended, by class.
    by_class: BTreeMap<&'static str, Vec<f64>>,
}

impl Operations {
    fn new(admission: Arc<ClassAdmission>) -> Self {
        Self {
            admission,
            waiting: Vec::new(),
            running: Vec::new(),
            ended: [0; LatencyHistogram::BUCKETS],
            by_class: BTreeMap::new(),
        }
    }

    fn counts_for_starts(class: DbClass) -> bool {
        class == DbClass::Commit || class == DbClass::Read
    }

    fn wait_ended(&mut self, class: DbClass, arrived: Instant) {
        let waited = arrived.elapsed();
        if Self::counts_for_starts(class) {
            LatencyHistogram::count_into(&mut self.ended, waited);
        }
        self.by_class
            .entry(db_class_label(class).as_str())
            .or_default()
            .push(waited.as_secs_f64());
    }

    fn arrive(&mut self, class: DbClass) {
        let acquire = acquiring(&self.admission, class);
        self.waiting.push((class, Instant::now(), acquire));
        self.hear();
    }

    fn finish(&mut self, index: usize) {
        if !self.running.is_empty() {
            drop(self.running.swap_remove(index % self.running.len()));
            self.hear();
        }
    }

    fn give_up(&mut self, index: usize) {
        if !self.waiting.is_empty() {
            let (class, arrived, acquire) = self.waiting.remove(index % self.waiting.len());
            drop(acquire);
            self.wait_ended(class, arrived);
            self.hear();
        }
    }

    /// Let every operation see whether its wait has ended. One that waited too
    /// long on a node that can't connect gives up here by itself.
    fn hear(&mut self) {
        let mut index = 0;
        while index < self.waiting.len() {
            let acquire = &mut self.waiting[index].2;
            let polled = acquire
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()));
            let Poll::Ready(outcome) = polled else {
                index += 1;
                continue;
            };
            let (class, arrived, _) = self.waiting.remove(index);
            self.wait_ended(class, arrived);
            self.running.extend(outcome.ok());
        }
    }

    fn check(&self, recorded: &mut Counts) {
        let permit_wait = &self.admission.signals().permit_wait;
        let mut drained = [0; LatencyHistogram::BUCKETS];
        permit_wait.drain_into(&mut drained);
        for (sum, count) in recorded.iter_mut().zip(drained) {
            *sum += count;
        }
        assert_eq!(recorded, &self.ended, "the waits that ended");

        let now = Instant::now();
        let mut expected = [0; LatencyHistogram::BUCKETS];
        for (class, arrived, _) in &self.waiting {
            if Self::counts_for_starts(*class) {
                LatencyHistogram::count_into(&mut expected, now - *arrived);
            }
        }
        let mut under_way = [0; LatencyHistogram::BUCKETS];
        permit_wait.add_under_way(now, &mut under_way);
        assert_eq!(under_way, expected, "the waits still going on");
    }
}

#[derive(Clone, Copy, Debug)]
enum Step {
    Arrive(DbClass),
    Finish(usize),
    GiveUp(usize),
    Pass(u64),
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        6 => prop::sample::select(CLASSES.to_vec()).prop_map(Step::Arrive),
        3 => any::<usize>().prop_map(Step::Finish),
        1 => any::<usize>().prop_map(Step::GiveUp),
        3 => (1u64..3_000).prop_map(Step::Pass),
    ]
}

/// Every class's recorded waits, sorted.
fn class_waits(recorder: &DebuggingRecorder) -> BTreeMap<String, Vec<f64>> {
    recorder
        .snapshotter()
        .snapshot()
        .into_vec()
        .into_iter()
        .filter(|(key, ..)| key.key().name() == DSQL_CLASS_PERMIT_WAIT_DURATION_SECONDS)
        .map(|(key, _, _, value)| {
            let class = key.key().labels().next().expect("labelled by class");
            let DebugValue::Histogram(waits) = value else {
                panic!("the class's waits are a histogram");
            };
            let waits = waits.into_iter().map(|wait| wait.into_inner()).collect();
            (class.value().to_owned(), sorted(waits))
        })
        .collect()
}

fn sorted(mut waits: Vec<f64>) -> Vec<f64> {
    waits.sort_by(f64::total_cmp);
    waits
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    // Feature: load-driven-admission, Property 17: Exactly the commits' and the reads' waits count
    #[test]
    fn exactly_the_commits_and_the_reads_waits_count(
        held in 0usize..8,
        steps in prop::collection::vec(step(), 1..120),
    ) {
        let recorder = DebuggingRecorder::new();
        let expected = with_local_recorder(&recorder, || {
            on_a_paused_clock(async {
                let (live, _held) = holding(held);
                let mut operations = Operations::new(ClassAdmission::new(live, Arc::default()));
                let mut recorded = [0; LatencyHistogram::BUCKETS];
                for step in steps {
                    match step {
                        Step::Arrive(class) => operations.arrive(class),
                        Step::Finish(index) => operations.finish(index),
                        Step::GiveUp(index) => operations.give_up(index),
                        Step::Pass(millis) => {
                            tokio::time::advance(Duration::from_millis(millis)).await;
                            operations.hear();
                        }
                    }
                    operations.check(&mut recorded);
                }
                while !operations.waiting.is_empty() {
                    operations.give_up(0);
                }
                operations.check(&mut recorded);
                operations.by_class
            })
        });
        let expected: BTreeMap<String, Vec<f64>> = expected
            .into_iter()
            .map(|(class, waits)| (class.to_owned(), sorted(waits)))
            .collect();
        prop_assert_eq!(class_waits(&recorder), expected);
    }
}

#[test]
fn long_waits_of_the_nodes_own_work_leave_the_signal_alone() {
    on_a_paused_clock(async {
        // Enough connections that no wait gives up.
        let held = 5;
        let (live, _held) = holding(held);
        let mut operations = Operations::new(ClassAdmission::new(live, Arc::default()));
        for _ in 0..held {
            operations.arrive(DbClass::Maintenance);
        }
        for class in [DbClass::Projection, DbClass::Maintenance].repeat(100) {
            operations.arrive(class);
        }
        tokio::time::advance(Duration::from_secs(5)).await;
        while !operations.running.is_empty() {
            operations.finish(0);
        }
        assert!(operations.waiting.is_empty());

        for class in [DbClass::Commit, DbClass::Read].repeat(100) {
            operations.arrive(class);
            operations.finish(0);
        }
        let mut counts = [0; LatencyHistogram::BUCKETS];
        let permit_wait = &operations.admission.signals().permit_wait;
        permit_wait.drain_into(&mut counts);
        assert_eq!(LatencyHistogram::samples(&counts), 200);
        let p99 = LatencyHistogram::p99(&counts).expect("200 samples");
        assert!(p99 < Duration::from_millis(1), "{p99:?}");
    });
}
