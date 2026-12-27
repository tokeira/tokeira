//! Class admission under generated interleavings.
//!
//! [`Pool`] drives the production admission by hand, one event at a time:
//! operations arrive, finish and give up, and the connections held rise and
//! fall. It keeps a model of who should be admitted beside it, and after each
//! event both must agree on every operation. An operation's waker tells
//! whether it was admitted, so one can be admitted and not know it yet, which
//! is when a caller that gives up could take a connection with it.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
};

use proptest::prelude::*;

use super::{
    CLASSES, ClassAdmission, ClassPermit, Turns, class_index,
    tests::{Acquire, acquiring, hold, holding},
};
use crate::{
    DbClass,
    dsql::reservoir::{LiveCharge, LiveCount},
};

/// Set when an operation's wait ends.
#[derive(Debug, Default)]
struct Told(AtomicBool);

impl Wake for Told {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }
}

struct Operation {
    class: DbClass,
    told: Arc<Told>,
    /// The acquisition, until its caller has the permit.
    acquire: Option<Acquire>,
    permit: Option<ClassPermit>,
}

impl Operation {
    fn admitted(&self) -> bool {
        self.permit.is_some() || self.told.0.load(Ordering::Acquire)
    }

    /// Look at the acquisition once, as its task does when woken.
    fn poll(&mut self) {
        let acquire = self.acquire.as_mut().expect("polled until it is ready");
        let waker = Waker::from(Arc::clone(&self.told));
        if let Poll::Ready(permit) = acquire.as_mut().poll(&mut Context::from_waker(&waker)) {
            self.permit = Some(permit.expect("admission stays open in these tests"));
            self.acquire = None;
        }
    }
}

/// Who should be admitted, as a walk along an endless row of slots: slot
/// `5 r + c` offers a freed connection to class `c` in round `r`.
#[derive(Debug, Default)]
struct Model {
    held: usize,
    in_use: usize,
    lines: [VecDeque<usize>; CLASSES.len()],
    admitted: BTreeSet<usize>,
    /// The first slot not yet offered.
    slot: usize,
    /// `projection`'s slot in the round after the one that served it, which
    /// it may use only while no other class waits.
    void: Option<usize>,
    /// How often each class was admitted while each other waited, since that
    /// one was last admitted or began to wait.
    passed: [[usize; CLASSES.len()]; CLASSES.len()],
}

impl Model {
    fn waiting(&self) -> usize {
        self.lines.iter().map(VecDeque::len).sum()
    }

    /// The next class to serve; some class must wait.
    fn turn(&mut self) -> usize {
        let projection = class_index(DbClass::Projection);
        let others_wait = self.waiting() > self.lines[projection].len();
        loop {
            let slot = self.slot;
            self.slot += 1;
            let class = slot % CLASSES.len();
            if self.lines[class].is_empty() || (others_wait && self.void == Some(slot)) {
                continue;
            }
            if class == projection {
                self.void = Some(slot + CLASSES.len());
            }
            return class;
        }
    }

    fn grant(&mut self) {
        while self.in_use < self.held && self.waiting() > 0 {
            let class = self.turn();
            let operation = self.lines[class].pop_front().expect("a class that waits");
            self.admit(operation);
            self.passed[class] = [0; CLASSES.len()];
            for waits in 0..CLASSES.len() {
                if waits == class || self.lines[waits].is_empty() {
                    continue;
                }
                self.passed[waits][class] += 1;
                let most = if CLASSES[waits] == DbClass::Projection {
                    2
                } else {
                    1
                };
                assert!(
                    self.passed[waits][class] <= most,
                    "{:?} was admitted {} times while {:?} waited",
                    CLASSES[class],
                    self.passed[waits][class],
                    CLASSES[waits],
                );
            }
        }
    }

    fn admit(&mut self, operation: usize) {
        self.in_use += 1;
        self.admitted.insert(operation);
    }

    fn arrive(&mut self, operation: usize, class: usize) {
        self.grant();
        if self.in_use < self.held {
            self.admit(operation);
            return;
        }
        if self.waiting() == 0 {
            self.slot = 0;
            self.void = None;
        }
        self.lines[class].push_back(operation);
    }

    /// Give back what `operation` has: its connection, or its place in line.
    fn leave(&mut self, operation: usize, class: usize) {
        if self.admitted.remove(&operation) {
            self.in_use -= 1;
            self.grant();
            return;
        }
        let line = &mut self.lines[class];
        line.retain(|waiting| *waiting != operation);
        if line.is_empty() {
            self.passed[class] = [0; CLASSES.len()];
        }
    }
}

/// The production admission and the model of it.
struct Pool {
    live: Arc<LiveCount>,
    charges: Vec<LiveCharge>,
    admission: Arc<ClassAdmission>,
    /// Every operation that has not finished, by its order of arrival.
    operations: BTreeMap<usize, Operation>,
    arrived: usize,
    /// Connections given back by operations admitted before.
    freed: usize,
    model: Model,
    /// The connections held rose, and the task that watches them has not run.
    unwatched: bool,
}

impl Pool {
    fn holding(held: usize) -> Self {
        let (live, charges) = holding(held);
        Self {
            admission: ClassAdmission::new(Arc::clone(&live), Arc::default()),
            live,
            charges,
            operations: BTreeMap::new(),
            arrived: 0,
            freed: 0,
            model: Model {
                held,
                ..Model::default()
            },
            unwatched: false,
        }
    }

    fn in_use(&self) -> usize {
        CLASSES
            .iter()
            .map(|class| self.admission.in_use(*class))
            .sum()
    }

    fn waiting(&self) -> usize {
        CLASSES
            .iter()
            .map(|class| self.admission.waiting(*class))
            .sum()
    }

    /// The `index`th operation, wrapping, of those `picks` accepts.
    fn pick(&self, index: usize, picks: impl Fn(&Operation) -> bool) -> Option<usize> {
        let picked: Vec<usize> = self
            .operations
            .iter()
            .filter(|(_, operation)| picks(operation))
            .map(|(id, _)| *id)
            .collect();
        (!picked.is_empty()).then(|| picked[index % picked.len()])
    }

    fn arrive(&mut self, class: DbClass) -> usize {
        let before = self.in_use();
        let id = self.arrived;
        self.arrived += 1;
        let mut operation = Operation {
            class,
            told: Arc::default(),
            acquire: Some(acquiring(&self.admission, class)),
            permit: None,
        };
        operation.poll();
        self.operations.insert(id, operation);
        self.model.arrive(id, class_index(class));
        self.unwatched = false;
        self.check(before);
        id
    }

    /// End an operation wherever it is: running, admitted and not yet told,
    /// or waiting.
    fn end(&mut self, id: usize) {
        let mut before = self.in_use();
        let operation = self.operations.remove(&id).expect("a live operation");
        if operation.admitted() {
            before -= 1;
            self.freed += 1;
            self.unwatched = false;
        }
        let class = class_index(operation.class);
        drop(operation);
        self.model.leave(id, class);
        self.check(before);
    }

    /// Finish an operation that runs.
    fn finish(&mut self, index: usize) {
        if let Some(id) = self.pick(index, |operation| operation.permit.is_some()) {
            self.end(id);
        }
    }

    /// Give up an acquisition, whether it was granted meanwhile or not.
    fn give_up(&mut self, index: usize) {
        if let Some(id) = self.pick(index, |operation| operation.permit.is_none()) {
            self.end(id);
        }
    }

    /// Let an operation that was admitted run.
    fn hear(&mut self, index: usize) {
        let admitted = |operation: &Operation| operation.acquire.is_some() && operation.admitted();
        if let Some(id) = self.pick(index, admitted) {
            let operation = self.operations.get_mut(&id).expect("just picked");
            operation.poll();
            assert!(operation.permit.is_some(), "woken without its permit");
        }
    }

    fn hear_all(&mut self) {
        while self
            .operations
            .values()
            .any(|operation| operation.acquire.is_some() && operation.admitted())
        {
            self.hear(0);
        }
    }

    /// Change the connections held; the watching task has yet to run.
    fn hold(&mut self, held: usize) {
        let before = self.in_use();
        self.unwatched |= held > self.charges.len();
        self.charges.truncate(held);
        while self.charges.len() < held {
            self.charges.push(hold(&self.live));
        }
        self.model.held = held;
        self.check(before);
    }

    /// Run the task that watches the connections held.
    fn watch(&mut self) {
        let before = self.in_use();
        self.admission.grant_waiting();
        self.model.grant();
        self.unwatched = false;
        self.check(before);
    }

    /// Keep `depth` operations waiting in each class that floods.
    fn flood(&mut self, floods: [bool; CLASSES.len()], depth: usize) {
        for class in CLASSES {
            let index = class_index(class);
            while floods[index] && self.model.lines[index].len() < depth {
                self.arrive(class);
            }
        }
    }

    /// What holds after every event. `before` is the number admitted before
    /// it, without one that ended in it.
    fn check(&self, before: usize) {
        let (in_use, waiting) = (self.in_use(), self.waiting());
        let held = self.live.held();
        assert!(
            waiting == 0 || in_use >= held || self.unwatched,
            "{waiting} wait beside a free connection: {in_use} of {held} in use"
        );
        assert!(
            in_use <= before.max(held),
            "admitted on a connection the node does not hold: {in_use} of {held} in use"
        );
        for class in CLASSES {
            let of_class = || {
                self.operations
                    .iter()
                    .filter(move |(_, operation)| operation.class == class)
            };
            let first_waiting = of_class().find(|(_, operation)| !operation.admitted());
            let last_admitted = of_class().rfind(|(_, operation)| operation.admitted());
            if let (Some((waiting, _)), Some((admitted, _))) = (first_waiting, last_admitted) {
                assert!(
                    admitted < waiting,
                    "a later {class:?} operation was admitted before an earlier one"
                );
            }
            let admitted = of_class()
                .filter(|(_, operation)| operation.admitted())
                .count();
            assert_eq!(self.admission.in_use(class), admitted, "{class:?}");
            let line = &self.model.lines[class_index(class)];
            assert_eq!(self.admission.waiting(class), line.len(), "{class:?}");
        }
        for (id, operation) in &self.operations {
            assert_eq!(
                operation.admitted(),
                self.model.admitted.contains(id),
                "operation {id} ({:?})",
                operation.class
            );
        }
    }
}

/// Paused and never advanced, so no operation's wait runs out.
fn paused_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .expect("a runtime with a clock builds")
}

fn class() -> impl Strategy<Value = DbClass> {
    prop::sample::select(CLASSES.to_vec())
}

#[derive(Clone, Copy, Debug)]
enum Step {
    Arrive(DbClass),
    Finish(usize),
    GiveUp(usize),
    Hear(usize),
    Hold(usize),
    Watch,
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        8 => class().prop_map(Step::Arrive),
        5 => any::<usize>().prop_map(Step::Finish),
        2 => any::<usize>().prop_map(Step::GiveUp),
        5 => any::<usize>().prop_map(Step::Hear),
        2 => (0usize..12).prop_map(Step::Hold),
        2 => Just(Step::Watch),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    // Feature: dsql-healthy-connections, Property 23: No operation waits beside a free connection
    #[test]
    fn operations_wait_only_while_every_connection_held_is_in_use(
        held in 0usize..12,
        steps in prop::collection::vec(step(), 1..120),
    ) {
        let runtime = paused_runtime();
        let _entered = runtime.enter();
        let mut pool = Pool::holding(held);
        for step in steps {
            match step {
                Step::Arrive(class) => {
                    pool.arrive(class);
                }
                Step::Finish(index) => pool.finish(index),
                Step::GiveUp(index) => pool.give_up(index),
                Step::Hear(index) => pool.hear(index),
                Step::Hold(held) => pool.hold(held),
                Step::Watch => pool.watch(),
            }
        }
        // However they end, no connection stays lost to the pool.
        while let Some(id) = pool.pick(0, |_| true) {
            pool.end(id);
        }
        prop_assert_eq!(pool.in_use(), 0);
        prop_assert_eq!(pool.waiting(), 0);
    }

    // Feature: dsql-healthy-connections, Property 25: Every waiting class moves under any flood
    #[test]
    fn every_waiting_class_moves_under_any_flood(
        held in 1usize..8,
        floods in any::<[bool; CLASSES.len()]>(),
        depth in 1usize..4,
        steps in prop::collection::vec(step(), 1..120),
    ) {
        let runtime = paused_runtime();
        let _entered = runtime.enter();
        let mut pool = Pool::holding(held);
        for _ in 0..held {
            pool.arrive(DbClass::Read);
        }
        // `Model::grant` checks how often each class was passed, and `check`
        // the order of arrival, in every event below.
        for step in steps {
            pool.flood(floods, depth);
            match step {
                Step::Arrive(class) => {
                    pool.arrive(class);
                }
                Step::Finish(index) => pool.finish(index),
                Step::GiveUp(index) => pool.give_up(index),
                Step::Hear(index) => pool.hear(index),
                // The connections held do not change here.
                Step::Hold(_) | Step::Watch => pool.hear_all(),
            }
        }
    }

    // Feature: dsql-healthy-connections, Property 26: A renewal's wait is bounded
    #[test]
    fn a_renewals_wait_is_bounded(
        held in 1usize..12,
        floods in any::<[bool; CLASSES.len()]>(),
        depth in 1usize..4,
        steps in prop::collection::vec(step(), 1..160),
    ) {
        let runtime = paused_runtime();
        let _entered = runtime.enter();
        let mut pool = Pool::holding(held);
        for _ in 0..held {
            pool.arrive(DbClass::Read);
        }
        let control = class_index(DbClass::Control);
        // Each renewal that waits, with the count of connections freed by
        // which it must be admitted.
        let mut renewals: BTreeMap<usize, usize> = BTreeMap::new();
        for step in steps {
            pool.flood(floods, depth);
            // Every one now in the line is known, those of a flood included.
            for (position, id) in pool.model.lines[control].iter().enumerate() {
                let nth = position + 1;
                renewals
                    .entry(*id)
                    .or_insert(pool.freed + 4 * nth + nth.div_ceil(2));
            }
            match step {
                Step::Arrive(class) => {
                    // Half of what arrives beside the floods is a renewal.
                    let class = if class_index(class).is_multiple_of(2) {
                        DbClass::Control
                    } else {
                        class
                    };
                    pool.arrive(class);
                }
                Step::Finish(index) => pool.finish(index),
                Step::GiveUp(index) => pool.give_up(index),
                Step::Hear(index) => pool.hear(index),
                Step::Hold(_) | Step::Watch => pool.hear_all(),
            }
            for id in &pool.model.lines[control] {
                if let Some(by) = renewals.get(id) {
                    prop_assert!(
                        pool.freed < *by,
                        "a renewal still waits after {} connections freed; its bound was {by}",
                        pool.freed
                    );
                }
            }
        }
    }
}

#[test]
fn turns_follow_the_cycle_and_pass_projection_over_every_second_round() {
    use DbClass::{Commit, Control, Maintenance, Projection, Read};
    let mut turns = Turns::default();
    let served: Vec<_> = (0..18).map_while(|_| turns.take(|_| true)).collect();
    let two_rounds = [
        Control,
        Commit,
        Read,
        Projection,
        Maintenance,
        Control,
        Commit,
        Read,
        Maintenance,
    ];
    assert_eq!(served, [two_rounds, two_rounds].concat());
    // Alone, `projection` takes every turn.
    assert_eq!(turns.take(|class| class == Projection), Some(Projection));
    assert_eq!(turns.take(|class| class == Projection), Some(Projection));
    assert_eq!(turns.take(|_| false), None);
}

#[test]
fn turns_start_afresh_once_no_one_waits() {
    let runtime = paused_runtime();
    let _entered = runtime.enter();
    let mut pool = Pool::holding(1);
    pool.arrive(DbClass::Read);
    let commit = pool.arrive(DbClass::Commit);
    pool.finish(0);
    pool.hear_all();
    // No one waits. Had the turns gone on after `commit`, a read would lead.
    let read = pool.arrive(DbClass::Read);
    let control = pool.arrive(DbClass::Control);
    pool.end(commit);
    assert!(pool.operations[&control].admitted());
    assert!(!pool.operations[&read].admitted());
}
