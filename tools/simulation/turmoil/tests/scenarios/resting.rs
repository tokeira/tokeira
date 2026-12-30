//! The loops that rest: the timer scanner, the outbound driver and the sticky sweep.
//!
//! Properties: nothing is found later than by loops that never rest, a new owner of a shard
//! looks at everything before it rests, and a wake-up that is lost costs time only. The
//! model of the driver's order is `spec/tla/42_outbound_discovery`.
//!
//! The work is a list of errands with breaks of up to more than a minute between them, so
//! that the loops rest for up to a minute at a time ([`errands`]).

use std::{collections::BTreeSet, time::Duration};

use turmoil_sim::{
    Trace,
    faults::Fault,
    oracle,
    topology::{self, Cluster, NODE, NODES, Run},
    wakes::Unreliable,
    workload::errands::{self, Errand, Kind, Wait, Work},
};

use crate::{logs, seed};

/// What a loop that never rests needs at most to find a piece of work, with nothing lost
/// but the answer to the commit.
fn pace(work: Work) -> Duration {
    match work {
        Work::Timer => Duration::from_millis(200),
        // One full circle over the streams of four shards, 16 of 32 every 100 ms.
        Work::ChildStart | Work::ChildResult => Duration::from_millis(200),
        // The sweep looks once a second and leaves tasks alone that are younger than that.
        Work::StickyTask => Duration::from_secs(2),
    }
}

/// How long work may take once it is found: a few messages between the nodes, up to 100 ms
/// each, and the worker's next poll.
const DONE_WITHIN: Duration = Duration::from_millis(1_500);
/// The longest that a loop rests.
const LONGEST_REST: Duration = Duration::from_secs(60);
/// How long a node may take to recover a shard before it serves it.
const RECOVERY: Duration = Duration::from_secs(1);

/// Whom the errands are for.
#[derive(Clone, Copy, Debug)]
enum Fleet {
    OneNode,
    TwoNodes,
}

impl Fleet {
    fn build(self) -> Run {
        logs();
        match self {
            Self::OneNode => topology::single_node(seed()),
            Self::TwoNodes => topology::cluster(seed()).expect("the cluster builds"),
        }
    }

    fn hosts(self) -> &'static [&'static str] {
        match self {
            Self::OneNode => &[NODE],
            Self::TwoNodes => &NODES,
        }
    }

    fn shards(self) -> u32 {
        match self {
            Self::OneNode => 1,
            Self::TwoNodes => Cluster::default().shards,
        }
    }

    /// Carry the errands out with the answers that they lose, and with `faults` besides.
    fn drive(self, mut run: Run, errands: &[Errand], faults: Vec<Fault>) -> (Trace, Vec<Wait>) {
        let list = errands.to_vec();
        match self {
            Self::OneNode => run.worker(|trace| errands::run(trace, list)),
            Self::TwoNodes => {
                let store = run.store();
                run.worker(|trace| errands::run_on_cluster(trace, store, list));
            }
        }
        let answers = errands.iter().filter_map(|it| it.fault(self.hosts()));
        let faults = answers.chain(faults).collect::<Vec<_>>();
        let trace = run.drive(faults).expect("the simulation runs to the end");
        let waits = errands::waits(&trace, errands, self.shards())
            .unwrap_or_else(|error| panic!("{error:#}:\n{trace}"));
        (trace, waits)
    }
}

/// `wait` took `most` at the longest, counted from `since` if that is later than when the
/// work could have been done.
fn took_at_most(trace: &Trace, wait: &Wait, since: Duration, most: Duration) {
    let took = wait.until.saturating_sub(wait.from.max(since));
    assert!(
        took <= most,
        "{wait:?} took {took:?}, longer than {most:?}:\n{trace}"
    );
}

// Feature: quiet-scanners, Property 3
// The same errands are carried out by loops that rest and by loops that never do, and in
// both runs each piece of work is found within the pace of a loop that never rests.
#[test]
fn nothing_is_later_on_one_node_than_with_loops_that_never_rest() {
    nothing_is_later(Fleet::OneNode);
}

// Feature: quiet-scanners, Property 3
// As above, on two nodes that share the shards.
#[test]
fn nothing_is_later_on_two_nodes_than_with_loops_that_never_rest() {
    nothing_is_later(Fleet::TwoNodes);
}

fn nothing_is_later(fleet: Fleet) {
    let errands = errands::draw(seed());
    for rests in [false, true] {
        let run = fleet.build();
        if !rests {
            run.never_rest();
        }
        let (trace, waits) = fleet.drive(run, &errands, Vec::new());
        for wait in &waits {
            took_at_most(&trace, wait, Duration::ZERO, pace(wait.work) + DONE_WITHIN);
        }
    }
}

// Feature: quiet-scanners, Property 5
// Whenever a node ends, whoever has its shards next finds all that was committed at the pace
// of a loop that never rests, counted from when it took the shard over.
#[test]
fn a_new_owner_looks_at_everything_before_it_rests() {
    a_new_owner_looks_at_everything(Fleet::TwoNodes);
}

// Feature: quiet-scanners, Property 5
// As above, on one node, which is its own next owner when it starts again.
#[test]
fn a_node_that_starts_again_looks_at_everything_before_it_rests() {
    a_new_owner_looks_at_everything(Fleet::OneNode);
}

/// When [`NODE`] last started again before `by`. A process without a controller has no leases
/// in the store that show it.
fn last_start(trace: &Trace, by: Duration) -> Duration {
    let starts = trace.steps.iter().filter_map(|step| {
        let (at, what) = step.trim_start().split_once(" ms  ")?;
        (what == format!("fault: bounce {NODE}")).then_some(at)
    });
    starts
        .map(|at| Duration::from_millis(at.parse().expect("a step begins with its time")))
        .take_while(|at| *at <= by)
        .last()
        .unwrap_or_default()
}

fn a_new_owner_looks_at_everything(fleet: Fleet) {
    let errands = errands::draw_apart(seed());
    let mut run = fleet.build();
    run.observe(oracle::one_owner_per_epoch);
    let drains = matches!(fleet, Fleet::TwoNodes);
    let ends = errands::a_node_ends_in_each(seed(), &errands, fleet.hosts(), drains);
    // Without wake-ups the first look of a new owner is all that can find the work in time.
    run.gate_wakes(Unreliable::never(run.trace_handle()));
    let (trace, waits) = fleet.drive(run, &errands, ends);
    // A shard can change hands again before the work is done.
    let taken = |shard, wait: &Wait| match fleet {
        Fleet::OneNode => last_start(&trace, wait.until),
        Fleet::TwoNodes => trace
            .owners
            .iter()
            .filter(|it| it.shard == shard && it.host.is_some())
            .map(|it| it.at)
            .take_while(|at| *at <= wait.until)
            .last()
            .unwrap_or_default(),
    };
    let mut found_by_new_owners = BTreeSet::new();
    for wait in &waits {
        let [home, goes_to] = wait.shards.map(|shard| taken(shard, wait));
        let mut most = pace(wait.work) + DONE_WITHIN;
        if home < wait.made {
            // The owner that committed the work found it as well, with a later look.
            most += LONGEST_REST;
        } else {
            found_by_new_owners.insert(wait.work);
        }
        took_at_most(&trace, wait, home.max(goes_to) + RECOVERY, most);
    }
    // In rare runs one loop has a look between the commit and the end of its node.
    assert!(
        found_by_new_owners.len() >= 2,
        "new owners had only {found_by_new_owners:?} to find:\n{trace}"
    );
}

// Feature: quiet-scanners, Property 6
// Wake-ups are lost and come late at random, and all work is done. What waited for a wake-up
// that was lost is found by the next safety look.
#[test]
fn a_lost_wake_up_costs_one_node_time_only() {
    a_lost_wake_up_costs_time_only(Fleet::OneNode);
}

// Feature: quiet-scanners, Property 6
// As above, on two nodes that share the shards.
#[test]
fn a_lost_wake_up_costs_two_nodes_time_only() {
    a_lost_wake_up_costs_time_only(Fleet::TwoNodes);
}

fn a_lost_wake_up_costs_time_only(fleet: Fleet) {
    let errands = errands::draw(seed());
    let run = fleet.build();
    run.gate_wakes(Unreliable::at_random(seed(), run.trace_handle()));
    let (trace, waits) = fleet.drive(run, &errands, Vec::new());
    for wait in &waits {
        let most = LONGEST_REST + pace(wait.work) + DONE_WITHIN;
        took_at_most(&trace, wait, Duration::ZERO, most);
    }
}

/// Two minutes after a loop has begun to rest, its last look was just over and the next one
/// is a minute away: it has looked after 1, 3, 7, 15, 31, 63 and 123 seconds.
const JUST_LOOKED: Duration = Duration::from_secs(125);

// Feature: quiet-scanners, Property 6
// No wake-up gets through the gate, and the loops have just looked. If one of them finds its
// work long before its next look, there is a wake-up that the gate doesn't see.
#[test]
fn one_node_has_no_wake_up_that_the_gate_does_not_see() {
    no_wake_up_passes_the_gate_by(Fleet::OneNode);
}

// Feature: quiet-scanners, Property 6
// As above, on two nodes that share the shards.
#[test]
fn two_nodes_have_no_wake_up_that_the_gate_does_not_see() {
    no_wake_up_passes_the_gate_by(Fleet::TwoNodes);
}

fn no_wake_up_passes_the_gate_by(fleet: Fleet) {
    let kinds = [
        Kind::Timer(Duration::from_secs(1)),
        Kind::Child,
        Kind::StickyTask,
    ];
    let errands = Errand::at_once(JUST_LOOKED, &kinds);
    let run = fleet.build();
    run.gate_wakes(Unreliable::never(run.trace_handle()));
    let (trace, waits) = fleet.drive(run, &errands, Vec::new());
    for wait in &waits {
        // The result of the child can follow its start in a stream that is busy by then.
        assert!(
            wait.work == Work::ChildResult || wait.time() >= LONGEST_REST / 2,
            "{wait:?} took only {:?}, so something woke the loop:\n{trace}",
            wait.time()
        );
        let most = LONGEST_REST + pace(wait.work) + DONE_WITHIN;
        took_at_most(&trace, wait, Duration::ZERO, most);
    }
}

// The switch of the tests holds the loops at their pace even without any wake-up, so the
// runs that never rest above are what they are compared with.
#[test]
fn loops_that_never_rest_need_no_wake_up() {
    let errands = errands::draw(seed());
    let fleet = Fleet::OneNode;
    let run = fleet.build();
    run.never_rest();
    run.gate_wakes(Unreliable::never(run.trace_handle()));
    let (trace, waits) = fleet.drive(run, &errands, Vec::new());
    for wait in &waits {
        took_at_most(&trace, wait, Duration::ZERO, pace(wait.work) + DONE_WITHIN);
    }
}
