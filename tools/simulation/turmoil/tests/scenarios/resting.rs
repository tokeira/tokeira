//! The loops that rest: the timer scanner, the outbound driver and the sticky sweep.
//!
//! Properties: nothing is found later than by loops that never rest, a new owner of a shard
//! looks at everything before it rests, and a wake-up that is lost costs time only. The
//! model of the driver's order is `spec/tla/42_outbound_discovery`.
//!
//! The work is a list of errands with breaks of up to more than a minute between them, so
//! that the loops rest for up to a minute at a time ([`errands`]). Each kind of work has its
//! own bound, which counts from when a loop could have found it. What the messages after that
//! take comes on top, where there are any. The times are those of the histories, so a timer
//! is judged by when it fired and not by when its workflow heard of it.

use std::{collections::BTreeSet, time::Duration};

use turmoil_sim::{
    Trace,
    faults::Fault,
    oracle,
    topology::{self, Cluster, NODE, NODES, Run},
    wakes::Unreliable,
    workload::errands::{self, Errand, FOR_EVER, Kind, Wait, Work},
};

use crate::{logs, seed};

/// The longest that a loop rests.
const LONGEST_REST: Duration = Duration::from_secs(60);
/// How far apart the rounds of the outbound driver are, and how often the loops are told of a
/// commit that isn't answered.
const ROUND: Duration = Duration::from_millis(100);
/// How long a node may take to recover a shard before it serves it.
const RECOVERY: Duration = Duration::from_secs(1);
/// How long it may take besides until work is handed over whose node has just ended: others ask
/// that node first, and wait before they ask again.
const AFTER_AN_END: Duration = Duration::from_millis(1_500);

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

    /// How long after it could have been found `wait`, one of the `waits` of its run, is found at
    /// the latest, by a loop that never rests, and also by one that does if no wake-up is lost.
    fn found_within(self, wait: &Wait, waits: &[Wait]) -> Duration {
        match wait.work {
            // The scanner knows when it is due.
            Work::Timer => Duration::ZERO,
            // A round visits 16 streams, and a shard has eight. The place where a shard begins
            // moves, which can cost six visits more. At rest the driver looks at once. But if
            // the commit isn't answered it hears of the work with the next telling, and if
            // others have work it waits for the next round, or for the stream's turn.
            Work::ChildStart | Work::ChildResult => {
                let turn = ROUND * (self.shards() * 8 + 6).div_ceil(16);
                // The turn after one that found a row only ends that scan of the stream. What
                // was written meanwhile is found one turn later.
                let scan_under_way = waits.iter().any(|other| {
                    let of_stream = (other.work, other.shards[0]) == (wait.work, wait.shards[0]);
                    let under_way = other.from <= wait.from && wait.from <= other.until + turn;
                    other.errand != wait.errand && of_stream && under_way
                });
                turn * (1 + u32::from(scan_under_way))
            }
            // At rest the sweep looks as soon as the task is old enough. But two looks are a
            // second apart, and one that comes just before finds the task too young.
            Work::StickyTask => Duration::from_secs(1),
        }
    }

    /// How long the messages between the nodes take that lie between the look and the time in
    /// the history, at up to 100 milliseconds each.
    fn messages(self, work: Work) -> Duration {
        let messages = match (self, work) {
            // The scanner notes the time itself, and on one node the worker waits already.
            (Self::OneNode, _) | (_, Work::Timer) => 0,
            // One call to the other node, which may have to connect to it first.
            (Self::TwoNodes, Work::ChildStart | Work::ChildResult) => 3,
            // The same to the node that has the queue, and once more back to the workflow's.
            (Self::TwoNodes, Work::StickyTask) => 6,
        };
        Duration::from_millis(100) * messages
    }

    /// Carry the errands out with their own faults, and with `faults` besides.
    fn drive(self, mut run: Run, errands: &[Errand], faults: Vec<Fault>) -> (Trace, Vec<Wait>) {
        let list = errands.to_vec();
        match self {
            Self::OneNode => run.worker(|trace| errands::run(trace, list)),
            Self::TwoNodes => {
                let store = run.store();
                run.worker(|trace| errands::run_on_cluster(trace, store, list));
            }
        }
        let own = errands.iter().filter_map(|it| it.planned(self.hosts()));
        let faults = own.chain(faults).collect::<Vec<_>>();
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

/// Carry the same errands out twice, once by loops that never rest and once by loops that do.
/// Then compare the two runs errand by errand: each piece of work has to be found within its
/// own bound in both.
fn nothing_is_later(fleet: Fleet, errands: &[Errand]) {
    let [(steady, never), (quiet, rests)] = [true, false].map(|never_rest| {
        let run = fleet.build();
        if never_rest {
            run.never_rest();
        }
        fleet.drive(run, errands, Vec::new())
    });
    assert_eq!(never.len(), rests.len());
    let most = [&never, &rests].map(|waits| {
        let most = |it: &Wait| fleet.found_within(it, waits) + fleet.messages(it.work);
        waits.iter().map(most).collect::<Vec<_>>()
    });
    for (index, (never, rests)) in never.iter().zip(&rests).enumerate() {
        let (errand, work) = (never.errand, never.work);
        assert_eq!((errand, work), (rests.errand, rests.work));
        let most = most.each_ref().map(|most| most[index]);
        let [never, rests] = [never.time(), rests.time()];
        assert!(
            never <= most[0] && rests <= most[1],
            "{work:?} of {errand} waited {never:?} for a loop that never rests, and {rests:?} \
             for one that does, of at most {most:?}:\n{steady}\n{quiet}"
        );
    }
}

// Feature: quiet-scanners, Property 3
// Each piece of work is found by a loop that rests within the bound of one that never does.
#[test]
fn nothing_is_later_on_one_node_than_with_loops_that_never_rest() {
    nothing_is_later(Fleet::OneNode, &errands::draw(seed()));
}

// Feature: quiet-scanners, Property 3
// As above, on two nodes that share the shards.
#[test]
fn nothing_is_later_on_two_nodes_than_with_loops_that_never_rest() {
    nothing_is_later(Fleet::TwoNodes, &errands::draw(seed()));
}

// Feature: quiet-scanners, Property 3
// The work is in the store for two seconds and more before its commit is answered. It is found
// meanwhile, and the sticky task is offered long before its queue gives it up.
#[test]
fn a_late_answer_makes_nothing_later_on_one_node() {
    nothing_is_later(Fleet::OneNode, &errands::draw_held(seed()));
}

// Feature: quiet-scanners, Property 3
// As above, on two nodes that share the shards.
#[test]
fn a_late_answer_makes_nothing_later_on_two_nodes() {
    nothing_is_later(Fleet::TwoNodes, &errands::draw_held(seed()));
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

/// The steps of the trace that say `what`, by their times.
fn steps(trace: &Trace, what: &str) -> Vec<Duration> {
    let steps = trace.steps.iter();
    let steps = steps.filter_map(|step| step.trim_start().split_once(" ms  "));
    let times = steps.filter(|(_, it)| *it == what).map(|(at, _)| at);
    times
        .map(|at| Duration::from_millis(at.parse().expect("a step begins with its time")))
        .collect()
}

/// When [`NODE`] last started again before `by`. A process without a controller has no leases
/// in the store that show it.
fn last_start(trace: &Trace, by: Duration) -> Duration {
    let starts = steps(trace, &format!("fault: bounce {NODE}")).into_iter();
    starts.take_while(|at| *at <= by).last().unwrap_or_default()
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
        let found = fleet.found_within(wait, &waits);
        let mut most = found + fleet.messages(wait.work) + AFTER_AN_END;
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

/// Every piece of work was found, with the next safety look at the latest.
fn found_by_a_safety_look(fleet: Fleet, trace: &Trace, waits: &[Wait]) {
    for wait in waits {
        let found = LONGEST_REST + fleet.found_within(wait, waits);
        took_at_most(
            trace,
            wait,
            Duration::ZERO,
            found + fleet.messages(wait.work),
        );
    }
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
    found_by_a_safety_look(fleet, &trace, &waits);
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
        Kind::StickyTask(FOR_EVER),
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
    }
    found_by_a_safety_look(fleet, &trace, &waits);
    // The gate was asked for each of them. A loop that finds its work late doesn't show that.
    let mut hints = vec![
        "timer_deadline",
        "stored_outgoing_work",
        "stored_sticky_task",
    ];
    if let Fleet::OneNode = fleet {
        // On two nodes the child can be on the other one, and only work that stays on its
        // node is announced.
        hints.push("outbound_announcement");
    }
    for hint in hints {
        let lost = steps(&trace, &format!("a wake-up is lost: {hint}"));
        assert!(
            lost.iter().any(|at| *at >= JUST_LOOKED),
            "the gate wasn't asked for {hint}:\n{trace}"
        );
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
        let found = fleet.found_within(wait, &waits);
        took_at_most(&trace, wait, Duration::ZERO, found);
    }
}
