//! The loops that rest: the timer scanner, the outbound driver and the sticky sweep.
//!
//! Properties: nothing is found later than by loops that never rest, a new owner of a shard
//! looks at everything before it rests, and a wake-up that is lost costs time only. The
//! model of the driver's order is `spec/tla/42_outbound_discovery`.
//!
//! The work is a list of errands with breaks of up to more than a minute between them, so
//! that the loops rest for up to a minute at a time ([`errands`]). Each piece of work is
//! judged twice ([`Done::is_in_time`]). The loop has to look by a certain time and meet it
//! then, which the record of the [`looks`] shows. And from that look on it may take only as
//! long as the messages that are still to come, by the times of the histories.

use std::{collections::BTreeSet, time::Duration};

use turmoil_sim::{
    Trace,
    faults::Fault,
    looks::{self, Looks},
    oracle,
    topology::{self, Cluster, NODE, NODES, Run},
    wakes::Unreliable,
    workload::errands::{self, Errand, FOR_EVER, Kind, Wait, Work},
};

use tokeira_types::ShardId;

use crate::{logs, seed};

/// How far apart the rounds of the outbound driver are, and how often the loops are told of a
/// commit that isn't answered.
const ROUND: Duration = Duration::from_millis(100);
/// How far apart two looks of the sticky sweep are at least.
const SWEEP: Duration = Duration::from_secs(1);
/// How long a node may take to recover a shard and to begin its first looks at it. The second
/// look comes a second after the first, so a first one that is left out shows.
const RECOVERY: Duration = Duration::from_millis(500);
/// How long it may take besides until work is handed over whose node has just ended: others ask
/// that node first, and wait before they ask again.
const AFTER_AN_END: Duration = Duration::from_millis(1_500);
/// How long the driver waits after a call that failed for the first time.
const FIRST_RETRY: Duration = Duration::from_secs(2);

/// Whom the errands are for.
#[derive(Clone, Copy, Debug)]
enum Fleet {
    OneNode,
    TwoNodes,
}

impl Fleet {
    fn build(self) -> Run {
        logs();
        let run = match self {
            Self::OneNode => topology::single_node(seed()),
            Self::TwoNodes => {
                let mut run = topology::cluster(seed()).expect("the cluster builds");
                // It records who has which shard.
                run.observe(oracle::one_owner_per_epoch);
                run
            }
        };
        run.record_looks();
        run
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

    /// Carry the errands out with their own faults, and with `faults` besides.
    fn drive(self, mut run: Run, errands: &[Errand], faults: Vec<Fault>) -> Done {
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
        Done {
            fleet: self,
            trace,
            waits,
        }
    }
}

/// What becomes of the wake-ups in a run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WakeUps {
    /// Each of them comes, or the loops never rest and need none.
    Come,
    /// Any of them can be lost, so only the looks count that a loop has planned for safety.
    MayBeLost,
}

/// A run that is over, with what its errands waited for.
struct Done {
    fleet: Fleet,
    trace: Trace,
    waits: Vec<Wait>,
}

impl Done {
    fn looks_for(&self, wait: &Wait) -> Looks<'_> {
        self.trace.looks_for(wait.work.looked_for(), wait.shards[0])
    }

    /// Who has `shard` at `at`, and since when.
    fn owner(&self, shard: ShardId, at: Duration) -> (&str, Duration) {
        match self.fleet {
            // A process without a controller has no leases in the store that show it.
            Fleet::OneNode => (NODE, last_start(&self.trace, at)),
            Fleet::TwoNodes => {
                let changes = self.trace.owners.iter();
                let changes = changes.filter(|it| it.shard == shard && it.at <= at);
                let mut taken = changes.filter_map(|it| Some((it.host.as_deref()?, it.at)));
                taken.next_back().unwrap_or(("nobody", Duration::ZERO))
            }
        }
    }

    /// How long it takes at `at` until each stream of `host` has had its turn. A round visits
    /// 16 streams, and a shard has eight. The place where a shard begins moves, which can cost
    /// six visits more.
    fn turn(&self, host: &str, at: Duration) -> Duration {
        let shards = (0..self.fleet.shards()).map(ShardId);
        let own = shards.filter(|&shard| self.owner(shard, at).0 == host);
        let own = u32::try_from(own.count()).expect("a run has few shards");
        ROUND * (own * 8 + 6).div_ceil(16)
    }

    /// When the loop has to have met `wait` at the latest.
    fn met_by(&self, wait: &Wait, wake_ups: WakeUps) -> Duration {
        let (host, since) = self.owner(wait.shards[0], wait.until);
        let looks = self.looks_for(wait);
        // When the loop has to look that can see the work. It may have looked before.
        let look = if since > wait.made {
            // It is all that a new owner has. Nobody tells it of what others have written.
            let first = looks.first(since).filter(|at| *at <= since + RECOVERY);
            first.unwrap_or_else(|| {
                panic!(
                    "whoever had the shard from {since:?} on had no first look for {wait:?} \
                     within {RECOVERY:?}:\n{}",
                    self.trace
                )
            })
        } else if wake_ups == WakeUps::MayBeLost {
            looks.planned(since, wait.made)
        } else {
            wait.from
        };
        match wait.work {
            // The scanner knows when it is due.
            Work::Timer => look.max(wait.from),
            // One that is a second old goes with this look. If it was too young, the sweep
            // comes again when it isn't. But two looks are a second apart.
            Work::StickyTask if look > wait.from => look,
            Work::StickyTask => wait.from.max(look + SWEEP),
            // At rest the driver looks at once. But if others have work it waits for the next
            // round, or for the stream's turn. If a scan of the stream is under way, that turn
            // may only end it, and the one after it finds what was written meanwhile.
            Work::ChildStart | Work::ChildRelease | Work::ChildResult => {
                let from = look.max(wait.from);
                from + self.turn(host, from) * (1 + u32::from(looks.scan_under_way(from)))
            }
        }
    }

    /// How long the messages take that lie between the look and the time in the history, at up
    /// to 100 milliseconds each.
    fn messages(&self, wait: &Wait) -> Duration {
        let [from, to] = wait.shards.map(|shard| self.owner(shard, wait.until).0);
        // One call to the other node, which may have to connect to it first.
        let call = if from == to { 0 } else { 3 };
        let messages = match wait.work {
            // The scanner notes the time itself.
            Work::Timer => 0,
            Work::ChildStart | Work::ChildRelease | Work::ChildResult => call,
            // To the node that has the queue, and once more back to the workflow's. Two more
            // because one task was taken 24 ms after its look. It was probably offered just as
            // the worker's polls had ended without one. Then it waits for the answer to reach
            // the worker, and for the next poll. That is inferred, and no run has shown it.
            Work::StickyTask => 2 * call + 2,
        };
        Duration::from_millis(100) * messages
    }

    /// `wait` was met in time and handed over at once. A call to a node that has ended may
    /// cost `after_an_end` more.
    fn is_in_time(&self, wait: &Wait, wake_ups: WakeUps, after_an_end: Duration) {
        let (_, since) = self.owner(wait.shards[0], wait.until);
        let by = self.met_by(wait, wake_ups);
        let met = self
            .looks_for(wait)
            .found(&wait.workflow, wait.from.max(since))
            .filter(|at| *at <= wait.until);
        let handed_over = match met {
            Some(met) => {
                assert!(
                    met <= by,
                    "{wait:?} was met only at {met:?} and not by {by:?}:\n{}",
                    self.trace
                );
                met
            }
            // The commit's own node knew of it, and called before the loop looked.
            None if wake_ups == WakeUps::Come => wait.from,
            None => by,
        };
        // Nobody could take it before the shard that it goes to had an owner. Until then the
        // calls fail, and each waits twice as long as the last one for the next.
        let (_, taker) = self.owner(wait.shards[1], wait.until);
        let ready = if taker > handed_over {
            let ready = taker + RECOVERY;
            ready + (ready - handed_over) + FIRST_RETRY
        } else {
            handed_over
        };
        let most = ready + self.messages(wait) + after_an_end;
        assert!(
            wait.until <= most,
            "{wait:?}, met at {met:?}, was done only then and not by {most:?}:\n{}",
            self.trace
        );
    }

    fn all_in_time(&self, wake_ups: WakeUps) {
        for wait in &self.waits {
            self.is_in_time(wait, wake_ups, Duration::ZERO);
        }
    }
}

/// Carry the same errands out twice, once by loops that never rest and once by loops that do.
/// Each piece of work has to be met within the same bound in both.
fn nothing_is_later(fleet: Fleet, errands: &[Errand]) {
    let [never, rests] = [true, false].map(|never_rest| {
        let run = fleet.build();
        if never_rest {
            run.never_rest();
        }
        let done = fleet.drive(run, errands, Vec::new());
        done.all_in_time(WakeUps::Come);
        let waits = done.waits.into_iter();
        waits.map(|it| (it.errand, it.work)).collect::<Vec<_>>()
    });
    assert_eq!(never, rests, "both had the same to do");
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
// Whenever a node ends, whoever has its shards next finds all that was committed with its
// first look at each part of them.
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

/// When [`NODE`] last started again before `by`.
fn last_start(trace: &Trace, by: Duration) -> Duration {
    let starts = steps(trace, &format!("fault: bounce {NODE}")).into_iter();
    starts.take_while(|at| *at <= by).last().unwrap_or_default()
}

fn a_new_owner_looks_at_everything(fleet: Fleet) {
    let errands = errands::draw_apart(seed());
    let run = fleet.build();
    let drains = matches!(fleet, Fleet::TwoNodes);
    let ends = errands::a_node_ends_in_each(seed(), &errands, fleet.hosts(), drains);
    // Without wake-ups the first look of a new owner is all that can find the work in time.
    run.gate_wakes(Unreliable::never(run.trace_handle()));
    let done = fleet.drive(run, &errands, ends);
    let mut found_by_new_owners = BTreeSet::new();
    for wait in &done.waits {
        // A shard can change hands again before the work is done.
        let (_, since) = done.owner(wait.shards[0], wait.until);
        if since > wait.made {
            found_by_new_owners.insert(wait.work);
        }
        done.is_in_time(wait, WakeUps::MayBeLost, AFTER_AN_END);
    }
    // In rare runs one loop has a look between the commit and the end of its node.
    assert!(
        found_by_new_owners.len() >= 2,
        "new owners had only {found_by_new_owners:?} to find:\n{}",
        done.trace
    );
}

// Feature: quiet-scanners, Property 6
// Wake-ups are lost and come late at random, and all work is done. What waited for a wake-up
// that was lost is found by the next look that its loop had planned.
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
    let done = fleet.drive(run, &errands, Vec::new());
    done.all_in_time(WakeUps::MayBeLost);
}

/// Two minutes after a loop has begun to rest, its last look was just over and the next one
/// is a minute away: it has looked after 1, 3, 7, 15, 31, 63 and 123 seconds.
const JUST_LOOKED: Duration = Duration::from_secs(125);

// Feature: quiet-scanners, Property 6
// No wake-up gets through the gate, and the loops have just looked. If one of them finds its
// work before its next look is due, there is a wake-up that the gate doesn't see.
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
    let done = fleet.drive(run, &errands, Vec::new());
    done.all_in_time(WakeUps::MayBeLost);
    for wait in &done.waits {
        let (_, since) = done.owner(wait.shards[0], wait.until);
        let planned = done.looks_for(wait).planned(since, wait.made);
        // A rest that is planned from two looks is longer than the loop's own by up to twice
        // the time that the second of them waited for its round.
        assert!(
            wait.until + 2 * ROUND >= planned,
            "{wait:?} was done long before {planned:?}, so something woke the loop:\n{}",
            done.trace
        );
        // The release and the result can follow what came before them in the same stream. The
        // others began while their loops were at rest for a long time.
        let from_rest = matches!(wait.work, Work::Timer | Work::ChildStart | Work::StickyTask);
        assert!(
            !from_rest || wait.time() >= looks::LONGEST_REST / 2,
            "{wait:?} took only {:?}, so its loop didn't rest:\n{}",
            wait.time(),
            done.trace
        );
    }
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
        let lost = steps(&done.trace, &format!("a wake-up is lost: {hint}"));
        assert!(
            lost.iter().any(|at| *at >= JUST_LOOKED),
            "the gate wasn't asked for {hint}:\n{}",
            done.trace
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
    fleet
        .drive(run, &errands, Vec::new())
        .all_in_time(WakeUps::Come);
}
