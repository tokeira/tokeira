//! Shards move from the nodes of one release to those of the next, once each, and
//! no workflow notices more than a pause.
//!
//! Every run here has the same end: each shard is on a new node and answers, each
//! workflow has completed once, and the end of the upgrade is recorded once every
//! old node is gone. The worker's script looks for that, and the rules of
//! [`turmoil_sim::oracle::upgrade`] are judged on every tick and every message,
//! so a run that returns has kept all of them.
//!
//! There are three upgrades, one for each step between data versions: from 0.9.1 to
//! 0.10.0, from 0.10.0 to this release, and from this release to the next. In the
//! last two the old nodes run this release's code. Nobody can change that code any
//! more by the time the last one comes. The tests are in [`from_0_9_1`],
//! [`from_0_10_0`] and [`to_the_next_release`], and most scenarios are in all three.
//!
//! The first scenarios have one thing go wrong each, at the moment at which it
//! costs most. [`random_faults_never_strand_a_shard`] draws a schedule from the
//! seed. The last ones put a defect into the run and expect a rule to name it: a
//! rule that never fails says nothing.

use std::{env, process::Command, thread, time::Duration};

use tokeira_storage::{CallFault, LeaseCall, PlannedFault};
use tokeira_types::{
    ShardId,
    data_version::{DATA_VERSION, DataVersion},
};
use turmoil_sim::{
    Trace,
    faults::{Action, Fault, HEALED, Trigger, random},
    oracle::upgrade::{FULL, MOVED, REFUSES},
    topology::{
        self,
        upgrade::{Broken, CONTROLLERS, NEW_NODES, OLD_NODES, SHARDS, Upgrade},
    },
};

use crate::{logs, seed};

/// What a reader takes 0.9.1 for, which writes no data version. Its nodes are played
/// here, because this repository doesn't have their code.
const V0_9_1: DataVersion = DataVersion(0);

/// Two releases that follow each other.
#[derive(Clone, Copy, Debug)]
struct Pair {
    old: DataVersion,
    new: DataVersion,
    /// The module that has the tests of this upgrade.
    module: &'static str,
}

impl Pair {
    fn upgrade(self) -> Upgrade {
        self.upgrade_on(seed())
    }

    fn upgrade_on(self, seed: u64) -> Upgrade {
        logs();
        topology::upgrade(seed, self.old, self.new)
    }

    /// The upgrade that the random faults of `seed` happen to. With every other
    /// seed it begins beside an older controller, unless that would be 0.9.1's.
    fn for_random_faults(self, seed: u64) -> Upgrade {
        let upgrade = self.upgrade_on(seed);
        if self.old != V0_9_1 && seed.is_multiple_of(2) {
            upgrade.with_an_older_controller()
        } else {
            upgrade
        }
    }

    /// When the new nodes come. Old nodes that run the code here need their shards
    /// first.
    fn new_nodes_come(self) -> Duration {
        Duration::from_secs(if self.old == V0_9_1 { 0 } else { 15 })
    }
}

/// Make a test of each scenario that is named, with `$pair` as its upgrade.
macro_rules! tests {
    ($pair:ident: $($scenario:ident,)*) => {
        $(
            #[test]
            fn $scenario() {
                super::$scenario($pair);
            }
        )*
    };
}

/// The upgrade from 0.9.1, which has no data version, to the first release with one.
/// A store has to go through that one before a later release serves it.
mod from_0_9_1 {
    use super::{DataVersion, Pair, V0_9_1};

    const PAIR: Pair = Pair {
        old: V0_9_1,
        new: DataVersion(1),
        module: "from_0_9_1",
    };

    tests! { PAIR:
        old_nodes_on_one_controller_and_new_ones_on_the_other,
        the_new_nodes_controller_goes_silent_in_the_middle,
        every_take_fails_on_one_node,
        one_shard_fails_on_every_node_before_its_mark,
        one_shard_fails_on_every_node_after_its_mark,
        a_new_node_drains_in_a_take,
        the_last_new_node_is_lost_and_comes_back,
        old_nodes_take_back_what_no_new_one_could,
        one_new_node_takes_over_every_shard,
        random_faults_never_strand_a_shard,
        the_same_seed_replays_the_same_upgrade,
        a_plan_that_ignores_the_places_in_the_store_is_caught,
        random_faults_catch_a_plan_that_ignores_the_places,
        a_take_that_is_not_counted_while_it_lasts_is_caught,
        a_stream_that_ends_when_a_take_fails_is_caught,
        a_failing_shard_offered_again_at_once_is_caught,
        // Only a node of 0.9.1 takes a lease without an owner for a free one.
        a_release_that_clears_the_owner_is_caught,
        // The next upgrade is the first in which this one goes wrong.
        counting_any_mark_is_no_defect_yet,
    }
}

/// The upgrade from 0.10.0, which has the first data version, to this release. The old
/// nodes run the code here, and only their data version is 0.10.0's.
mod from_0_10_0 {
    use super::{DATA_VERSION, DataVersion, Pair};

    const PAIR: Pair = Pair {
        old: DataVersion(1),
        new: DATA_VERSION,
        module: "from_0_10_0",
    };

    tests! { PAIR:
        old_nodes_on_one_controller_and_new_ones_on_the_other,
        the_new_nodes_controller_goes_silent_in_the_middle,
        every_take_fails_on_one_node,
        one_shard_fails_on_every_node_before_its_mark,
        one_shard_fails_on_every_node_after_its_mark,
        a_new_node_drains_in_a_take,
        the_last_new_node_is_lost_and_comes_back,
        old_nodes_take_back_what_no_new_one_could,
        one_new_node_takes_over_every_shard,
        random_faults_never_strand_a_shard,
        the_same_seed_replays_the_same_upgrade,
        a_plan_that_ignores_the_places_in_the_store_is_caught,
        random_faults_catch_a_plan_that_ignores_the_places,
        a_take_that_is_not_counted_while_it_lasts_is_caught,
        a_stream_that_ends_when_a_take_fails_is_caught,
        a_failing_shard_offered_again_at_once_is_caught,
        // A node of 0.9.1 can do or show none of these.
        an_old_node_starts_again_until_the_migrations_are_recorded,
        an_old_node_refuses_what_an_older_controller_offers,
        an_old_node_fails_every_take,
        an_older_controller_runs_on,
        an_old_stream_that_ends_when_a_take_fails_is_caught,
        a_plan_that_counts_any_mark_is_caught,
    }
}

/// The upgrade from this release to the one after it, whose data version is one
/// higher.
mod to_the_next_release {
    use super::{DATA_VERSION, DataVersion, Pair};

    const PAIR: Pair = Pair {
        old: DATA_VERSION,
        new: DataVersion(DATA_VERSION.0 + 1),
        module: "to_the_next_release",
    };

    tests! { PAIR:
        old_nodes_on_one_controller_and_new_ones_on_the_other,
        the_new_nodes_controller_goes_silent_in_the_middle,
        every_take_fails_on_one_node,
        one_shard_fails_on_every_node_before_its_mark,
        one_shard_fails_on_every_node_after_its_mark,
        a_new_node_drains_in_a_take,
        the_last_new_node_is_lost_and_comes_back,
        old_nodes_take_back_what_no_new_one_could,
        one_new_node_takes_over_every_shard,
        random_faults_never_strand_a_shard,
        the_same_seed_replays_the_same_upgrade,
        a_plan_that_ignores_the_places_in_the_store_is_caught,
        random_faults_catch_a_plan_that_ignores_the_places,
        a_take_that_is_not_counted_while_it_lasts_is_caught,
        a_stream_that_ends_when_a_take_fails_is_caught,
        a_failing_shard_offered_again_at_once_is_caught,
        // A node of 0.9.1 can do or show none of these.
        an_old_node_starts_again_until_the_migrations_are_recorded,
        an_old_node_refuses_what_an_older_controller_offers,
        an_old_node_fails_every_take,
        an_older_controller_runs_on,
        an_old_stream_that_ends_when_a_take_fails_is_caught,
        a_plan_that_counts_any_mark_is_caught,
    }
}

/// The shard that fails in a scenario about one.
const FAILS: ShardId = ShardId(5);
/// Later than a move without a fault takes.
const LONG: Duration = Duration::from_secs(180);
/// How many random runs have to find a defect between them. Three in four do by
/// themselves.
const RANDOM_TRIES: usize = 10;

/// Run `upgrade` with `faults` to its end.
fn ends_well(upgrade: Upgrade, faults: impl IntoIterator<Item = Fault>) -> Trace {
    upgrade
        .drive(faults)
        .unwrap_or_else(|error| panic!("{error:#}"))
}

/// Where the first step is that contains `text`.
fn step(trace: &Trace, text: &str) -> usize {
    trace
        .steps
        .iter()
        .position(|step| step.contains(text))
        .unwrap_or_else(|| panic!("no step says '{text}':\n{trace}"))
}

/// How many shards had moved when the step `text` was recorded.
fn moved_before(trace: &Trace, text: &str) -> usize {
    trace.steps[..step(trace, text)]
        .iter()
        .filter(|step| step.contains(MOVED))
        .count()
}

/// Let every `call` of `hosts` for `shard`, or for any shard, fail from `from` on
/// for as long as `lasts`.
fn fails_for_a_while(
    hosts: &[&'static str],
    call: LeaseCall,
    how: CallFault,
    shard: Option<ShardId>,
    from: Duration,
    lasts: Duration,
) -> [Fault; 2] {
    let mut fault = PlannedFault::next(call, how).until_lifted();
    if let Some(shard) = shard {
        fault = fault.for_shard(shard);
    }
    let plan = Action::Plan {
        hosts: hosts.to_vec(),
        fault: fault.clone(),
    };
    [
        Fault::at(from, plan),
        Fault::at(from + lasts, Action::Lift(fault)),
    ]
}

// Each controller hears one side only, so it learns from the store alone which
// places the other's nodes have and which shards they gave up.
fn old_nodes_on_one_controller_and_new_ones_on_the_other(pair: Pair) {
    let trace = ends_well(pair.upgrade().with_sides_apart(), []);
    for host in OLD_NODES {
        step(&trace, &format!("{host} registers at {}", CONTROLLERS[0]));
    }
    for host in NEW_NODES {
        step(&trace, &format!("{host} registers at {}", CONTROLLERS[1]));
    }
}

// Nobody tells the new nodes that their controller is gone. Until they have found
// out and connected to the other one, the shards that were given up for them wait
// and no other is asked for.
fn the_new_nodes_controller_goes_silent_in_the_middle(pair: Pair) {
    let silent = CONTROLLERS[1];
    let trace = ends_well(
        pair.upgrade().with_sides_apart(),
        [
            Fault::when_seen(MOVED, Action::Silence(silent)),
            Fault::after_seen(MOVED, LONG, Action::Wake(silent)),
        ],
    );
    let woken = format!("fault: let {silent} reach");
    assert_eq!(
        moved_before(&trace, &woken),
        SHARDS as usize,
        "the move waited for the silent controller:\n{trace}"
    );
}

fn every_take_fails_on_one_node(pair: Pair) {
    let broken = NEW_NODES[0];
    let trace = ends_well(
        pair.upgrade(),
        fails_for_a_while(
            &[broken],
            LeaseCall::ReadRecovery,
            CallFault::Conflict,
            None,
            Duration::ZERO,
            LONG,
        ),
    );
    assert_eq!(
        moved_before(&trace, "no longer planned"),
        SHARDS as usize,
        "the move waited for the broken node:\n{trace}"
    );
}

// No node commits a take of the shard, so it never gets a mark while this lasts.
fn one_shard_fails_on_every_node_before_its_mark(pair: Pair) {
    one_shard_fails_everywhere(pair, LeaseCall::Take);
}

// Each node marks the shard, can't recover it and gives it back.
fn one_shard_fails_on_every_node_after_its_mark(pair: Pair) {
    one_shard_fails_everywhere(pair, LeaseCall::ReadRecovery);
}

fn one_shard_fails_everywhere(pair: Pair, call: LeaseCall) {
    let trace = ends_well(
        pair.upgrade(),
        fails_for_a_while(
            &NEW_NODES,
            call,
            CallFault::Conflict,
            Some(FAILS),
            Duration::ZERO,
            LONG,
        ),
    );
    let mut offers = trace.steps[..step(&trace, "no longer planned")]
        .iter()
        .filter(|step| step.contains(" offers new-"))
        .filter(|step| step.ends_with(&format!(" shard {}", FAILS.0)));
    assert!(
        offers.nth(3).is_some(),
        "the shard wasn't offered again and again:\n{trace}"
    );
}

fn a_new_node_drains_in_a_take(pair: Pair) {
    let drains = NEW_NODES[0];
    let hangs = PlannedFault::next(LeaseCall::ReadRecovery, CallFault::Hang { applied: false })
        .until_lifted();
    let trace = ends_well(
        pair.upgrade(),
        [
            Fault::at(
                Duration::ZERO,
                Action::Plan {
                    hosts: vec![drains],
                    fault: hangs.clone(),
                },
            ),
            Fault::after_seen(MOVED, Duration::from_secs(1), Action::Drain(drains)),
            Fault::after_seen(MOVED, LONG, Action::Lift(hangs)),
        ],
    );
    let takes = format!("fault: {drains}'s recovery of shard");
    let hung = trace.steps[..step(&trace, &format!("fault: drain {drains}"))]
        .iter()
        .filter(|step| step.contains(&takes) && step.ends_with("never answers"))
        .count();
    assert_ne!(hung, 0, "the node wasn't taking a shard:\n{trace}");
    let stopped = step(&trace, &format!("{drains} has drained and is stopped"));
    assert!(
        stopped < step(&trace, "no longer planned"),
        "the drain waited for the take:\n{trace}"
    );
}

// The losses come so soon that a part of the shards is still on the old nodes.
// These keep what they have and get nothing back that has moved. One new node
// takes over what the three before it had, and the rest.
fn the_last_new_node_is_lost_and_comes_back(pair: Pair) {
    let [last, first, second] = NEW_NODES;
    let after = Duration::from_millis;
    let trace = ends_well(
        pair.upgrade(),
        [
            Fault::after_seen(MOVED, after(100), Action::Lose(first)),
            Fault::after_seen(MOVED, after(200), Action::Lose(second)),
            Fault::after_seen(MOVED, after(300), Action::Lose(last)),
            Fault::after_seen(MOVED, after(90_000), Action::Replace(last)),
        ],
    );
    let lost = step(&trace, &format!("fault: lose {last}"));
    let back = step(&trace, &format!("fault: replace {last}"));
    let moved = trace.steps[lost..back]
        .iter()
        .find(|step| step.contains(MOVED));
    assert_eq!(moved, None, "a shard moved to nobody:\n{trace}");
}

// The way back is open until the first mark. No new node can commit a take, so
// whoever upgrades the fleet removes them. An old node then has to take a shard
// back that was given up for them, although their migrations are recorded.
fn old_nodes_take_back_what_no_new_one_could(pair: Pair) {
    let removed = pair.new_nodes_come() + Duration::from_secs(60);
    let back = removed + Duration::from_secs(90);
    let [plan, lift] = fails_for_a_while(
        &NEW_NODES,
        LeaseCall::Take,
        CallFault::Conflict,
        None,
        Duration::ZERO,
        removed,
    );
    let mut faults = vec![plan];
    faults.extend(NEW_NODES.map(|host| Fault::at(removed, Action::Lose(host))));
    faults.push(lift);
    faults.extend(NEW_NODES.map(|host| Fault::at(back, Action::Replace(host))));
    let trace = ends_well(pair.upgrade(), faults);

    let given_up = trace.steps[..step(&trace, "fault: lose")]
        .iter()
        .find(|step| step.contains(" asks old-"));
    assert!(given_up.is_some(), "no shard was given up:\n{trace}");
    let owner_at = |shard: ShardId| {
        let mut changes = trace
            .owners
            .iter()
            .filter(|change| change.shard == shard && change.at < back);
        changes.next_back().and_then(|change| change.host.clone())
    };
    let owners: Vec<_> = (0..SHARDS).map(ShardId).filter_map(owner_at).collect();
    assert_eq!(owners.len(), SHARDS as usize, "one has no owner:\n{trace}");
    assert!(
        owners
            .iter()
            .all(|owner| OLD_NODES.contains(&owner.as_str())),
        "an old node didn't get its shard back:\n{trace}"
    );
}

/// Leave every shard to one new node, all at once.
///
/// The leases of the old nodes run out one after the other once the nodes have
/// ended. A new node that is there already gets the shards as they come free, so
/// all of them are lost, and one comes back when the last lease is over.
fn one_new_node_is_left() -> Vec<Fault> {
    let soon = Duration::from_secs(1);
    let lost = NEW_NODES.map(|host| Fault::at(soon, Action::Lose(host)));
    let stopped = OLD_NODES.map(|host| Fault::at(soon, Action::Stop(host)));
    let back = Fault::at(Duration::from_secs(60), Action::Replace(NEW_NODES[0]));
    lost.into_iter().chain(stopped).chain([back]).collect()
}

// There are more shards than it may recover at once, so a place that comes free
// is filled again until none is left to offer.
fn one_new_node_takes_over_every_shard(pair: Pair) {
    let trace = ends_well(pair.upgrade(), one_new_node_is_left());
    let full = trace.steps.iter().filter(|step| step.contains(FULL));
    assert!(
        full.count() >= 3,
        "the node hardly ever had as many shards as it may:\n{trace}"
    );
}

// Before the new nodes have recorded their migrations a node that crashed comes
// back and joins the fleet again. After that its release can't start on the store
// any more, and its shards move without it.
fn an_old_node_starts_again_until_the_migrations_are_recorded(pair: Pair) {
    let [early, late, _] = OLD_NODES;
    let trace = ends_well(
        pair.upgrade(),
        [
            Fault::at(Duration::from_secs(8), Action::Crash(early)),
            Fault::at(Duration::from_secs(10), Action::Bounce(early)),
            Fault::when_seen(MOVED, Action::Crash(late)),
            Fault::after_seen(MOVED, Duration::from_secs(5), Action::Bounce(late)),
        ],
    );
    let bounced = step(&trace, &format!("fault: bounce {early}"));
    let registers = format!("{early} registers at");
    assert!(
        trace.steps[bounced..]
            .iter()
            .any(|step| step.contains(&registers)),
        "{early} never joined again:\n{trace}"
    );
    step(&trace, &format!("{late} can't start any more"));
}

// A controller of this release can run on beside those of the next. For it the
// upgrade is over, a free shard is a free shard, and it offers it to a node of its
// own release. The node must leave a shard alone that has moved, say so, and keep
// its stream.
fn an_old_node_refuses_what_an_older_controller_offers(pair: Pair) {
    let old = OLD_NODES[0];
    let mut faults = Vec::from(fails_for_a_while(
        &NEW_NODES,
        LeaseCall::ReadRecovery,
        CallFault::Conflict,
        Some(FAILS),
        Duration::ZERO,
        LONG,
    ));
    faults.extend((0..40).map(|again| {
        Fault::new(
            Trigger::Seen {
                text: MOVED,
                delay: Duration::from_secs(1) * again,
            },
            Action::OfferStray(old, FAILS),
        )
    }));
    let trace = ends_well(pair.upgrade(), faults);
    let refused = format!("{old} {REFUSES} shard {}", FAILS.0);
    let moved = step(&trace, &format!("shard {} {MOVED}", FAILS.0));
    assert!(
        trace.steps[moved..]
            .iter()
            .any(|step| step.contains(&refused)),
        "the node said nothing of the shard once it had moved:\n{trace}"
    );
}

// The controllers pass over what an old node says of its takes, and offer shards
// in turn as 0.9.1's do. The node names each failure all the same, gives the shard
// back, and keeps its stream.
fn an_old_node_fails_every_take(pair: Pair) {
    ends_well(
        pair.upgrade(),
        fails_for_a_while(
            &[OLD_NODES[0]],
            LeaseCall::ReadRecovery,
            CallFault::Conflict,
            None,
            Duration::ZERO,
            LONG,
        ),
    );
}

// A controller that nobody has replaced yet hears one or two of the old nodes. For
// it the upgrade is long over. It asks nobody for a shard and offers a free one to
// an old node, also one that has moved. Whoever it hears keeps its shards until it
// is replaced, and the new nodes go to the other controller.
fn an_older_controller_runs_on(pair: Pair) {
    let older = CONTROLLERS[0];
    let replaced = Duration::from_secs(150);
    let trace = ends_well(
        pair.upgrade().with_an_older_controller(),
        [
            Fault::at(replaced, Action::Stop(older)),
            Fault::at(replaced + Duration::from_secs(1), Action::Bounce(older)),
        ],
    );
    let before = &trace.steps[..step(&trace, &format!("fault: tell {older} to end"))];
    for host in NEW_NODES {
        let registers = format!("{host} registers at {older}");
        assert!(
            !before.iter().any(|step| step.contains(&registers)),
            "a new node stayed with the older controller:\n{trace}"
        );
    }
}

fn random_faults_never_strand_a_shard(pair: Pair) {
    let upgrade = pair.for_random_faults(seed());
    let trace = ends_well(upgrade, random(seed(), upgrade.reach()));
    step(&trace, HEALED);
}

// Invariant: an upgrade replays from its seed, faults and messages included, so a
// failing seed can be looked at again.
//
// Each run has a process of its own, as it has for whoever looks at a seed. Tokio
// numbers its tasks through the whole process and ends those of a crashed host in
// an order that follows the numbers, so a second run in one process would close
// the host's connections in another order.
//
// All of them have to agree. What the seed doesn't decide may have two outcomes
// only, such as the order of two hosts, and then two of any three runs agree.
fn the_same_seed_replays_the_same_upgrade(pair: Pair) {
    let [first, others @ ..] = thread::scope(|scope| {
        [(); 4]
            .map(|()| scope.spawn(move || steps_of_a_process(pair)))
            .map(|run| run.join().expect("a run returns its steps"))
    });
    assert!(!first.is_empty(), "the run printed no trace");
    let Some(other) = others.iter().find(|other| **other != first) else {
        return;
    };
    let at = first
        .iter()
        .zip(other)
        .position(|(a, b)| a != b)
        .unwrap_or(first.len().min(other.len()));
    let some = |steps: &[String]| steps[..steps.len().min(8)].join("\n");
    panic!(
        "two runs part after:\n{}\none:\n{}\nthe other:\n{}",
        first[at.saturating_sub(8)..at].join("\n"),
        some(&first[at..]),
        some(&other[at..])
    );
}

/// Run [`random_faults_never_strand_a_shard`] in a new process on this test's
/// seed, and return the steps that its trace shows.
fn steps_of_a_process(pair: Pair) -> Vec<String> {
    let this = env::current_exe().expect("a test knows its own binary");
    let ran = Command::new(this)
        .args(["--exact", "--nocapture"])
        .arg(format!(
            "upgrade::{}::random_faults_never_strand_a_shard",
            pair.module
        ))
        .env("TURMOIL_SEED", seed().to_string())
        .env("RUST_LOG", "turmoil_sim::trace=debug")
        .output()
        .expect("the test's own binary starts");
    let printed = String::from_utf8_lossy(&ran.stdout);
    assert!(ran.status.success(), "the run failed:\n{printed}");
    printed
        .lines()
        .filter(|line| line.contains(" ms  "))
        .map(str::to_owned)
        .collect()
}

/// Expect that a rule finds the defect in `upgrade`, and says `what`.
fn is_caught(upgrade: Upgrade, faults: impl IntoIterator<Item = Fault>, what: &str) {
    let error = match upgrade.drive(faults) {
        Ok(trace) => panic!("no rule finds the defect:\n{trace}"),
        Err(error) => format!("{error:#}"),
    };
    let found = error.lines().next().unwrap_or_default();
    assert!(
        found.contains(what),
        "another rule than '{what}' was broken first: {error}"
    );
}

// The recoveries take so long that every node still has its first shard when the
// controllers plan again. A node that hasn't recovered any has a single place, so
// nobody may be asked for another shard yet.
fn a_plan_that_ignores_the_places_in_the_store_is_caught(pair: Pair) {
    is_caught(
        pair.upgrade().with_defect(Broken::PlacesIgnored),
        fails_for_a_while(
            &NEW_NODES,
            LeaseCall::ReadRecovery,
            CallFault::Late(Duration::from_secs(3)),
            None,
            Duration::ZERO,
            LONG,
        ),
        "need a place",
    );
}

// The random faults know nothing of this defect. They find it when they slow the
// recoveries down while shards are asked for, which not every seed does.
fn random_faults_catch_a_plan_that_ignores_the_places(pair: Pair) {
    let caught = (seed()..).take(RANDOM_TRIES).position(|seed| {
        let upgrade = pair.for_random_faults(seed);
        upgrade
            .with_defect(Broken::PlacesIgnored)
            .drive(random(seed, upgrade.reach()))
            .is_err_and(|error| format!("{error:#}").contains("need a place"))
    });
    println!("caught by try {caught:?}");
    assert!(caught.is_some(), "{RANDOM_TRIES} random runs find nothing");
}

// The recoveries last longer than the time between two heartbeats, so the node
// says of its first ten that they are under way, and is offered the rest.
fn a_take_that_is_not_counted_while_it_lasts_is_caught(pair: Pair) {
    let mut faults = one_new_node_is_left();
    faults.extend(fails_for_a_while(
        &NEW_NODES,
        LeaseCall::ReadRecovery,
        CallFault::Late(Duration::from_secs(8)),
        None,
        Duration::ZERO,
        LONG,
    ));
    is_caught(
        pair.upgrade().with_defect(Broken::TakesUncounted),
        faults,
        "shards at once, more than 10",
    );
}

fn a_stream_that_ends_when_a_take_fails_is_caught(pair: Pair) {
    ending_the_stream_over_a_failure_is_caught(pair, NEW_NODES[0]);
}

fn an_old_stream_that_ends_when_a_take_fails_is_caught(pair: Pair) {
    ending_the_stream_over_a_failure_is_caught(pair, OLD_NODES[0]);
}

fn ending_the_stream_over_a_failure_is_caught(pair: Pair, host: &'static str) {
    is_caught(
        pair.upgrade().with_defect(Broken::StreamEndsOnFailure),
        fails_for_a_while(
            &[host],
            LeaseCall::ReadRecovery,
            CallFault::Conflict,
            None,
            Duration::ZERO,
            LONG,
        ),
        &format!("the stream of {host} at"),
    );
}

// An older controller offers an old node every shard while one that has moved is
// free: its new owner can't recover it and has given it back.
fn a_release_that_clears_the_owner_is_caught(pair: Pair) {
    let mut faults = Vec::from(fails_for_a_while(
        &NEW_NODES,
        LeaseCall::ReadRecovery,
        CallFault::Conflict,
        Some(FAILS),
        Duration::ZERO,
        LONG,
    ));
    faults.extend((0..40).map(|again| {
        Fault::new(
            Trigger::Seen {
                text: MOVED,
                delay: Duration::from_secs(1) * again,
            },
            Action::OfferStray(OLD_NODES[0], FAILS),
        )
    }));
    is_caught(
        pair.upgrade().with_defect(Broken::OwnerCleared),
        faults,
        "a node of the release before, owns shard 5, which is marked",
    );
}

fn a_failing_shard_offered_again_at_once_is_caught(pair: Pair) {
    is_caught(
        pair.upgrade().with_defect(Broken::FailureForgotten),
        fails_for_a_while(
            &[NEW_NODES[0]],
            LeaseCall::ReadRecovery,
            CallFault::Conflict,
            None,
            Duration::ZERO,
            LONG,
        ),
        "which it failed less than 30 s ago",
    );
}

// A shard that this release has marked is one that has yet to move in the next
// upgrade. Controllers that ask whether there is a mark, and not whose, believe
// that the move has begun, and give the new nodes what the old ones should have.
fn a_plan_that_counts_any_mark_is_caught(pair: Pair) {
    is_caught(
        pair.upgrade().with_defect(Broken::AnyMarkCounts),
        [],
        "offered a shard before the move began",
    );
}

fn counting_any_mark_is_no_defect_yet(pair: Pair) {
    ends_well(pair.upgrade().with_defect(Broken::AnyMarkCounts), []);
}
