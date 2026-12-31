//! One store call fails, and no shard stays without an owner for it.
//!
//! Property: after any single failed call of those that take, keep, give back
//! or read leases, begin a recovery, or tell the controllers of a node, every
//! shard has an owner that serves it within a bound; at no time does a shard have
//! two owners at one epoch; and every shard that the call wasn't about is served
//! without a gap. "Serves" is judged from outside, by the probe.
//!
//! # The bounds
//!
//! They are sums of waits that the design has, each read from the constant that
//! sets it where this crate can, so they follow the product and are never
//! adjusted to a measurement. A case that takes longer has found a wait that
//! nobody planned. [`Leaves::NoLease`] and [`Leaves::ALease`] say which waits
//! count.
//!
//! Three waits of the controller don't, each of five seconds: until it gives up
//! a call; until it offers a shard again to the only node left, if that node
//! just failed to take it; and until it offers a shard to another node while the
//! one that it offered it to says nothing. The cases keep to the bounds without
//! them, because a new route reaches the edges sooner than the sums allow for.
//!
//! # The cases
//!
//! Each row of [`cases!`] is one test, so they run in parallel and one that
//! fails names the call and the fault.
//! [`every_call_that_a_host_makes_has_rows`] fails once a host makes a call that
//! can fail in a way that has no row. The ways that no call can fail in are in
//! [`can_fail_so`]. Moments that have no row:
//!
//! - A release at the start: a node that starts owns nothing yet.
//! - The lost answer of a read, other than of the first: its caller gets an
//!   error, as from a conflict, and nothing has changed in the store either way.
//! - A dropped take, other than by a crash: nothing but its limit drops the
//!   statement of a take while its node runs. A node that ends waits for it.
//! - The recording by a node that has no shard to take. New nodes record so
//!   while nodes of the older release still serve, and this cluster has none.
//!
//! One call that could fail has no row at all, the listing of all leases. The
//! controller makes it only when an edge asks for one shard's owner, which an
//! edge does before it forwards a call, and these nodes forward none. The routes
//! that it sends every edge come from the read that places shards.

use std::{collections::BTreeSet, time::Duration};

use anyhow::ensure;
use tokeira_edge::LONGEST_ROUTING_WAIT;
use tokeira_engine::TokeiraConfig;
use tokeira_storage::{
    CallFault::{self, Conflict, Hang, LostAnswer},
    LeaseCall, PlannedFault,
    dsql::DsqlPoolConfig,
};
use tokeira_types::ShardId;
use turmoil_sim::{
    Trace,
    faults::{Action, Aftermath, Fault},
    oracle,
    probe::{self, ALL_SERVED, Watch},
    topology::{CONTROLLER, Cluster, Formation, NODES, PREVIOUS_GENERATION, THREE_NODES},
};

use crate::{logs, seed};

/// A call that takes effect and never answers.
const HANG_APPLIED: CallFault = Hang { applied: true };
/// A call that neither takes effect nor answers.
const HANG: CallFault = Hang { applied: false };
/// The controller as the maker of a call.
const THE_CONTROLLER: &[&str] = &[CONTROLLER];
/// The node that ends, in a case where one has to: its shards then move.
const ENDS: &str = "node-b";
/// The shard whose first take fails, in a case about what follows such a take.
const FAILS_FIRST: ShardId = ShardId(0);
/// The step recorded for each shard that the previous generation hands back.
const FREED: &str = "is owned by nobody";

/// How often the controller places shards while none has to move: what its
/// binary takes when no `placement_interval_secs` is set. That default is
/// private to the binary, so it is repeated here.
const PLACEMENT_INTERVAL: Duration = Duration::from_secs(5);
/// How long the controller leaves a shard alone after the only node left has
/// failed to take it. Private to the controller, so it is repeated here.
const RETRY_AFTER: Duration = Duration::from_secs(5);
/// How long a take may last, or a retry on the way there, beyond the waits that
/// have a constant.
const TAKE_ALLOWANCE: Duration = Duration::from_secs(1);
/// How long a run goes on after the bound has passed: enough for one more round
/// for each shard, all nodes asked.
const LAST_ROUND: Duration = Duration::from_secs(3);

/// What a fault leaves behind in the store, and so how long the shard may be
/// silent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Leaves {
    /// Nothing. The failed call has to be repeated, and may cost no more than
    /// one pass of the controller, the wait before a node connects again, the
    /// take, and the wait until every edge has read the new route.
    NoLease,
    /// A lease that nobody serves: a node's that doesn't know of it, or that is
    /// gone. The next owner has to wait until it lapses, and the controller to
    /// see that, which takes it a second pass. Or a node's that can't recover
    /// the shard. It gives the lease back when the store hasn't answered for as
    /// long as a lease takes to lapse.
    ALease,
    /// Not even a pause. The owner keeps the shard at its epoch.
    NoTrace,
}

impl Leaves {
    fn bound(self) -> Duration {
        let reconnect = Duration::from_millis(
            TokeiraConfig::default()
                .infrastructure
                .placement
                .reconnect_base_delay_ms,
        );
        let once_offered = reconnect + TAKE_ALLOWANCE + LONGEST_ROUTING_WAIT;
        match self {
            Self::NoLease | Self::NoTrace => PLACEMENT_INTERVAL + once_offered,
            Self::ALease => lease() + 2 * PLACEMENT_INTERVAL + once_offered,
        }
    }
}

/// How long the DSQL store grants a lease for.
fn lease() -> Duration {
    DsqlPoolConfig::default().lease_duration.unsigned_abs()
}

/// When the fault is planned. It hits the next call of its kind.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum When {
    /// Before any host runs.
    AtTheStart,
    /// When the previous generation has handed the first shard back.
    Freed,
    /// Once every shard is served.
    Served,
}

/// One call that fails in one way.
#[derive(Clone, Copy, Debug)]
struct Case {
    cluster: Cluster,
    /// Whose calls can meet the fault.
    hosts: &'static [&'static str],
    call: LeaseCall,
    fault: CallFault,
    when: When,
    /// How many calls of that kind go through first.
    after: usize,
    then: Aftermath,
    /// Whether [`ENDS`] is told to end when the fault is planned.
    a_node_ends: bool,
    /// Whether the first take of [`FAILS_FIRST`] fails before, and the fault is
    /// for a call about that shard.
    after_a_failed_take: bool,
    leaves: Leaves,
}

/// The product's own times, instead of the shorter ones of the other scenarios.
/// The longer runs that this takes are made of longer steps.
fn cluster(formation: Formation) -> Cluster {
    Cluster {
        lease: lease(),
        placement_interval: PLACEMENT_INTERVAL,
        formation,
        restarts_nodes: true,
        tick: Duration::from_millis(5),
        ..Cluster::default()
    }
}

/// Both nodes start together on an empty store, and the first call of its kind
/// fails.
fn at_the_start(hosts: &'static [&'static str], call: LeaseCall, fault: CallFault) -> Case {
    Case {
        cluster: cluster(Formation::Together),
        hosts,
        call,
        fault,
        when: When::AtTheStart,
        after: 0,
        then: Aftermath::Nothing,
        a_node_ends: false,
        after_a_failed_take: false,
        leaves: Leaves::NoLease,
    }
}

/// The first call of its kind fails, and only then does a previous generation
/// hand its shards back. The nodes have registered by that time, so nothing but
/// a pass of the controller can still offer them any.
fn before_a_handover(hosts: &'static [&'static str], call: LeaseCall, fault: CallFault) -> Case {
    Case {
        cluster: cluster(Formation::Handover),
        ..at_the_start(hosts, call, fault)
    }
}

/// A previous generation of 0.9.1 hands its shards back, and the next call
/// fails. The upgrade isn't finished, so a controller offers a shard only once
/// it has written down that it does.
fn as_shards_come_free(hosts: &'static [&'static str], call: LeaseCall, fault: CallFault) -> Case {
    Case {
        when: When::Freed,
        ..before_a_handover(hosts, call, fault).after_0_9_1()
    }
}

/// Every shard is served, both nodes own some, and the next call fails.
fn while_serving(hosts: &'static [&'static str], call: LeaseCall, fault: CallFault) -> Case {
    Case {
        when: When::Served,
        ..before_a_handover(hosts, call, fault)
    }
}

/// Whether a call can fail in this way at all. A read changes nothing, so it
/// makes no difference whether one that never answers was applied. And the store
/// tells nobody of a conflict in the removal of old reports.
fn can_fail_so(call: LeaseCall, fault: CallFault) -> bool {
    let reads = matches!(
        call,
        LeaseCall::ListLeases
            | LeaseCall::ReadUpgrade
            | LeaseCall::ReadGeneration
            | LeaseCall::ReadRecovery
    );
    !(reads && fault == HANG_APPLIED) && (call, fault) != (LeaseCall::ForgetSightings, Conflict)
}

impl Case {
    /// Let `calls` of its kind through first.
    fn after(self, calls: usize) -> Self {
        Self {
            after: calls,
            ..self
        }
    }

    fn then(self, then: Aftermath) -> Self {
        Self { then, ..self }
    }

    /// Tell [`ENDS`] to end, so that its shards are given back and taken by
    /// the others.
    fn as_a_node_ends(self) -> Self {
        Self {
            a_node_ends: true,
            ..self
        }
    }

    /// On a store that 0.9.1 has served, whose migrations are unrecorded.
    fn after_0_9_1(mut self) -> Self {
        self.cluster.left_by_previous_release = true;
        self
    }

    /// With a third node, for a case that loses two.
    fn of_three_nodes(mut self) -> Self {
        self.cluster.nodes = &THREE_NODES;
        self
    }

    /// The first take of a shard has failed, which the controllers have written
    /// down, and the call is about that shard.
    fn after_a_failed_take(self) -> Self {
        Self {
            after_a_failed_take: true,
            ..self
        }
    }

    fn leaving(self, leaves: Leaves) -> Self {
        Self { leaves, ..self }
    }

    /// How many planned store faults hit.
    fn hits(self) -> usize {
        1 + usize::from(self.after_a_failed_take)
    }

    fn faults(self) -> Vec<Fault> {
        let mut fault = PlannedFault::next(self.call, self.fault).after(self.after);
        let mut faults = Vec::new();
        if self.after_a_failed_take {
            fault = fault.for_shard(FAILS_FIRST);
            faults.push(Fault::at(
                Duration::ZERO,
                Action::FailCall {
                    hosts: self.cluster.nodes,
                    fault: PlannedFault::next(LeaseCall::Take, Conflict).for_shard(FAILS_FIRST),
                    then: Aftermath::Nothing,
                },
            ));
        }
        let fail = Action::FailCall {
            hosts: self.hosts,
            fault,
            then: self.then,
        };
        faults.push(match self.when {
            When::AtTheStart => Fault::at(Duration::ZERO, fail),
            When::Freed => Fault::when_seen(FREED, fail),
            When::Served => Fault::when_seen(ALL_SERVED, fail),
        });
        if self.a_node_ends {
            faults.push(Fault::when_seen(ALL_SERVED, Action::Stop(ENDS)));
        }
        faults
    }

    /// Check the property on the trace of its run, and return how long the
    /// slowest shard was silent.
    fn holds(self, trace: &Trace) -> anyhow::Result<Duration> {
        let hit = trace
            .store_faults
            .iter()
            .find(|fault| fault.news.call == self.call)
            .expect("a run whose fault never hit has failed already");
        let mut excused: BTreeSet<ShardId> = BTreeSet::new();
        if self.leaves != Leaves::NoTrace {
            excused.extend(hit.news.shard);
        }
        let gone = match self.then {
            Aftermath::Nothing => None,
            Aftermath::CrashCaller | Aftermath::BounceCaller | Aftermath::StopCaller => {
                Some(hit.host)
            }
            Aftermath::Crash(host) => Some(host),
        };
        for host in gone.into_iter().chain(self.a_node_ends.then_some(ENDS)) {
            excused.extend(oracle::shards_of(trace, host, Duration::ZERO));
        }
        // It gives everything back, if it still has it.
        excused.extend(oracle::shards_of(trace, PREVIOUS_GENERATION, hit.at));
        let bound = self.leaves.bound();
        // All of them, because one says how bad it is and another says why.
        let served = oracle::every_shard_is_served_within(
            trace,
            self.cluster.nodes,
            self.cluster.shards,
            hit.at,
            bound,
        );
        let broken: Vec<_> = [
            served.as_ref().err().map(ToString::to_string),
            oracle::no_other_shard_has_a_gap(trace, &excused, hit.at)
                .err()
                .map(|error| error.to_string()),
            // One that does may hurt nobody in this run, where another host does
            // its work. It would after a second fault.
            oracle::no_caller_waits_for_ever(trace, bound)
                .err()
                .map(|error| error.to_string()),
        ]
        .into_iter()
        .flatten()
        .collect();
        ensure!(broken.is_empty(), "{}", broken.join("\n  and "));
        served
    }
}

/// Run a case to its end.
fn run(name: &str, case: Case) -> Trace {
    logs();
    let mut run = case.cluster.build(seed()).expect("the cluster builds");
    run.observe(oracle::one_owner_per_epoch);
    probe::every_shard(
        &mut run,
        Watch {
            nodes: case.cluster.nodes,
            shards: case.cluster.shards,
            hits: case.hits(),
            lasting: case.leaves.bound() + LAST_ROUND,
        },
    );
    run.drive(case.faults())
        .unwrap_or_else(|error| panic!("{name}, seed {}: {error:#}", seed()))
}

/// Run a case and check the property.
fn check(name: &str, case: Case) {
    let bound = case.leaves.bound();
    let trace = run(name, case);
    match case.holds(&trace) {
        Ok(silent) => report(name, silent, bound),
        Err(error) => panic!("{name}, seed {}: {error:#}\ntrace:\n{trace}", seed()),
    }
}

/// Print how long the slowest shard was silent, for
/// `cargo nextest run --success-output final`.
fn report(name: &str, silent: Duration, bound: Duration) {
    println!(
        "{name}, seed {}: silent for {} ms at most, of {} ms allowed",
        seed(),
        silent.as_millis(),
        bound.as_millis()
    );
}

/// The table: one test for each row, named after what fails and how, and
/// `rows`, all of them.
macro_rules! cases {
    ($(mod $call:ident { $($name:ident: $case:expr;)* })*) => {
        $(mod $call {
            use super::*;

            $(
                #[test]
                fn $name() {
                    check(concat!(stringify!($call), "::", stringify!($name)), $case);
                }
            )*
        })*

        fn rows() -> Vec<Case> {
            vec![$($($case,)*)*]
        }
    };
}

cases! {
    // `prepare_to_take`: the first take on a store that 0.9.1 left records the
    // migrations, and a take that can't doesn't go on.
    mod recording {
        conflicts_at_the_start:
            at_the_start(&NODES, LeaseCall::PrepareToTake, Conflict).after_0_9_1();
        hangs_at_the_start:
            at_the_start(&NODES, LeaseCall::PrepareToTake, HANG).after_0_9_1();
        is_applied_and_hangs_at_the_start:
            at_the_start(&NODES, LeaseCall::PrepareToTake, HANG_APPLIED).after_0_9_1();
        loses_its_answer_at_the_start:
            at_the_start(&NODES, LeaseCall::PrepareToTake, LostAnswer).after_0_9_1();
        // The one drop of it in a node that goes on: a take that is told to end
        // while it waits for the recording.
        is_dropped_as_its_node_ends:
            at_the_start(&NODES, LeaseCall::PrepareToTake, HANG)
                .after_0_9_1()
                .then(Aftermath::StopCaller);
        is_applied_and_dropped_as_its_node_ends:
            at_the_start(&NODES, LeaseCall::PrepareToTake, HANG_APPLIED)
                .after_0_9_1()
                .then(Aftermath::StopCaller);
        is_dropped_by_a_crash:
            at_the_start(&NODES, LeaseCall::PrepareToTake, HANG)
                .after_0_9_1()
                .then(Aftermath::CrashCaller)
                .leaving(Leaves::ALease);
        conflicts_while_serving:
            while_serving(&["node-a"], LeaseCall::PrepareToTake, Conflict)
                .after_0_9_1()
                .as_a_node_ends();
        hangs_while_serving:
            while_serving(&["node-a"], LeaseCall::PrepareToTake, HANG)
                .after_0_9_1()
                .as_a_node_ends();
        loses_its_answer_while_serving:
            while_serving(&["node-a"], LeaseCall::PrepareToTake, LostAnswer)
                .after_0_9_1()
                .as_a_node_ends();
    }

    // `try_acquire_bundle`.
    mod take {
        conflicts_at_the_start:
            at_the_start(&NODES, LeaseCall::Take, Conflict);
        hangs_at_the_start:
            at_the_start(&NODES, LeaseCall::Take, HANG);
        is_applied_and_hangs_at_the_start:
            at_the_start(&NODES, LeaseCall::Take, HANG_APPLIED).leaving(Leaves::ALease);
        loses_its_answer_at_the_start:
            at_the_start(&NODES, LeaseCall::Take, LostAnswer).leaving(Leaves::ALease);
        // The crash of the node is the only thing that drops the statement.
        is_dropped_by_a_crash_at_the_start:
            at_the_start(&NODES, LeaseCall::Take, HANG)
                .then(Aftermath::CrashCaller)
                .leaving(Leaves::ALease);
        is_applied_and_dropped_by_a_crash_at_the_start:
            at_the_start(&NODES, LeaseCall::Take, HANG_APPLIED)
                .then(Aftermath::CrashCaller)
                .leaving(Leaves::ALease);
        conflicts_while_serving:
            while_serving(&["node-a"], LeaseCall::Take, Conflict).as_a_node_ends();
        hangs_while_serving:
            while_serving(&["node-a"], LeaseCall::Take, HANG).as_a_node_ends();
        is_applied_and_hangs_while_serving:
            while_serving(&["node-a"], LeaseCall::Take, HANG_APPLIED)
                .as_a_node_ends()
                .leaving(Leaves::ALease);
        loses_its_answer_while_serving:
            while_serving(&["node-a"], LeaseCall::Take, LostAnswer)
                .as_a_node_ends()
                .leaving(Leaves::ALease);
        is_applied_and_dropped_by_a_crash_while_serving:
            while_serving(&["node-a", "node-c"], LeaseCall::Take, HANG_APPLIED)
                .of_three_nodes()
                .as_a_node_ends()
                .then(Aftermath::CrashCaller)
                .leaving(Leaves::ALease);
    }

    // `list_recovery_candidates_for_shard`: a node that has the lease reads what
    // it has to recover before it serves the shard. It renews the lease
    // meanwhile, so nobody else can take the shard until it gives it back.
    mod recovery {
        conflicts_at_the_start:
            at_the_start(&NODES, LeaseCall::ReadRecovery, Conflict);
        loses_its_answer_at_the_start:
            at_the_start(&NODES, LeaseCall::ReadRecovery, LostAnswer);
        hangs_at_the_start:
            at_the_start(&NODES, LeaseCall::ReadRecovery, HANG).leaving(Leaves::ALease);
        is_dropped_as_its_node_ends:
            at_the_start(&NODES, LeaseCall::ReadRecovery, HANG).then(Aftermath::StopCaller);
        is_dropped_by_a_crash:
            at_the_start(&NODES, LeaseCall::ReadRecovery, HANG)
                .then(Aftermath::CrashCaller)
                .leaving(Leaves::ALease);
        conflicts_while_serving:
            while_serving(&["node-a"], LeaseCall::ReadRecovery, Conflict).as_a_node_ends();
        hangs_while_serving:
            while_serving(&["node-a"], LeaseCall::ReadRecovery, HANG)
                .as_a_node_ends()
                .leaving(Leaves::ALease);
    }

    // `renew_bundle`. The next renewal comes a second later and the lease lasts
    // thirty, so one that fails must cost nothing.
    mod renewal {
        conflicts_at_the_start:
            at_the_start(&NODES, LeaseCall::Renew, Conflict).leaving(Leaves::NoTrace);
        hangs_at_the_start:
            at_the_start(&NODES, LeaseCall::Renew, HANG).leaving(Leaves::NoTrace);
        is_applied_and_hangs_at_the_start:
            at_the_start(&NODES, LeaseCall::Renew, HANG_APPLIED).leaving(Leaves::NoTrace);
        loses_its_answer_at_the_start:
            at_the_start(&NODES, LeaseCall::Renew, LostAnswer).leaving(Leaves::NoTrace);
        conflicts_while_serving:
            while_serving(&NODES, LeaseCall::Renew, Conflict).leaving(Leaves::NoTrace);
        hangs_while_serving:
            while_serving(&NODES, LeaseCall::Renew, HANG).leaving(Leaves::NoTrace);
        is_applied_and_hangs_while_serving:
            while_serving(&NODES, LeaseCall::Renew, HANG_APPLIED).leaving(Leaves::NoTrace);
        loses_its_answer_while_serving:
            while_serving(&NODES, LeaseCall::Renew, LostAnswer).leaving(Leaves::NoTrace);
        // The release of the shard follows it at once.
        is_applied_and_dropped_as_its_node_ends:
            while_serving(&NODES, LeaseCall::Renew, HANG_APPLIED).then(Aftermath::StopCaller);
        is_applied_and_dropped_by_a_crash:
            while_serving(&NODES, LeaseCall::Renew, HANG_APPLIED)
                .then(Aftermath::CrashCaller)
                .leaving(Leaves::ALease);
    }

    // `relinquish_bundle`, of a node that ends.
    mod release {
        conflicts:
            while_serving(&[ENDS], LeaseCall::Release, Conflict).as_a_node_ends();
        hangs:
            while_serving(&[ENDS], LeaseCall::Release, HANG).as_a_node_ends();
        is_applied_and_hangs:
            while_serving(&[ENDS], LeaseCall::Release, HANG_APPLIED)
                .as_a_node_ends()
                .leaving(Leaves::ALease);
        loses_its_answer:
            while_serving(&[ENDS], LeaseCall::Release, LostAnswer).as_a_node_ends();
        is_dropped_by_a_crash:
            while_serving(&[ENDS], LeaseCall::Release, HANG)
                .as_a_node_ends()
                .then(Aftermath::CrashCaller)
                .leaving(Leaves::ALease);
        is_applied_and_dropped_by_a_crash:
            while_serving(&[ENDS], LeaseCall::Release, HANG_APPLIED)
                .as_a_node_ends()
                .then(Aftermath::CrashCaller)
                .leaving(Leaves::ALease);
    }

    // `upgrade_rows`, as the controller reads it: in each pass, and when a node
    // registers. Each pass sends the routes that it read to every edge, and a
    // node doesn't start without its first ones. At the start the order depends
    // on the seed, so the fault goes to each of the first six, before an upgrade
    // is finished as well as after.
    mod placing {
        first_conflicts_at_the_start:
            at_the_start(THE_CONTROLLER, LeaseCall::ReadUpgrade, Conflict);
        second_conflicts_at_the_start:
            at_the_start(THE_CONTROLLER, LeaseCall::ReadUpgrade, Conflict).after(1);
        third_conflicts_at_the_start:
            at_the_start(THE_CONTROLLER, LeaseCall::ReadUpgrade, Conflict).after(2);
        fourth_conflicts_at_the_start:
            at_the_start(THE_CONTROLLER, LeaseCall::ReadUpgrade, Conflict).after(3);
        fifth_conflicts_at_the_start:
            at_the_start(THE_CONTROLLER, LeaseCall::ReadUpgrade, Conflict).after(4);
        sixth_conflicts_at_the_start:
            at_the_start(THE_CONTROLLER, LeaseCall::ReadUpgrade, Conflict).after(5);
        first_loses_its_answer_at_the_start:
            at_the_start(THE_CONTROLLER, LeaseCall::ReadUpgrade, LostAnswer);
        first_hangs_at_the_start:
            at_the_start(THE_CONTROLLER, LeaseCall::ReadUpgrade, HANG);
        second_hangs_at_the_start:
            at_the_start(THE_CONTROLLER, LeaseCall::ReadUpgrade, HANG).after(1);
        third_hangs_at_the_start:
            at_the_start(THE_CONTROLLER, LeaseCall::ReadUpgrade, HANG).after(2);
        fourth_hangs_at_the_start:
            at_the_start(THE_CONTROLLER, LeaseCall::ReadUpgrade, HANG).after(3);
        fifth_hangs_at_the_start:
            at_the_start(THE_CONTROLLER, LeaseCall::ReadUpgrade, HANG).after(4);
        sixth_hangs_at_the_start:
            at_the_start(THE_CONTROLLER, LeaseCall::ReadUpgrade, HANG).after(5);
        first_conflicts_after_0_9_1:
            at_the_start(THE_CONTROLLER, LeaseCall::ReadUpgrade, Conflict).after_0_9_1();
        second_conflicts_after_0_9_1:
            at_the_start(THE_CONTROLLER, LeaseCall::ReadUpgrade, Conflict).after_0_9_1().after(1);
        third_conflicts_after_0_9_1:
            at_the_start(THE_CONTROLLER, LeaseCall::ReadUpgrade, Conflict).after_0_9_1().after(2);
        fourth_conflicts_after_0_9_1:
            at_the_start(THE_CONTROLLER, LeaseCall::ReadUpgrade, Conflict).after_0_9_1().after(3);
        fifth_conflicts_after_0_9_1:
            at_the_start(THE_CONTROLLER, LeaseCall::ReadUpgrade, Conflict).after_0_9_1().after(4);
        sixth_conflicts_after_0_9_1:
            at_the_start(THE_CONTROLLER, LeaseCall::ReadUpgrade, Conflict).after_0_9_1().after(5);
        first_hangs_after_0_9_1:
            at_the_start(THE_CONTROLLER, LeaseCall::ReadUpgrade, HANG).after_0_9_1();
        second_hangs_after_0_9_1:
            at_the_start(THE_CONTROLLER, LeaseCall::ReadUpgrade, HANG).after_0_9_1().after(1);
        third_hangs_after_0_9_1:
            at_the_start(THE_CONTROLLER, LeaseCall::ReadUpgrade, HANG).after_0_9_1().after(2);
        fourth_hangs_after_0_9_1:
            at_the_start(THE_CONTROLLER, LeaseCall::ReadUpgrade, HANG).after_0_9_1().after(3);
        fifth_hangs_after_0_9_1:
            at_the_start(THE_CONTROLLER, LeaseCall::ReadUpgrade, HANG).after_0_9_1().after(4);
        sixth_hangs_after_0_9_1:
            at_the_start(THE_CONTROLLER, LeaseCall::ReadUpgrade, HANG).after_0_9_1().after(5);
        // A node goes away while the controller reads this to register it, or
        // the other one.
        is_dropped_as_a_node_crashes_at_the_start:
            at_the_start(THE_CONTROLLER, LeaseCall::ReadUpgrade, HANG)
                .after(1)
                .then(Aftermath::Crash("node-a"))
                .leaving(Leaves::ALease);
        // The controller's loop makes this one.
        conflicts_before_a_handover:
            before_a_handover(THE_CONTROLLER, LeaseCall::ReadUpgrade, Conflict);
        hangs_before_a_handover:
            before_a_handover(THE_CONTROLLER, LeaseCall::ReadUpgrade, HANG);
        conflicts_as_shards_come_free:
            as_shards_come_free(THE_CONTROLLER, LeaseCall::ReadUpgrade, Conflict);
        hangs_as_shards_come_free:
            as_shards_come_free(THE_CONTROLLER, LeaseCall::ReadUpgrade, HANG);
        second_hangs_as_shards_come_free:
            as_shards_come_free(THE_CONTROLLER, LeaseCall::ReadUpgrade, HANG).after(1);
        conflicts_while_serving:
            while_serving(THE_CONTROLLER, LeaseCall::ReadUpgrade, Conflict);
        loses_its_answer_while_serving:
            while_serving(THE_CONTROLLER, LeaseCall::ReadUpgrade, LostAnswer);
        hangs_while_serving:
            while_serving(THE_CONTROLLER, LeaseCall::ReadUpgrade, HANG);
        hangs_as_a_node_ends:
            while_serving(THE_CONTROLLER, LeaseCall::ReadUpgrade, HANG).as_a_node_ends();
        // The controller learns who owned what only after its next read.
        hangs_as_a_node_crashes:
            while_serving(THE_CONTROLLER, LeaseCall::ReadUpgrade, HANG)
                .then(Aftermath::Crash("node-a"))
                .leaving(Leaves::ALease);
        is_dropped_as_the_controller_starts_again:
            while_serving(THE_CONTROLLER, LeaseCall::ReadUpgrade, HANG)
                .then(Aftermath::BounceCaller);
    }

    // `record_sighting`: the controller writes down what a node last said, when
    // it registers, when something changes and every ten seconds. Until an
    // upgrade is finished, it also writes down what it is about to offer a node,
    // and offers it only once that is committed.
    mod report {
        first_conflicts_at_the_start:
            at_the_start(THE_CONTROLLER, LeaseCall::RecordSighting, Conflict);
        first_loses_its_answer_at_the_start:
            at_the_start(THE_CONTROLLER, LeaseCall::RecordSighting, LostAnswer);
        first_hangs_at_the_start:
            at_the_start(THE_CONTROLLER, LeaseCall::RecordSighting, HANG);
        first_is_applied_and_hangs_at_the_start:
            at_the_start(THE_CONTROLLER, LeaseCall::RecordSighting, HANG_APPLIED);
        // Nobody is offered anything before the controller has read back that
        // there is a node of this release.
        first_conflicts_after_0_9_1:
            at_the_start(THE_CONTROLLER, LeaseCall::RecordSighting, Conflict).after_0_9_1();
        second_conflicts_after_0_9_1:
            at_the_start(THE_CONTROLLER, LeaseCall::RecordSighting, Conflict)
                .after_0_9_1()
                .after(1);
        third_conflicts_after_0_9_1:
            at_the_start(THE_CONTROLLER, LeaseCall::RecordSighting, Conflict)
                .after_0_9_1()
                .after(2);
        fourth_conflicts_after_0_9_1:
            at_the_start(THE_CONTROLLER, LeaseCall::RecordSighting, Conflict)
                .after_0_9_1()
                .after(3);
        first_loses_its_answer_after_0_9_1:
            at_the_start(THE_CONTROLLER, LeaseCall::RecordSighting, LostAnswer).after_0_9_1();
        second_loses_its_answer_after_0_9_1:
            at_the_start(THE_CONTROLLER, LeaseCall::RecordSighting, LostAnswer)
                .after_0_9_1()
                .after(1);
        third_loses_its_answer_after_0_9_1:
            at_the_start(THE_CONTROLLER, LeaseCall::RecordSighting, LostAnswer)
                .after_0_9_1()
                .after(2);
        fourth_loses_its_answer_after_0_9_1:
            at_the_start(THE_CONTROLLER, LeaseCall::RecordSighting, LostAnswer)
                .after_0_9_1()
                .after(3);
        first_hangs_after_0_9_1:
            at_the_start(THE_CONTROLLER, LeaseCall::RecordSighting, HANG).after_0_9_1();
        second_hangs_after_0_9_1:
            at_the_start(THE_CONTROLLER, LeaseCall::RecordSighting, HANG).after_0_9_1().after(1);
        third_hangs_after_0_9_1:
            at_the_start(THE_CONTROLLER, LeaseCall::RecordSighting, HANG).after_0_9_1().after(2);
        fourth_hangs_after_0_9_1:
            at_the_start(THE_CONTROLLER, LeaseCall::RecordSighting, HANG).after_0_9_1().after(3);
        first_is_applied_and_hangs_after_0_9_1:
            at_the_start(THE_CONTROLLER, LeaseCall::RecordSighting, HANG_APPLIED).after_0_9_1();
        second_is_applied_and_hangs_after_0_9_1:
            at_the_start(THE_CONTROLLER, LeaseCall::RecordSighting, HANG_APPLIED)
                .after_0_9_1()
                .after(1);
        third_is_applied_and_hangs_after_0_9_1:
            at_the_start(THE_CONTROLLER, LeaseCall::RecordSighting, HANG_APPLIED)
                .after_0_9_1()
                .after(2);
        fourth_is_applied_and_hangs_after_0_9_1:
            at_the_start(THE_CONTROLLER, LeaseCall::RecordSighting, HANG_APPLIED)
                .after_0_9_1()
                .after(3);
        // Mostly the offers themselves: one for each node.
        conflicts_as_shards_come_free:
            as_shards_come_free(THE_CONTROLLER, LeaseCall::RecordSighting, Conflict);
        second_conflicts_as_shards_come_free:
            as_shards_come_free(THE_CONTROLLER, LeaseCall::RecordSighting, Conflict).after(1);
        third_conflicts_as_shards_come_free:
            as_shards_come_free(THE_CONTROLLER, LeaseCall::RecordSighting, Conflict).after(2);
        loses_its_answer_as_shards_come_free:
            as_shards_come_free(THE_CONTROLLER, LeaseCall::RecordSighting, LostAnswer);
        second_loses_its_answer_as_shards_come_free:
            as_shards_come_free(THE_CONTROLLER, LeaseCall::RecordSighting, LostAnswer).after(1);
        third_loses_its_answer_as_shards_come_free:
            as_shards_come_free(THE_CONTROLLER, LeaseCall::RecordSighting, LostAnswer).after(2);
        hangs_as_shards_come_free:
            as_shards_come_free(THE_CONTROLLER, LeaseCall::RecordSighting, HANG);
        second_hangs_as_shards_come_free:
            as_shards_come_free(THE_CONTROLLER, LeaseCall::RecordSighting, HANG).after(1);
        third_hangs_as_shards_come_free:
            as_shards_come_free(THE_CONTROLLER, LeaseCall::RecordSighting, HANG).after(2);
        is_applied_and_hangs_as_shards_come_free:
            as_shards_come_free(THE_CONTROLLER, LeaseCall::RecordSighting, HANG_APPLIED);
        second_is_applied_and_hangs_as_shards_come_free:
            as_shards_come_free(THE_CONTROLLER, LeaseCall::RecordSighting, HANG_APPLIED).after(1);
        third_is_applied_and_hangs_as_shards_come_free:
            as_shards_come_free(THE_CONTROLLER, LeaseCall::RecordSighting, HANG_APPLIED).after(2);
        // The offer is written down, and the only one who could make it is gone.
        is_dropped_as_the_controller_starts_again:
            as_shards_come_free(THE_CONTROLLER, LeaseCall::RecordSighting, HANG)
                .then(Aftermath::BounceCaller);
        is_applied_and_dropped_as_the_controller_starts_again:
            as_shards_come_free(THE_CONTROLLER, LeaseCall::RecordSighting, HANG_APPLIED)
                .then(Aftermath::BounceCaller);
        second_is_applied_and_dropped_as_the_controller_starts_again:
            as_shards_come_free(THE_CONTROLLER, LeaseCall::RecordSighting, HANG_APPLIED)
                .after(1)
                .then(Aftermath::BounceCaller);
        // The node that is about to be offered a shard may be this one.
        hangs_as_a_node_crashes:
            as_shards_come_free(THE_CONTROLLER, LeaseCall::RecordSighting, HANG_APPLIED)
                .then(Aftermath::Crash("node-a"))
                .leaving(Leaves::ALease);
        conflicts_while_serving:
            while_serving(THE_CONTROLLER, LeaseCall::RecordSighting, Conflict);
        loses_its_answer_while_serving:
            while_serving(THE_CONTROLLER, LeaseCall::RecordSighting, LostAnswer);
        hangs_while_serving:
            while_serving(THE_CONTROLLER, LeaseCall::RecordSighting, HANG);
        is_applied_and_hangs_while_serving:
            while_serving(THE_CONTROLLER, LeaseCall::RecordSighting, HANG_APPLIED);
        conflicts_as_a_node_ends:
            while_serving(THE_CONTROLLER, LeaseCall::RecordSighting, Conflict)
                .after_0_9_1()
                .as_a_node_ends();
        hangs_as_a_node_ends:
            while_serving(THE_CONTROLLER, LeaseCall::RecordSighting, HANG)
                .after_0_9_1()
                .as_a_node_ends();
        is_applied_and_hangs_as_a_node_ends:
            while_serving(THE_CONTROLLER, LeaseCall::RecordSighting, HANG_APPLIED)
                .after_0_9_1()
                .as_a_node_ends();
    }

    // `clear_take_failures`: a node serves a shard, so what is written down of
    // failed takes of it is over. The shard is served by then, so a clearing
    // that fails must cost nothing.
    mod clearing {
        conflicts_at_the_start:
            at_the_start(THE_CONTROLLER, LeaseCall::ClearFailures, Conflict)
                .leaving(Leaves::NoTrace);
        loses_its_answer_at_the_start:
            at_the_start(THE_CONTROLLER, LeaseCall::ClearFailures, LostAnswer)
                .leaving(Leaves::NoTrace);
        hangs_at_the_start:
            at_the_start(THE_CONTROLLER, LeaseCall::ClearFailures, HANG)
                .leaving(Leaves::NoTrace);
        is_applied_and_hangs_at_the_start:
            at_the_start(THE_CONTROLLER, LeaseCall::ClearFailures, HANG_APPLIED)
                .leaving(Leaves::NoTrace);
        // There is something to clear, and while there is, controllers place
        // shards with more care.
        conflicts_after_a_failed_take:
            at_the_start(THE_CONTROLLER, LeaseCall::ClearFailures, Conflict)
                .after_0_9_1()
                .after_a_failed_take()
                .leaving(Leaves::NoTrace);
        loses_its_answer_after_a_failed_take:
            at_the_start(THE_CONTROLLER, LeaseCall::ClearFailures, LostAnswer)
                .after_0_9_1()
                .after_a_failed_take()
                .leaving(Leaves::NoTrace);
        hangs_after_a_failed_take:
            at_the_start(THE_CONTROLLER, LeaseCall::ClearFailures, HANG)
                .after_0_9_1()
                .after_a_failed_take()
                .leaving(Leaves::NoTrace);
        is_applied_and_hangs_after_a_failed_take:
            at_the_start(THE_CONTROLLER, LeaseCall::ClearFailures, HANG_APPLIED)
                .after_0_9_1()
                .after_a_failed_take()
                .leaving(Leaves::NoTrace);
        conflicts_as_a_node_ends:
            while_serving(THE_CONTROLLER, LeaseCall::ClearFailures, Conflict).as_a_node_ends();
        hangs_as_a_node_ends:
            while_serving(THE_CONTROLLER, LeaseCall::ClearFailures, HANG).as_a_node_ends();
        is_dropped_as_the_controller_starts_again:
            at_the_start(THE_CONTROLLER, LeaseCall::ClearFailures, HANG)
                .after_0_9_1()
                .after_a_failed_take()
                .then(Aftermath::BounceCaller)
                .leaving(Leaves::NoTrace);
    }

    // `forget_old_sightings`: every ten seconds for each node, the first time ten
    // seconds after it has registered. Nothing else about that node is written
    // down meanwhile.
    mod forgetting {
        loses_its_answer_at_the_start:
            at_the_start(THE_CONTROLLER, LeaseCall::ForgetSightings, LostAnswer).after_0_9_1();
        hangs_at_the_start:
            at_the_start(THE_CONTROLLER, LeaseCall::ForgetSightings, HANG).after_0_9_1();
        is_applied_and_hangs_at_the_start:
            at_the_start(THE_CONTROLLER, LeaseCall::ForgetSightings, HANG_APPLIED).after_0_9_1();
        loses_its_answer_while_serving:
            while_serving(THE_CONTROLLER, LeaseCall::ForgetSightings, LostAnswer);
        hangs_while_serving:
            while_serving(THE_CONTROLLER, LeaseCall::ForgetSightings, HANG);
        is_applied_and_hangs_while_serving:
            while_serving(THE_CONTROLLER, LeaseCall::ForgetSightings, HANG_APPLIED);
        hangs_as_a_node_ends:
            while_serving(THE_CONTROLLER, LeaseCall::ForgetSightings, HANG)
                .after_0_9_1()
                .as_a_node_ends();
        hangs_as_a_node_crashes:
            while_serving(THE_CONTROLLER, LeaseCall::ForgetSightings, HANG)
                .after_0_9_1()
                .then(Aftermath::Crash("node-a"))
                .leaving(Leaves::ALease);
        is_dropped_as_the_controller_starts_again:
            while_serving(THE_CONTROLLER, LeaseCall::ForgetSightings, HANG)
                .then(Aftermath::BounceCaller);
    }

    // `upgrade_rows`, as each node reads it: as it starts, and then every five
    // seconds until the upgrade is finished. The first two of these are the two
    // nodes'. Two more come before them, because a node on the memory store asks
    // it, as it is put together, what a node on DSQL knows from its migrations.
    mod upgrade {
        first_conflicts:
            at_the_start(&NODES, LeaseCall::ReadUpgrade, Conflict).after_0_9_1().after(2);
        second_conflicts:
            at_the_start(&NODES, LeaseCall::ReadUpgrade, Conflict).after_0_9_1().after(3);
        first_hangs:
            at_the_start(&NODES, LeaseCall::ReadUpgrade, HANG).after_0_9_1().after(2);
        second_hangs:
            at_the_start(&NODES, LeaseCall::ReadUpgrade, HANG).after_0_9_1().after(3);
        first_loses_its_answer:
            at_the_start(&NODES, LeaseCall::ReadUpgrade, LostAnswer).after_0_9_1().after(2);
        // The node has taken nothing by then.
        first_is_dropped_by_a_crash:
            at_the_start(&NODES, LeaseCall::ReadUpgrade, HANG)
                .after_0_9_1()
                .after(2)
                .then(Aftermath::CrashCaller);
        conflicts_while_serving:
            while_serving(&NODES, LeaseCall::ReadUpgrade, Conflict).after_0_9_1();
        hangs_while_serving:
            while_serving(&NODES, LeaseCall::ReadUpgrade, HANG).after_0_9_1();
    }

    // `current_generation`: every five seconds, beside the passes that place
    // shards.
    mod reading_the_generation {
        conflicts_at_the_start:
            at_the_start(THE_CONTROLLER, LeaseCall::ReadGeneration, Conflict);
        loses_its_answer_at_the_start:
            at_the_start(THE_CONTROLLER, LeaseCall::ReadGeneration, LostAnswer);
        hangs_at_the_start:
            at_the_start(THE_CONTROLLER, LeaseCall::ReadGeneration, HANG);
        hangs_before_a_handover:
            before_a_handover(THE_CONTROLLER, LeaseCall::ReadGeneration, HANG);
        conflicts_while_serving:
            while_serving(THE_CONTROLLER, LeaseCall::ReadGeneration, Conflict);
        loses_its_answer_while_serving:
            while_serving(THE_CONTROLLER, LeaseCall::ReadGeneration, LostAnswer);
        hangs_while_serving:
            while_serving(THE_CONTROLLER, LeaseCall::ReadGeneration, HANG);
        is_dropped_as_the_controller_starts_again:
            while_serving(THE_CONTROLLER, LeaseCall::ReadGeneration, HANG)
                .then(Aftermath::BounceCaller);
    }

    // `advance_generation`: right after it.
    mod advancing_the_generation {
        conflicts_at_the_start:
            at_the_start(THE_CONTROLLER, LeaseCall::AdvanceGeneration, Conflict);
        loses_its_answer_at_the_start:
            at_the_start(THE_CONTROLLER, LeaseCall::AdvanceGeneration, LostAnswer);
        hangs_at_the_start:
            at_the_start(THE_CONTROLLER, LeaseCall::AdvanceGeneration, HANG);
        is_applied_and_hangs_at_the_start:
            at_the_start(THE_CONTROLLER, LeaseCall::AdvanceGeneration, HANG_APPLIED);
        hangs_before_a_handover:
            before_a_handover(THE_CONTROLLER, LeaseCall::AdvanceGeneration, HANG);
        is_applied_and_hangs_before_a_handover:
            before_a_handover(THE_CONTROLLER, LeaseCall::AdvanceGeneration, HANG_APPLIED);
        conflicts_while_serving:
            while_serving(THE_CONTROLLER, LeaseCall::AdvanceGeneration, Conflict);
        loses_its_answer_while_serving:
            while_serving(THE_CONTROLLER, LeaseCall::AdvanceGeneration, LostAnswer);
        hangs_while_serving:
            while_serving(THE_CONTROLLER, LeaseCall::AdvanceGeneration, HANG);
        is_applied_and_hangs_while_serving:
            while_serving(THE_CONTROLLER, LeaseCall::AdvanceGeneration, HANG_APPLIED);
        is_applied_and_dropped_as_the_controller_starts_again:
            while_serving(THE_CONTROLLER, LeaseCall::AdvanceGeneration, HANG_APPLIED)
                .then(Aftermath::BounceCaller);
    }
}

/// A node ends, and the only one left fails to take one of its shards. The
/// controller leaves that shard alone for [`RETRY_AFTER`] and then offers it
/// again at once, whenever its next regular pass comes. So from the failure on
/// nothing may take longer than that and a take.
fn is_tried_again_in_time(name: &str, case: Case) {
    let trace = run(name, case);
    // A call that never answers has failed when its caller gives it up.
    let failed = trace
        .store_faults
        .iter()
        .filter(|fault| fault.news.call == case.call)
        .map(|fault| fault.at)
        .max()
        .expect("a run whose fault never hit has failed already");
    let bound = RETRY_AFTER + TAKE_ALLOWANCE;
    let served = case.holds(&trace).and_then(|_| {
        oracle::every_shard_is_served_within(
            &trace,
            case.cluster.nodes,
            case.cluster.shards,
            failed,
            bound,
        )
    });
    match served {
        Ok(silent) => report(name, silent, bound),
        Err(error) => panic!("{name}, seed {}: {error:#}\ntrace:\n{trace}", seed()),
    }
}

#[test]
fn a_take_that_conflicts_is_tried_again_in_time() {
    is_tried_again_in_time(
        "a_take_that_conflicts_is_tried_again_in_time",
        while_serving(&["node-a"], LeaseCall::Take, Conflict).as_a_node_ends(),
    );
}

#[test]
fn a_take_that_hangs_is_tried_again_in_time() {
    is_tried_again_in_time(
        "a_take_that_hangs_is_tried_again_in_time",
        while_serving(&["node-a"], LeaseCall::Take, HANG).as_a_node_ends(),
    );
}

#[test]
fn a_take_whose_recovery_fails_is_tried_again_in_time() {
    is_tried_again_in_time(
        "a_take_whose_recovery_fails_is_tried_again_in_time",
        while_serving(&["node-a"], LeaseCall::ReadRecovery, Conflict).as_a_node_ends(),
    );
}

// The first takes of five different shards fail, one after another, on a new
// cluster of thirty-two. A node that ended its stream for a failed take, and
// waited twice as long after each before it connected again, would leave the
// rest of its shards to nobody for most of a minute.
#[test]
fn takes_that_fail_one_after_another_do_not_silence_a_node() {
    const NAME: &str = "takes_that_fail_one_after_another_do_not_silence_a_node";
    logs();
    let cluster = Cluster {
        nodes: &THREE_NODES,
        shards: 32,
        ..cluster(Formation::Together)
    };
    let failing = [3, 9, 17, 22, 30].map(ShardId);
    let bound = Leaves::NoLease.bound();
    let mut run = cluster.build(seed()).expect("the cluster builds");
    run.observe(oracle::one_owner_per_epoch);
    probe::every_shard(
        &mut run,
        Watch {
            nodes: cluster.nodes,
            shards: cluster.shards,
            hits: failing.len(),
            lasting: bound + LAST_ROUND,
        },
    );
    let trace = run
        .drive(failing.map(|shard| {
            let fault = PlannedFault::next(LeaseCall::Take, Conflict).for_shard(shard);
            Fault::at(
                Duration::ZERO,
                Action::FailCall {
                    hosts: &THREE_NODES,
                    fault,
                    then: Aftermath::Nothing,
                },
            )
        }))
        .unwrap_or_else(|error| panic!("seed {}: {error:#}", seed()));
    // From the first of them on: the five together may cost no more than one.
    let first_hit = trace.store_faults[0].at;
    let silent = oracle::no_other_shard_has_a_gap(&trace, &failing.into(), first_hit)
        .and_then(|()| {
            oracle::every_shard_is_served_within(
                &trace,
                cluster.nodes,
                cluster.shards,
                first_hit,
                bound,
            )
        })
        .unwrap_or_else(|error| panic!("seed {}: {error:#}\ntrace:\n{trace}", seed()));
    streams_each(&trace, cluster.nodes, 1);
    report(NAME, silent, bound);
}

// Two nodes are offered one shard, and one asks the store too late. That is no
// failure of the node, so its stream stays open and the shards that it did get
// are served throughout.
//
// A controller offers a shard to nobody else while a node owes it an answer. One
// that has just started doesn't know what a node owes until it hears that node.
#[test]
fn a_refused_take_ends_nothing() {
    const NAME: &str = "a_refused_take_ends_nothing";
    const TAKES: &str = "node-a's take of shard";
    // Shorter than the time that a node waits for its take, and long enough for
    // what has to happen first: node-b connects to the new controller and takes
    // the shard, and then node-a connects.
    const LATE: Duration = Duration::from_millis(3_500);
    logs();
    let cluster = cluster(Formation::Handover);
    let mut run = cluster.build(seed()).expect("the cluster builds");
    run.observe(oracle::one_owner_per_epoch);
    probe::every_shard(
        &mut run,
        Watch {
            nodes: cluster.nodes,
            shards: cluster.shards,
            hits: 1,
            lasting: Leaves::NoLease.bound() + LAST_ROUND,
        },
    );
    // The first of node-a's takes is slow to reach the store. The controller is
    // started again meanwhile, and hears node-b first, so it offers node-b what
    // nobody has. The hold begins only when node-a has seen its stream end.
    let trace = run
        .drive([
            Fault::at(
                Duration::ZERO,
                Action::FailCall {
                    hosts: &["node-a"],
                    fault: PlannedFault::next(LeaseCall::Take, CallFault::Late(LATE)),
                    then: Aftermath::Nothing,
                },
            ),
            Fault::when_seen(TAKES, Action::Bounce(CONTROLLER)),
            Fault::after_seen(
                TAKES,
                Duration::from_millis(300),
                Action::Hold(CONTROLLER, "node-a"),
            ),
            Fault::after_seen(
                TAKES,
                Duration::from_millis(2_400),
                Action::Release(CONTROLLER, "node-a"),
            ),
        ])
        .unwrap_or_else(|error| panic!("seed {}: {error:#}", seed()));
    let taken = |node| oracle::shards_of(&trace, node, Duration::ZERO).len();
    let asked = trace.store_calls[&("node-a", LeaseCall::Take)];
    assert!(
        taken("node-b") > 0 && taken("node-a") > 0 && asked > taken("node-a"),
        "seed {}: node-a was refused no shard: it asked {asked} times and took {}\ntrace:\n{trace}",
        seed(),
        taken("node-a")
    );
    let late = trace.store_faults[0].at;
    let bound = Leaves::NoLease.bound();
    let silent = oracle::no_other_shard_has_a_gap(&trace, &BTreeSet::new(), late)
        .and_then(|()| {
            oracle::every_shard_is_served_within(&trace, cluster.nodes, cluster.shards, late, bound)
        })
        .unwrap_or_else(|error| panic!("seed {}: {error:#}\ntrace:\n{trace}", seed()));
    // One for each start of the controller.
    streams_each(&trace, cluster.nodes, 2);
    report(NAME, silent, bound);
}

/// Each node registered this often and no more: whatever failed, it ended no
/// node's stream.
fn streams_each(trace: &Trace, nodes: &[&'static str], streams: usize) {
    for node in nodes {
        assert_eq!(
            trace.membership_streams.get(*node),
            Some(&streams),
            "seed {}: {node} did not keep its stream\ntrace:\n{trace}",
            seed()
        );
    }
}

// One run in which every kind of call with a row is made. Without this, a call
// that somebody adds could fail in every way without a test noticing, and so
// could one that nobody made before. The commit of a transition is no call about
// a shard's lease and has none: the scenarios of `resting` lose its answer.
#[test]
fn every_call_that_a_host_makes_has_rows() {
    let trace = run(
        "every_call_that_a_host_makes_has_rows",
        while_serving(THE_CONTROLLER, LeaseCall::ForgetSightings, LostAnswer)
            .after_0_9_1()
            .as_a_node_ends(),
    );
    let made: BTreeSet<_> = trace
        .store_calls
        .iter()
        .filter(|((_, call), count)| **count > 0 && *call != LeaseCall::Commit)
        .map(|((host, call), _)| (*host, *call))
        .collect();
    let rows = rows();
    let missing: Vec<_> = made
        .iter()
        .flat_map(|made| [Conflict, HANG, HANG_APPLIED, LostAnswer].map(|fault| (*made, fault)))
        .filter(|((_, call), fault)| can_fail_so(*call, *fault))
        .filter(|((host, call), fault)| {
            !rows
                .iter()
                .any(|row| row.hosts.contains(host) && (row.call, row.fault) == (*call, *fault))
        })
        .map(|((host, call), fault)| format!("{host}'s {call} {fault}"))
        .collect();
    assert!(
        missing.is_empty(),
        "no row for {}",
        missing.join(", nor for ")
    );
    let calls: BTreeSet<_> = made.iter().map(|(_, call)| *call).collect();
    let with_rows: BTreeSet<_> = rows.iter().map(|row| row.call).collect();
    assert_eq!(
        calls, with_rows,
        "nobody makes one of the calls that have rows"
    );
}
