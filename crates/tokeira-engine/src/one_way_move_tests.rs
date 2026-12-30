//! Every shard of a store moves from nodes of 0.9.1 to nodes of this release.
//!
//! The parts of the move have their own tests, each with stand-ins for the
//! others. Here the real parts work together in one process: servers of this
//! release over pipes, this release's placement controllers, 0.9.1's clients of
//! a controller, a small controller of 0.9.1, and one in-memory store that began
//! as 0.9.1's. What stands in for something is named where it is defined.
//!
//! An observer notes who would answer for each shard, every 10 milliseconds of
//! a paused clock. So these tests measure for how long a shard answers nothing,
//! and what it waits for. The store answers at once, and so does every node:
//! **the times say what waits for what, not how long it takes on DSQL.**
//!
//! That a node would answer doesn't say that a client finds it. Some tests also
//! follow the nodes' routing tables, and let clients call what those name.
//!
//! The limits are near what was measured. A pass of a controller that nobody
//! wakes comes every five seconds, so a limit of five seconds or more doesn't
//! notice when a wake-up is lost.
//!
//! The tests are part of the crate because the readiness of a node, its HTTP
//! handler and the servers over pipes aren't public.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

use tokeira_observability::ReadinessStatus;
use tokeira_storage::{CallFault, InMemoryStore, LeaseCall, PlannedFault};
use tokeira_types::ShardId;
use tokio::time::Instant;

use self::{
    callers::Callers,
    fleet::{Fleet, LOOK, OLDER_NODES_CAN_GO, SHARDS, elapse, every_shard, fact},
    placement_cluster::{Address, Controller, Event, MEMBERSHIP, ROUTING},
    previous_controller::PreviousController,
};
// The names under which `placement_cluster` looks for them in its parent.
use crate::previous_release::{
    membership as previous_release_membership, routing as previous_release_routing,
};

mod callers;
pub(crate) mod finish;
mod fleet;
mod nexus_stops;
// Its methods name the message that they answer with, as the real service's do.
#[allow(refining_impl_trait_internal)]
mod previous_controller;

// Each test binary that includes these uses its own part of them.
#[allow(dead_code)]
#[path = "../tests/support/placement_cluster.rs"]
mod placement_cluster;

/// How long the new nodes have to be there before one records the migrations.
const SETTLED: Duration = Duration::from_secs(30);
/// How soon after the recording the first shard is asked for: five seconds until
/// the next pass, and six in which a controller has seen the work, so that the
/// others look as often as it does by then.
const FIRST_ASK_WITHIN: Duration = Duration::from_millis(11_250);
/// From the first request for a shard until the last one has moved, if nothing
/// goes wrong and nothing takes time but the waiting of controllers.
const WHOLE_MOVE_WITHIN: Duration = Duration::from_secs(1);
/// A node recovers this many shards at once, and is offered no more.
const PLACES: usize = 10;

/// `old` nodes of 0.9.1 that hold every shard between them, and then `new` ones
/// of this release, all on one controller.
async fn a_fleet(old: u32, new: usize) -> (Fleet, Address, Arc<Controller>) {
    let address = Address::of_pipes();
    let mut fleet = Fleet::of_previous_release().await;
    let controller = fleet.start_controller(&address);
    fleet.add_old_nodes(&address, old).await;
    fleet.until_heard(old as usize).await;
    fleet.add_new_nodes(&address, new).await;
    (fleet, address, controller)
}

fn read_fails() -> PlannedFault {
    PlannedFault::next(LeaseCall::ReadRecovery, CallFault::Conflict)
}

fn read_takes(time: Duration) -> PlannedFault {
    PlannedFault::next(LeaseCall::ReadRecovery, CallFault::Late(time))
}

/// Let the first sweep of each shard take `time`.
fn each_sweep_takes(fleet: &Fleet, time: Duration) {
    for shard in every_shard() {
        fleet.plan_for_whichever(1, || read_takes(time).for_shard(shard));
    }
}

async fn until_every_table_leads_to_the_owner(fleet: &Fleet) {
    fleet
        .until("every table leads to the owner", |fleet| {
            fleet.out_of_reach(false).is_empty() && fleet.out_of_reach(true).is_empty()
        })
        .await;
}

/// Each new node that still runs became ready once and has stayed so. A platform
/// that takes a release back when its nodes turn "not ready" would otherwise
/// take the only nodes away that can still start.
fn assert_new_nodes_stay_ready(fleet: &Fleet) {
    for node in fleet.new.iter().filter(|node| node.runs()) {
        assert!(
            fleet.ready_since(node).is_some(),
            "{} said {:?}",
            node.name,
            fleet.answers(node)
        );
    }
}

#[tokio::test(start_paused = true)]
async fn one_controller_moves_every_shard() {
    let (fleet, _address, _controller) = a_fleet(3, 3).await;
    let third = fleet.new[2].started;
    fleet.until_moved().await;

    let recorded = fleet.recorded().expect("the migrations are recorded");
    assert!(recorded - third >= SETTLED, "{:?}", recorded - third);
    let asked = fleet.asked();
    assert_eq!(asked.len(), SHARDS as usize, "each is asked for once");
    assert!(asked[0] + LOOK >= recorded, "nothing moves before that");
    assert!(
        asked[0] - recorded <= FIRST_ASK_WITHIN,
        "{:?}",
        asked[0] - recorded
    );
    let first_mark = fleet.first_mark().expect("shards have moved");
    for node in &fleet.new {
        let ready = fleet.ready_since(node);
        assert!(ready.is_some_and(|ready| ready < first_mark), "{ready:?}");
    }
    assert!(fleet.most_offers() <= PLACES, "{}", fleet.most_offers());
    fleet.assert_each_silence_is_its_own(third);
    let whole = fleet.whole_move().expect("every shard has moved");
    assert!(whole <= WHOLE_MOVE_WITHIN, "{whole:?}");
    for node in &fleet.new {
        let answer = fleet.readyz(node).await;
        assert_eq!(answer, (200, OLDER_NODES_CAN_GO.to_owned()));
    }
    fleet.report("one controller", third);
}

/// The older nodes serve every shard until the migrations are recorded, however
/// long that takes. Afterwards each shard moves as fast as ever.
#[tokio::test(start_paused = true)]
async fn a_slow_recording_silences_no_shard() {
    let (fleet, _address, _controller) = a_fleet(3, 3).await;
    let third = fleet.new[2].started;
    // Each node gives a try up after five seconds.
    let held = fleet.plan_for_whichever(45, || {
        PlannedFault::next(LeaseCall::PrepareToTake, CallFault::Hang { applied: false })
    });
    fleet
        .until("a node begins to record", |_| {
            held.iter().any(PlannedFault::has_hit)
        })
        .await;
    let first_try = Instant::now();
    fleet.until_moved().await;

    let recorded = fleet.recorded().expect("the migrations are recorded");
    assert!(
        recorded - first_try >= Duration::from_secs(60),
        "held for only {:?}",
        recorded - first_try
    );
    assert!(fleet.asked()[0] + LOOK >= recorded);
    for silence in fleet.silences(third) {
        assert!(silence.from >= recorded, "{silence:?}");
    }
    fleet.assert_each_silence_is_its_own(third);
    fleet.report("the recording takes a minute", third);
}

#[tokio::test(start_paused = true)]
async fn one_long_sweep_slows_no_other_shard() {
    const SLOW: ShardId = ShardId(5);
    let (fleet, _address, _controller) = a_fleet(3, 3).await;
    let third = fleet.new[2].started;
    // A sweep reads a hundred runs at a time, and one read may take 30 seconds.
    fleet.add_runs(SLOW, 250).await;
    let held = fleet.plan_for_whichever(3, || read_takes(Duration::from_secs(20)).for_shard(SLOW));
    fleet.until_moved().await;

    assert!(held.iter().all(PlannedFault::has_hit));
    let silences = fleet.silences(third).into_iter();
    let (slow, others): (Vec<_>, Vec<_>) = silences.partition(|s| s.shard == SLOW);
    assert!(slow.iter().any(|s| s.length() >= Duration::from_secs(60)));
    for silence in &others {
        assert!(
            silence.length() <= Duration::from_millis(500),
            "{silence:?}"
        );
    }
    fleet.assert_each_silence_is_its_own(third);
    fleet.report("one sweep takes a minute", third);
}

/// Nodes that are taken away before the migrations are recorded leave a store
/// on which 0.9.1 goes on, and that can be upgraded later.
#[tokio::test(start_paused = true)]
async fn new_nodes_that_leave_in_time_change_nothing() {
    let (mut fleet, address, _controller) = a_fleet(3, 3).await;
    let came = Instant::now();
    elapse(Duration::from_secs(20)).await;
    for index in 0..3 {
        fleet.stop(index).await;
    }
    elapse(Duration::from_secs(60)).await;
    assert_eq!(fleet.recorded(), None);
    assert!(
        fleet.silences(came).is_empty(),
        "{:?}",
        fleet.silences(came)
    );
    assert!(fleet.asked().is_empty());

    // 0.9.1 starts again with a new id and no shards. Those that the last run
    // had are free once their leases have lapsed, and go to any older node.
    fleet.end_old_node(0);
    fleet.add_old_node(&address, []).await;
    fleet
        .until("its shards answer nothing", |fleet| {
            !fleet.silent().is_empty()
        })
        .await;
    fleet
        .until("older nodes serve every shard again", |fleet| {
            fleet.silent().is_empty()
        })
        .await;
    assert_eq!(fleet.recorded(), None);

    let again = Instant::now();
    fleet.add_new_nodes(&address, 3).await;
    fleet.until_moved().await;
    fleet.assert_each_silence_is_its_own(again);
    assert_new_nodes_stay_ready(&fleet);
    fleet.report("after a first try that was taken back", again);
}

/// Let the last of `new` new nodes be the one whose transaction commits, and
/// lose it as soon as it has.
///
/// It counts for 30 seconds more, as any node does that nobody hears. So the
/// move begins also where too few would be left without it, and every shard
/// ends on the others.
async fn the_node_that_recorded_is_lost_of(new: usize, scenario: &str) {
    let (mut fleet, _address, _controller) = a_fleet(3, new).await;
    // No other node looks earlier, and those that look at the same moment come a
    // little later.
    let lead = PlannedFault::next(LeaseCall::PrepareToTake, CallFault::Hang { applied: true });
    let last = new - 1;
    fleet.new[last].store.plan_lease_fault(lead.clone());
    for node in &fleet.new[..last] {
        let later = CallFault::Late(2 * LOOK);
        let planned = PlannedFault::next(LeaseCall::PrepareToTake, later);
        node.store.plan_lease_fault(planned);
    }
    fleet
        .until("the migrations are recorded", |fleet| {
            fleet.recorded().is_some()
        })
        .await;
    assert!(lead.has_hit(), "another node was first");
    assert_eq!(fleet.asked(), []);
    fleet.lose(last);
    let lost = Instant::now();
    fleet.until_moved().await;

    let first_ask = fleet.asked()[0] - lost;
    assert!(first_ask <= FIRST_ASK_WITHIN, "{first_ask:?}");
    assert_new_nodes_stay_ready(&fleet);
    fleet.assert_each_silence_is_its_own(lost);
    fleet.report(scenario, lost);
}

#[tokio::test(start_paused = true)]
async fn the_node_that_recorded_is_lost_at_once() {
    the_node_that_recorded_is_lost_of(4, "the node that recorded is lost, of four").await;
}

#[tokio::test(start_paused = true)]
async fn the_node_that_recorded_is_lost_of_as_many_as_the_old_ones() {
    the_node_that_recorded_is_lost_of(3, "the node that recorded is lost, of three").await;
}

/// With too few new nodes left, the older ones go on serving. The recording
/// can't be undone, so the new nodes stay ready and say what they wait for.
#[tokio::test(start_paused = true)]
async fn too_few_nodes_after_the_recording_wait_for_another() {
    let (mut fleet, address, _controller) = a_fleet(3, 3).await;
    fleet
        .until("the new nodes settle", |fleet| {
            fleet
                .new
                .iter()
                .all(|node| fleet.ready_since(node).is_some())
        })
        .await;
    // A lost node counts for 30 seconds after its last heartbeat. Lost after
    // ten seconds of settling and with a slow recording, it counts when that
    // begins, and no more before the first shard would be asked for.
    for node in &fleet.new[1..] {
        node.store.plan_lease_fault(PlannedFault::next(
            LeaseCall::PrepareToTake,
            CallFault::Late(Duration::from_secs(4)),
        ));
    }
    elapse(Duration::from_secs(10)).await;
    fleet.lose(0);
    let lost = Instant::now();
    let waiting = "waiting for nodes: 2 of 3 on this release; older releases can no longer start \
                   on this store";
    fleet
        .until("the two others say what they wait for", |fleet| {
            fleet.new[1..].iter().all(|node| {
                let answer = fleet.last_answer(node);
                answer.is_some_and(|(_, _, reason)| reason.as_deref() == Some(waiting))
            })
        })
        .await;
    elapse(Duration::from_secs(120)).await;
    for node in &fleet.new[1..] {
        assert_eq!(fleet.readyz(node).await, (200, waiting.to_owned()));
    }
    assert_eq!(fleet.asked(), []);
    assert!(fleet.silences(lost).is_empty());

    let third = Instant::now();
    fleet.add_new_node(&address).await;
    fleet.until_moved().await;
    let first_ask = fleet.asked()[0] - third;
    assert!(first_ask <= FIRST_ASK_WITHIN, "{first_ask:?}");
    assert_new_nodes_stay_ready(&fleet);
    fleet.assert_each_silence_is_its_own(lost);
    fleet.report("a third node comes after the recording", third);
}

#[tokio::test(start_paused = true)]
async fn old_and_new_nodes_on_different_controllers() {
    let (for_old, for_new) = (Address::of_pipes(), Address::of_pipes());
    let mut fleet = Fleet::of_previous_release().await;
    let _a = fleet.start_controller(&for_old);
    let _b = fleet.start_controller(&for_new);
    fleet.add_old_nodes(&for_old, 3).await;
    fleet.until_heard(3).await;
    fleet.add_new_nodes(&for_new, 3).await;
    let third = fleet.new[2].started;
    fleet.until_moved().await;

    assert!(fleet.most_offers() <= PLACES, "{}", fleet.most_offers());
    fleet.assert_each_silence_is_its_own(third);
    fleet.report("old and new nodes on different controllers", third);
}

/// Only a controller of this release asks a node for its shards. An older one
/// also gives a shard back to its own node that another node has just released.
#[tokio::test(start_paused = true)]
async fn an_old_node_that_only_an_older_controller_hears() {
    let (address, older) = (Address::of_pipes(), Address::of_pipes());
    let mut fleet = Fleet::of_previous_release().await;
    let controller = fleet.start_controller(&address);
    let previous = PreviousController::start(&fleet.store, SHARDS);
    older.lead_to(&previous.server);
    for index in 0..3 {
        let address = if index == 2 { &older } else { &address };
        let holds = every_shard().filter(|shard| shard.0 % 3 == index);
        fleet.add_old_node(address, holds).await;
    }
    let had = fleet.old[2].node.owned();
    fleet.until_heard(2).await;
    fleet.add_new_nodes(&address, 3).await;
    let third = fleet.new[2].started;

    // The older controller's pass comes just when other nodes have released
    // their first shards.
    fleet
        .until("a shard is free", |fleet| !fleet.silent().is_empty())
        .await;
    previous.pass().await;
    fleet
        .until("the move is stalled", |fleet| {
            fleet.new.iter().all(|node| {
                let answer = fleet.last_answer(node);
                answer.is_some_and(|(_, _, reason)| {
                    reason.is_some_and(|reason| reason.starts_with("stalled: "))
                })
            })
        })
        .await;
    let left = fleet.old[2].node.owned();
    assert!(left.is_superset(&had) && left.len() > had.len(), "{left:?}");
    assert_eq!(fleet.moved(), SHARDS - left.len() as u32);
    assert_eq!(fleet.silent(), BTreeSet::new());
    let (status, words) = fleet.readyz(&fleet.new[0]).await;
    assert_eq!(status, 200, "{words}");
    assert!(
        words.contains(&format!(
            "on node {}, which no controller of this release hears",
            fleet.old[2].node.id
        )),
        "{words}"
    );

    older.lead_to(&controller);
    previous.end();
    fleet.until_moved().await;
    assert_new_nodes_stay_ready(&fleet);
    fleet.assert_each_silence_is_its_own(third);
    fleet.report("an older controller goes on", third);
}

/// What a controller does whose connections have gone silent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Silent {
    /// Its host is gone.
    Lost,
    /// Only its network to the nodes is gone: it reads and writes the store.
    StillPlaces,
}

async fn the_new_nodes_controller_goes_silent(silent: Silent) {
    let (for_old, for_new) = (Address::of_pipes(), Address::of_pipes());
    let mut fleet = Fleet::of_previous_release().await;
    let a = fleet.start_controller(&for_old);
    let b = fleet.start_controller(&for_new);
    // Two nodes have places for twenty shards, so some are left to ask for.
    fleet.add_old_nodes(&for_old, 2).await;
    fleet.until_heard(2).await;
    fleet.add_new_nodes(&for_new, 2).await;
    fleet.follow_routes(&for_new).await;
    fleet
        .until("each new node serves its first shard", |fleet| {
            let served = |id| every_shard().any(|shard| fleet.served_by(shard) == Some(id));
            fleet.new.iter().all(|node| served(node.id))
        })
        .await;
    for_new.lead_to(&a);
    b.go_silent();
    if silent == Silent::Lost {
        b.end_passes();
    }
    let gone = Instant::now();
    let callers = Callers::start(&fleet, "called").await;
    fleet.until_moved().await;
    until_every_table_leads_to_the_owner(&fleet).await;
    elapse(Duration::from_secs(1)).await;
    let scenario = format!("the new nodes' controller is silent: {silent:?}");
    for calls in callers.stop(&fleet, &scenario).await {
        assert!(calls.started > 0 && calls.still_refused == 0, "{calls:?}");
        // The connection of the table also needs fifteen seconds to fail.
        assert!(calls.longest <= Duration::from_secs(18), "{calls:?}");
    }

    let most = fleet.most_silent_at_once(gone);
    assert!((1..=2 * PLACES).contains(&most), "{most}");
    for node in &fleet.new {
        // Both connections have to fail independently. A fresh membership
        // alone can leave the edge sending replies by a stale routing table.
        // Allow the fifteen seconds of silence, one for the first retry and
        // one for the controller to accept the new stream.
        for (client, path) in [
            (node.name.clone(), MEMBERSHIP),
            (format!("{} routing", node.name), ROUTING),
        ] {
            let back = a.calls_of(&client, path);
            let after = *back.first().expect("it connects to the other one") - gone;
            assert!(after <= Duration::from_secs(17), "{client}: {after:?}");
        }
    }
    // One pass can still go by what it read before the two seconds were over,
    // and the observer sees the end of a silence at its next look.
    let too_long = Duration::from_millis(2300);
    for asked in fleet.asked() {
        let waits = fleet
            .silences(gone)
            .into_iter()
            .find(|silence| silence.from + too_long <= asked && asked + LOOK < silence.until);
        assert!(
            waits.is_none(),
            "asked at {asked:?} for another during {waits:?}"
        );
    }
    assert_new_nodes_stay_ready(&fleet);
    let (longest, _) = fleet.measure(gone);
    assert!(longest <= Duration::from_secs(20), "{longest:?}");
    fleet.report(&scenario, gone);
}

#[tokio::test(start_paused = true)]
async fn the_new_nodes_controller_is_lost_without_a_word() {
    the_new_nodes_controller_goes_silent(Silent::Lost).await;
}

#[tokio::test(start_paused = true)]
async fn the_new_nodes_controller_loses_its_network() {
    the_new_nodes_controller_goes_silent(Silent::StillPlaces).await;
}

/// The host of the old nodes' controller is lost in the middle of the move.
///
/// 0.9.1 sends no pings. So the connection that carries a node's heartbeats
/// fails only when TCP gives up, after about 15 minutes with the defaults of
/// Linux, and until then nobody asks the node for a shard. The connection of its
/// table carries nothing from the node, so it never fails: the node keeps the
/// routes that it had until it is stopped.
///
/// How long those times are is 0.9.1's, so this test states no limit for them.
/// It measures what clients meet before and after the heartbeats' connection has
/// failed, and leaves out most of the time between, in which nothing changes.
#[tokio::test(start_paused = true)]
async fn the_old_nodes_controller_is_lost_without_a_word() {
    let scenario = "the old nodes' controller is lost";
    let (for_old, for_new) = (Address::of_pipes(), Address::of_pipes());
    let mut fleet = Fleet::of_previous_release().await;
    let a = fleet.start_controller(&for_old);
    let b = fleet.start_controller(&for_new);
    // Two nodes have places for twenty shards, so some are left to ask for.
    fleet.add_old_nodes(&for_old, 2).await;
    fleet.until_heard(2).await;
    fleet.add_new_nodes(&for_new, 2).await;
    fleet.follow_routes(&for_new).await;
    each_sweep_takes(&fleet, Duration::from_secs(1));
    fleet
        .until("a quarter of the shards have moved", |fleet| {
            fleet.moved() >= SHARDS / 4
        })
        .await;
    for_old.lead_to(&b);
    a.go_silent();
    a.end_passes();
    let gone = Instant::now();
    fact(&format!(
        "{scenario}: {} shards have moved, {} are silent, and the rest is on old nodes",
        fleet.moved(),
        fleet.silent().len()
    ));
    let callers = Callers::start(&fleet, "first").await;
    elapse(Duration::from_secs(5)).await;
    let [_, by_new] = callers.stop(&fleet, "in the first 5 s").await;
    assert_eq!(by_new.still_refused, 0, "{by_new:?}");
    fleet.report(scenario, gone);

    // Those that old nodes had given up have moved, and no other does.
    let moved = fleet.moved();
    assert!(moved < SHARDS, "nothing was left to ask for");
    assert_eq!(fleet.silent(), BTreeSet::new());
    fact(&format!(
        "{scenario}: {moved} shards have moved, and by the tables of old nodes {} are out of reach",
        fleet.out_of_reach(false).len()
    ));
    fleet
        .until("the operator is told", |fleet| {
            fleet.new.iter().all(|node| {
                let answer = fleet.last_answer(node);
                answer.is_some_and(|(_, _, reason)| {
                    reason.is_some_and(|reason| reason.starts_with("stalled: "))
                })
            })
        })
        .await;
    fact(&format!("{scenario}: told after {:?}", gone.elapsed()));
    elapse(Duration::from_secs(10)).await;
    assert_eq!(fleet.moved(), moved);
    assert_eq!(fleet.silent(), BTreeSet::new());

    for old in &fleet.old {
        a.cut_connections_of(&old.membership());
    }
    let back = Instant::now();
    let callers = Callers::start(&fleet, "then").await;
    fleet.until_moved().await;
    elapse(Duration::from_secs(5)).await;
    let scenario = "the old nodes have found another controller";
    let [_, by_new] = callers.stop(&fleet, scenario).await;
    assert_eq!(by_new.still_refused, 0, "{by_new:?}");
    assert_eq!(fleet.out_of_reach(true), BTreeSet::new());
    assert_new_nodes_stay_ready(&fleet);
    fleet.report(scenario, back);
    fact(&format!(
        "{scenario}: by their tables {} shards stay out of reach",
        fleet.out_of_reach(false).len()
    ));
}

/// One of several new nodes is lost with shards that it serves, that it
/// recovers and that it was offered. The tests of the only new node say what
/// happens without the others.
///
/// This measures how long each kind is silent, and states no limit yet.
#[tokio::test(start_paused = true)]
async fn one_of_three_new_nodes_is_lost_in_the_middle() {
    let scenario = "one of three new nodes is lost";
    let (mut fleet, address, _controller) = a_fleet(3, 3).await;
    fleet.follow_routes(&address).await;
    each_sweep_takes(&fleet, Duration::from_secs(1));
    // So that it is lost with shards that old nodes have left and it hasn't
    // taken: the others of its takes are still on their way to the store.
    let take = PlannedFault::next(LeaseCall::Take, CallFault::Late(Duration::from_secs(10)));
    fleet.new[1]
        .store
        .plan_lease_fault(take.after(PLACES / 2).until_lifted());
    fleet
        .until("half of the shards have moved", |fleet| {
            fleet.moved() >= SHARDS / 2
        })
        .await;
    let node = fleet.new[1].id;
    let served = every_shard()
        .filter(|shard| fleet.served_by(*shard) == Some(node))
        .collect::<BTreeSet<_>>();
    let recovering = &fleet.leased_by(node) - &served;
    let offered = &(&fleet.offered_to(node) - &served) - &recovering;
    let mut others = every_shard().collect::<BTreeSet<_>>();
    others.retain(|shard| {
        ![&served, &recovering, &offered]
            .iter()
            .any(|of| of.contains(shard))
    });
    fleet.lose(1);
    let lost = Instant::now();
    // What the two others say goes by the marks, which the lost node's shards
    // have too, though they stay silent until its leases have lapsed.
    fleet
        .until("the others say that every shard has moved", |fleet| {
            fleet.new.iter().filter(|node| node.runs()).all(|node| {
                let answer = fleet.last_answer(node);
                answer.is_some_and(|(.., reason)| reason.as_deref() == Some(OLDER_NODES_CAN_GO))
            })
        })
        .await;
    fact(&format!(
        "{scenario}: after {:?} the others say that every shard has moved, and {} are silent",
        lost.elapsed(),
        fleet.silent().len()
    ));
    fleet
        .until("the two others serve every shard", |fleet| {
            fleet.silent().is_empty()
        })
        .await;
    fleet.until_moved().await;

    for shards in [&served, &recovering, &offered] {
        assert!(!shards.is_empty(), "lost too early");
    }
    assert_new_nodes_stay_ready(&fleet);
    for (what, shards) in [
        ("served", served),
        ("been recovering", recovering),
        ("only been offered", offered),
        ("nothing to do with", others),
    ] {
        let (longest, median) = fleet.measure_of(&shards, lost);
        fact(&format!(
            "{scenario}: {} shards that it had {what}: longest {longest:?}, median {median:?}",
            shards.len()
        ));
    }
    fleet.report(scenario, lost);
}

/// The node is told to drain while `held`, one statement of its second take,
/// waits for the store.
async fn a_new_node_drains_during(held: PlannedFault, scenario: &str) {
    let (mut fleet, _address, controller) = a_fleet(3, 4).await;
    let third = fleet.new[3].started;
    let drained = fleet.new[0].id;
    fleet.new[0].store.plan_lease_fault(held.clone());
    fleet
        .until("the statement is on its way", |_| held.has_hit())
        .await;
    assert!(controller.state.mark_node_draining(drained).await);
    fleet
        .until("the others have every shard", |fleet| {
            let served = |shard| fleet.served_by(shard).is_some_and(|node| node != drained);
            fleet.moved() == SHARDS && every_shard().all(served)
        })
        .await;
    fleet.stop(0).await;
    fleet.until_moved().await;

    // The second that the statement waits, and two quick passes.
    let (longest, _) = fleet.measure(third);
    assert!(longest <= Duration::from_millis(1750), "{longest:?}");
    fleet.report(scenario, third);
}

#[tokio::test(start_paused = true)]
async fn a_new_node_drains_before_its_take_has_committed() {
    let take = PlannedFault::next(LeaseCall::Take, CallFault::Late(Duration::from_secs(1)));
    a_new_node_drains_during(take.after(1), "a node drains before its take commits").await;
}

#[tokio::test(start_paused = true)]
async fn a_new_node_drains_during_a_sweep() {
    let sweep = read_takes(Duration::from_secs(1)).after(1);
    a_new_node_drains_during(sweep, "a node drains during a sweep").await;
}

#[tokio::test(start_paused = true)]
async fn every_take_fails_on_one_node() {
    let (fleet, _address, _controller) = a_fleet(3, 3).await;
    let third = fleet.new[2].started;
    let failing = &fleet.new[1];
    for _ in 0..200 {
        // Its takes last for a moment, in which the observer sees its offers.
        failing.store.plan_lease_fault(PlannedFault::next(
            LeaseCall::Take,
            CallFault::Late(Duration::from_millis(200)),
        ));
        failing.store.plan_lease_fault(read_fails());
    }
    fleet.until_moved().await;

    let tried = failing.store.lease_calls(LeaseCall::Take);
    assert!(tried >= 2, "it is given {tried} shards");
    fact(&format!("the node whose takes all fail is given {tried}"));
    for shard in every_shard() {
        assert_ne!(fleet.served_by(shard), Some(failing.id));
    }
    assert_eq!(fleet.most_offers_after_failure(failing.id), 1);
    let (longest, _) = fleet.measure(third);
    assert!(longest <= Duration::from_secs(1), "{longest:?}");
    assert_new_nodes_stay_ready(&fleet);
    fleet.report("every take fails on one node", third);
}

const FAILING: ShardId = ShardId(7);

/// The recovery of one shard fails on every node, for more than a minute.
///
/// `left` shards are still on old nodes when it first fails. They stay there,
/// and every other shard goes on answering, but for `others` at most.
async fn one_shard_fails_everywhere(fleet: Fleet, left: u32, others: Duration, scenario: &str) {
    let begins = fleet.new.last().expect("a new node").started;
    let faults = fleet.plan_for_whichever(20, || read_fails().for_shard(FAILING));
    fleet
        .until("the shard has failed", |fleet| !fleet.failures().is_empty())
        .await;
    let failed = Instant::now();
    fleet
        .until("the operator is told", |fleet| {
            fleet.new.iter().all(|node| {
                let answer = fleet.last_answer(node);
                answer.is_some_and(|(_, _, reason)| {
                    reason.is_some_and(|reason| reason.contains("shard 7 answers nothing"))
                })
            })
        })
        .await;
    assert!(
        failed.elapsed() >= Duration::from_secs(55),
        "{:?}",
        failed.elapsed()
    );
    assert_eq!(fleet.moved(), SHARDS - left);
    assert_eq!(fleet.silent(), BTreeSet::from([FAILING]));
    for node in &fleet.new {
        let (status, words) = fleet.readyz(node).await;
        assert_eq!(status, 200, "{words}");
        let told = fleet.new.iter().any(|failed| {
            words.contains(&format!(
                "shard 7 answers nothing: node {} failed to take it: failed to read the runs to \
                 recover",
                failed.id
            ))
        });
        assert!(told, "{words}");
    }
    assert!(!faults.iter().all(PlannedFault::has_hit), "it fails still");
    fleet.until_moved().await;
    assert!(faults.iter().all(PlannedFault::has_hit));
    assert!(fleet.most_offers() <= PLACES, "{}", fleet.most_offers());

    // Another node is tried at once, and nobody a second time before that.
    let failures = fleet.failures();
    assert_eq!(failures.len(), faults.len());
    let times = failures.iter().map(|(_, failure)| failure.failed_at);
    let times = times.collect::<Vec<_>>();
    for pair in times[fleet.new.len() - 1..].windows(2) {
        assert!(pair[1] - pair[0] >= Duration::from_secs(5), "{pair:?}");
    }
    let last = failures.last().expect("it has failed").0;
    for asked in fleet.asked() {
        // A pass that began before the failure was written can still ask.
        assert!(
            asked <= failed + Duration::from_millis(250) || asked >= last,
            "asked {:?} after the first failure",
            asked - failed
        );
    }
    let mut answering = every_shard().collect::<BTreeSet<_>>();
    answering.remove(&FAILING);
    let (longest, _) = fleet.measure_of(&answering, begins);
    assert!(longest <= others, "{longest:?}");
    assert_new_nodes_stay_ready(&fleet);
    fact(&format!("{scenario}: the others, longest {longest:?}"));
    fleet.report(scenario, begins);
}

#[tokio::test(start_paused = true)]
async fn the_first_shard_fails_everywhere() {
    let address = Address::of_pipes();
    let mut fleet = Fleet::of_previous_release().await;
    let _controller = fleet.start_controller(&address);
    // Shards are asked for in the order in which their nodes were first heard,
    // here all at once, then of the nodes' ids and of the shards' numbers.
    for holds in [7..18, 0..7, 18..32] {
        fleet.add_old_node(&address, holds.map(ShardId)).await;
    }
    fleet.until_heard(3).await;
    fleet.add_new_nodes(&address, 3).await;
    let others = Duration::from_millis(750);
    one_shard_fails_everywhere(fleet, 29, others, "the first shard fails everywhere").await;
}

#[tokio::test(start_paused = true)]
async fn one_shard_fails_everywhere_in_the_middle() {
    // Two new nodes first take one shard each and then twenty.
    let (fleet, _address, _controller) = a_fleet(2, 2).await;
    for shard in every_shard().filter(|shard| *shard != FAILING) {
        // Long enough that no place is free before the other one has failed.
        fleet.plan_for_whichever(1, || read_takes(Duration::from_secs(1)).for_shard(shard));
    }
    let others = Duration::from_millis(1500);
    let scenario = "one shard fails everywhere in the middle";
    one_shard_fails_everywhere(fleet, 10, others, scenario).await;
}

/// Replace the controller at the moment that `reached` names. Gives the fleet
/// at the end of its move, when the last new node came and when the controller
/// was replaced.
async fn a_controller_restarts_when(
    scenario: &str,
    reached: impl Fn(&Fleet) -> bool,
) -> (Fleet, Instant, Instant) {
    let (fleet, address, first) = a_fleet(3, 3).await;
    let third = fleet.new[2].started;
    fleet.until(scenario, reached).await;
    let restarted = Instant::now();
    let _second = fleet.start_controller(&address);
    first.stop().await;
    fleet.until_moved().await;
    assert_new_nodes_stay_ready(&fleet);
    fleet.report(scenario, third);
    (fleet, third, restarted)
}

#[tokio::test(start_paused = true)]
async fn a_controller_restarts_before_the_recording() {
    let begun = Instant::now();
    let (fleet, third, restarted) =
        a_controller_restarts_when("a controller restarts before the recording", |_| {
            begun.elapsed() >= Duration::from_secs(20)
        })
        .await;
    let recorded = fleet.recorded().expect("the migrations are recorded");
    assert!(recorded - third >= SETTLED, "{:?}", recorded - third);
    // The new nodes settle by their own looks, so they don't begin again.
    assert!(restarted < recorded && recorded - restarted < SETTLED);
    assert!(fleet.asked()[0] - recorded <= FIRST_ASK_WITHIN);
    fleet.assert_each_silence_is_its_own(third);
}

#[tokio::test(start_paused = true)]
async fn a_controller_restarts_between_the_recording_and_the_first_shard() {
    let (fleet, third, restarted) =
        a_controller_restarts_when("a controller restarts after the recording", |fleet| {
            fleet.recorded().is_some()
        })
        .await;
    let asked = fleet.asked()[0];
    assert!(asked >= restarted);
    assert!(
        asked - restarted <= Duration::from_secs(12),
        "{:?}",
        asked - restarted
    );
    fleet.assert_each_silence_is_its_own(third);
}

#[tokio::test(start_paused = true)]
async fn a_controller_restarts_after_the_first_shard() {
    let (fleet, third, restarted) =
        a_controller_restarts_when("a controller restarts after the first shard", |fleet| {
            fleet.moved() > 0
        })
        .await;
    let asked = fleet.asked();
    assert!(asked[0] <= restarted);
    let last = *asked.last().expect("shards have moved");
    assert!(last >= restarted, "nothing was left to do");
    assert!(
        last - restarted <= Duration::from_secs(8),
        "{:?}",
        last - restarted
    );
    let (longest, _) = fleet.measure(third);
    assert!(longest <= Duration::from_secs(2), "{longest:?}");
}

/// Clients go on while a controller is replaced in the middle of the move. An
/// old node waits a second or more before it asks the next one for the routes.
#[tokio::test(start_paused = true)]
async fn calls_go_on_while_a_controller_restarts() {
    let scenario = "a controller restarts";
    let (fleet, address, first) = a_fleet(3, 3).await;
    fleet.follow_routes(&address).await;
    each_sweep_takes(&fleet, Duration::from_millis(200));
    fleet
        .until("the first shards have moved", |fleet| fleet.moved() > 0)
        .await;
    let restarted = Instant::now();
    let callers = Callers::start(&fleet, "called").await;
    let _second = fleet.start_controller(&address);
    first.stop().await;
    fleet.until_moved().await;
    until_every_table_leads_to_the_owner(&fleet).await;
    elapse(Duration::from_secs(1)).await;
    for calls in callers.stop(&fleet, scenario).await {
        assert!(calls.started > 0 && calls.still_refused == 0, "{calls:?}");
        assert!(calls.longest <= Duration::from_secs(1), "{calls:?}");
    }
    fleet.report(&format!("callers, {scenario}"), restarted);
}

/// A shard that has moved goes to no old node again, also when nobody else is
/// left.
#[tokio::test(start_paused = true)]
async fn the_only_new_node_is_lost_and_comes_back() {
    let (mut fleet, address, _controller) = a_fleet(3, 3).await;
    fleet
        .until("the first shards have moved", |fleet| fleet.moved() > 0)
        .await;
    fleet.lose(1);
    fleet.lose(2);
    fleet
        .until("some more have moved", |fleet| fleet.moved() >= 8)
        .await;
    fleet.lose(0);
    let lost = Instant::now();
    elapse(Duration::from_secs(120)).await;

    let offered = fleet
        .journal
        .times(|entry| entry.event == Event::Offered && entry.at >= lost);
    assert_eq!(offered, [], "an old node is offered a shard");
    let moved = fleet.moved();
    assert!(moved < SHARDS, "{fleet}");
    // The older nodes had already given up those that its places waited for.
    let silent = fleet.silent().len();
    assert!(
        (moved as usize..=moved as usize + PLACES).contains(&silent),
        "{silent} are silent and {moved} have moved\n{fleet}"
    );
    fact(&format!(
        "without a new node {silent} shards are silent, of which {moved} have moved"
    ));

    let back = Instant::now();
    fleet.add_new_node(&address).await;
    fleet.until_moved().await;
    let (longest, _) = fleet.measure(back);
    assert!(longest >= back - lost, "the moved shards were silent");
    let last = *fleet.asked().last().expect("the rest was asked for");
    assert!(last - back <= Duration::from_secs(30), "{:?}", last - back);
}

#[tokio::test(start_paused = true)]
async fn a_fleet_that_was_never_upgraded_starts_as_before() {
    let address = Address::of_pipes();
    let mut fleet = Fleet::of_this_release().await;
    let _controller = fleet.start_controller(&address);
    let begun = Instant::now();
    fleet.add_new_nodes(&address, 3).await;
    fleet
        .until("every shard is served", |fleet| fleet.silent().is_empty())
        .await;
    assert!(
        begun.elapsed() <= Duration::from_secs(10),
        "{:?}",
        begun.elapsed()
    );
    fleet.assert_new_nodes_have_every_shard();
    elapse(Duration::from_secs(60)).await;
    for node in &fleet.new {
        let answers = fleet.answers(node);
        let (_, status, reason) = answers.last().expect("it answers");
        assert_eq!((status, reason), (&ReadinessStatus::Ready, &None));
        for (_, _, reason) in &answers {
            let words = reason.as_deref().unwrap_or_default();
            assert!(
                !words.contains("moving") && !words.contains("older") && !words.contains(" of "),
                "{words}"
            );
        }
    }
}

/// A client sees nothing of the move but UNAVAILABLE, and each of its starts
/// takes effect once.
#[tokio::test(start_paused = true)]
async fn calls_go_on_during_a_move() {
    let (fleet, address, _controller) = a_fleet(3, 3).await;
    fleet.follow_routes(&address).await;
    fleet
        .until("the migrations are recorded", |fleet| {
            fleet.recorded().is_some()
        })
        .await;
    // Long enough that callers reach a new node that doesn't answer for the
    // shard yet.
    each_sweep_takes(&fleet, Duration::from_millis(200));
    let begun = Instant::now();
    let callers = Callers::start(&fleet, "called").await;
    fleet.until_moved().await;
    elapse(Duration::from_secs(5)).await;
    let scenario = "nothing goes wrong, and each sweep takes 200 ms";
    for calls in callers.stop(&fleet, scenario).await {
        assert_eq!((calls.still_refused, calls.unrouted), (0, 0), "{calls:?}");
        assert!(calls.refused_by_new > 0, "no caller was early: {calls:?}");
        assert!(calls.longest <= Duration::from_secs(1), "{calls:?}");
    }
    fleet.report(&format!("callers, {scenario}"), begun);
}

/// What the first new node and the controller ask of the store in a minute, on
/// the average of four.
async fn asks_per_minute(what: &str, fleet: &Fleet, controller: &Controller) -> [Asks; 2] {
    let owners = [
        ("node", &fleet.new[0].store),
        ("controller", &controller.store),
    ];
    // For ten seconds after its last work a controller still looks four times a
    // second.
    elapse(Duration::from_secs(15)).await;
    let count = |store: &InMemoryStore| -> Vec<_> {
        let calls = LeaseCall::ALL.iter();
        calls.map(|&call| (call, store.lease_calls(call))).collect()
    };
    let before = owners.map(|(_, store)| count(store));
    elapse(Duration::from_secs(240)).await;
    std::array::from_fn(|index| {
        let (owner, store) = owners[index];
        let asks = count(store).into_iter().zip(&before[index]);
        let asks = asks
            .map(|((call, after), (_, before))| (call, (after - before) as f64 / 4.0))
            .filter(|(_, per_minute)| *per_minute > 0.0)
            .collect::<Asks>();
        fact(&format!("{what}, each {owner} asks in a minute: {asks:?}"));
        asks
    })
}

type Asks = BTreeMap<LeaseCall, f64>;

/// While nothing is upgraded, only the controllers look at the state of an
/// upgrade, once in each regular pass. During an upgrade every node looks too,
/// and more often from the recording on.
#[tokio::test(start_paused = true)]
async fn an_idle_fleet_reads_little_and_only_controllers_go_on_reading() {
    let address = Address::of_pipes();
    let mut fleet = Fleet::of_this_release().await;
    let controller = fleet.start_controller(&address);
    fleet.add_new_nodes(&address, 3).await;
    fleet
        .until("every shard is served", |fleet| fleet.silent().is_empty())
        .await;
    let [node, controller] = asks_per_minute("no upgrade", &fleet, &controller).await;
    assert!(
        node.keys().all(|call| *call == LeaseCall::Renew),
        "{node:?}"
    );
    assert!(
        controller[&LeaseCall::ReadUpgrade] <= 13.0,
        "{controller:?}"
    );
    assert!(!controller.contains_key(&LeaseCall::ListLeases));

    let (mut fleet, address, controller) = a_fleet(3, 2).await;
    let [node, control] = asks_per_minute("too few new nodes", &fleet, &controller).await;
    assert!(node[&LeaseCall::ReadUpgrade] <= 13.0, "{node:?}");
    assert!(control[&LeaseCall::ReadUpgrade] <= 13.0, "{control:?}");

    fleet.add_new_node(&address).await;
    fleet.until_moved().await;
    let [node, control] =
        asks_per_minute("the older nodes are still there", &fleet, &controller).await;
    assert!(node[&LeaseCall::ReadUpgrade] <= 31.0, "{node:?}");
    assert!(control[&LeaseCall::ReadUpgrade] <= 13.0, "{control:?}");
}
