//! What keeps a reservoir's connections alive and young: checkout order,
//! rotation, the hand-out age, liveness pings and settling.
//!
//! These tests run on the real clock against the fake server, because pings
//! and settles are real exchanges. Ages and idle times are set by backdating a
//! connection's timestamps, and the scanner is driven pass by pass with a
//! `now` that runs ahead of the clock, so minutes of idleness take
//! milliseconds.

use std::collections::{BTreeMap, HashSet};

use proptest::prelude::*;
use tracing::debug_span;

use super::{
    fake_server::{FakeServer, Wire},
    *,
};
use crate::{
    ConnectionDirector, DbClass,
    dsql::{DsqlConnectionDirector, in_operation},
};

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

/// An idle reservoir holding one connection for each `(age, idle)`, added in
/// order, so the last is on top. Returns each connection's id and server side.
pub(super) async fn holding(
    server: &FakeServer,
    connections: &[(StdDuration, StdDuration)],
) -> (Reservoir, Vec<(u64, Arc<Wire>)>) {
    let reservoir = Reservoir::idle_for_tests(ReservoirConfig::default());
    let mut wires = Vec::with_capacity(connections.len());
    for (age, idle) in connections {
        let (connection, wire) = server.connect().await;
        reservoir.add_aged_for_tests(connection, *age, *idle);
        let id = reservoir.shared.next_id.load(Ordering::Relaxed) - 1;
        wires.push((id, wire));
    }
    (reservoir, wires)
}

/// The ids in the ready stack.
fn ready_ids(reservoir: &Reservoir) -> HashSet<u64> {
    reservoir
        .shared
        .ready
        .idle_times(Instant::now())
        .into_iter()
        .map(|(_, id)| id)
        .collect()
}

#[tokio::test]
async fn checkout_takes_the_connection_returned_most_recently() {
    let server = FakeServer::start().await;
    let (reservoir, wires) = holding(&server, &[(StdDuration::ZERO, StdDuration::ZERO); 3]).await;
    let top = wires[2].0;
    let first = reservoir.checkout().await.unwrap();
    assert_eq!(first.id, top);
    let second = reservoir.checkout().await.unwrap();
    let (first_id, second_id) = (first.id, second.id);
    reservoir.return_path().give_back(second, None);
    reservoir.return_path().give_back(first, None);
    assert_eq!(reservoir.checkout().await.unwrap().id, first_id);
    assert_eq!(reservoir.checkout().await.unwrap().id, second_id);
}

#[derive(Clone, Copy, Debug)]
enum Replacement {
    Connects,
    Refused,
    Fails,
    /// Callers wait, and every place is taken.
    NoPlace,
    /// Every place is taken, and no caller waits.
    Full,
}

fn replacement() -> impl Strategy<Value = Replacement> {
    prop_oneof![
        Just(Replacement::Connects),
        Just(Replacement::Refused),
        Just(Replacement::Fails),
        Just(Replacement::NoPlace),
        Just(Replacement::Full),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    // Feature: dsql-healthy-connections, Property 17: Replacement runs at an even pace, replacement first
    #[test]
    fn replacement_runs_at_an_even_pace_replacement_first(
        held in 1usize..12,
        outcome in replacement(),
    ) {
        let interval = turn_interval(LIFETIME, held);
        let spread = interval * u32::try_from(held).unwrap();
        prop_assert!(LIFETIME - spread < StdDuration::from_micros(1));

        runtime().block_on(async {
            let server = FakeServer::start().await;
            // Opened a minute apart: the first added is the oldest.
            let ages: Vec<_> = (0..held)
                .map(|minutes| {
                    let age = StdDuration::from_secs(60 * u64::try_from(held - minutes).unwrap());
                    (age, StdDuration::ZERO)
                })
                .collect();
            let (reservoir, wires) = holding(&server, &ages).await;
            let oldest = wires[0].0;
            if matches!(outcome, Replacement::NoPlace | Replacement::Full) {
                reservoir.live().set_target(held, held);
            }
            let _waiting = matches!(outcome, Replacement::NoPlace)
                .then(|| reservoir.shared.demand.wait());
            let (spare, _wire) = server.connect().await;
            let ledger = Ledger::alone_for_tests("reservoir.dsql.test").await;
            let shared = Arc::clone(&reservoir.shared);
            let watching = &reservoir;
            let turn = rotation_turn(&reservoir.shared, &ledger, |charge| async move {
                // The connection it replaces is still serving.
                assert!(ready_ids(watching).contains(&oldest));
                assert_eq!(watching.ready_count(), held);
                match outcome {
                    Replacement::Connects => {
                        (Connect::Connected, Some(shared.entry(spare, charge)))
                    }
                    Replacement::Refused => (Connect::Refused(Refusal::Rate), None),
                    Replacement::Fails | Replacement::NoPlace | Replacement::Full => {
                        (Connect::Failed, None)
                    }
                }
            })
            .await;
            let ready = ready_ids(&reservoir);
            match outcome {
                Replacement::Connects => {
                    prop_assert_eq!(turn, Turn::Rotated);
                    prop_assert!(!ready.contains(&oldest));
                    prop_assert_eq!(ready.len(), held);
                    prop_assert_eq!(reservoir.live_count(), held);
                }
                Replacement::Refused | Replacement::Fails => {
                    prop_assert_eq!(turn, Turn::NotReplaced);
                    prop_assert!(ready.contains(&oldest), "a refused turn retired its connection");
                    prop_assert_eq!(reservoir.live_count(), held);
                }
                Replacement::NoPlace => {
                    prop_assert_eq!(turn, Turn::NoPlace);
                    prop_assert!(ready.contains(&oldest));
                }
                // Above its starting size a node keeps a place for rotation,
                // so a turn with none and no caller waiting gives one back;
                // at its starting size it keeps none.
                Replacement::Full if held > MIN_TARGET => {
                    prop_assert_eq!(turn, Turn::Trimmed);
                    prop_assert!(!ready.contains(&oldest));
                    prop_assert_eq!(reservoir.live_count(), held - 1);
                }
                Replacement::Full => {
                    prop_assert_eq!(turn, Turn::NoPlace);
                    prop_assert!(ready.contains(&oldest));
                }
            }
            Ok(())
        })?;
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    // Feature: dsql-healthy-connections, Property 18: No connection is handed out too old
    #[test]
    fn no_connection_is_handed_out_too_old(
        connections in prop::collection::vec((0u64..3_590, 0u64..400), 1..8),
        checkouts in 0usize..10,
    ) {
        let limit = hand_out_age(GUARD_WINDOW);
        // A connection within moments of the limit may cross it mid-test.
        prop_assume!(connections.iter().all(|(age, _)| {
            StdDuration::from_secs(*age).abs_diff(limit) > StdDuration::from_secs(2)
        }));
        runtime().block_on(async {
            let server = FakeServer::start().await;
            let aged: Vec<_> = connections
                .iter()
                .map(|(age, idle)| {
                    let age = StdDuration::from_secs(*age);
                    (age, StdDuration::from_secs(*idle).min(age))
                })
                .collect();
            let (reservoir, _wires) = holding(&server, &aged).await;
            let young = aged.iter().filter(|(age, _)| *age < limit).count();
            for _ in 0..checkouts {
                if reservoir.ready_count() == 0 {
                    break;
                }
                let Ok(entry) = reservoir.checkout().await else {
                    break;
                };
                prop_assert!(entry.created_at.elapsed() < limit);
                reservoir.return_path().give_back(entry, None);
            }
            // Retired at the hand-out age, with no rotation turn: a scan pass
            // leaves none that old.
            scan_pass(&reservoir.shared, SCAN_INTERVAL, Instant::now()).await;
            let now = Instant::now();
            let all_young = reservoir
                .shared
                .ready
                .lock()
                .entries
                .iter()
                .all(|entry| now.saturating_duration_since(entry.created_at) < limit);
            prop_assert!(all_young);
            prop_assert_eq!(reservoir.ready_count(), young);
            prop_assert_eq!(reservoir.live_count(), young);
            Ok(())
        })?;
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]

    // Feature: dsql-healthy-connections, Property 19: Dead idle connections leave
    #[test]
    fn dead_idle_connections_leave(
        connections in prop::collection::vec((any::<bool>(), 0u64..300), 1..10),
        checkouts in 0usize..6,
    ) {
        runtime().block_on(async {
            let server = FakeServer::start().await;
            let aged: Vec<_> = connections
                .iter()
                .map(|(_, idle)| (StdDuration::from_secs(*idle), StdDuration::from_secs(*idle)))
                .collect();
            let (reservoir, wires) = holding(&server, &aged).await;
            let mut closed = HashSet::new();
            let mut wire_of = BTreeMap::new();
            for ((is_closed, _), (id, wire)) in connections.iter().zip(&wires) {
                if *is_closed {
                    wire.close();
                    closed.insert(*id);
                }
                wire_of.insert(*id, (Arc::clone(wire), *is_closed));
            }
            // Checkout: a connection idle for a second or more is handed out
            // only after a ping it answered.
            let mut returned = HashSet::new();
            let mut held_out = Vec::new();
            for _ in 0..checkouts {
                if reservoir.ready_count() == 0 {
                    break;
                }
                let syncs_before: BTreeMap<u64, usize> =
                    wire_of.iter().map(|(id, (wire, _))| (*id, wire.syncs())).collect();
                let Ok(entry) = reservoir.checkout().await else {
                    break;
                };
                let (wire, was_closed) = &wire_of[&entry.id];
                let idle = aged[usize::try_from(entry.id).unwrap()].1;
                if !returned.contains(&entry.id) && idle >= CHECKOUT_PING_IDLE {
                    prop_assert!(!was_closed, "a closed connection was handed out after its ping");
                    prop_assert_eq!(wire.syncs(), syncs_before[&entry.id] + 1);
                }
                returned.insert(entry.id);
                held_out.push(entry);
            }
            for entry in held_out {
                reservoir.return_path().give_back(entry, None);
            }
            // The scanner, pass by pass through one idle-check interval and
            // one pass more: a closed connection leaves before it has been
            // idle for the interval and a ping, and only closed ones leave.
            let start = Instant::now();
            let passes = u32::try_from(IDLE_CHECK_INTERVAL.as_secs()).unwrap() + 1;
            for pass in 0..=passes {
                let now = start + SCAN_INTERVAL * pass;
                scan_pass(&reservoir.shared, SCAN_INTERVAL, now).await;
                for (idle, id) in reservoir.shared.ready.idle_times(now) {
                    if closed.contains(&id) {
                        prop_assert!(
                            idle < IDLE_CHECK_INTERVAL + PING_TIMEOUT,
                            "closed connection {} idle for {:?}", id, idle
                        );
                    }
                }
            }
            let ready = ready_ids(&reservoir);
            prop_assert!(ready.is_disjoint(&closed));
            prop_assert_eq!(ready.len(), wires.len() - closed.len());
            // The held count counts only connections not found closed.
            prop_assert_eq!(reservoir.held(), ready.len());
            Ok(())
        })?;
    }
}

#[derive(Clone, Copy, Debug)]
enum Exchange {
    Begin,
    Statement,
    Commit,
}

/// An operation that begins a transaction, runs a statement and commits.
async fn transaction(director: &DsqlConnectionDirector) -> anyhow::Result<()> {
    let mut permit = ConnectionDirector::acquire(director, DbClass::Control).await?;
    let mut transaction = permit.begin().await?;
    sqlx::raw_sql("SELECT 1").execute(&mut *transaction).await?;
    transaction.commit().await?;
    Ok(())
}

/// Drop `transaction` once the server holds the reply to its query at
/// `exchange`, and return the server side of its connection.
async fn give_up_at(exchange: Exchange) -> (Arc<DsqlConnectionDirector>, Arc<Wire>) {
    let server = FakeServer::start().await;
    let (reservoir, wires) = holding(&server, &[(StdDuration::ZERO, StdDuration::ZERO)]).await;
    let wire = Arc::clone(&wires[0].1);
    wire.hold_at_query(match exchange {
        Exchange::Begin => 0,
        Exchange::Statement => 1,
        Exchange::Commit => 2,
    });
    let director = Arc::new(DsqlConnectionDirector::start(reservoir).unwrap());
    let operation = tokio::spawn({
        let director = Arc::clone(&director);
        in_operation(debug_span!("dsql.test"), async move {
            transaction(&director).await
        })
    });
    wire.reply_held().await;
    operation.abort();
    assert!(operation.await.unwrap_err().is_cancelled());
    (director, wire)
}

#[derive(Clone, Copy, Debug)]
enum Settling {
    Answers,
    ServerCloses,
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]

    // Feature: dsql-healthy-connections, Property 20: A caller giving up never costs a connection
    #[test]
    fn a_caller_giving_up_never_costs_a_connection(
        exchange in prop_oneof![
            Just(Exchange::Begin),
            Just(Exchange::Statement),
            Just(Exchange::Commit),
        ],
        settling in prop_oneof![Just(Settling::Answers), Just(Settling::ServerCloses)],
    ) {
        runtime().block_on(async {
            let (director, wire) = give_up_at(exchange).await;
            match settling {
                Settling::Answers => {
                    wire.release();
                    // The connection settles and serves the next operation.
                    let permit = ConnectionDirector::acquire(&*director, DbClass::Control).await;
                    prop_assert!(permit.is_ok(), "{:?}", permit.err());
                    prop_assert!(!wire.in_transaction());
                    prop_assert!(wire.rollbacks() >= 1);
                }
                Settling::ServerCloses => {
                    wire.close();
                    // Settling failed: only now is the connection retired.
                    let permit = ConnectionDirector::acquire(&*director, DbClass::Control).await;
                    prop_assert!(permit.is_err());
                    prop_assert_eq!(director.reservoir_for_tests().live_count(), 0);
                }
            }
            Ok(())
        })?;
    }
}

#[tokio::test]
async fn a_settle_that_hangs_closes_the_connection_at_its_timeout() {
    let (director, wire) = give_up_at(Exchange::Statement).await;
    let started = Instant::now();
    // The server never answers: the settler gives up at its timeout, and the
    // admission travelling with the connection is released then.
    let permit = ConnectionDirector::acquire(&*director, DbClass::Control).await;
    assert!(permit.is_err());
    assert!(started.elapsed() >= CHECKOUT_WAIT);
    let reservoir = director.reservoir_for_tests();
    loop {
        let changed = reservoir.live().held_changed();
        tokio::pin!(changed);
        changed.as_mut().enable();
        if reservoir.live_count() == 0 {
            break;
        }
        changed.await;
    }
    assert!(started.elapsed() >= SETTLE_TIMEOUT - StdDuration::from_millis(50));
    assert!(wire.in_transaction(), "the server never saw the rollback");
}

/// The server takes three seconds over a statement whose caller gave up, while
/// every other connection is in use.
#[tokio::test]
async fn a_given_up_connection_is_free_only_once_it_is_settled() {
    let server = FakeServer::start().await;
    let fresh = (StdDuration::ZERO, StdDuration::ZERO);
    let (reservoir, wires) = holding(&server, &[fresh; MIN_TARGET]).await;
    let on_top = Arc::clone(&wires[MIN_TARGET - 1].1);
    on_top.hold_at_query(1);
    let director = Arc::new(DsqlConnectionDirector::start(reservoir).unwrap());
    let acquire = || ConnectionDirector::acquire(&*director, DbClass::Read);
    let given_up = tokio::spawn({
        let director = Arc::clone(&director);
        in_operation(debug_span!("dsql.test"), async move {
            transaction(&director).await
        })
    });
    on_top.reply_held().await;
    let mut in_use = Vec::new();
    for _ in 1..MIN_TARGET {
        in_use.push(acquire().await.unwrap());
    }
    let next = tokio::spawn({
        let director = Arc::clone(&director);
        async move { ConnectionDirector::acquire(&*director, DbClass::Read).await }
    });
    while director.reservoir_for_tests().demand().waiting() == 0 {
        tokio::task::yield_now().await;
    }

    tokio::time::pause();
    given_up.abort();
    assert!(given_up.await.unwrap_err().is_cancelled());
    for _ in 0..3 {
        tokio::time::advance(CHECKOUT_WAIT).await;
    }
    assert!(!next.is_finished(), "{:?}", next.await);

    tokio::time::resume();
    on_top.release();
    in_use.push(next.await.unwrap().unwrap());
    // Every place is there again, and none twice.
    let one_more = tokio::time::timeout(StdDuration::ZERO, acquire()).await;
    assert!(one_more.is_err());
    drop(in_use);
    let reservoir = director.reservoir_for_tests();
    assert_eq!(
        (reservoir.ready_count(), reservoir.held()),
        (MIN_TARGET, MIN_TARGET)
    );
}

/// What ends the ping of a checkout before the server answers it.
#[derive(Clone, Copy, Debug)]
enum PingCutShort {
    ByTheCaller,
    ByItsDeadline,
}

/// The server takes three seconds over the ping, while every other connection
/// is in use.
#[tokio::test]
async fn a_connection_whose_ping_was_cut_short_is_free_only_once_it_is_settled() {
    for cut_short in [PingCutShort::ByTheCaller, PingCutShort::ByItsDeadline] {
        let server = FakeServer::start().await;
        let idle = (CHECKOUT_PING_IDLE, CHECKOUT_PING_IDLE);
        let fresh = (StdDuration::ZERO, StdDuration::ZERO);
        let mut connections = [fresh; MIN_TARGET];
        connections[MIN_TARGET - 1] = idle;
        let (reservoir, wires) = holding(&server, &connections).await;
        let on_top = Arc::clone(&wires[MIN_TARGET - 1].1);
        on_top.hold();
        let director = Arc::new(DsqlConnectionDirector::start(reservoir).unwrap());
        let acquire = || ConnectionDirector::acquire(&*director, DbClass::Read);
        let within = match cut_short {
            PingCutShort::ByTheCaller => SETTLE_TIMEOUT,
            PingCutShort::ByItsDeadline => PING_TIMEOUT / 2,
        };
        let pinging = tokio::spawn({
            let director = Arc::clone(&director);
            let deadline = tokio::time::Instant::now() + within;
            async move { director.acquire_control(deadline).await }
        });
        on_top.reply_held().await;
        let mut in_use = Vec::new();
        for _ in 1..MIN_TARGET {
            in_use.push(acquire().await.unwrap());
        }
        let next = tokio::spawn({
            let director = Arc::clone(&director);
            async move { ConnectionDirector::acquire(&*director, DbClass::Read).await }
        });
        while director.reservoir_for_tests().demand().waiting() == 0 {
            tokio::task::yield_now().await;
        }

        tokio::time::pause();
        match cut_short {
            PingCutShort::ByTheCaller => {
                pinging.abort();
                assert!(pinging.await.unwrap_err().is_cancelled());
            }
            PingCutShort::ByItsDeadline => assert!(pinging.await.unwrap().is_err()),
        }
        for _ in 0..3 {
            tokio::time::advance(CHECKOUT_WAIT).await;
        }
        assert!(!next.is_finished(), "{cut_short:?}: {:?}", next.await);

        tokio::time::resume();
        on_top.release();
        in_use.push(next.await.unwrap().unwrap());
        // Every place is there again, and none twice.
        let one_more = tokio::time::timeout(StdDuration::ZERO, acquire()).await;
        assert!(one_more.is_err(), "{cut_short:?}");
        drop(in_use);
        let reservoir = director.reservoir_for_tests();
        assert_eq!(
            (reservoir.ready_count(), reservoir.held()),
            (MIN_TARGET, MIN_TARGET),
            "{cut_short:?}"
        );
    }
}

/// Where the connection of an operation is when its caller gives up after the
/// last reply.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Whereabouts {
    WithTheOperation,
    InTheStack,
    WithAnotherCaller,
}

/// Nothing is owed on the connection by then. It is settled all the same, once.
#[tokio::test]
async fn an_operation_given_up_after_its_last_reply_costs_no_place() {
    for connection in [
        Whereabouts::WithTheOperation,
        Whereabouts::InTheStack,
        Whereabouts::WithAnotherCaller,
    ] {
        let server = FakeServer::start().await;
        let (reservoir, wires) = holding(&server, &[(StdDuration::ZERO, StdDuration::ZERO)]).await;
        let director = Arc::new(DsqlConnectionDirector::start(reservoir).unwrap());
        let acquire = || ConnectionDirector::acquire(&*director, DbClass::Read);
        let (replied, reply) = tokio::sync::oneshot::channel();
        let given_up = tokio::spawn({
            let director = Arc::clone(&director);
            in_operation(debug_span!("dsql.test"), async move {
                let mut permit = ConnectionDirector::acquire(&*director, DbClass::Read).await?;
                sqlx::raw_sql("SELECT 1")
                    .execute(permit.connection()?)
                    .await?;
                let _held = (connection == Whereabouts::WithTheOperation).then_some(permit);
                let _ = replied.send(());
                std::future::pending::<anyhow::Result<()>>().await
            })
        });
        reply.await.unwrap();
        let other = match connection {
            Whereabouts::WithAnotherCaller => Some(acquire().await.unwrap()),
            Whereabouts::WithTheOperation | Whereabouts::InTheStack => None,
        };
        given_up.abort();
        assert!(given_up.await.unwrap_err().is_cancelled());
        drop(other);

        let next = acquire().await.unwrap();
        assert_eq!(wires[0].1.rollbacks(), 1, "{connection:?}");
        let one_more = tokio::time::timeout(StdDuration::ZERO, acquire()).await;
        assert!(one_more.is_err(), "{connection:?}");
        drop(next);
        let reservoir = director.reservoir_for_tests();
        assert_eq!(
            (reservoir.ready_count(), reservoir.held()),
            (1, 1),
            "{connection:?}"
        );
    }
}
