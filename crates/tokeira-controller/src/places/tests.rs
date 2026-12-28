//! Unanswered offers still count while a take runs across a reconnect.

use super::*;
use crate::membership::TakeOutcome::{Failed, Refused, Serves};
use proptest::prelude::*;

fn report(taking: &[u32], outcomes: Vec<TakeOutcome>, last_take: LastTake) -> RuntimeHeartbeat {
    RuntimeHeartbeat {
        taking_bundles: taking.iter().copied().map(ShardId).collect(),
        take_outcomes: outcomes,
        last_take,
        ..RuntimeHeartbeat::empty()
    }
}

fn active() -> Places {
    let mut places = Places::default();
    places.heartbeat(&RuntimeHeartbeat::empty());
    places
}

#[test]
fn a_heartbeat_sent_before_the_offer_gives_no_place_back() {
    let mut places = active();
    let crossing = RuntimeHeartbeat::empty();
    assert!(places.offer(ShardId(1)));
    places.heartbeat(&crossing);
    assert_eq!(places.free(), 9);
}

#[test]
fn a_shard_missing_from_a_heartbeat_keeps_its_place() {
    let mut places = active();
    assert!(places.offer(ShardId(1)));
    places.heartbeat(&report(&[1], vec![], LastTake::None));
    places.heartbeat(&RuntimeHeartbeat::empty());
    assert_eq!(places.free(), 9);
    assert_eq!(places.owed, BTreeSet::from([ShardId(1)]));
}

#[test]
fn an_outcome_counts_though_the_shard_was_never_listed() {
    let mut places = active();
    assert!(places.offer(ShardId(1)));
    places.heartbeat(&report(&[], vec![Serves(ShardId(1))], LastTake::Served));
    assert_eq!(places.free(), 10);
}

#[test]
fn a_refusal_is_no_failure() {
    let mut places = active();
    assert!(places.offer(ShardId(1)));
    places.heartbeat(&report(&[], vec![Refused(ShardId(1))], LastTake::None));
    assert_eq!(places.free(), 10);
    assert!(places.failures.is_empty());
}

#[test]
fn repeated_failures_keep_only_the_latest_error_per_shard() {
    let mut places = active();
    for message in ["disk", "network", "timeout"] {
        places.heartbeat(&report(
            &[],
            vec![Failed(ShardId(3), message.into())],
            LastTake::Failed,
        ));
    }
    assert_eq!(places.failures.len(), 1);
    assert_eq!(places.failures[&ShardId(3)].error, "timeout");
}

#[test]
fn after_a_failed_take_a_node_has_one_place() {
    let mut places = active();
    assert!(places.offer(ShardId(1)));
    places.heartbeat(&report(
        &[],
        vec![Failed(ShardId(1), "disk".into())],
        LastTake::Failed,
    ));
    assert_eq!(places.free(), 1);
    assert!(places.offer(ShardId(2)));
    assert!(!places.offer(ShardId(3)));
    places.heartbeat(&report(&[], vec![Refused(ShardId(2))], LastTake::Failed));
    assert_eq!(places.free(), 1);
}

#[test]
fn a_node_that_reconnects_with_four_takes_has_six_places() {
    let mut places = Places::default();
    assert_eq!(places.free(), 0);
    places.heartbeat(&report(
        &[1, 2, 3, 4],
        vec![Refused(ShardId(1))],
        LastTake::None,
    ));
    assert_eq!(places.free(), 6);
}

#[test]
fn a_drain_leaves_no_place_at_once() {
    let mut places = active();
    places.drain();
    assert_eq!(places.free(), 0);
    places.heartbeat(&RuntimeHeartbeat::empty());
    assert_eq!(places.free(), 0);
}

#[test]
fn the_end_of_a_stream_leaves_no_place() {
    let mut places = active();
    places.end();
    assert_eq!(places.free(), 0);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    // Only outcomes return places, even across a partial or crossing heartbeat.
    #[test]
    fn outstanding_offers_remain_bounded(
        inherited in 0..=10u32,
        events in prop::collection::vec((0..12u8, 0..20u32), 1..150)
    ) {
        let mut places = Places::default();
        let mut expected = BTreeSet::new();
        let mut open = true;
        let mut heard = false;
        let mut last = LastTake::None;
        for (event, id) in events {
            let shard = ShardId(id);
            let limit = if last == LastTake::Failed { 1usize } else { 10 };
            match event {
                0..=4 => {
                    let can = open && heard && expected.len() < limit && expected.insert(shard);
                    prop_assert_eq!(places.offer(shard), can);
                }
                10 => {
                    places.drain();
                    open = false;
                }
                11 => {
                    places.end();
                    open = false;
                }
                _ => {
                    let mut outcomes = vec![];
                    if event >= 7 {
                        expected.remove(&shard);
                        outcomes.push(match event {
                            7 => Refused(shard),
                            8 => {
                                last = LastTake::Served;
                                Serves(shard)
                            }
                            _ => {
                                last = LastTake::Failed;
                                Failed(shard, "failure".into())
                            }
                        });
                    }
                    let taking = if !heard {
                        (0..inherited).collect::<Vec<_>>()
                    } else if event == 6 && expected.contains(&shard) {
                        vec![id]
                    } else {
                        vec![]
                    };
                    heard = true;
                    expected.extend(taking.iter().copied().map(ShardId));
                    places.heartbeat(&report(&taking, outcomes, last));
                }
            }
            prop_assert_eq!(&places.owed, &expected);
            prop_assert!(places.owed.len() <= 10);
            let limit = if last == LastTake::Failed { 1usize } else { 10 };
            let free = if open && heard { limit.saturating_sub(expected.len()) } else { 0 };
            prop_assert_eq!(places.free(), free);
        }
    }
}
