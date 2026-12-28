//! What must hold in a run.
//!
//! Two kinds of check, with the TLA+ models in `spec/tla/` as the source of
//! the properties, so the code is checked against the same oracle as the
//! design:
//!
//! - **Every tick.** [`one_owner_per_epoch`] is host software: registered with
//!   [`topology::Run::observe`](crate::topology::Run::observe), it reads the
//!   shared store on every tick and fails the run at the first violation. The
//!   store is shared memory, not network, so no fault cuts the observer off.
//! - **After the run.** The other functions check what the run left in the
//!   [`Trace`]: the histories that a workload recorded, the rounds of a
//!   [`probe`](crate::probe), the owners that the observer saw, and what became
//!   of the store calls that met a fault.
//!
//! While shards move from one release to the next, [`upgrade`] judges every tick
//! and every message between the controllers and the nodes.

pub mod upgrade;

use std::{
    collections::{BTreeMap, BTreeSet},
    error::Error,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{anyhow, bail, ensure};
use tokeira_clock::Clock as _;
use tokeira_proto::enums::EventType;
use tokeira_storage::{BundleLease, CallFault, InMemoryStore, LeaseRepository as _};
use tokeira_types::ShardId;

use crate::{Event, Ownership, SimClock, Trace, elapsed, observe};

/// How often the observer reads the store: turmoil's default tick, so it
/// sees every state the store passes through between two steps' worth of
/// host activity.
const OBSERVE_EVERY: Duration = Duration::from_millis(1);

/// Check, on every tick, that no bundle has two owners at one epoch and that
/// no bundle's epoch goes backwards (`OneOwnerPerEpoch`,
/// `spec/tla/30_bundle_lease`).
///
/// It records each change of a bundle's owner in the trace, naming owners by
/// the host their endpoint names rather than by incarnation id, and each
/// owned lease whose expiry has passed, when the store grants leases for a
/// duration. It returns an error, which fails the run, at the first
/// violation.
pub async fn one_owner_per_epoch(
    store: InMemoryStore,
    trace: Arc<Mutex<Trace>>,
) -> Result<(), Box<dyn Error>> {
    let mut watch = LeaseWatch::new(&store);
    loop {
        watch.look(&store.list_bundle_leases().await?, &trace)?;
        tokio::time::sleep(OBSERVE_EVERY).await;
    }
}

/// What an observer has seen of the leases so far.
struct LeaseWatch {
    /// The owner first seen at each bundle and epoch. A relinquished lease
    /// keeps its epoch with no owner, which is not a second owner, so only
    /// owned rows are kept.
    owners: BTreeMap<(ShardId, u64), String>,
    latest: BTreeMap<ShardId, (u64, Option<String>)>,
    lapsed: BTreeSet<(ShardId, u64)>,
    /// Without a lease duration a lease never lapses, and the store reports
    /// the time of the read as every lease's expiry.
    leases_lapse: bool,
}

impl LeaseWatch {
    fn new(store: &InMemoryStore) -> Self {
        Self {
            owners: BTreeMap::new(),
            latest: BTreeMap::new(),
            lapsed: BTreeSet::new(),
            leases_lapse: store.bundle_lease_duration().is_some(),
        }
    }

    /// Compare `leases`, as they are now, with what was seen before.
    fn look(&mut self, leases: &[BundleLease], trace: &Mutex<Trace>) -> Result<(), String> {
        let now = SimClock.now();
        // The store lists leases in hash-map order, which differs between
        // runs; sorted, the trace records same-tick changes in one order.
        let mut leases: Vec<_> = leases.iter().collect();
        leases.sort_by_key(|lease| lease.bundle_id.0);
        for lease in leases {
            let bundle = lease.bundle_id;
            let owner = lease.owner_node_id.clone().filter(|_| !lease.is_free());
            let epoch = lease.epoch.0;
            if let Some((latest_epoch, _)) = self.latest.get(&bundle)
                && epoch < *latest_epoch
            {
                return Err(format!(
                    "bundle {} went back from epoch {latest_epoch} to epoch {epoch}",
                    bundle.0
                ));
            }
            if let Some(owner) = &owner {
                let first = self
                    .owners
                    .entry((bundle, epoch))
                    .or_insert_with(|| owner.clone());
                if first != owner {
                    return Err(format!(
                        "bundle {} has two owners at epoch {epoch}: {first} and {owner}",
                        bundle.0
                    ));
                }
            }
            if self.leases_lapse
                && owner.is_some()
                && lease.lease_until <= now
                && self.lapsed.insert((bundle, epoch))
            {
                observe(
                    trace,
                    format!("bundle {}'s lease at epoch {epoch} lapsed", bundle.0),
                );
            }
            let state = (epoch, owner);
            if self.latest.get(&bundle) != Some(&state) {
                let holder = match (&state.1, &lease.node_endpoint) {
                    (None, _) => "nobody".to_owned(),
                    (Some(_), Some(endpoint)) => endpoint
                        .split(':')
                        .next()
                        .unwrap_or(endpoint.as_str())
                        .to_owned(),
                    (Some(_), None) => "an owner with no endpoint".to_owned(),
                };
                observe(
                    trace,
                    format!("bundle {} at epoch {epoch} is owned by {holder}", bundle.0),
                );
                trace
                    .lock()
                    .expect("trace lock is never poisoned")
                    .owners
                    .push(Ownership {
                        at: elapsed(),
                        shard: bundle,
                        epoch,
                        host: state.1.is_some().then_some(holder),
                    });
                self.latest.insert(bundle, state);
            }
        }
        Ok(())
    }
}

/// From some moment at most `bound` after `since`, every shard is served until
/// the end of the run, whichever node is asked first. Returns the longest that
/// it took: the end of the first round from which no later one was refused,
/// counted from `since`, or zero when none was refused after `since`.
///
/// # Errors
///
/// When a shard took longer, was still refused at the end, or was never asked
/// about.
pub fn every_shard_is_served_within(
    trace: &Trace,
    nodes: &[&'static str],
    shards: u32,
    since: Duration,
    bound: Duration,
) -> anyhow::Result<Duration> {
    let mut longest = Duration::ZERO;
    for (first, shard) in nodes
        .iter()
        .flat_map(|first| (0..shards).map(move |shard| (*first, ShardId(shard))))
    {
        let asked = format!("shard {}, asked from {first} on,", shard.0);
        let rounds: Vec<_> = trace
            .rounds
            .iter()
            .filter(|round| (round.first, round.shard) == (first, shard))
            .collect();
        ensure!(!rounds.is_empty(), "{asked} was never asked about");
        let refused = rounds
            .iter()
            .rposition(|round| round.by.is_none() && round.ended >= since);
        let took = match refused {
            None => Duration::ZERO,
            Some(last) => {
                let served = rounds
                    .get(last + 1)
                    .ok_or_else(|| anyhow!("{asked} is still served by nobody at the end"))?;
                served.ended - since
            }
        };
        ensure!(
            took <= bound,
            "{asked} was served by nobody until {} ms after the fault, longer than {} ms",
            took.as_millis(),
            bound.as_millis()
        );
        longest = longest.max(took);
    }
    Ok(longest)
}

/// Every shard but the `excused` is served without a gap: once it has been, no
/// round for it is refused, and from `since` on it keeps the owner and the epoch
/// that it had, if it had an owner.
///
/// The leases say what the rounds can miss. A shard that changes hands within a
/// second may be served in every round, and has still been taken from an owner
/// that did nothing wrong.
pub fn no_other_shard_has_a_gap(
    trace: &Trace,
    excused: &BTreeSet<ShardId>,
    since: Duration,
) -> anyhow::Result<()> {
    let mut served = BTreeSet::new();
    for round in &trace.rounds {
        let asked = (round.first, round.shard);
        if excused.contains(&round.shard) {
            continue;
        }
        if round.by.is_some() {
            served.insert(asked);
        } else {
            ensure!(
                !served.contains(&asked),
                "shard {}, asked from {} on, was served and then by nobody at {} ms",
                round.shard.0,
                round.first,
                round.began.as_millis()
            );
        }
    }
    let mut owners: BTreeMap<ShardId, &Ownership> = BTreeMap::new();
    for ownership in &trace.owners {
        if ownership.at > since
            && !excused.contains(&ownership.shard)
            && let Some(before) = owners.get(&ownership.shard)
            && before.host.is_some()
        {
            bail!(
                "shard {} was {}'s at epoch {} and changed hands at {} ms",
                ownership.shard.0,
                before.host.as_deref().unwrap_or("nobody"),
                before.epoch,
                ownership.at.as_millis()
            );
        }
        owners.insert(ownership.shard, ownership);
    }
    Ok(())
}

/// The shards that `host` owned at some time from `since` on.
pub fn shards_of(trace: &Trace, host: &str, since: Duration) -> BTreeSet<ShardId> {
    let mut held = BTreeSet::new();
    let mut owned = BTreeSet::new();
    for ownership in &trace.owners {
        if ownership.at > since {
            owned.extend(held.iter().copied());
        }
        if ownership.host.as_deref() == Some(host) {
            held.insert(ownership.shard);
        } else {
            held.remove(&ownership.shard);
        }
    }
    owned.extend(held);
    owned
}

/// Whoever made a call that never answers has given it up at most `bound`
/// later. One that waits for ever does nothing else any more: a controller's
/// loop places no shard, and a node takes the one it is busy with never again.
pub fn no_caller_waits_for_ever(trace: &Trace, bound: Duration) -> anyhow::Result<()> {
    for fault in &trace.store_faults {
        if fault.news.given_up || !matches!(fault.news.fault, CallFault::Hang { .. }) {
            continue;
        }
        let given_up = trace.store_faults.iter().find(|later| {
            later.news.given_up
                && later.at >= fault.at
                && later.host == fault.host
                && (later.news.call, later.news.shard) == (fault.news.call, fault.news.shard)
        });
        let Some(given_up) = given_up else {
            bail!("{} still waits for its {}", fault.host, fault.news.call);
        };
        ensure!(
            given_up.at - fault.at <= bound,
            "{} waited {} ms for its {}",
            fault.host,
            (given_up.at - fault.at).as_millis(),
            fault.news.call
        );
    }
    Ok(())
}

/// `kind` appears exactly once in `history`.
pub fn exactly_once(history: &[Event], kind: EventType) -> anyhow::Result<()> {
    let count = history.iter().filter(|event| event.kind == kind).count();
    ensure!(
        count == 1,
        "expected one {} event, found {count}",
        kind.as_str_name()
    );
    Ok(())
}

/// The first `later` event was stamped at least `gap` after the first
/// `earlier` event.
pub fn at_least_apart(
    history: &[Event],
    earlier: EventType,
    later: EventType,
    gap: Duration,
) -> anyhow::Result<()> {
    let stamp = |kind: EventType| {
        history
            .iter()
            .find(|event| event.kind == kind)
            .map(|event| event.stamped_ms)
            .ok_or_else(|| anyhow!("the history has no {} event", kind.as_str_name()))
    };
    let (from, to) = (stamp(earlier)?, stamp(later)?);
    let gap_ms = i64::try_from(gap.as_millis()).expect("a gap fits an i64");
    ensure!(
        to - from >= gap_ms,
        "{} came {} ms after {}, sooner than {gap_ms} ms",
        later.as_str_name(),
        to - from,
        earlier.as_str_name()
    );
    Ok(())
}
