//! What must hold while shards move from the nodes of one release to those of
//! the next.
//!
//! The `Journal` sits where the messages pass. It hears every message on every
//! membership stream at the controller that the stream leads to, and it sees
//! what each controller reads from the store. The rules about who is asked and
//! who is offered what are judged there, from the messages and from what the
//! sender could know, and not from what the store holds afterwards: a wrong
//! request often does no harm that shows.
//!
//! `shards_move_one_way` is the observer's part: it reads the store on every
//! tick for the rules about leases, and fails the run at the first rule that
//! either of them saw broken.
//!
//! The rules, in the order in which they are judged:
//!
//! - a shard's data version and its epoch never fall;
//! - no node of the release before owns a marked shard, and none of its writes
//!   to one is accepted;
//! - no new node has more than ten shards that it was offered or takes;
//! - nobody is asked for a shard while one has been free for more than 2 seconds
//!   or is failing, nor when no node has a place for it;
//! - no node is offered a shard within 30 seconds of failing it while another
//!   one has a place and hasn't failed it;
//! - no node of the release before is offered a shard once one is marked, and
//!   none of the new ones before the migrations are recorded, while a node of
//!   the release before is live;
//! - a node that says that it is safe to stop it owns no shard;
//! - a node that names its failed takes keeps its stream unless something was
//!   done to it or to the controller, and a node of 0.9.1 never gives up
//!   connecting;
//! - a node that names its takes says what has become of an offer that an older
//!   controller made it, or that it is still at it, and such a controller asks
//!   nobody for a shard;
//! - the end of the upgrade isn't recorded while a node of the release before
//!   runs.
//!
//! The rules hold for every pair of releases. What differs is which old nodes
//! name their takes, and `Releases::old_nodes_name_their_takes` says so: a node
//! of 0.9.1 tells nobody how a take ended, and ends its stream over one that
//! fails. A node of this release does as a new one, also when it is the old node
//! of the next upgrade.
//!
//! No rule limits what an old node is offered before the move. The controllers
//! hand it shards as 0.9.1's do, which count no places. How many it takes at once
//! is up to the node.
//!
//! The rules about who is asked and offered what are for controllers of the new
//! release. One of the release before can run beside them in the upgrade to the
//! next release. It doesn't know of that upgrade, so it may offer an old node any
//! shard that is free, and the node has to leave a marked one alone. It has no
//! reason to ask for a shard.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    error::Error,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use time::OffsetDateTime;
use tokeira_clock::Clock as _;
use tokeira_proto::connect::tokeira::internal::controller::v1::{
    ControllerDirective, NodeDrainState, RuntimeMembershipRequest, TakeResult,
    controller_directive::Directive, runtime_membership_request::Request,
};
use tokeira_storage::{
    BundleLease, ControlRepository as _, InMemoryStore, LastTake, LeaseRepository as _, UpgradeRows,
};
use tokeira_types::{IncarnationId, SHARDS_RECOVERED_AT_ONCE, ShardId, data_version::DataVersion};

use super::LeaseWatch;
use crate::{
    SimClock, Trace, elapsed,
    fleet::Fleet,
    observe,
    releases::{Releases, runs_as},
    topology::upgrade::OLD_NODES,
};

/// What the observer records of a shard that has a mark for the first time.
pub const MOVED: &str = "is marked at epoch";
/// What is recorded of a node when an offer leaves it no place.
pub const FULL: &str = "has as many shards to recover as it may";
/// What is recorded of an old node that doesn't take what an older controller
/// offers it.
pub const REFUSES: &str = "refuses";

/// How long a node that failed a shard is passed over while another has a place.
const AVOID_FOR: time::Duration = time::Duration::seconds(30);
/// A shard that is free for longer keeps the controllers from asking for more.
const FREE_FOR: Duration = Duration::from_secs(2);
/// How old a node's report may be for its places to count.
const CAPACITY_FOR: time::Duration = time::Duration::seconds(10);
/// How long a node counts as live after it was last heard.
const LIVE_FOR: time::Duration = time::Duration::seconds(30);
/// How long an offer may take from the read that it was planned on to its
/// message: a controller gives up the write between the two after this long.
const PLANNED_WITHIN: Duration = Duration::from_millis(2_500);
/// How long after an offer a node's heartbeats may say nothing of it. They come
/// every five seconds.
const ANSWERED_WITHIN: Duration = Duration::from_secs(30);
/// How often the observer looks whether the end of the upgrade is recorded.
const LOOK_FOR_THE_END_EVERY: Duration = Duration::from_secs(1);

/// What passes between controllers and nodes, and which rule it broke first.
///
/// A clone writes the same journal.
#[derive(Clone, Debug)]
pub(crate) struct Journal {
    state: Arc<Mutex<State>>,
    trace: Arc<Mutex<Trace>>,
    fleet: Fleet,
    shards: u32,
    lease: Duration,
    releases: Releases,
}

#[derive(Debug, Default)]
struct State {
    /// By the text of the node's id, as leases name owners.
    nodes: BTreeMap<String, Node>,
    streams: BTreeMap<u64, Stream>,
    opened: u64,
    /// The controllers that are of the release before now.
    older: BTreeSet<&'static str>,
    reads: BTreeMap<&'static str, Reads>,
    /// The first rule that was broken, and how.
    broken: Option<String>,
}

#[derive(Clone, Debug)]
struct Node {
    host: String,
    /// Whether it is of the release before.
    old: bool,
    /// Whether it has said that it is safe to stop it.
    safe: bool,
}

#[derive(Debug)]
struct Stream {
    controller: &'static str,
    /// The node at the other end, once it has registered.
    node: Option<String>,
    /// Shards that the node was offered here or takes, and hasn't named the
    /// outcome of.
    owed: BTreeSet<ShardId>,
    /// Shards that an older controller has offered the node, with the time of the
    /// first offer that no heartbeat has said anything of.
    older_offers: BTreeMap<ShardId, Duration>,
}

/// What one controller has read from the store.
#[derive(Debug, Default)]
struct Reads {
    recent: VecDeque<Read>,
    /// Since when each shard has been free in every read.
    free_since: BTreeMap<ShardId, Duration>,
    /// Since when each lease has stood as it is.
    unchanged_since: BTreeMap<ShardId, (BundleLease, Duration)>,
}

/// What a controller could conclude from one read.
#[derive(Clone, Debug, Default)]
struct Read {
    at: Duration,
    /// Why no old node may be asked for a shard, if one reason is there.
    held_up: Option<String>,
    /// How many shards may be asked for: the places of the nodes that were heard
    /// lately. One that has recovered nothing yet has a single place.
    places: usize,
    /// The other places of the nodes that have recovered nothing yet. A shard
    /// that is free anyway may go there, because it loses nothing by the try.
    ///
    /// None while every node with a place is still at its first try. A free shard
    /// goes to the node with the fewest shards, which is one with all its places
    /// free then, so it takes the place of a shard that could be asked for.
    untried: usize,
    /// Free shards that no node was offered. They need a place first.
    unplaced: usize,
    free: usize,
    /// How many shards the controller has asked for since.
    asked: usize,
    marked: bool,
    recorded: bool,
    old_node_live: bool,
    /// Who failed which shard in the last thirty seconds.
    failed: BTreeSet<(ShardId, String)>,
    /// Each new node's places and the offers that it hasn't answered.
    new_nodes: BTreeMap<String, (usize, BTreeSet<ShardId>)>,
}

impl Journal {
    pub(crate) fn new(
        trace: Arc<Mutex<Trace>>,
        fleet: Fleet,
        shards: u32,
        lease: Duration,
        releases: Releases,
    ) -> Self {
        Self {
            state: Arc::default(),
            trace,
            fleet,
            shards,
            lease,
            releases,
        }
    }

    /// A node of the release before starts on `host`. A controller hears of it
    /// later, or never, and it may own shards all the same.
    pub(crate) fn old_node_starts(&self, node: IncarnationId, host: &str) {
        self.lock().nodes.insert(
            node.to_string(),
            Node {
                host: host.to_owned(),
                old: true,
                safe: false,
            },
        );
    }

    /// A membership stream was opened at `controller`. Returns its number.
    pub(crate) fn opened(&self, controller: &'static str) -> u64 {
        let mut state = self.lock();
        state.opened += 1;
        let stream = state.opened;
        state.streams.insert(
            stream,
            Stream {
                controller,
                node: None,
                owed: BTreeSet::new(),
                older_offers: BTreeMap::new(),
            },
        );
        stream
    }

    /// The shards that a controller of the release before now offers the node on
    /// `stream`, which is sent them there. None to a new node.
    pub(crate) fn older_offers(&self, stream: u64) -> Vec<ShardId> {
        let mut state = self.lock();
        let State { nodes, streams, .. } = &mut *state;
        let Some(stream) = streams.get_mut(&stream) else {
            return Vec::new();
        };
        let Some(node) = stream.node.as_ref().and_then(|id| nodes.get(id)) else {
            return Vec::new();
        };
        let Some(host) = OLD_NODES.into_iter().find(|host| *host == node.host) else {
            return Vec::new();
        };
        let offered = self.fleet.take_strays(host);
        for shard in &offered {
            stream.older_offers.entry(*shard).or_insert_with(elapsed);
        }
        offered
    }

    /// The controller is about to hear `request` on `stream`.
    pub(crate) fn heard(&self, stream: u64, request: &RuntimeMembershipRequest) {
        let mut state = self.lock();
        let State { nodes, streams, .. } = &mut *state;
        let Some(stream) = streams.get_mut(&stream) else {
            return;
        };
        match &request.request {
            Some(Request::Registration(registration)) => {
                let old = registration.data_version < self.releases.new.0;
                let node = nodes
                    .entry(registration.node_id.clone())
                    .or_insert_with(|| Node {
                        host: registration.host.clone(),
                        old,
                        safe: false,
                    });
                stream.node = Some(registration.node_id.clone());
                let line = format!("{} registers at {}", node.host, stream.controller);
                drop(state);
                observe(&self.trace, line);
            }
            Some(Request::Heartbeat(heartbeat)) => {
                let Some(node) = stream.node.as_ref().and_then(|id| nodes.get_mut(id)) else {
                    return;
                };
                let mut lines = Vec::new();
                for outcome in &heartbeat.take_outcomes {
                    let shard = ShardId(outcome.bundle_id);
                    stream.owed.remove(&shard);
                    if stream.older_offers.remove(&shard).is_some() {
                        let ended = match outcome.result.as_known() {
                            Some(TakeResult::TAKE_RESULT_SERVES) => "serves",
                            Some(TakeResult::TAKE_RESULT_REFUSED) => REFUSES,
                            _ => "can't serve",
                        };
                        lines.push(format!(
                            "{} {ended} shard {}, which an older controller offered",
                            node.host, shard.0
                        ));
                    }
                }
                // After the outcomes: a node can name how one take ended and
                // that another of the same shard has begun.
                stream
                    .owed
                    .extend(heartbeat.taking_bundles.iter().copied().map(ShardId));
                let now = elapsed();
                let explained = self.fleet.explains(stream.controller, now)
                    || self.fleet.explains(&node.host, now);
                let unanswered = stream.older_offers.iter().find(|(shard, at)| {
                    !explained
                        && now - **at > ANSWERED_WITHIN
                        && !heartbeat.taking_bundles.contains(&shard.0)
                });
                let broken = unanswered.map(|(shard, _)| {
                    format!(
                        "{} says nothing of shard {}, which an older controller offered it",
                        node.host, shard.0
                    )
                });
                if heartbeat.drain_state == NodeDrainState::NODE_DRAIN_STATE_SAFE_TO_TERMINATE
                    && !node.safe
                {
                    node.safe = true;
                    lines.push(format!("{} says that it is safe to stop it", node.host));
                }
                drop(state);
                for line in lines {
                    observe(&self.trace, line);
                }
                if let Some(how) = broken {
                    self.wrong(how);
                }
            }
            None => {}
        }
    }

    /// The controller sends `directive` on `stream`.
    pub(crate) fn sent(&self, stream: u64, directive: &ControllerDirective) {
        let Some(Directive::DesiredPlacement(placement)) = &directive.directive else {
            return;
        };
        let shards = |ids: &[u32]| ids.iter().copied().map(ShardId).collect::<Vec<_>>();
        let offered = shards(&placement.acquire_bundles);
        let asked = shards(&placement.relinquish_bundles);
        if offered.is_empty() && asked.is_empty() {
            return;
        }
        let mut state = self.lock();
        let State {
            nodes,
            streams,
            older,
            reads,
            ..
        } = &mut *state;
        let Some(stream) = streams.get_mut(&stream) else {
            return;
        };
        let Some((id, node)) = stream
            .node
            .as_ref()
            .and_then(|id| Some((id.clone(), nodes.get(id)?.clone())))
        else {
            return;
        };
        let who = format!("{} and {}", stream.controller, node.host);
        let mut broken = None;
        let mut lines = Vec::new();
        if older.contains(stream.controller) {
            for shard in &offered {
                stream.older_offers.entry(*shard).or_insert_with(elapsed);
            }
            if !asked.is_empty() {
                broken = Some(format!(
                    "a controller of the release before asked for {}",
                    list(&asked)
                ));
            }
            let line = format!(
                "{}, still of the release before, offers {} {}",
                stream.controller,
                node.host,
                list(&offered)
            );
            drop(state);
            observe(&self.trace, line);
            if let Some(how) = broken {
                self.wrong(format!("{who}: {how}"));
            }
            return;
        }
        let Some(reads) = reads.get_mut(stream.controller) else {
            return;
        };
        if !asked.is_empty() {
            lines.push(format!(
                "{} asks {} for {}",
                stream.controller,
                node.host,
                list(&asked)
            ));
            broken = broken.or(reads.asks_wrongly(asked.len()));
        }
        if !offered.is_empty() {
            lines.push(format!(
                "{} offers {} {}",
                stream.controller,
                node.host,
                list(&offered)
            ));
            broken = broken.or(reads.offers_wrongly(&id, node.old, &offered));
            if !node.old {
                stream.owed.extend(offered);
                let most = SHARDS_RECOVERED_AT_ONCE.get();
                match stream.owed.len() {
                    owed if owed > most => {
                        broken = broken.or(Some(format!(
                            "it was offered or takes {owed} shards at once, more than {most}"
                        )));
                    }
                    owed if owed == most => lines.push(format!("{} {FULL}", node.host)),
                    _ => {}
                }
            }
        }
        drop(state);
        for line in lines {
            observe(&self.trace, line);
        }
        if let Some(how) = broken {
            self.wrong(format!("{who}: {how}"));
        }
    }

    /// `stream` is over, whoever ended it.
    pub(crate) fn closed(&self, stream: u64) {
        let ended = {
            let mut state = self.lock();
            let Some(stream) = state.streams.remove(&stream) else {
                return;
            };
            stream
                .node
                .and_then(|id| state.nodes.get(&id).cloned())
                .map(|node| (stream.controller, node))
        };
        let Some((controller, node)) = ended else {
            return;
        };
        observe(
            &self.trace,
            format!("the stream of {} at {controller} is over", node.host),
        );
        let now = elapsed();
        if (!node.old || self.releases.old_nodes_name_their_takes())
            && !self.fleet.explains(controller, now)
            && !self.fleet.explains(&node.host, now)
        {
            self.wrong(format!(
                "the stream of {} at {controller} ended, and nothing was done to either",
                node.host
            ));
        }
    }

    /// `controller` has read `rows` from the store.
    pub(crate) fn read(&self, controller: &'static str, rows: &UpgradeRows) {
        let mut state = self.lock();
        state.reads.entry(controller).or_default().add(
            rows,
            elapsed(),
            self.shards,
            self.lease,
            self.releases.new,
        );
    }

    /// `controller` starts with data version `version`, and knows nothing that an
    /// earlier one there knew.
    pub(crate) fn controller_starts(&self, controller: &'static str, version: DataVersion) {
        let mut state = self.lock();
        state.reads.remove(controller);
        state.older.remove(controller);
        if version < self.releases.new {
            state.older.insert(controller);
            drop(state);
            observe(
                &self.trace,
                format!("{controller} is of the release before"),
            );
        }
    }

    /// A rule was broken, as `how` says.
    pub(crate) fn wrong(&self, how: String) {
        let mut state = self.lock();
        if state.broken.is_none() {
            state.broken = Some(how);
        }
    }

    /// Why the owner of `lease` may not have it, if it may not.
    fn wrong_owner(&self, lease: &BundleLease, now: OffsetDateTime) -> Option<String> {
        if lease.is_free() {
            return None;
        }
        let state = self.lock();
        let node = state.nodes.get(lease.owner_node_id.as_ref()?)?;
        if node.old && lease.data_version >= self.releases.new {
            return Some(format!(
                "{}, a node of the release before, owns shard {}, which is marked",
                node.host, lease.bundle_id.0
            ));
        }
        (node.safe && lease.lease_until > now).then(|| {
            format!(
                "{} says that it is safe to stop it and owns shard {}",
                node.host, lease.bundle_id.0
            )
        })
    }

    /// The first rule that was broken.
    pub(crate) fn broken(&self) -> Option<String> {
        self.lock().broken.clone()
    }

    /// The host of the node that `owner` names, and whether it is of the release
    /// before.
    pub(crate) fn owner(&self, owner: &str) -> Option<(String, bool)> {
        self.lock()
            .nodes
            .get(owner)
            .map(|node| (node.host.clone(), node.old))
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Reads {
    fn add(
        &mut self,
        rows: &UpgradeRows,
        now: Duration,
        shards: u32,
        lease_duration: Duration,
        new: DataVersion,
    ) {
        let leases: BTreeMap<_, _> = rows
            .leases
            .iter()
            .filter(|lease| lease.bundle_id.0 < shards)
            .map(|lease| (lease.bundle_id, lease))
            .collect();
        self.unchanged_since
            .retain(|shard, (seen, _)| leases.get(shard).is_some_and(|lease| *seen == **lease));
        let mut free = BTreeSet::new();
        for shard in (0..shards).map(ShardId) {
            // Nobody but a node that renews can tell a lease that lapses from one
            // that doesn't, so a controller watches whether the row changes.
            let is_free = leases.get(&shard).is_none_or(|lease| {
                let (_, since) = self
                    .unchanged_since
                    .entry(shard)
                    .or_insert_with(|| ((*lease).clone(), now));
                lease.is_free() || now - *since >= lease_duration
            });
            if is_free {
                free.insert(shard);
            }
        }
        self.free_since.retain(|shard, _| free.contains(shard));
        for shard in &free {
            self.free_since.entry(*shard).or_insert(now);
        }

        let with_an_old_owner = |shard: &ShardId| {
            leases.get(shard).is_some_and(|lease| {
                lease.data_version < new && !lease.is_free() && lease.lease_until > rows.now
            })
        };
        let failing = rows
            .failures
            .iter()
            .map(|failure| failure.shard)
            .find(|shard| !with_an_old_owner(shard));
        let waiting = self
            .free_since
            .iter()
            .find(|(_, since)| now - **since > FREE_FOR);
        let held_up = failing
            .map(|shard| format!("shard {} is failing", shard.0))
            .or(waiting.map(|(shard, since)| {
                format!(
                    "shard {} has been free for {} ms",
                    shard.0,
                    (now - *since).as_millis()
                )
            }));

        let mut read = Read {
            at: now,
            held_up,
            free: free.len(),
            marked: leases.values().any(|lease| lease.data_version >= new),
            recorded: rows.recorded,
            failed: rows
                .failures
                .iter()
                .filter(|failure| failure.failed_at > rows.now - AVOID_FOR)
                .map(|failure| (failure.shard, failure.node_id.to_string()))
                .collect(),
            ..Read::default()
        };
        let mut offered = BTreeSet::new();
        let mut one_has_tried = false;
        for row in &rows.sightings {
            offered.extend(row.offers.iter().copied());
            if row.data_version < new {
                read.old_node_live |= row.heard_at >= rows.now - LIVE_FOR;
            } else if row.heard_at >= rows.now - CAPACITY_FOR {
                let places = row.places_free as usize;
                // One that hasn't shown that it can recover a shard gets one
                // alone first.
                let to_ask_for = match row.last_take {
                    LastTake::None if places == SHARDS_RECOVERED_AT_ONCE.get() => 1,
                    LastTake::None => 0,
                    LastTake::Served | LastTake::Failed => places,
                };
                one_has_tried |= places > 0 && row.last_take != LastTake::None;
                read.places += to_ask_for;
                read.untried += places - to_ask_for;
                read.new_nodes.insert(
                    row.node_id.to_string(),
                    (places, row.offers.iter().copied().collect()),
                );
            }
        }
        if !one_has_tried {
            read.untried = 0;
        }
        read.unplaced = free.difference(&offered).count();
        self.recent.push_back(read);
        while self.recent.len() > 2
            && self
                .recent
                .front()
                .is_some_and(|read| now - read.at > PLANNED_WITHIN)
        {
            self.recent.pop_front();
        }
    }

    /// Why nobody may be asked for `count` shards now. A read may have ended
    /// between the plan and the message, so the one before counts as well.
    fn asks_wrongly(&mut self, count: usize) -> Option<String> {
        let latest = self.recent.back_mut()?;
        latest.asked += count;
        let mut why = None;
        for read in self.recent.iter().rev().take(2) {
            let needed = read.asked.max(count) + read.unplaced.saturating_sub(read.untried);
            why = if let Some(reason) = &read.held_up {
                Some(format!("asked for {count} shards while {reason}"))
            } else if needed > read.places {
                Some(format!(
                    "asked for {count} shards while {needed} need a place and {} have one",
                    read.places
                ))
            } else {
                return None;
            };
        }
        why
    }

    /// Why `node` may not be offered `shards` now, going by every read that the
    /// offer can have been planned on.
    fn offers_wrongly(&self, node: &str, old: bool, shards: &[ShardId]) -> Option<String> {
        let latest = self.recent.back()?;
        if old {
            return self.recent.iter().all(|read| read.marked).then(|| {
                "a node of the release before was offered a shard after a mark".to_owned()
            });
        }
        if !latest.marked && !latest.recorded && latest.old_node_live {
            return Some("offered a shard before the move began".to_owned());
        }
        shards.iter().find_map(|shard| {
            self.recent
                .iter()
                .map(|read| read.better_than(node, *shard))
                .reduce(|before, now| before.and(now))
                .flatten()
                .map(|other| {
                    format!(
                        "offered shard {} again, which it failed less than 30 s ago, while {other} \
                         has a place and hasn't",
                        shard.0
                    )
                })
        })
    }
}

impl Read {
    /// Another node that `shard` should have been offered to, if `node` has
    /// failed it lately.
    fn better_than(&self, node: &str, shard: ShardId) -> Option<String> {
        let failed = |node: &str| self.failed.contains(&(shard, node.to_owned()));
        if !failed(node) {
            return None;
        }
        self.new_nodes
            .iter()
            .find(|(other, (places, offers))| {
                other.as_str() != node
                    // Enough for every shard that is free, so that no other one
                    // can have come first.
                    && *places >= self.free
                    && *places > 0
                    && !offers.contains(&shard)
                    && !failed(other)
            })
            .map(|(other, _)| other.clone())
    }
}

fn list(shards: &[ShardId]) -> String {
    let ids: Vec<_> = shards.iter().map(|shard| shard.0.to_string()).collect();
    format!("shard {}", ids.join(", "))
}

/// Check on every tick what the store shows of the rules in the module's docs,
/// and end the run at the first one that is broken, in the store or in a
/// message.
///
/// It records in the trace each change of an owner, each mark, and the end of
/// the upgrade.
pub(crate) async fn shards_move_one_way(
    store: InMemoryStore,
    journal: Journal,
    every: Duration,
) -> Result<(), Box<dyn Error>> {
    runs_as(journal.releases.new);
    let trace = Arc::clone(&journal.trace);
    let mut watch = LeaseWatch::new(&store);
    let mut versions: BTreeMap<ShardId, DataVersion> = BTreeMap::new();
    let mut finished = false;
    let mut look_at = Duration::ZERO;
    loop {
        let mut leases = store.list_bundle_leases().await?;
        watch.look(&leases, &trace)?;
        let now = SimClock.now();
        // In one order on every run, for the trace.
        leases.sort_by_key(|lease| lease.bundle_id);
        for lease in &leases {
            let shard = lease.bundle_id;
            let before = versions
                .insert(shard, lease.data_version)
                .unwrap_or_default();
            if lease.data_version < before {
                return Err(format!(
                    "shard {} went back from data version {} to {}",
                    shard.0, before.0, lease.data_version.0
                )
                .into());
            }
            let new = journal.releases.new;
            if lease.data_version >= new && before < new {
                observe(
                    &trace,
                    format!("shard {} {MOVED} {}", shard.0, lease.epoch.0),
                );
            }
            if let Some(owner) = journal.wrong_owner(lease, now) {
                return Err(owner.into());
            }
        }
        if let Some(broken) = journal.broken() {
            return Err(broken.into());
        }
        if !finished && elapsed() >= look_at {
            look_at = elapsed() + LOOK_FOR_THE_END_EVERY;
            finished = store.upgrade_rows().await?.finished;
            if finished {
                observe(&trace, "the end of the upgrade is recorded");
                let runs = |host: &&'static str| !journal.fleet.is_down(host);
                if let Some(host) = OLD_NODES.into_iter().find(runs) {
                    return Err(format!("the upgrade ended while {host} still ran").into());
                }
            }
        }
        tokio::time::sleep(every).await;
    }
}

#[cfg(test)]
mod tests {
    use tokeira_storage::SightingRow;

    use super::*;

    const NEW: DataVersion = DataVersion(1);

    /// The most shards that may be asked for when three nodes have all their
    /// places, one for each of `last_takes`, and `free` shards belong to nobody.
    fn may_be_asked_for(last_takes: [LastTake; 3], free: u32) -> usize {
        let now = OffsetDateTime::from(crate::epoch());
        let sightings = last_takes
            .into_iter()
            .zip(1..)
            .map(|(last_take, id)| SightingRow {
                node_id: IncarnationId(uuid::Uuid::from_u128(id)),
                data_version: NEW,
                stream: 1,
                stream_open: true,
                endpoint: String::new(),
                places_free: 10,
                offers: Vec::new(),
                last_take,
                heard_since: now,
                heard_at: now,
            })
            .collect();
        let rows = UpgradeRows {
            now,
            prepared: true,
            recorded: true,
            leases: Vec::new(),
            sightings,
            failures: Vec::new(),
            claim: None,
            finished: false,
        };
        (1..=30)
            .take_while(|&count| {
                let mut reads = Reads::default();
                reads.add(&rows, Duration::ZERO, free, Duration::from_secs(30), NEW);
                reads.asks_wrongly(count).is_none()
            })
            .count()
    }

    #[test]
    fn a_free_shard_takes_the_place_of_one_to_ask_for() {
        let at_their_first_try = [LastTake::None; 3];
        let allowed = [0, 1, 2, 3, 4].map(|free| may_be_asked_for(at_their_first_try, free));
        assert_eq!(allowed, [3, 2, 1, 0, 0]);
    }

    // The free ones may go to the places of the others that nobody is asked for.
    #[test]
    fn a_node_that_has_recovered_a_shard_leaves_the_others_for_free_ones() {
        let one_has_served = [LastTake::Served, LastTake::None, LastTake::None];
        let allowed = [0, 18, 19].map(|free| may_be_asked_for(one_has_served, free));
        assert_eq!(allowed, [12, 12, 11]);
    }
}
