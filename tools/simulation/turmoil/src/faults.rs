//! What goes wrong in a run, and when.
//!
//! A [`Fault`] pairs an [`Action`] on turmoil's network, its hosts or one
//! host's store calls with a [`Trigger`]. [`topology::Run::drive`](crate::topology::Run::drive) checks
//! the triggers between simulation steps and applies each fault once, so a
//! fault lands at the same step on every run of one seed, and the trace
//! records it.
//!
//! A trigger on something the worker has seen beats one on a time: placement
//! and timing shift when the code changes, and a fault meant for "while the
//! activity is running" should still land there.
//!
//! [`Action::FailCall`] is applied in two parts. The schedule only plans it; it
//! hits when a host makes the call, which may be a while later or never. What
//! is to follow, the crash of the caller for instance, follows on the step
//! after the hit. A run whose planned fault never hits fails.
//!
//! [`random`] draws a whole schedule from a seed, for a run that asks what holds
//! whatever goes wrong.

mod random;

use std::{collections::BTreeMap, pin::pin, sync::Arc, time::Duration};

use tokeira_storage::{InMemoryStore, LeaseCall, LeaseFaultNews, PlannedFault};
use tokeira_types::ShardId;
use tokio::sync::Notify;
use turmoil::Sim;

pub(crate) use self::random::Draw;
pub use self::random::{Reach, random};
use crate::fleet::Fleet;

/// One fault: what happens, and when.
#[derive(Clone, Debug)]
pub struct Fault {
    trigger: Trigger,
    action: Action,
}

/// When a fault is applied.
#[derive(Clone, Debug)]
pub enum Trigger {
    /// At this much simulated time into the run. Zero is before any host has
    /// run.
    At(Duration),
    /// `delay` after the first step that contains `text` was recorded.
    Seen {
        /// Text a recorded step must contain.
        text: &'static str,
        /// How long after that step to wait.
        delay: Duration,
    },
    /// As [`Trigger::Seen`], but not later than if the step had come at `latest`
    /// into the run: for a schedule that other faults may keep from ever seeing
    /// it.
    SeenOrAt {
        /// Text a recorded step must contain.
        text: &'static str,
        /// When to stop waiting for that step.
        latest: Duration,
        /// How long after the step, or after `latest`, to wait.
        delay: Duration,
    },
    /// This long after the last fault with any other trigger was applied.
    Last(Duration),
}

/// What a fault does. Hosts are named as the topology names them.
#[derive(Clone, Debug)]
pub enum Action {
    /// Drop every message between two hosts, in both directions. A TCP
    /// segment dropped this way is lost, so an open connection between them
    /// stops making progress.
    Partition(&'static str, &'static str),
    /// Undo a [`Action::Partition`].
    Repair(&'static str, &'static str),
    /// Hold every message between two hosts, in both directions, until
    /// released. Nothing is lost: open connections resume where they were.
    Hold(&'static str, &'static str),
    /// Deliver what a [`Action::Hold`] held, and stop holding.
    Release(&'static str, &'static str),
    /// Cut a host off from every other one without closing a connection, as a
    /// machine that hangs or a cable that is pulled. The host works on, and it
    /// still reaches the store.
    Silence(&'static str),
    /// Undo a [`Action::Silence`]. Whatever was on its way arrives.
    Wake(&'static str),
    /// Stop a host. Whatever it kept in memory is gone, and its peers learn at
    /// once that its connections are closed, as from a machine whose process was
    /// killed.
    Crash(&'static str),
    /// Stop a host, and tell nobody: a machine without power.
    Lose(&'static str),
    /// Restart a host from scratch: a crash followed by a fresh start.
    Bounce(&'static str),
    /// Put a host that is gone, lost ones included, back into service.
    Replace(&'static str),
    /// Restart a host from scratch, with a controller address that leads
    /// somewhere else first than it would have.
    SwitchController(&'static str),
    /// Tell a node or a controller to end, as a platform does. It hands over
    /// what it holds, ends, and doesn't come back.
    Stop(&'static str),
    /// Let an operator drain the node on a host, and stop it once it says that
    /// this is safe.
    Drain(&'static str),
    /// Make a node's lease renewals wait, as if it couldn't reach the store,
    /// while the rest of its store calls and all of its network traffic go on.
    /// Its leases lapse unless it is resumed first.
    StallRenewals(&'static str),
    /// Let a node's stalled renewals go on, each as if it arrived now.
    ResumeRenewals(&'static str),
    /// Fail one store call that one of these hosts makes.
    FailCall {
        /// The hosts whose calls can meet the fault. More than one when it
        /// can't be known which of them will be offered a shard; it hits once
        /// all the same.
        hosts: &'static [&'static str],
        /// Which call, and how it fails.
        fault: PlannedFault,
        /// What follows the hit.
        then: Aftermath,
    },
    /// Plan a store fault that need not hit, or that lasts.
    Plan {
        /// The hosts whose calls can meet the fault.
        hosts: Vec<&'static str>,
        /// Which call, and how it fails.
        fault: PlannedFault,
    },
    /// Let no later call meet this fault.
    Lift(PlannedFault),
    /// Let a controller of the release before offer a shard to its node on this
    /// host. There is none in a run, but in a fleet one can run on for a while. A
    /// node that drains gets no offer.
    OfferStray(&'static str, ShardId),
    /// End everything that still goes wrong, and start hosts again so that the
    /// fleet can work: of each kind one, if none is left, or with `whole` every
    /// one that is gone.
    Heal {
        /// Whether every host that can be replaced is.
        whole: bool,
    },
}

/// What follows once a planned fault has hit a store call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Aftermath {
    /// Nothing. The caller deals with it alone.
    Nothing,
    /// The host that made the call crashes, which drops the call.
    CrashCaller,
    /// The host that made the call crashes and starts again.
    BounceCaller,
    /// The host that made the call is told to end.
    StopCaller,
    /// Another host crashes, while the caller waits for its answer.
    Crash(&'static str),
}

impl Fault {
    /// Apply `action` when `trigger` says.
    pub fn new(trigger: Trigger, action: Action) -> Self {
        Self { trigger, action }
    }

    /// Whether nothing goes wrong any more after it.
    pub(crate) fn heals(&self) -> bool {
        matches!(self.action, Action::Heal { .. })
    }

    /// Apply `action` at `time` into the run.
    pub fn at(time: Duration, action: Action) -> Self {
        Self::new(Trigger::At(time), action)
    }

    /// Apply `action` on the step after the first step containing `text` is
    /// recorded.
    pub fn when_seen(text: &'static str, action: Action) -> Self {
        Self::after_seen(text, Duration::ZERO, action)
    }

    /// Apply `action` `delay` after the first step containing `text` is
    /// recorded.
    pub fn after_seen(text: &'static str, delay: Duration, action: Action) -> Self {
        Self::new(Trigger::Seen { text, delay }, action)
    }
}

/// How a schedule reaches into the hosts, besides through turmoil. A clone
/// reaches the same ones.
#[derive(Clone, Debug, Default)]
pub(crate) struct Hosts {
    /// Each host's own handle on the topology's store.
    stores: BTreeMap<&'static str, InMemoryStore>,
    /// What tells a node to end.
    stops: BTreeMap<&'static str, Arc<Notify>>,
    /// What the schedule and the hosts tell each other.
    pub(crate) fleet: Fleet,
}

impl Hosts {
    /// Give `host` its own handle on `store`, so that a fault planned for it
    /// hits nobody else.
    pub(crate) fn add(&mut self, host: &'static str, store: &InMemoryStore) -> InMemoryStore {
        let store = store.clone().with_own_lease_faults();
        self.stores.insert(host, store.clone());
        self.fleet.add(host);
        store
    }

    /// What tells `host` to end. The host's software waits for it.
    pub(crate) fn stop_signal(&mut self, host: &'static str) -> Arc<Notify> {
        Arc::clone(self.stops.entry(host).or_default())
    }

    /// What has come of the planned store faults since this was last asked.
    pub(crate) fn store_fault_news(&self) -> Vec<(&'static str, LeaseFaultNews)> {
        self.stores
            .iter()
            .flat_map(|(host, store)| {
                store
                    .take_lease_fault_news()
                    .into_iter()
                    .map(|news| (*host, news))
            })
            .collect()
    }

    /// How many calls of each kind each host has made.
    pub(crate) fn store_calls(&self) -> BTreeMap<(&'static str, LeaseCall), usize> {
        self.stores
            .iter()
            .flat_map(|(host, store)| {
                let calls = LeaseCall::ALL.iter();
                calls.map(|&call| ((*host, call), store.lease_calls(call)))
            })
            .collect()
    }

    /// Tell `host` to end, unless it isn't running anyway.
    pub(crate) fn stop(&self, host: &'static str, now: Duration) {
        let stop = self
            .stops
            .get(host)
            .unwrap_or_else(|| panic!("the topology has no host {host} to stop"));
        if !self.fleet.is_down(host) {
            self.fleet.goes_down(host, now);
            stop.notify_one();
        }
    }

    fn store(&self, host: &str) -> &InMemoryStore {
        self.stores
            .get(host)
            .unwrap_or_else(|| panic!("the topology has no store handle for {host}"))
    }

    fn silence(&self, sim: &Sim<'_>, host: &'static str) {
        for other in self.fleet.silence(host, true, sim.elapsed()) {
            sim.hold(host, other);
        }
    }

    fn wake(&self, sim: &Sim<'_>, host: &'static str) {
        for other in self.fleet.silence(host, false, sim.elapsed()) {
            sim.release(host, other);
        }
    }

    fn crash(&self, sim: &mut Sim<'_>, host: &'static str) {
        self.fleet.goes_down(host, sim.elapsed());
        sim.crash(host);
    }

    fn start(&self, sim: &mut Sim<'_>, host: &'static str) {
        if let Some(stop) = self.stops.get(host) {
            // The host may have crashed before it saw that it was told to end.
            // Whoever starts there next wasn't told.
            pin!(stop.notified()).as_mut().enable();
        }
        self.fleet.starts(host, sim.elapsed());
        sim.bounce(host);
    }

    fn heal(&self, sim: &mut Sim<'_>, planned: &[PlannedFault], whole: bool) -> Vec<&'static str> {
        for host in self.fleet.silent() {
            self.wake(sim, host);
        }
        for fault in planned {
            fault.lift();
        }
        for store in self.stores.values() {
            store.resume_lease_renewals();
        }
        let started = self.fleet.missing(whole);
        for host in started.iter().copied() {
            self.start(sim, host);
        }
        self.fleet.calm(sim.elapsed());
        started
    }
}

impl Action {
    /// Do it, and say what was done.
    fn apply(&self, sim: &mut Sim<'_>, hosts: &Hosts, planned: &mut Vec<PlannedFault>) -> String {
        match self {
            Self::Partition(a, b) => sim.partition(*a, *b),
            Self::Repair(a, b) => sim.repair(*a, *b),
            Self::Hold(a, b) => sim.hold(*a, *b),
            Self::Release(a, b) => sim.release(*a, *b),
            Self::Silence(host) => hosts.silence(sim, host),
            Self::Wake(host) => hosts.wake(sim, host),
            Self::Crash(host) => hosts.crash(sim, host),
            Self::Lose(host) => {
                // First, so that nobody hears the connections close.
                hosts.silence(sim, host);
                hosts.crash(sim, host);
            }
            Self::Bounce(host) => hosts.start(sim, host),
            Self::Replace(host) => {
                hosts.wake(sim, host);
                hosts.start(sim, host);
            }
            Self::SwitchController(host) => {
                hosts.fleet.turn(host);
                hosts.start(sim, host);
            }
            Self::Stop(host) => hosts.stop(host, sim.elapsed()),
            Self::Drain(host) => hosts.fleet.drain(host),
            Self::StallRenewals(host) => hosts.store(host).stall_lease_renewals(),
            Self::ResumeRenewals(host) => hosts.store(host).resume_lease_renewals(),
            Self::FailCall {
                hosts: callers,
                fault,
                ..
            } => {
                planned.push(fault.clone());
                for host in *callers {
                    hosts.store(host).plan_lease_fault(fault.clone());
                }
            }
            Self::Plan {
                hosts: callers,
                fault,
            } => {
                planned.push(fault.clone());
                for host in callers {
                    hosts.store(host).plan_lease_fault(fault.clone());
                }
            }
            Self::Lift(fault) => fault.lift(),
            Self::OfferStray(host, shard) => hosts.fleet.offer_stray(host, *shard),
            Self::Heal { whole } => {
                let started = hosts.heal(sim, planned, *whole);
                return if started.is_empty() {
                    HEALED.to_owned()
                } else {
                    format!("{HEALED}, {} started again", started.join(" and "))
                };
            }
        }
        self.describe()
    }

    fn describe(&self) -> String {
        match self {
            Self::Partition(a, b) => format!("fault: partition {a} from {b}"),
            Self::Repair(a, b) => format!("fault: repair {a} to {b}"),
            Self::Hold(a, b) => format!("fault: hold traffic between {a} and {b}"),
            Self::Release(a, b) => format!("fault: release traffic between {a} and {b}"),
            Self::Silence(host) => format!("fault: cut {host} off"),
            Self::Wake(host) => format!("fault: let {host} reach the others again"),
            Self::Crash(host) => format!("fault: crash {host}"),
            Self::Lose(host) => format!("fault: lose {host} without a word"),
            Self::Bounce(host) => format!("fault: bounce {host}"),
            Self::Replace(host) => format!("fault: replace {host}"),
            Self::SwitchController(host) => {
                format!("fault: bounce {host}, which dials another controller first")
            }
            Self::Stop(host) => format!("fault: tell {host} to end"),
            Self::Drain(host) => format!("fault: drain {host}"),
            Self::StallRenewals(host) => format!("fault: stall {host}'s lease renewals"),
            Self::ResumeRenewals(host) => format!("fault: resume {host}'s lease renewals"),
            // Not "fault: ", which begins the line of the hit itself.
            Self::FailCall { hosts, fault, .. } => {
                format!("planned for {}: {fault}", hosts.join(" or "))
            }
            Self::Plan { hosts, fault } => format!("planned for {}: {fault}", hosts.join(" or ")),
            Self::Lift(fault) => format!("no longer planned: {fault}"),
            Self::OfferStray(host, shard) => {
                format!(
                    "fault: an older controller offers shard {} to {host}",
                    shard.0
                )
            }
            Self::Heal { .. } => HEALED.to_owned(),
        }
    }
}

/// How the step begins that records an [`Action::Heal`].
pub const HEALED: &str = "nothing goes wrong any more";

/// The faults of one run and how far each has got.
#[derive(Debug)]
pub(crate) struct Schedule {
    pending: Vec<Pending>,
    /// Steps before this index have been searched for `Seen` triggers.
    searched: usize,
    /// Every store fault that was planned, for [`Action::Heal`].
    planned: Vec<PlannedFault>,
    /// When a fault that isn't a [`Trigger::Last`] was last applied.
    applied_at: Duration,
}

#[derive(Debug)]
struct Pending {
    fault: Fault,
    /// When the trigger's text was first seen, for `Seen` triggers.
    seen_at: Option<Duration>,
    applied: bool,
    /// Whether what follows a [`Action::FailCall`]'s hit has happened.
    followed: bool,
}

impl Pending {
    fn is_last(&self) -> bool {
        matches!(self.fault.trigger, Trigger::Last(_))
    }
}

impl Schedule {
    pub(crate) fn new(faults: impl IntoIterator<Item = Fault>) -> Self {
        Self {
            pending: faults
                .into_iter()
                .map(|fault| Pending {
                    fault,
                    seen_at: None,
                    applied: false,
                    followed: false,
                })
                .collect(),
            searched: 0,
            planned: Vec::new(),
            applied_at: Duration::ZERO,
        }
    }

    /// Note the `Seen` triggers that `steps`, the trace so far, satisfies
    /// at `now`. Only steps recorded since the last call can newly satisfy
    /// one, so each step is searched once.
    pub(crate) fn notice(&mut self, now: Duration, steps: &[String]) {
        let new_steps = &steps[self.searched.min(steps.len())..];
        for pending in &mut self.pending {
            if let Trigger::Seen { text, .. } | Trigger::SeenOrAt { text, .. } =
                pending.fault.trigger
                && pending.seen_at.is_none()
                && new_steps.iter().any(|step| step.contains(text))
            {
                pending.seen_at = Some(now);
            }
        }
        self.searched = steps.len();
    }

    /// Apply every fault due at `now`, in schedule order, and return what
    /// each did, for the trace.
    ///
    /// The caller must not hold the trace's lock: crashing or bouncing a
    /// host runs host code, which records into the trace.
    pub(crate) fn apply_due(
        &mut self,
        sim: &mut Sim<'_>,
        hosts: &Hosts,
        now: Duration,
    ) -> Vec<String> {
        let mut applied = Vec::new();
        let mut before_last = self
            .pending
            .iter()
            .filter(|pending| !pending.applied && !pending.is_last())
            .count();
        for pending in self.pending.iter_mut().filter(|pending| !pending.applied) {
            let due_at = match pending.fault.trigger {
                Trigger::At(time) => Some(time),
                Trigger::Seen { delay, .. } => pending.seen_at.map(|seen| seen + delay),
                Trigger::SeenOrAt { latest, delay, .. } => {
                    Some(pending.seen_at.unwrap_or(latest) + delay)
                }
                Trigger::Last(delay) => (before_last == 0).then(|| self.applied_at + delay),
            };
            if due_at.is_some_and(|due_at| now >= due_at) {
                pending.applied = true;
                if !pending.is_last() {
                    before_last -= 1;
                    self.applied_at = now;
                }
                applied.push(pending.fault.action.apply(sim, hosts, &mut self.planned));
            }
        }
        applied
    }

    /// Do what is to follow `news`, a planned fault's hit on one of `host`'s
    /// calls, and return it for the trace. As for [`Schedule::apply_due`], the
    /// caller must not hold the trace's lock.
    pub(crate) fn follow(
        &mut self,
        sim: &mut Sim<'_>,
        hosts: &Hosts,
        host: &'static str,
        news: &LeaseFaultNews,
    ) -> Option<String> {
        let then = self.pending.iter_mut().find_map(|pending| {
            let Action::FailCall { fault, then, .. } = &pending.fault.action else {
                return None;
            };
            if pending.followed || !fault.was_hit_by(news) {
                return None;
            }
            pending.followed = true;
            Some(*then)
        })?;
        let action = match then {
            Aftermath::Nothing => return None,
            Aftermath::CrashCaller => Action::Crash(host),
            Aftermath::BounceCaller => Action::Bounce(host),
            Aftermath::StopCaller => Action::Stop(host),
            Aftermath::Crash(other) => Action::Crash(other),
        };
        Some(action.apply(sim, hosts, &mut self.planned))
    }

    /// A fault planned for a store call that has hit none, if there is one.
    pub(crate) fn never_hit(&self) -> Option<String> {
        self.pending.iter().find_map(|pending| {
            let Action::FailCall { fault, .. } = &pending.fault.action else {
                return None;
            };
            (!fault.has_hit()).then(|| {
                let planned = pending.fault.action.describe();
                if pending.applied {
                    planned
                } else {
                    format!("{planned} (its moment never came)")
                }
            })
        })
    }
}
