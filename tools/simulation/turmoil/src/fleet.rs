//! What a run knows of its hosts besides what turmoil knows.
//!
//! The schedule writes here what it has done to a host, and the hosts' software
//! reads it: which controller to dial first, which shard an older controller has
//! offered, which node an operator drains. The checks read it to tell an end
//! that a fault explains from one that nothing does.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use tokeira_types::{IncarnationId, ShardId};

/// How long after something was done to a host its connections may still end
/// because of it: a ping every 5 seconds, 10 more until its answer is missed,
/// and as much again for a connection that was being opened meanwhile.
const EXPLAINS_FOR: Duration = Duration::from_secs(30);

/// The hosts of one run. A clone is the same fleet.
///
/// No method holds the lock while it runs a host's code, because that code may
/// ask the fleet something as it ends.
#[derive(Clone, Debug, Default)]
pub(crate) struct Fleet(Arc<Mutex<State>>);

#[derive(Debug, Default)]
struct State {
    hosts: BTreeMap<&'static str, Host>,
    /// Hosts that stand in for each other: of each group one has to run for the
    /// fleet to work.
    groups: Vec<&'static [&'static str]>,
    /// When the schedule had nothing left to do.
    calm_since: Option<Duration>,
}

#[derive(Debug, Default)]
struct Host {
    /// Cut off from every other host, with its connections open.
    silent: bool,
    /// Crashed, or told to end.
    down: bool,
    /// An operator is draining the node that runs here.
    draining: bool,
    /// The node that was started here last.
    node: Option<IncarnationId>,
    /// The controllers that the host's address leads to, in the order in which a
    /// connection reaches them. None for a host that isn't a node.
    controllers: Vec<&'static str>,
    /// Shards that a controller of the earlier release has offered to the node.
    strays: Vec<ShardId>,
    /// When something was last done to the host.
    touched: Option<Duration>,
}

impl Fleet {
    /// Make `host` known, so that it can be cut off from the others.
    pub(crate) fn add(&self, host: &'static str) {
        self.lock().hosts.entry(host).or_default();
    }

    /// Make `hosts` a group of which one at least has to run.
    pub(crate) fn add_group(&self, hosts: &'static [&'static str]) {
        self.lock().groups.push(hosts);
    }

    /// Let the controller address of `host` lead to `controllers`, one after the
    /// other.
    pub(crate) fn lead_to(&self, host: &'static str, controllers: &[&'static str]) {
        self.with(host, |host| host.controllers = controllers.to_vec());
    }

    /// The controller that a connection of `host` reaches that has been dialed
    /// `before` times. Each time it is another one, as behind a load balancer.
    pub(crate) fn controller(&self, host: &'static str, before: usize) -> Option<&'static str> {
        self.with(host, |host| {
            let next = before.checked_rem(host.controllers.len())?;
            host.controllers.get(next).copied()
        })
    }

    /// Let the connections that `host` opens from now on begin with another
    /// controller.
    pub(crate) fn turn(&self, host: &'static str) {
        self.with(host, |host| {
            if !host.controllers.is_empty() {
                host.controllers.rotate_left(1);
            }
        });
    }

    /// The software of `host` has started as `node`.
    pub(crate) fn runs(&self, host: &'static str, node: IncarnationId) {
        self.with(host, |host| host.node = Some(node));
    }

    /// `host` is about to start, and whoever ran there before is gone.
    pub(crate) fn starts(&self, host: &'static str, now: Duration) {
        self.with(host, |host| {
            host.down = false;
            host.draining = false;
            host.node = None;
            host.strays.clear();
            host.touched = Some(now);
        });
    }

    pub(crate) fn goes_down(&self, host: &'static str, now: Duration) {
        self.with(host, |host| {
            host.down = true;
            host.touched = Some(now);
        });
    }

    /// Whether `host` crashed or was told to end, and hasn't started since.
    pub(crate) fn is_down(&self, host: &'static str) -> bool {
        self.with(host, |host| host.down)
    }

    /// A store call of `host` met a fault. A controller ends a node's stream over
    /// one: what it knows of the node isn't in the store. A node never does.
    pub(crate) fn store_failed(&self, host: &'static str, now: Duration) {
        self.with(host, |host| {
            if host.controllers.is_empty() {
                host.touched = Some(now);
            }
        });
    }

    pub(crate) fn drain(&self, host: &'static str) {
        self.with(host, |host| host.draining = true);
    }

    /// The nodes that an operator is to drain, with their hosts.
    pub(crate) fn drains(&self) -> Vec<(&'static str, IncarnationId)> {
        self.lock()
            .hosts
            .iter()
            .filter(|(_, host)| host.draining && !host.down)
            .filter_map(|(name, host)| Some((*name, host.node?)))
            .collect()
    }

    pub(crate) fn offer_stray(&self, host: &'static str, shard: ShardId) {
        self.with(host, |host| host.strays.push(shard));
    }

    /// The offers of an earlier release's controller that the node on `host`
    /// hasn't seen yet. That controller hears in the node's heartbeats that it
    /// drains, so a draining one gets none.
    pub(crate) fn take_strays(&self, host: &'static str) -> Vec<ShardId> {
        self.with(host, |host| {
            let strays = std::mem::take(&mut host.strays);
            if host.draining { Vec::new() } else { strays }
        })
    }

    /// Mark `host` as cut off, or as reachable again, and return the hosts whose
    /// traffic with it that changes: all that aren't cut off themselves.
    pub(crate) fn silence(
        &self,
        host: &'static str,
        silent: bool,
        now: Duration,
    ) -> Vec<&'static str> {
        self.with(host, |host| {
            host.silent = silent;
            host.touched = Some(now);
        });
        self.lock()
            .hosts
            .iter()
            .filter(|(name, other)| **name != host && !other.silent)
            .map(|(name, _)| *name)
            .collect()
    }

    pub(crate) fn silent(&self) -> Vec<&'static str> {
        self.lock()
            .hosts
            .iter()
            .filter(|(_, host)| host.silent)
            .map(|(name, _)| *name)
            .collect()
    }

    /// Whether `host` runs and isn't about to end.
    pub(crate) fn stays(&self, host: &'static str) -> bool {
        self.with(host, |host| !host.down && !host.draining)
    }

    /// The hosts to start again so that the fleet can work: one of each group in
    /// which none stays, or with `whole` every host of a group that doesn't.
    pub(crate) fn missing(&self, whole: bool) -> Vec<&'static str> {
        let groups = self.lock().groups.clone();
        groups
            .into_iter()
            .flat_map(|group| {
                let gone: Vec<_> = group
                    .iter()
                    .copied()
                    .filter(|host| !self.stays(host))
                    .collect();
                let wanted = if whole {
                    gone.len()
                } else {
                    usize::from(gone.len() == group.len())
                };
                gone.into_iter().take(wanted)
            })
            .collect()
    }

    /// Whether what was done to `host` explains that one of its connections ends
    /// now.
    pub(crate) fn explains(&self, host: &str, now: Duration) -> bool {
        self.lock().hosts.get(host).is_some_and(|host| {
            host.silent
                || host.down
                || host.draining
                || host
                    .touched
                    .is_some_and(|at| now.saturating_sub(at) <= EXPLAINS_FOR)
        })
    }

    /// Nothing goes wrong any more from `now` on.
    pub(crate) fn calm(&self, now: Duration) {
        self.lock().calm_since.get_or_insert(now);
    }

    pub(crate) fn calm_since(&self) -> Option<Duration> {
        self.lock().calm_since
    }

    fn with<T>(&self, host: &'static str, act: impl FnOnce(&mut Host) -> T) -> T {
        act(self.lock().hosts.entry(host).or_default())
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
