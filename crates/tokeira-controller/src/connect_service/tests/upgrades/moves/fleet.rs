//! A paused fleet with one real store. A directive, a lease statement,
//! recovery and the heartbeat answering the directive are separate steps.
//! Node indices and controller indices fix the order of simultaneous events.
//!
//! The old nodes are 0.9.1's, or those of this release in the upgrade after it.
//! Then the new nodes and the controllers have the next data version. The older
//! controller is always 0.9.1's.

use std::{
    cell::Cell,
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    pin::pin,
};

use futures::{FutureExt, future::poll_fn};
use tokeira_storage::BundleLease;
use tokeira_types::{
    SHARDS_RECOVERED_AT_ONCE,
    data_version::{DataVersion, of_simulated_processes},
};
use tokio::task::yield_now;

use super::*;
use crate::LiveMembership;

mod cases;
mod generated;

const LEASE: Duration = Duration::from_secs(30);
const SILENCE: Duration = Duration::from_secs(15);
const RECONNECT: Duration = Duration::from_secs(1);
const PLACES: usize = SHARDS_RECOVERED_AT_ONCE.get();
/// The data version that nodes of 0.9.1 count as.
const BEFORE_VERSIONS: DataVersion = DataVersion(0);

thread_local! {
    static RUNS_AS: Cell<Option<DataVersion>> = const { Cell::new(None) };
}

/// Run `call` in a process with data version `version`. Other tasks run between
/// its polls, so the version is put back after each.
async fn as_version<T>(version: DataVersion, call: impl Future<Output = T>) -> T {
    let mut call = pin!(call);
    poll_fn(|cx| {
        let around = RUNS_AS.replace(Some(version));
        let polled = call.as_mut().poll(cx);
        RUNS_AS.set(around);
        polled
    })
    .await
}

fn id(index: usize) -> IncarnationId {
    IncarnationId(Uuid::from_u128(index as u128 + 1))
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Take {
    Offered,
    Committed,
    Hung,
}

#[derive(Default)]
struct Actor {
    incarnation: usize,
    old: bool,
    version: DataVersion,
    alive: bool,
    stream: u64,
    link: Option<Link>,
    reconnect: Option<(Instant, usize)>,
    held: BTreeMap<ShardId, ShardEpoch>,
    takes: BTreeMap<ShardId, Take>,
    asked: BTreeSet<ShardId>,
    last: LastTake,
    outcomes: Vec<TakeOutcome>,
    delayed: Option<RuntimeHeartbeat>,
    seen: StageSeen,
    pending_record: bool,
}

struct Decision {
    rows: UpgradeRows,
    view: UpgradeView,
    plan: BTreeMap<ShardId, IncarnationId>,
    stage: MoveStage,
}

struct Link {
    pending: Option<Arc<Decision>>,
    host: usize,
    tx: mpsc::Sender<ControllerDirective>,
    rx: mpsc::Receiver<ControllerDirective>,
}

impl Actor {
    /// Takes on such a node go on without its stream, and it says how each ended.
    /// 0.9.1 takes inside the stream and says nothing.
    fn names_takes(&self) -> bool {
        self.version > BEFORE_VERSIONS
    }

    fn heartbeat(&mut self) -> RuntimeHeartbeat {
        let mut h = RuntimeHeartbeat::empty();
        h.owned_bundles = self.held.keys().copied().collect();
        if self.names_takes() {
            h.last_take = self.last;
            h.take_outcomes = std::mem::take(&mut self.outcomes);
            h.taking_bundles = self.takes.keys().copied().collect();
            h.serving_bundles = self
                .held
                .keys()
                .filter(|s| !self.takes.contains_key(s))
                .copied()
                .collect();
        }
        h
    }

    fn owes(&self, shard: ShardId) -> bool {
        self.takes.contains_key(&shard)
            || self
                .outcomes
                .iter()
                .chain(self.delayed.iter().flat_map(|h| &h.take_outcomes))
                .any(|o| match o {
                    TakeOutcome::Serves(s)
                    | TakeOutcome::Refused(s)
                    | TakeOutcome::Failed(s, _) => *s == shard,
                })
    }
}

struct Fleet {
    store: Arc<Store>,
    shards: u32,
    old: usize,
    /// The data version of the old nodes. Everything else has the next one.
    before: DataVersion,
    nodes: Vec<Actor>,
    hosts: Vec<PlacementControllerState>,
    legacy: LiveMembership,
    due: Vec<Instant>,
    next_heartbeat: Instant,
    claim_until: Option<Instant>,
    lossless: bool,
    records: usize,
    given_up: BTreeMap<ShardId, Instant>,
    marks: BTreeSet<ShardId>,
}

#[derive(Clone, Copy, Debug)]
enum Write {
    Commit,
    Fail,
    LoseReply,
}

impl Fleet {
    async fn new(old: usize, new: usize, controllers: usize, shards: u32) -> Self {
        Self::upgrade_of(BEFORE_VERSIONS, old, new, controllers, shards).await
    }

    async fn upgrade_of(
        before: DataVersion,
        old: usize,
        new: usize,
        controllers: usize,
        shards: u32,
    ) -> Self {
        let next = DataVersion(before.0 + 1);
        of_simulated_processes(|| RUNS_AS.get());
        // The controllers' tasks run on this thread as well.
        RUNS_AS.set(Some(next));
        let store = Store::expiring();
        store.inner.make_store_of(before).await;
        let hosts = (0..controllers)
            .map(|_| store.controller(shards).state)
            .collect();
        Self {
            hosts,
            store,
            shards,
            old,
            before,
            nodes: (0..old + new)
                .map(|i| Actor {
                    incarnation: i,
                    old: i < old,
                    version: if i < old { before } else { next },
                    ..Default::default()
                })
                .collect(),
            legacy: LiveMembership::default(),
            due: vec![Instant::now(); controllers + 1],
            next_heartbeat: Instant::now() + NORMAL,
            claim_until: None,
            lossless: true,
            records: 0,
            given_up: BTreeMap::new(),
            marks: BTreeSet::new(),
        }
    }

    async fn rows(&self) -> UpgradeRows {
        self.store.upgrade_rows().await.unwrap()
    }

    async fn view(&self) -> UpgradeView {
        UpgradeView::new(&self.rows().await, self.shards)
    }

    /// Let an old process call the store.
    async fn as_old<T>(&self, call: impl AsyncFnOnce(Arc<dyn LeaseRepository>) -> T) -> T {
        let leases: Arc<dyn LeaseRepository> = if self.before == BEFORE_VERSIONS {
            Arc::new(self.store.inner.previous_lease_repository())
        } else {
            Arc::new(self.store.inner.clone())
        };
        as_version(self.before, call(leases)).await
    }

    fn has_moved(&self, lease: &BundleLease) -> bool {
        lease.data_version > self.before
    }

    async fn take_as_old(&self, s: ShardId, incarnation: usize) -> LeaseOutcome {
        self.as_old(async |leases| {
            leases
                .try_acquire_bundle(s, id(incarnation).to_string(), "node:1".into())
                .await
                .unwrap()
        })
        .await
    }

    async fn start_old(&mut self, shard: u32, i: usize) {
        let s = ShardId(shard);
        let LeaseOutcome::Acquired { epoch } = self.take_as_old(s, self.nodes[i].incarnation).await
        else {
            panic!("initial old lease")
        };
        self.nodes[i].held.insert(s, epoch);
    }

    async fn connect(&mut self, i: usize, host: usize) {
        let owner = id(self.nodes[i].incarnation);
        if self.nodes[i].link.is_some() {
            self.disconnect(i).await;
        }
        let node = &mut self.nodes[i];
        node.alive = true;
        node.reconnect = None;
        node.stream += u64::from(node.names_takes());
        let registration = RuntimeRegistration {
            node_id: owner,
            host: "node".into(),
            port: 1,
            version: String::new(),
            build_id: String::new(),
            zone: None,
            data_version: node.version,
            stream: node.stream,
        };
        let (tx, mut rx) = mpsc::channel(32);
        if host == self.hosts.len() {
            assert!(node.old);
            self.legacy
                .register_node(registration, Instant::now(), None);
        } else {
            let state = &self.hosts[host];
            let stream = match state
                .publish_initial_directives(registration, tx.clone())
                .await
            {
                Ok(stream) => stream,
                Err(error) => {
                    assert!(node.old && self.store.write_fault.load(SeqCst), "{error}");
                    assert_eq!(error.code(), tonic::Code::Unavailable);
                    assert!(rx.try_recv().is_err());
                    node.reconnect = Some((Instant::now() + RECONNECT, host));
                    return;
                }
            };
            let ControllerDirective::DesiredPlacement(d) = rx.try_recv().unwrap() else {
                panic!("expected baseline")
            };
            assert!(d.relinquish_bundles.is_empty());
            if !d.acquire_bundles.is_empty() {
                assert!(node.old && self.marks.is_empty());
                for s in d.acquire_bundles {
                    node.takes.entry(s).or_insert(Take::Offered);
                }
            }
            state.start_writer(stream);
        }
        node.link = Some(Link {
            host,
            tx,
            rx,
            pending: None,
        });
        self.send(i).await;
        yield_now().await;
    }

    async fn disconnect(&mut self, i: usize) {
        let owner = id(self.nodes[i].incarnation);
        let node = &mut self.nodes[i];
        if let Some(link) = node.link.take() {
            if !node.old {
                self.lossless = false;
            }
            if let Some(h) = self.hosts.get(link.host) {
                h.membership.write().await.remove_node(owner);
            } else {
                self.legacy.remove_node(owner);
            }
        }
        if let Some(mut h) = node.delayed.take() {
            h.take_outcomes.append(&mut node.outcomes);
            node.outcomes = h.take_outcomes;
        }
        node.asked.clear();
        if !node.names_takes() {
            node.takes.clear();
        }
    }

    async fn restart(&mut self, host: usize, silent: bool) {
        self.lossless = false;
        // Dropping the host also drops its writers, including pending
        // reservations. No graceful zero-capacity report on a power loss.
        self.hosts[host] = self.store.controller(self.shards).state;
        self.due[host] = Instant::now();
        for i in 0..self.nodes.len() {
            if self.nodes[i].link.as_ref().is_some_and(|l| l.host == host) {
                self.disconnect(i).await;
                let delay = if silent { SILENCE } else { Duration::ZERO };
                self.nodes[i].reconnect = Some((
                    Instant::now() + delay + RECONNECT,
                    (host + 1) % self.hosts.len(),
                ));
            }
        }
    }

    async fn send(&mut self, i: usize) {
        let owner = id(self.nodes[i].incarnation);
        let node = &mut self.nodes[i];
        if node.link.is_none() {
            return;
        }
        let beat = node.delayed.take().unwrap_or_else(|| node.heartbeat());
        let link = node.link.as_ref().unwrap();
        if let Some(host) = self.hosts.get(link.host) {
            host.heartbeat(owner, &link.tx, beat).await;
        }
    }

    async fn leave(&mut self, i: usize, graceful: bool) {
        self.lossless = false;
        if graceful {
            self.send(i).await;
            let mut beat = self.nodes[i].heartbeat();
            beat.drain_state = NodeDrainState::Draining;
            if let Some(link) = &self.nodes[i].link
                && let Some(h) = self.hosts.get(link.host)
            {
                h.heartbeat(id(self.nodes[i].incarnation), &link.tx, beat)
                    .await;
            }
            for shard in self.nodes[i].held.keys().copied().collect::<Vec<_>>() {
                self.release(i, shard).await;
            }
        }
        self.disconnect(i).await;
        let node = &mut self.nodes[i];
        node.alive = false;
        node.incarnation += 100;
        node.stream = 0;
        node.last = LastTake::None;
        node.reconnect = None;
        node.held.clear();
        node.takes.clear();
        node.outcomes.clear();
        node.pending_record = false;
        node.seen = StageSeen::default();
    }

    async fn release(&mut self, i: usize, s: ShardId) {
        let node = &mut self.nodes[i];
        node.asked.remove(&s);
        // Such a node ends the take before it gives the shard up.
        if node.old && node.names_takes() && node.takes.remove(&s).is_some() {
            node.outcomes.push(TakeOutcome::Refused(s));
        }
        let owner = id(node.incarnation).to_string();
        if let Some(epoch) = node.held.remove(&s) {
            let outcome = if i < self.old {
                self.as_old(async |leases| leases.relinquish_bundle(s, owner, epoch).await)
                    .await
            } else {
                self.store.inner.relinquish_bundle(s, owner, epoch).await
            }
            .unwrap();
            if self.lossless && matches!(outcome, LeaseOutcome::Acquired { .. }) {
                self.given_up.insert(s, Instant::now());
                self.check().await;
            }
        }
    }

    fn claim(&mut self, held: bool) {
        // A claim can interrupt the interval from release to the next offer.
        if held {
            self.lossless = false;
        }
        self.store.claim.store(held, SeqCst);
        self.claim_until = held.then(|| Instant::now() + Duration::from_secs(60));
    }

    async fn read(&mut self, i: usize) -> MoveStage {
        let rows = self.rows().await;
        let view = UpgradeView::new(&rows, self.shards);
        let node = &mut self.nodes[i];
        assert!(node.alive && !node.old);
        let before = node.seen;
        let next = stage(&view, &before, rows.now);
        if next == MoveStage::Recording {
            assert!(
                !view.recorded
                    && view.claim.is_none()
                    && view.old_nodes > 0
                    && view.new_nodes >= view.old_nodes
            );
            assert!(match before.stage {
                MoveStage::Recording => true,
                MoveStage::Settling { since } =>
                    rows.now - since >= time::Duration::seconds(30)
                        || before.old_nodes > view.old_nodes,
                _ => false,
            });
        }
        node.seen = StageSeen {
            stage: next,
            old_nodes: view.old_nodes,
        };
        node.pending_record = next == MoveStage::Recording;
        next
    }

    // The memory repository has no standalone claims. Model the check
    // made inside the recording transaction in dsql/migration/online.rs.
    async fn prepare(&mut self, write: Write) -> bool {
        if matches!(write, Write::Fail) || self.store.claim.load(SeqCst) {
            self.lossless = false;
            return false;
        }
        if !self.rows().await.recorded {
            self.records += 1;
        }
        self.store.inner.prepare_to_take().await.unwrap();
        !matches!(write, Write::LoseReply)
    }

    async fn record(&mut self, i: usize, write: Write) -> bool {
        assert!(self.nodes[i].alive && std::mem::take(&mut self.nodes[i].pending_record));
        self.prepare(write).await
    }

    async fn commit(&mut self, i: usize, s: ShardId) {
        assert_eq!(self.nodes[i].takes[&s], Take::Offered);
        let result = if i < self.old {
            self.take_as_old(s, self.nodes[i].incarnation).await
        } else {
            if !self.rows().await.recorded && !self.prepare(Write::Commit).await {
                self.finish(i, s, TakeOutcome::Failed(s, "claim".into()))
                    .await;
                return;
            }
            self.store
                .inner
                .try_acquire_bundle(
                    s,
                    id(self.nodes[i].incarnation).to_string(),
                    "node:1".into(),
                )
                .await
                .unwrap()
        };
        match result {
            LeaseOutcome::Acquired { epoch } | LeaseOutcome::Renewed { epoch } => {
                self.nodes[i].held.insert(s, epoch);
                if i < self.old {
                    // An offer from before the move was still under way, and
                    // the shard waits for nobody any more.
                    self.given_up.remove(&s);
                }
                if self.nodes[i].names_takes() {
                    self.nodes[i].takes.insert(s, Take::Committed);
                } else {
                    self.nodes[i].takes.remove(&s);
                }
            }
            LeaseOutcome::Rejected { .. } => self.finish(i, s, TakeOutcome::Refused(s)).await,
        }
    }

    async fn finish(&mut self, i: usize, s: ShardId, outcome: TakeOutcome) {
        self.nodes[i].takes.remove(&s).unwrap();
        if !self.nodes[i].names_takes() {
            return;
        }
        match outcome {
            TakeOutcome::Failed(..) => {
                self.lossless = false;
                self.release(i, s).await;
                self.nodes[i].last = LastTake::Failed;
            }
            TakeOutcome::Serves(_) => {
                assert!(self.nodes[i].held.contains_key(&s));
                self.nodes[i].last = LastTake::Served;
            }
            TakeOutcome::Refused(_) => {}
        }
        self.nodes[i].outcomes.push(outcome);
        if self.nodes[i].delayed.is_none() {
            self.send(i).await;
        }
    }

    async fn recover(&mut self) {
        for i in 0..self.nodes.len() {
            for s in self.nodes[i].asked.clone() {
                self.release(i, s).await;
            }
            for (s, take) in self.nodes[i].takes.clone() {
                if take == Take::Offered {
                    self.commit(i, s).await;
                }
                if self.nodes[i].takes.get(&s) == Some(&Take::Committed) {
                    self.finish(i, s, TakeOutcome::Serves(s)).await;
                }
            }
        }
        yield_now().await;
    }

    async fn check(&mut self) {
        let rows = self.rows().await;
        let view = UpgradeView::new(&rows, self.shards);
        assert!(!self.store.bad_write.load(SeqCst));
        self.lossless &= !self.store.write_fault.load(SeqCst);
        assert_eq!(rows.recorded, self.records == 1);
        assert!(view.moved == 0 || rows.recorded);
        let marked: BTreeSet<_> = rows
            .leases
            .iter()
            .filter(|l| self.has_moved(l))
            .map(|l| l.bundle_id)
            .collect();
        assert_eq!(view.moved as usize, marked.len());
        assert!(self.marks.is_subset(&marked));
        self.marks = marked;
        for row in &rows.sightings {
            assert!(row.offers.len() + row.places_free as usize <= PLACES);
            if row.last_take == LastTake::Failed {
                assert!(row.places_free as usize <= 1usize.saturating_sub(row.offers.len()));
            }
        }
        for node in &self.nodes[self.old..] {
            assert!(
                node.takes.len()
                    + node.outcomes.len()
                    + node.delayed.as_ref().map_or(0, |h| h.take_outcomes.len())
                    <= PLACES
            );
        }
        if self.lossless {
            // A reservation consumes the place and covers that shard in
            // the same snapshot. A competing free shard cannot take it.
            let uncovered = self
                .given_up
                .keys()
                .filter(|s| {
                    view.free.contains(s) && !rows.sightings.iter().any(|r| r.offers.contains(s))
                })
                .count();
            assert!(
                uncovered <= view.places_free.values().sum::<u32>() as usize,
                "{:?} without room in {rows:?}",
                self.given_up
            );
        }
    }

    async fn pass(&mut self, host: usize) {
        // A reservation may have completed between passes. Consume it
        // against the snapshot that allocated it, even if the next read
        // returns to settling after an old node joins.
        self.receive(host, None);
        let state = &self.hosts[host];
        let rows = self.rows().await;
        let view = UpgradeView::new(&rows, self.shards);
        let regular = Instant::now() >= self.due[host];
        if regular {
            tick(state).await;
        } else {
            state.placement_after_wake().await.unwrap();
        }
        let next = Instant::now() + state.placement_interval();
        self.due[host] = if regular {
            next
        } else {
            self.due[host].min(next)
        };
        if view.claim.is_some() {
            assert!(state.planned_owners().is_empty());
        }
        let decision = Arc::new(Decision {
            rows,
            view,
            plan: state.planned_owners(),
            stage: state.stage(),
        });
        yield_now().await;
        self.receive(host, Some(decision));
        self.check().await;
    }

    fn receive(&mut self, host: usize, decision: Option<Arc<Decision>>) {
        let state = &self.hosts[host];
        let mut capacity = decision
            .as_ref()
            .map(|d| d.view.places_free.clone())
            .unwrap_or_default();
        let mut asked = BTreeSet::new();
        for i in 0..self.nodes.len() {
            let node = &mut self.nodes[i];
            let Some(link) = &mut node.link else {
                continue;
            };
            if link.host != host {
                continue;
            }
            let reserved_earlier = link.pending.is_some();
            let source = link.pending.take().or_else(|| decision.clone());
            if state.reserving(id(node.incarnation)) {
                link.pending = source.clone();
            }
            while let Ok(ControllerDirective::DesiredPlacement(d)) =
                self.nodes[i].link.as_mut().unwrap().rx.try_recv()
            {
                let Decision {
                    rows,
                    view,
                    plan,
                    stage,
                } = source
                    .as_deref()
                    .expect("directive belongs to a placement pass");
                if view.claim.is_some() {
                    assert!(d.acquire_bundles.is_empty() && d.relinquish_bundles.is_empty());
                }
                if !d.relinquish_bundles.is_empty()
                    || i >= self.old && !d.acquire_bundles.is_empty()
                {
                    assert!(
                        matches!(stage, MoveStage::Moving | MoveStage::AllMoved),
                        "host {host} node {i} directive {d:?} stage {stage:?} plan {plan:?} view {view:?} at {:?}",
                        rows.now
                    );
                    assert!(
                        view.moved > 0 || view.new_nodes > 0 && view.new_nodes >= view.old_nodes
                    );
                    assert!(rows.recorded || view.old_nodes == 0);
                }
                for s in d.relinquish_bundles {
                    assert!(i < self.old && view.failing.is_empty());
                    assert!(
                        view.waiting.iter().any(|w| w.shard == s
                            && w.owner == id(self.nodes[i].incarnation).to_string())
                    );
                    let next = plan[&s];
                    let row = rows.sightings.iter().find(|r| r.node_id == next).unwrap();
                    assert!(row.heard_at >= rows.now - time::Duration::seconds(10));
                    assert!(capacity[&next.0] > 0);
                    *capacity.get_mut(&next.0).unwrap() -= 1;
                    if row.last_take == LastTake::None {
                        assert!(row.offers.is_empty() && asked.insert(next.0));
                        assert_eq!(plan.values().filter(|&&n| n == next).count(), 1);
                    }
                    self.nodes[i].asked.insert(s);
                }
                assert!(i >= self.old || d.acquire_bundles.len() <= 1);
                for s in d.acquire_bundles {
                    if let Some(released) = self.given_up.remove(&s)
                        && self.lossless
                    {
                        assert!(
                            released.elapsed() <= PASS,
                            "{s:?} waited {:?}",
                            released.elapsed()
                        );
                    }
                    if i < self.old {
                        assert_eq!(view.moved, 0);
                        self.nodes[i].takes.entry(s).or_insert(Take::Offered);
                        continue;
                    }
                    let node = &mut self.nodes[i];
                    assert!(!node.owes(s), "duplicate offer {i} {s:?}");
                    // A place reserved before the failure was heard stays taken.
                    if !reserved_earlier
                        && node.last == LastTake::Failed
                        && node.delayed.is_none()
                        && node.outcomes.is_empty()
                    {
                        assert!(node.takes.is_empty());
                    }
                    assert!(node.takes.len() < PLACES);
                    if let Some(failure) = view.failing.iter().find(|f| f.shard == s) {
                        let recent = |n| {
                            failure.failures.iter().any(|f| {
                                f.node_id.0 == n
                                    && f.failed_at > rows.now - time::Duration::seconds(30)
                            })
                        };
                        if recent(id(node.incarnation).0) {
                            // The planner allocates healthy free shards first,
                            // then failures in ascending shard order.
                            for (&n, &free) in &view.places_free {
                                let used = plan
                                    .iter()
                                    .filter(|&(k, v)| {
                                        v.0 == n
                                            && (!view.failing.iter().any(|f| f.shard == *k)
                                                || *k < s)
                                    })
                                    .count();
                                assert!(
                                    recent(n)
                                        || used >= free as usize
                                        || rows
                                            .sightings
                                            .iter()
                                            .any(|r| r.node_id.0 == n && r.offers.contains(&s)),
                                    "skipped {n} for {s:?}: {rows:?}"
                                );
                            }
                        }
                    }
                    node.takes.insert(s, Take::Offered);
                }
            }
        }
    }

    async fn legacy_pass(&mut self) {
        let leases = self
            .store
            .inner
            .previous_lease_repository()
            .list_bundle_leases()
            .await
            .unwrap();
        let mut plan = compute_desired_placement(&self.legacy, &leases, self.shards);
        for i in 0..self.old {
            if let Some(d) = plan.remove(&id(self.nodes[i].incarnation)) {
                for s in d.acquire_bundles {
                    assert!(!self.marks.contains(&s));
                    self.nodes[i].takes.entry(s).or_insert(Take::Offered);
                }
            }
        }
        self.due[self.hosts.len()] = Instant::now() + NORMAL;
    }

    async fn pulse(&mut self) {
        for i in 0..self.nodes.len() {
            if !self.nodes[i].alive {
                continue;
            }
            for (&s, &epoch) in &self.nodes[i].held {
                assert!(matches!(
                    self.store
                        .inner
                        .renew_bundle(
                            s,
                            id(self.nodes[i].incarnation).to_string(),
                            epoch,
                            "node:1".into(),
                            None
                        )
                        .await
                        .unwrap(),
                    LeaseOutcome::Renewed { .. } | LeaseOutcome::Acquired { .. }
                ));
            }
            if self.nodes[i].delayed.is_none() {
                self.send(i).await;
            }
        }
        yield_now().await;
    }

    async fn advance(&mut self, duration: Duration) {
        let end = Instant::now() + duration;
        while Instant::now() < end {
            advance(NORMAL.min(end - Instant::now())).await;
            self.pulse().await;
        }
    }

    async fn step(&mut self, first: usize, quiet: bool) {
        advance(PASS).await;
        let now = Instant::now();
        if self.claim_until.is_some_and(|t| t <= now) {
            self.claim(false);
        }
        for i in 0..self.nodes.len() {
            if let Some((at, host)) = self.nodes[i].reconnect
                && at <= now
            {
                self.connect(i, host).await;
            }
        }
        if self.next_heartbeat <= now {
            self.next_heartbeat = now + NORMAL;
            self.pulse().await;
            for i in self.old..self.nodes.len() {
                if self.nodes[i].alive && self.read(i).await == MoveStage::Recording && quiet {
                    self.record(i, Write::Commit).await;
                }
            }
        }
        for offset in 0..self.due.len() {
            let host = (first + offset) % self.due.len();
            if host == self.hosts.len() {
                if self.due[host] <= now {
                    self.legacy_pass().await;
                }
            } else if self.due[host] <= now
                || self.hosts[host].place_returned().now_or_never().is_some()
            {
                self.pass(host).await;
            }
        }
        if self.lossless {
            for (s, released) in &self.given_up {
                assert!(
                    released.elapsed() < PASS,
                    "{s:?} still waiting after {:?}",
                    released.elapsed()
                );
            }
        }
        if quiet {
            self.recover().await;
        }
        self.check().await;
    }

    async fn done(&self) -> bool {
        let rows = self.rows().await;
        (0..self.shards).map(ShardId).all(|s| {
            rows.leases.iter().any(|r| {
                r.bundle_id == s
                    && !r.is_free()
                    && r.lease_until > rows.now
                    && self.nodes.iter().enumerate().any(|(i, n)| {
                        n.alive
                            && n.held.get(&s) == Some(&r.epoch)
                            && !n.takes.contains_key(&s)
                            && r.owner_node_id.as_deref()
                                == Some(&id(self.nodes[i].incarnation).to_string())
                            && (self.has_moved(r)
                                || n.link.as_ref().is_some_and(|l| l.host == self.hosts.len()))
                    })
            })
        })
    }

    async fn converge(&mut self) {
        self.store.release.notify_waiters();
        self.store.fail.store(false, SeqCst);
        self.store.lose_reply.store(false, SeqCst);
        self.store.hold.store(false, SeqCst);
        self.claim(false);
        for i in 0..self.nodes.len() {
            if self.nodes[i].delayed.is_some() {
                self.send(i).await;
            }
        }
        if !self.nodes[self.old..].iter().any(|n| n.alive) {
            if self.records == 0 {
                assert!(!self.rows().await.recorded);
            }
            return;
        }
        // Old sightings can take a lease interval to disappear before
        // settling can even start. Then allow for a silent controller,
        // a missing answer, the wait before asking and a sweep per batch,
        // including the first solo take.
        let sweeps = self.shards.div_ceil(PLACES as u32) + 1;
        let end = Instant::now()
            + LEASE
            + Duration::from_secs(30)
            + Duration::from_secs(5)
            + NORMAL
            + Duration::from_secs(1)
            + SILENCE
            + RECONNECT
            + NORMAL * sweeps;
        while Instant::now() < end {
            self.step(0, true).await;
            if self.done().await {
                self.check().await;
                return;
            }
        }
        panic!("did not converge: {:?}", self.rows().await);
    }
}

// crates/tokeira-controller/src/placement.rs:124-162 @ v0.9.1

pub(crate) fn compute_desired_placement(
    membership: &LiveMembership,
    leases: &[BundleLease],
    bundle_count: u32,
) -> HashMap<IncarnationId, DesiredPlacementDirective> {
    let nodes = membership.active_node_ids_sorted();
    if nodes.is_empty() {
        return HashMap::new();
    }
    let owned = leases
        .iter()
        .filter(|lease| lease.owner_node_id.is_some())
        .map(|lease| lease.bundle_id)
        .collect::<HashSet<_>>();
    let mut directives = nodes
        .iter()
        .copied()
        .map(|node_id| {
            (
                node_id,
                DesiredPlacementDirective {
                    acquire_bundles: Vec::new(),
                    relinquish_bundles: Vec::new(),
                },
            )
        })
        .collect::<HashMap<_, _>>();
    for bundle in 0..bundle_count {
        let shard_id = ShardId(bundle);
        if owned.contains(&shard_id) {
            continue;
        }
        let node_id = nodes[usize::try_from(bundle).unwrap_or_default() % nodes.len()];
        if let Some(directive) = directives.get_mut(&node_id) {
            directive.acquire_bundles.push(shard_id);
        }
    }
    directives
}
