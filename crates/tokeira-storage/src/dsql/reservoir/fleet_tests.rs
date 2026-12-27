//! Fleets of nodes sharing one connection ledger, against a simulated cluster
//! that enforces DSQL's connection rate, burst and limit, on a paused clock.
//!
//! Each node is the production [`Ledger`] over one shared in-process store,
//! driven by the production refiller loop ([`refill`]), view follower
//! ([`follow`]) and rotation pace ([`pace_turns`]) over a live count of its
//! own. A connection is a place in the simulated cluster rather than a socket,
//! so a fleet of ten thousand connections runs in one process; the scanner
//! and each rotation turn are simulated on those places as the reservoir takes
//! them. A node's process limits are a fixed maximum, and its callers can be
//! made to hold every connection and wait for more. Every node reads one wall
//! clock that follows Tokio's, so the nodes' clocks agree.
//!
//! The cluster can also be made to meet what the ledger never sees: other
//! clients spending its connection rate or holding its connections, and
//! connects that fail before DSQL answers. Each property runs at ten nodes
//! and at a hundred.

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use tokio::{sync::Semaphore, task::JoinHandle, time::Instant};

use super::*;
use crate::dsql::{
    ledger::{
        clock::{VirtualWallClock, WallClock},
        policy::{
            count::{CountField, fair_share},
            rate::{FIRST_STEP, OTHER_LEAD_US, Pace, RateField, open_burst},
        },
        store::{InProcessLedgerStore, LedgerStore},
    },
    quota::PublishedQuota,
};

/// DSQL's connection rate, burst and connection limit per cluster.
const RATE: u64 = 100;
const BURST: u64 = 1_000;
const CONNECTION_LIMIT: usize = 10_000;
/// The fleet ceiling the ledger keeps to: nine tenths of the limit.
const CEILING: usize = 9_000;
const CONNECT_LATENCY: Duration = Duration::from_millis(100);
const ENDPOINT: &str = "cluster.dsql.example.on.aws";
const EPOCH_US: i64 = 1_800_000_000_000_000;
/// One connect in the cluster's rate bucket, counted in millionths so a refill
/// over whole microseconds stays exact.
const CONNECT: u64 = 1_000_000;
const FLEETS: [usize; 2] = [10, 100];
/// Paused time wakes sleepers on whole milliseconds, a little after the
/// microsecond the ledger scheduled.
const TICK: Duration = Duration::from_millis(1);

#[derive(Debug)]
struct ClusterState {
    tokens: u64,
    refilled_at: Instant,
    open: usize,
    /// Connections other clients hold.
    outside: usize,
    /// Until then, other clients spend the whole connection rate.
    drained_until: Instant,
    /// Connects still to come that fail before DSQL answers.
    failing: usize,
    refused_for_rate: usize,
    refused_for_connections: usize,
}

#[derive(Debug)]
struct Cluster {
    state: Mutex<ClusterState>,
}

impl Cluster {
    fn new() -> Arc<Self> {
        let now = Instant::now();
        Arc::new(Self {
            state: Mutex::new(ClusterState {
                tokens: BURST * CONNECT,
                refilled_at: now,
                open: 0,
                outside: 0,
                drained_until: now,
                failing: 0,
                refused_for_rate: 0,
                refused_for_connections: 0,
            }),
        })
    }

    /// A connect arriving now: refused past the connection rate (`53400`),
    /// then past the connection limit (`53300`).
    fn arrive(&self) -> Connect {
        let mut state = self.state.lock().unwrap();
        if state.failing > 0 {
            state.failing -= 1;
            return Connect::Failed;
        }
        let now = Instant::now();
        let elapsed = u64::try_from((now - state.refilled_at).as_micros()).unwrap();
        state.tokens = (state.tokens + elapsed * RATE).min(BURST * CONNECT);
        state.refilled_at = now;
        if now < state.drained_until {
            state.tokens = 0;
        }
        if state.tokens < CONNECT {
            state.refused_for_rate += 1;
            return Connect::Refused(Refusal::Rate);
        }
        state.tokens -= CONNECT;
        if state.open + state.outside >= CONNECTION_LIMIT {
            state.refused_for_connections += 1;
            return Connect::Refused(Refusal::Count);
        }
        state.open += 1;
        Connect::Connected
    }

    fn drain_until(&self, until: Instant) {
        self.state.lock().unwrap().drained_until = until;
    }

    fn hold_outside(&self, connections: usize) {
        self.state.lock().unwrap().outside = connections;
    }

    fn fail_next(&self, connects: usize) {
        self.state.lock().unwrap().failing = connects;
    }

    fn open(&self) -> usize {
        self.state.lock().unwrap().open
    }

    /// Connects refused for the rate and for the connection limit.
    fn refused(&self) -> (usize, usize) {
        let state = self.state.lock().unwrap();
        (state.refused_for_rate, state.refused_for_connections)
    }

    /// A connect from node `node` arriving now, recorded in `attempts`. The
    /// attempt keeps the place it was given, and so does the connection it
    /// becomes.
    fn attempt(
        self: &Arc<Self>,
        node: usize,
        place: LiveCharge,
        attempts: &Mutex<Vec<Attempt>>,
    ) -> (Connect, Connection) {
        let outcome = self.arrive();
        attempts.lock().unwrap().push(Attempt {
            node,
            at: Instant::now(),
            outcome,
        });
        let attempt = Connection {
            cluster: Arc::clone(self),
            open: outcome == Connect::Connected,
            place,
        };
        (outcome, attempt)
    }
}

/// A connect attempt, and once the cluster accepted it, a connection.
#[derive(Debug)]
struct Connection {
    cluster: Arc<Cluster>,
    open: bool,
    place: LiveCharge,
}

/// Put a connection a node opened among those it holds, which counts it as
/// held, as the reservoir's ready stack does.
fn hold(held: &Mutex<Vec<Connection>>, mut connection: Connection) {
    let mut held = held.lock().unwrap();
    connection.place.opened();
    held.push(connection);
}

impl Drop for Connection {
    fn drop(&mut self) {
        if self.open {
            self.cluster.state.lock().unwrap().open -= 1;
        }
    }
}

/// A connect as the cluster saw it arrive.
#[derive(Clone, Copy, Debug)]
struct Attempt {
    node: usize,
    at: Instant,
    outcome: Connect,
}

#[derive(Debug)]
struct Node {
    index: usize,
    /// The most its process allows.
    most: usize,
    ledger: Ledger,
    live: Arc<LiveCount>,
    /// In the order they opened: the first is the oldest.
    held: Arc<Mutex<Vec<Connection>>>,
    demand: Arc<Demand>,
    /// Set while the node's callers hold every connection it has.
    busy: Arc<AtomicBool>,
    /// When each rotation turn ended, and how.
    turns: Arc<Mutex<Vec<(Instant, Turn)>>>,
    tasks: Vec<JoinHandle<()>>,
}

impl Node {
    fn held(&self) -> usize {
        self.held.lock().unwrap().len()
    }

    /// Callers take every connection the node holds, and one more waits for
    /// a connection until the returned guard is dropped.
    fn hold_every_connection(&self) -> Waiting {
        self.busy.store(true, Ordering::Release);
        self.demand.wait()
    }

    /// The callers give every connection back.
    fn give_every_connection_back(&self, waiting: Waiting) {
        drop(waiting);
        self.busy.store(false, Ordering::Release);
    }

    /// What this node allocates up to: its fair share, or its process's
    /// maximum if that is lower.
    fn share(&self) -> u32 {
        self.view()
            .fair_share
            .min(u32::try_from(self.most).unwrap())
    }

    fn view(&self) -> LedgerView {
        self.ledger.view().borrow().clone()
    }

    fn stop(&self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        self.stop();
    }
}

/// One node's rotation turns, taken on its simulated connections as the
/// reservoir takes them on its own ([`rotation_turn`]).
#[derive(Clone, Debug)]
struct Rotation {
    index: usize,
    live: Arc<LiveCount>,
    demand: Arc<Demand>,
    ledger: Ledger,
    held: Arc<Mutex<Vec<Connection>>>,
    cluster: Arc<Cluster>,
    attempts: Arc<Mutex<Vec<Attempt>>>,
    turns: Arc<Mutex<Vec<(Instant, Turn)>>>,
}

impl Rotation {
    /// Book a `Rotation` admission, connect the replacement, and only then
    /// retire the connection opened longest ago.
    async fn turn(self) -> Turn {
        let turn = self.take_turn().await;
        self.turns.lock().unwrap().push((Instant::now(), turn));
        turn
    }

    async fn take_turn(&self) -> Turn {
        if self.held.lock().unwrap().is_empty() {
            return Turn::NothingReady;
        }
        let Some(place) = self.live.try_charge() else {
            if self.demand.waiting() == 0 && self.live.count() > self.live.fill_level() {
                self.held.lock().unwrap().remove(0);
                return Turn::Trimmed;
            }
            return Turn::NoPlace;
        };
        let Some(admission) = book_rotation(&self.ledger).await else {
            return Turn::NotReplaced;
        };
        let (outcome, replacement) = self.cluster.attempt(self.index, place, &self.attempts);
        tokio::time::sleep(CONNECT_LATENCY).await;
        let turn = if replacement.open {
            hold(&self.held, replacement);
            self.held.lock().unwrap().remove(0);
            Turn::Rotated
        } else {
            drop(replacement);
            Turn::NotReplaced
        };
        report(admission, outcome, &self.live).await;
        turn
    }
}

struct Fleet {
    /// When the fleet's clock read `EPOCH_US`.
    origin: Instant,
    cluster: Arc<Cluster>,
    store: Arc<InProcessLedgerStore>,
    clock: Arc<dyn WallClock>,
    attempts: Arc<Mutex<Vec<Attempt>>>,
}

impl Fleet {
    fn new() -> Self {
        Self {
            origin: Instant::now(),
            cluster: Cluster::new(),
            store: Arc::new(InProcessLedgerStore::default()),
            clock: Arc::new(VirtualWallClock::at(EPOCH_US)),
            attempts: Arc::new(Mutex::new(Vec::new())),
        }
    }

    async fn ledger(&self) -> Ledger {
        Ledger::start(
            ENDPOINT,
            Arc::clone(&self.store) as Arc<dyn LedgerStore>,
            Arc::clone(&self.clock),
            Arc::new(PublishedQuota),
        )
        .await
    }

    /// A node as a reservoir runs one, whose process allows at most `most`:
    /// the refiller books each connect from the ledger, and the follower keeps
    /// the node within its allocation and reports its use. Every connection it
    /// holds is idle until its callers take them all. It rotates nothing.
    async fn start_node(&self, index: usize, most: usize) -> Node {
        self.spawn_node(index, most, None).await
    }

    /// A node that also renews each connection about once every `lifetime`.
    async fn start_rotating_node(&self, index: usize, most: usize, lifetime: Duration) -> Node {
        self.spawn_node(index, most, Some(lifetime)).await
    }

    async fn spawn_node(&self, index: usize, most: usize, lifetime: Option<Duration>) -> Node {
        let ledger = self.ledger().await;
        let view = ledger.view();
        let (allocation, burst) = {
            let seen = view.borrow();
            (seen.allocation, seen.learned_burst)
        };
        let permits = permits_for(burst);
        let inflight = Arc::new(Semaphore::new(permits));
        let live = LiveCount::new(most);
        live.set_allocation(usize::try_from(allocation).unwrap());
        let demand = Arc::new(Demand::default());
        let held = Arc::new(Mutex::new(Vec::new()));
        let cluster = Arc::clone(&self.cluster);
        let connections = Arc::clone(&held);
        let attempts = Arc::clone(&self.attempts);
        let refiller = tokio::spawn(refill(
            Arc::clone(&inflight),
            Arc::clone(&live),
            ledger.clone(),
            Arc::clone(&demand),
            move |place, _| {
                let (outcome, attempt) = cluster.attempt(index, place, &attempts);
                let connections = Arc::clone(&connections);
                async move {
                    tokio::time::sleep(CONNECT_LATENCY).await;
                    if attempt.open {
                        hold(&connections, attempt);
                    }
                    outcome
                }
            },
        ));
        // The reservoir's scanner: it retires idle connections above the
        // node's limit, as after the ledger lowers the allocation under
        // connections already live, and never one in use.
        let busy = Arc::new(AtomicBool::new(false));
        let scanned = Arc::clone(&held);
        let counted = Arc::clone(&live);
        let in_use = Arc::clone(&busy);
        let scanner = tokio::spawn(async move {
            loop {
                tokio::time::sleep(SCAN_INTERVAL).await;
                if in_use.load(Ordering::Acquire) {
                    continue;
                }
                let excess = counted.excess();
                let mut held = scanned.lock().unwrap();
                let keep = held.len().saturating_sub(excess);
                held.truncate(keep);
            }
        });
        let ready = Arc::clone(&held);
        let in_use = Arc::clone(&busy);
        let follower = tokio::spawn(follow(
            ledger.clone(),
            view,
            inflight,
            permits,
            Arc::clone(&live),
            Arc::clone(&demand),
            Arc::new(ProcessLimits::capped(u64::try_from(most).unwrap())),
            move || {
                if in_use.load(Ordering::Acquire) {
                    0
                } else {
                    ready.lock().unwrap().len()
                }
            },
        ));
        let turns = Arc::new(Mutex::new(Vec::new()));
        let mut tasks = vec![refiller, follower, scanner];
        if let Some(lifetime) = lifetime {
            let rotation = Rotation {
                index,
                live: Arc::clone(&live),
                demand: Arc::clone(&demand),
                ledger: ledger.clone(),
                held: Arc::clone(&held),
                cluster: Arc::clone(&self.cluster),
                attempts: Arc::clone(&self.attempts),
                turns: Arc::clone(&turns),
            };
            let counted = Arc::clone(&live);
            tasks.push(tokio::spawn(async move {
                pace_turns(lifetime, move || counted.held(), || rotation.clone().turn()).await;
            }));
        }
        Node {
            index,
            most,
            ledger,
            live,
            held,
            demand,
            busy,
            turns,
            tasks,
        }
    }

    async fn start_nodes(&self, size: usize, most: usize) -> Vec<Node> {
        let mut nodes = Vec::with_capacity(size);
        for index in 0..size {
            nodes.push(self.start_node(index, most).await);
        }
        nodes
    }

    /// The live entries' allocations and the count item's unallocated
    /// connections, as one read of the store finds them.
    async fn accounts(&self) -> (i64, i64, i64) {
        let snapshot = self.store.read().await.unwrap();
        let now = self.clock.now_us();
        let allocated = snapshot
            .entries()
            .filter(|entry| !entry.lapsed(now))
            .map(|entry| i64::from(entry.allocation))
            .sum();
        let lapsed = snapshot
            .entries()
            .filter(|entry| entry.lapsed(now))
            .map(|entry| i64::from(entry.allocation))
            .sum();
        (
            allocated,
            lapsed,
            snapshot.count.get(CountField::Unallocated),
        )
    }

    /// The instant the fleet's clock reads `us`.
    fn instant(&self, us: i64) -> Instant {
        self.origin + Duration::from_micros(u64::try_from(us - EPOCH_US).unwrap())
    }

    /// The attempts that arrived at or after `since`, in the order they
    /// arrived.
    fn attempts_since(&self, since: Instant) -> Vec<Attempt> {
        self.attempts
            .lock()
            .unwrap()
            .iter()
            .filter(|attempt| attempt.at >= since)
            .copied()
            .collect()
    }
}

/// What `nodes` hold once each has filled its allocation: a node keeps one
/// place free for its rotator while no caller waits, unless its allocation is
/// only its starting connections.
fn filled(nodes: &[Node]) -> usize {
    nodes
        .iter()
        .map(|node| {
            let allocation = usize::try_from(node.view().allocation).unwrap();
            allocation - usize::from(allocation > MIN_TARGET)
        })
        .sum()
}

fn total_held(nodes: &[Node]) -> usize {
    nodes.iter().map(Node::held).sum()
}

/// Advance virtual time until `condition` holds, within `limit`; returns how
/// long that took.
async fn until(mut condition: impl FnMut() -> bool, limit: Duration) -> Duration {
    let started = Instant::now();
    while !condition() {
        assert!(started.elapsed() < limit, "not reached within {limit:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    started.elapsed()
}

/// Assert that no window holds more of `times` than a bucket that pays one
/// connection each `interval_us` and holds `burst` allows: admissions that
/// all fall within W of each other number at most W / interval + burst.
fn assert_within_pace(times: &[Instant], interval_us: i64, burst: u32, what: &str) {
    let Some(&first) = times.iter().min() else {
        return;
    };
    let mut times = times.to_vec();
    times.sort();
    let interval = interval_us as f64;
    let tick = TICK.as_micros() as f64 / interval;
    // For admissions i <= j, (j - i + 1) <= (t_j - t_i) / interval + burst,
    // which is g(j) + 1 - g(i) <= burst for g(k) = k - t_k / interval; the
    // tightest i is the one with the lowest g so far.
    let mut lowest = f64::INFINITY;
    for (index, at) in times.iter().enumerate() {
        let here = index as f64 - (*at - first).as_micros() as f64 / interval;
        lowest = lowest.min(here);
        let admitted = here + 1.0 - lowest;
        assert!(
            admitted <= f64::from(burst) + tick,
            "{what}: a window admitted {admitted:.2} more than its pace allows, past a burst of \
             {burst}"
        );
    }
}

// Feature: dsql-healthy-connections, Property 6: The fleet stays within the learned rate
#[tokio::test(start_paused = true)]
async fn a_filling_fleet_stays_within_the_learned_rate() {
    let pace = Pace::learned(0);
    for size in FLEETS {
        let fleet = Fleet::new();
        let nodes = fleet.start_nodes(size, CEILING / size).await;
        tokio::time::sleep(Duration::from_secs(40)).await;

        let times: Vec<_> = fleet
            .attempts_since(Instant::now() - Duration::from_secs(40))
            .iter()
            .map(|attempt| attempt.at)
            .collect();
        assert!(
            times.len() >= 2_700,
            "{size} nodes: the fleet's demand, not its pace, ran out: {} admitted",
            times.len()
        );
        assert_within_pace(
            &times,
            pace.interval_us,
            pace.burst,
            &format!("{size} nodes"),
        );
        assert_eq!(fleet.cluster.refused(), (0, 0), "{size} nodes");
        drop(nodes);
    }
}

// Feature: dsql-healthy-connections, Property 8: Nodes waiting at one priority take turns
#[tokio::test(start_paused = true)]
async fn nodes_asking_at_one_priority_take_turns() {
    for size in FLEETS {
        let fleet = Fleet::new();
        let admitted = Arc::new(Mutex::new(Vec::new()));
        let mut askers = Vec::with_capacity(size);
        for node in 0..size {
            let ledger = fleet.ledger().await;
            let admitted = Arc::clone(&admitted);
            askers.push(tokio::spawn(async move {
                loop {
                    let asked = Instant::now();
                    match ledger.admit(Priority::Refill).await {
                        Ok(admission) => {
                            // Each ask books at once or is told to wait, so
                            // a booking is made when its node asked.
                            admitted.lock().unwrap().push((node, asked, Instant::now()));
                            admission.succeeded().await;
                        }
                        Err(withheld) => tokio::time::sleep(withheld.retry_in.max(TICK)).await,
                    }
                }
            }));
        }
        // Long enough for the fleet to spend the learned burst: a long line
        // drains faster than the learned rate, but slower than the burst's
        // room, so its bookings wait for the bucket only once that is spent.
        tokio::time::sleep(Duration::from_secs(80)).await;
        for asker in &askers {
            asker.abort();
        }
        let item = fleet.store.read_rate().await.unwrap();
        let learned = Pace::learned(0).burst;
        let step = u32::try_from(item.get(RateField::Step)).unwrap();
        assert_eq!(
            open_burst(step, learned),
            learned,
            "{size} nodes: the open burst stepped up to the learned burst"
        );

        // In the order they were booked, from once the open burst stepped up
        // to the learned burst and the bookings made before it came due.
        // When a step opens, the larger burst lets a booking made after it
        // come due before one made just before it, by up to one priority
        // lead, so turns are taken between step openings.
        let steady = fleet.instant(item.get(RateField::StepAt))
            + Duration::from_micros(u64::try_from(OTHER_LEAD_US).unwrap())
            + TICK;
        let mut admitted: Vec<_> = admitted
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, booked, _)| *booked >= steady)
            .copied()
            .collect();
        admitted.sort_by_key(|(_, booked, due)| (*booked, *due));
        let admitted: Vec<_> = admitted
            .into_iter()
            .map(|(node, booked, due)| (node, due > booked))
            .collect();
        let waited = admitted.iter().filter(|(_, waited)| *waited).count();
        assert!(
            waited >= 1_500,
            "{size} nodes: only {waited} admissions had to wait"
        );
        // Every node asks throughout, so for each pair the one waits while
        // the other is admitted.
        let mut by_node = vec![Vec::new(); size];
        for (order, (node, waited)) in admitted.iter().enumerate() {
            by_node[*node].push((order, *waited));
        }
        for (first, mine) in by_node.iter().enumerate() {
            for (second, theirs) in by_node.iter().enumerate() {
                if first == second {
                    continue;
                }
                let mut in_a_row = 0;
                let (mut a, mut b) = (mine.iter().peekable(), theirs.iter().peekable());
                while let Some(&&(order, waited)) = a.peek() {
                    if b.peek().is_some_and(|&&(theirs, _)| theirs < order) {
                        b.next();
                        in_a_row = 0;
                        continue;
                    }
                    a.next();
                    in_a_row = if waited { in_a_row + 1 } else { 0 };
                    assert!(
                        in_a_row < 3,
                        "{size} nodes: node {first} booked three times in a row, each after \
                         waiting, while node {second} waited"
                    );
                }
            }
        }
    }
}

// Feature: dsql-healthy-connections, Property 13: Out of reach, a node keeps to its share
#[tokio::test(start_paused = true)]
async fn out_of_reach_each_node_keeps_to_its_share_and_charges_the_fleet_on_return() {
    let pace = Pace::learned(0);
    for size in FLEETS {
        let fleet = Fleet::new();
        // Each node wants more than its fair share, so its allocation binds.
        let nodes = fleet.start_nodes(size, CEILING / size + 10).await;
        until(
            || {
                nodes.iter().all(|node| {
                    let view = node.view();
                    view.allocation > 0 && view.allocation >= view.fair_share
                }) && total_held(&nodes) == filled(&nodes)
            },
            Duration::from_secs(200),
        )
        .await;
        let refilled = filled(&nodes);
        // The rate item's arrival time falls behind the clock.
        tokio::time::sleep(Duration::from_secs(10)).await;
        let allocations: Vec<_> = nodes.iter().map(|node| node.view().allocation).collect();

        fleet.store.set_failing(true);
        let outage = Instant::now();
        // Every connection reaches the end of its lifetime at once.
        for node in &nodes {
            node.held.lock().unwrap().clear();
        }
        let stranger = fleet.start_node(size, 50).await;
        let mut peaks = vec![0; size];
        for _ in 0..120 {
            tokio::time::sleep(Duration::from_secs(1)).await;
            for (peak, node) in peaks.iter_mut().zip(&nodes) {
                *peak = (*peak).max(node.held());
            }
        }

        let opened = fleet.attempts_since(outage);
        assert_eq!(
            total_held(&nodes),
            refilled,
            "{size} nodes: each node refilled its allocation while out of reach"
        );
        assert_eq!(fleet.cluster.refused(), (0, 0), "{size} nodes");
        assert!(
            opened.iter().all(|attempt| attempt.node != stranger.index),
            "{size} nodes: a node that never read the fleet opens nothing"
        );
        let share = pace.share(u32::try_from(size).unwrap());
        for node in &nodes {
            let times: Vec<_> = opened
                .iter()
                .filter(|attempt| attempt.node == node.index)
                .map(|attempt| attempt.at)
                .collect();
            let what = format!("{size} nodes, node {}", node.index);
            assert_within_pace(&times, share.interval_us, share.burst, &what);
            assert!(
                peaks[node.index] <= usize::try_from(allocations[node.index]).unwrap(),
                "{what}: held {} past its last allocation of {}",
                peaks[node.index],
                allocations[node.index]
            );
        }
        drop(stranger);
        tokio::task::yield_now().await;

        // Every node started at the same instant, so all refresh together,
        // and the first refresh that reads the store charges what each opened.
        fleet.store.set_failing(false);
        until(
            || nodes.iter().all(|node| node.view().reachable),
            Duration::from_secs(5),
        )
        .await;
        let observed = fleet.clock.now_us();
        let arrival = fleet
            .store
            .read_rate()
            .await
            .unwrap()
            .get(RateField::Arrival);
        let charged = i64::try_from(opened.len()).unwrap() * pace.interval_us;
        assert!(
            (charged - 10_000..=charged).contains(&(arrival - observed)),
            "{size} nodes: {} connections opened out of reach, but the arrival time is {} us \
             ahead",
            opened.len(),
            arrival - observed
        );
    }
}

// Feature: dsql-healthy-connections, Property 14: A refusal pauses the fleet, and one probe ends the pause
#[tokio::test(start_paused = true)]
async fn a_refusal_pauses_the_fleet_and_one_probe_ends_the_pause() {
    const SLACK: Duration = Duration::from_millis(20);
    for size in FLEETS {
        let fleet = Fleet::new();
        let nodes = fleet.start_nodes(size, CEILING / size).await;
        // From here every node books at `Refill`, at most 100 ms ahead.
        until(
            || nodes.iter().all(|node| node.held() >= MIN_TARGET),
            Duration::from_secs(30),
        )
        .await;

        // Connects that fail before DSQL answers pause nothing.
        let failed = Instant::now();
        fleet.cluster.fail_next(3);
        tokio::time::sleep(Duration::from_secs(1)).await;
        let after = fleet.attempts_since(failed + Duration::from_millis(200));
        assert!(
            after.len() > 10
                && after
                    .iter()
                    .all(|attempt| attempt.outcome == Connect::Connected),
            "{size} nodes: connects went on after three failed"
        );

        // Other clients spend the cluster's whole connection rate for half a
        // minute.
        let drained = Instant::now();
        fleet.cluster.drain_until(drained + Duration::from_secs(30));
        until(|| fleet.cluster.refused().0 > 0, Duration::from_secs(1)).await;
        let first = fleet
            .attempts_since(drained)
            .into_iter()
            .find(|attempt| attempt.outcome == Connect::Refused(Refusal::Rate))
            .unwrap();
        // The refusal reaches the ledger when the connect ends.
        let paused_at = first.at + CONNECT_LATENCY;
        // The second probe is refused 3.2 s into the pause; the third connect
        // after it fails before DSQL answers.
        tokio::time::sleep_until(paused_at + Duration::from_millis(3_250)).await;
        fleet.cluster.fail_next(1);
        tokio::time::sleep_until(drained + Duration::from_secs(60)).await;

        // Connects booked before the pause, at most 100 ms ahead, are refused
        // too and change nothing. After them, only probes connect until one
        // connects.
        let mut probes = Vec::new();
        for attempt in fleet.attempts_since(paused_at + Duration::from_millis(200)) {
            probes.push(attempt);
            if attempt.outcome == Connect::Connected {
                break;
            }
        }
        let refused = Connect::Refused(Refusal::Rate);
        let outcomes: Vec<_> = probes.iter().map(|probe| probe.outcome).collect();
        assert_eq!(
            outcomes,
            [
                refused,
                refused,
                Connect::Failed,
                refused,
                refused,
                Connect::Connected
            ],
            "{size} nodes"
        );
        let at: Vec<_> = probes.iter().map(|probe| probe.at).collect();
        let pauses = [
            (paused_at, at[0], Duration::from_secs(1)),
            (at[0], at[1], CONNECT_LATENCY + Duration::from_secs(2)),
            (at[1], at[2], CONNECT_LATENCY + Duration::from_secs(4)),
            // The failed probe did not double the next pause.
            (at[3], at[4], CONNECT_LATENCY + Duration::from_secs(8)),
            (at[4], at[5], CONNECT_LATENCY + Duration::from_secs(16)),
        ];
        for (index, (from, to, pause)) in pauses.into_iter().enumerate() {
            assert!(
                (pause..=pause + SLACK).contains(&(to - from)),
                "{size} nodes: gap {index} was {:?}, not {pause:?}",
                to - from
            );
        }
        // A probe that failed before DSQL answered passes on at once: the
        // nodes it held ask again by their next refresh, not at its deadline.
        assert!(
            at[3] - at[2] <= Duration::from_secs(1) + SLACK,
            "{size} nodes: the failed probe passed on after {:?}",
            at[3] - at[2]
        );

        // The probe that connected emptied the bucket at the first step: the
        // k-th connect after it comes no sooner than k intervals at the learned
        // rate, and DSQL refuses none of what follows.
        let interval = Duration::from_secs_f64(1.0 / nodes[0].view().learned_rate);
        let connected = at[5] + CONNECT_LATENCY;
        let resumed = fleet.attempts_since(connected);
        for (k, attempt) in (1..=FIRST_STEP).zip(&resumed) {
            assert!(
                attempt.at + TICK >= connected + k * interval,
                "{size} nodes: connect {k} after the probe came {:?} after it, not {:?}",
                attempt.at - connected,
                k * interval
            );
        }
        assert!(
            resumed
                .iter()
                .all(|attempt| attempt.outcome == Connect::Connected),
            "{size} nodes"
        );
    }
}

// Feature: dsql-healthy-connections, Property 16: Connections survive pauses and refusals
#[tokio::test(start_paused = true)]
async fn connections_survive_refusals_at_the_connection_limit() {
    // Other clients hold a fifth of the cluster's connections, so the fleet
    // meets DSQL's limit below its own ceiling.
    const OUTSIDE: usize = 2_000;
    let room = CONNECTION_LIMIT - OUTSIDE;
    for size in FLEETS {
        let fleet = Fleet::new();
        fleet.cluster.hold_outside(OUTSIDE);
        let nodes = fleet.start_nodes(size, CEILING / size).await;
        until(|| fleet.cluster.open() == room, Duration::from_secs(150)).await;

        let mut floors: Vec<_> = nodes.iter().map(Node::held).collect();
        let mut refused_a_minute_before = 0;
        for second in 1..=180 {
            tokio::time::sleep(Duration::from_secs(1)).await;
            for (node, floor) in nodes.iter().zip(&mut floors) {
                let held = node.held();
                // The fallen ceiling moves connections from a node above its
                // fair share to those below it: a release, which the scanner
                // meets by retiring idle connections above the node's limit.
                // Nothing else takes one.
                let released = node.live.limit() < *floor;
                assert!(
                    held >= *floor || released,
                    "{size} nodes: node {} lost a connection it held",
                    node.index
                );
                *floor = held;
            }
            if second == 120 {
                refused_a_minute_before = fleet.cluster.refused().1;
            }
        }
        // The refusal lowered the ceiling to what the fleet held, and each
        // node then holds what its fair share of it allows.
        let ceiling = usize::try_from(nodes[0].view().ceiling).unwrap();
        assert!(
            ceiling <= room,
            "{size} nodes: a ceiling of {ceiling} above the room"
        );
        assert!(
            (filled(&nodes)..=ceiling).contains(&total_held(&nodes)),
            "{size} nodes: the fleet holds {} under a ceiling of {ceiling}, each node filled to {}",
            total_held(&nodes),
            filled(&nodes)
        );
        let (refused_for_rate, refused_for_connections) = fleet.cluster.refused();
        assert_eq!(refused_for_rate, 0, "{size} nodes");
        assert!(refused_for_connections > 0, "{size} nodes");
        // Each refusal pauses the fleet, and each refused probe doubles the
        // pause, so in the third minute at the limit the fleet asks DSQL a
        // handful of times, not the hundreds its pace would allow.
        let late = refused_for_connections - refused_a_minute_before;
        assert!(
            late <= usize::try_from(2 * FIRST_STEP).unwrap(),
            "{size} nodes: {late} refused in the last minute"
        );

        // Stopping the refillers cancels their attempts; each node's live
        // count is then exactly the connections it holds.
        for node in &nodes {
            node.stop();
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
        for node in &nodes {
            assert_eq!(node.live.count(), node.held(), "{size} nodes");
        }
    }
}

fn allocations(nodes: &[Node]) -> Vec<u32> {
    nodes.iter().map(|node| node.view().allocation).collect()
}

/// Advance until every node has allocated what it may hold and filled it: to
/// one below its limit, or to the whole of it after its callers waited and
/// the refiller filled the place kept for rotation.
async fn until_settled(nodes: &[Node], limit: Duration) -> Duration {
    until(
        || {
            nodes.iter().all(|node| {
                node.view().allocation >= node.share() && node.held() >= node.live.fill_level()
            })
        },
        limit,
    )
    .await
}

/// Each second for `seconds`: the fleet holds no more than the ceiling, DSQL
/// refuses nothing, no node holds more than its allocation, and the entries'
/// allocations and the unallocated connections never sum past the ceiling.
async fn watch_within_ceiling(fleet: &Fleet, nodes: &[Node], seconds: u32, what: &str) {
    let ceiling = i64::try_from(CEILING).unwrap();
    let mut earlier = allocations(nodes);
    for _ in 0..seconds {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let now = allocations(nodes);
        assert!(
            total_held(nodes) <= CEILING,
            "{what}: the fleet holds {}",
            total_held(nodes)
        );
        assert_eq!(fleet.cluster.refused(), (0, 0), "{what}");
        for ((node, before), after) in nodes.iter().zip(&earlier).zip(&now) {
            // A release lowers the allocation first, and the scanner retires
            // idle connections above it within a scan.
            let allocation = usize::try_from(*before.max(after)).unwrap();
            assert!(
                node.held() <= allocation,
                "{what}: node {} holds {} with an allocation of {allocation}",
                node.index,
                node.held()
            );
        }
        // An allocation takes from the count before it is recorded in the
        // node's entry, and a release leaves the entry before it returns to
        // the count, so a read between the two finds less, never more.
        let (allocated, lapsed, unallocated) = fleet.accounts().await;
        assert!(
            allocated + lapsed + unallocated <= ceiling,
            "{what}: {allocated} allocated, {lapsed} in lapsed entries and {unallocated} \
             unallocated, under a ceiling of {ceiling}"
        );
        earlier = now;
    }
}

/// Once the fleet is still, every connection under the ceiling is allocated
/// to a live entry or unallocated.
async fn assert_accounts_balance(fleet: &Fleet, what: &str) {
    let (allocated, lapsed, unallocated) = fleet.accounts().await;
    assert_eq!(lapsed, 0, "{what}: a lapsed entry was never swept");
    assert_eq!(
        allocated + unallocated,
        i64::try_from(CEILING).unwrap(),
        "{what}: {allocated} allocated and {unallocated} unallocated"
    );
}

// Feature: dsql-healthy-connections, Property 9: The fleet stays within the ceiling
#[tokio::test(start_paused = true)]
async fn the_fleet_stays_within_the_ceiling_as_nodes_come_and_go() {
    for size in FLEETS {
        let fleet = Fleet::new();
        let even = CEILING / size;
        // Every fourth node's process allows half an even share; the others
        // would take the whole ceiling.
        let most = |index: usize| {
            if index.is_multiple_of(4) {
                even / 2
            } else {
                CEILING
            }
        };
        let mut nodes = Vec::with_capacity(size);
        for index in 0..size {
            nodes.push(fleet.start_node(index, most(index)).await);
        }
        let what = format!("{size} nodes filling");
        watch_within_ceiling(&fleet, &nodes, 150, &what).await;
        until_settled(&nodes, Duration::from_secs(60)).await;
        assert_accounts_balance(&fleet, &what).await;

        // A fifth of the fleet goes: half of those leave, and the rest stop
        // where they stand and lapse. As many start in their place.
        let going = size / 5;
        for (gone, node) in nodes.drain(..going).enumerate() {
            if gone % 2 == 0 {
                assert!(node.ledger.leave().await.unwrap());
            }
        }
        for index in size..size + going {
            nodes.push(fleet.start_node(index, most(index)).await);
        }
        let what = format!("{size} nodes after {going} went and {going} came");
        watch_within_ceiling(&fleet, &nodes, 150, &what).await;
        until_settled(&nodes, Duration::from_secs(60)).await;
        assert_accounts_balance(&fleet, &what).await;
        let maxima: Vec<_> = nodes
            .iter()
            .map(|node| u32::try_from(node.most).unwrap())
            .collect();
        let fair = fair_share(i64::try_from(CEILING).unwrap(), &maxima);
        for node in &nodes {
            assert_eq!(node.view().fair_share, fair, "{what}");
        }
    }
}

// Feature: dsql-healthy-connections, Property 10: Every node reaches its fair share
#[tokio::test(start_paused = true)]
async fn a_node_joining_a_full_fleet_reaches_its_fair_share() {
    for size in FLEETS {
        let fleet = Fleet::new();
        let half = size / 2;
        // The first half fills the whole ceiling between them.
        let mut nodes = fleet.start_nodes(half, CEILING).await;
        until_settled(&nodes, Duration::from_secs(200)).await;
        let what = format!("{size} nodes");
        assert_accounts_balance(&fleet, &what).await;
        assert!(
            total_held(&nodes) >= CEILING - half,
            "{what}: the first half holds {}",
            total_held(&nodes)
        );

        // The second half joins. Every fifth of them is held by its process
        // to a third of an even share, so the others' share is larger.
        let even = CEILING / size;
        for index in half..size {
            let most = if index % 5 == 0 { even / 3 } else { CEILING };
            nodes.push(fleet.start_node(index, most).await);
        }
        let maxima: Vec<_> = nodes
            .iter()
            .map(|node| u32::try_from(node.most).unwrap())
            .collect();
        let fair = fair_share(i64::try_from(CEILING).unwrap(), &maxima);
        assert!(fair > u32::try_from(even).unwrap(), "{what}");
        // Every connection above a share is idle, so each joining node
        // allocates its share within a few refreshes, long before it can
        // open what it allocated.
        let allocated = until(
            || {
                nodes
                    .iter()
                    .all(|node| node.view().allocation >= node.share())
            },
            Duration::from_secs(30),
        )
        .await;
        assert!(
            allocated <= Duration::from_secs(5),
            "{what}: the joining nodes allocated their shares after {allocated:?}"
        );
        until_settled(&nodes, Duration::from_secs(300)).await;
        assert_accounts_balance(&fleet, &what).await;
        for node in &nodes {
            let view = node.view();
            assert_eq!(view.fair_share, fair, "{what}");
            assert_eq!(view.allocation, node.share(), "{what}, node {}", node.index);
        }
        assert_eq!(fleet.cluster.refused(), (0, 0), "{what}");
    }
}

// Feature: dsql-healthy-connections, Property 11: Demand moves only spare connections
#[tokio::test(start_paused = true)]
async fn demand_takes_only_spare_connections_and_never_one_in_use() {
    for size in FLEETS {
        let fleet = Fleet::new();
        let even = CEILING / size;
        // Node 0's process allows twice an even share; the others would take
        // the whole ceiling.
        let mut nodes = vec![fleet.start_node(0, 2 * even).await];
        for index in 1..size {
            nodes.push(fleet.start_node(index, CEILING).await);
        }
        until_settled(&nodes, Duration::from_secs(200)).await;
        let what = format!("{size} nodes");
        let fair = nodes[0].view().fair_share;
        assert_eq!(fair, u32::try_from(even).unwrap(), "{what}");

        // Node 0's callers take every connection it holds, and more wait.
        let waiting = nodes[0].hold_every_connection();
        let mut earlier = allocations(&nodes);
        let mut held_by_0 = nodes[0].held();
        let mut most_by_0 = earlier[0];
        // Then one node leaves, and the connections it held are spare.
        for second in 0..180 {
            if second == 90 {
                assert!(nodes.pop().unwrap().ledger.leave().await.unwrap());
                earlier.pop();
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
            let now = allocations(&nodes);
            // No connection in use is taken from node 0.
            assert!(
                nodes[0].held() >= held_by_0,
                "{what}: node 0 lost a connection in use"
            );
            held_by_0 = nodes[0].held();
            assert!(
                usize::try_from(now[0]).unwrap() >= held_by_0,
                "{what}: node 0's allocation fell below the connections it uses"
            );
            most_by_0 = most_by_0.max(now[0]);
            // An idle node gives connections up only above its fair share.
            for ((node, before), after) in nodes.iter().zip(&earlier).zip(&now).skip(1) {
                assert!(
                    after >= before || *after >= node.view().fair_share,
                    "{what}: node {} gave up connections below its fair share",
                    node.index
                );
            }
            if second < 90 {
                // With every connection within a node's share, there is
                // nothing spare to move.
                assert_eq!(
                    now[0], fair,
                    "{what}: node 0's demand took another node's share"
                );
            }
            assert!(total_held(&nodes) <= CEILING, "{what}");
            assert_eq!(fleet.cluster.refused(), (0, 0), "{what}");
            earlier = now;
        }
        // The leaver's connections were spare, and node 0's callers waited
        // for them.
        assert!(
            most_by_0 > fair,
            "{what}: node 0 never allocated beyond {fair} while its callers waited"
        );
        assert!(
            most_by_0 <= u32::try_from(2 * even).unwrap(),
            "{what}: node 0 allocated past its process's maximum"
        );

        // The callers give every connection back, and every node reaches its
        // share of the smaller fleet. Node 0 keeps what it took beyond its
        // share only while no node is short of its own.
        nodes[0].give_every_connection_back(waiting);
        until_settled(&nodes, Duration::from_secs(300)).await;
        assert_accounts_balance(&fleet, &what).await;
        assert!(
            nodes[0].view().allocation <= u32::try_from(2 * even).unwrap(),
            "{what}: node 0 allocated past its process's maximum"
        );
    }
}

// Feature: dsql-healthy-connections, Property 17: Replacement runs at an even pace, replacement first
#[tokio::test(start_paused = true)]
async fn a_fleet_renews_its_connections_at_an_even_pace_within_its_allocations() {
    // A tenth of the reservoir's lifetime, so a whole lifetime passes in five
    // minutes of the fleet's time, with turns ten times as frequent as at
    // the real lifetime: 30 a second across the fleet.
    let lifetime = LIFETIME / 10;
    // Bookings at the `Rotation` priority wait behind no one at this pace, so
    // a turn ends one connect after it was due, give or take the ledger's
    // refresh.
    let slack = CONNECT_LATENCY + Duration::from_secs(1);
    for size in FLEETS {
        let fleet = Fleet::new();
        let mut nodes = Vec::with_capacity(size);
        for index in 0..size {
            nodes.push(fleet.start_rotating_node(index, CEILING, lifetime).await);
        }
        until_settled(&nodes, Duration::from_secs(300)).await;
        let what = format!("{size} nodes");
        let held: Vec<_> = nodes.iter().map(Node::held).collect();
        let mut floors = held.clone();
        let started = Instant::now();
        for _ in 0..lifetime.as_secs() {
            tokio::time::sleep(Duration::from_secs(1)).await;
            for (node, floor) in nodes.iter().zip(&mut floors) {
                // Each replacement is held before the connection it replaces
                // is retired, so a node never dips.
                let now = node.held();
                assert!(
                    now >= *floor,
                    "{what}, node {}: {now} after {floor}",
                    node.index
                );
                *floor = now;
            }
            assert!(fleet.cluster.open() <= CEILING, "{what}");
        }
        let ended = Instant::now();
        assert_eq!(fleet.cluster.refused(), (0, 0), "{what}");
        for (node, held) in nodes.iter().zip(&held) {
            let what = format!("{what}, node {}", node.index);
            let turns: Vec<_> = node
                .turns
                .lock()
                .unwrap()
                .iter()
                .filter(|(at, _)| (started..ended).contains(at))
                .copied()
                .collect();
            // The refiller kept a place for every replacement, and the ledger
            // booked each one.
            // The refiller kept a place for every replacement, and the ledger
            // booked each one. A node that held its whole limit when a
            // release left it there retires one connection on its next turn,
            // to keep a place from then on.
            let trimmed = turns
                .iter()
                .filter(|(_, turn)| *turn == Turn::Trimmed)
                .count();
            assert!(
                trimmed <= 1
                    && turns
                        .iter()
                        .all(|(_, turn)| matches!(turn, Turn::Rotated | Turn::Trimmed)),
                "{what}: {turns:?}"
            );
            // One turn every lifetime / held: the node renewed each of its
            // connections once in the lifetime.
            assert!(
                (held - 1..=held + 1).contains(&turns.len()),
                "{what}: {} turns for {held} connections",
                turns.len()
            );
            // At an even pace: the k-th turn ends k intervals after the
            // first, however long each took, so the node never falls behind
            // nor catches up in a burst.
            let interval = turn_interval(lifetime, *held);
            let first = turns[0].0;
            for (k, (at, _)) in turns.iter().enumerate() {
                let due = first + interval * u32::try_from(k).unwrap();
                assert!(
                    *at + slack >= due && *at <= due + slack,
                    "{what}: turn {k} ended {:?} after the first, due at {:?}",
                    *at - first,
                    due - first
                );
            }
        }
    }
}

// Feature: dsql-healthy-connections, Property 22: Serving starts with one connection per class
#[tokio::test(start_paused = true)]
async fn every_node_of_a_fleet_started_at_once_holds_its_starting_connections_first() {
    for size in FLEETS {
        let fleet = Fleet::new();
        let started = Instant::now();
        let nodes = fleet.start_nodes(size, CEILING).await;
        let what = format!("{size} nodes");
        let mut ready_at = vec![None; size];
        until(
            || {
                for (node, ready_at) in nodes.iter().zip(&mut ready_at) {
                    if ready_at.is_none() && node.held() >= MIN_TARGET {
                        *ready_at = Some(Instant::now());
                    }
                }
                ready_at.iter().all(Option::is_some)
            },
            WARMUP_TIMEOUT,
        )
        .await;
        // A node asks at `Needed` until it holds a connection for every
        // class, ahead of the refills of nodes that already do, so the whole
        // fleet can serve within a few seconds and long before it has
        // filled.
        let last = ready_at.iter().flatten().max().unwrap();
        assert!(
            *last - started <= Duration::from_secs(10),
            "{what}: the last node held its starting connections after {:?}",
            *last - started
        );
        assert!(
            total_held(&nodes) < CEILING / 2,
            "{what}: the fleet held {} by then",
            total_held(&nodes)
        );
        // The refillers keep filling afterwards.
        until_settled(&nodes, Duration::from_secs(300)).await;
        assert_eq!(fleet.cluster.refused(), (0, 0), "{what}");
    }
}
