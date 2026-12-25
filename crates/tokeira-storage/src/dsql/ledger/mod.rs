//! The fleet-wide ledger of DSQL connections.
//!
//! DSQL's connection quotas belong to the cluster, not to any one engine
//! process: 100 new connections a second with a burst of 1,000, and 10,000
//! held (adjustable). Every process that opens connections to a cluster books
//! them from one ledger, so the fleet as a whole keeps within those quotas
//! however many processes it runs, and a refusal from DSQL stops every
//! process's new connections at once rather than each one learning it alone.
//!
//! The ledger keeps three kinds of item, per DSQL endpoint, in DynamoDB (or,
//! for an embedded engine that owns its cluster alone, in its own memory):
//!
//! - the rate item, which paces new connections (see `policy::rate`);
//! - the count item, which bounds the connections the fleet holds (see
//!   `policy::count`);
//! - shard items holding one entry per live process.
//!
//! [`item`] is the meaning both stores give the items and their conditional
//! updates; [`policy`] is every decision, pure; [`store`] holds the items.
//!
//! [`Ledger`] is one process's use of the ledger. It applies the policy to the
//! store and publishes the node's view of the fleet: what it may hold, how
//! fast the fleet may open connections, and whether a pause is under way. Its
//! refresh loop reads every item once a refresh interval, sweeps lapsed
//! entries, corrects a count that doesn't add up, renews this node's entry and
//! moves its allocation as the policy decides; the reservoir books each new
//! connection through [`Ledger::admit`] and reports how the connect ended
//! through the [`Admission`].
//!
//! While the store is out of reach, a node that has read the fleet books from
//! a process-local ledger at its share of the fleet's pace and within its
//! last allocation, and charges the fleet's rate item for what it opened once
//! the store answers. It stays out of reach until a refresh in which every call
//! succeeds and nothing is left to charge, so also while it answers reads and
//! fails some writes. A node that has never read the fleet opens nothing.

pub(crate) mod clock;
pub(crate) mod item;
pub(crate) mod policy;
pub(crate) mod store;

#[cfg(test)]
mod dynamodb_tests;
#[cfg(test)]
mod policy_tests;
#[cfg(test)]
mod store_tests;
#[cfg(test)]
pub(super) mod tests;

use std::{
    fmt,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use tokio::{
    runtime::Handle,
    sync::{Mutex as AsyncMutex, watch},
    task::JoinHandle,
};

#[cfg(any(test, feature = "dsql-integration"))]
use self::clock::VirtualWallClock;
pub(crate) use self::policy::{
    count::{LimitSource, NodeUse},
    rate::{Hold, Priority, Refusal},
};
use self::{
    clock::{SystemWallClock, WallClock},
    policy::{
        LocalAdmission, LocalLedger,
        count::{
            CountField, CountItem, Decision, EntryUpdate, Fleet, LAPSE_FLOOR_US, LimitInUse, Mark,
            Miscount, NodeEntry, Sweep, ceiling_target, decide, lapse_us, mark_until_us,
            plan_allocate, plan_ceiling_recovery, plan_count_refusal, plan_create, plan_limit,
            plan_mark, plan_register, plan_release, plan_sweeps, refresh_interval_us, shard_of,
        },
        rate::{
            ADMISSION_ATTEMPTS, AdmissionPlan, Booking, ITEM_TTL_SECONDS, NodeId, PROBE_TIMEOUT_US,
            Pace, ProbeOutcome, ProbeResult, RateField, RateItem, Request, SECOND_US, level_of,
            next_ask_us, paused_until, plan_admission, plan_charge, plan_level_recovery,
            plan_probe_result, plan_refusal,
        },
    },
    store::{
        DynamoDbLedgerStore, InProcessLedgerStore, LedgerStore, LedgerStoreError, Snapshot, Swept,
        back_off,
    },
};
#[cfg(any(test, feature = "dsql-integration"))]
use super::quota::TestQuota;
use super::quota::{QUOTA_CODE, QuotaReader, ServiceQuotasReader, next_read_in};
use crate::metrics;

/// The longest a quota read may take before it counts as failed. A read
/// normally answers in a few hundred milliseconds; this bounds what a Service
/// Quotas endpoint out of reach adds to a node's start.
const QUOTA_CALL_TIMEOUT: Duration = Duration::from_secs(2);

/// How often a node that leaves asks the store to take it out, and the longest
/// pause after the first refusal; the longest doubles with each refusal. Every
/// departure writes the one count item, so nodes that stop together refuse each
/// other, and a pause of random length parts them. The pauses come to 3.1 s at
/// most, inside the five seconds that a stopping node gives its departure.
const LEAVE_ATTEMPTS: u32 = 6;
const LEAVE_PAUSE: Duration = Duration::from_millis(100);

/// A probe's connect must end within this, or it counts as unanswered.
pub(crate) const PROBE_TIMEOUT: Duration = Duration::from_micros(PROBE_TIMEOUT_US as u64);

/// The node's view of the fleet, published on every refresh and every change.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct LedgerView {
    /// The cluster connection limit in use.
    pub(crate) limit: u32,
    pub(crate) limit_source: LimitSource,
    /// The fleet ceiling: the most connections the fleet holds.
    pub(crate) ceiling: u32,
    /// The connections the fleet holds, summed over the live entries.
    pub(crate) fleet_held: u32,
    /// Live entries, this node's included.
    pub(crate) nodes: u32,
    /// The fair share: the ceiling shared evenly, after each node whose
    /// process allows less is counted at what it allows. A node whose own
    /// process allows less holds less, and says so.
    pub(crate) fair_share: u32,
    /// Live entries held below the fair share by their process, this node's
    /// included.
    pub(crate) capped: u32,
    /// What this node may hold now.
    pub(crate) allocation: u32,
    /// New connections a second, fleet-wide.
    pub(crate) learned_rate: f64,
    pub(crate) learned_burst: u32,
    pub(crate) paused_until: Option<SystemTime>,
    /// False while the store is out of reach, or before it first answers.
    pub(crate) reachable: bool,
}

/// Why [`Ledger::admit`] booked nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Withheld {
    /// A pause is under way.
    Paused,
    /// Another node's probe is in flight.
    Probing,
    /// The open burst is spent past the priority's lead.
    Spent,
    /// The node holds a place behind the front of the priority's line.
    Behind,
    /// This node's last booking at the priority has not yet come due.
    Turn,
    /// Every attempt met an item another node had just changed.
    Contended,
    /// Out of reach, the node holds its whole last allocation.
    Full,
    /// The store has never answered this node.
    Unread,
}

impl From<Hold> for Withheld {
    fn from(hold: Hold) -> Self {
        match hold {
            Hold::Paused => Self::Paused,
            Hold::Probing => Self::Probing,
            Hold::Spent => Self::Spent,
            Hold::Behind => Self::Behind,
        }
    }
}

/// Nothing was booked; the caller asks again after `retry_in`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct NotAdmitted {
    pub(crate) reason: Withheld,
    pub(crate) retry_in: Duration,
}

impl NotAdmitted {
    fn new(reason: Withheld, until_us: i64, now_us: i64) -> Self {
        Self {
            reason,
            retry_in: Duration::from_micros(u64::try_from(until_us - now_us).unwrap_or(0)),
        }
    }
}

/// One process's use of the fleet's connection ledger. Cloning shares it; the
/// refresh loop stops when the last clone drops.
#[derive(Clone, Debug)]
pub(crate) struct Ledger {
    shared: Arc<Shared>,
    _refresher: Arc<Refresher>,
}

/// Aborts the refresh loop when the last `Ledger` drops. The loop holds the
/// shared state but not this, so the two do not keep each other alive.
#[derive(Debug)]
struct Refresher(JoinHandle<()>);

impl Drop for Refresher {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[derive(Debug)]
struct Shared {
    node: NodeId,
    endpoint: String,
    store: Arc<dyn LedgerStore>,
    clock: Arc<dyn WallClock>,
    quota: Arc<dyn QuotaReader>,
    /// Never held across an await.
    state: Mutex<State>,
    /// The node's asking at each priority. Each is held for the whole of an
    /// admission, its wait for the booked time included, so a node holds at
    /// most one booking and one place per priority.
    asks: [AsyncMutex<Asking>; 3],
    /// Serializes changes to this node's allocation and entry: allocating,
    /// releasing and renewing each read the allocation the others wrote.
    allocating: AsyncMutex<()>,
    view: watch::Sender<LedgerView>,
}

#[derive(Debug)]
struct State {
    /// The node's latest view of the rate item: the latest read, or the item
    /// a conditional update returned.
    rate: RateItem,
    count: CountItem,
    /// Other nodes' live entries, as the latest read found them.
    others: Vec<NodeEntry>,
    /// Set while the count and the entries this node reads don't add up.
    miscount: Option<Miscount>,
    read_once: bool,
    /// Set while the store is out of reach: from the first call that failed
    /// until a refresh in which every call succeeds and nothing is left to charge.
    local: Option<LocalLedger>,
    unread_warned: bool,
    /// The connections the count item has allocated to this node.
    allocation: u32,
    /// The part of the allocation the policy asked back and the node has not
    /// yet released. The view offers `allocation - release`, so the reservoir
    /// retires down to it before the allocation is released.
    release: u32,
    registered: bool,
    /// The count item's `ceiling_at_us` when this node last allocated there to
    /// register.
    allocated_under_us: i64,
    /// The node has left the fleet, and never registers again.
    left: bool,
    /// The expiry of this node's entry as last written.
    expires_us: i64,
    usage: NodeUse,
    /// The latest change to the allocation: it changes at most once a
    /// refresh interval.
    changed_at_us: i64,
    limit: LimitInUse,
    next_quota_us: i64,
    /// The fair share last logged.
    fair_share: u32,
}

impl State {
    fn nodes(&self) -> u32 {
        u32::try_from(self.others.len())
            .unwrap_or(u32::MAX)
            .saturating_add(1)
    }

    fn fleet(&self) -> Fleet {
        let maxima: Vec<u32> = self
            .others
            .iter()
            .map(|entry| entry.usage.most)
            .chain([self.usage.most])
            .collect();
        Fleet::from_item(&self.count, &maxima)
    }

    /// What the node may hold now: its allocation, less what it is to release.
    ///
    /// A node without an entry has no allocation. It keeps the connections it
    /// holds, as it last reported them, and never has more until it is registered
    /// again. The fleet's total can't grow by that: these connections are open
    /// already, and registering allocates for them, however few are unallocated.
    fn offered(&self) -> u32 {
        if self.registered {
            self.allocation.saturating_sub(self.release)
        } else {
            self.usage.held
        }
    }

    fn fleet_held(&self, mine: u32) -> u32 {
        self.others
            .iter()
            .fold(mine, |held, entry| held.saturating_add(entry.usage.held))
    }
}

/// A booked connection that may now be opened.
///
/// When it is the probe, its connect must end within [`PROBE_TIMEOUT`], and
/// how it ended is reported through [`Admission::succeeded`] or
/// [`Admission::refused`]; dropping an unreported probe frees it as
/// unanswered, so the next node that asks takes it.
#[must_use = "an admission reports how its connect ended"]
#[derive(Debug)]
pub(crate) struct Admission {
    shared: Arc<Shared>,
    probe: Option<PendingProbe>,
}

#[derive(Clone, Copy, Debug)]
struct PendingProbe {
    until_us: i64,
    /// Taken from the process-local ledger while the store was out of reach.
    local: bool,
}

impl Admission {
    /// Whether this connect is the probe that ends a pause.
    pub(crate) fn is_probe(&self) -> bool {
        self.probe.is_some()
    }

    /// The connect connected.
    pub(crate) async fn succeeded(mut self) {
        if let Some(pending) = self.probe.take() {
            self.shared
                .probe_result(pending, ProbeOutcome::Connected)
                .await;
        }
    }

    /// DSQL refused the connect for one of its limits, while this node held
    /// `held_now` connections.
    pub(crate) async fn refused(mut self, refusal: Refusal, held_now: u32) {
        match self.probe.take() {
            Some(pending) => {
                metrics::record_dsql_connection_refusal(&self.shared.endpoint, refusal.sqlstate());
                self.shared
                    .probe_result(pending, ProbeOutcome::Refused(refusal))
                    .await;
                if refusal == Refusal::Count {
                    self.shared.count_refusal(held_now).await;
                }
                self.shared.publish();
            }
            None => self.shared.refused(refusal, held_now).await,
        }
    }
}

impl Drop for Admission {
    fn drop(&mut self) {
        // A probe dropped without a result timed out or failed before DSQL
        // answered: free it at once rather than after its deadline.
        if let Some(pending) = self.probe.take()
            && let Ok(runtime) = Handle::try_current()
        {
            let shared = Arc::clone(&self.shared);
            runtime.spawn(async move {
                shared.probe_result(pending, ProbeOutcome::Unanswered).await;
            });
        }
    }
}

/// What a node knows of its own asking at one priority.
#[derive(Debug)]
struct Asking {
    /// When the node may next ask: once its last booking has come due.
    next_us: i64,
    /// The node's place in the priority's line, if it holds one.
    place: Option<Place>,
}

impl Asking {
    const fn new() -> Self {
        Self {
            next_us: i64::MIN,
            place: None,
        }
    }
}

/// A place in a line, and when the node took it.
#[derive(Clone, Copy, Debug)]
struct Place {
    number: i64,
    taken_us: i64,
}

/// What an admission update does, once it applies.
#[derive(Debug)]
enum Pending {
    Book(Booking),
    Probe { until_us: i64 },
    Join,
    Skip,
}

/// A booking, before the wait for its time.
#[derive(Clone, Copy, Debug)]
struct Granted {
    booked_us: i64,
    scheduled_us: i64,
    interval_us: i64,
    probe: Option<PendingProbe>,
}

impl Ledger {
    /// The ledger for the DSQL cluster at `endpoint`, over `store`.
    ///
    /// It reads the cluster's quota and the store once before it returns, so
    /// a node that can read the store starts with its fair share allocated. A
    /// store that does not answer leaves the node opening nothing until it
    /// does; the refresh loop keeps asking.
    pub(crate) async fn start(
        endpoint: &str,
        store: Arc<dyn LedgerStore>,
        clock: Arc<dyn WallClock>,
        quota: Arc<dyn QuotaReader>,
    ) -> Self {
        let now = clock.now_us();
        let limit = LimitInUse::default();
        let state = State {
            rate: RateItem::default(),
            count: CountItem::default(),
            others: Vec::new(),
            miscount: None,
            read_once: false,
            local: None,
            unread_warned: false,
            allocation: 0,
            release: 0,
            registered: false,
            allocated_under_us: i64::MIN,
            left: false,
            expires_us: 0,
            usage: NodeUse::default(),
            changed_at_us: i64::MIN,
            limit,
            next_quota_us: now,
            fair_share: 0,
        };
        let shared = Arc::new(Shared {
            node: NodeId::random(),
            endpoint: endpoint.to_owned(),
            store,
            clock,
            quota,
            view: watch::channel(Shared::view_of(&state, now)).0,
            state: Mutex::new(state),
            asks: [
                AsyncMutex::new(Asking::new()),
                AsyncMutex::new(Asking::new()),
                AsyncMutex::new(Asking::new()),
            ],
            allocating: AsyncMutex::new(()),
        });
        shared.read_quota().await;
        shared.refresh().await;
        let refresher = tokio::spawn(refresh_loop(Arc::clone(&shared)));
        Self {
            shared,
            _refresher: Arc::new(Refresher(refresher)),
        }
    }

    pub(crate) fn view(&self) -> watch::Receiver<LedgerView> {
        self.shared.view.subscribe()
    }

    /// The DSQL endpoint whose connections this ledger books, which labels
    /// every metric about them.
    pub(crate) fn endpoint(&self) -> &str {
        &self.shared.endpoint
    }

    /// Book one new connection, waiting at most the priority's lead (1 s for
    /// `Needed`, 100 ms otherwise) for its time to come.
    pub(crate) async fn admit(&self, priority: Priority) -> Result<Admission, NotAdmitted> {
        self.shared.admit(priority).await
    }

    /// Allocate `wanted` more connections, up to what the policy allows now;
    /// `waiting` says callers wait with every connection in use. Returns the
    /// number allocated. Once asked, it runs to its end, even if the caller is
    /// cut.
    pub(crate) async fn grow(&self, wanted: u32, waiting: bool) -> u32 {
        let shared = Arc::clone(&self.shared);
        // In a task of its own: a stop cuts the reservoir's tasks, and a cut
        // between the allocation and its answer would leave connections
        // allocated that this node doesn't know of, so that `leave` could not
        // return them. `leave` waits for the lock that the task holds. The task
        // gives no answer only when the process ends.
        tokio::spawn(async move { shared.grow(wanted, waiting).await })
            .await
            .unwrap_or(0)
    }

    /// Report this node's use, for its entry.
    pub(crate) fn report_use(&self, usage: NodeUse) {
        self.shared.lock().usage = usage;
    }

    /// Remove this node's entry and release its allocation, as a process does
    /// when it stops, so the fleet need not wait for the entry to lapse. The
    /// node stays away for good.
    ///
    /// Returns whether the entry is gone, which it also is if another node swept
    /// it before. The store refuses a departure that meets another write, so
    /// this asks a few times, pausing in between; `false` means that it refused
    /// every time. A store that fails is not asked again: its client has
    /// already retried what can be retried.
    pub(crate) async fn leave(&self) -> Result<bool, LedgerStoreError> {
        self.shared.leave().await
    }
}

impl Ledger {
    /// The ledger `tokeirad` uses: the fleet's items in the DynamoDB `table`,
    /// and the quota of the cluster at `endpoint` read in its `region`, on
    /// the system clock.
    pub(crate) async fn in_dynamodb(
        dynamodb: aws_sdk_dynamodb::Client,
        table: &str,
        endpoint: &str,
        region: &str,
    ) -> Self {
        let quota = Arc::new(ServiceQuotasReader::from_default_chain(region).await);
        let store = Arc::new(DynamoDbLedgerStore::new(dynamodb, table, endpoint));
        Self::start(endpoint, store, Arc::new(SystemWallClock), quota).await
    }

    /// The ledger an embedded engine uses. Its owner claim makes it the only
    /// engine on the cluster, so the items live in its memory; the quota is
    /// read with the credentials its connections sign with.
    pub(crate) async fn in_memory(endpoint: &str, region: &str) -> Self {
        let quota = Arc::new(ServiceQuotasReader::from_default_chain(region).await);
        let store = Arc::new(InProcessLedgerStore::default());
        Self::start(endpoint, store, Arc::new(SystemWallClock), quota).await
    }

    /// A ledger of its own in memory, reading the small limit every test
    /// process reads ([`super::quota::TEST_CONNECTION_LIMIT`]), on a clock that
    /// follows Tokio's, so tests on paused time advance it.
    #[cfg(any(test, feature = "dsql-integration"))]
    pub(crate) async fn alone_for_tests(endpoint: &str) -> Self {
        Self::start(
            endpoint,
            Arc::new(InProcessLedgerStore::default()),
            Arc::new(VirtualWallClock::at(SystemWallClock.now_us())),
            Arc::new(TestQuota),
        )
        .await
    }
}

/// When a node told to wait for `hold` until `until_us` asks again.
///
/// A probe's deadline bounds only a hung connect: a probe normally ends
/// within one connect's time. Waiting out the deadline would hold every
/// node's new connections, the prober's own included, for up to
/// [`PROBE_TIMEOUT`] after a probe that connected at once, so a node waiting
/// on a probe asks again within a refresh interval. That costs each waiting
/// node at most one read of the rate item a refresh interval, the pace its
/// refresh loop already reads the store at.
fn ask_again_us(hold: Hold, until_us: i64, now_us: i64, nodes: u32) -> i64 {
    match hold {
        Hold::Probing => until_us.min(now_us.saturating_add(refresh_interval_us(nodes))),
        Hold::Paused | Hold::Spent | Hold::Behind => until_us,
    }
}

async fn refresh_loop(shared: Arc<Shared>) {
    loop {
        let interval = {
            let state = shared.lock();
            refresh_interval_us(state.nodes())
        };
        tokio::time::sleep(Duration::from_micros(u64::try_from(interval).unwrap_or(0))).await;
        shared.refresh().await;
        let quota_due = shared.lock().next_quota_us <= shared.clock.now_us();
        if quota_due {
            shared.read_quota().await;
        }
    }
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, State> {
        // No code holding the lock awaits or panics part-way through a
        // change, so a poisoned lock still guards a whole state.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn view_of(state: &State, now_us: i64) -> LedgerView {
        let read = state.count.has(CountField::Ceiling);
        let (limit, limit_source) = if read {
            (
                u32::try_from(state.count.get(CountField::Limit)).unwrap_or(0),
                LimitSource::from_raw(state.count.get(CountField::LimitSource)),
            )
        } else {
            (state.limit.limit(), state.limit.source())
        };
        let ceiling = if read {
            state.count.get(CountField::Ceiling)
        } else {
            ceiling_target(limit)
        };
        let pace = Pace::learned(level_of(&state.rate));
        let fleet = state.fleet();
        LedgerView {
            limit,
            limit_source,
            ceiling: u32::try_from(ceiling.max(0)).unwrap_or(u32::MAX),
            fleet_held: state.fleet_held(state.usage.held),
            nodes: state.nodes(),
            fair_share: fleet.fair_share,
            capped: fleet.capped,
            allocation: if state.read_once { state.offered() } else { 0 },
            learned_rate: pace.rate,
            learned_burst: pace.burst,
            paused_until: paused_until(&state.rate, now_us)
                .map(|until| UNIX_EPOCH + Duration::from_micros(u64::try_from(until).unwrap_or(0))),
            reachable: state.read_once && state.local.is_none(),
        }
    }

    /// Publish the node's view, and log a change of its fair share.
    fn publish(&self) {
        let now = self.clock.now_us();
        let view = {
            let mut state = self.lock();
            let view = Self::view_of(&state, now);
            if state.read_once && view.fair_share != state.fair_share {
                state.fair_share = view.fair_share;
                tracing::info!(
                    endpoint = %self.endpoint,
                    fair_share = view.fair_share,
                    nodes = view.nodes,
                    capped = view.capped,
                    ceiling = view.ceiling,
                    "this node's fair share of DSQL connections is now {}: the fleet ceiling of {} \
                     over {} nodes, {} of them held below it by their process limits",
                    view.fair_share,
                    view.ceiling,
                    view.nodes,
                    view.capped
                );
            }
            view
        };
        metrics::record_dsql_connection_ledger(metrics::DsqlLedgerGauges {
            endpoint: &self.endpoint,
            limit: view.limit,
            limit_source: view.limit_source.label(),
            ceiling: view.ceiling,
            fleet_held: view.fleet_held,
            learned_rate: view.learned_rate,
            learned_burst: view.learned_burst,
            reachable: view.reachable,
        });
        self.view.send_if_modified(|current| {
            let changed = *current != view;
            *current = view;
            changed
        });
    }

    /// Take a store answer as the node's view of the rate item.
    fn adopt_rate(&self, item: &RateItem) {
        self.lock().rate = item.clone();
    }

    /// The store failed past the SDK's retries. A node that has read the fleet
    /// books from a process-local ledger until [`Self::end_outage`]; one that
    /// never has opens nothing, and warns once, naming the table.
    fn lose_store(&self, error: &dyn fmt::Display) {
        let mut state = self.lock();
        if !state.read_once {
            if !state.unread_warned {
                state.unread_warned = true;
                tracing::warn!(
                    endpoint = %self.endpoint,
                    location = self.store.location(),
                    error = %error,
                    "the DSQL connection ledger in {} has not answered this node yet, so it opens \
                     no DSQL connections until it does. Check that the table exists in the \
                     cluster's Region and that the engine may read and write it",
                    self.store.location()
                );
            }
            return;
        }
        if state.local.is_none() {
            let nodes = state.nodes();
            let allocation = state.offered();
            state.local = Some(LocalLedger::new(&state.rate, nodes));
            tracing::warn!(
                endpoint = %self.endpoint,
                location = self.store.location(),
                error = %error,
                nodes,
                allocation,
                "the DSQL connection ledger in {} is out of reach. Until it answers, this node \
                 opens connections at its share of the fleet's pace ({} nodes) and holds at \
                 most its last allocation of {}",
                self.store.location(),
                nodes,
                allocation
            );
        }
    }

    async fn admit(self: &Arc<Self>, priority: Priority) -> Result<Admission, NotAdmitted> {
        let mut asking = self.asks[priority.index()].lock().await;
        let now = self.clock.now_us();
        if now < asking.next_us {
            return Err(NotAdmitted::new(Withheld::Turn, asking.next_us, now));
        }
        // The rate item expires after an idle hour and its lines start again
        // from nothing, so a place older than that may number a place another
        // node now holds. Any ask writes the item, so a place that old means
        // this node has not asked since; it is no place.
        if asking
            .place
            .is_some_and(|place| now - place.taken_us >= ITEM_TTL_SECONDS * SECOND_US)
        {
            asking.place = None;
        }
        let (read_once, local) = {
            let state = self.lock();
            (state.read_once, state.local.is_some())
        };
        let outcome = if !read_once {
            self.lose_store(&"no read of it has succeeded yet");
            Err(NotAdmitted::new(
                Withheld::Unread,
                now + refresh_interval_us(1),
                now,
            ))
        } else if local {
            self.admit_local(priority, now)
        } else {
            match self.admit_fleet(priority, &mut asking.place).await {
                Ok(outcome) => outcome,
                Err(error) => {
                    self.lose_store(&error);
                    self.admit_local(priority, self.clock.now_us())
                }
            }
        };
        self.publish();
        let granted = outcome?;
        asking.next_us = next_ask_us(granted.booked_us, granted.scheduled_us, granted.interval_us);
        metrics::record_dsql_connection_admission(&self.endpoint, priority.label());
        let wait = granted.scheduled_us - self.clock.now_us();
        if wait > 0 {
            tokio::time::sleep(Duration::from_micros(wait.unsigned_abs())).await;
        }
        Ok(Admission {
            shared: Arc::clone(self),
            probe: granted.probe,
        })
    }

    /// Book from the fleet's rate item. A failed condition returns the item
    /// as stored, which corrects the view for the next attempt. A join or a
    /// skip is a step towards a booking: the node plans again from the item
    /// it returns, and both count among the attempts.
    async fn admit_fleet(
        &self,
        priority: Priority,
        place: &mut Option<Place>,
    ) -> Result<Result<Granted, NotAdmitted>, LedgerStoreError> {
        let mut view = self.lock().rate.clone();
        let mut fresh = false;
        let mut attempts = 0;
        loop {
            let now = self.clock.now_us();
            let request = Request {
                priority,
                node: self.node,
                now_us: now,
                share: 1,
                place: place.map(|place| place.number),
            };
            let (update, pending) = match plan_admission(&view, request) {
                AdmissionPlan::Wait { until_us, hold } => {
                    if fresh {
                        let nodes = self.lock().nodes();
                        return Ok(Err(NotAdmitted::new(
                            hold.into(),
                            ask_again_us(hold, until_us, now, nodes),
                            now,
                        )));
                    }
                    // A wait checks nothing, and a stale view can lengthen
                    // one as well as shorten it (an old last admission reads
                    // as a quiet second, and the smaller burst as spent), so
                    // the node waits only on a view it has just read.
                    view = self.store.read_rate().await?;
                    self.adopt_rate(&view);
                    fresh = true;
                    continue;
                }
                AdmissionPlan::Book(booking) => (booking.update.clone(), Pending::Book(booking)),
                AdmissionPlan::Probe { update, until_us } => (update, Pending::Probe { until_us }),
                AdmissionPlan::Join(update) => (update, Pending::Join),
                AdmissionPlan::Skip(update) => (update, Pending::Skip),
            };
            if attempts == ADMISSION_ATTEMPTS {
                let interval = Pace::of(&view, 1).interval_us;
                return Ok(Err(NotAdmitted::new(
                    Withheld::Contended,
                    now + interval,
                    now,
                )));
            }
            attempts += 1;
            let written = self.store.update_rate(&update).await?;
            self.adopt_rate(&written.item);
            view = written.item;
            fresh = true;
            if !written.applied {
                continue;
            }
            let granted = match pending {
                Pending::Book(booking) => {
                    // A booking from the front used the place; one from an
                    // empty line had none.
                    *place = None;
                    Granted {
                        booked_us: now,
                        scheduled_us: booking.scheduled_us(&view),
                        interval_us: booking.interval_us,
                        probe: None,
                    }
                }
                Pending::Probe { until_us } => Granted {
                    booked_us: now,
                    scheduled_us: now,
                    interval_us: Pace::of(&view, 1).interval_us,
                    probe: Some(PendingProbe {
                        until_us,
                        local: false,
                    }),
                },
                Pending::Join => {
                    // The join added one to the line's end, and the item it
                    // returns is the line just after it.
                    *place = Some(Place {
                        number: view.get(RateField::LineEnd(priority)),
                        taken_us: now,
                    });
                    continue;
                }
                Pending::Skip => {
                    tracing::debug!(
                        endpoint = %self.endpoint,
                        priority = priority.label(),
                        "skipped the front of the DSQL connection ledger's line, whose node \
                         stopped asking"
                    );
                    continue;
                }
            };
            return Ok(Ok(granted));
        }
    }

    /// Book from the process-local ledger, while the store is out of reach.
    fn admit_local(&self, priority: Priority, now: i64) -> Result<Granted, NotAdmitted> {
        let mut state = self.lock();
        let (held, allocation) = (state.usage.held, state.offered());
        let nodes = state.nodes();
        let Some(local) = state.local.as_mut() else {
            // The store never answered: nothing to keep to.
            return Err(NotAdmitted::new(
                Withheld::Unread,
                now + refresh_interval_us(nodes),
                now,
            ));
        };
        match local.admit(priority, self.node, now, held, allocation) {
            LocalAdmission::Granted {
                scheduled_us,
                probe_until_us,
            } => Ok(Granted {
                booked_us: now,
                scheduled_us,
                interval_us: local.interval_us(),
                probe: probe_until_us.map(|until_us| PendingProbe {
                    until_us,
                    local: true,
                }),
            }),
            LocalAdmission::Wait { until_us, hold } => Err(NotAdmitted::new(
                hold.into(),
                ask_again_us(hold, until_us, now, nodes),
                now,
            )),
            LocalAdmission::Full => Err(NotAdmitted::new(
                Withheld::Full,
                now + refresh_interval_us(nodes),
                now,
            )),
        }
    }

    /// Record a refusal of a connect that was not the probe.
    async fn refused(&self, refusal: Refusal, held_now: u32) {
        metrics::record_dsql_connection_refusal(&self.endpoint, refusal.sqlstate());
        let now = self.clock.now_us();
        let mut view = {
            let mut state = self.lock();
            if let Some(local) = state.local.as_mut() {
                local.refused(refusal, now);
                drop(state);
                self.publish();
                return;
            }
            state.rate.clone()
        };
        for _ in 0..ADMISSION_ATTEMPTS {
            let Some(update) = plan_refusal(&view, refusal, now) else {
                break;
            };
            match self.store.update_rate(&update).await {
                Ok(written) => {
                    self.adopt_rate(&written.item);
                    if written.applied {
                        self.note_rate_change(&view, &written.item, "a refusal");
                        break;
                    }
                    view = written.item;
                }
                Err(error) => {
                    self.lose_store(&error);
                    if let Some(local) = self.lock().local.as_mut() {
                        local.refused(refusal, now);
                    }
                    break;
                }
            }
        }
        if refusal == Refusal::Count {
            self.count_refusal(held_now).await;
        }
        self.publish();
    }

    /// Log and count what an applied rate update changed: a pause begun, or
    /// the learned rate's level.
    fn note_rate_change(&self, before: &RateItem, after: &RateItem, cause: &str) {
        // A first refusal sets the pause's end from none, and a refused probe
        // sets the next pause's end past the one it followed; nothing else
        // moves it later.
        if after.get(RateField::PauseUntil) > before.get(RateField::PauseUntil) {
            metrics::record_dsql_connection_pause(&self.endpoint);
        }
        let (was, is) = (level_of(before), level_of(after));
        if was != is {
            let pace = Pace::learned(is);
            tracing::info!(
                endpoint = %self.endpoint,
                level = is,
                learned_rate = pace.rate,
                learned_burst = pace.burst,
                "the fleet's learned DSQL connection rate is now {} a second with a burst of {}, \
                 after {}",
                pace.rate,
                pace.burst,
                cause
            );
        }
    }

    /// A `53300`: lower the ceiling to what the fleet held, when it held
    /// fewer than the ceiling.
    async fn count_refusal(&self, held_now: u32) {
        let now = self.clock.now_us();
        let (mut seen, fleet_held) = {
            let state = self.lock();
            if state.local.is_some() {
                return;
            }
            (state.count.clone(), state.fleet_held(held_now))
        };
        for _ in 0..ADMISSION_ATTEMPTS {
            let Some(update) = plan_count_refusal(&seen, i64::from(fleet_held), now) else {
                break;
            };
            match self.store.update_count(&update).await {
                Ok(written) => {
                    self.lock().count = written.item.clone();
                    if written.applied {
                        let (was, is) = (
                            seen.get(CountField::Ceiling),
                            written.item.get(CountField::Ceiling),
                        );
                        if was != is {
                            tracing::info!(
                                endpoint = %self.endpoint,
                                ceiling = is,
                                fleet_held,
                                "the fleet's DSQL connection ceiling fell to {} after a 53300 \
                                 refusal while the fleet held {}",
                                is,
                                fleet_held
                            );
                        }
                        break;
                    }
                    seen = written.item;
                }
                Err(error) => {
                    self.lose_store(&error);
                    break;
                }
            }
        }
    }

    /// Record how a probe ended. A connected probe whose condition fails
    /// while the node still holds the probe plans again from the stored item;
    /// one that has passed to another node gives way to that node's result.
    async fn probe_result(&self, pending: PendingProbe, outcome: ProbeOutcome) {
        metrics::record_dsql_connection_probe(&self.endpoint, outcome_label(outcome));
        let now = self.clock.now_us();
        if pending.local {
            if let Some(local) = self.lock().local.as_mut() {
                local.probe_result(self.node, pending.until_us, outcome, now);
            }
            self.publish();
            return;
        }
        let mut view = self.lock().rate.clone();
        for _ in 0..ADMISSION_ATTEMPTS {
            let probe = ProbeResult {
                node: self.node,
                until_us: pending.until_us,
                outcome,
                share: 1,
            };
            let update = plan_probe_result(&view, probe, now);
            match self.store.update_rate(&update).await {
                Ok(written) => {
                    self.adopt_rate(&written.item);
                    if written.applied {
                        self.note_rate_change(&view, &written.item, "a refused probe");
                        break;
                    }
                    let held = written.item.get(RateField::ProbeNode) == self.node.raw()
                        && written.item.get(RateField::ProbeUntil) == pending.until_us;
                    if !held {
                        break;
                    }
                    view = written.item;
                }
                Err(error) => {
                    self.lose_store(&error);
                    break;
                }
            }
        }
        self.publish();
    }

    /// One refresh: read every item, then apply the policy to them.
    async fn refresh(&self) {
        let snapshot = match self.store.read().await {
            Ok(snapshot) => snapshot,
            Err(error) => {
                self.lose_store(&error);
                self.publish();
                return;
            }
        };
        let now = self.clock.now_us();
        {
            let mut state = self.lock();
            state.rate = snapshot.rate.clone();
            state.count = snapshot.count.clone();
            state.others = snapshot
                .entries()
                .filter(|entry| entry.node != self.node && !entry.lapsed(now))
                .copied()
                .collect();
            state.read_once = true;
            let nodes = state.nodes();
            if let Some(local) = &mut state.local {
                local.keep_up(&snapshot.rate, nodes);
            }
        }
        let settled = self.settle(&snapshot, now).await;
        // Charged at each refresh, and not only at the end: a long outage's
        // connections charged at once would stop the whole fleet for as long as
        // its pace takes to pay for them. And only after `settle`, which renews
        // the entry: the rate item may be what fails.
        let charged = self.charge().await;
        match settled.and(charged) {
            Ok(()) => self.end_outage(),
            Err(error) => self.lose_store(&error),
        }
        self.publish();
    }

    /// Return to the fleet's ledger if the store was out of reach, after a
    /// refresh in which every call succeeded.
    ///
    /// Not while a connection is left uncharged, because it was booked after
    /// [`Self::charge`] looked or because every try met an item that another node
    /// had just changed. The local ledger is all that knows of it, and the next
    /// refresh charges it.
    fn end_outage(&self) {
        let charged = |local: &mut LocalLedger| local.uncharged() == 0;
        let Some(local) = self.lock().local.take_if(charged) else {
            return;
        };
        let charged = local.charged();
        tracing::info!(
            endpoint = %self.endpoint,
            location = self.store.location(),
            charged,
            "the DSQL connection ledger in {} answers again; this node charged the fleet's pace \
             for the {} connections it opened meanwhile",
            self.store.location(),
            charged
        );
    }

    /// Charge the rate item for the connections booked locally since the last
    /// charge. The charge adds to the arrival time, so it applies unless the
    /// arrival time crossed `now` in between; each failed condition replans from
    /// the stored item.
    async fn charge(&self) -> Result<(), LedgerStoreError> {
        let (mut seen, booked) = {
            let state = self.lock();
            let booked = state.local.as_ref().map_or(0, LocalLedger::uncharged);
            (state.rate.clone(), booked)
        };
        if booked == 0 {
            return Ok(());
        }
        let now = self.clock.now_us();
        for _ in 0..ADMISSION_ATTEMPTS {
            let update = plan_charge(&seen, booked, now);
            let written = self.store.update_rate(&update).await?;
            self.adopt_rate(&written.item);
            if written.applied {
                if let Some(local) = self.lock().local.as_mut() {
                    local.charge(booked);
                }
                break;
            }
            seen = written.item;
        }
        Ok(())
    }

    /// Apply the policy after a read: bring the count and the allocations in
    /// order, keep this node's entry, and take the recoveries that are due.
    async fn settle(&self, snapshot: &Snapshot, now: i64) -> Result<(), LedgerStoreError> {
        let _allocating = self.allocating.lock().await;
        // The refresh loop runs until the process ends, a second apart on a
        // small fleet. One that ends after the node left would put its entry
        // back, and the fleet would wait for that to lapse.
        if self.lock().left {
            return Ok(());
        }
        // The count item can refuse writes while the entries take them, and then
        // every node that has something to write there fails. Were they to stop
        // renewing, all would lapse, and the first to sweep them would find the
        // connections they still hold unallocated. So the error waits.
        let allocated = self.settle_allocations(snapshot, now).await;
        // After a return whose write to the count failed, this also gives the
        // entry its whole allocation again. If that write didn't apply, the two add
        // up until the next try. If it applied and only its answer was lost, the
        // count holds the returned connections a second time until `correct` takes
        // them back.
        self.renew().await?;
        // A refused renewal means the entry lapsed and its allocation was
        // released. Register again at once: until then the node can only keep
        // what it holds.
        self.register().await?;
        allocated?;
        self.recover(now).await
    }

    /// The part of a refresh that writes the count item: create it if it is
    /// missing, sweep lapsed entries, correct a wrong count, register this node,
    /// and move its allocation.
    async fn settle_allocations(
        &self,
        snapshot: &Snapshot,
        now: i64,
    ) -> Result<(), LedgerStoreError> {
        if !snapshot.count.has(CountField::Ceiling) {
            let (limit, source) = {
                let state = self.lock();
                (state.limit.limit(), state.limit.source())
            };
            // Every entry's allocation is already allocated, so a recreated item
            // starts with only the rest unallocated. A lapsed entry counts too:
            // the sweep that removes it returns its allocation, and its own node
            // may renew it before that.
            let allocated = snapshot
                .entries()
                .map(|entry| i64::from(entry.allocation))
                .sum();
            let written = self
                .store
                .update_count(&plan_create(limit, source, allocated, now))
                .await?;
            self.lock().count = written.item;
        }
        let sweeps = plan_sweeps(snapshot.entries(), self.node, now);
        // A lapsed entry's node may only be stalled, with an allocation it has
        // not recorded yet. Once swept it can't record it any more, but the
        // sweep may be refused, so the comparison waits for a refresh that finds
        // no lapsed entry.
        let lapsed = !sweeps.is_empty();
        for sweep in sweeps {
            // Any other answer leaves the entry to the next refresh, which
            // reads it as it is then.
            if self.store.sweep(&sweep).await? == Swept::Applied {
                let mut state = self.lock();
                let unallocated =
                    state.count.get(CountField::Unallocated) + i64::from(sweep.release);
                state.count.set(CountField::Unallocated, unallocated);
            }
        }
        if !lapsed {
            self.correct(snapshot).await?;
        }
        self.register().await?;
        self.release_unused().await?;
        self.decide(now).await
    }

    /// Compare the count with the entries that this refresh read, and correct
    /// a difference that enough refreshes have seen. While the two add up, which
    /// is nearly always, this asks nothing of the store.
    async fn correct(&self, snapshot: &Snapshot) -> Result<(), LedgerStoreError> {
        let (update, difference) = {
            let mut state = self.lock();
            let earlier = state.miscount.take();
            state.miscount = Miscount::look(earlier, &snapshot.count, snapshot.entries());
            let Some(miscount) = &state.miscount else {
                return Ok(());
            };
            let Some(update) = miscount.correction() else {
                return Ok(());
            };
            (update, miscount.difference)
        };
        let written = self.store.update_count(&update).await?;
        let unallocated = written.item.get(CountField::Unallocated);
        self.lock().count = written.item;
        if written.applied {
            tracing::info!(
                endpoint = %self.endpoint,
                difference,
                unallocated,
                "corrected the fleet's count of unallocated DSQL connections by {}: a node \
                 stopped, or lost an answer from {}, while it moved its allocation",
                difference,
                self.store.location()
            );
        }
        Ok(())
    }

    /// This node's entry with `allocation`, to be written now.
    ///
    /// Its expiry counts from now, never from the time the refresh began. The
    /// calls before this one may have taken long: an entry could then have lapsed
    /// before it was written, or put an older expiry over a newer one.
    fn entry(&self, state: &State, allocation: u32) -> NodeEntry {
        NodeEntry {
            node: self.node,
            allocation,
            usage: state.usage,
            expires_us: self.clock.now_us() + lapse_us(state.nodes()),
        }
    }

    /// Register this node's entry if it has none. A node whose entry lapsed
    /// while it stalled had its allocation released by whoever swept it, so
    /// it allocates again for the connections it holds, whether or not
    /// `unallocated` covers them; the fleet evens out around them. It
    /// allocates before it writes the entry: a node that stops in between
    /// leaves connections allocated but unused, never counted twice. If the entry
    /// can't be written, the next try allocates only what the node holds beyond
    /// that, while the count still has it as allocated.
    async fn register(&self) -> Result<(), LedgerStoreError> {
        let (mut allocation, short) = {
            let now = self.clock.now_us();
            let state = self.lock();
            if state.registered {
                return Ok(());
            }
            // The count may have got back what an earlier try allocated, and an
            // entry for it would then count it twice. A correction returned it as
            // missing, or the count item was created anew: both move
            // `ceiling_at_us`. Or the entry was written, its answer was lost, and
            // another node swept it once it had lapsed. If the count got nothing
            // back after all, because it was the ceiling that moved, the
            // connections are missing until `correct` returns them.
            let given_back = state.count.get(CountField::CeilingAt) != state.allocated_under_us
                || now.saturating_sub(state.changed_at_us) >= LAPSE_FLOOR_US;
            let allocation = if given_back { 0 } else { state.allocation };
            (allocation, state.usage.held.saturating_sub(allocation))
        };
        if short > 0 {
            let written = self.store.update_count(&plan_register(short)).await?;
            let mut state = self.lock();
            // Both tell whether the count may have got the connections back. A
            // later try that only adds to them leaves both, so that the first
            // ones stay covered.
            if written.applied && allocation == 0 {
                state.allocated_under_us = written.item.get(CountField::CeilingAt);
                state.changed_at_us = self.clock.now_us();
            }
            // Refused only when the count item is gone. A new one starts from the
            // sum of the entries, so the entry says what the node holds.
            allocation += short;
            state.count = written.item;
        }
        let entry = {
            let mut state = self.lock();
            state.allocation = allocation;
            self.entry(&state, allocation)
        };
        // Refused only when the entry already exists, which this node's own
        // earlier registration explains; the renewal below then applies.
        self.store
            .update_entry(EntryUpdate::Register(entry))
            .await?;
        let mut state = self.lock();
        state.registered = true;
        state.expires_us = entry.expires_us;
        Ok(())
    }

    /// Renew this node's entry with its allocation and use. A refused renewal
    /// means the entry lapsed and was swept: the next refresh registers again.
    async fn renew(&self) -> Result<(), LedgerStoreError> {
        let entry = {
            let state = self.lock();
            if !state.registered {
                return Ok(());
            }
            self.entry(&state, state.allocation)
        };
        let renewed = self.store.update_entry(EntryUpdate::Renew(entry)).await?;
        let mut state = self.lock();
        if renewed {
            state.expires_us = entry.expires_us;
        } else {
            let held = state.usage.held;
            state.registered = false;
            state.allocation = 0;
            state.release = 0;
            tracing::warn!(
                endpoint = %self.endpoint,
                held,
                "this node's DSQL connection ledger entry lapsed and was swept, so its allocation \
                 went back to the fleet; it allocates again for the {} connections it holds",
                held
            );
        }
        Ok(())
    }

    /// Release what the policy asked back at an earlier refresh, as far as
    /// the node no longer holds it. The reservoir has seen the lowered allocation
    /// since, so every connection it opens or is opening counts in `held`.
    async fn release_unused(&self) -> Result<(), LedgerStoreError> {
        let count = {
            let state = self.lock();
            state
                .release
                .min(state.allocation.saturating_sub(state.usage.held))
        };
        self.release(count).await
    }

    /// Release `count` connections of the allocation. The entry is written
    /// first, so a node that stops in between leaves connections allocated but
    /// unused, never counted twice.
    async fn release(&self, count: u32) -> Result<(), LedgerStoreError> {
        if count == 0 {
            return Ok(());
        }
        // The entry is renewed as it is lowered. Another node's sweep of a
        // lapsed entry checks only the expiry it read, and returns the
        // allocation it read. Kept at that expiry, the lowered entry would
        // leave such a sweep standing, and the sweep and this release would
        // both return `count` to `unallocated`. A new expiry cancels it
        // (`spec/tla/51_connection_allocation.tla`).
        let entry = {
            let state = self.lock();
            if !state.registered {
                return Ok(());
            }
            self.entry(&state, state.allocation - count)
        };
        if !self.store.update_entry(EntryUpdate::Renew(entry)).await? {
            return Ok(());
        }
        self.lock().expires_us = entry.expires_us;
        let written = self.store.update_count(&plan_release(count)).await?;
        let mut state = self.lock();
        state.count = written.item;
        if written.applied {
            state.allocation -= count;
            state.release = state.release.saturating_sub(count);
            state.changed_at_us = self.clock.now_us();
        }
        Ok(())
    }

    /// The refresh table's decision for this node, at most once a refresh
    /// interval.
    async fn decide(&self, now: i64) -> Result<(), LedgerStoreError> {
        let (allocation, usage, fleet, interval, changed_at) = {
            let state = self.lock();
            (
                state.allocation,
                state.usage,
                state.fleet(),
                refresh_interval_us(state.nodes()),
                state.changed_at_us,
            )
        };
        if now.saturating_sub(changed_at) < interval {
            return Ok(());
        }
        match decide(allocation, usage, &fleet, now) {
            Decision::Keep => self.lock().release = 0,
            Decision::Allocate { count, short } => {
                let allocated = self.allocate(count, now).await?;
                if short || !allocated {
                    self.mark(Mark::Short, now).await?;
                }
            }
            Decision::Mark(mark) => self.mark(mark, now).await?,
            // Offered at once through the view; released at a later refresh
            // once the reservoir has retired what it must.
            Decision::Release(count) => self.lock().release = count,
        }
        Ok(())
    }

    /// Allocate `count` connections; report whether it applied.
    async fn allocate(&self, count: u32, now: i64) -> Result<bool, LedgerStoreError> {
        let written = self.store.update_count(&plan_allocate(count)).await?;
        let mut state = self.lock();
        state.count = written.item;
        if written.applied {
            state.allocation += count;
            state.release = 0;
            state.changed_at_us = now;
        }
        Ok(written.applied)
    }

    async fn mark(&self, mark: Mark, now: i64) -> Result<(), LedgerStoreError> {
        let (count, nodes) = {
            let state = self.lock();
            (state.count.clone(), state.nodes())
        };
        if let Some(update) = plan_mark(&count, mark, mark_until_us(now, nodes)) {
            let written = self.store.update_count(&update).await?;
            self.lock().count = written.item;
        }
        Ok(())
    }

    /// The ceiling's stepped rise and the learned level's fall, when due.
    /// Every node tries them; the conditions let one apply.
    async fn recover(&self, now: i64) -> Result<(), LedgerStoreError> {
        let (count, rate) = {
            let state = self.lock();
            (state.count.clone(), state.rate.clone())
        };
        if let Some(update) = plan_ceiling_recovery(&count, now) {
            let written = self.store.update_count(&update).await?;
            self.lock().count = written.item.clone();
            if written.applied {
                let ceiling = written.item.get(CountField::Ceiling);
                tracing::info!(
                    endpoint = %self.endpoint,
                    ceiling,
                    "the fleet's DSQL connection ceiling rose to {} after a minute without a \
                     53300 refusal",
                    ceiling
                );
            }
        }
        if let Some(update) = plan_level_recovery(&rate, now) {
            let written = self.store.update_rate(&update).await?;
            self.adopt_rate(&written.item);
            if written.applied {
                self.note_rate_change(&rate, &written.item, "a minute without a 53400 refusal");
            }
        }
        Ok(())
    }

    /// Read the cluster's connection quota, and record a limit that differs
    /// from the count item's in it.
    async fn read_quota(&self) {
        let read =
            match tokio::time::timeout(QUOTA_CALL_TIMEOUT, self.quota.read(&self.endpoint)).await {
                Ok(Ok(read)) => Ok(read),
                Ok(Err(error)) => Err(error.to_string()),
                Err(_) => Err(format!("no answer within {QUOTA_CALL_TIMEOUT:?}")),
            };
        let now = self.clock.now_us();
        let (warn, limit, source) = {
            let mut state = self.lock();
            let warn = state.limit.record(read.as_ref().ok().copied());
            let next = next_read_in(&mut rand::thread_rng());
            state.next_quota_us = now + i64::try_from(next.as_micros()).unwrap_or(i64::MAX);
            (warn, state.limit.limit(), state.limit.source())
        };
        let (limit, source) = match read {
            Ok(read) => read,
            Err(reason) => {
                if warn {
                    tracing::warn!(
                        endpoint = %self.endpoint,
                        reason,
                        limit,
                        source = source.label(),
                        "could not read the DSQL cluster's connection quota, so the ledger uses a \
                         limit of {} ({}). The engine reads it with servicequotas:GetServiceQuota \
                         on arn:aws:servicequotas:*:*:dsql/{}",
                        limit,
                        source.label(),
                        QUOTA_CODE
                    );
                }
                return;
            }
        };
        let mut seen = self.lock().count.clone();
        for _ in 0..ADMISSION_ATTEMPTS {
            let Some(update) = plan_limit(&seen, limit, source, now) else {
                break;
            };
            match self.store.update_count(&update).await {
                Ok(written) => {
                    self.lock().count = written.item.clone();
                    if written.applied {
                        tracing::info!(
                            endpoint = %self.endpoint,
                            limit,
                            source = source.label(),
                            ceiling = written.item.get(CountField::Ceiling),
                            "the DSQL cluster's connection limit is now {} ({}); the fleet \
                             ceiling's target is {}",
                            limit,
                            source.label(),
                            ceiling_target(limit)
                        );
                        break;
                    }
                    seen = written.item;
                }
                Err(error) => {
                    self.lose_store(&error);
                    break;
                }
            }
        }
        self.publish();
    }

    async fn grow(&self, wanted: u32, waiting: bool) -> u32 {
        let _allocating = self.allocating.lock().await;
        let now = self.clock.now_us();
        let (want, count, mark) = {
            let state = self.lock();
            // This can get the lock after `leave`, which leaves `registered` set
            // when the entry stays behind. To renew that entry would only make
            // the fleet wait longer for it to lapse.
            if state.left
                || !state.read_once
                || state.local.is_some()
                || !state.registered
                || wanted == 0
            {
                return 0;
            }
            if now.saturating_sub(state.changed_at_us) < refresh_interval_us(state.nodes()) {
                return 0;
            }
            let fleet = state.fleet();
            let fair = fleet.share_for(state.usage.most);
            let (want, mark) = if state.allocation < fair {
                (wanted.min(fair - state.allocation), Mark::Short)
            } else if waiting {
                (wanted.min(fair.max(1)), Mark::Want)
            } else {
                (0, Mark::Want)
            };
            let unallocated = u32::try_from(fleet.unallocated.max(0)).unwrap_or(u32::MAX);
            (want, want.min(unallocated), mark)
        };
        let outcome = async {
            let allocated = if count > 0 && self.allocate(count, now).await? {
                self.renew().await?;
                count
            } else {
                0
            };
            if allocated < want {
                self.mark(mark, now).await?;
            }
            Ok::<_, LedgerStoreError>(allocated)
        }
        .await;
        let allocated = outcome.unwrap_or_else(|error| {
            self.lose_store(&error);
            0
        });
        self.publish();
        allocated
    }

    async fn leave(&self) -> Result<bool, LedgerStoreError> {
        // Taken once this node's writes under way have their answers, and held
        // through the pauses too: nothing renews the entry or moves the
        // allocation meanwhile.
        let _allocating = self.allocating.lock().await;
        let (mut expires_us, release) = {
            let mut state = self.lock();
            state.left = true;
            if !state.registered {
                return Ok(true);
            }
            (state.expires_us, state.allocation)
        };
        let mut longest = LEAVE_PAUSE;
        for attempt in 1..=LEAVE_ATTEMPTS {
            let sweep = Sweep {
                shard: shard_of(self.node),
                remove: EntryUpdate::Remove {
                    node: self.node,
                    expires_us,
                },
                release,
            };
            match self.store.sweep(&sweep).await? {
                // Gone already: another node found the entry lapsed and
                // returned its allocation, so there is nothing left to do.
                Swept::Applied | Swept::Changed(None) => {
                    let mut state = self.lock();
                    state.registered = false;
                    state.allocation = 0;
                    state.release = 0;
                    return Ok(true);
                }
                // Only this node renews its entry, so this expiry comes from a
                // renewal of its own whose answer was lost. That moved no
                // allocation: what this node returns stays the same.
                Swept::Changed(Some(stored)) => expires_us = stored,
                Swept::Refused if attempt < LEAVE_ATTEMPTS => back_off(&mut longest).await,
                Swept::Refused => {}
            }
        }
        Ok(false)
    }
}

fn outcome_label(outcome: ProbeOutcome) -> &'static str {
    match outcome {
        ProbeOutcome::Connected => "connected",
        ProbeOutcome::Refused(_) => "refused",
        ProbeOutcome::Unanswered => "unanswered",
    }
}

impl fmt::Display for Withheld {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Paused => "a pause after a refusal is under way",
            Self::Probing => "another node's probe is in flight",
            Self::Spent => "the open burst is spent",
            Self::Behind => "other nodes hold earlier places in the priority's line",
            Self::Turn => "this node's last booking at the priority has not come due",
            Self::Contended => "other nodes changed the ledger on every attempt",
            Self::Full => "the ledger is out of reach and this node holds its last allocation",
            Self::Unread => "the ledger has not answered this node yet",
        })
    }
}
