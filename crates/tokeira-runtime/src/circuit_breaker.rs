//! Host-local admission for outbound work. Forgetting any of this state can
//! only change when we try a delivery. The run and its fences still decide
//! whether it is due and whether its result can commit.
//!
//! Work also waits here for a Nexus endpoint that an upgrade from 0.9.1 left
//! behind (`Destination::missing_endpoint`). A destination that is down and an
//! endpoint that isn't there yet need the same: the rows wait without a write,
//! one of them looks now and then, and all go on once it has found something.
//!
//! An engine that keeps its runs elsewhere has no operation rows to hold here. It
//! uses the admission alone, with a [`Breakers`] of its own: it asks
//! [`Breakers::admit`] before each call and tells the [`Permit`] how the call ended.

use std::{
    collections::{BTreeMap, BTreeSet},
    hash::{DefaultHasher, Hash, Hasher},
    ops::Bound::{Excluded, Unbounded},
    sync::{Arc, Mutex, Weak},
};
use time::{Duration, OffsetDateTime};
use tokeira_kernel::{
    DispatchOp, OperationIncarnation, OperationKey, OperationKind, WorkflowState,
};
use tokeira_storage::OperationRow;
use tokeira_types::{NamespaceId, RunKey, ShardId};
use tokio::sync::Notify;

use crate::outbound::driver::{RETRY_SLOTS, VISITS_PER_PASS};

// Empty settings select sony/gobreaker v1.0.0 defaults (gobreaker.go:147-166,
// 189-194,277-345). Expiry is strictly before the clock sample.
// common/dynamicconfig/constants.go:2378-2380 and
// common/circuitbreaker/circuitbreaker.go:54-70 @ v1.32.0.
const OPEN: Duration = Duration::seconds(60);
const TRIP: u8 = 6;

/// The kind of a destination that stands for an endpoint nobody has found.
const MISSING_ENDPOINT: &str = "nexus_endpoint";
/// How long a node waits before it looks for a missing endpoint again.
const LOOK_AGAIN: Duration = Duration::seconds(30);

/// What fails or answers as one: the calls of one kind that a namespace sends to one
/// place.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Destination {
    namespace: NamespaceId,
    task: &'static str,
    name: Arc<[u8]>,
}

impl Destination {
    /// The starts of operations at a Nexus endpoint, or their cancellations.
    pub fn nexus(namespace: NamespaceId, endpoint: &str, cancel: bool) -> Self {
        // Cancellation and invocation have independent streaks even when
        // the endpoint is the same (components/nexusoperations/tasks.go:19-22,94-96,175-177
        // and service/history/circuitbreakerpool/fx.go:26-39 @ v1.32.0).
        Self {
            namespace,
            task: if cancel {
                "nexus_cancel"
            } else {
                "nexus_start"
            },
            name: endpoint.as_bytes().into(),
        }
    }

    /// The look for the endpoint with this name. Endpoints belong to the whole
    /// cluster, so starts and cancels of all namespaces wait for one look.
    pub(crate) fn missing_endpoint(name: &str) -> Self {
        Self {
            namespace: NamespaceId(uuid::Uuid::nil()),
            task: MISSING_ENDPOINT,
            name: name.as_bytes().into(),
        }
    }

    /// After how many failures in a row the work is held back, and for how long.
    /// A single look says that an endpoint is missing.
    fn limits(&self) -> (u8, Duration) {
        if self.task == MISSING_ENDPOINT {
            (1, LOOK_AGAIN)
        } else {
            (TRIP, OPEN)
        }
    }

    /// The completion callbacks to the host of `url`.
    pub fn callback(namespace: NamespaceId, url: &str) -> Self {
        // Go decodes host escapes but keeps case and explicit default ports
        // (net/url/url.go:455,549-637 in Go 1.26.8).
        // Paths, userinfo and query strings cannot split a failing destination
        // (chasm/lib/callback/statemachine.go:23-27,40-47 @ v1.32.0).
        let (scheme, rest) = url.split_once("://").unwrap_or_default();
        let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
        let host = authority.rsplit('@').next().unwrap_or_default();
        let mut name = format!("{}://", scheme.to_ascii_lowercase()).into_bytes();
        name.extend(percent_encoding::percent_decode_str(host));
        Self {
            namespace,
            task: "callback",
            name: name.into(),
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum State {
    Closed { failures: u8, active: usize },
    Open(OffsetDateTime),
    Probing,
}

#[derive(Debug, Clone)]
struct Entry {
    generation: u64,
    probe_owner: Option<tokio_util::sync::CancellationToken>,
    used: u64,
    state: State,
}

impl Entry {
    fn refusal(&self, now: OffsetDateTime) -> Option<Blocked> {
        match self.state {
            State::Open(until) if until >= now => {
                Some(Blocked(Some(until.saturating_add(Duration::NANOSECOND))))
            }
            State::Probing
                if !self
                    .probe_owner
                    .as_ref()
                    .is_some_and(|owner| owner.is_cancelled()) =>
            {
                Some(Blocked(None))
            }
            _ => None,
        }
    }
}

type DueRow = (OffsetDateTime, OperationIncarnation);
type Hint = (OperationRow, Destination);

// One head per home lets a full shard be skipped in a single capacity
// check, even when it owns every early row of a recovered destination.
#[derive(Default, Debug)]
struct DueRows {
    by_home: BTreeMap<ShardId, BTreeSet<DueRow>>,
    heads: BTreeSet<(DueRow, ShardId)>,
}

impl DueRows {
    fn index(&mut self, row: &OperationRow, insert: bool) {
        let home = row.source_home;
        let rows = self.by_home.entry(home).or_default();
        if let Some(&first) = rows.first() {
            self.heads.remove(&(first, home));
        }
        let due = (row.due_at, row.incarnation);
        if insert {
            rows.insert(due);
        } else {
            rows.remove(&due);
        }
        if let Some(&first) = rows.first() {
            self.heads.insert((first, home));
        } else {
            self.by_home.remove(&home);
        }
    }

    fn ready(
        &self,
        now: OffsetDateTime,
        limit: usize,
        available: &impl Fn(ShardId) -> bool,
    ) -> impl Iterator<Item = OperationIncarnation> {
        // A later home cannot beat the first `limit` eligible heads.
        // Merge just those queues in the original (due, incarnation) order.
        let mut next: BTreeSet<_> = self
            .heads
            .iter()
            .copied()
            .take_while(|((due, _), _)| *due <= now)
            .filter(|(_, home)| available(*home))
            .take(limit)
            .collect();
        std::iter::from_fn(move || {
            let (row, home) = next.pop_first()?;
            if let Some(&following) = self.by_home[&home].range((Excluded(row), Unbounded)).next()
                && following.0 <= now
            {
                next.insert((following, home));
            }
            Some(row.1)
        })
        .take(limit)
    }
}

// Index changes and admissions share one lock. In particular, a successful
// probe must expose its backlog even if no more rows arrive for that key.
#[derive(Default, Debug)]
struct Pool {
    entries: BTreeMap<Destination, Entry>,
    idle: BTreeMap<u64, Destination>,
    blocked: BTreeMap<u64, Destination>,
    deadlines: BTreeSet<(OffsetDateTime, u64)>,
    sequence: u64,
    fresh: BTreeMap<OperationIncarnation, Hint>,
    fresh_due: DueRows,
    held: BTreeMap<OperationIncarnation, Hint>,
    by_destination: BTreeMap<Destination, DueRows>,
    held_due: BTreeSet<(OffsetDateTime, Destination)>,
}

impl Pool {
    fn tick(&mut self) -> u64 {
        self.sequence = self
            .sequence
            .checked_add(1)
            .expect("breaker generation exhausted");
        self.sequence
    }

    // Only the head of a destination can wake it. Changing a breaker
    // deadline therefore costs the same for one and a thousand waiters.
    fn index_head(&mut self, key: &Destination, insert: bool) {
        let Some(&((first, _), _)) = self
            .by_destination
            .get(key)
            .and_then(|rows| rows.heads.first())
        else {
            return;
        };
        // Ownership can lapse without a pool write. Keep a probe's
        // head visible so ready can consult the live cancellation token.
        let due = match self.entries.get(key).map(|e| e.state) {
            Some(State::Open(until)) => first.max(until.saturating_add(Duration::NANOSECOND)),
            _ => first,
        };
        let head = (due, key.clone());
        if insert {
            self.held_due.insert(head);
        } else {
            self.held_due.remove(&head);
        }
    }

    fn replace(&mut self, key: &Destination, next: Option<Entry>) {
        self.index_head(key, false);
        if let Some(old) = self.entries.remove(key) {
            self.idle.remove(&old.used);
            self.blocked.remove(&old.used);
            if let State::Open(until) = old.state {
                self.deadlines.remove(&(until, old.used));
            }
        }
        if let Some(entry) = next {
            match entry.state {
                State::Closed { active: 0, .. } => {
                    self.idle.insert(entry.used, key.clone());
                }
                State::Closed { .. } => {}
                State::Open(_) | State::Probing => {
                    self.blocked.insert(entry.used, key.clone());
                    if key.task != "callback"
                        && let State::Open(until) = entry.state
                    {
                        self.deadlines.insert((until, entry.used));
                    }
                }
            }
            self.entries.insert(key.clone(), entry);
        }
        self.index_head(key, true);
    }

    fn make_room(&mut self) -> bool {
        // Caller-selected hosts share the retry metadata budget. A closed
        // call in flight still needs its generation until it settles.
        if self.entries.len() < RETRY_SLOTS {
            return true;
        }
        let order = if self.blocked.len() == self.entries.len() {
            &self.blocked
        } else {
            &self.idle
        };
        let Some((_, key)) = order.first_key_value() else {
            return false;
        };
        let victim = key.clone();
        self.replace(&victim, None);
        true
    }

    fn forget_hint(&mut self, id: OperationIncarnation) -> Option<Hint> {
        if let Some(hint) = self.fresh.remove(&id) {
            self.fresh_due.index(&hint.0, false);
            return Some(hint);
        }
        let (row, key) = self.held.remove(&id)?;
        self.index_head(&key, false);
        let rows = self.by_destination.get_mut(&key).expect("held destination");
        rows.index(&row, false);
        if rows.heads.is_empty() {
            self.by_destination.remove(&key);
        }
        self.index_head(&key, true);
        Some((row, key))
    }

    fn hold(&mut self, row: OperationRow, key: Destination) {
        self.index_head(&key, false);
        self.by_destination
            .entry(key.clone())
            .or_default()
            .index(&row, true);
        self.held.insert(row.incarnation, (row, key.clone()));
        self.index_head(&key, true);
    }
}

/// One circuit breaker for each destination. Clones share them.
#[derive(Debug, Default, Clone)]
pub struct Breakers {
    pool: Arc<Mutex<Pool>>,
    /// Notified once when the probe of a Nexus destination has ended. Whoever waits for
    /// one that [`Blocked`] gave no time for asks again then. It is notified too when a
    /// commit has asked for calls that can be tried now.
    ///
    /// Meant for one listener, the driver of the calls. A notification reaches one waiter
    /// only, so a second one would take it from the first.
    pub wake: Arc<Notify>,
    /// Like [`Self::wake`], for the probe of a callback's destination. Its one listener is the
    /// driver of the callbacks.
    pub callback_wake: Arc<Notify>,
    // Expiry takes only the overflow lock. Writers that need both take
    // the pool first, so admission and Describe can still wait behind a
    // writer blocked on one bounded expiry sweep.
    overflow: Arc<Mutex<Overflow>>,
}

// The broker and both hint maps are ordered by source run first. Limit
// close processing to that run, even with many unrelated outstanding calls.
pub(crate) fn run_deliveries(run: RunKey) -> std::ops::RangeInclusive<OperationIncarnation> {
    let bound = |kind, initiating_event, requested_event, attempt| OperationIncarnation {
        key: OperationKey {
            source_run: run,
            kind,
            initiating_event,
        },
        requested_event,
        attempt,
    };
    bound(OperationKind::NexusStart, i64::MIN, i64::MIN, 0)
        ..=bound(OperationKind::NexusCancel, i64::MAX, i64::MAX, u32::MAX)
}

// One retry table per stream visit in a full pass gives 65,536 hints.
// The fingerprint and Unix nanoseconds cost 16 bytes per pair (1 MiB).
// Expiry and close indexes add about 6 MiB of data plus tree overhead.
const OVERFLOW_SLOTS: usize = RETRY_SLOTS * VISITS_PER_PASS;

#[derive(Debug, Default)]
struct Overflow {
    deadlines: BTreeMap<u64, i64>,
    expiry: BTreeMap<(i64, u64), OperationIncarnation>,
    closes: BTreeSet<(RunKey, i64, u64)>,
}

fn fingerprint(id: OperationIncarnation) -> u64 {
    let mut hash = DefaultHasher::new();
    (
        id.key.source_run.0,
        id.key.kind as i16,
        id.key.initiating_event,
        id.requested_event,
        id.attempt,
    )
        .hash(&mut hash);
    hash.finish()
}

impl Overflow {
    fn remove(&mut self, hash: u64) {
        if let Some(due) = self.deadlines.remove(&hash) {
            let id = self.expiry.remove(&(due, hash)).expect("indexed deadline");
            self.closes
                .remove(&(id.key.source_run, id.key.initiating_event, hash));
        }
    }

    fn insert(&mut self, id: OperationIncarnation, deadline: OffsetDateTime) {
        // An unrepresentable time is a missed hint too. Rounding it could
        // extend an interval or reload the same row before a probe is due.
        let Ok(due) = i64::try_from(deadline.unix_timestamp_nanos()) else {
            return;
        };
        let hash = fingerprint(id);
        self.remove(hash);
        if self.deadlines.len() == OVERFLOW_SLOTS {
            let (&(_, first), _) = self.expiry.first_key_value().expect("full overflow");
            self.remove(first);
        }
        self.deadlines.insert(hash, due);
        self.expiry.insert((due, hash), id);
        self.closes
            .insert((id.key.source_run, id.key.initiating_event, hash));
    }

    fn blocked(&mut self, id: OperationIncarnation, now: OffsetDateTime) -> Option<Blocked> {
        let hash = fingerprint(id);
        let &due = self.deadlines.get(&hash)?;
        // The expiry index can verify the full identity even in the
        // unlikely event of a 64-bit collision. A miss costs one run load.
        if self.expiry.get(&(due, hash)) != Some(&id) {
            return None;
        }
        if i128::from(due) <= now.unix_timestamp_nanos() {
            self.remove(hash);
            return None;
        }
        Some(Blocked(Some(
            OffsetDateTime::from_unix_timestamp_nanos(i128::from(due)).expect("recorded deadline"),
        )))
    }

    fn expire(&mut self, now: OffsetDateTime) {
        // Avoid delaying a healthy publication behind a simultaneous
        // expiry of the entire table. Reclaim up to one retry table per
        // turn. Lookup discards any expired entry immediately.
        let cutoff = now.unix_timestamp_nanos();
        for _ in 0..RETRY_SLOTS {
            let Some((&(due, hash), _)) = self.expiry.first_key_value() else {
                break;
            };
            if i128::from(due) > cutoff {
                break;
            }
            self.remove(hash);
        }
    }

    fn forget(&mut self, run: RunKey, event: Option<i64>) {
        let range =
            (run, event.unwrap_or(i64::MIN), 0)..=(run, event.unwrap_or(i64::MAX), u64::MAX);
        while let Some(&(_, _, hash)) = self.closes.range(range.clone()).next() {
            self.remove(hash);
        }
    }
}

/// The destination takes no call now. The call may be tried at the time given here.
///
/// A rejected probe has no known next deadline until the current one returns.
#[derive(Debug, thiserror::Error)]
#[error("The circuit breaker is open.")]
pub struct Blocked(pub Option<OffsetDateTime>);

impl Breakers {
    /// Whether calls to this destination are held back, or one is being tried. For
    /// Describe: it admits nothing.
    pub fn blocked(&self, key: &Destination) -> bool {
        self.pool
            .lock()
            .expect("breaker lock")
            .entries
            .get(key)
            .is_some_and(|entry| !matches!(entry.state, State::Closed { .. }))
    }

    /// Ask to make one call. After an open interval the first who asks makes the only
    /// call, and its outcome decides for all.
    pub fn admit(&self, key: Destination, now: OffsetDateTime) -> Result<Permit, Blocked> {
        let mut pool = self.pool.lock().expect("breaker lock");
        self.admit_locked(&mut pool, key, now)
    }

    fn admit_locked(
        &self,
        pool: &mut Pool,
        key: Destination,
        now: OffsetDateTime,
    ) -> Result<Permit, Blocked> {
        let stamp = pool.tick();
        let mut entry = if let Some(entry) = pool.entries.get(&key) {
            entry.clone()
        } else {
            if !pool.make_room() {
                // No entry can have this generation. Unrelated in-flight
                // calls cannot stall a new, possibly healthy destination.
                return Ok(self.permit(key, stamp));
            }
            Entry {
                generation: stamp,
                probe_owner: None,
                used: stamp,
                state: State::Closed {
                    failures: 0,
                    active: 0,
                },
            }
        };
        if let Some(blocked) = entry.refusal(now) {
            crate::metrics::record_breaker_blocked(key.task);
            return Err(blocked);
        }
        if let State::Closed { active, .. } = &mut entry.state {
            *active += 1;
        } else {
            entry.generation = stamp;
            entry.probe_owner = None;
            entry.state = State::Probing;
        }
        entry.used = stamp;
        let generation = entry.generation;
        pool.replace(&key, Some(entry));
        Ok(self.permit(key, generation))
    }

    pub(crate) fn probe_delay(&self, now: OffsetDateTime) -> Option<std::time::Duration> {
        self.pool
            .lock()
            .expect("breaker lock")
            .deadlines
            .range((now, 0)..)
            .next()
            .map(|(until, _)| (*until - now + Duration::NANOSECOND).unsigned_abs())
    }

    /// Take note of the calls to Nexus endpoints that a commit of the run asks for, and say
    /// whether there are any. The caller then notifies [`Self::wake`].
    pub(crate) fn publish_committed(
        &self,
        state: &WorkflowState,
        execution_home: ShardId,
        ops: &[DispatchOp],
        now: OffsetDateTime,
    ) -> anyhow::Result<bool> {
        // Publish only descriptors that survive the whole transition. A
        // later command in the same completion can already have closed the
        // run. A missed hint is recovered by the ordinary bounded scan.
        let mut published = false;
        if state.is_open() {
            let destinations = ops
                .iter()
                .filter_map(|op| match op {
                    DispatchOp::ScheduleNexusOperation {
                        scheduled_event_id,
                        endpoint,
                        ..
                    } => Some(((OperationKind::NexusStart, *scheduled_event_id), endpoint)),
                    DispatchOp::CancelNexusOperation {
                        scheduled_event_id,
                        endpoint,
                        ..
                    } => Some(((OperationKind::NexusCancel, *scheduled_event_id), endpoint)),
                    _ => None,
                })
                .collect::<std::collections::BTreeMap<_, _>>();
            if !destinations.is_empty() {
                for row in tokeira_storage::derive_operations(state, execution_home)? {
                    let key = row.incarnation.key;
                    if let Some(endpoint) = destinations.get(&(key.kind, key.initiating_event)) {
                        let dest = Destination::nexus(
                            state.namespace_id,
                            endpoint,
                            key.kind == OperationKind::NexusCancel,
                        );
                        self.publish(row, dest, now);
                        published = true;
                    }
                }
            }
        }
        Ok(published)
    }

    fn publish(&self, row: OperationRow, key: Destination, now: OffsetDateTime) {
        let mut pool = self.pool.lock().expect("breaker lock");
        self.forget_hint(&mut pool, row.incarnation);
        let blocked = pool.entries.get(&key).and_then(|entry| entry.refusal(now));
        if let Some(blocked) = blocked {
            crate::metrics::record_breaker_blocked(key.task);
            self.hold(&mut pool, row, key, &blocked);
        } else if pool.fresh.len() < RETRY_SLOTS {
            pool.fresh_due.index(&row, true);
            pool.fresh.insert(row.incarnation, (row, key));
        }
    }

    fn forget_hint(&self, pool: &mut Pool, id: OperationIncarnation) {
        if pool.forget_hint(id).is_none() {
            self.overflow
                .lock()
                .expect("overflow lock")
                .remove(fingerprint(id));
        }
    }

    /// Drop what is known here of one row. The scan finds the row again.
    pub(crate) fn forget_row(&self, id: OperationIncarnation) {
        self.forget_hint(&mut self.pool.lock().expect("breaker lock"), id);
    }

    pub(crate) fn forget(&self, run: RunKey, event: Option<i64>) {
        let mut pool = self.pool.lock().expect("breaker lock");
        let ids: Vec<_> = pool
            .fresh
            .range(run_deliveries(run))
            .chain(pool.held.range(run_deliveries(run)))
            .filter_map(|(&id, _)| {
                event
                    .is_none_or(|e| e == id.key.initiating_event)
                    .then_some(id)
            })
            .collect();
        for id in ids {
            pool.forget_hint(id);
        }
        self.overflow
            .lock()
            .expect("overflow lock")
            .forget(run, event);
    }

    // New publications have priority over the backlog. Only due heads
    // participate, and a probe needs at most one candidate per destination.
    pub(crate) fn ready(
        &self,
        now: OffsetDateTime,
        limit: usize,
        available: impl Fn(ShardId) -> bool,
    ) -> Vec<OperationRow> {
        self.overflow.lock().expect("overflow lock").expire(now);
        let pool = self.pool.lock().expect("breaker lock");
        let fresh = pool
            .fresh_due
            .ready(now, limit, &available)
            .map(|id| &pool.fresh[&id].0);
        let held = pool
            .held_due
            .iter()
            .take_while(|(due, _)| *due <= now)
            .filter_map(|(_, key)| {
                let entry = pool.entries.get(key);
                if entry.and_then(|e| e.refusal(now)).is_some() {
                    return None;
                }
                let probing = entry.is_some_and(|e| !matches!(e.state, State::Closed { .. }));
                Some((key, if probing { 1 } else { limit }))
            })
            .flat_map(|(key, count)| {
                pool.by_destination[key]
                    .ready(now, count, &available)
                    .map(|id| &pool.held[&id].0)
            });
        fresh.chain(held).take(limit).cloned().collect()
    }

    // Discovery may know only the incarnation. Reserve a known probe under
    // the same lock as ordinary admission, before taking a delivery slot.
    pub(crate) fn before_load(
        &self,
        id: OperationIncarnation,
        now: OffsetDateTime,
    ) -> Result<Option<Permit>, Blocked> {
        let mut pool = self.pool.lock().expect("breaker lock");
        // A descriptor pass over an unchanged outage must not remove
        // and rebuild a destination's indexes for every known row.
        if let Some((_, key)) = pool.held.get(&id)
            && let Some(blocked) = pool.entries.get(key).and_then(|entry| entry.refusal(now))
        {
            crate::metrics::record_breaker_blocked(key.task);
            return Err(blocked);
        }
        let Some((row, key)) = pool.forget_hint(id) else {
            return match self
                .overflow
                .lock()
                .expect("overflow lock")
                .blocked(id, now)
            {
                Some(blocked) => Err(blocked),
                None => Ok(None),
            };
        };
        match self.admit_locked(&mut pool, key.clone(), now) {
            Ok(permit) => Ok(Some(permit)),
            Err(blocked) => {
                self.hold(&mut pool, row, key, &blocked);
                Err(blocked)
            }
        }
    }

    pub(crate) fn after_load(
        &self,
        row: &OperationRow,
        key: Destination,
        now: OffsetDateTime,
    ) -> Result<Permit, Blocked> {
        let mut pool = self.pool.lock().expect("breaker lock");
        self.forget_hint(&mut pool, row.incarnation);
        match self.admit_locked(&mut pool, key.clone(), now) {
            Ok(permit) => Ok(permit),
            Err(blocked) => {
                self.hold(&mut pool, row.clone(), key, &blocked);
                Err(blocked)
            }
        }
    }

    fn hold(&self, pool: &mut Pool, row: OperationRow, key: Destination, blocked: &Blocked) {
        if pool.held.len() < RETRY_SLOTS {
            pool.hold(row, key);
        } else if let Some(due) = blocked.0 {
            // A probe in flight can succeed at any moment. Only a known
            // open interval justifies suppressing a scan for this exact
            // incarnation (service/history/queues/executable.go:950-981 @ v1.32.0).
            // Eviction can cost another bounded scan load, never a refusal.
            self.overflow
                .lock()
                .expect("overflow lock")
                .insert(row.incarnation, due);
        }
    }

    fn permit(&self, key: Destination, generation: u64) -> Permit {
        Permit {
            pool: Arc::downgrade(&self.pool),
            wake: if key.task == "callback" {
                self.callback_wake.clone()
            } else {
                self.wake.clone()
            },
            key,
            generation,
        }
    }
}

/// One admission. A lost caller releases its probe without inventing an
/// outcome. A pool-wide generation also fences replies across LRU eviction.
#[derive(Debug)]
pub struct Permit {
    pool: Weak<Mutex<Pool>>,
    wake: Arc<Notify>,
    key: Destination,
    generation: u64,
}

impl Permit {
    // Losing ownership must free a worker probe even when the broker's
    // independent route sweep has not run yet. A new probe changes the
    // generation before an old reply can report an outcome.
    pub(crate) fn bind_worker(&self, owner: &tokio_util::sync::CancellationToken) {
        if let Some(pool) = self.pool.upgrade()
            && let Some(entry) = pool
                .lock()
                .expect("breaker lock")
                .entries
                .get_mut(&self.key)
            && entry.generation == self.generation
            && matches!(entry.state, State::Probing)
        {
            entry.probe_owner = Some(owner.clone());
        }
    }

    /// Whether this admits a look for an endpoint, and not a call to one.
    pub(crate) fn is_look(&self) -> bool {
        self.key.task == MISSING_ENDPOINT
    }

    /// Record how the call ended. `down` says that the destination, and not this one
    /// call, was at fault.
    pub fn finish(mut self, down: bool, now: OffsetDateTime) {
        self.settle(Some((down, now)));
    }

    fn settle(&mut self, outcome: Option<(bool, OffsetDateTime)>) {
        let Some(pool) = std::mem::take(&mut self.pool).upgrade() else {
            return;
        };
        let mut pool = pool.lock().expect("breaker lock");
        let stamp = pool.tick();
        let Some(mut entry) = pool
            .entries
            .get(&self.key)
            .filter(|e| e.generation == self.generation)
            .cloned()
        else {
            return;
        };
        entry.used = stamp;
        let (trip, open) = self.key.limits();
        let mut retain = true;
        match &mut entry.state {
            State::Closed { failures, active } => {
                *active -= 1;
                if let Some((down, now)) = outcome {
                    *failures = if down { *failures + 1 } else { 0 };
                    if *failures == trip {
                        entry.generation = stamp;
                        entry.state = State::Open(now.saturating_add(open));
                    }
                }
                retain = !matches!(
                    entry.state,
                    State::Closed {
                        failures: 0,
                        active: 0
                    }
                );
            }
            State::Probing => {
                entry.probe_owner = None;
                entry.generation = stamp;
                match outcome {
                    Some((true, now)) => entry.state = State::Open(now.saturating_add(open)),
                    Some((false, _)) => retain = false,
                    None => entry.state = State::Open(time::PrimitiveDateTime::MIN.assume_utc()),
                }
                self.wake.notify_one();
            }
            State::Open(_) => unreachable!("open generation admits no requests"),
        }
        pool.replace(&self.key, retain.then_some(entry));
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        self.settle(None);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use std::cell::Cell;
    use tokio_util::sync::CancellationToken;

    fn endpoint() -> Destination {
        Destination::nexus(NamespaceId(uuid::Uuid::nil()), "endpoint", false)
    }

    const NOW: OffsetDateTime = OffsetDateTime::UNIX_EPOCH;

    fn fail(pool: &Breakers, key: &Destination, n: usize) {
        for _ in 0..n {
            pool.admit(key.clone(), NOW).unwrap().finish(true, NOW);
        }
    }

    #[test]
    fn breaker_streak_probe_and_late_outcomes() {
        let pool = Breakers::default();
        let key = endpoint();
        let late = pool.admit(key.clone(), NOW).unwrap();
        fail(&pool, &key, 5);
        assert!(!pool.blocked(&key));
        pool.admit(key.clone(), NOW).unwrap().finish(false, NOW);
        fail(&pool, &key, 5);
        assert!(!pool.blocked(&key));
        fail(&pool, &key, 1);
        assert!(pool.blocked(&key));
        late.finish(false, NOW);
        assert!(pool.admit(key.clone(), NOW + OPEN).is_err());
        let now = NOW + OPEN + Duration::NANOSECOND;
        let probe = pool.admit(key.clone(), now).unwrap();
        assert!(pool.blocked(&key));
        assert!(pool.admit(key.clone(), now).is_err());
        probe.finish(true, now);
        assert!(pool.admit(key.clone(), now + OPEN).is_err());
        let next = now + OPEN + Duration::NANOSECOND;
        drop(pool.admit(key.clone(), next).unwrap());
        pool.admit(key.clone(), next).unwrap().finish(false, next);
        assert!(!pool.blocked(&key));
        assert!(pool.pool.lock().unwrap().entries.is_empty());
    }

    #[test]
    fn breaker_partitions_delivery_and_namespace_but_shares_callback_paths() {
        let pool = Breakers::default();
        let start = endpoint();
        let ns = start.namespace;
        fail(&pool, &start, 6);
        assert_eq!(
            Destination::callback(ns, "HTTPS://user@caf%C3%A9.org/a"),
            Destination::callback(ns, "https://café.org/b")
        );
        let host = Destination::callback(ns, "https://example.org:443/a?x");
        fail(&pool, &host, 6);
        assert!(pool.blocked(&Destination::callback(ns, "https://example.org:443/b")));
        for other in [
            Destination::callback(ns, "http://example.org:443/b"),
            Destination::callback(ns, "https://example.org/b"),
            Destination::nexus(ns, "endpoint", true),
            Destination::nexus(ns, "other", false),
            Destination::nexus(NamespaceId(uuid::Uuid::from_u128(1)), "endpoint", false),
        ] {
            assert!(!pool.blocked(&other));
            pool.admit(other, NOW).unwrap().finish(false, NOW);
        }
        assert_eq!(pool.pool.lock().unwrap().entries.len(), 2);
    }

    #[test]
    fn a_missing_endpoint_holds_its_work_for_30_seconds_and_one_look_frees_all() {
        let pool = Breakers::default();
        let key = Destination::missing_endpoint("endpoint");
        // Nobody has looked yet, so several can look at the same time.
        let run = RunKey::new();
        let [first, second] = [1, 2].map(|event| {
            let look = pool.after_load(&start(run, event), key.clone(), NOW);
            look.expect("no look has failed")
        });
        assert!(first.is_look());
        assert!(!pool.blocked(&key));
        first.finish(true, NOW);
        second.finish(true, NOW);
        assert!(pool.blocked(&key));
        assert!(!pool.blocked(&Destination::missing_endpoint("other")));
        assert!(!pool.blocked(&endpoint()));
        for event in 1..=20 {
            assert!(
                pool.after_load(&start(run, event), key.clone(), NOW)
                    .is_err()
            );
        }
        check_indexes(&pool, NOW);

        let mut now = NOW;
        for _ in 0..3 {
            assert!(pool.ready(now + LOOK_AGAIN, 8, |_| true).is_empty());
            now += LOOK_AGAIN + Duration::NANOSECOND;
            let ready = pool.ready(now, 8, |_| true);
            assert_eq!(ready, vec![start(run, 1)]);
            let look = pool.before_load(ready[0].incarnation, now).unwrap();
            assert!(pool.ready(now, 8, |_| true).is_empty());
            look.unwrap().finish(true, now);
            let held = pool.after_load(&ready[0], key.clone(), now);
            assert!(held.is_err());
            check_indexes(&pool, now);
        }

        now += LOOK_AGAIN + Duration::NANOSECOND;
        let look = pool.before_load(start(run, 1).incarnation, now).unwrap();
        look.unwrap().finish(false, now);
        assert!(!pool.blocked(&key));
        let rest: Vec<_> = (2..=20).map(|event| start(run, event)).collect();
        assert_eq!(pool.ready(now, 100, |_| true), rest);
    }

    fn start(run: RunKey, event: i64) -> OperationRow {
        OperationRow {
            incarnation: OperationIncarnation {
                key: OperationKey {
                    source_run: run,
                    kind: OperationKind::NexusStart,
                    initiating_event: event,
                },
                requested_event: 0,
                attempt: 0,
            },
            source_home: ShardId(0),
            due_at: NOW,
            target: None,
        }
    }

    #[test]
    fn breaker_ready_skips_a_full_home_by_its_head() {
        let pool = Breakers::default();
        let key = endpoint();
        fail(&pool, &key, 6);
        let run = RunKey::new();
        for event in 1..=4096 {
            pool.publish(start(run, event), key.clone(), NOW);
        }
        let now = NOW + OPEN + Duration::NANOSECOND;
        pool.admit(key.clone(), now).unwrap().finish(false, now);
        let busy = pool.ready(now, 8, |_| true);
        let in_flight: Vec<_> = busy
            .iter()
            .map(|row| pool.before_load(row.incarnation, now).unwrap().unwrap())
            .collect();
        assert_eq!(in_flight.len(), 8);
        let visited = Cell::new(0);
        let available = |home| {
            visited.set(visited.get() + 1);
            home != ShardId(0)
        };
        assert!(pool.ready(now, 8, available).is_empty());
        assert_eq!(visited.get(), 1);

        for event in 4097..8192 {
            pool.publish(start(run, event), key.clone(), now);
        }
        let mut other = start(RunKey::new(), 8192);
        other.source_home = ShardId(1);
        pool.publish(other.clone(), key, now);
        visited.set(0);
        assert_eq!(pool.ready(now, 8, available), vec![other]);
        assert_eq!(visited.get(), 3);
    }

    #[test]
    fn breaker_ready_replaces_a_cancelled_worker_probe_before_it_drops() {
        let pool = Breakers::default();
        let key = endpoint();
        fail(&pool, &key, 6);
        let run = RunKey::new();
        for event in 1..=2 {
            pool.publish(start(run, event), key.clone(), NOW);
        }
        let mut other = start(RunKey::new(), 3);
        other.source_home = ShardId(1);
        other.due_at += Duration::SECOND;
        pool.publish(other.clone(), key.clone(), NOW);
        let now = NOW + OPEN + Duration::NANOSECOND;
        let lost = pool.admit(key.clone(), now).unwrap();
        let owner = CancellationToken::new();
        lost.bind_worker(&owner);
        check_indexes(&pool, now);
        owner.cancel();
        check_indexes(&pool, now);
        assert_eq!(
            pool.ready(now, 8, |home| home == ShardId(1)),
            vec![other.clone()]
        );
        assert_eq!(pool.ready(now, 8, |_| true), vec![start(run, 1)]);
        let next = pool
            .before_load(start(run, 1).incarnation, now)
            .unwrap()
            .unwrap();
        lost.finish(false, now);
        assert!(pool.ready(now, 8, |_| true).is_empty());
        next.finish(false, now);
        assert_eq!(pool.ready(now, 8, |_| true), vec![start(run, 2), other]);
    }

    #[test]
    fn breaker_overflow_is_bounded_and_recovers_each_incarnation_once() {
        let pool = Breakers::default();
        let key = endpoint();
        fail(&pool, &key, 6);
        let run = RunKey::new();
        let count = RETRY_SLOTS + 65_536 + 10;
        let first = Destination::nexus(key.namespace, "earlier", false);
        for _ in 0..6 {
            pool.admit(first.clone(), NOW)
                .unwrap()
                .finish(true, NOW - Duration::SECOND);
        }
        for event in 1..=count {
            let row = start(run, event as i64);
            let down = if event == RETRY_SLOTS + 1 {
                &first
            } else {
                &key
            };
            assert!(pool.after_load(&row, down.clone(), NOW).is_err());
        }
        {
            let pending = pool.pool.lock().unwrap();
            assert_eq!(pending.held.len(), RETRY_SLOTS);
            let overflow = pool.overflow.lock().unwrap();
            assert_eq!(overflow.deadlines.len(), 65_536);
            assert_eq!(overflow.expiry.len(), 65_536);
            assert_eq!(overflow.closes.len(), 65_536);
            let evicted = start(run, RETRY_SLOTS as i64 + 1);
            assert!(
                !overflow
                    .deadlines
                    .contains_key(&fingerprint(evicted.incarnation))
            );
        }
        let now = NOW + OPEN + Duration::NANOSECOND;
        let mut sent = std::collections::BTreeSet::new();
        loop {
            let ready = pool.ready(now, 8, |_| true);
            if ready.is_empty() {
                break;
            }
            for row in ready {
                let permit = pool.before_load(row.incarnation, now).unwrap().unwrap();
                assert!(sent.insert(row.incarnation));
                permit.finish(false, now);
            }
        }
        assert_eq!(sent.len(), RETRY_SLOTS);
        for event in RETRY_SLOTS + 1..=count {
            let row = start(run, event as i64);
            assert!(pool.before_load(row.incarnation, now).unwrap().is_none());
            let destination = if event == RETRY_SLOTS + 1 {
                &first
            } else {
                &key
            };
            let permit = pool.after_load(&row, destination.clone(), now).unwrap();
            assert!(sent.insert(row.incarnation));
            permit.finish(false, now);
        }
        assert_eq!(sent.len(), count);
        assert!(pool.ready(now, 8, |_| true).is_empty());
        let pending = pool.pool.lock().unwrap();
        assert!(pool.overflow.lock().unwrap().deadlines.is_empty());
        assert!(pending.held.is_empty());
    }

    #[test]
    fn breaker_overflow_reclaims_on_close_admission_and_expiry() {
        let pool = Breakers::default();
        let run = RunKey::new();
        let other = RunKey::new();
        let key = endpoint();
        let mut overflow = pool.overflow.lock().unwrap();
        for source in [run, other] {
            for event in 1..=3 {
                overflow.insert(start(source, event).incarnation, NOW + OPEN);
            }
        }
        drop(overflow);
        pool.forget(run, Some(1));
        pool.forget(other, None);
        assert!(
            pool.before_load(start(run, 1).incarnation, NOW)
                .unwrap()
                .is_none()
        );
        assert!(pool.before_load(start(run, 2).incarnation, NOW).is_err());
        assert_eq!(pool.overflow.lock().unwrap().deadlines.len(), 2);
        pool.after_load(&start(run, 2), key, NOW)
            .unwrap()
            .finish(false, NOW);
        assert_eq!(pool.overflow.lock().unwrap().deadlines.len(), 1);
        assert!(pool.ready(NOW + OPEN, 8, |_| true).is_empty());
        let overflow = pool.overflow.lock().unwrap();
        assert!(overflow.deadlines.is_empty());
        assert!(overflow.closes.is_empty());
        assert!(overflow.expiry.is_empty());
    }

    #[test]
    fn breaker_overflow_preserves_the_earliest_possible_probe() {
        let pool = Breakers::default();
        let key = endpoint();
        fail(&pool, &key, 6);
        let run = RunKey::new();
        let mut row = start(run, 0);
        for i in 0..=RETRY_SLOTS {
            row.incarnation.key.initiating_event = i as i64;
            pool.publish(row.clone(), key.clone(), NOW);
        }
        assert_eq!(pool.pool.lock().unwrap().held.len(), RETRY_SLOTS);
        assert!(pool.before_load(row.incarnation, NOW + OPEN).is_err());
        assert!(
            pool.before_load(row.incarnation, NOW + OPEN + Duration::NANOSECOND)
                .unwrap()
                .is_none()
        );
        let healthy = Destination::nexus(key.namespace, "healthy", false);
        row.incarnation.key.initiating_event += RETRY_SLOTS as i64;
        pool.publish(row.clone(), healthy, NOW);
        assert!(pool.before_load(row.incarnation, NOW).unwrap().is_some());
    }

    #[test]
    fn breaker_bounds_failed_hosts_and_evicts_idle_streaks_before_open_hosts() {
        let pool = Breakers::default();
        let key = endpoint();
        let host =
            |i: usize| Destination::callback(key.namespace, &format!("https://host-{i}.test/path"));
        fail(&pool, &key, 6);
        for i in 0..RETRY_SLOTS {
            fail(&pool, &host(i), 1);
        }
        assert!(pool.blocked(&key));
        assert!(!pool.pool.lock().unwrap().entries.contains_key(&host(0)));
        for i in 1..RETRY_SLOTS {
            fail(&pool, &host(i), 5);
        }
        assert!(pool.blocked(&key));
        fail(&pool, &host(RETRY_SLOTS), 1);
        assert!(!pool.blocked(&key));
        assert_eq!(pool.pool.lock().unwrap().entries.len(), RETRY_SLOTS);
        check_indexes(&pool, NOW);
    }

    fn check_due_rows<'a>(index: &DueRows, rows: impl Iterator<Item = &'a OperationRow>) {
        let mut homes = BTreeMap::<_, BTreeSet<_>>::new();
        for row in rows {
            homes
                .entry(row.source_home)
                .or_default()
                .insert((row.due_at, row.incarnation));
        }
        let heads = homes
            .iter()
            .map(|(&home, rows)| (*rows.first().unwrap(), home))
            .collect();
        assert_eq!(index.by_home, homes);
        assert_eq!(index.heads, heads);
    }

    fn check_indexes(breakers: &Breakers, now: OffsetDateTime) {
        let delay = breakers.probe_delay(now);
        let offered = breakers.ready(now, usize::MAX, |_| true);
        let pool = breakers.pool.lock().unwrap();
        let mut idle = BTreeMap::new();
        let mut blocked = BTreeMap::new();
        let mut deadlines = BTreeSet::new();
        for (key, entry) in &pool.entries {
            match entry.state {
                State::Closed { active: 0, .. } => {
                    idle.insert(entry.used, key.clone());
                }
                State::Closed { .. } => {}
                _ => {
                    blocked.insert(entry.used, key.clone());
                }
            }
            if let State::Open(until) = entry.state
                && key.task != "callback"
            {
                deadlines.insert((until, entry.used));
            }
        }
        assert_eq!(pool.idle, idle);
        assert_eq!(pool.blocked, blocked);
        assert_eq!(pool.deadlines, deadlines);
        assert_eq!(
            delay,
            deadlines
                .iter()
                .find(|(until, _)| *until >= now)
                .map(|(until, _)| (*until - now + Duration::NANOSECOND).unsigned_abs())
        );
        check_due_rows(&pool.fresh_due, pool.fresh.values().map(|(row, _)| row));
        let mut held = BTreeMap::<_, BTreeSet<_>>::new();
        let mut due = BTreeSet::new();
        for (row, key) in pool.held.values() {
            held.entry(key.clone())
                .or_default()
                .insert((row.due_at, row.incarnation));
        }
        assert_eq!(pool.by_destination.len(), held.len());
        for (key, rows) in &held {
            check_due_rows(
                &pool.by_destination[key],
                rows.iter().map(|(_, id)| &pool.held[id].0),
            );
            let first = rows.first().unwrap().0;
            let time = match pool.entries.get(key).map(|e| e.state) {
                Some(State::Open(until)) => first.max(until + Duration::NANOSECOND),
                _ => first,
            };
            due.insert((time, key.clone()));
        }
        assert_eq!(pool.held_due, due);
        let mut fresh: Vec<_> = pool
            .fresh
            .values()
            .filter(|(row, _)| row.due_at <= now)
            .map(|(row, _)| (row.due_at, row.incarnation))
            .collect();
        fresh.sort_unstable();
        let mut expected: Vec<_> = fresh.into_iter().map(|(_, id)| id).collect();
        for (_, key) in &due {
            let entry = pool.entries.get(key);
            if entry.and_then(|e| e.refusal(now)).is_some() {
                continue;
            }
            for &(time, id) in &held[key] {
                if time > now {
                    break;
                }
                expected.push(id);
                if entry.is_some_and(|e| !matches!(e.state, State::Closed { .. })) {
                    break;
                }
            }
        }
        drop(pool);
        let actual: Vec<_> = offered.into_iter().map(|row| row.incarnation).collect();
        assert_eq!(actual, expected);
    }

    proptest! {
        // Feature: v132-lifecycle-fidelity, Property 35
        // Only outcomes from the current generation affect the next admission.
        #[test]
        fn breaker_matches_library(
            actions in prop::collection::vec((0u8..10,any::<u8>()),1..200),
            initial_failures in 0usize..7,
        ) {
            let pool = Breakers::default();
            let key = endpoint();
            let mut now = NOW;
            let run = RunKey(uuid::Uuid::nil());
            let mut outstanding = vec![(0, pool.admit(key.clone(),now).unwrap())];
            fail(&pool,&key,initial_failures);
            let mut streak = initial_failures;
            let mut expires = (streak==6).then_some(now+Duration::seconds(60));
            let mut generation = usize::from(expires.is_some());
            let mut probing = false;
            for (action,index) in actions {
                if action<4 {
                    let allowed = !probing && expires.is_none_or(|until| now > until);
                    let admission = pool.admit(key.clone(),now);
                    prop_assert_eq!(admission.is_ok(),allowed);
                    if let Ok(permit) = admission {
                        if expires.take().is_some() {
                            probing = true;
                            generation += 1;
                        }
                        outstanding.push((generation,permit));
                    }
                } else if action<9 && !outstanding.is_empty() {
                    let (ticket,permit) = outstanding.swap_remove(usize::from(index)%outstanding.len());
                    let down = action<8;
                    permit.finish(down,now);
                    if ticket==generation {
                        streak = if down {streak+1} else {0};
                        if probing || streak==6 {
                            generation+=1;
                            expires = down.then_some(now+Duration::seconds(60));
                            probing=false;
                        }
                    }
                } else {
                    now+=Duration::seconds(i64::from(index) - 64);
                }
                prop_assert_eq!(pool.blocked(&key), probing || expires.is_some());
                let event = i64::from(index % 8);
                if index % 3 == 0 {
                    pool.forget(run, Some(event));
                } else {
                    let mut row = start(run, event);
                    row.source_home = ShardId(u32::from(index % 5));
                    row.due_at = now + Duration::seconds(i64::from(index));
                    pool.publish(row, key.clone(), now);
                }
                check_indexes(&pool, now);
            }
        }
    }
}
