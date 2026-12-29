//! Per-physical-queue matching observations for poll responses and Describe.
//! The edge scopes the poll and supplies its recent identities. The broker
//! records the match before the durable start so start latency cannot turn
//! a quick match into a scale-down. None of this state owns pending work.
//!
//! The counter pair for each priority has a common origin, including when
//! the first event is a dispatch after recovery. Describe and poller scaling
//! use the same counts (service/matching/physical_task_queue_manager.go:677-703,
//! 880-885,963-996 @ v1.32.0).
//!
//! A decision reads the polled version's part of the default queue's work,
//! not only the work routed to its queue. `Versions` divides both. All the
//! inputs are in memory, so a decision never waits for storage.

use std::{
    cell::Cell,
    collections::{BTreeMap, HashMap},
    future::Future,
    hash::Hash,
};

use tokio::time::{Duration, Instant};

use crate::{
    BrokerBacklogStats, PriorityBacklogStats, aggregate_priority_stats,
    runtime::queue_stats::{PolledVersion, Versions},
    task_event_window::TaskEventWindow,
    task_ordering::PRIORITY_LEVELS,
};

// Matching defaults (common/dynamicconfig/constants.go:1539-1561 @ v1.32.0).
/// A poll at this threshold already qualifies for a decrease.
pub const SCALING_WAIT_TIME: Duration = Duration::from_secs(1);
/// Only backlog strictly older than this qualifies for an increase.
pub const SCALING_BACKLOG_AGE: Duration = Duration::from_millis(200);
const SCALING_DECISIONS_PER_SECOND: f64 = 10.0;
const SCALING_RATE_RATIO: f64 = 1.2;

// The outgoing burst ratio is one. Dividing the price by the poller count
// permits proportionally more decisions without resetting the bucket
// (common/quotas/dynamic_rate_limiter_impl.go:11,57-63 and
// service/matching/physical_task_queue_manager.go:146-150,165,904-909 @ v1.32.0).
const SCALING_TOKENS_PER_DECISION: f64 = 1_000_000.0;

// Forget both the permit balance and the per-key observation origins when
// an idle queue unloads (common/dynamicconfig/constants.go:1320-1323 @ v1.32.0).
const QUEUE_IDLE_UNLOAD: Duration = Duration::from_secs(5 * 60);

/// Which queue's statistics a waiting task belongs to.
///
/// Work that isn't pinned waits on the default queue, even though a poll of
/// the current or ramping version takes it, so its queue in the broker doesn't
/// say where it counts (service/matching/task_queue_partition_manager.go:2122-2265 @ v1.32.0).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TaskSource {
    /// The default queue, whose statistics are divided among versions.
    Default,
    /// The queue the task is on: a pinned version's or a legacy build's.
    Own,
}

/// How many tasks wait, and the oldest one's age, by priority.
///
/// The bands are the ones that tasks are delivered in, so a key that a client
/// set above the last band counts in it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReadyBacklog([(usize, Duration); PRIORITY_LEVELS as usize]);

impl ReadyBacklog {
    /// Add `count` tasks of band `key`, the oldest of which waited `age`.
    pub fn add(&mut self, key: i16, count: usize, age: Duration) {
        let band = &mut self.0[band_index(key)];
        band.0 += count;
        band.1 = band.1.max(age);
    }

    /// How many tasks wait in all bands, and the oldest one's age.
    #[cfg(test)]
    pub(crate) fn total(&self) -> (usize, Duration) {
        let total = aggregate_priority_stats(&self.with_rates(Default::default()));
        (total.count, total.oldest_age)
    }

    /// These tasks with the add and dispatch rates of the queue they wait on.
    pub fn with_rates(&self, mut rates: PriorityBacklogStats) -> PriorityBacklogStats {
        for (key, &(count, oldest_age)) in (1..).zip(&self.0) {
            if count > 0 {
                rates.entry(key).or_default().merge(BrokerBacklogStats {
                    count,
                    oldest_age,
                    ..Default::default()
                });
            }
        }
        rates
    }
}

/// The position of priority `key` in an array with one entry per band.
pub(crate) fn band_index(key: i16) -> usize {
    (i32::from(key).clamp(1, PRIORITY_LEVELS) - 1) as usize
}

/// The ready work that a match saw, apart by [`TaskSource`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MatchBacklog {
    /// Work that counts on the default queue, whichever version's queue holds it.
    pub default: ReadyBacklog,
    /// Work that counts on the polled queue itself.
    pub own: ReadyBacklog,
}

impl MatchBacklog {
    pub(crate) fn of(&mut self, source: TaskSource) -> &mut ReadyBacklog {
        match source {
            TaskSource::Default => &mut self.default,
            TaskSource::Own => &mut self.own,
        }
    }
}

/// What a poll's match saw, recorded by the broker for the edge's decision.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PollMatch {
    /// When the match was made.
    pub at: Instant,
    /// Only a retry resets the wait measured from entry to matching
    /// (service/matching/matching_engine.go:3014-3019 @ v1.32.0).
    pub retried_at: Option<Instant>,
    /// The work waiting at the match, including a task taken from it, which
    /// stays in the backlog until it completes
    /// (service/matching/pri_task_reader.go:139-153 @ v1.32.0). A slow start
    /// or a concurrent take can't change it
    /// (service/matching/task_queue_partition_manager.go:848-851 @ v1.32.0).
    pub backlog: MatchBacklog,
}

impl PollMatch {
    /// How long the poll waited for this match, given when it reached matching.
    pub fn waited(&self, poll_started: Instant) -> Duration {
        self.at
            .saturating_duration_since(self.retried_at.unwrap_or(poll_started))
    }
}

/// A task at exactly the threshold still leaves the decision to rates
/// (service/matching/physical_task_queue_manager.go:915-929 @ v1.32.0).
fn is_aged(age: Duration) -> bool {
    age > SCALING_BACKLOG_AGE
}

/// The decision a poll gets when it waited `waited` for its match. A wait of
/// at least [`SCALING_WAIT_TIME`] is always told to drop a poller, before the
/// limiter is asked; `None` means the rest of the rule decides.
pub fn decide_by_wait(waited: Duration) -> Option<i32> {
    (waited >= SCALING_WAIT_TIME).then_some(-1)
}

#[derive(Debug)]
struct PriorityEvents {
    added: TaskEventWindow,
    dispatched: TaskEventWindow,
}

/// One queue's add and dispatch counts, its rate-limit delays, and its budget of
/// scaling decisions.
#[derive(Debug)]
pub struct QueueScaling {
    tokens: f64,
    filled: Instant,
    used: Instant,
    origin: Instant,
    bands: BTreeMap<i32, PriorityEvents>,
    rate_limited: TaskEventWindow,
}

impl QueueScaling {
    fn new(now: Instant) -> Self {
        Self {
            tokens: SCALING_DECISIONS_PER_SECOND * SCALING_TOKENS_PER_DECISION,
            filled: now,
            used: now,
            origin: now,
            bands: BTreeMap::new(),
            rate_limited: TaskEventWindow::new(Duration::ZERO),
        }
    }

    fn band(&mut self, key: i32, now: Duration) -> &mut PriorityEvents {
        self.bands.entry(key).or_insert_with(|| PriorityEvents {
            added: TaskEventWindow::new(now),
            dispatched: TaskEventWindow::new(now),
        })
    }

    /// Count a task of band `key` that arrived at `at`.
    pub fn added(&mut self, key: i32, at: Instant) {
        let now = at.duration_since(self.origin);
        self.band(key, now).added.inc(now, 1);
    }

    /// Count a task of band `key` that a poll took at `at`.
    pub fn dispatched(&mut self, key: i32, at: Instant) {
        let now = at.duration_since(self.origin);
        self.band(key, now).dispatched.inc(now, 1);
    }

    /// Count a match that a rate limit delayed at `at`.
    pub fn limited(&mut self, at: Instant) {
        // A delay belongs to the queue. Creating a priority here would
        // start its rate window before the first add or dispatch
        // (service/matching/physical_task_queue_manager.go:551-555,687-701 @ v1.32.0).
        self.rate_limited.inc(at.duration_since(self.origin), 1);
    }

    #[cfg(test)]
    fn snapshot(&self, now: Instant) -> PriorityBacklogStats {
        self.snapshot_with_limit(now).0
    }

    fn snapshot_with_limit(&self, now: Instant) -> (PriorityBacklogStats, bool) {
        let now = now.duration_since(self.origin);
        // Matching applies the same flag to every priority band
        // (service/matching/physical_task_queue_manager.go:687-701 @ v1.32.0).
        let rate_limiting_active = self.rate_limited.rate(now) > 0.0;
        let bands = self
            .bands
            .iter()
            .map(|(&key, band)| {
                (
                    key,
                    BrokerBacklogStats {
                        add_rate: band.added.rate(now),
                        dispatch_rate: band.dispatched.rate(now),
                        rate_limiting_active,
                        ..Default::default()
                    },
                )
            })
            .collect();
        (bands, rate_limiting_active)
    }

    fn allow(&mut self, now: Instant, recent_pollers: usize) -> bool {
        let depth = SCALING_DECISIONS_PER_SECOND * SCALING_TOKENS_PER_DECISION;
        let refill = now.saturating_duration_since(self.filled).as_secs_f64() * depth;
        self.tokens = (self.tokens + refill).min(depth);
        self.filled = self.filled.max(now);
        let price = (SCALING_TOKENS_PER_DECISION / recent_pollers.max(1) as f64).trunc();
        if price > self.tokens {
            return false;
        }
        self.tokens -= price;
        true
    }
}

/// The add and dispatch rates that one decision divides, read at one moment
/// so that both queues' windows end together.
#[derive(Debug)]
pub(crate) struct DecisionRates {
    default: PriorityBacklogStats,
    /// Empty for a poll on the default queue.
    own: PriorityBacklogStats,
}

/// The decision for a poll that waited too short a time to drop a poller and
/// was granted its queue's budget: one more poller for aged backlog, or for
/// work added faster than it is dispatched. A sticky queue and our single
/// normal partition both see all of their work, so both can use the rates
/// (service/matching/physical_task_queue_manager.go:911-942 @ v1.32.0).
pub(crate) fn decide_by_share(
    matched: &PollMatch,
    rates: DecisionRates,
    versions: &Versions,
    polled: &PolledVersion,
) -> Option<i32> {
    let stats = aggregate_priority_stats(&versions.polled_stats(
        matched.backlog.default.with_rates(rates.default),
        matched.backlog.own.with_rates(rates.own),
        polled,
    ));
    if stats.count > 0 && is_aged(stats.oldest_age) {
        return Some(1);
    }
    scale_for_rates(stats)
}

fn scale_for_rates(stats: BrokerBacklogStats) -> Option<i32> {
    // Widen each wire rate before dividing. With no dispatches a positive
    // numerator gives infinity and an idle queue gives NaN
    // (service/matching/physical_task_queue_manager.go:928-932 @ v1.32.0).
    (f64::from(stats.add_rate) / f64::from(stats.dispatch_rate) > SCALING_RATE_RATIO).then_some(1)
}

/// A broker owns one book per physical queue kind. Keeping the counters
/// outside the ready list retains drained bands and sync matches.
#[derive(Debug)]
pub struct ScalingBook<K> {
    queues: HashMap<K, QueueScaling>,
    swept: Option<Instant>,
}

impl<K> Default for ScalingBook<K> {
    fn default() -> Self {
        Self {
            queues: HashMap::new(),
            swept: None,
        }
    }
}

impl<K: Clone + Eq + Hash> ScalingBook<K> {
    /// The counts of `queue`, which begin with this call if it has none.
    pub fn queue(&mut self, queue: &K, now: Instant) -> &mut QueueScaling {
        self.sweep(now);
        if !self.queues.contains_key(queue) {
            self.queues.insert(queue.clone(), QueueScaling::new(now));
        }
        let state = self
            .queues
            .get_mut(queue)
            .expect("queue scaling state was just inserted");
        state.used = now;
        state
    }

    /// The add and dispatch rates of `queue` by priority, with no backlog.
    pub fn snapshot(&mut self, queue: &K, now: Instant) -> PriorityBacklogStats {
        self.snapshot_with_limit(queue, now).0
    }

    /// Whether a poll that `matched` on a queue without deployment versions should have
    /// one more poller beside it. All of such a queue's work is its own, so nothing is
    /// divided between versions. `None` also when the budget is spent.
    pub fn decide_unversioned(
        &mut self,
        queue: &K,
        matched: &PollMatch,
        now: Instant,
        recent_pollers: usize,
    ) -> Option<i32> {
        decide_by_share(
            matched,
            self.admit_decision(queue, queue, now, recent_pollers)?,
            &Versions::default(),
            &PolledVersion::Default,
        )
    }

    /// Spend one decision of `polled`'s budget and read the rates it needs.
    /// `None` means the budget is spent. A long wait's decrease doesn't come
    /// here, and a granted poll pays even if it gets no suggestion
    /// (service/matching/physical_task_queue_manager.go:892-910 @ v1.32.0).
    pub(crate) fn admit_decision(
        &mut self,
        default: &K,
        polled: &K,
        now: Instant,
        recent_pollers: usize,
    ) -> Option<DecisionRates> {
        self.queue(polled, now)
            .allow(now, recent_pollers)
            .then(|| DecisionRates {
                default: self.snapshot(default, now),
                own: if polled == default {
                    PriorityBacklogStats::new()
                } else {
                    self.snapshot(polled, now)
                },
            })
    }

    // A delay can precede the first add or dispatch on a promoted queue.
    // Preserve the flag even when only the backlog supplies priority keys.
    pub(crate) fn snapshot_with_limit(
        &mut self,
        queue: &K,
        now: Instant,
    ) -> (PriorityBacklogStats, bool) {
        self.sweep(now);
        self.queues
            .get_mut(queue)
            .map(|state| {
                state.used = now;
                state.snapshot_with_limit(now)
            })
            .unwrap_or_default()
    }

    // Amortize cleanup over a bucket instead of walking all queues per event.
    fn sweep(&mut self, now: Instant) {
        if self
            .swept
            .is_some_and(|swept| now.saturating_duration_since(swept) < TaskEventWindow::BUCKET)
        {
            return;
        }
        self.swept = Some(now);
        self.queues
            .retain(|_, scaling| now.saturating_duration_since(scaling.used) < QUEUE_IDLE_UNLOAD);
    }
}

tokio::task_local! {
    static POLL_MATCH: Cell<Option<PollMatch>>;
}

/// Run one poll with a slot for what its match saw, returning the poll's
/// output and the last match recorded in the slot. The edge installs this
/// around a poll, including every retry after a task that could not start,
/// and asks for the scaling decision from the match it returns. A poll the
/// edge runs in several parts passes each part the match the last one
/// returned as `previous`, so a later match still counts as a retry.
pub async fn scope_poll_match<F: Future>(
    previous: Option<PollMatch>,
    future: F,
) -> (F::Output, Option<PollMatch>) {
    POLL_MATCH
        .scope(Cell::new(previous), async move {
            let output = future.await;
            (output, POLL_MATCH.with(Cell::get))
        })
        .await
}

/// Record a match made at `at` by a broker poll that began at `began`, in the
/// slot of the poll running on this task, if it has one. A slot that already
/// holds a match belongs to a poll retrying after a task it could not start,
/// so this match's wait runs from `began`. `backlog` runs only for a poll with
/// a slot. Call this under the take's lock, so that a competing poll can't
/// change what it reads.
pub fn record_poll_match(began: Instant, at: Instant, backlog: impl FnOnce() -> MatchBacklog) {
    let _ = POLL_MATCH.try_with(|slot| {
        let retried_at = slot.get().is_some().then_some(began);
        slot.set(Some(PollMatch {
            at,
            retried_at,
            backlog: backlog(),
        }));
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One task that waited `age` on the default queue.
    fn waiting(age: Duration) -> MatchBacklog {
        let mut backlog = MatchBacklog::default();
        backlog.default.add(3, 1, age);
        backlog
    }

    fn aged() -> MatchBacklog {
        waiting(SCALING_BACKLOG_AGE + Duration::from_nanos(1))
    }

    /// The decision for a poll on the default queue `1`, which no version takes
    /// work from.
    fn decide(
        book: &mut ScalingBook<u8>,
        now: Instant,
        recent_pollers: usize,
        backlog: MatchBacklog,
    ) -> Option<i32> {
        let matched = PollMatch {
            at: now,
            retried_at: None,
            backlog,
        };
        book.decide_unversioned(&1, &matched, now, recent_pollers)
    }

    #[tokio::test(start_paused = true)]
    async fn rate_limit_does_not_open_a_priority_window() {
        let now = Instant::now();
        let mut scaling = QueueScaling::new(now);
        scaling.limited(now);
        let later = now + Duration::from_secs(1);
        assert!(scaling.snapshot(later).is_empty());
        scaling.dispatched(2, later);
        let stats = scaling.snapshot(later + Duration::from_secs(1));
        assert_eq!(stats[&2].dispatch_rate, 1.0);
        assert!(stats[&2].rate_limiting_active);
    }

    #[tokio::test(start_paused = true)]
    async fn a_long_wait_drops_a_poller_before_the_limiter() {
        assert_eq!(decide_by_wait(SCALING_WAIT_TIME), Some(-1));
        assert_eq!(
            decide_by_wait(SCALING_WAIT_TIME - Duration::from_millis(1)),
            None
        );
    }

    #[tokio::test(start_paused = true)]
    async fn aged_backlog_adds_a_poller_on_any_queue() {
        let now = Instant::now();
        let mut book = ScalingBook::default();
        assert_eq!(decide(&mut book, now, 1, aged()), Some(1));
        assert_eq!(
            decide(&mut book, now + Duration::from_millis(100), 1, aged()),
            Some(1)
        );
        assert_eq!(
            decide(&mut book, now, 1, waiting(SCALING_BACKLOG_AGE)),
            None
        );
    }

    #[tokio::test(start_paused = true)]
    async fn rate_pressure_uses_the_wire_values_widened_before_division() {
        let stats = |add_rate, dispatch_rate| BrokerBacklogStats {
            add_rate,
            dispatch_rate,
            ..Default::default()
        };
        assert_eq!(scale_for_rates(stats(6.0, 5.0)), None);
        assert_eq!(scale_for_rates(stats(1.2_f32, 1.0)), Some(1));
        assert_eq!(scale_for_rates(stats(1.0, 0.0)), Some(1));
    }

    #[tokio::test(start_paused = true)]
    async fn balanced_or_idle_rates_give_no_decision() {
        let now = Instant::now();
        let mut idle = ScalingBook::default();
        // 0/0 is NaN, which is not above the ratio.
        assert_eq!(decide(&mut idle, now, 1, MatchBacklog::default()), None);

        let mut balanced = ScalingBook::default();
        balanced.queue(&1, now).added(3, now);
        balanced.queue(&1, now).dispatched(3, now);
        let later = now + Duration::from_millis(100);
        assert_eq!(
            decide(&mut balanced, later, 1, MatchBacklog::default()),
            None
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_first_dispatch_is_rated_over_the_keys_age() {
        let start = Instant::now();
        let mut book = ScalingBook::default();
        for _ in 0..5 {
            book.queue(&1, start).added(3, start);
        }
        let later = start + Duration::from_millis(500);
        book.queue(&1, later).dispatched(3, later);
        let rates = aggregate_priority_stats(&book.snapshot(&1, later));
        assert!((rates.add_rate - 10.0).abs() < 1e-3);
        assert!((rates.dispatch_rate - 2.0).abs() < 1e-3);
        assert_eq!(
            decide(&mut book, later, 1, MatchBacklog::default()),
            Some(1)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn the_limiter_grants_ten_decisions_a_second_per_recent_poller() {
        let now = Instant::now();
        let mut one = ScalingBook::default();
        let granted = (0..20)
            .filter(|_| decide(&mut one, now, 1, aged()).is_some())
            .count();
        assert_eq!(granted, 10);
        assert_eq!(
            decide(&mut one, now + Duration::from_millis(100), 1, aged()),
            Some(1)
        );

        let mut four = ScalingBook::default();
        let granted = (0..100)
            .filter(|_| decide(&mut four, now, 4, aged()).is_some())
            .count();
        assert_eq!(granted, 40);
    }

    // The budget belongs to the polled queue. A version's polls don't spend the
    // default queue's, whose rates they read.
    #[tokio::test(start_paused = true)]
    async fn a_decision_charges_the_polled_queue_only() {
        let now = Instant::now();
        let mut book = ScalingBook::default();
        book.queue(&1, now).added(3, now);
        let later = now + Duration::from_secs(1);
        for _ in 0..10 {
            let rates = book.admit_decision(&1, &2, later, 1).expect("a decision");
            assert_eq!(rates.default[&3].add_rate, 1.0);
            assert!(rates.own.is_empty());
        }
        assert!(book.admit_decision(&1, &2, later, 1).is_none());
        assert!(book.admit_decision(&1, &1, later, 1).is_some());
    }

    #[test]
    fn ready_bands_clamp_the_keys_that_clients_can_send() {
        let mut backlog = ReadyBacklog::default();
        for key in [i16::MIN, 0, 1, 5, 6, i16::MAX] {
            backlog.add(key, 1, Duration::from_secs(1));
        }
        let bands = backlog.with_rates(Default::default());
        assert!(bands.keys().eq([&1, &5]));
        assert_eq!((bands[&1].count, bands[&5].count), (3, 3));
    }

    #[tokio::test(start_paused = true)]
    async fn rates_divide_by_the_tracker_age_until_the_window_fills() {
        let start = Instant::now();
        let mut queue = QueueScaling::new(start);
        for _ in 0..10 {
            queue.added(3, start);
        }
        assert_eq!(
            queue.snapshot(start + Duration::from_secs(2))[&3].add_rate,
            5.0
        );
        assert_eq!(
            queue.snapshot(start + Duration::from_secs(40))[&3].add_rate,
            0.0
        );
    }

    #[tokio::test(start_paused = true)]
    async fn rates_sum_over_priority_keys() {
        let now = Instant::now();
        let mut scaling = QueueScaling::new(now);
        scaling.added(1, now);
        scaling.added(3, now);
        scaling.dispatched(3, now);
        let later = now + Duration::from_secs(1);
        let by_priority = scaling.snapshot(later);
        assert_eq!(by_priority.len(), 2);
        assert_eq!(by_priority[&1].dispatch_rate, 0.0);
        let rates = aggregate_priority_stats(&scaling.snapshot(later));
        assert!((rates.add_rate - 2.0).abs() < 1e-3);
        assert!((rates.dispatch_rate - 1.0).abs() < 1e-3);
    }

    #[tokio::test(start_paused = true)]
    async fn an_idle_queue_starts_afresh() {
        let now = Instant::now();
        let mut book = ScalingBook::<u8>::default();
        book.queue(&1, now).added(3, now);
        let later = now + QUEUE_IDLE_UNLOAD + Duration::from_secs(1);
        assert!(book.snapshot(&1, later).is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_retry_times_its_wait_from_its_own_try() {
        let start = Instant::now();
        let (_, matched) = scope_poll_match(None, async {
            record_poll_match(start, start + Duration::from_millis(10), aged);
            record_poll_match(
                start + Duration::from_millis(20),
                start + Duration::from_millis(30),
                MatchBacklog::default,
            );
        })
        .await;
        let matched = matched.expect("the poll matched");
        assert_eq!(matched.backlog, MatchBacklog::default());
        assert_eq!(matched.waited(start), Duration::from_millis(10));

        let (_, first) = scope_poll_match(None, async {
            record_poll_match(
                start,
                start + Duration::from_millis(10),
                MatchBacklog::default,
            );
        })
        .await;
        let first = first.expect("the poll matched");
        assert_eq!(
            first.waited(start - Duration::from_millis(5)),
            Duration::from_millis(15)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_start_does_not_age_the_match() {
        let backlog = waiting(SCALING_BACKLOG_AGE);
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(
            decide(&mut ScalingBook::default(), Instant::now(), 1, backlog),
            None
        );
    }

    #[tokio::test]
    async fn recording_without_a_slot_reads_no_backlog() {
        let now = Instant::now();
        record_poll_match(now, now, || panic!("backlog read without a slot"));
    }
}
