//! Per-physical-queue matching observations for poll responses and Describe.
//! The edge scopes the poll and supplies its recent identities. The broker
//! records the match before the durable start so start latency cannot turn
//! a quick match into a scale-down. None of this state owns pending work.
//!
//! The counter pair for each priority has a common origin, including when
//! the first event is a dispatch after recovery. Describe and poller scaling
//! use the same counts (service/matching/physical_task_queue_manager.go:677-703,
//! 880-885,963-996 @ v1.32.0).

use std::{
    cell::Cell,
    collections::{BTreeMap, HashMap},
    future::Future,
    hash::Hash,
};

use tokio::time::{Duration, Instant};

use crate::{
    BrokerBacklogStats, PriorityBacklogStats, aggregate_priority_stats,
    task_event_window::TaskEventWindow,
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

/// What a poll's match saw, recorded by the broker for the edge's decision.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PollMatch {
    /// When the match was made.
    pub at: Instant,
    /// Only a retry resets the wait measured from entry to matching
    /// (service/matching/matching_engine.go:3014-3019 @ v1.32.0).
    pub retried_at: Option<Instant>,
    /// How old the task taken from the queue's backlog was at the match.
    /// A taken backlog task stays visible until completion
    /// (service/matching/pri_task_reader.go:139-153 @ v1.32.0).
    /// Sync matches, queries and work from another queue carry no age.
    pub taken_age: Option<Duration>,
    /// Whether the polled queue had aged work at the match, including
    /// the task taken. A slow start or a concurrent take cannot change it
    /// (service/matching/task_queue_partition_manager.go:848-851 @ v1.32.0).
    pub aged_backlog: bool,
}

impl PollMatch {
    /// How long the poll waited for this match, given when it reached matching.
    pub fn waited(&self, poll_started: Instant) -> Duration {
        self.at
            .saturating_duration_since(self.retried_at.unwrap_or(poll_started))
    }

    /// Evaluate age at the match, before time spent starting the task
    /// (service/matching/task_queue_partition_manager.go:848-851 @ v1.32.0).
    pub fn took_aged_backlog(&self) -> bool {
        self.taken_age.is_some_and(is_aged)
    }
}

/// A task at exactly the threshold still leaves the decision to rates
/// (service/matching/physical_task_queue_manager.go:915-929 @ v1.32.0).
pub(crate) fn is_aged(age: Duration) -> bool {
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

#[derive(Debug)]
pub(crate) struct QueueScaling {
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

    pub(crate) fn added(&mut self, key: i32, at: Instant) {
        let now = at.duration_since(self.origin);
        self.band(key, now).added.inc(now, 1);
    }

    pub(crate) fn dispatched(&mut self, key: i32, at: Instant) {
        let now = at.duration_since(self.origin);
        self.band(key, now).dispatched.inc(now, 1);
    }

    pub(crate) fn limited(&mut self, at: Instant) {
        // A delay belongs to the queue. Creating a priority here would
        // start its rate window before the first add or dispatch
        // (service/matching/physical_task_queue_manager.go:551-555,687-701 @ v1.32.0).
        self.rate_limited.inc(at.duration_since(self.origin), 1);
    }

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

    // Wait-based decreases bypass this budget. A short poll spends a
    // permit even if it ultimately receives no suggestion. Sticky queues
    // have the same complete view as our single normal partition
    // (service/matching/physical_task_queue_manager.go:892-942 @ v1.32.0).
    pub(crate) fn decide(
        &mut self,
        now: Instant,
        recent_pollers: usize,
        backlog_aged: impl FnOnce() -> bool,
    ) -> Option<i32> {
        if !self.allow(now, recent_pollers) {
            return None;
        }
        if backlog_aged() {
            return Some(1);
        }
        let stats = aggregate_priority_stats(&self.snapshot(now));
        scale_for_rates(stats)
    }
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
pub(crate) struct ScalingBook<K> {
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
    pub(crate) fn queue(&mut self, queue: &K, now: Instant) -> &mut QueueScaling {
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

    pub(crate) fn snapshot(&mut self, queue: &K, now: Instant) -> PriorityBacklogStats {
        self.snapshot_with_limit(queue, now).0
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
/// so this match's wait runs from `began`.
pub fn record_poll_match(began: Instant, at: Instant, taken_age: Option<Duration>) {
    record_backlog_match(began, at, taken_age, || false);
}

// Only a scoped poll needs to inspect the ready list. Sample it before
// releasing the take lock so a competing poll cannot change the result.
pub(crate) fn record_backlog_match(
    began: Instant,
    at: Instant,
    taken_age: Option<Duration>,
    remaining_aged: impl FnOnce() -> bool,
) {
    let _ = POLL_MATCH.try_with(|slot| {
        let retried_at = slot.get().is_some().then_some(began);
        slot.set(Some(PollMatch {
            at,
            retried_at,
            taken_age,
            // A single aged task is sufficient. Avoid walking the ready list
            // on every take while draining an old backlog under the broker lock
            // (service/matching/physical_task_queue_manager.go:915-922 @ v1.32.0).
            aged_backlog: taken_age.is_some_and(is_aged) || remaining_aged(),
        }));
    });
}

#[cfg(test)]
mod tests {
    use super::*;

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
        let mut scaling = QueueScaling::new(now);
        assert_eq!(scaling.decide(now, 1, || true), Some(1));
        assert_eq!(
            scaling.decide(now + Duration::from_millis(100), 1, || true),
            Some(1)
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
        let mut idle = QueueScaling::new(now);
        // 0/0 is NaN, which is not above the ratio.
        assert_eq!(idle.decide(now, 1, || false), None);

        let mut balanced = QueueScaling::new(now);
        balanced.added(3, now);
        balanced.dispatched(3, now);
        assert_eq!(
            balanced.decide(now + Duration::from_millis(100), 1, || false),
            None
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_first_dispatch_is_rated_over_the_keys_age() {
        let start = Instant::now();
        let mut scaling = QueueScaling::new(start);
        for _ in 0..5 {
            scaling.added(3, start);
        }
        let later = start + Duration::from_millis(500);
        scaling.dispatched(3, later);
        let rates = aggregate_priority_stats(&scaling.snapshot(later));
        assert!((rates.add_rate - 10.0).abs() < 1e-3);
        assert!((rates.dispatch_rate - 2.0).abs() < 1e-3);
        assert_eq!(scaling.decide(later, 1, || false), Some(1));
    }

    #[tokio::test(start_paused = true)]
    async fn the_limiter_grants_ten_decisions_a_second_per_recent_poller() {
        let now = Instant::now();
        let mut one = QueueScaling::new(now);
        let granted = (0..20)
            .filter(|_| one.decide(now, 1, || true).is_some())
            .count();
        assert_eq!(granted, 10);
        assert_eq!(
            one.decide(now + Duration::from_millis(100), 1, || true),
            Some(1)
        );

        let mut four = QueueScaling::new(now);
        let granted = (0..100)
            .filter(|_| four.decide(now, 4, || true).is_some())
            .count();
        assert_eq!(granted, 40);
    }

    #[tokio::test(start_paused = true)]
    async fn backlog_is_read_only_after_the_limiter_grants() {
        let now = Instant::now();
        let mut scaling = QueueScaling::new(now);
        for _ in 0..10 {
            scaling.decide(now, 1, || false);
        }
        assert_eq!(
            scaling.decide(now, 1, || panic!("backlog read without a grant")),
            None
        );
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
            record_poll_match(
                start,
                start + Duration::from_millis(10),
                Some(Duration::ZERO),
            );
            record_poll_match(
                start + Duration::from_millis(20),
                start + Duration::from_millis(30),
                None,
            );
        })
        .await;
        let matched = matched.expect("the poll matched");
        assert_eq!(matched.taken_age, None);
        assert_eq!(matched.waited(start), Duration::from_millis(10));

        let (_, first) = scope_poll_match(None, async {
            record_poll_match(start, start + Duration::from_millis(10), None);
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
        let at = Instant::now();
        let matched = PollMatch {
            at,
            retried_at: None,
            taken_age: Some(SCALING_BACKLOG_AGE),
            aged_backlog: false,
        };
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(!matched.took_aged_backlog());
    }

    #[tokio::test(start_paused = true)]
    async fn an_aged_take_skips_the_ready_list() {
        let at = Instant::now();
        let (_, matched) = scope_poll_match(None, async {
            record_backlog_match(
                at,
                at,
                Some(SCALING_BACKLOG_AGE + Duration::from_nanos(1)),
                || panic!("the taken task already qualifies"),
            );
        })
        .await;
        assert!(matched.unwrap().aged_backlog);
    }

    #[tokio::test]
    async fn recording_without_a_slot_is_harmless() {
        let now = Instant::now();
        record_poll_match(now, now, None);
    }
}
