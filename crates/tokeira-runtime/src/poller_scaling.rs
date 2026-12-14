//! Poller-scaling decisions and task-queue add/dispatch rates, as v1.31.0's
//! matching makes and reports them.
//!
//! A poll that returns a task carries a `PollerScalingDecision`: a hint that
//! the worker add a poller (`+1`) or drop one (`-1`). v1.31.0 decides per
//! physical queue, right after the poll matched and before the task starts
//! (`makePollerScalingDecisionImpl`,
//! `service/matching/physical_task_queue_manager.go:848-895` @ v1.31.0, called
//! from `PollTask`, `task_queue_partition_manager.go:616-619` @ v1.31.0), from:
//!
//! - how long the poll waited for its match;
//! - how many workers polled the queue recently, which sets the price of a
//!   decision on the queue's decision limiter;
//! - the queue's backlog, which still holds the task the poll took until that
//!   task's start ends;
//! - the rates at which tasks were added to and dispatched from the queue.
//!
//! Tokeira splits the decision across the edge and the broker. The broker sees
//! the match, so it records the match in the slot the edge installs around the
//! poll ([`scope_poll_match`], [`record_poll_match`]). The edge owns the poller
//! history, so once the poll returns it asks the runtime for the decision with
//! the recent-poller count; the broker then applies [`QueueScaling::decide`] to
//! the match and its queue's state. The broker reads its queue when the edge
//! asks, after the task started, where v1.31.0 reads it at the match; the
//! [`PollMatch`] carries the taken task's age so that task still counts.
//!
//! The add and dispatch rates are also `DescribeTaskQueue`'s `tasks_add_rate`
//! and `tasks_dispatch_rate`
//! (`GetStatsByPriority`, `physical_task_queue_manager.go:646-664` @ v1.31.0).
//!
//! Everything here is a delivery optimiser's observation: losing it loses no
//! work and changes no workflow outcome.

use std::{
    cell::Cell,
    collections::{BTreeMap, HashMap},
    future::Future,
    hash::Hash,
};

use tokio::time::{Duration, Instant};

/// A poll that waited at least this long is told to drop a poller
/// (`matching.pollerScalingWaitTime`, `common/dynamicconfig/constants.go` @
/// v1.31.0).
pub const SCALING_WAIT_TIME: Duration = Duration::from_secs(1);

/// A backlog older than this asks for another poller
/// (`matching.pollerScalingMinimumBacklog`, same file).
pub const SCALING_BACKLOG_AGE: Duration = Duration::from_millis(200);

/// Decisions a queue may give each second with one recent poller
/// (`matching.pollerScalingDecisionsPerSecond`, same file).
const SCALING_DECISIONS_PER_SECOND: f64 = 10.0;

/// v1.31.0 scales the limiter's rate and burst by this and charges a decision
/// this over the recent-poller count, so more pollers buy more decisions
/// (`physical_task_queue_manager.go:145-147, 861-867` @ v1.31.0).
const SCALING_TOKENS_PER_DECISION: f64 = 1_000_000.0;

/// Adding tasks more than this many times faster than they are dispatched asks
/// for another poller (`physical_task_queue_manager.go:882` @ v1.31.0).
const SCALING_RATE_RATIO: f32 = 1.2;

/// The add and dispatch rates' window and bucket: tasks counted over the last
/// 30 seconds in 5-second buckets, the newest one partial (`newTaskTracker`,
/// `matching_engine.go:3580`, and `task_tracker.go` @ v1.31.0).
const RATE_WINDOW: Duration = Duration::from_secs(30);
const RATE_BUCKET: Duration = Duration::from_secs(5);
const RATE_BUCKETS: usize = 7;

/// A queue nobody added to, dispatched from or asked about for this long
/// forgets its rates and limiter, as v1.31.0 unloads an idle physical queue
/// and starts the next one afresh (`matching.maxTaskQueueIdleTime`,
/// `common/dynamicconfig/constants.go` @ v1.31.0).
const QUEUE_IDLE_UNLOAD: Duration = Duration::from_secs(5 * 60);

/// Tasks a queue added or dispatched recently, as a rate.
///
/// The rate divides the window's count by the window's length, or by the
/// tracker's age while it is younger than that, so a new queue's first tasks
/// read as their true rate rather than a thirtieth of it (`taskTracker.rate`,
/// `task_tracker.go` @ v1.31.0).
#[derive(Clone, Debug)]
pub struct TaskRate {
    created: Instant,
    bucket_started: Instant,
    buckets: [u32; RATE_BUCKETS],
    current: usize,
}

impl TaskRate {
    /// A tracker that starts counting at `now`.
    pub fn new(now: Instant) -> Self {
        Self {
            created: now,
            bucket_started: now,
            buckets: [0; RATE_BUCKETS],
            current: 0,
        }
    }

    /// Move to the bucket `now` falls in, clearing every bucket passed over.
    fn advance(&mut self, now: Instant) {
        let elapsed = now.saturating_duration_since(self.bucket_started);
        let passed = elapsed.as_nanos() / RATE_BUCKET.as_nanos();
        if passed == 0 {
            return;
        }
        for _ in 0..passed.min(RATE_BUCKETS as u128) {
            self.current = (self.current + 1) % RATE_BUCKETS;
            self.buckets[self.current] = 0;
        }
        let passed = u32::try_from(passed).unwrap_or(u32::MAX);
        self.bucket_started += RATE_BUCKET.saturating_mul(passed);
    }

    /// Count one task at `now`.
    pub fn count(&mut self, now: Instant) {
        self.advance(now);
        self.buckets[self.current] = self.buckets[self.current].saturating_add(1);
    }

    /// Tasks a second at `now`. `f32`, as v1.31.0's `TaskQueueStats` rates
    /// are, so a decision's ratio rounds as it does there.
    pub fn per_second(&mut self, now: Instant) -> f32 {
        self.advance(now);
        let total: u32 = self.buckets.iter().sum();
        let span = (now.saturating_duration_since(self.bucket_started) + RATE_WINDOW)
            .min(now.saturating_duration_since(self.created));
        if span.is_zero() {
            return 0.0;
        }
        total as f32 / span.as_secs_f32()
    }
}

/// A queue's add and dispatch rates, in tasks a second.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct TaskRates {
    /// `tasks_add_rate`.
    pub add: f32,
    /// `tasks_dispatch_rate`.
    pub dispatch: f32,
}

/// What a poll's match saw, recorded by the broker for the edge's decision.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PollMatch {
    /// When the match was made.
    pub at: Instant,
    /// When the broker poll that matched began, if the poll took a task it
    /// could not start before this one. v1.31.0 times each try of a poll
    /// afresh (`localPollStartTime` is set on each `pollTask`,
    /// `matching_engine.go:2816` @ v1.31.0); the first try's wait runs from
    /// when the poll reached matching, which only the edge knows.
    pub retried_at: Option<Instant>,
    /// How old the task taken from the queue's backlog was at the match.
    /// v1.31.0's backlog holds a task until its start ends (`completeTask`
    /// releases it, `pri_task_reader.go:111` @ v1.31.0), so the decision still
    /// counts it. `None` for a task handed to a waiting poll, a query, or a
    /// task taken from a queue other than the one polled.
    pub taken_age: Option<Duration>,
}

impl PollMatch {
    /// How long the poll waited for this match, given when it reached matching.
    pub fn waited(&self, poll_started: Instant) -> Duration {
        self.at
            .saturating_duration_since(self.retried_at.unwrap_or(poll_started))
    }

    /// Whether the backlog task this poll took is older than
    /// [`SCALING_BACKLOG_AGE`] at `now`.
    pub fn took_aged_backlog(&self, now: Instant) -> bool {
        self.taken_age
            .is_some_and(|age| age + now.saturating_duration_since(self.at) > SCALING_BACKLOG_AGE)
    }
}

/// The decision a poll gets when it waited `waited` for its match. A wait of
/// at least [`SCALING_WAIT_TIME`] is always told to drop a poller, before the
/// limiter is asked; `None` means the rest of the rule decides.
pub fn decide_by_wait(waited: Duration) -> Option<i32> {
    (waited >= SCALING_WAIT_TIME).then_some(-1)
}

/// One physical queue's poller-scaling state: its decision limiter and its
/// add and dispatch rates by priority key.
#[derive(Debug)]
pub struct QueueScaling {
    /// Tokens in the decision limiter's bucket, and when it last filled.
    tokens: f64,
    filled: Instant,
    /// v1.31.0 keeps trackers per priority key, made on that key's first
    /// task, and reports every key it has tracked
    /// (`getOrCreateTaskTracker`, `physical_task_queue_manager.go:903-937` @
    /// v1.31.0).
    trackers: BTreeMap<i32, KeyRates>,
    used: Instant,
}

/// One priority key's add and dispatch trackers. They are made together, on
/// the key's first add or dispatch, as v1.31.0 makes them "or the timeframes
/// won't line up" (`physical_task_queue_manager.go:932-934` @ v1.31.0). A rate
/// divides by its tracker's age, so a dispatch tracker made at a queue's first
/// dispatch would read that one task as thousands a second and the
/// add-to-dispatch ratio would never ask for a poller.
#[derive(Clone, Debug)]
struct KeyRates {
    added: TaskRate,
    dispatched: TaskRate,
}

impl KeyRates {
    fn new(now: Instant) -> Self {
        Self {
            added: TaskRate::new(now),
            dispatched: TaskRate::new(now),
        }
    }
}

impl QueueScaling {
    /// A queue's state made at `now`: a full limiter bucket, as a fresh
    /// `rate.Limiter`'s is, and no rates.
    pub fn new(now: Instant) -> Self {
        Self {
            tokens: SCALING_DECISIONS_PER_SECOND * SCALING_TOKENS_PER_DECISION,
            filled: now,
            trackers: BTreeMap::new(),
            used: now,
        }
    }

    fn key(&mut self, priority_key: i32, now: Instant) -> &mut KeyRates {
        self.used = self.used.max(now);
        self.trackers
            .entry(priority_key)
            .or_insert_with(|| KeyRates::new(now))
    }

    /// Count a task added at `now` under `priority_key`.
    pub fn added(&mut self, priority_key: i32, now: Instant) {
        self.key(priority_key, now).added.count(now);
    }

    /// Count a task dispatched at `now` under `priority_key`.
    pub fn dispatched(&mut self, priority_key: i32, now: Instant) {
        self.key(priority_key, now).dispatched.count(now);
    }

    /// The rates at `now` for every priority key this queue has tracked.
    pub fn rates_by_priority(&mut self, now: Instant) -> BTreeMap<i32, TaskRates> {
        self.trackers
            .iter_mut()
            .map(|(key, rates)| {
                let rates = TaskRates {
                    add: rates.added.per_second(now),
                    dispatch: rates.dispatched.per_second(now),
                };
                (*key, rates)
            })
            .collect()
    }

    /// The queue's rates at `now`: the sum over its priority keys, as
    /// v1.31.0 aggregates them (`aggregateStats`,
    /// `physical_task_queue_manager.go:939` @ v1.31.0).
    pub fn rates(&mut self, now: Instant) -> TaskRates {
        self.rates_by_priority(now)
            .into_values()
            .fold(TaskRates::default(), |sum, rates| TaskRates {
                add: sum.add + rates.add,
                dispatch: sum.dispatch + rates.dispatch,
            })
    }

    /// Spend a decision's tokens at `now` if the bucket holds them. The price
    /// falls as `recent_pollers` rises, and the bucket refills at its depth
    /// each second: v1.31.0's limiter's burst ratio is one
    /// (`quotas.NewDefaultOutgoingRateLimiter`, `AllowN(now, 1e6/numPollers)`,
    /// `physical_task_queue_manager.go:861-867` @ v1.31.0). Go divides the
    /// token count as an integer, so the price is truncated likewise.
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

    /// v1.31.0's decision for a poll whose wait is under
    /// [`SCALING_WAIT_TIME`] ([`decide_by_wait`] covers the rest), made at
    /// `now`:
    ///
    /// - the limiter must grant a decision, at a price that falls as
    ///   `recent_pollers` rises;
    /// - then a backlog task older than [`SCALING_BACKLOG_AGE`] adds a poller
    ///   (`backlog_aged` says whether the queue holds one; it is asked only
    ///   once the limiter granted the decision, as v1.31.0 reads its
    ///   statistics only then);
    /// - then, on a `root` queue only, tasks added more than 1.2 times as fast
    ///   as they are dispatched add a poller. v1.31.0 applies that rule on a
    ///   task queue's root partition, and a sticky queue is never one
    ///   (`StickyPartition.IsRoot`, `common/tqid/task_queue_id.go:266` @
    ///   v1.31.0). Tokeira does not partition a normal queue, so its one
    ///   physical queue holds the root's view.
    ///
    /// Anything else is no decision.
    pub fn decide(
        &mut self,
        now: Instant,
        recent_pollers: usize,
        root: bool,
        backlog_aged: impl FnOnce() -> bool,
    ) -> Option<i32> {
        self.used = self.used.max(now);
        if !self.allow(now, recent_pollers) {
            return None;
        }
        if backlog_aged() {
            return Some(1);
        }
        if !root {
            return None;
        }
        let rates = self.rates(now);
        // Go's float division: tasks added with none dispatched is infinite,
        // and none of either is NaN, which is not above the ratio.
        (rates.add / rates.dispatch > SCALING_RATE_RATIO).then_some(1)
    }
}

/// Every physical queue's [`QueueScaling`] in one matching plane, keyed by
/// queue. A queue idle for five minutes (`QUEUE_IDLE_UNLOAD`) is forgotten, so a
/// queue used again starts afresh as a reloaded v1.31.0 physical queue does.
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
    /// `queue`'s state at `now`, made if it has none.
    pub fn queue(&mut self, queue: &K, now: Instant) -> &mut QueueScaling {
        self.sweep(now);
        if !self.queues.contains_key(queue) {
            self.queues.insert(queue.clone(), QueueScaling::new(now));
        }
        self.queues
            .get_mut(queue)
            .expect("queue scaling state was just inserted")
    }

    /// `queue`'s state, if it has any: asking does not make it.
    pub fn existing(&mut self, queue: &K, now: Instant) -> Option<&mut QueueScaling> {
        self.sweep(now);
        self.queues.get_mut(queue)
    }

    /// Forget idle queues, at most once a [`RATE_BUCKET`], so counting stays
    /// cheap on a busy plane.
    fn sweep(&mut self, now: Instant) {
        if self
            .swept
            .is_some_and(|swept| now.saturating_duration_since(swept) < RATE_BUCKET)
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
    let _ = POLL_MATCH.try_with(|slot| {
        let retried_at = slot.get().is_some().then_some(began);
        slot.set(Some(PollMatch {
            at,
            retried_at,
            taken_age,
        }));
    });
}

#[cfg(test)]
mod tests {
    use super::*;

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
        assert_eq!(scaling.decide(now, 1, false, || true), Some(1));
        assert_eq!(
            scaling.decide(now + Duration::from_millis(100), 1, true, || true),
            Some(1)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn the_rate_rule_applies_on_the_root_only() {
        let now = Instant::now();
        let mut scaling = QueueScaling::new(now);
        scaling.added(3, now);
        assert_eq!(scaling.decide(now, 1, false, || false), None);
        assert_eq!(
            scaling.decide(now + Duration::from_millis(100), 1, true, || false),
            Some(1)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn balanced_or_idle_rates_give_no_decision() {
        let now = Instant::now();
        let mut idle = QueueScaling::new(now);
        // 0/0 is NaN, which is not above the ratio.
        assert_eq!(idle.decide(now, 1, true, || false), None);

        let mut balanced = QueueScaling::new(now);
        balanced.added(3, now);
        balanced.dispatched(3, now);
        assert_eq!(balanced.decide(now, 1, true, || false), None);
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
        let rates = scaling.rates(later);
        assert!((rates.add - 10.0).abs() < 1e-3);
        assert!((rates.dispatch - 2.0).abs() < 1e-3);
        assert_eq!(scaling.decide(later, 1, true, || false), Some(1));
    }

    #[tokio::test(start_paused = true)]
    async fn the_limiter_grants_ten_decisions_a_second_per_recent_poller() {
        let now = Instant::now();
        let mut one = QueueScaling::new(now);
        let granted = (0..20)
            .filter(|_| one.decide(now, 1, true, || true).is_some())
            .count();
        assert_eq!(granted, 10);
        assert_eq!(
            one.decide(now + Duration::from_millis(100), 1, true, || true),
            Some(1)
        );

        let mut four = QueueScaling::new(now);
        let granted = (0..100)
            .filter(|_| four.decide(now, 4, true, || true).is_some())
            .count();
        assert_eq!(granted, 40);
    }

    #[tokio::test(start_paused = true)]
    async fn backlog_is_read_only_after_the_limiter_grants() {
        let now = Instant::now();
        let mut scaling = QueueScaling::new(now);
        for _ in 0..10 {
            scaling.decide(now, 1, true, || false);
        }
        assert_eq!(
            scaling.decide(now, 1, true, || panic!("backlog read without a grant")),
            None
        );
    }

    #[tokio::test(start_paused = true)]
    async fn rates_divide_by_the_tracker_age_until_the_window_fills() {
        let start = Instant::now();
        let mut rate = TaskRate::new(start);
        for _ in 0..10 {
            rate.count(start);
        }
        assert!((rate.per_second(start + Duration::from_secs(2)) - 5.0).abs() < 1e-3);
        // Past the window the count's bucket has expired.
        assert_eq!(rate.per_second(start + Duration::from_secs(40)), 0.0);
    }

    #[tokio::test(start_paused = true)]
    async fn rates_sum_over_priority_keys() {
        let now = Instant::now();
        let mut scaling = QueueScaling::new(now);
        scaling.added(1, now);
        scaling.added(3, now);
        scaling.dispatched(3, now);
        let later = now + Duration::from_secs(1);
        let by_priority = scaling.rates_by_priority(later);
        assert_eq!(by_priority.len(), 2);
        assert_eq!(by_priority[&1].dispatch, 0.0);
        let rates = scaling.rates(later);
        assert!((rates.add - 2.0).abs() < 1e-3);
        assert!((rates.dispatch - 1.0).abs() < 1e-3);
    }

    #[tokio::test(start_paused = true)]
    async fn an_idle_queue_starts_afresh() {
        let now = Instant::now();
        let mut book = ScalingBook::<u8>::default();
        book.queue(&1, now).added(3, now);
        let later = now + QUEUE_IDLE_UNLOAD + Duration::from_secs(1);
        assert!(book.existing(&1, later).is_none());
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
    async fn a_taken_task_ages_until_the_decision() {
        let at = Instant::now();
        let matched = PollMatch {
            at,
            retried_at: None,
            taken_age: Some(Duration::from_millis(150)),
        };
        assert!(!matched.took_aged_backlog(at));
        assert!(matched.took_aged_backlog(at + Duration::from_millis(60)));
    }

    #[tokio::test]
    async fn recording_without_a_slot_is_harmless() {
        let now = Instant::now();
        record_poll_match(now, now, None);
    }
}
