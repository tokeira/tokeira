//! Activity heartbeat tracking and timeout scanning.
//!
//! Owns the in-memory set of open activities and the background scanner that
//! resolves any whose schedule-to-close, schedule-to-start, start-to-close, or
//! heartbeat deadline passes. This is what reclaims an activity when a worker
//! stops heartbeating, never starts it, or runs it past its limit.
//!
//! The tracking state is volatile and derived: the durable transition log is
//! authoritative for which activities are open and what their timeouts are.
//! This map is the scan-time cache, rebuilt from durable history by
//! `crate::recovery::sweep_shard` on shard takeover — losing it costs a
//! rebuild, never correctness. Recovery restores schedule/start anchors and the
//! last durable heartbeat; retries clear the per-attempt start and heartbeat.
//! Entries are keyed by `(RunKey, activity_id)` and tagged with their
//! `ShardId` so a handoff evicts exactly the activities this node no longer owns.
//!
//! Cached timeouts select deadline wakes; each selected entry is still decided
//! from an authoritative read, taken once per run per pass and shared by every
//! selected activity of that run. A periodic full pass reconciles stale caches,
//! including starts missed before schedule tracking and anchors superseded by a
//! retry, at a cost of one read per tracked run.
//! Reloaded attempt anchors select observations; each commit rechecks its captured
//! attempt and deadline against the state it writes, including after OCC conflicts.
//! Start, heartbeat and retry updates, and the scanner's reload, each take the
//! committed image they were computed from, in the run's transition order: an
//! image applies unless the entry already holds a later one, and keeps cached
//! heartbeats at or after the image's start. A requested reload stays requested
//! until the scanner takes the entry. Retry eligibility shares the wake, and
//! bounded passes retain unattempted due work.

use tokeira_kernel::deadline_after;

use std::{
    collections::HashMap,
    sync::{Arc, RwLock},
};

use crate::shard::ShardOwner;

use time::{Duration, OffsetDateTime};
use tokeira_kernel::{
    ActivityResolution, ActivityResolvedRequest, ActivityState, LoadedRun, RetryState,
};
use tokeira_observability::OutcomeLabel;
use tokeira_proto::{
    conversions::common::{failure_to_payload, payload_to_failure, payloads_from_domain},
    public::temporal::api::{enums::v1 as enums_proto, failure::v1 as failure_proto},
};
use tokeira_storage::RunRepository;
use tokeira_types::{Payload, Payloads, RunKey, ShardId, TransitionSeq};
use tokio_util::sync::CancellationToken;

use crate::{
    lane::LaneHandle,
    metrics as runtime_metrics,
    runtime::{
        ActivityRetryDecision, ActivityRetryDeps, ActivityRetryOutcome, ActivityRetryTarget,
        activity_retry_decision, commit_activity_retry,
    },
    scanner::pick_lane_for_run_key,
};

/// Derived timeout configuration; reloads remain authoritative before firing.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct ActivityTimeouts {
    /// Whole activity budget, anchored at its first schedule across retries.
    pub schedule_to_close: Option<Duration>,
    /// Unstarted attempt budget, anchored at its latest dispatch.
    pub schedule_to_start: Option<Duration>,
    /// Started attempt budget.
    pub start_to_close: Option<Duration>,
    /// Liveness budget from the later of start and the latest heartbeat.
    pub heartbeat: Option<Duration>,
    /// Paused activities have no active timeout deadline.
    pub paused: bool,
}

impl From<&ActivityState> for ActivityTimeouts {
    fn from(activity: &ActivityState) -> Self {
        Self {
            schedule_to_close: activity.schedule_to_close_timeout,
            schedule_to_start: activity.schedule_to_start_timeout,
            start_to_close: activity.start_to_close_timeout,
            heartbeat: activity.heartbeat_timeout,
            paused: activity.pause_info.is_some(),
        }
    }
}

/// Floor a timeout deadline to the timer executor's millisecond precision.
/// Euclidean division also floors dates before the Unix epoch, matching Go's
/// Truncate (service/history/queues/queue_scheduled.go:286-300 and
/// common/constants.go:52 @ v1.32.0).
fn timeout_tick(at: OffsetDateTime) -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp_nanos(
        at.unix_timestamp_nanos().div_euclid(1_000_000) * 1_000_000,
    )
    .expect("millisecond floor remains within the timestamp range")
}

/// Earliest timeout wake at executor precision; unknown options require a reload.
fn activity_timeout_due_at(entry: &ActivityTrackingEntry) -> Option<OffsetDateTime> {
    let Some(timeouts) = entry.timeouts else {
        return Some(time::PrimitiveDateTime::MIN.assume_utc());
    };
    if timeouts.paused {
        return None;
    }
    let due = |anchor, timeout: Option<Duration>| {
        timeout
            .filter(|timeout| *timeout > Duration::ZERO)
            .map(|timeout| timeout_tick(deadline_after(anchor, timeout)))
    };
    let close = due(entry.original_scheduled_at, timeouts.schedule_to_close);
    let attempt = if let Some(started) = entry.started_at {
        [
            due(started, timeouts.start_to_close),
            due(
                entry.last_heartbeat_at.unwrap_or(started).max(started),
                timeouts.heartbeat,
            ),
        ]
        .into_iter()
        .flatten()
        .min()
    } else {
        due(entry.last_dispatched_at, timeouts.schedule_to_start)
    };
    close.into_iter().chain(attempt).min()
}

/// One open activity being watched for timeouts.
///
/// Caches anchors and options from committed state. `started_at` and
/// `last_heartbeat_at` are `None` until the attempt starts / first heartbeats.
#[derive(Clone, Debug, PartialEq)]
pub struct ActivityTrackingEntry {
    /// Cached configuration; absence schedules an immediate authoritative reload.
    pub timeouts: Option<ActivityTimeouts>,
    pub run_key: RunKey,
    /// Owning shard, so a handoff can evict this node's entries selectively.
    pub shard_id: ShardId,
    pub activity_id: String,
    /// First schedule time — anchor for the schedule-to-close deadline, held fixed
    /// across retries.
    pub original_scheduled_at: OffsetDateTime,
    /// Most recent dispatch time — anchor for schedule-to-start, advanced on each
    /// retry.
    pub last_dispatched_at: OffsetDateTime,
    pub started_at: Option<OffsetDateTime>,
    pub last_heartbeat_at: Option<OffsetDateTime>,
    /// Set when a cancel has been requested, surfaced to the worker on its next
    /// heartbeat.
    pub cancel_requested: bool,
}

impl ActivityTrackingEntry {
    fn heartbeat_for_activity(&self, activity: &ActivityState) -> Option<OffsetDateTime> {
        let started_at = activity.started_at?;
        // Retry state can retain the preceding attempt's durable heartbeat.
        // Only heartbeats from this start onward extend this attempt's budget
        // (service/history/workflow/timer_sequence.go:410-442 @ v1.32.0).
        self.last_heartbeat_at
            .max(activity.last_heartbeat_at)
            .filter(|heartbeat| *heartbeat >= started_at)
    }

    fn refresh_from_activity(&mut self, activity: &ActivityState) {
        self.timeouts = Some(ActivityTimeouts::from(activity));
        // Every image-carrying update and the scanner's reload take their
        // anchors here, so a start whose update was lost is restored from
        // authority, and a cached heartbeat of the same start survives.
        self.last_heartbeat_at = self.heartbeat_for_activity(activity);
        self.started_at = activity.started_at;
        self.original_scheduled_at = activity.scheduled_at;
        self.last_dispatched_at = activity
            .current_attempt_scheduled_at
            .unwrap_or(activity.scheduled_at);
        // The entry can be of an earlier activity with the same ID. Its
        // request to cancel isn't meant for this one.
        self.cancel_requested = activity.cancel_requested;
    }
}

/// A tracking entry and the committed image it was last taken from.
///
/// Images are ordered by the run's transition sequence, which every commit
/// advances. The attempt number cannot order them: a reset can return a
/// started activity to attempt 1, and an activity ID can be scheduled again.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct TrackedActivity {
    pub(crate) entry: ActivityTrackingEntry,
    /// The latest image taken, or `None` while only writers without an image
    /// (schedule records and the lane's own inserts and resets) have set the
    /// entry. Those writers never change it.
    pub(crate) image: Option<TransitionSeq>,
}

impl TrackedActivity {
    /// Take a committed image unless the entry already holds a later one.
    /// Returns whether it applied.
    pub(crate) fn adopt(&mut self, image: TransitionSeq, activity: &ActivityState) -> bool {
        if self.image.is_some_and(|held| held > image) {
            return false;
        }
        self.image = Some(image);
        self.entry.refresh_from_activity(activity);
        true
    }
}

fn tracked_activity_due_at(tracked: &TrackedActivity) -> Option<OffsetDateTime> {
    activity_timeout_due_at(&tracked.entry)
}

// Timers run outside a frontend call. Use the same name cache as the
// publisher and never replace a failed lookup with a UUID label.
#[derive(Clone, Default)]
struct MetricNamespaces(Option<Arc<dyn crate::nexus::NexusNamespaceResolver>>);

impl std::fmt::Debug for MetricNamespaces {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MetricNamespaces").finish_non_exhaustive()
    }
}

/// Shared in-memory tracking state for open activities.
///
/// Cloning shares the underlying map; lanes, the scanner, and shard recovery all
/// see one set. Keyed by `(RunKey, activity_id)` since a run may have many
/// activities open at once.
#[derive(Clone, Debug)]
pub struct ActivityTrackingState {
    metric_namespaces: MetricNamespaces,
    pub(crate) wake: crate::deadline_wake::DeadlineWake,
    pub(crate) eligibility: crate::activity_eligibility::ActivityEligibility,
    pub(crate) inner:
        crate::acquisition_tracking::AcquisitionEntries<(RunKey, String), TrackedActivity>,
}

impl Default for ActivityTrackingState {
    fn default() -> Self {
        let wake = crate::deadline_wake::DeadlineWake::default();
        Self {
            metric_namespaces: MetricNamespaces::default(),
            eligibility: crate::activity_eligibility::ActivityEligibility::with_wake(wake.clone()),
            inner: crate::acquisition_tracking::AcquisitionEntries::with_deadlines(
                wake.clone(),
                tracked_activity_due_at,
            ),
            wake,
        }
    }
}

impl ActivityTrackingState {
    pub(crate) fn with_metric_namespaces(
        mut self,
        resolver: Option<Arc<dyn crate::nexus::NexusNamespaceResolver>>,
    ) -> Self {
        self.metric_namespaces = MetricNamespaces(resolver);
        self
    }

    async fn record_timeout(
        &self,
        state: &tokeira_kernel::WorkflowState,
        activity: &ActivityState,
        violation: TimeoutViolation,
        closed_at: Option<OffsetDateTime>,
    ) {
        if let Some(resolver) = &self.metric_namespaces.0
            && let Ok(Some(name)) = resolver.name_for_id(state.namespace_id).await
        {
            let elapsed =
                closed_at.map(|now| (now - activity.scheduled_at).try_into().unwrap_or_default());
            runtime_metrics::ActivityMetrics::workflow(&name, state, activity)
                .timed_out(timeout_type_name(violation), elapsed);
        }
    }

    pub(crate) fn set_owner(&self, owner: Arc<RwLock<ShardOwner>>) {
        self.eligibility.set_owner(owner.clone());
        self.inner.set_owner(owner);
    }
    pub(crate) fn for_acquisition(&self, acquisition: crate::shard::ShardAcquisition) -> Self {
        Self {
            eligibility: self.eligibility.for_acquisition(acquisition.clone()),
            inner: self.inner.for_acquisition(acquisition),
            ..self.clone()
        }
    }

    /// Bind a start's eligibility removal to the obligation present before its
    /// await. Its timeout tracking needs no such capture: the update carries
    /// the image the start committed.
    pub(crate) fn for_activity(&self, run: RunKey, activity: &str) -> Self {
        Self {
            eligibility: self.eligibility.for_activity(run, activity),
            ..self.clone()
        }
    }

    /// Insert a fully-formed entry, replacing any existing one for the same key.
    /// The lane does this for an activity that started with the commit which
    /// scheduled it. The entry carries no image, so it keeps the image the key
    /// already holds.
    pub fn insert(&self, entry: ActivityTrackingEntry) {
        let key = (entry.run_key, entry.activity_id.clone());
        let home = entry.shard_id;
        self.inner.upsert(key, home, |previous| TrackedActivity {
            entry,
            image: previous.and_then(|previous| previous.image),
        });
    }

    /// Begin tracking a freshly scheduled activity, anchoring both the
    /// schedule-to-close and schedule-to-start clocks at `now`.
    ///
    /// When an entry already exists — a re-dispatch after unpause, reset, or
    /// workflow unpause — the schedule-to-close anchor (`original_scheduled_at`)
    /// is preserved so the overall deadline still spans from the first schedule,
    /// matching Temporal's absolute schedule-to-close deadline
    /// (`timer_sequence.go:341-352 @ v1.32.0`). Only the per-attempt dispatch and
    /// start/heartbeat clocks reset. Without this, an unpaused activity would be
    /// granted a fresh full schedule-to-close budget on every resume.
    pub fn record_scheduled(
        &self,
        run_key: RunKey,
        shard_id: ShardId,
        activity_id: impl Into<String>,
        now: OffsetDateTime,
    ) {
        self.record_scheduled_with_timeouts(run_key, shard_id, activity_id, now, None);
    }

    pub(crate) fn record_scheduled_with_timeouts(
        &self,
        run_key: RunKey,
        shard_id: ShardId,
        activity_id: impl Into<String>,
        now: OffsetDateTime,
        timeouts: Option<ActivityTimeouts>,
    ) {
        let activity_id = activity_id.into();
        self.inner
            .upsert((run_key, activity_id.clone()), shard_id, |previous| {
                let image = previous.as_ref().and_then(|previous| previous.image);
                let mut entry =
                    previous
                        .map(|previous| previous.entry)
                        .unwrap_or(ActivityTrackingEntry {
                            timeouts: None,
                            run_key,
                            shard_id,
                            activity_id,
                            original_scheduled_at: now,
                            last_dispatched_at: now,
                            started_at: None,
                            last_heartbeat_at: None,
                            cancel_requested: false,
                        });
                entry.timeouts = timeouts.or(entry.timeouts);
                entry.last_dispatched_at = now;
                entry.started_at = None;
                entry.last_heartbeat_at = None;
                TrackedActivity { entry, image }
            });
    }

    /// Install missing timeout tracking before making an eligibility obligation
    /// visible. Existing anchors belong to their scoped start/retry callbacks.
    pub(crate) fn refresh_eligibility(
        &self,
        state: &tokeira_kernel::WorkflowState,
        home: ShardId,
        recorded_at: OffsetDateTime,
    ) {
        if state.status == tokeira_types::ExecutionStatus::Running {
            for activity in state.activities.values().filter(|activity| {
                activity.started_at.is_none()
                    && activity.started_event_id.is_none()
                    && activity.pause_info.is_none()
                    && activity.current_attempt_scheduled_at.is_some()
            }) {
                self.inner.upsert_if(
                    (state.run_key, activity.activity_id.clone()),
                    home,
                    |previous| {
                        previous.is_none().then(|| TrackedActivity {
                            entry: ActivityTrackingEntry {
                                timeouts: Some(ActivityTimeouts::from(activity)),
                                run_key: state.run_key,
                                shard_id: home,
                                activity_id: activity.activity_id.clone(),
                                original_scheduled_at: activity.scheduled_at,
                                last_dispatched_at: activity
                                    .current_attempt_scheduled_at
                                    .unwrap_or(activity.scheduled_at),
                                started_at: None,
                                last_heartbeat_at: activity.last_heartbeat_at,
                                cancel_requested: activity.cancel_requested,
                            },
                            image: Some(state.transition_seq),
                        })
                    },
                );
            }
        }
        self.eligibility.refresh(state, home, recorded_at);
    }

    /// Refresh cached options without rearming unchanged, already attempted work.
    /// A changed entry takes the commit's whole image, so an older update that
    /// lands later cannot restore the options this commit replaced.
    pub(crate) fn refresh_timeouts(&self, state: &tokeira_kernel::WorkflowState) {
        for (activity_id, activity) in &state.activities {
            let timeouts = Some(ActivityTimeouts::from(activity));
            self.inner
                .update_if(&(state.run_key, activity_id.clone()), |tracked| {
                    tracked.entry.timeouts != timeouts
                        && tracked.adopt(state.transition_seq, activity)
                });
        }
    }

    #[cfg(test)]
    pub(crate) fn set_timeouts(&self, run: RunKey, id: &str, timeouts: ActivityTimeouts) {
        self.inner.update(&(run, id.into()), |tracked| {
            tracked.entry.timeouts = Some(timeouts);
        });
    }

    fn begin_full_pass(&self) {
        self.inner.begin_full_pass(true);
        self.eligibility.begin_full_pass();
    }

    pub(crate) fn scan_delay(
        &self,
        now: OffsetDateTime,
        maximum: std::time::Duration,
    ) -> std::time::Duration {
        let revision = self.wake.begin_plan();
        let delay = self.inner.deadline_delay(now, maximum);
        let delay = self.eligibility.deadline_delay(now, delay);
        self.wake.plan(now, revision, delay)
    }

    /// Record a redispatch on retry: advance the schedule-to-start anchor and
    /// clear the per-attempt start/heartbeat clocks, while leaving
    /// `original_scheduled_at` (the schedule-to-close anchor) untouched so the
    /// overall deadline still spans all attempts.
    pub fn record_retry(&self, run_key: RunKey, activity_id: &str, now: OffsetDateTime) {
        self.record_retry_with_timeouts(run_key, activity_id, now, None);
    }

    pub(crate) fn record_retry_with_timeouts(
        &self,
        run_key: RunKey,
        activity_id: &str,
        now: OffsetDateTime,
        timeouts: Option<ActivityTimeouts>,
    ) {
        self.inner
            .update(&(run_key, activity_id.to_string()), |tracked| {
                let entry = &mut tracked.entry;
                entry.timeouts = timeouts.or(entry.timeouts);
                entry.last_dispatched_at = now;
                entry.started_at = None;
                entry.last_heartbeat_at = None;
            });
    }

    /// Record that a worker started the activity, anchoring the start-to-close and
    /// heartbeat clocks. Heartbeat is reset to `None` so the first interval is
    /// measured from start.
    pub fn record_started(&self, run_key: RunKey, activity_id: &str, now: OffsetDateTime) {
        self.record_started_with_timeouts(run_key, activity_id, now, None);
    }

    pub(crate) fn record_started_with_timeouts(
        &self,
        run_key: RunKey,
        activity_id: &str,
        now: OffsetDateTime,
        timeouts: Option<ActivityTimeouts>,
    ) {
        self.eligibility.remove(run_key, activity_id);
        self.inner
            .update(&(run_key, activity_id.to_string()), |tracked| {
                let entry = &mut tracked.entry;
                entry.timeouts = timeouts.or(entry.timeouts);
                entry.started_at = Some(now);
                entry.last_heartbeat_at = None;
            });
    }

    /// Take the image a commit wrote for `activity`, unless the entry already
    /// holds a later one. Starts, heartbeats and retries update tracking this
    /// way, so a late update cannot undo a later commit's anchors. Returns
    /// whether a cancel has been requested, or `None` if the activity is not
    /// tracked in this scope.
    pub(crate) fn record_committed(
        &self,
        run_key: RunKey,
        image: TransitionSeq,
        activity: &ActivityState,
    ) -> Option<bool> {
        let mut cancel_requested = None;
        self.inner
            .update_if(&(run_key, activity.activity_id.clone()), |tracked| {
                let applied = tracked.adopt(image, activity);
                cancel_requested = Some(tracked.entry.cancel_requested);
                applied
            });
        cancel_requested
    }

    /// A start's committed image: its attempt leaves eligibility, and its
    /// deadlines come from the image.
    pub(crate) fn record_started_at(
        &self,
        run_key: RunKey,
        image: TransitionSeq,
        activity: &ActivityState,
    ) {
        self.eligibility.remove(run_key, &activity.activity_id);
        self.record_committed(run_key, image, activity);
    }

    /// Stop tracking an activity that a commit parked, unless the entry
    /// already holds a later image.
    pub(crate) fn remove_committed(
        &self,
        run_key: RunKey,
        activity_id: &str,
        image: TransitionSeq,
    ) {
        self.eligibility.remove(run_key, activity_id);
        self.inner
            .remove_if(&(run_key, activity_id.to_string()), |tracked| {
                tracked.image.is_none_or(|held| held <= image)
            });
    }

    /// Record a heartbeat, resetting the heartbeat clock. Returns whether a cancel
    /// has been requested (so the caller can relay it to the worker), or `None` if
    /// the activity is no longer tracked.
    pub fn record_heartbeat(
        &self,
        run_key: RunKey,
        activity_id: &str,
        now: OffsetDateTime,
    ) -> Option<bool> {
        self.inner
            .update(&(run_key, activity_id.to_string()), |tracked| {
                tracked.entry.last_heartbeat_at = Some(now);
                tracked.entry.cancel_requested
            })
    }

    /// Mark that a cancel has been requested for the activity; relayed to the
    /// worker on its next heartbeat.
    pub fn mark_cancel_requested(&self, run_key: RunKey, activity_id: &str) {
        self.inner
            .update(&(run_key, activity_id.to_string()), |tracked| {
                tracked.entry.cancel_requested = true;
            });
    }

    /// Whether a cancel has been requested, or `None` if the activity is untracked.
    pub fn is_cancel_requested(&self, run_key: RunKey, activity_id: &str) -> Option<bool> {
        self.inner
            .get(&(run_key, activity_id.to_string()))
            .map(|tracked| tracked.entry.cancel_requested)
    }

    /// Stop tracking an activity, called when it resolves so it is never scanned
    /// again.
    pub fn remove(&self, run_key: RunKey, activity_id: &str) {
        self.eligibility.remove(run_key, activity_id);
        self.inner.remove(&(run_key, activity_id.to_string()));
    }

    /// Stop tracking every activity owned by a deleted workflow run.
    pub fn remove_all_for_run(&self, run_key: RunKey) {
        self.eligibility.remove_run(run_key);
        self.inner.retain(|(key, _), _| *key != run_key);
    }

    /// Drop every entry for a shard on handoff; the new owner rebuilds them from
    /// durable state during its sweep.
    pub fn remove_all_for_shard(&self, shard_id: ShardId) {
        self.eligibility.remove_home(shard_id);
        self.inner
            .retain(|_, tracked| tracked.entry.shard_id != shard_id);
    }

    /// Snapshot all tracked entries; the scanner evaluates the copy without
    /// holding the lock.
    pub fn snapshot(&self) -> Vec<ActivityTrackingEntry> {
        self.inner
            .snapshot(None)
            .into_iter()
            .map(|tracked| tracked.value.entry)
            .collect()
    }

    /// Snapshot only the entries owned by `shard_id`, used by the per-shard scan.
    pub fn snapshot_for_shard(&self, shard_id: ShardId) -> Vec<ActivityTrackingEntry> {
        self.inner
            .snapshot(Some(shard_id))
            .into_iter()
            .map(|tracked| tracked.value.entry)
            .collect()
    }
}

/// Which activity deadline was exceeded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimeoutViolation {
    ScheduleToClose,
    ScheduleToStart,
    StartToClose,
    Heartbeat,
}

/// Tuning for the activity timeout scanner loop.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActivityTimeoutScannerConfig {
    /// Maximum delay between full reconciliations; earlier deadlines wake sooner.
    pub scan_interval: tokio::time::Duration,
    /// Upper bound on timeouts submitted per scan, bounding the work one tick can
    /// do when many activities expire together.
    ///
    /// It counts submissions (timeout resolutions and retry commits), not run
    /// reads: submissions are what occupy lanes and write history, which is the
    /// work this cap protects. Reads are bounded separately, by one per tracked
    /// run per pass. Counting reads would not lower what a full pass reads, since
    /// unattempted refreshes continue at once in the next wake; it would only
    /// split the pass and change what this option bounds.
    pub max_timeouts_per_scan: usize,
}

impl Default for ActivityTimeoutScannerConfig {
    fn default() -> Self {
        Self {
            scan_interval: tokio::time::Duration::from_secs(1),
            max_timeouts_per_scan: 100,
        }
    }
}

/// Decide which deadline the reloaded activity has breached at `now`.
/// Its schedule and start anchors are authoritative; the cache can only extend a
/// heartbeat deadline with a heartbeat at or after the reloaded start.
///
/// Choose the earliest active deadline, breaking ties by wire timeout enum order
/// (service/history/workflow/timer_sequence.go:481-512 @ v1.32.0). The one exception is an
/// eager start, which shares its scheduling transition's instant: a deadline anchored on it
/// follows a schedule-to-close deadline at the same instant, as v1.32.0's later start stamp
/// orders them. Due times are
/// inclusive at millisecond precision (service/history/queues/queue_scheduled.go:286-300 and
/// common/constants.go:52 @ v1.32.0). Only the current attempt contributes timers;
/// a heartbeat cannot move its anchor before that attempt's start.
/// Zero/unset durations create no timer.
pub fn evaluate_activity_timeout(
    entry: &ActivityTrackingEntry,
    activity: &ActivityState,
    now: OffsetDateTime,
) -> Option<TimeoutViolation> {
    evaluate_activity_timeout_with_heartbeat(activity, entry.heartbeat_for_activity(activity), now)
}

fn evaluate_activity_timeout_with_heartbeat(
    activity: &ActivityState,
    heartbeat_at: Option<OffsetDateTime>,
    now: OffsetDateTime,
) -> Option<TimeoutViolation> {
    if activity.pause_info.is_some() {
        return None;
    }
    // Sorting exact deadlines before the due check preserves ordering even when
    // several distinct deadlines fall in the same millisecond. Only one timer
    // can resolve an attempt (service/history/timer_queue_active_task_executor.go:248-272,297-300
    // @ v1.32.0); the commit rechecks this same choice against durable anchors.
    //
    // `after_schedule` marks a deadline anchored on a start that shares the schedule's
    // instant. v1.32.0 reads the clock again for every start, after the schedule it starts:
    // an eager start is recorded once the completion's commands are applied
    // (`handlePostCommandEagerExecuteActivity`,
    // service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:574-613),
    // stamped `timeSource.Now()` (service/history/workflow/mutable_state_impl.go:4416, or the
    // started event's time, service/history/historybuilder/event_factory.go:264 @ v1.32.0).
    // A deadline anchored on that start is later there than a schedule-to-close deadline of
    // the same length, so schedule-to-close fires first. Tokeira's eager start takes the
    // scheduling transition's instant, so the two tie here; ranking the start-anchored
    // deadline second restores v1.32.0's order. Any other tie happens in v1.32.0 too, and
    // keeps the timeout enum order.
    let deadline = |anchor, timeout: Option<Duration>, kind, after_schedule: bool| {
        timeout
            .filter(|timeout| *timeout > Duration::ZERO)
            .map(|timeout| (deadline_after(anchor, timeout), after_schedule, kind))
    };
    let close = deadline(
        activity.scheduled_at,
        activity.schedule_to_close_timeout,
        TimeoutViolation::ScheduleToClose,
        false,
    );
    let (start, execution, heartbeat) = match activity.started_at {
        Some(started) => {
            let eager = started == activity.scheduled_at;
            let heartbeat_anchor = heartbeat_at.unwrap_or(started).max(started);
            (
                None,
                deadline(
                    started,
                    activity.start_to_close_timeout,
                    TimeoutViolation::StartToClose,
                    eager,
                ),
                deadline(
                    heartbeat_anchor,
                    activity.heartbeat_timeout,
                    TimeoutViolation::Heartbeat,
                    eager && heartbeat_anchor == started,
                ),
            )
        }
        None => (
            deadline(
                activity
                    .current_attempt_scheduled_at
                    .unwrap_or(activity.scheduled_at),
                activity.schedule_to_start_timeout,
                TimeoutViolation::ScheduleToStart,
                false,
            ),
            None,
            None,
        ),
    };
    [close, start, execution, heartbeat]
        .into_iter()
        .flatten()
        .min_by_key(|(at, after_schedule, kind)| {
            (*at, *after_schedule, proto_timeout_type(*kind) as i32)
        })
        .filter(|(at, _, _)| timeout_tick(*at) <= timeout_tick(now))
        .map(|(_, _, kind)| kind)
}

/// Volatile evidence carried with a scanner mutation, never serialized with commands.
/// Both commit loops recheck it on every OCC attempt against their transition base.
#[derive(Clone, Debug)]
pub(crate) struct ActivityTimeoutCheck {
    activity_id: String,
    schedule_event_id: i64,
    attempt: u32,
    violation: TimeoutViolation,
    observed_sequence: tokeira_types::TransitionSeq,
    observed_at: OffsetDateTime,
}

/// A moved deadline needs a reload; a resolved activity needs conditional removal.
#[derive(Debug, thiserror::Error)]
pub(crate) enum ActivityTimeoutRejection {
    /// The activity remains open, but this attempt or deadline no longer applies.
    #[error("activity timeout observation is stale")]
    Stale,
    /// The activity or its open run no longer exists.
    #[error("activity timeout target has resolved")]
    Resolved,
}

impl ActivityTimeoutCheck {
    fn new(
        activity: &ActivityState,
        violation: TimeoutViolation,
        observed_sequence: tokeira_types::TransitionSeq,
        observed_at: OffsetDateTime,
    ) -> Self {
        Self {
            activity_id: activity.activity_id.clone(),
            schedule_event_id: activity.schedule_event_id,
            attempt: activity.attempt,
            violation,
            observed_sequence,
            observed_at,
        }
    }

    /// A lane cache predating the scanner's read cannot reject that observation.
    pub(crate) fn predates_observation(&self, loaded: &LoadedRun) -> bool {
        !matches!(loaded, LoadedRun::Existing(state)
            if state.transition_seq >= self.observed_sequence)
    }

    /// Use durable anchors at the captured time; the caller must fence any write
    /// against this image and repeat validation if it reloads after a conflict.
    pub(crate) fn validate(&self, loaded: &LoadedRun) -> Result<(), ActivityTimeoutRejection> {
        let LoadedRun::Existing(state) = loaded else {
            return Err(ActivityTimeoutRejection::Resolved);
        };
        let Some(activity) = state
            .activities
            .get(&self.activity_id)
            .filter(|_| state.is_open())
        else {
            return Err(ActivityTimeoutRejection::Resolved);
        };
        // The write's expected sequence fences this exact state. Repeating the
        // check after an OCC conflict provides the workflow-lock guarantee of
        // service/history/timer_queue_active_task_executor.go:209-263,297-300
        // @ v1.32.0, without trusting a scanner's earlier read or volatile cache.
        if activity.attempt != self.attempt
            || activity.schedule_event_id != self.schedule_event_id
            || activity.pause_info.is_some()
            || evaluate_activity_timeout_with_heartbeat(
                activity,
                activity.last_heartbeat_at,
                self.observed_at,
            ) != Some(self.violation)
        {
            return Err(ActivityTimeoutRejection::Stale);
        }
        Ok(())
    }
}

/// Reconcile all entries, reloading authoritative state before retry or resolution.
#[cfg(test)]
pub(crate) async fn scan_activity_timeouts_once<R: RunRepository + 'static>(
    deps: &ActivityRetryDeps<R>,
    shard_id: Option<ShardId>,
    lanes: &[LaneHandle],
    lane_count: usize,
    config: &ActivityTimeoutScannerConfig,
) {
    deps.tracking.inner.begin_full_pass(true);
    scan_activity_timeouts_at(deps, shard_id, lanes, lane_count, config, deps.clock.now()).await;
}

/// One run read shared by every entry of that run selected in a pass.
#[derive(Clone)]
enum PassRead {
    Existing(Arc<tokeira_kernel::WorkflowState>),
    Absent,
    Failed,
}

/// Reload due entries in stable deadline order, reading each run once per pass.
/// Full-pass obligations also refresh future caches. Mark attempts before I/O so
/// failed loads/submissions wait for the next interval; a capped pass leaves
/// unattempted entries immediately runnable.
pub(crate) async fn scan_activity_timeouts_at<R: RunRepository + 'static>(
    deps: &ActivityRetryDeps<R>,
    shard_id: Option<ShardId>,
    lanes: &[LaneHandle],
    lane_count: usize,
    config: &ActivityTimeoutScannerConfig,
    now: OffsetDateTime,
) {
    let tracking = &deps.tracking;
    let mut submitted = 0usize;

    let mut entries = tracking.inner.select_active(shard_id, |tracked| {
        tracked.refresh_pending
            || (tracked.deadline_pending
                && tracked_activity_due_at(&tracked.value).is_some_and(|due| due <= now))
    });
    entries.sort_by_key(|tracked| {
        (
            tracked_activity_due_at(&tracked.value)
                .unwrap_or(time::PrimitiveDateTime::MAX.assume_utc()),
            tracked.value.entry.run_key,
            tracked.value.entry.activity_id.clone(),
        )
    });

    // A run is read at most once per pass, and that one read serves every
    // selected activity of the run. Reusing it after an earlier entry of the
    // same run has committed is safe: the scanner's read only proposes a
    // decision, and both commit paths revalidate the captured attempt and
    // deadline against their own fenced transition base
    // (`ActivityTimeoutCheck::validate`). A timeout or retry of one activity
    // does not change another's attempt, anchors or options, so an older image
    // yields the same per-activity decision. The image is held only until the
    // run's last selected entry, so a pass of one activity per run caches nothing.
    let last_use: HashMap<RunKey, usize> = entries
        .iter()
        .enumerate()
        .map(|(index, tracked)| (tracked.value.entry.run_key, index))
        .collect();
    let mut reads: HashMap<RunKey, PassRead> = HashMap::new();

    for (index, tracked) in entries.into_iter().enumerate() {
        if !tracking.inner.active(&tracked) {
            continue;
        }
        let mut entry = tracked.value.entry.clone();
        if submitted >= config.max_timeouts_per_scan {
            break;
        }

        if !tracking
            .inner
            .mark_attempted(&(entry.run_key, entry.activity_id.clone()), &tracked)
        {
            continue;
        }
        let last = last_use.get(&entry.run_key) == Some(&index);
        let cached = if last {
            reads.remove(&entry.run_key)
        } else {
            reads.get(&entry.run_key).cloned()
        };
        let read = match cached {
            Some(read) => read,
            None => {
                let read = match deps.repo.load_run(entry.run_key).await {
                    Ok(LoadedRun::Existing(state)) => PassRead::Existing(Arc::new(state)),
                    Ok(LoadedRun::Absent) => PassRead::Absent,
                    // A failed read fails the run's remaining entries for this
                    // pass too. Each is marked attempted as it is reached, so
                    // they wait for the next full pass instead of re-reading a
                    // store that just failed.
                    Err(error) => {
                        tracing::warn!(
                            ?error,
                            run_key = ?entry.run_key,
                            activity_id = entry.activity_id,
                            "activity timeout scanner failed to load run"
                        );
                        PassRead::Failed
                    }
                };
                if !last {
                    reads.insert(entry.run_key, read.clone());
                }
                read
            }
        };
        let state = match read {
            PassRead::Existing(state) => state,
            PassRead::Absent => {
                tracking
                    .inner
                    .remove_submitted(&(entry.run_key, entry.activity_id.clone()), &tracked);
                continue;
            }
            PassRead::Failed => continue,
        };

        if !tracking.inner.active(&tracked) {
            continue;
        }
        // A closed run keeps its activities in state, but none of their
        // timeouts can fire: v1.32.0's activity-timeout task returns
        // `ErrWorkflowCompleted` for a closed run
        // (timer_queue_active_task_executor.go:223-226 @ v1.32.0), a NotFound
        // the queue completes rather than retries (queues/executable.go:443).
        // Untrack instead of retrying or resolving an activity of a closed run.
        if !state.is_open() {
            tracking
                .inner
                .remove_submitted(&(entry.run_key, entry.activity_id.clone()), &tracked);
            continue;
        }

        let Some(activity) = state.activities.get(&entry.activity_id).cloned() else {
            tracking
                .inner
                .remove_submitted(&(entry.run_key, entry.activity_id.clone()), &tracked);
            continue;
        };

        // Full passes also reload entries whose missing start left them without
        // a heartbeat/start-to-close deadline. Repair before evaluating this pass.
        // The reload takes this read's image unless an update landed a later
        // one while the read was in flight.
        entry.refresh_from_activity(&activity);
        tracking.inner.refresh_scanned_if(
            &(entry.run_key, entry.activity_id.clone()),
            &tracked,
            now,
            |cached| cached.adopt(state.transition_seq, &activity),
        );

        // Temporal suspends all four activity timers while an activity is paused:
        // `LoadAndSortActivityTimers` skips paused activities
        // (timer_sequence.go:192-194 @ v1.32.0), so a pending timer task hitting
        // a paused activity fires nothing. The entry is left tracked (not removed)
        // so evaluation resumes on unpause with the original schedule-to-close
        // anchor intact. Reloading state each scan also means a paused activity
        // whose tracking was rebuilt on shard recovery is skipped here too.
        if activity.pause_info.is_some() {
            continue;
        }

        let Some(violation) = evaluate_activity_timeout(&entry, &activity, now) else {
            continue;
        };

        // A firing timeout runs the retry machinery FIRST; only a terminal
        // retry state resolves the activity to its workflow
        // (`processSingleActivityTimeoutTask`,
        // timer_queue_active_task_executor.go:307-321 @ v1.32.0). The decision
        // is the one worker failures use: it reads the activity's durable
        // cancel bit, so a stale tracking flag cannot allow another attempt.
        // Timeout failures classify against the non-retryable list as
        // "TemporalTimeout:<type>" (`IsRetryableFailure`,
        // common/retrypolicy/retry_policy.go:36-47 + TimeoutFailureTypePrefix @
        // v1.32.0).
        let retry_state = match activity_retry_decision(
            &activity,
            &crate::retry::ActivityFailure::Timeout(proto_timeout_type(violation) as i32),
            now,
        ) {
            ActivityRetryDecision::Retry {
                next_attempt,
                backoff,
            } => {
                // A retry's post-commit tracking belongs to the scan's
                // acquisition. Its update carries the image the retry
                // committed, so a reply that arrives after a later start or
                // heartbeat reached the entry cannot undo them.
                let mut retry_deps = deps.clone();
                retry_deps.tracking = tracked.acquisition().map_or_else(
                    || tracking.clone(),
                    |acquisition| tracking.for_acquisition(acquisition),
                );
                let result = commit_activity_retry(
                    &retry_deps,
                    ActivityRetryTarget {
                        run_key: entry.run_key,
                        activity_id: &entry.activity_id,
                        expected_attempt: activity.attempt,
                        expected_schedule_event_id: activity.schedule_event_id,
                        timeout: Some(ActivityTimeoutCheck::new(
                            &activity,
                            violation,
                            state.transition_seq,
                            now,
                        )),
                    },
                    next_attempt,
                    backoff,
                    // The timed-out attempt's failure becomes durable retry
                    // bookkeeping (`RetryLastFailure`), surfaced by Describe
                    // (`processSingleActivityTimeoutTask` builds it via
                    // `failure.NewTimeoutFailure` @ v1.32.0).
                    Some(timeout_failure_payload(violation)),
                    // A timeout carries no worker progress.
                    None,
                )
                .await;
                match result {
                    Ok(ActivityRetryOutcome::CancelRequested) => RetryState::CancelRequested,
                    Ok(ActivityRetryOutcome::BudgetExhausted(reason)) => {
                        crate::runtime::activity::exhausted_reason_to_retry_state(reason)
                    }
                    other => {
                        if let Err(error) = other {
                            match error.downcast_ref::<ActivityTimeoutRejection>() {
                                Some(ActivityTimeoutRejection::Stale) => {
                                    tracking.inner.request_refresh(
                                        &(entry.run_key, entry.activity_id.clone()),
                                        &tracked,
                                    )
                                }
                                Some(ActivityTimeoutRejection::Resolved) => {
                                    tracking.inner.remove_submitted(
                                        &(entry.run_key, entry.activity_id.clone()),
                                        &tracked,
                                    )
                                }
                                None => {}
                            }
                            // Stale observations request a reload; other commit
                            // failures retain the full pass as their backstop.
                            runtime_metrics::record_activity_task_retry(OutcomeLabel::Failure);
                            tracing::warn!(
                                ?error,
                                run_key = ?entry.run_key,
                                activity_id = entry.activity_id,
                                "activity timeout scanner failed to commit retry"
                            );
                        } else {
                            runtime_metrics::record_activity_task_retry(OutcomeLabel::Success);
                            tracking
                                .record_timeout(&state, &activity, violation, None)
                                .await;
                        }
                        runtime_metrics::record_scanner_dispatched(
                            "activity_timeout",
                            entry.shard_id.0,
                        );
                        submitted += 1;
                        continue;
                    }
                }
            }
            ActivityRetryDecision::Terminal(retry_state) => retry_state,
        };
        // Terminal: resolve as timed out. Whenever the retry state is TIMEOUT
        // ("no time for another attempt") the failure AND type convert to
        // ScheduleToClose — this covers both backoff exhaustion and a directly
        // fired ScheduleToClose under a retry policy; a fired ScheduleToStart
        // keeps its own type (`processSingleActivityTimeoutTask`,
        // timer_queue_active_task_executor.go:312-321 @ v1.32.0).
        let converted =
            retry_state == RetryState::Timeout && violation != TimeoutViolation::ScheduleToStart;
        let timeout_type = if converted {
            "schedule_to_close".to_string()
        } else {
            match violation {
                TimeoutViolation::ScheduleToClose => "schedule_to_close".to_string(),
                TimeoutViolation::ScheduleToStart => "schedule_to_start".to_string(),
                TimeoutViolation::StartToClose => "start_to_close".to_string(),
                TimeoutViolation::Heartbeat => "heartbeat".to_string(),
            }
        };
        let lane = pick_lane_for_run_key(lanes, lane_count, entry.run_key).clone();
        let result = lane
            .submit_activity_timeout(
                entry.run_key,
                ActivityResolvedRequest {
                    worker_version: None,
                    activity_id: entry.activity_id.clone(),
                    resolution: ActivityResolution::TimedOut {
                        timeout_type,
                        retry_state,
                        failure: Some(terminal_timeout_failure(
                            violation,
                            converted,
                            activity.heartbeat_details.as_ref(),
                            activity.last_failure.as_ref(),
                        )),
                    },
                    worker_identity: None,
                    request: tokeira_types::RequestContext::unattributed(now),
                    now,
                },
                ActivityTimeoutCheck::new(&activity, violation, state.transition_seq, now),
            )
            .await
            .map(|_| ());

        match result {
            Ok(()) => {
                runtime_metrics::record_activity_task_timed_out(OutcomeLabel::Success);
                tracking
                    .inner
                    .remove_submitted(&(entry.run_key, entry.activity_id.clone()), &tracked);
                tracking
                    .record_timeout(&state, &activity, violation, Some(now))
                    .await;
            }
            Err(error) => {
                // A stale observation is still live work. Request a reload,
                // including when a concurrent heartbeat advanced its revision.
                let rejection = error.downcast_ref::<ActivityTimeoutRejection>();
                let resolved = matches!(rejection, Some(ActivityTimeoutRejection::Resolved))
                    || matches!(
                        error.downcast_ref::<crate::KernelRejected>(),
                        Some(crate::KernelRejected(
                            tokeira_kernel::Reject::UnknownActivity(_)
                                | tokeira_kernel::Reject::MissingRun
                                | tokeira_kernel::Reject::RunClosed(_)
                        ))
                    );
                if matches!(rejection, Some(ActivityTimeoutRejection::Stale)) {
                    runtime_metrics::record_activity_task_timed_out(OutcomeLabel::Rejected);
                    tracking
                        .inner
                        .request_refresh(&(entry.run_key, entry.activity_id.clone()), &tracked);
                } else if resolved {
                    runtime_metrics::record_activity_task_timed_out(OutcomeLabel::Rejected);
                    tracking
                        .inner
                        .remove_submitted(&(entry.run_key, entry.activity_id.clone()), &tracked);
                } else {
                    runtime_metrics::record_activity_task_timed_out(OutcomeLabel::Failure);
                    tracing::warn!(
                        ?error,
                        run_key = ?entry.run_key,
                        activity_id = entry.activity_id,
                        "activity timeout scanner failed to submit timeout"
                    );
                }
            }
        }

        runtime_metrics::record_scanner_dispatched("activity_timeout", entry.shard_id.0);
        submitted += 1;
    }
}

/// The enum-name form of a fired timeout, used in failure messages and retry
/// classification — mirrors `enumspb.TimeoutType.String()` (api-go v1.63.5
/// custom Stringer: "StartToClose", "ScheduleToStart", "ScheduleToClose",
/// "Heartbeat").
fn timeout_type_name(violation: TimeoutViolation) -> &'static str {
    match violation {
        TimeoutViolation::ScheduleToClose => "ScheduleToClose",
        TimeoutViolation::ScheduleToStart => "ScheduleToStart",
        TimeoutViolation::StartToClose => "StartToClose",
        TimeoutViolation::Heartbeat => "Heartbeat",
    }
}

/// The wire `TimeoutType` for a fired violation.
fn proto_timeout_type(violation: TimeoutViolation) -> enums_proto::TimeoutType {
    match violation {
        TimeoutViolation::ScheduleToClose => enums_proto::TimeoutType::ScheduleToClose,
        TimeoutViolation::ScheduleToStart => enums_proto::TimeoutType::ScheduleToStart,
        TimeoutViolation::StartToClose => enums_proto::TimeoutType::StartToClose,
        TimeoutViolation::Heartbeat => enums_proto::TimeoutType::Heartbeat,
    }
}

/// The timeout failure recorded as retry bookkeeping for a timed-out attempt:
/// message `"activity <Type> timeout"` (`common.FailureReasonActivityTimeout`,
/// common/util.go:95 @ v1.32.0) wrapping a `TimeoutFailureInfo` of the fired
/// type (`failure.NewTimeoutFailure`, common/failure/failure.go:36 @ v1.32.0).
/// No heartbeat details: v1.32.0 folds those onto the TERMINAL failure only
/// (after the in-progress early return, timer_queue_active_task_executor.go:346).
fn timeout_failure_payload(violation: TimeoutViolation) -> Payload {
    failure_to_payload(&failure_proto::Failure {
        message: format!("activity {} timeout", timeout_type_name(violation)),
        // Server-generated timeouts identify their origin even when retained
        // only for retry bookkeeping (common/failure/failure.go:36-46 @ v1.32.0).
        source: "Server".into(),
        failure_info: Some(failure_proto::failure::FailureInfo::TimeoutFailureInfo(
            failure_proto::TimeoutFailureInfo {
                timeout_type: proto_timeout_type(violation) as i32,
                ..Default::default()
            },
        )),
        ..Default::default()
    })
}

/// The failure carried on a terminal `ActivityTaskTimedOut` event (kernel
/// raise K2): the fired type's own failure, or — when the retry state is
/// TIMEOUT and the fired type is not ScheduleToStart — the converted
/// ScheduleToClose failure; the last recorded heartbeat details ride along
/// (`processSingleActivityTimeoutTask`,
/// timer_queue_active_task_executor.go:312-350 @ v1.32.0).
fn terminal_timeout_failure(
    violation: TimeoutViolation,
    converted_to_schedule_to_close: bool,
    last_heartbeat_details: Option<&Payloads>,
    last_failure: Option<&Payload>,
) -> Payload {
    let (message, timeout_type) = if converted_to_schedule_to_close {
        (
            "Not enough time to schedule next retry before activity ScheduleToClose timeout, giving up retrying"
                .to_string(),
            enums_proto::TimeoutType::ScheduleToClose,
        )
    } else {
        (
            format!("activity {} timeout", timeout_type_name(violation)),
            proto_timeout_type(violation),
        )
    };
    failure_to_payload(&failure_proto::Failure {
        message,
        source: "Server".into(), // common/failure/failure.go:36-46 @ v1.32.0.
        // The terminal timeout must retain the preceding attempt's failure,
        // including on ScheduleToClose conversion; the current timeout has not
        // replaced RetryLastFailure (AddActivityTaskTimedOutEvent,
        // service/history/workflow/mutable_state_impl.go:4596 @ v1.32.0).
        cause: last_failure.map(|failure| Box::new(payload_to_failure(failure))),
        failure_info: Some(failure_proto::failure::FailureInfo::TimeoutFailureInfo(
            failure_proto::TimeoutFailureInfo {
                timeout_type: timeout_type as i32,
                last_heartbeat_details: last_heartbeat_details.map(payloads_from_domain),
            },
        )),
        ..Default::default()
    })
}

/// The failure that a timed-out attempt leaves for the retry after it.
///
/// This and [`final_timeout_failure`] give the scanner's failures to an engine that keeps
/// its runs elsewhere (see [`crate::decisions`], also for why they are functions of their
/// own).
pub fn retried_timeout_failure(violation: TimeoutViolation) -> Payload {
    timeout_failure_payload(violation)
}

/// The failure on the `ActivityTaskTimedOut` event of an activity that isn't tried
/// again. `converted_to_schedule_to_close` says that no time was left for another
/// attempt, which v1.32.0 records as a schedule-to-close timeout
/// (`timer_queue_active_task_executor.go:312-350 @ v1.32.0`).
pub fn final_timeout_failure(
    violation: TimeoutViolation,
    converted_to_schedule_to_close: bool,
    last_heartbeat_details: Option<&Payloads>,
    last_failure: Option<&Payload>,
) -> Payload {
    terminal_timeout_failure(
        violation,
        converted_to_schedule_to_close,
        last_heartbeat_details,
        last_failure,
    )
}

/// Wake at the earliest timeout or retry deadline, with a full reconciliation
/// every `scan_interval` as a backstop for stale caches.
///
/// The active-shard set is re-read each tick so ownership changes (handoff, fresh
/// sweep) are picked up without restarting the task. Each firing routes by
/// `run_key` to the owning lane, keeping all commands for a run serialized on one
/// lane.
pub(crate) async fn run_activity_timeout_scanner<R>(
    deps: ActivityRetryDeps<R>,
    lanes: Vec<LaneHandle>,
    lane_count: usize,
    config: ActivityTimeoutScannerConfig,
    cancel: CancellationToken,
) where
    R: RunRepository + 'static,
{
    let mut pass = ActivityTimeoutPass::new(config.scan_interval, deps.clock.now());
    loop {
        let now = deps.clock.now();
        let maximum = std::time::Duration::try_from(pass.next_full - now).unwrap_or_default();
        let delay = deps
            .tracking
            .scan_delay(now, maximum.min(config.scan_interval));
        tokio::select! {
            _ = cancel.cancelled() => break,
            _ = tokio::time::sleep(delay) => {},
            _ = deps.tracking.wake.notify.notified() => {}
        }
        pass.run_once(&deps, &lanes, lane_count, &config).await;
    }
}

/// Timeout and eligibility share one cadence and the same active-shard ordering.
pub(crate) struct ActivityTimeoutPass {
    next_full: OffsetDateTime,
}

impl ActivityTimeoutPass {
    /// Anchor fallback reconciliation once; early deadline wakes do not reset it.
    pub(crate) fn new(period: std::time::Duration, now: OffsetDateTime) -> Self {
        Self {
            next_full: deadline_after(now, Duration::try_from(period).unwrap_or(Duration::MAX)),
        }
    }

    /// Reconcile timeouts before eligibility for each active shard; neither runs ahead.
    pub(crate) async fn run_once<R: RunRepository + 'static>(
        &mut self,
        deps: &ActivityRetryDeps<R>,
        lanes: &[LaneHandle],
        lane_count: usize,
        config: &ActivityTimeoutScannerConfig,
    ) {
        let woke = deps.clock.now();
        deps.tracking.wake.start_scan(woke);
        if woke >= self.next_full {
            deps.tracking.begin_full_pass();
            self.next_full = deadline_after(
                woke,
                Duration::try_from(config.scan_interval).unwrap_or(Duration::MAX),
            );
        }
        let active_shards: Vec<_> = deps
            .shard_owner
            .read()
            .expect("shard_owner lock poisoned")
            .active_shards()
            .collect();
        for shard_id in active_shards {
            runtime_metrics::record_scanner_tick("activity_timeout", shard_id.0);
            scan_activity_timeouts_at(
                deps,
                Some(shard_id),
                lanes,
                lane_count,
                config,
                deps.clock.now(),
            )
            .await;
            crate::activity_eligibility::scan_activity_eligibility_once(
                deps,
                shard_id,
                deps.clock.now(),
            )
            .await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use time::Duration;
    use tokeira_kernel::ActivityState;
    use tokeira_types::TaskQueueName;

    pub(super) fn sample_activity() -> ActivityState {
        ActivityState {
            last_attempt_complete_time: None,
            cancel_requested: false,
            pause_request_id: String::new(),
            activity_reset: false,
            reset_heartbeats: false,
            started_identity: None,
            worker_versioning: Default::default(),
            retry_last_worker_identity: None,
            activity_id: "a".into(),
            activity_type: "activity-type".into(),
            schedule_event_id: 1,
            task_queue: TaskQueueName("q".into()),
            deployment: None,
            build_id: None,
            retired_input: Default::default(),
            retired_header: Default::default(),
            last_failure: None,
            heartbeat_details: None,
            attempt: 1,
            retry_policy: None,
            schedule_to_close_timeout: None,
            schedule_to_start_timeout: None,
            start_to_close_timeout: None,
            heartbeat_timeout: None,
            scheduled_at: OffsetDateTime::UNIX_EPOCH,
            kept_retry_expiration: None,
            current_attempt_scheduled_at: None,
            started_at: None,
            started_event_id: None,
            pause_info: None,
            stamp: 0,
            priority: None,
            last_heartbeat_at: None,
        }
    }

    proptest! {
        #[test]
        fn record_scheduled_creates_entry(offset_secs in 0i64..1000i64) {
            let tracking = ActivityTrackingState::default();
            let run_key = RunKey::new();
            let now = OffsetDateTime::UNIX_EPOCH + Duration::seconds(offset_secs);
            tracking.record_scheduled(run_key, ShardId(0), "a", now);
            let entry = tracking.snapshot().into_iter().next().unwrap();
            prop_assert_eq!(entry.original_scheduled_at, now);
            prop_assert_eq!(entry.last_dispatched_at, now);
            prop_assert_eq!(entry.started_at, None);
        }

        #[test]
        fn remove_deletes_entry(offset_secs in 0i64..1000i64) {
            let tracking = ActivityTrackingState::default();
            let run_key = RunKey::new();
            let now = OffsetDateTime::UNIX_EPOCH + Duration::seconds(offset_secs);
            tracking.record_scheduled(run_key, ShardId(0), "a", now);
            tracking.remove(run_key, "a");
            prop_assert!(tracking.snapshot().is_empty());
        }

        #[test]
        fn no_timeout_without_configuration(offset_secs in 0i64..1000i64) {
            let now = OffsetDateTime::UNIX_EPOCH + Duration::seconds(offset_secs);
            let entry = ActivityTrackingEntry {
                timeouts: None,
                run_key: RunKey::new(),
                shard_id: ShardId(0),
                activity_id: "a".into(),
                original_scheduled_at: now,
                last_dispatched_at: now,
                started_at: None,
                last_heartbeat_at: None,
                cancel_requested: false,
            };
            prop_assert_eq!(evaluate_activity_timeout(&entry, &sample_activity(), now + Duration::seconds(60)), None);
        }

        // Feature: activity-heartbeat-time, Property 6: The heartbeat deadline is
        // v1.32.0's inclusive timer comparison (service/history/queues/queue_scheduled.go:298-300 @ v1.32.0).
        #[test]
        fn property_heartbeat_deadline_runs_from_the_later_of_start_and_heartbeat(
            started_offset in -10_000i64..10_000,
            heartbeat_offset in proptest::option::of(-20_000i64..20_000),
            timeout_secs in 1i64..5_000,
            now_offset in -10_000i64..40_000,
        ) {
            let base = OffsetDateTime::UNIX_EPOCH + Duration::days(20_000);
            let started_at = base + Duration::seconds(started_offset);
            let last_heartbeat_at = heartbeat_offset.map(|offset| base + Duration::seconds(offset));
            let now = base + Duration::seconds(now_offset);
            let entry = ActivityTrackingEntry {
                timeouts: None,
                run_key: RunKey::new(),
                shard_id: ShardId(0),
                activity_id: "a".into(),
                original_scheduled_at: started_at,
                last_dispatched_at: started_at,
                started_at: Some(started_at),
                last_heartbeat_at,
                cancel_requested: false,
            };
            let mut activity = sample_activity();
            activity.heartbeat_timeout = Some(Duration::seconds(timeout_secs));
            activity.started_at = Some(started_at);
            let anchor = last_heartbeat_at.map_or(started_at, |at| at.max(started_at));
            prop_assert_eq!(
                evaluate_activity_timeout(&entry, &activity, now) == Some(TimeoutViolation::Heartbeat),
                now - anchor >= Duration::seconds(timeout_secs),
            );
        }

        // Committed images reach tracking in any order, and a full pass can
        // request a reload between them. The entry ends with the latest
        // image's start, keeps only heartbeats at or after it, and still owes
        // the requested reload.
        #[test]
        fn property_tracking_updates_apply_in_image_order(
            (images, order) in proptest::collection::vec(
                (any::<bool>(), 0i64..60, proptest::option::of(0i64..60)),
                1..8,
            )
            .prop_flat_map(|images| {
                let order = Just((0..images.len()).collect::<Vec<_>>()).prop_shuffle();
                (Just(images), order)
            }),
            pass_at in 0usize..8,
        ) {
            let base = OffsetDateTime::UNIX_EPOCH + Duration::days(20_000);
            let tracking = ActivityTrackingState::default();
            let run_key = RunKey::new();
            tracking.record_scheduled(run_key, ShardId(0), "a", base);
            // Image i is the run after its (i + 1)th commit: an unstarted
            // attempt, or one started at `start` with an optional heartbeat
            // `beat` seconds later.
            let image = |(started, start, beat): (bool, i64, Option<i64>)| {
                let mut activity = sample_activity();
                activity.current_attempt_scheduled_at = Some(base);
                if started {
                    let at = base + Duration::seconds(start);
                    activity.started_at = Some(at);
                    activity.last_heartbeat_at = beat.map(|beat| at + Duration::seconds(beat));
                }
                activity
            };
            for (step, index) in order.iter().enumerate() {
                if step == pass_at {
                    tracking.inner.begin_full_pass(true);
                }
                let sequence = u64::try_from(*index).unwrap() + 1;
                tracking.record_committed(run_key, TransitionSeq(sequence), &image(images[*index]));
            }
            let latest = image(*images.last().unwrap());
            let tracked = tracking.inner.tracked(&(run_key, "a".into())).unwrap();
            prop_assert_eq!(
                tracked.value.image,
                Some(TransitionSeq(u64::try_from(images.len()).unwrap()))
            );
            prop_assert_eq!(tracked.value.entry.started_at, latest.started_at);
            let heartbeat = tracked.value.entry.last_heartbeat_at;
            match latest.started_at {
                None => prop_assert_eq!(heartbeat, None),
                Some(started) => {
                    prop_assert!(heartbeat.is_none_or(|at| at >= started));
                    prop_assert!(heartbeat >= latest.last_heartbeat_at);
                }
            }
            prop_assert_eq!(tracked.refresh_pending, pass_at < order.len());
        }
    }

    // Feature: runtime-activity-timeouts, Property 11: equal deadlines follow timeout enum order.
    // service/history/workflow/timer_sequence.go:481-512 @ v1.32.0.
    #[test]
    fn equal_deadlines_follow_timeout_enum_order() {
        let now = OffsetDateTime::now_utc();
        let entry = ActivityTrackingEntry {
            timeouts: None,
            run_key: RunKey::new(),
            shard_id: ShardId(0),
            activity_id: "a".into(),
            original_scheduled_at: now - Duration::seconds(10),
            last_dispatched_at: now - Duration::seconds(10),
            started_at: Some(now - Duration::seconds(9)),
            last_heartbeat_at: Some(now - Duration::seconds(9)),
            cancel_requested: false,
        };
        let mut activity = sample_activity();
        activity.scheduled_at = entry.original_scheduled_at;
        activity.started_at = entry.started_at;
        activity.schedule_to_close_timeout = Some(Duration::seconds(2));
        activity.start_to_close_timeout = Some(Duration::seconds(1));
        activity.heartbeat_timeout = Some(Duration::seconds(1));
        assert_eq!(
            evaluate_activity_timeout(&entry, &activity, now),
            Some(TimeoutViolation::StartToClose)
        );
    }

    // An eager start shares its schedule's instant, which v1.32.0's start never does
    // (service/history/workflow/mutable_state_impl.go:4416 @ v1.32.0).
    #[test]
    fn eager_start_deadlines_follow_an_equal_schedule_to_close() {
        let scheduled = OffsetDateTime::UNIX_EPOCH + Duration::days(20_000);
        let mut activity = sample_activity();
        activity.scheduled_at = scheduled;
        activity.current_attempt_scheduled_at = Some(scheduled);
        activity.started_at = Some(scheduled);
        activity.schedule_to_close_timeout = Some(Duration::seconds(1));
        activity.start_to_close_timeout = Some(Duration::seconds(1));
        activity.heartbeat_timeout = Some(Duration::seconds(1));
        let due = scheduled + Duration::seconds(1);
        assert_eq!(
            evaluate_activity_timeout_with_heartbeat(&activity, None, due),
            Some(TimeoutViolation::ScheduleToClose)
        );
        // Two deadlines anchored on the same start still tie in enum order.
        activity.schedule_to_close_timeout = Some(Duration::seconds(2));
        assert_eq!(
            evaluate_activity_timeout_with_heartbeat(&activity, None, due),
            Some(TimeoutViolation::StartToClose)
        );
        // A later heartbeat anchors its deadline off the shared instant, so that deadline
        // precedes a start-to-close deadline at the same instant, as in v1.32.0.
        activity.schedule_to_close_timeout = None;
        activity.start_to_close_timeout = Some(Duration::seconds(2));
        let heartbeat = Some(scheduled + Duration::seconds(1));
        assert_eq!(
            evaluate_activity_timeout_with_heartbeat(
                &activity,
                heartbeat,
                scheduled + Duration::seconds(2)
            ),
            Some(TimeoutViolation::Heartbeat)
        );
    }

    proptest! {
        // Coinciding schedule-to-close and start-to-close deadlines resolve to
        // schedule-to-close exactly when the start shares the schedule's instant, as an
        // eager start does; any later start ties as v1.32.0 does, in timeout enum order.
        #[test]
        fn property_coinciding_close_deadlines_follow_the_start_anchor(
            start_delay_ns in prop_oneof![Just(0i64), 1i64..5_000_000_000],
            start_to_close_ms in 1i64..600_000,
            with_heartbeat in any::<bool>(),
            late_ns in 0i64..2_000_000_000,
        ) {
            let scheduled = OffsetDateTime::UNIX_EPOCH + Duration::days(20_000);
            let started = scheduled + Duration::nanoseconds(start_delay_ns);
            let start_to_close = Duration::milliseconds(start_to_close_ms);
            let mut activity = sample_activity();
            activity.scheduled_at = scheduled;
            activity.current_attempt_scheduled_at = Some(scheduled);
            activity.started_at = Some(started);
            activity.schedule_to_close_timeout =
                Some(start_to_close + Duration::nanoseconds(start_delay_ns));
            activity.start_to_close_timeout = Some(start_to_close);
            activity.heartbeat_timeout = with_heartbeat.then_some(start_to_close);
            let now = started + start_to_close + Duration::nanoseconds(late_ns);
            prop_assert_eq!(
                evaluate_activity_timeout_with_heartbeat(&activity, None, now),
                Some(if start_delay_ns == 0 {
                    TimeoutViolation::ScheduleToClose
                } else {
                    TimeoutViolation::StartToClose
                })
            );
        }
    }
}

#[cfg(test)]
#[path = "activity_timeout_deadline_tests.rs"]
mod deadline_tests;
