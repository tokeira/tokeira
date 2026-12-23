//! Schedules: what they are, when they fire, and how a node drives them.
//!
//! A schedule is a row in the store, and nothing about it that matters is anywhere else.
//! Any node answers a request for any schedule, and one node at a time drives it.
//!
//! - This file has the scheduler's types and what it computes from them, such as the times
//!   that came due and the refresh of its runs. They hold domain values alone, so that the
//!   edge translates protobufs and owns no behavior.
//! - `store` serves requests, and `driver` decides which schedules this node drives and
//!   when it works each of them.
//! - `pass` is one such piece of work, and `in_flight` sends what it decided.
//! - `search` finds the times of a spec, and `stored` converts to and from what is stored.
//! - `local_time` says when a local time comes, and `turns` which ones are over when the
//!   time zone data changes.

mod driver;
mod forward;
mod in_flight;
mod local_time;
mod pass;
mod search;
mod store;
mod stored;
mod turns;
mod watcher;
mod workflow_cron;

pub(crate) use watcher::ScheduleWatchers;

pub use driver::{ScheduleEngineConfig, run_schedule_engine};
pub use forward::{ScheduleActionForwarder, ScheduleActionOutcome, ScheduleActionRef};
pub use in_flight::{SCHEDULE_ATTEMPT_LIMIT, cancel_workflows, terminate_workflows};
pub use pass::ScheduleChange;
use search::{Keep, Limits, Matches, Occurrence, Run, SearchState, search};
pub use search::{list_schedule_matching_times, schedule_backfill_times};
pub use store::ScheduleStore;
pub use stored::{ListedSchedule, SCHEDULE_LIST_ACTION_COUNT};
use tokeira_kernel::deadline_after;
use turns::Turns;
pub use workflow_cron::{cron_backoff_for_next_schedule, cron_initial_backoff};

use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
};

use thiserror::Error;
use time::{Duration, OffsetDateTime, UtcOffset, macros::format_description};
use tokeira_kernel::{HistoryEventKind, LoadedRun};
use tokeira_proto::conversions::common::payload_to_failure;
use tokeira_storage::{RunRepository, schedule::AppliedChanges};
use tokeira_types::{
    ExecutionRef, ExecutionStatus, Headers, Memo, NamespaceId, Payload, Payloads, RunId, RunKey,
    SearchAttrValue, SearchAttributes, TaskQueueName, WorkflowId, WorkflowType,
};
use uuid::Uuid;

use crate::{TokeiraRuntime, record_lease::answer};

/// Describe asks for ten times and list for five. This also bounds the
/// times a pass keeps across a missed or paused range
/// (service/worker/scheduler/workflow.go:206-209,1155,1219 @ v1.32.0).
pub const SCHEDULE_DESCRIBE_ACTION_COUNT: usize = 10;

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ScheduleId(pub String);

#[derive(Clone, Debug, PartialEq)]
pub struct ScheduleEntry {
    pub schedule_id: ScheduleId,
    pub namespace_id: NamespaceId,
    /// The scheduler's counters use the namespace name even when evaluated
    /// asynchronously, after the creating request has gone away.
    pub namespace: String,
    pub spec: ScheduleSpec,
    pub action: ScheduleAction,
    pub policies: SchedulePolicies,
    pub state: ScheduleState,
    pub info: ScheduleInfo,
    pub memo: Memo,
    pub search_attributes: SearchAttributes,
    /// Result from the most recent successful scheduled run, carried into the
    /// next start as Temporal's `LastCompletionResult`.
    pub last_completion_result: Option<Payloads>,
    /// Failure from the most recent unsuccessful scheduled run, carried into
    /// the next start as Temporal's `ContinuedFailure`.
    pub continued_failure: Option<Payload>,
    pub conflict_token: Vec<u8>,
}

impl ScheduleEntry {
    // A full update keeps the cursor but filters by the jittered time.
    // Jitter cannot cross the next raw match, so only the nominal time
    // recovered by replace can precede the update and still qualify.
    // Include equality without replaying years of the replacement spec
    // (service/worker/scheduler/workflow.go:1017-1028,1112-1147 and
    // service/worker/scheduler/spec.go:333-340,400-406 @ v1.32.0).
    fn preview_start(&self) -> OffsetDateTime {
        let processed = self.info.last_processed;
        let Some(update) = self.info.update_time else {
            return processed;
        };
        let first = self.info.search.update_nominal.unwrap_or(update);
        processed.max(first.saturating_sub(Duration::NANOSECOND))
    }

    /// Up to `count` times after the last processed time, searched to
    /// the last calendar year as v1.32.0's default scheduler searches them
    /// (`getFutureActionTimes`, `service/worker/scheduler/workflow.go:1107-1150`;
    /// `maxCalendarYear`, `calendar.go:35`; `spec.go:301-303 @ v1.32.0`), so a
    /// calendar that fires less than once a year still shows its times. A
    /// schedule with limited actions shows no more times than it has actions
    /// left (`:1127-1129`).
    ///
    /// A held answer that covers the request takes precedence even when
    /// the spec has no further time. Otherwise such a schedule shows the
    /// times that were found between the preview start and that end.
    ///
    /// A node holds the answer for this version while the search starts before
    /// its first nominal time. It serves a later call that asks for no more
    /// times than it holds, or any call when it holds every time there is.
    /// Until the next change or processing of a scheduled time, each
    /// requested count costs a node at most one search. A pass asks for five
    /// and describe for ten.
    ///
    /// A search may walk to 2100, so a caller on an async worker first asks
    /// [`Self::held_future_action_times`] and runs this on the blocking pool
    /// only when that has no answer.
    pub fn future_action_times(&self, count: usize) -> Vec<OffsetDateTime> {
        self.times_after(self.preview_start(), count)
    }

    fn times_after(&self, after: OffsetDateTime, count: usize) -> Vec<OffsetDateTime> {
        if let Some(times) = self.held_times_after(after, count) {
            return times;
        }
        let count = self.future_action_count(count);
        #[cfg(test)]
        search::probe::NEXT_TIME_SEARCHES.set(search::probe::NEXT_TIME_SEARCHES.get() + 1);
        let turns = self.info.search.turns();
        let matches = search::next_times(&self.spec, after, count, &self.jitter_seed(), turns);
        self.info
            .search
            .hold_times(&self.conflict_token, after, count, &matches);
        matches.scheduled_times()
    }

    /// What [`Self::future_action_times`] answers without searching, or
    /// `None` when only a search can answer. A schedule with no actions left
    /// has no times. Otherwise a search held for this version must
    /// cover the same start as a fresh preview. Wall time
    /// alone cannot expire a paused schedule's answer.
    pub fn held_future_action_times(&self, count: usize) -> Option<Vec<OffsetDateTime>> {
        self.held_times_after(self.preview_start(), count)
    }

    fn held_times_after(&self, after: OffsetDateTime, count: usize) -> Option<Vec<OffsetDateTime>> {
        let count = self.future_action_count(count);
        if count == 0 {
            return Some(Vec::new());
        }
        if let Some(times) = self
            .info
            .search
            .held_times(&self.conflict_token, after, count)
        {
            return Some(times);
        }
        // A stop ends the walk, but the query starts at the
        // workflow cursor. Times between them still belong to the answer
        // (service/worker/scheduler/workflow.go:1107-1155,1219 @ v1.32.0).
        if matches!(
            self.info.search.wakeup,
            Wakeup::LimitExceeded | Wakeup::Exhausted
        ) {
            return Some(
                self.info
                    .search
                    .preview_prefix
                    .iter()
                    .copied()
                    .filter(|time| *time > after)
                    .take(count)
                    .collect(),
            );
        }
        None
    }

    /// List can reuse a jittered wakeup across an unpause even when a
    /// fresh describe skips its nominal time. Keep that extra time out of
    /// the shared answer so the order of the two reads has no effect
    /// (service/worker/scheduler/workflow.go:578-591,1112-1125,1152-1155,1219,1270-1272 @ v1.32.0).
    fn list_future_action_times(&self, count: usize) -> Vec<OffsetDateTime> {
        self.with_cached_wakeup(self.future_action_times(count), count)
    }

    /// Return the same list projection without walking the spec, if held.
    fn held_list_future_action_times(&self, count: usize) -> Option<Vec<OffsetDateTime>> {
        self.held_future_action_times(count)
            .map(|times| self.with_cached_wakeup(times, count))
    }

    fn with_cached_wakeup(
        &self,
        mut times: Vec<OffsetDateTime>,
        count: usize,
    ) -> Vec<OffsetDateTime> {
        if let Some(time) = self.info.search.list_wakeup
            && time > self.info.last_processed
            && times.first().is_none_or(|first| time < *first)
        {
            times.insert(0, time);
            times.truncate(self.future_action_count(count));
        }
        times
    }

    // All searches on a schedule must agree on the offset, including the
    // preview used to size a create's memo. Only standalone previews lack
    // a namespace (service/worker/scheduler/workflow.go:1112-1118, 1177,
    // 1579-1584 @ v1.32.0).
    fn jitter_seed(&self) -> String {
        if self.spec.jitter.is_some_and(|d| d.is_positive()) {
            format!("{}-{}", self.namespace_id.0, self.schedule_id.0)
        } else {
            String::new()
        }
    }

    fn future_action_count(&self, count: usize) -> usize {
        if self.state.limited_actions {
            count.min(usize::try_from(self.state.remaining_actions).unwrap_or(0))
        } else {
            count
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ScheduleSpec {
    pub structured_calendars: Vec<StructuredCalendarSpec>,
    pub intervals: Vec<IntervalSpec>,
    pub exclude_calendars: Vec<StructuredCalendarSpec>,
    pub start_time: Option<OffsetDateTime>,
    pub end_time: Option<OffsetDateTime>,
    pub jitter: Option<Duration>,
    pub timezone_name: String,
    /// Describe returns the zone file that was supplied. The copies of a schedule share
    /// it, because only a list omits it (service/frontend/workflow_handler.go:4562-4566,
    /// service/worker/scheduler/workflow.go:1201-1204 @ v1.32.0).
    pub timezone_data: Arc<[u8]>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StructuredCalendarSpec {
    pub second: Vec<Range>,
    pub minute: Vec<Range>,
    pub hour: Vec<Range>,
    pub day_of_month: Vec<Range>,
    pub month: Vec<Range>,
    pub year: Vec<Range>,
    pub day_of_week: Vec<Range>,
    pub comment: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Range {
    pub start: i32,
    pub end: i32,
    pub step: i32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IntervalSpec {
    pub interval: Duration,
    /// An explicit zero phase and an omitted phase match the same
    /// instants but describe differently (service/worker/scheduler/
    /// calendar.go:317-324 @ v1.32.0).
    pub phase: Option<Duration>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ScheduleAction {
    pub start_workflow: StartWorkflowAction,
}

#[derive(Clone, Debug, PartialEq)]
pub struct StartWorkflowAction {
    pub workflow_id: WorkflowId,
    pub workflow_type: WorkflowType,
    pub task_queue: TaskQueueName,
    pub input: Payloads,
    /// Headers authored onto each workflow start fired by this schedule.
    pub header: Option<Headers>,
    pub workflow_execution_timeout: Option<Duration>,
    pub workflow_run_timeout: Option<Duration>,
    pub workflow_task_timeout: Option<Duration>,
    pub retry_policy: Option<tokeira_types::RetryPolicy>,
    pub memo: Memo,
    pub search_attributes: SearchAttributes,
    /// Describe returns the authored action, including clears such as `[]`.
    /// No run ever sees them. A firing uses the filtered
    /// map above (service/frontend/workflow_handler.go:3666-3677,4564-4568
    /// and service/history/historybuilder/event_factory.go:74 @ v1.32.0).
    pub search_attribute_clears: BTreeMap<String, Payload>,
    /// UI-facing metadata authored onto each scheduled workflow start.
    pub user_metadata: Option<tokeira_kernel::UserMetadata>,
    /// The priority of every run the schedule starts, as the caller gave it.
    /// Neither create nor update checks it. An invalid one fails each start
    /// (service/worker/scheduler/workflow.go:1532 @ v1.32.0).
    pub priority: Option<tokeira_kernel::Priority>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SchedulePolicies {
    pub overlap_policy: OverlapPolicy,
    pub catchup_window: Duration,
    pub pause_on_failure: bool,
    /// Preserved for describe. The default scheduler always appends the
    /// nominal second (service/worker/scheduler/workflow.go:205,1475-1480 @ v1.32.0).
    pub keep_original_workflow_id: bool,
}

impl Default for SchedulePolicies {
    fn default() -> Self {
        Self {
            overlap_policy: OverlapPolicy::Skip,
            catchup_window: DEFAULT_CATCHUP_WINDOW,
            pause_on_failure: false,
            keep_original_workflow_id: false,
        }
    }
}

/// The catchup window of a schedule that sets none (`DefaultCatchupWindow`,
/// `service/worker/scheduler/workflow.go:201 @ v1.32.0`).
pub const DEFAULT_CATCHUP_WINDOW: Duration = Duration::days(365);

/// The shortest catchup window a schedule may have (`MinCatchupWindow`,
/// `service/worker/scheduler/workflow.go:202 @ v1.32.0`).
pub const MIN_CATCHUP_WINDOW: Duration = Duration::seconds(10);

/// How long a schedule with nothing left to do outlives its last event before
/// it is removed. v1.32.0's default scheduler is the workflow-backed one
/// (`history.enableCHASMSchedulerCreation` is off,
/// `common/dynamicconfig/constants.go:3159-3163 @ v1.32.0`), whose
/// `RetentionTime` is 7 days (`service/worker/scheduler/workflow.go:148, 203
/// @ v1.32.0`). Tokeira keeps it as a constant rather than a setting.
pub const SCHEDULE_RETENTION: Duration = Duration::days(7);

/// The time of the last event that happened to a schedule: its creation, its
/// last update, or its newest recent action
/// (`getLastEvent`, `service/worker/scheduler/workflow.go:1694-1704 @ v1.32.0`).
///
/// It is derived from the stored create time, update time and recent actions
/// rather than kept as a deadline of its own. A never-updated schedule has no update time, which v1.32.0
/// reads as the zero time and so leaves the maximum to the other two.
pub fn schedule_last_event(info: &ScheduleInfo) -> OffsetDateTime {
    info.recent_actions
        .last()
        .map_or(info.create_time, |action| action.actual_time)
        .max(info.create_time)
        .max(info.update_time.unwrap_or(info.create_time))
}

/// Resolve a requested catchup window to the one the schedule uses and
/// describe reports.
///
/// An unset window takes the default of 365 days; any set window shorter than
/// 10 s, zero and negative ones included, is raised to 10 s. This is the rule
/// of v1.32.0's default, workflow-backed scheduler (`getCatchupWindow`,
/// `service/worker/scheduler/workflow.go:1333-1342 @ v1.32.0`), which creates
/// every schedule while `history.enableCHASMSchedulerCreation` is off, its
/// default. The CHASM scheduler would give a zero or negative window the
/// default instead (`chasm/lib/scheduler/spec_processor.go:242-249`); the two
/// answer the same request differently, so Tokeira gives the default
/// scheduler's answer. For example, a window of 0 or of 5 s resolves to 10 s.
///
/// The window is resolved when create or update stores the policies, never at
/// each use, because v1.32.0 writes the resolved window back into the policies
/// it keeps so describe shows it (`ensureFields`, `workflow.go:411-413`,
/// called on start and on update at `:260, 1009`). A patch leaves the policies
/// alone, as `processPatch` does (`:465-518`).
pub fn resolve_catchup_window(requested: Option<Duration>) -> Duration {
    requested.map_or(DEFAULT_CATCHUP_WINDOW, |window| {
        window.max(MIN_CATCHUP_WINDOW)
    })
}

/// How a schedule reacts when a new action comes due while a prior run from the
/// same schedule is still executing. Mirrors Temporal's `ScheduleOverlapPolicy`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OverlapPolicy {
    Skip,
    BufferOne,
    BufferAll,
    CancelOther,
    TerminateOther,
    AllowAll,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ScheduleState {
    pub notes: String,
    pub paused: bool,
    pub limited_actions: bool,
    pub remaining_actions: i64,
}

// A pass must not start a fresh exclusion count for every time it finds.
// Patches and action bookkeeping reuse the last automatic search.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Wakeup {
    #[default]
    Unsearched,
    At(Occurrence),
    /// A pass has walked every candidate through `through` and taken each
    /// time it found there; the run that began after `from` has counted
    /// `excluded` excluded candidates and has no time yet. The search for
    /// its next time goes on from `through`.
    Ahead {
        from: OffsetDateTime,
        through: OffsetDateTime,
        excluded: usize,
    },
    Exhausted,
    LimitExceeded,
}

/// Which kind of wake a pass is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Wake {
    /// A time has come.
    Timer,
    /// A request came, a run closed or a backfill goes on.
    Signal,
}

/// The walk that a wake continues.
struct Span {
    /// Where the current run of candidates began.
    from: OffsetDateTime,
    /// The last instant already walked.
    after: OffsetDateTime,
    /// The excluded candidates counted since `from`.
    excluded: usize,
    /// A time found earlier that is due now.
    cached: Option<Occurrence>,
}

/// The longest stretch of schedule time that a pass walks on an async worker.
/// A longer one, after an outage or a long wait for a start, goes to the
/// blocking pool. A year of an every-second schedule holds 31.5 million times.
const LONG_GAP: Duration = Duration::MINUTE;

#[derive(Clone, Debug, PartialEq)]
pub struct ScheduleInfo {
    /// The stored schedule this is a copy of. A schedule created again under
    /// the ID has another.
    key: Uuid,
    search: SearchState,
    /// How much of what requests have asked for this includes.
    applied: AppliedChanges,
    /// How many updates this includes.
    updates: u64,
    backfills: VecDeque<BackfillRequest>,
    /// After a backfill pass it is set exactly when the first remaining
    /// range resolves to AllowAll, so a later range cannot force a wake
    /// (service/worker/scheduler/workflow.go:798-800,874-877 @ v1.32.0).
    backfill_wakeup: Option<OffsetDateTime>,
    // This, due_before_change and all of search are stored together.
    // Without search the walk begins here again, and an update's nominal
    // match and the list's cached wakeup are lost.
    // Recent actions include manual starts and omit pending ones, so
    // they cannot reconstruct the automatic cursor or queued starts
    // (service/worker/scheduler/workflow.go:270-278,305-335,702-740 @ v1.32.0).
    last_processed: OffsetDateTime,
    // A selector drains pending signals and watcher results together
    // before processing one range (service/worker/scheduler/workflow.go:836-844 @ v1.32.0).
    refresh_requested: bool,
    // Signals can advance last_processed past a start whose jittered time is
    // still to come. Keep it until a pass at that time decides whether it may run.
    due_before_change: VecDeque<Occurrence>,
    // Decided and stored, but not yet finished (see `in_flight`).
    starting: VecDeque<in_flight::DecidedStart>,
    stopping: Option<in_flight::DecidedStop>,
    pub action_count: i64,
    pub missed_catchup_window: i64,
    pub overlap_skipped: i64,
    pub buffer_dropped: i64,
    pub buffer_size: i64,
    pub buffered_actions: VecDeque<BufferedAction>,
    pub running_workflows: Vec<WorkflowExecution>,
    pub recent_actions: Vec<ScheduleActionResult>,
    pub future_action_times: Vec<OffsetDateTime>,
    pub create_time: OffsetDateTime,
    /// When an update was last applied, or `None` for a schedule never
    /// updated. Only an update sets it: creation sets `CreateTime` alone
    /// (`service/worker/scheduler/workflow.go:276-278 @ v1.32.0`) and
    /// `processUpdate` is the one writer of `UpdateTime` (`workflow.go:1027`),
    /// so actions, triggers, backfills, pauses and unpauses leave it alone and
    /// describe omits it until the first update.
    pub update_time: Option<OffsetDateTime>,
}

impl ScheduleInfo {
    // Admission is unique. Only draining transfers a time to dispatch.
    // Neither the clock nor a signal's walk past a miss tells us whether an
    // earlier pass has taken that time.
    fn take_due(&mut self, now: OffsetDateTime) -> Vec<Occurrence> {
        let count = self
            .due_before_change
            .partition_point(|time| time.scheduled <= now);
        self.due_before_change.drain(..count).collect()
    }

    pub fn new(now: OffsetDateTime) -> Self {
        Self {
            key: Uuid::nil(),
            search: SearchState::default(),
            applied: AppliedChanges::default(),
            updates: 0,
            backfills: VecDeque::new(),
            backfill_wakeup: None,
            last_processed: now,
            refresh_requested: false,
            due_before_change: VecDeque::new(),
            starting: VecDeque::new(),
            stopping: None,
            action_count: 0,
            missed_catchup_window: 0,
            overlap_skipped: 0,
            buffer_dropped: 0,
            buffer_size: 0,
            buffered_actions: VecDeque::new(),
            running_workflows: Vec::new(),
            recent_actions: Vec::new(),
            future_action_times: Vec::new(),
            create_time: now,
            update_time: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BufferedAction {
    /// The calendar match before jitter, or the trigger timestamp.
    pub nominal_time: OffsetDateTime,
    /// The eligibility time retained in recent actions even after an overlap wait.
    pub schedule_time: OffsetDateTime,
    pub overlap_policy_override: Option<OverlapPolicy>,
    /// Whether a trigger or a backfill buffered this action. A manual action
    /// keeps its bypass of the pause, the remaining-actions limit and the
    /// catchup window when the buffer releases it, as v1.32.0's buffered start
    /// keeps its `Manual` flag (`service/worker/scheduler/workflow.go:750-753,
    /// 1414 @ v1.32.0`).
    pub manual: bool,
}

impl BufferedAction {
    /// The origin to process this action with when the buffer releases it.
    pub fn origin(&self) -> ActionOrigin {
        if self.manual {
            ActionOrigin::Manual
        } else {
            ActionOrigin::Buffer
        }
    }
}

/// Where a schedule action came from, which decides the gates it passes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActionOrigin {
    /// The spec produced it on this evaluation: every gate applies.
    Spec,
    /// An earlier pass already admitted this time. Pause and action limits
    /// still apply when it is started, even after an overlap wait.
    Buffer,
    /// A trigger or a backfill: no gate applies.
    Manual,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SchedulePatch {
    pub trigger_immediately: Option<TriggerImmediately>,
    pub backfill_request: Vec<BackfillRequest>,
    pub pause: Option<String>,
    pub unpause: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TriggerImmediately {
    /// Resolve an unspecified override against the policy at the buffer decision.
    pub overlap_policy: Option<OverlapPolicy>,
    /// PatchSchedule supplies its receipt time by default. An unstamped
    /// initial trigger uses the clock when the scheduler handles it.
    pub scheduled_time: Option<OffsetDateTime>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BackfillRequest {
    pub start_time: OffsetDateTime,
    pub end_time: OffsetDateTime,
    /// An absent override follows later changes to the schedule policy.
    pub overlap_policy: Option<OverlapPolicy>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkflowExecution {
    pub namespace_id: NamespaceId,
    pub workflow_id: WorkflowId,
    pub run_id: RunId,
    pub run_key: RunKey,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScheduleActionResult {
    pub schedule_time: OffsetDateTime,
    pub actual_time: OffsetDateTime,
    pub start_workflow_result: Option<WorkflowExecution>,
    pub start_workflow_status: WorkflowExecutionStatus,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkflowExecutionStatus {
    Running,
    Completed,
    Failed,
    Cancelled,
    Terminated,
    ContinuedAsNew,
    TimedOut,
    StartFailed,
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ScheduleError {
    #[error("schedule already exists")]
    AlreadyExists,
    #[error("schedule not found")]
    NotFound,
    #[error("stale conflict token")]
    StaleConflictToken,
    #[error("invalid schedule argument: {0}")]
    InvalidArgument(String),
    /// The store didn't answer. Whether the request was accepted is open, and
    /// the caller may repeat it.
    #[error("{0}")]
    Unavailable(String),
}

/// v1.31.0's per-namespace schedule-start default
/// (`common/dynamicconfig/constants.go:3136-3140 @ v1.31.0`).
const SCHEDULE_NAMESPACE_START_WORKFLOW_RPS: f64 = 30.0;

#[cfg(not(feature = "conformance"))]
fn schedule_namespace_start_workflow_rps() -> f64 {
    SCHEDULE_NAMESPACE_START_WORKFLOW_RPS
}

#[cfg(feature = "conformance")]
fn schedule_namespace_start_workflow_rps() -> f64 {
    crate::conformance::reads()
        .get_f64("worker.schedulerNamespaceStartWorkflowRPS")
        .filter(|rate| rate.is_finite() && *rate > 0.0)
        .unwrap_or(SCHEDULE_NAMESPACE_START_WORKFLOW_RPS)
}

/// Decision the engine acts on for a single due action, after evaluating the
/// overlap policy against what is currently running and buffered.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OverlapDecision {
    Allow,
    Skip,
    Buffer,
    CancelOther(Vec<WorkflowExecution>),
    TerminateOther(Vec<WorkflowExecution>),
}

fn log_removed(entry: &ScheduleEntry) {
    tracing::info!(
        namespace_id = ?entry.namespace_id,
        schedule_id = %entry.schedule_id.0,
        "removed schedule: it had nothing left to do for the 7-day retention after its last event"
    );
}

/// Resolve an overlap policy into a concrete decision for one due action.
///
/// With nothing running, overlap is moot and the action always proceeds. The
/// `BufferOne` arm is the subtle one: it buffers only while the buffer is empty
/// and otherwise skips, which is what bounds the buffer to a single pending
/// action rather than letting it grow.
pub fn decide_overlap(
    policy: OverlapPolicy,
    running_workflows: &[WorkflowExecution],
    current_buffer_size: usize,
) -> OverlapDecision {
    match effective_overlap(policy, !running_workflows.is_empty(), current_buffer_size) {
        OverlapPolicy::Skip => OverlapDecision::Skip,
        OverlapPolicy::BufferOne | OverlapPolicy::BufferAll => OverlapDecision::Buffer,
        OverlapPolicy::CancelOther => OverlapDecision::CancelOther(running_workflows.to_vec()),
        OverlapPolicy::TerminateOther => {
            OverlapDecision::TerminateOther(running_workflows.to_vec())
        }
        OverlapPolicy::AllowAll => OverlapDecision::Allow,
    }
}

// BufferOne shares the slot already held by any buffered action
// (service/worker/scheduler/buffer.go:47-80 @ v1.32.0).
fn effective_overlap(policy: OverlapPolicy, running: bool, buffer_size: usize) -> OverlapPolicy {
    if !running {
        OverlapPolicy::AllowAll
    } else if policy == OverlapPolicy::BufferOne && buffer_size > 0 {
        OverlapPolicy::Skip
    } else {
        policy
    }
}

/// Every firing uses its nominal UTC second, even when the schedule keeps
/// the wire flag for round trips. This is also the suffix reserved by ID
/// validation (service/worker/scheduler/workflow.go:205,1475-1480 @ v1.32.0).
pub fn schedule_workflow_id(
    base_workflow_id: &WorkflowId,
    nominal_time: OffsetDateTime,
) -> WorkflowId {
    let suffix = nominal_second(nominal_time)
        .format(format_description!(
            "[year]-[month]-[day]T[hour]:[minute]:[second]Z"
        ))
        .expect("a UTC timestamp supplies all date and time components");
    WorkflowId(format!("{}-{suffix}", base_workflow_id.0))
}

fn nominal_second(time: OffsetDateTime) -> OffsetDateTime {
    time.to_offset(UtcOffset::UTC)
        .replace_nanosecond(0)
        .expect("zero is a valid nanosecond")
}

/// Add the two predefined attributes that link a scheduled workflow back to
/// its schedule and nominal firing time.
///
/// The linkage overrides any authored value and uses the same nominal
/// second as the workflow ID
/// (service/worker/scheduler/workflow.go:1475-1479,1527,1586-1597 @ v1.32.0).
pub fn scheduled_workflow_search_attributes(
    authored: &SearchAttributes,
    schedule_id: &ScheduleId,
    nominal_time: OffsetDateTime,
) -> SearchAttributes {
    let mut attributes = authored.clone();
    attributes.0.insert(
        "TemporalScheduledStartTime".to_string(),
        SearchAttrValue::Datetime(nominal_second(nominal_time)),
    );
    attributes.0.insert(
        "TemporalScheduledById".to_string(),
        SearchAttrValue::Keyword(schedule_id.0.clone()),
    );
    attributes
}

/// Preview up to `count` next firing times, searching to the last calendar
/// year whether or not the spec has exclusions
/// (`service/worker/scheduler/spec.go:301-303 @ v1.32.0`). An over-excluded
/// spec returns its resolved prefix, as for a schedule that ends there
/// (chasm/lib/scheduler/generator.go:98-114 @ v1.32.0). This standalone
/// preview uses the ID alone as the seed. For an existing schedule use
/// [`ScheduleEntry::future_action_times`] to include its namespace.
pub fn compute_next_times(
    spec: &ScheduleSpec,
    now: OffsetDateTime,
    count: usize,
    schedule_id: &ScheduleId,
) -> Vec<OffsetDateTime> {
    search::next_times(spec, now, count, &schedule_id.0, Turns::NONE).scheduled_times()
}

/// Return firing times in the inclusive range up to the first search that
/// hits the exclusion limit. The matching-times RPC needs the error as well
/// and uses [`list_schedule_matching_times`] instead. This standalone
/// preview has only the supplied ID to seed jitter. The RPC also knows
/// the schedule's namespace.
pub fn compute_matching_times(
    spec: &ScheduleSpec,
    range_start: OffsetDateTime,
    range_end: OffsetDateTime,
    schedule_id: &ScheduleId,
) -> Vec<OffsetDateTime> {
    if range_start > range_end {
        return Vec::new();
    }
    search(
        spec,
        range_start,
        range_end,
        &schedule_id.0,
        usize::MAX,
        Limits::current(),
    )
    .scheduled_times()
}

/// Whether a calendar field other than the year matches `value`. v1.32.0
/// compiles each such field into the set of values its ranges list, so a
/// field with no ranges matches no value and its calendar never fires, while
/// an empty year means every year (`makeBitMatcher`, `makeYearMatcher`,
/// `service/worker/scheduler/calendar.go:82-93, 344-368 @ v1.32.0`). The SDKs
/// fill every field but the year with its default before they send a
/// calendar, so only a client that builds the request itself meets the
/// difference. A range that ends before it starts stands for its start alone,
/// and a step below one for a step of one (`iterateRanges`, `:370-383`).
fn field_matches(ranges: &[Range], value: i32) -> bool {
    ranges.iter().any(|range| range_contains(range, value))
}

fn year_matches(ranges: &[Range], value: i32) -> bool {
    ranges.is_empty() || field_matches(ranges, value)
}

fn range_contains(range: &Range, value: i32) -> bool {
    let (start, end, step) = (
        i64::from(range.start),
        i64::from(range.end.max(range.start)),
        i64::from(range.step.max(1)),
    );
    let value = i64::from(value);
    value >= start && value <= end && (value - start) % step == 0
}

/// Check a spec's time zone name as v1.32.0 loads it, and give the text
/// v1.32.0 refuses a name with.
///
/// v1.32.0 loads the zone with Go's `time.LoadLocation` when it compiles a
/// spec, after the spec's calendars and intervals pass their checks
/// (`NewCompiledSpec`, `loadTimezone`,
/// `service/worker/scheduler/spec.go:77-87, 272-286 @ v1.32.0`), unless the
/// spec carries its own zone data. `LoadLocation` takes an empty name and
/// `UTC` as UTC and `Local` as the host's zone; it refuses a name holding
/// `..` or starting with `/` or `\` with `time: invalid location name`,
/// and a name no zone database holds with `unknown time zone <name>`. The
/// database here is the one compiled into the server, as v1.32.0's binary
/// embeds Go's as a fallback (`cmd/server/main.go:10 @ v1.32.0`). A name
/// that only a host's own zone files resolve, such as one in another letter
/// case on a case-insensitive file system, is refused here.
///
/// For example `Europe/London` passes, and `Mars/Olympus` gives
/// `unknown time zone Mars/Olympus`.
pub fn check_schedule_time_zone(timezone_name: &str) -> Result<(), String> {
    if matches!(timezone_name, "" | "UTC" | "Local") {
        return Ok(());
    }
    if timezone_name.contains("..") || timezone_name.starts_with(['/', '\\']) {
        return Err("time: invalid location name".to_owned());
    }
    local_time::zone(timezone_name)
        .map(drop)
        .ok_or_else(|| format!("unknown time zone {timezone_name}"))
}

/// Check a spec's own zone data as v1.32.0 reads it, and give the text
/// v1.32.0 refuses data it cannot read with.
///
/// v1.32.0 reads a spec's zone data with Go's `time.LoadLocationFromTZData`
/// instead of looking its name up (`loadTimezone`,
/// `service/worker/scheduler/spec.go:272-275 @ v1.32.0`). That reader, in
/// the Go release v1.32.0 builds with, refuses with `malformed time
/// zone information` data that does not start with `TZif` and a version of
/// 1, 2 or 3, that is shorter than its header's counts say, that has no
/// local time types, or in which a time type names an abbreviation past
/// the abbreviation bytes or a transition names a time type that does not
/// exist (`src/time/zoneinfo_read.go:112-318` at Go 1.26.8, the release
/// v1.32.0's `go.mod` names). For version 2 and 3 data it
/// skips the 32-bit section and reads the 64-bit one. It does not check the
/// footer's rule.
pub fn check_schedule_time_zone_data(data: &[u8]) -> Result<(), String> {
    tz_data_is_readable(data).ok_or_else(|| "malformed time zone information".to_owned())
}

fn tz_data_is_readable(data: &[u8]) -> Option<()> {
    /// Reads the data front to back, as Go's `dataIO` does.
    struct Reader<'a>(&'a [u8]);

    impl<'a> Reader<'a> {
        fn take(&mut self, len: u64) -> Option<&'a [u8]> {
            let len = usize::try_from(len)
                .ok()
                .filter(|len| *len <= self.0.len())?;
            let (taken, rest) = self.0.split_at(len);
            self.0 = rest;
            Some(taken)
        }

        /// The header's six counts: UTC/local indicators, standard/wall
        /// indicators, leap seconds, transitions, time types and
        /// abbreviation bytes.
        fn counts(&mut self) -> Option<[u64; 6]> {
            let mut counts = [0; 6];
            for count in &mut counts {
                let bytes: [u8; 4] = self.take(4)?.try_into().ok()?;
                *count = u64::from(u32::from_be_bytes(bytes));
            }
            Some(counts)
        }
    }

    let mut data = Reader(data);
    if data.take(4)? != b"TZif" {
        return None;
    }
    let version = match data.take(16)?[0] {
        0 => 1,
        b'2' => 2,
        b'3' => 3,
        _ => return None,
    };
    let [
        mut utc_local,
        mut std_wall,
        mut leaps,
        mut times,
        mut types,
        mut chars,
    ] = data.counts()?;
    if version > 1 {
        data.take(times * 5 + types * 6 + chars + leaps * 8 + std_wall + utc_local + 20)?;
        [utc_local, std_wall, leaps, times, types, chars] = data.counts()?;
    }
    let size = if version > 1 { 8 } else { 4 };
    data.take(times * size)?;
    let transition_types = data.take(times)?;
    let type_records = data.take(types * 6)?;
    let abbreviations = data.take(chars)?;
    data.take(leaps * (size + 4))?;
    data.take(std_wall)?;
    data.take(utc_local)?;
    let readable = types > 0
        && type_records
            .as_chunks::<6>()
            .0
            .iter()
            .all(|record| usize::from(record[5]) < abbreviations.len())
        && transition_types
            .iter()
            .all(|index| u64::from(*index) < types);
    readable.then_some(())
}

/// Match the scheduler's deterministic offset. A different draw can change
/// the encoded length of the timestamp in the initial memo as well as the
/// start time (service/worker/scheduler/spec.go:333-340, 388-407 @ v1.32.0).
fn apply_jitter(time: OffsetDateTime, jitter: Option<Duration>, seed: &str) -> OffsetDateTime {
    // Multiplying two 32-bit values leaves the high half in [0, span),
    // so even a span ending at the following nominal time cannot reach it.
    let span = jitter
        .unwrap_or_default()
        .whole_milliseconds()
        .clamp(0, i128::from(u32::MAX)) as u64;
    if span == 0 {
        return time;
    }
    // Go's Time.MarshalBinary for UTC uses version 1, seconds since
    // 0001-01-01, nanoseconds and a zone offset of -1, all big endian
    // (src/time/time.go:560, 1465-1520 in Go 1.26.8).
    const UNIX_EPOCH_SECONDS: i64 = 62_135_596_800;
    let mut input = Vec::with_capacity(15 + seed.len());
    input.push(1);
    input.extend_from_slice(&(time.unix_timestamp() + UNIX_EPOCH_SECONDS).to_be_bytes());
    input.extend_from_slice(&time.nanosecond().to_be_bytes());
    input.extend_from_slice(&(-1_i16).to_be_bytes());
    input.extend_from_slice(seed.as_bytes());
    let millis = (u64::from(crate::fingerprint32(&input)) * span) >> 32;
    deadline_after(time, Duration::milliseconds(millis as i64))
}

/// Check the token of an update against the schedule's.
///
/// The token moves where v1.32.0's scheduler moves it and nowhere else
/// (`incSeqNo`, `service/worker/scheduler/workflow.go:511, 516, 768, 938,
/// 1028 @ v1.32.0`): on an update, a pause or unpause, a pause on failure and
/// a charge against the schedule's remaining actions. A client that describes
/// a schedule and then updates it with the token it read therefore succeeds
/// while the schedule's workflows run.
///
/// v1.32.0 reads a token as the big-endian number in its first 8 bytes, reads
/// one shorter than 8 bytes as 0, and checks no token that reads as 0
/// (`service/frontend/workflow_handler.go:4736-4738`, `checkConflict`,
/// `service/worker/scheduler/workflow.go:1312-1316 @ v1.32.0`). So an empty or
/// short token, or eight zero bytes, skip the check.
fn check_token(presented: &[u8], current: i64) -> Result<(), ScheduleError> {
    let presented = token_number(presented);
    if presented != 0 && u64::try_from(current) != Ok(presented) {
        return Err(ScheduleError::StaleConflictToken);
    }
    Ok(())
}

impl ScheduleEntry {
    fn skips_actions(&self) -> bool {
        self.state.paused || (self.state.limited_actions && self.state.remaining_actions <= 0)
    }

    fn preview_room(&self) -> usize {
        SCHEDULE_DESCRIBE_ACTION_COUNT - self.info.search.preview_prefix.len()
    }

    /// Take in what a walk of the time up to `now` found. Only the times
    /// that may reach dispatch stay in `matches`.
    fn advance_processed(&mut self, now: OffsetDateTime, matches: &mut Matches, wake: Wake) {
        let refresh = std::mem::take(&mut self.info.refresh_requested);
        if self.skips_actions() {
            let times = std::mem::take(&mut matches.times);
            if wake == Wake::Timer && !refresh {
                let times = times.iter().map(|time| time.scheduled);
                self.info.search.preview_prefix.extend(times);
                return;
            }
            self.info.last_processed = self.info.last_processed.max(now);
            self.info.search.missed_since_processed = 0;
            self.info.search.preview_prefix.clear();
            self.info.search.list_wakeup = match self.info.search.wakeup {
                Wakeup::At(time) if time.scheduled > now => Some(time.scheduled),
                _ => None,
            };
            return;
        }
        // A watcher, refresh or due timer replays the same missed prefix
        // once, even when several are ready together. An idle pass does not.
        // Reuse the count so a long outage never requires walking old
        // windows again (service/worker/scheduler/workflow.go:305-325,
        // 708-740,779-790,836-844,1031-1037 @ v1.32.0).
        if wake == Wake::Timer && matches.missed == 0 && matches.last_due.is_none() && !refresh {
            return;
        }
        self.info.search.missed_since_processed += matches.missed;
        self.info.missed_catchup_window += self.info.search.missed_since_processed;
        self.info.buffer_dropped += matches.dropped;
        // A miss leaves the preview in place, but the next walk must not
        // find it again.
        if matches.missed > 0 {
            self.info.search.last_tick = Some(now);
        }
        if let Some(last) = matches.last_due {
            // Newer time zone data can put a time into the past that hasn't run.
            self.info.last_processed = self.info.last_processed.max(last);
            self.info.search.missed_since_processed = 0;
            self.info.search.preview_prefix.clear();
        } else {
            let missed = matches.missed_prefix.drain(..);
            self.info.search.preview_prefix.extend(missed);
        }
    }

    /// Where a walk of the time up to `now` continues from, or `None` when
    /// the schedule needs no walk.
    ///
    /// Everything that places it is part of the schedule. A node has no
    /// position of its own, so one that has just claimed a schedule nobody
    /// drove for an hour leaves no time out and takes none twice.
    fn span(&self, now: OffsetDateTime, wake: Wake) -> Option<Span> {
        // The store's clock may have been set back since the update.
        if self.info.update_time.is_some_and(|update| now < update) {
            return None;
        }
        let start = self.walk_start();
        // A skipped range still needs the next wakeup. v1.32.0 asks
        // from its end but usually reuses a cache whose exclusion count
        // began earlier (service/worker/scheduler/workflow.go:548-596,
        // 599-662, 698-705 @ v1.32.0). Keep a pending wakeup or a walk
        // already in progress across passes.
        let skip = self.skips_actions();
        let jitter = self.spec.jitter.is_some_and(|d| d.is_positive());
        let plain = self.spec.exclude_calendars.is_empty() && !jitter;
        if skip && plain && self.info.search.wakeup == Wakeup::Unsearched {
            return None;
        }
        let begin = |from| Span {
            from,
            after: from,
            excluded: 0,
            cached: None,
        };
        Some(match self.info.search.wakeup {
            Wakeup::Exhausted | Wakeup::LimitExceeded => return None,
            Wakeup::At(time) if time.scheduled > now => return None,
            // The store's clock may have been set back. Rewinding the search
            // would count the same excluded seconds twice.
            Wakeup::Ahead { through, .. } if through > now => return None,
            // Signals skip to now. Only a timer needs the skipped
            // times for a sleeping preview. A pending jitter or a partial
            // exclusion count still needs its original starting point
            // (service/worker/scheduler/workflow.go:698-705,801-804 @ v1.32.0).
            Wakeup::At(_) | Wakeup::Unsearched if skip && wake != Wake::Timer && !jitter => {
                begin(now)
            }
            Wakeup::At(time) => Span {
                cached: Some(time),
                ..begin(time.scheduled)
            },
            Wakeup::Unsearched => begin(start),
            Wakeup::Ahead {
                from,
                through,
                excluded,
            } => Span {
                from,
                after: through,
                excluded,
                cached: None,
            },
        })
    }

    /// The last instant whose candidates have all been looked at.
    fn walked_to(&self) -> OffsetDateTime {
        let walked = self.info.search.last_tick.unwrap_or(self.info.create_time);
        walked.max(self.info.last_processed)
    }

    /// The last instant before the times of this definition.
    fn before_definition(&self) -> OffsetDateTime {
        // A replacement already recovered any earlier nominal time
        // still pending. Equality with the update is due too
        // (service/worker/scheduler/workflow.go:715-719 @ v1.32.0).
        match self.info.update_time {
            None => self.info.create_time,
            // If the old spec fired exactly at the update, a new jitter
            // must not turn that same nominal second into a second start.
            Some(update) if self.info.last_processed >= update => update,
            Some(update) => update.saturating_sub(Duration::NANOSECOND),
        }
    }

    /// Where a walk begins that no earlier one has left anything to.
    fn walk_start(&self) -> OffsetDateTime {
        self.walked_to().max(self.before_definition())
    }

    /// Whether the walk up to `now` is too long for an async worker. A node
    /// that keeps up walks a second or two.
    fn long_gap(&self, now: OffsetDateTime, wake: Wake) -> bool {
        self.span(now, wake)
            .is_some_and(|span| now - span.after > LONG_GAP)
    }

    /// Walk the time up to `now`. The answer holds at most the times the
    /// buffer has room for and counts the others.
    fn window(&self, now: OffsetDateTime, wake: Wake) -> (Wakeup, Matches) {
        let Some(span) = self.span(now, wake) else {
            return (self.info.search.wakeup, Matches::default());
        };
        let Some(first) = span.after.checked_add(Duration::nanoseconds(1)) else {
            return (Wakeup::Exhausted, Matches::default());
        };
        let skip = self.skips_actions();
        let after = self.info.last_processed;
        let turns = self.info.search.turns();
        // Skipped times can only fill the remaining describe preview.
        // Signals advance the cursor across the whole range
        // (service/worker/scheduler/workflow.go:206-209,698-705,1107-1155 @ v1.32.0).
        let keep = if skip {
            let room = if wake == Wake::Timer {
                self.preview_room()
            } else {
                0
            };
            Keep::Preview { after, room }
        } else {
            let waiting = self.info.buffered_actions.len() + self.info.due_before_change.len();
            Keep::Due {
                // After a change of the time zone data, a time from before the last processed
                // one can still be due. The turns tell which.
                after: if turns.is_empty() {
                    after
                } else {
                    self.info.create_time
                },
                since: now.saturating_sub(self.policies.catchup_window),
                room: pass::BUFFER_LIMIT.saturating_sub(waiting),
                preview: self.preview_room(),
            }
        };
        // This examines at most one candidate per second of the window.
        // Even a full preview needs the next jittered wakeup and exclusion
        // count. What lies past the window is left to look_ahead.
        let matches = search::search_window(
            &self.spec,
            (first, now),
            &self.jitter_seed(),
            Limits::current(),
            Run {
                excluded: span.excluded,
                cached: span.cached,
                keep,
                turns,
                ..Run::WHOLE
            },
        );
        // The cache compares jittered times (service/worker/scheduler/workflow.go:
        // 578-591, 698-711 @ v1.32.0). Even if an earlier action passed while
        // paused or out of actions, restarting at now would lose a later
        // action whose nominal time passed but whose jittered time is ahead.
        let wakeup = if let Some(next) = matches.next {
            Wakeup::At(next)
        } else if matches.exceeded {
            Wakeup::LimitExceeded
        } else if self.spec.exclude_calendars.is_empty() {
            // Without exclusions the walk stops at now, and no count carries
            // on from there. Only a jittered time can be known already.
            Wakeup::Unsearched
        } else if skip && matches.first_nominal.is_some() {
            // Any match resets the search to the end of the skipped range,
            // including a match that had no room in the preview.
            Wakeup::Ahead {
                from: now,
                through: now,
                excluded: 0,
            }
        } else if matches.unfinished {
            Wakeup::Ahead {
                from: matches.last_found.unwrap_or(span.from),
                through: now,
                excluded: matches.excluded,
            }
        } else {
            Wakeup::Exhausted
        };
        (wakeup, matches)
    }
}

#[derive(Debug)]
struct CompletedWorkflowObservation {
    workflow_id: WorkflowId,
    /// The run the schedule started, which its recent action names, even when
    /// the chain closed on a later run.
    run_id: RunId,
    status: ExecutionStatus,
    result: Option<Payloads>,
    failure: Option<Payload>,
}

fn apply_completed_workflows(
    entry: &mut ScheduleEntry,
    completed: &[CompletedWorkflowObservation],
) {
    for observation in completed {
        if let Some(action) = entry.info.recent_actions.iter_mut().find(|action| {
            action
                .start_workflow_result
                .as_ref()
                .is_some_and(|workflow| workflow.run_id == observation.run_id)
        }) {
            action.start_workflow_status = workflow_execution_status(observation.status);
        }

        // Temporal retains the last successful result across a later failure,
        // while a success clears the carried failure
        // (`service/worker/scheduler/workflow.go:897-914 @ v1.31.0`).
        if let Some(result) = &observation.result {
            entry.last_completion_result = Some(result.clone());
            entry.continued_failure = None;
        } else if let Some(failure) = &observation.failure {
            entry.continued_failure = Some(failure.clone());
        }
    }
}

// The watcher observes just the first incumbent while a start waits.
// A refresh checks the whole set before overlap selection. Both update
// the pass's private copy so completion results and any pause become
// visible with the decision that used them
// (service/worker/scheduler/workflow.go:879-938,1384-1399,1447-1458,1602-1616 @ v1.32.0).
async fn refresh_schedule<R: RunRepository + 'static>(
    runtime: &TokeiraRuntime<R>,
    entry: &mut ScheduleEntry,
    watcher_only: bool,
) -> bool {
    let mut completed = Vec::new();
    let mut finished = Vec::new();
    let runs = &entry.info.running_workflows;
    let count = if watcher_only { 1 } else { runs.len() };
    for workflow in runs.iter().take(count) {
        match load_chain_latest_run(runtime, workflow).await {
            Err(_) => continue,
            Ok(Some(state)) if state.status.is_open() => continue,
            Ok(Some(state)) => completed.push(CompletedWorkflowObservation {
                workflow_id: workflow.workflow_id.clone(),
                run_id: workflow.run_id,
                status: state.status,
                result: state.close_result,
                failure: state.close_failure,
            }),
            Ok(None) => {}
        }
        finished.push(workflow.clone());
    }
    if finished.is_empty() {
        return false;
    }
    entry
        .info
        .running_workflows
        .retain(|workflow| !finished.contains(workflow));
    apply_completed_workflows(entry, &completed);
    if entry.policies.pause_on_failure
        && !entry.state.paused
        && let Some(note) = completed.iter().find_map(pause_on_failure_note)
    {
        entry.state.paused = true;
        entry.state.notes = note;
        entry.conflict_token = increment_token(&entry.conflict_token);
    }
    true
}

// Prefer the current execution even if the first run has aged out. After
// ID reuse, follow just the original chain's close events. A lookup error
// or a reserved successor is not evidence of completion
// (service/worker/scheduler/activities.go:123-151,176-203,216-228,314-365
// and service/history/api/consistency_checker.go:257-272 @ v1.32.0).
async fn load_chain_latest_run<R: RunRepository + 'static>(
    runtime: &TokeiraRuntime<R>,
    workflow: &WorkflowExecution,
) -> anyhow::Result<Option<tokeira_kernel::WorkflowState>> {
    #[cfg(test)]
    {
        search::probe::RUN_READS.set(search::probe::RUN_READS.get() + 1);
        anyhow::ensure!(
            !search::probe::FAIL_RUN_READ.replace(false),
            "injected chain read failure"
        );
    }
    let repo = runtime.repo();
    let mut target = ExecutionRef {
        namespace_id: workflow.namespace_id,
        workflow_id: workflow.workflow_id.clone(),
        run_id: None,
    };
    // Each read has its own limit, because a chain can have any number of runs.
    loop {
        let found = answer(crate::resolve_published_run(repo.as_ref(), &target)).await?;
        let Some(key) = found else {
            return Ok(None);
        };
        let LoadedRun::Existing(state) = answer(repo.load_run(key)).await? else {
            return Ok(None);
        };
        if chain_root(&state) != workflow.run_id {
            anyhow::ensure!(target.run_id.is_none(), "scheduled workflow chain mismatch");
            target.run_id = Some(workflow.run_id);
            continue;
        }
        if state.status.is_open() {
            return Ok(Some(state));
        }
        if target.run_id.is_none() {
            // A continuation can commit between resolving the key and
            // reading it. Confirm closure against the current pointer.
            let now = answer(crate::resolve_published_run(repo.as_ref(), &target)).await?;
            if now == Some(key) {
                return Ok(Some(state));
            }
        }
        // Each committed link advances to a distinct successor. Reuse
        // fixes the length of this historical chain. Never scan a run's
        // payload history during the walk.
        let close = answer(repo.read_history(key, state.last_event_id - 1, 1)).await?;
        let next = match close.first().map(|event| &event.kind) {
            Some(HistoryEventKind::WorkflowExecutionContinuedAsNew { new_run_id, .. }) => {
                Some(*new_run_id)
            }
            Some(
                HistoryEventKind::WorkflowExecutionCompleted {
                    new_execution_run_id,
                    ..
                }
                | HistoryEventKind::WorkflowExecutionFailed {
                    new_execution_run_id,
                    ..
                }
                | HistoryEventKind::WorkflowExecutionTimedOut {
                    new_execution_run_id,
                    ..
                },
            ) => *new_execution_run_id,
            _ => None,
        };
        let Some(next) = next else {
            return Ok(Some(state));
        };
        target.run_id = Some(next);
    }
}

/// The first run of the chain `state` belongs to.
///
/// A continued-as-new run carries the chain's first run as
/// `first_execution_run_id`. A reset run replays its base run's start, so it
/// carries the same first run when the base had one; a reset of a chain's first
/// run, whose start names no first run, carries the base as
/// `original_execution_run_id` instead (`runtime/reset.rs`).
fn chain_root(state: &tokeira_kernel::WorkflowState) -> RunId {
    state
        .first_execution_run_id
        .or(state.original_execution_run_id)
        .unwrap_or(state.run_id)
}

/// The note v1.32.0's workflow-backed scheduler writes when a run's close
/// pauses the schedule, or `None` for a close that does not pause it. Only a
/// failure or a timeout counts: a canceled or terminated run counts only when
/// `CanceledTerminatedCountAsFailures` is set, which defaults to false and
/// which Tokeira does not offer (`service/worker/scheduler/workflow.go:204,
/// 923-938 @ v1.32.0`).
///
/// The CHASM scheduler pauses on the same statuses but writes
/// `"paused, workflow failed: <workflow_id>"` or
/// `"paused, workflow timedout: <workflow_id>"`
/// (`chasm/lib/scheduler/scheduler.go:606-614, 667-676 @ v1.32.0`). Tokeira
/// follows the workflow-backed scheduler, which v1.32.0 uses by default.
fn pause_on_failure_note(observation: &CompletedWorkflowObservation) -> Option<String> {
    let workflow_id = &observation.workflow_id.0;
    match observation.status {
        ExecutionStatus::Failed => {
            let message = observation
                .failure
                .as_ref()
                .map(|failure| payload_to_failure(failure).message)
                .unwrap_or_default();
            Some(format!(
                "paused due to workflow failure: {workflow_id}: {message}"
            ))
        }
        ExecutionStatus::TimedOut => Some(format!("paused due to workflow timeout: {workflow_id}")),
        _ => None,
    }
}

fn workflow_execution_status(status: ExecutionStatus) -> WorkflowExecutionStatus {
    match status {
        ExecutionStatus::Running | ExecutionStatus::Paused => WorkflowExecutionStatus::Running,
        ExecutionStatus::Completed => WorkflowExecutionStatus::Completed,
        ExecutionStatus::Failed => WorkflowExecutionStatus::Failed,
        ExecutionStatus::Cancelled => WorkflowExecutionStatus::Cancelled,
        ExecutionStatus::Terminated => WorkflowExecutionStatus::Terminated,
        ExecutionStatus::ContinuedAsNew => WorkflowExecutionStatus::ContinuedAsNew,
        ExecutionStatus::TimedOut => WorkflowExecutionStatus::TimedOut,
    }
}

/// A conflict token is a counter that only grows, as a big-endian number.
fn encode_token(value: u64) -> Vec<u8> {
    value.to_be_bytes().to_vec()
}

/// A conflict token as v1.32.0 reads it: the big-endian number in its first
/// 8 bytes, or 0 when it is shorter (`service/frontend/workflow_handler.go:4736-4738
/// @ v1.32.0`).
fn token_number(token: &[u8]) -> u64 {
    token
        .get(..8)
        .and_then(|bytes| <[u8; 8]>::try_from(bytes).ok())
        .map_or(0, u64::from_be_bytes)
}

fn increment_token(token: &[u8]) -> Vec<u8> {
    encode_token(token_number(token).saturating_add(1))
}

#[cfg(test)]
mod tests {
    mod clock_changes;
    mod executor;
    mod fixture;
    mod idle_checks;
    mod in_flight;
    mod look_ahead;
    #[cfg(feature = "test-support")]
    mod nodes;
    mod rare_calendars;
    mod search_limit;

    use std::{collections::HashMap, time::Duration as StdDuration};

    use proptest::prelude::*;
    use time::Month;
    use tokeira_storage::{InMemoryStore, RunRepository};
    use tokeira_types::{IdentitySource, RequestContext, RequestId, SearchAttrValue};
    use tokio_util::sync::CancellationToken;

    use super::{pass::NextWake, *};
    use crate::TokeiraRuntime;
    use fixture::{
        Accepted, ActionOrigin, ScheduleKey, ScheduleStore, evaluate_all_schedules, finish,
        handle_due_action, reconcile_running_workflows, run_schedule_engine, tick_and_settle,
        trigger_schedule_action,
    };

    /// Watches the searches on the blocking pool: counts the next-time searches
    /// they make, which the thread-local probe of the test's own thread cannot see,
    /// and, once closed, holds each one before it searches until the test
    /// opens it again.
    #[derive(Debug, Default)]
    pub(super) struct SearchGate {
        state: std::sync::Mutex<GateState>,
        changed: std::sync::Condvar,
        searches: std::sync::atomic::AtomicU64,
        // Metrics recorders are local to a thread; a background search
        // records into the test's when one is set.
        recorder: std::sync::Mutex<Option<Arc<metrics_util::debugging::DebuggingRecorder>>>,
    }

    #[derive(Debug, Default)]
    struct GateState {
        closed: bool,
        arrived: usize,
        passed: usize,
    }

    impl SearchGate {
        pub(super) fn closed() -> Self {
            let probe = Self::default();
            probe.state.lock().expect("gate lock").closed = true;
            probe
        }

        /// Run a background search, after the gate opens. The wait is
        /// bounded so that a search made on the tick fails its test rather
        /// than hanging it; a search on the blocking pool never reaches the
        /// bound, since the test opens the gate.
        pub(super) fn observe<T>(&self, search: impl FnOnce() -> T) -> T {
            let mut state = self.state.lock().expect("gate lock");
            state.arrived += 1;
            self.changed.notify_all();
            let (mut state, _) = self
                .changed
                .wait_timeout_while(state, std::time::Duration::from_secs(60), |state| {
                    state.closed
                })
                .expect("gate lock");
            state.passed += 1;
            self.changed.notify_all();
            drop(state);
            let before = search::probe::NEXT_TIME_SEARCHES.get();
            let recorder = self.recorder.lock().expect("recorder lock").clone();
            let found = match recorder {
                Some(recorder) => metrics::with_local_recorder(&*recorder, search),
                None => search(),
            };
            self.searches.fetch_add(
                search::probe::NEXT_TIME_SEARCHES.get() - before,
                std::sync::atomic::Ordering::SeqCst,
            );
            found
        }

        pub(super) fn open(&self) {
            self.state.lock().expect("gate lock").closed = false;
            self.changed.notify_all();
        }

        pub(super) fn record_to(&self, recorder: Arc<metrics_util::debugging::DebuggingRecorder>) {
            *self.recorder.lock().expect("recorder lock") = Some(recorder);
        }

        /// Block until `count` background searches have reached the gate.
        pub(super) fn wait_for_arrivals(&self, count: usize) {
            let state = self.state.lock().expect("gate lock");
            let _state = self
                .changed
                .wait_while(state, |state| state.arrived < count)
                .expect("gate lock");
        }

        pub(super) fn counts(&self) -> (usize, usize) {
            let state = self.state.lock().expect("gate lock");
            (state.arrived, state.passed)
        }
    }

    fn make_runtime(store: Arc<InMemoryStore>) -> Arc<TokeiraRuntime<InMemoryStore>> {
        Arc::new(TokeiraRuntime::new(
            store,
            1,
            crate::LaneConfig::default(),
            crate::TimerScannerConfig::default(),
            crate::WorkflowTimeoutScannerConfig::default(),
        ))
    }

    #[derive(Debug)]
    struct FixedClock(OffsetDateTime);

    impl tokeira_clock::Clock for FixedClock {
        fn now(&self) -> OffsetDateTime {
            self.0
        }
    }

    fn clocked_runtime(clock: Arc<dyn tokeira_clock::Clock>) -> Arc<TokeiraRuntime<InMemoryStore>> {
        let repo = InMemoryStore::default().with_clock(clock.clone());
        runtime_over(Arc::new(repo), clock)
    }

    fn runtime_over<R: RunRepository + 'static>(
        repo: Arc<R>,
        clock: Arc<dyn tokeira_clock::Clock>,
    ) -> Arc<TokeiraRuntime<R>> {
        Arc::new(TokeiraRuntime::new_with_nexus_and_shards_and_endpoint(
            repo,
            1,
            crate::LaneConfig::default(),
            crate::TimerScannerConfig::default(),
            crate::WorkflowTimeoutScannerConfig::default(),
            crate::ActivityTimeoutScannerConfig::default(),
            crate::NexusTimeoutScannerConfig::default(),
            crate::NexusEndpointRegistry::default(),
            Arc::new(crate::NoopNexusHttpClient),
            crate::NexusCompletionDeps::default(),
            1,
            "owner".into(),
            "node".into(),
            true,
            None,
            clock,
        ))
    }

    async fn shutdown<R: RunRepository + 'static>(runtime: &mut TokeiraRuntime<R>) {
        let _ = runtime.shutdown_timer_scanner().await;
        let _ = runtime.shutdown_workflow_timeout_scanner().await;
        let _ = runtime.shutdown_wft_timeout_scanner().await;
        let _ = runtime.shutdown_activity_timeout_scanner().await;
        let _ = runtime.shutdown_nexus_timeout_scanner().await;
        let _ = runtime.shutdown_control_loop().await;
    }

    fn unjittered(time: OffsetDateTime) -> Occurrence {
        Occurrence {
            nominal: time,
            scheduled: time,
        }
    }

    fn sample_entry(id: &str) -> ScheduleEntry {
        let now = OffsetDateTime::UNIX_EPOCH;
        ScheduleEntry {
            schedule_id: ScheduleId(id.to_string()),
            namespace_id: NamespaceId::new(),
            namespace: "default".into(),
            spec: ScheduleSpec {
                intervals: vec![IntervalSpec {
                    interval: Duration::seconds(60),
                    phase: None,
                }],
                ..Default::default()
            },
            action: ScheduleAction {
                start_workflow: StartWorkflowAction {
                    workflow_id: WorkflowId("wf".to_string()),
                    workflow_type: WorkflowType("type".to_string()),
                    task_queue: TaskQueueName("q".to_string()),
                    input: Payloads::default(),
                    header: None,
                    workflow_execution_timeout: None,
                    workflow_run_timeout: None,
                    workflow_task_timeout: None,
                    retry_policy: None,
                    memo: Memo::default(),
                    search_attributes: SearchAttributes::default(),
                    search_attribute_clears: Default::default(),
                    user_metadata: None,
                    priority: None,
                },
            },
            policies: SchedulePolicies::default(),
            state: ScheduleState::default(),
            info: ScheduleInfo::new(now),
            memo: Memo::default(),
            search_attributes: SearchAttributes::default(),
            last_completion_result: None,
            continued_failure: None,
            conflict_token: Vec::new(),
        }
    }

    #[test]
    fn create_initializes_info() {
        let store = ScheduleStore::new();
        let entry = sample_entry("created");
        let create_time = entry.info.create_time;
        let token = store.create(entry.clone()).expect("create");

        let stored = store
            .describe(entry.namespace_id, &entry.schedule_id)
            .expect("describe");
        assert_eq!(token, encode_token(1));
        assert_eq!(stored.info.create_time, create_time);
        assert_eq!(stored.info.update_time, None);
        assert_eq!(stored.info.action_count, 0);
        assert_eq!(stored.info.missed_catchup_window, 0);
        assert_eq!(stored.info.overlap_skipped, 0);
        assert_eq!(stored.info.buffer_size, 0);
        assert!(stored.info.running_workflows.is_empty());
        assert!(stored.info.recent_actions.is_empty());
    }

    #[test]
    fn completed_runs_update_status_and_carry_inputs() {
        let mut entry = sample_entry("completed-carry");
        let first_run = RunId::new();
        let second_run = RunId::new();
        for run_id in [first_run, second_run] {
            entry.info.recent_actions.push(ScheduleActionResult {
                schedule_time: OffsetDateTime::UNIX_EPOCH,
                actual_time: OffsetDateTime::UNIX_EPOCH,
                start_workflow_result: Some(WorkflowExecution {
                    namespace_id: entry.namespace_id,
                    workflow_id: WorkflowId(format!("wf-{}", run_id.0)),
                    run_id,
                    run_key: RunKey::new(),
                }),
                start_workflow_status: WorkflowExecutionStatus::Running,
            });
        }

        let successful_result = Payloads(vec![Payload::new("success")]);
        apply_completed_workflows(
            &mut entry,
            &[CompletedWorkflowObservation {
                workflow_id: WorkflowId("wf".to_string()),
                run_id: first_run,
                status: ExecutionStatus::Completed,
                result: Some(successful_result.clone()),
                failure: None,
            }],
        );
        let failure = Payload::new("failure");
        apply_completed_workflows(
            &mut entry,
            &[CompletedWorkflowObservation {
                workflow_id: WorkflowId("wf".to_string()),
                run_id: second_run,
                status: ExecutionStatus::Failed,
                result: None,
                failure: Some(failure.clone()),
            }],
        );

        assert_eq!(
            entry.info.recent_actions[0].start_workflow_status,
            WorkflowExecutionStatus::Completed
        );
        assert_eq!(
            entry.info.recent_actions[1].start_workflow_status,
            WorkflowExecutionStatus::Failed
        );
        assert_eq!(entry.last_completion_result, Some(successful_result));
        assert_eq!(entry.continued_failure, Some(failure));
    }

    #[test]
    fn scheduled_workflow_attributes_override_authored_linkage() {
        let nominal_time = OffsetDateTime::UNIX_EPOCH + Duration::seconds(5);
        let mut authored = SearchAttributes::default();
        authored.0.insert(
            "TemporalScheduledById".to_string(),
            SearchAttrValue::Keyword("forged".to_string()),
        );

        let result = scheduled_workflow_search_attributes(
            &authored,
            &ScheduleId("real-schedule".to_string()),
            nominal_time,
        );

        assert_eq!(
            result.0.get("TemporalScheduledById"),
            Some(&SearchAttrValue::Keyword("real-schedule".to_string()))
        );
        assert_eq!(
            result.0.get("TemporalScheduledStartTime"),
            Some(&SearchAttrValue::Datetime(nominal_time))
        );
    }

    #[test]
    fn schedule_list_and_count_distinguish_empty_keywords_from_null() {
        let store = ScheduleStore::new();
        let namespace = NamespaceId::new();
        for (id, items) in [
            ("empty", Some(vec![])),
            ("missing", None),
            ("tags", Some(vec!["a".into(), "b".into(), "b".into()])),
        ] {
            let mut entry = sample_entry(id);
            entry.namespace_id = namespace;
            if let Some(items) = items {
                entry
                    .search_attributes
                    .0
                    .insert("Tags".into(), SearchAttrValue::KeywordList(items));
            }
            store.create(entry).unwrap();
        }
        for (query, expected) in [
            ("Tags = 'b'", vec!["tags"]),
            ("Tags != 'a'", vec!["empty"]),
            ("Tags IN ('x', 'a')", vec!["tags"]),
            ("Tags NOT IN ('x', 'b')", vec!["empty"]),
            ("Tags NOT IN ('A', 'a,b')", vec!["empty", "tags"]),
            ("NOT (Tags != 'b')", vec!["tags"]),
            ("Tags IS NULL", vec!["missing"]),
            ("Tags IS NOT NULL", vec!["empty", "tags"]),
        ] {
            let (page, _) = store.list(namespace, 10, &[], Some(query)).unwrap();
            assert_eq!(
                page.iter()
                    .map(|entry| entry.schedule_id.0.as_str())
                    .collect::<Vec<_>>(),
                expected,
                "{query}"
            );
            assert_eq!(
                store.count_schedules(&namespace, Some(query)).unwrap(),
                expected.len() as u64,
                "{query}"
            );
        }
    }

    #[test]
    fn list_filters_before_pagination_and_prefers_custom_schedule_id() {
        let store = ScheduleStore::new();
        let system = sample_entry("system-id");
        let namespace_id = system.namespace_id;
        store.create(system).expect("create system schedule");

        let mut custom = sample_entry("different-system-id");
        custom.namespace_id = namespace_id;
        custom.search_attributes.0.insert(
            "ScheduleId".to_owned(),
            SearchAttrValue::Keyword("custom-value".to_owned()),
        );
        store.create(custom).expect("create custom schedule");

        let (system_matches, _) = store
            .list(namespace_id, 1, &[], Some("ScheduleId = 'system-id'"))
            .expect("system query");
        assert_eq!(system_matches[0].schedule_id.0, "system-id");

        let (custom_matches, next_page_token) = store
            .list(
                namespace_id,
                1,
                &[],
                Some("ScheduleId IN ('custom-value', 'other')"),
            )
            .expect("custom query");
        assert_eq!(custom_matches[0].schedule_id.0, "different-system-id");
        assert!(next_page_token.is_none());
    }

    // v1.32.0's default scheduler raises every set window under 10 s, zero
    // and negative ones included, and gives only an unset one the default
    // (service/worker/scheduler/workflow.go:1333-1342 @ v1.32.0).
    #[test]
    fn a_set_catchup_window_under_ten_seconds_rises_to_ten_seconds() {
        for (requested, expected) in [
            (None, Duration::days(365)),
            (Some(Duration::ZERO), Duration::seconds(10)),
            (Some(Duration::seconds(-1)), Duration::seconds(10)),
            (Some(Duration::seconds(5)), Duration::seconds(10)),
            (Some(Duration::seconds(10)), Duration::seconds(10)),
            (Some(Duration::hours(1)), Duration::hours(1)),
        ] {
            assert_eq!(resolve_catchup_window(requested), expected, "{requested:?}");
        }
    }

    #[test]
    fn create_default_state() {
        let entry = sample_entry("defaults");

        assert!(!entry.state.paused);
        assert!(!entry.state.limited_actions);
        assert_eq!(entry.state.remaining_actions, 0);
        assert_eq!(entry.policies.overlap_policy, OverlapPolicy::Skip);
        assert_eq!(entry.policies.catchup_window, Duration::days(365));
        assert!(!entry.policies.pause_on_failure);
    }

    #[test]
    fn update_sets_update_time() {
        let store = ScheduleStore::new();
        let entry = sample_entry("updated-at");
        let namespace_id = entry.namespace_id;
        let schedule_id = entry.schedule_id.clone();
        let token = store.create(entry).expect("create");
        let updated_at = OffsetDateTime::UNIX_EPOCH + Duration::seconds(42);

        let updated = store
            .update(namespace_id, &schedule_id, &token, |entry| {
                entry.info.update_time = Some(updated_at);
            })
            .expect("update");

        assert_eq!(updated.info.update_time, Some(updated_at));
    }

    #[test]
    fn describe_includes_future_times() {
        let mut entry = sample_entry("future");
        entry.info.future_action_times = compute_next_times(
            &entry.spec,
            OffsetDateTime::UNIX_EPOCH,
            10,
            &entry.schedule_id,
        );

        assert_eq!(entry.info.future_action_times.len(), 10);
        assert!(
            entry
                .info
                .future_action_times
                .windows(2)
                .all(|pair| pair[0] <= pair[1])
        );
    }

    #[test]
    fn schedule_store_tokens_are_monotonic() {
        let store = ScheduleStore::new();
        let mut entry = sample_entry("s1");
        let namespace_id = entry.namespace_id;
        let schedule_id = entry.schedule_id.clone();
        let first = store.create(entry.clone()).expect("create");
        entry.state.paused = true;
        let second = store
            .update(namespace_id, &schedule_id, &first, |stored| {
                stored.state.paused = true;
            })
            .expect("update")
            .conflict_token;
        assert!(second > first);
        assert_eq!(
            store
                .update(namespace_id, &schedule_id, &first, |_| {})
                .unwrap_err(),
            ScheduleError::StaleConflictToken
        );
    }

    #[test]
    fn matching_times_empty_for_inverted_range() {
        let spec = ScheduleSpec {
            intervals: vec![IntervalSpec {
                interval: Duration::seconds(10),
                phase: None,
            }],
            ..Default::default()
        };

        let times = compute_matching_times(
            &spec,
            OffsetDateTime::UNIX_EPOCH + Duration::seconds(20),
            OffsetDateTime::UNIX_EPOCH + Duration::seconds(10),
            &ScheduleId("inverted".to_string()),
        );

        assert!(times.is_empty());
    }

    #[test]
    fn client_cron_initial_backoff_targets_next_matching_minute() {
        let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
        let every_minute = cron_initial_backoff("* * * * *", now).unwrap();
        assert_eq!(
            now + every_minute,
            OffsetDateTime::from_unix_timestamp(1_700_000_040).unwrap()
        );

        let hourly = cron_initial_backoff("@hourly", now).unwrap();
        assert_eq!(
            now + hourly,
            OffsetDateTime::from_unix_timestamp(1_700_002_800).unwrap()
        );

        assert_eq!(
            cron_initial_backoff("@every 5s", now).unwrap(),
            Duration::seconds(5)
        );
        assert_eq!(
            cron_initial_backoff("@every 1h30m", now).unwrap(),
            Duration::minutes(90)
        );
    }

    #[test]
    fn cron_backoff_anchors_on_scheduled_time_after_a_long_run() {
        // v1.31.0 `GetBackoffForNextSchedule` anchors on the closing run's scheduled
        // time and advances the schedule past `now`, so a run that outlived one or
        // more intervals continues on the schedule's phase rather than `now + interval`.
        // A minute-aligned scheduled instant, so calendar-cron boundaries fall on
        // whole minutes from it.
        let scheduled = OffsetDateTime::from_unix_timestamp(1_700_000_040).unwrap();
        // A run that closed 5s after it was scheduled (a cron run that hit a 5s run
        // timeout) targets the next `@every 3s` boundary — +6 — giving a 1s backoff.
        assert_eq!(
            cron_backoff_for_next_schedule(
                "@every 3s",
                scheduled,
                scheduled + Duration::seconds(5),
            )
            .unwrap(),
            Duration::seconds(1)
        );
        // A run that closed promptly still targets the next boundary — +3 — with the
        // remaining sub-interval rounded UP to a whole second.
        assert_eq!(
            cron_backoff_for_next_schedule(
                "@every 3s",
                scheduled,
                scheduled + Duration::milliseconds(400),
            )
            .unwrap(),
            Duration::seconds(3)
        );
        // Calendar crons anchor the same way: a run scheduled on a minute boundary
        // that ran 90s lands on the boundary two minutes on (+120), a 30s backoff.
        assert_eq!(
            cron_backoff_for_next_schedule(
                "* * * * *",
                scheduled,
                scheduled + Duration::seconds(90),
            )
            .unwrap(),
            Duration::seconds(30)
        );
    }

    #[test]
    fn client_cron_initial_backoff_rejects_invalid_or_unsatisfiable_specs() {
        assert!(matches!(
            cron_initial_backoff("invalid-cron-spec", OffsetDateTime::UNIX_EPOCH),
            Err(ScheduleError::InvalidArgument(_))
        ));
        assert!(matches!(
            cron_initial_backoff("0 0 31 2 *", OffsetDateTime::UNIX_EPOCH),
            Err(ScheduleError::InvalidArgument(_))
        ));
    }

    #[test]
    fn client_cron_initial_backoff_accepts_midnight_alias() {
        // robfig's `ParseStandard` treats `@midnight` as an alias of `@daily`
        // (`common/backoff/cron.go:14 @ v1.31.0` -> `cron.ParseStandard`), so the
        // two must validate and resolve to the same first-WFT backoff.
        let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
        let midnight = cron_initial_backoff("@midnight", now).unwrap();
        let daily = cron_initial_backoff("@daily", now).unwrap();
        assert_eq!(midnight, daily);
    }

    #[test]
    fn timezone_calendar_matching() {
        let spec = ScheduleSpec {
            structured_calendars: vec![StructuredCalendarSpec {
                second: vec![Range {
                    start: 0,
                    end: 0,
                    step: 1,
                }],
                minute: vec![Range {
                    start: 0,
                    end: 0,
                    step: 1,
                }],
                hour: vec![Range {
                    start: 9,
                    end: 9,
                    step: 1,
                }],
                day_of_month: vec![Range {
                    start: 1,
                    end: 31,
                    step: 1,
                }],
                month: vec![Range {
                    start: 1,
                    end: 1,
                    step: 1,
                }],
                year: vec![Range {
                    start: 2026,
                    end: 2026,
                    step: 1,
                }],
                day_of_week: vec![Range {
                    start: 0,
                    end: 6,
                    step: 1,
                }],
                comment: "ny business hour".to_string(),
            }],
            timezone_name: "America/New_York".to_string(),
            ..Default::default()
        };
        let start = OffsetDateTime::from_unix_timestamp(1_767_275_940).unwrap();
        let end = OffsetDateTime::from_unix_timestamp(1_767_276_060).unwrap();

        let times = compute_matching_times(&spec, start, end, &ScheduleId("tz".to_string()));

        assert_eq!(
            times,
            vec![OffsetDateTime::from_unix_timestamp(1_767_276_000).unwrap()]
        );
    }

    #[test]
    fn interval_matching_is_sorted_and_bounded() {
        let spec = ScheduleSpec {
            intervals: vec![IntervalSpec {
                interval: Duration::seconds(10),
                phase: None,
            }],
            ..Default::default()
        };
        let start = OffsetDateTime::UNIX_EPOCH + Duration::seconds(5);
        let end = OffsetDateTime::UNIX_EPOCH + Duration::seconds(31);
        let times = compute_matching_times(&spec, start, end, &ScheduleId("s".to_string()));
        assert_eq!(
            times,
            vec![
                OffsetDateTime::UNIX_EPOCH + Duration::seconds(10),
                OffsetDateTime::UNIX_EPOCH + Duration::seconds(20),
                OffsetDateTime::UNIX_EPOCH + Duration::seconds(30),
            ]
        );
    }

    #[test]
    fn overlap_policy_buffers_one_at_most() {
        let running = vec![WorkflowExecution {
            namespace_id: NamespaceId::new(),
            workflow_id: WorkflowId("wf".to_string()),
            run_id: RunId::new(),
            run_key: RunKey::new(),
        }];
        assert_eq!(
            decide_overlap(OverlapPolicy::BufferOne, &running, 0),
            OverlapDecision::Buffer
        );
        assert_eq!(
            decide_overlap(OverlapPolicy::BufferOne, &running, 1),
            OverlapDecision::Skip
        );
    }

    #[tokio::test]
    async fn catchup_window_skips_old() {
        let store = ScheduleStore::new();
        let mut entry = sample_entry("catchup-old");
        entry.policies.catchup_window = Duration::seconds(5);
        let namespace_id = entry.namespace_id;
        let schedule_id = entry.schedule_id.clone();
        store.create(entry).expect("create");
        let runtime = make_runtime(Arc::new(InMemoryStore::default()));

        handle_due_action(
            &store,
            &runtime,
            namespace_id,
            &schedule_id,
            OffsetDateTime::UNIX_EPOCH,
            None,
            ActionOrigin::Spec,
            OffsetDateTime::UNIX_EPOCH + Duration::seconds(10),
        )
        .await;

        let stored = store
            .describe(namespace_id, &schedule_id)
            .expect("describe");
        assert_eq!(stored.info.missed_catchup_window, 1);
        assert_eq!(stored.info.action_count, 0);
        finish(&store, runtime).await;
    }

    #[tokio::test]
    async fn catchup_window_triggers_recent() {
        let store = ScheduleStore::new();
        let mut entry = sample_entry("catchup-recent");
        entry.policies.catchup_window = Duration::seconds(30);
        let namespace_id = entry.namespace_id;
        let schedule_id = entry.schedule_id.clone();
        store.create(entry).expect("create");
        let runtime = make_runtime(Arc::new(InMemoryStore::default()));

        handle_due_action(
            &store,
            &runtime,
            namespace_id,
            &schedule_id,
            OffsetDateTime::UNIX_EPOCH,
            None,
            ActionOrigin::Spec,
            OffsetDateTime::UNIX_EPOCH + Duration::seconds(10),
        )
        .await;

        let stored = store
            .describe(namespace_id, &schedule_id)
            .expect("describe");
        assert_eq!(stored.info.missed_catchup_window, 0);
        assert_eq!(stored.info.action_count, 1);
        finish(&store, runtime).await;
    }

    #[tokio::test]
    async fn regression_nonpositive_remaining_actions_block_scheduled_starts() {
        let store = ScheduleStore::new();
        let mut entry = sample_entry("limited");
        entry.state.limited_actions = true;
        entry.state.remaining_actions = 0;
        let namespace_id = entry.namespace_id;
        let schedule_id = entry.schedule_id.clone();
        store.create(entry).expect("create");
        let runtime = make_runtime(Arc::new(InMemoryStore::default()));

        for remaining in [0, -1] {
            store
                .update(namespace_id, &schedule_id, &[], |entry| {
                    entry.state.remaining_actions = remaining;
                })
                .expect("update");
            handle_due_action(
                &store,
                &runtime,
                namespace_id,
                &schedule_id,
                OffsetDateTime::UNIX_EPOCH,
                None,
                ActionOrigin::Spec,
                OffsetDateTime::UNIX_EPOCH,
            )
            .await;

            let stored = store
                .describe(namespace_id, &schedule_id)
                .expect("describe");
            assert_eq!(stored.info.action_count, 0);
            assert!(stored.info.running_workflows.is_empty());
            assert_eq!(stored.state.remaining_actions, remaining);
        }
        finish(&store, runtime).await;
    }

    // v1.32.0 reads a run it cannot find as status UNSPECIFIED, which is not a
    // failure: the run leaves the running set and the schedule stays unpaused
    // (`service/worker/scheduler/activities.go:134-138 @ v1.32.0`).
    #[tokio::test]
    async fn a_run_that_cannot_be_loaded_leaves_without_pausing() {
        let store = Arc::new(ScheduleStore::new());
        let mut entry = sample_entry("pause-on-failure");
        entry.policies.pause_on_failure = true;
        entry.info.running_workflows.push(WorkflowExecution {
            namespace_id: entry.namespace_id,
            workflow_id: WorkflowId("already-closed".to_string()),
            run_id: RunId::new(),
            run_key: RunKey::new(),
        });
        let namespace_id = entry.namespace_id;
        let schedule_id = entry.schedule_id.clone();
        store.create(entry).expect("create");
        let runtime = make_runtime(Arc::new(InMemoryStore::default()));

        reconcile_running_workflows(&store, &runtime).await;

        let stored = store
            .describe(namespace_id, &schedule_id)
            .expect("describe");
        assert!(!stored.state.paused);
        assert!(stored.state.notes.is_empty());
        assert!(stored.info.running_workflows.is_empty());
        finish(&store, runtime).await;
    }

    #[tokio::test]
    async fn an_action_leaves_the_update_time_alone() {
        let store = ScheduleStore::new();
        let entry = sample_entry("action-update-time");
        let namespace_id = entry.namespace_id;
        let schedule_id = entry.schedule_id.clone();
        store.create(entry).expect("create");
        let runtime = make_runtime(Arc::new(InMemoryStore::default()));
        let fire = |at: i64| {
            trigger_schedule_action(
                &store,
                &runtime,
                namespace_id,
                &schedule_id,
                OffsetDateTime::UNIX_EPOCH + Duration::seconds(at),
                true,
            )
        };

        fire(10).await.expect("trigger");
        let stored = store
            .describe(namespace_id, &schedule_id)
            .expect("describe");
        assert_eq!(stored.info.action_count, 1);
        assert_eq!(stored.info.update_time, None);

        let updated_at = OffsetDateTime::UNIX_EPOCH + Duration::seconds(20);
        store
            .update(
                namespace_id,
                &schedule_id,
                &stored.conflict_token,
                |entry| {
                    entry.info.update_time = Some(updated_at);
                },
            )
            .expect("update");
        fire(30).await.expect("trigger");
        let stored = store
            .describe(namespace_id, &schedule_id)
            .expect("describe");
        assert_eq!(stored.info.action_count, 2);
        assert_eq!(stored.info.update_time, Some(updated_at));
        finish(&store, runtime).await;
    }

    #[tokio::test]
    async fn engine_uses_start_workflow_path() {
        let store = ScheduleStore::new();
        let entry = sample_entry("engine-start");
        let namespace_id = entry.namespace_id;
        let schedule_id = entry.schedule_id.clone();
        store.create(entry).expect("create");
        let repo = Arc::new(InMemoryStore::default());
        let runtime = make_runtime(repo.clone());

        trigger_schedule_action(
            &store,
            &runtime,
            namespace_id,
            &schedule_id,
            OffsetDateTime::UNIX_EPOCH,
            false,
        )
        .await
        .expect("trigger");

        let stored = store
            .describe(namespace_id, &schedule_id)
            .expect("describe");
        assert_eq!(stored.info.action_count, 1);
        let workflow = stored
            .info
            .running_workflows
            .first()
            .expect("running workflow");
        let loaded = repo.load_run(workflow.run_key).await.expect("load run");
        assert!(matches!(loaded, LoadedRun::Existing(_)));
        finish(&store, runtime).await;
    }

    #[tokio::test]
    async fn delete_stops_engine_evaluation() {
        let store = Arc::new(ScheduleStore::new());
        let entry = sample_entry("deleted");
        let namespace_id = entry.namespace_id;
        let schedule_id = entry.schedule_id.clone();
        store.create(entry).expect("create");
        store.delete(namespace_id, &schedule_id).expect("delete");
        let runtime = make_runtime(Arc::new(InMemoryStore::default()));

        tick_and_settle(
            &store,
            &runtime,
            OffsetDateTime::UNIX_EPOCH,
            OffsetDateTime::UNIX_EPOCH + Duration::seconds(60),
        )
        .await;

        assert!(store.describe(namespace_id, &schedule_id).is_err());
        finish(&store, runtime).await;
    }

    #[tokio::test]
    async fn engine_never_fires_a_pre_creation_boundary() {
        let store = Arc::new(ScheduleStore::new());
        let mut entry = sample_entry("created-between-ticks");
        entry.spec.intervals[0].interval = Duration::seconds(5);
        entry.info.create_time = OffsetDateTime::UNIX_EPOCH + Duration::seconds(3);
        let namespace_id = entry.namespace_id;
        let schedule_id = entry.schedule_id.clone();
        store.create(entry).expect("create");
        let runtime = make_runtime(Arc::new(InMemoryStore::default()));

        tick_and_settle(
            &store,
            &runtime,
            OffsetDateTime::UNIX_EPOCH - Duration::seconds(1),
            OffsetDateTime::UNIX_EPOCH + Duration::seconds(4),
        )
        .await;

        let stored = store
            .describe(namespace_id, &schedule_id)
            .expect("describe");
        assert_eq!(stored.info.action_count, 0);
        finish(&store, runtime).await;
    }

    fn day(n: i64) -> OffsetDateTime {
        OffsetDateTime::UNIX_EPOCH + Duration::days(n)
    }

    /// An interval schedule whose spec ended at day 1, with its one action
    /// taken then.
    fn exhausted_entry(id: &str) -> ScheduleEntry {
        let mut entry = sample_entry(id);
        entry.spec.end_time = Some(day(1));
        entry.info.recent_actions.push(ScheduleActionResult {
            schedule_time: day(1),
            actual_time: day(1),
            start_workflow_result: None,
            start_workflow_status: WorkflowExecutionStatus::Completed,
        });
        entry
    }

    fn keys(entry: &ScheduleEntry) -> (NamespaceId, ScheduleId) {
        (entry.namespace_id, entry.schedule_id.clone())
    }

    #[tokio::test]
    async fn an_exhausted_schedule_expires_seven_days_after_its_last_action() {
        let store = ScheduleStore::new();
        let entry = exhausted_entry("exhausted");
        let (namespace_id, schedule_id) = keys(&entry);
        store.create(entry).expect("create");

        assert!(
            store
                .remove_expired(day(8) - Duration::seconds(1))
                .await
                .is_empty()
        );
        assert_eq!(
            store.remove_expired(day(8)).await,
            vec![(namespace_id, schedule_id.clone())]
        );

        let error = store
            .describe(namespace_id, &schedule_id)
            .expect_err("expired");
        assert_eq!(error, ScheduleError::NotFound);
        assert_eq!(error.to_string(), "schedule not found");
        let (listed, _) = store.list(namespace_id, 10, &[], None).expect("list");
        assert!(listed.is_empty());
        assert_eq!(
            store.count_schedules(&namespace_id, None).expect("count"),
            0
        );
        store
            .create(exhausted_entry("exhausted"))
            .expect("the ID is free again");
    }

    #[tokio::test]
    async fn used_up_limited_actions_expire_seven_days_after_the_last_action() {
        let store = ScheduleStore::new();
        let mut entry = sample_entry("limited-idle");
        entry.state.limited_actions = true;
        entry.state.remaining_actions = 0;
        entry.info.recent_actions.push(ScheduleActionResult {
            schedule_time: day(2),
            actual_time: day(2),
            start_workflow_result: None,
            start_workflow_status: WorkflowExecutionStatus::Completed,
        });
        let (namespace_id, schedule_id) = keys(&entry);
        store.create(entry).expect("create");

        assert!(
            store
                .remove_expired(day(9) - Duration::seconds(1))
                .await
                .is_empty()
        );
        assert_eq!(
            store.remove_expired(day(9)).await,
            vec![(namespace_id, schedule_id)]
        );
    }

    #[tokio::test]
    async fn a_schedule_that_can_still_fire_or_is_paused_never_expires() {
        let store = ScheduleStore::new();
        let open = sample_entry("open-interval");
        let mut paused = exhausted_entry("paused");
        paused.state.paused = true;
        store.create(open).expect("create");
        store.create(paused).expect("create");

        assert!(store.remove_expired(day(400)).await.is_empty());
        assert!(store.remove_expired(day(800)).await.is_empty());
    }

    #[tokio::test]
    async fn an_update_before_the_expiration_moves_it() {
        let store = ScheduleStore::new();
        let entry = exhausted_entry("updated");
        let (namespace_id, schedule_id) = keys(&entry);
        let token = store.create(entry).expect("create");
        store
            .update(namespace_id, &schedule_id, &token, |entry| {
                entry.info.update_time = Some(day(4));
            })
            .expect("update");

        assert!(store.remove_expired(day(8)).await.is_empty());
        assert!(
            store
                .remove_expired(day(11) - Duration::seconds(1))
                .await
                .is_empty()
        );
        assert_eq!(
            store.remove_expired(day(11)).await,
            vec![(namespace_id, schedule_id)]
        );
    }

    // The spec's example: a schedule whose only calendar date passed at 10:00
    // on 1 May is gone at 10:00 on 8 May.
    #[tokio::test]
    async fn a_passed_calendar_date_expires_seven_days_later() {
        let at = |month: Month, day: u8, hour: u8| {
            time::Date::from_calendar_date(2026, month, day)
                .expect("date")
                .with_hms(hour, 0, 0)
                .expect("time")
                .assume_utc()
        };
        let only = |value: i32| {
            vec![Range {
                start: value,
                end: value,
                step: 1,
            }]
        };
        let store = ScheduleStore::new();
        let mut entry = sample_entry("first-of-may");
        entry.spec = ScheduleSpec {
            structured_calendars: vec![StructuredCalendarSpec {
                second: only(0),
                minute: only(0),
                hour: only(10),
                day_of_month: only(1),
                month: only(5),
                year: only(2026),
                day_of_week: vec![Range {
                    start: 0,
                    end: 6,
                    step: 1,
                }],
                comment: String::new(),
            }],
            ..Default::default()
        };
        entry.info = ScheduleInfo::new(at(Month::April, 30, 9));
        entry.info.recent_actions.push(ScheduleActionResult {
            schedule_time: at(Month::May, 1, 10),
            actual_time: at(Month::May, 1, 10),
            start_workflow_result: None,
            start_workflow_status: WorkflowExecutionStatus::Completed,
        });
        let (namespace_id, schedule_id) = keys(&entry);
        store.create(entry).expect("create");

        assert!(
            store
                .remove_expired(at(Month::May, 8, 10) - Duration::seconds(1))
                .await
                .is_empty()
        );
        assert_eq!(
            store.remove_expired(at(Month::May, 8, 10)).await,
            vec![(namespace_id, schedule_id)]
        );
    }

    #[tokio::test]
    async fn a_backfilled_action_is_a_fresh_last_event() {
        let store = ScheduleStore::new();
        let entry = exhausted_entry("backfilled");
        let (namespace_id, schedule_id) = keys(&entry);
        store.create(entry).expect("create");
        let started_at = day(7);
        let runtime = clocked_runtime(Arc::new(FixedClock(started_at)));

        handle_due_action(
            &store,
            &runtime,
            namespace_id,
            &schedule_id,
            day(1) - Duration::minutes(1),
            Some(OverlapPolicy::AllowAll),
            ActionOrigin::Manual,
            day(6),
        )
        .await;

        let expiration = started_at + Duration::days(7);
        assert!(
            store
                .remove_expired(expiration - Duration::SECOND)
                .await
                .is_empty()
        );
        assert_eq!(
            store.remove_expired(expiration).await,
            vec![(namespace_id, schedule_id)]
        );
        finish(&store, runtime).await;
    }

    #[tokio::test]
    async fn the_engine_removes_a_loaded_schedule_on_its_first_tick_past_the_expiration() {
        let before = ScheduleStore::new();
        let entry = exhausted_entry("loaded");
        let (namespace_id, schedule_id) = keys(&entry);
        before.create(entry).expect("create");
        let after = Arc::new(ScheduleStore::new());
        for entry in before.all_schedules() {
            after.create(entry).expect("reload");
        }
        let runtime = make_runtime(Arc::new(InMemoryStore::default()));

        tick_and_settle(
            &after,
            &runtime,
            day(8) - Duration::seconds(2),
            day(8) - Duration::seconds(1),
        )
        .await;
        assert!(after.describe(namespace_id, &schedule_id).is_ok());
        tick_and_settle(&after, &runtime, day(8) - Duration::seconds(1), day(8)).await;
        assert_eq!(
            after.describe(namespace_id, &schedule_id),
            Err(ScheduleError::NotFound)
        );
        finish(&after, runtime).await;
    }

    // The texts of Go's `time.LoadLocation`, which v1.32.0 compiles a spec's
    // zone with (`service/worker/scheduler/spec.go:272-286 @ v1.32.0`).
    #[test]
    fn a_time_zone_is_checked_as_v1_32_0_loads_it() {
        for name in [
            "",
            "UTC",
            "Local",
            "Etc/UTC",
            "GMT",
            "EST5EDT",
            "Europe/London",
        ] {
            assert_eq!(check_schedule_time_zone(name), Ok(()), "{name}");
        }
        for (name, error) in [
            ("../etc/passwd", "time: invalid location name"),
            ("Europe/..", "time: invalid location name"),
            ("/etc/localtime", "time: invalid location name"),
            ("\\zone", "time: invalid location name"),
            ("Mars/Olympus", "unknown time zone Mars/Olympus"),
            ("a.b", "unknown time zone a.b"),
        ] {
            assert_eq!(
                check_schedule_time_zone(name),
                Err(error.to_owned()),
                "{name}"
            );
        }
    }

    // Zone data as Go 1.26.8's `time.LoadLocationFromTZData` reads it, which
    // v1.32.0 compiles a spec with its own zone data with
    // (`service/worker/scheduler/spec.go:272-275 @ v1.32.0`); each case's
    // outcome is the one that reader gives the same bytes.
    #[test]
    fn zone_data_is_checked_as_v1_32_0_reads_it() {
        fn header(version: u8) -> Vec<u8> {
            let mut data = b"TZif".to_vec();
            data.push(version);
            data.extend([0; 15]);
            data
        }
        fn counts(counts: [u32; 6]) -> Vec<u8> {
            counts
                .iter()
                .flat_map(|count| count.to_be_bytes())
                .collect()
        }
        let utc = [
            header(0),
            counts([0, 0, 0, 0, 1, 4]),
            vec![0; 6],
            b"UTC\0".to_vec(),
        ]
        .concat();
        let v1_section = [counts([0, 0, 0, 0, 1, 4]), vec![0; 6], b"UTC\0".to_vec()].concat();
        let v3 = |leap_bytes: usize| {
            [
                header(b'3'),
                counts([1, 1, 1, 0, 1, 4]),
                vec![0; 6],
                b"UTC\0".to_vec(),
                vec![0; 10],
                header(b'3'),
                counts([1, 1, 1, 0, 1, 4]),
                vec![0; 6],
                b"UTC\0".to_vec(),
                vec![0; leap_bytes],
                vec![0; 2],
            ]
            .concat()
        };
        let readable = [
            ("version 1", utc.clone()),
            (
                "a transition to a type there is",
                [
                    header(0),
                    counts([0, 0, 0, 1, 1, 4]),
                    vec![0; 5],
                    vec![0; 6],
                    b"UTC\0".to_vec(),
                ]
                .concat(),
            ),
            (
                "version 2 with a footer",
                [
                    header(b'2'),
                    v1_section.clone(),
                    header(b'2'),
                    counts([0, 0, 0, 1, 1, 4]),
                    vec![0; 9],
                    vec![0; 6],
                    b"UTC\0\nUTC0\n".to_vec(),
                ]
                .concat(),
            ),
            (
                "trailing bytes",
                [utc.clone(), b"anything".to_vec()].concat(),
            ),
            ("version 3 with leap seconds and indicators", v3(12)),
        ];
        for (case, data) in readable {
            assert_eq!(check_schedule_time_zone_data(&data), Ok(()), "{case}");
        }
        let malformed = [
            ("empty", Vec::new()),
            ("text", b"zone data".to_vec()),
            (
                "another magic",
                [b"TZiF".to_vec(), utc[4..].to_vec()].concat(),
            ),
            ("version 4", [header(b'4'), utc[20..].to_vec()].concat()),
            (
                "cut in the counts",
                [header(0), counts([0, 0, 0, 0, 1, 4])[..12].to_vec()].concat(),
            ),
            ("no time types", [header(0), counts([0; 6])].concat()),
            (
                "an abbreviation past the end",
                [
                    header(0),
                    counts([0, 0, 0, 0, 1, 4]),
                    vec![0, 0, 0, 0, 0, 4],
                    b"UTC\0".to_vec(),
                ]
                .concat(),
            ),
            (
                "a transition to a type there is not",
                [
                    header(0),
                    counts([0, 0, 0, 1, 1, 4]),
                    vec![0; 4],
                    vec![1],
                    vec![0; 6],
                    b"UTC\0".to_vec(),
                ]
                .concat(),
            ),
            (
                "version 2 without its 64-bit section",
                [header(b'2'), v1_section].concat(),
            ),
            ("one byte short", utc[..utc.len() - 1].to_vec()),
            ("version 3 leap seconds one byte short", v3(11)),
        ];
        for (case, data) in malformed {
            assert_eq!(
                check_schedule_time_zone_data(&data),
                Err("malformed time zone information".to_owned()),
                "{case}"
            );
        }
    }

    // v1.32.0 reads the first 8 bytes of a token as a number, reads a shorter
    // token as 0 and checks no token that reads as 0.
    #[test]
    fn a_token_that_reads_as_zero_is_not_checked() {
        let store = ScheduleStore::new();
        let entry = sample_entry("zero-token");
        let (namespace_id, schedule_id) = (entry.namespace_id, entry.schedule_id.clone());
        let created = store.create(entry).expect("create");
        let current = store
            .update(namespace_id, &schedule_id, &created, |_| {})
            .expect("current token")
            .conflict_token;
        assert_ne!(current, created);
        for unchecked in [&[][..], &[0; 8], &[0; 12], &[0, 0, 0, 7], &[9; 7]] {
            store
                .update(namespace_id, &schedule_id, unchecked, |_| {})
                .unwrap_or_else(|error| panic!("{unchecked:?}: {error}"));
        }
        let current = store
            .describe(namespace_id, &schedule_id)
            .expect("describe")
            .conflict_token;
        let mut longer = current.clone();
        longer.push(42);
        store
            .update(namespace_id, &schedule_id, &longer, |_| {})
            .expect("only the first 8 bytes are read");
        assert_eq!(
            store
                .update(namespace_id, &schedule_id, &created, |_| {})
                .expect_err("stale"),
            ScheduleError::StaleConflictToken
        );
    }

    proptest! {
        // Feature: edge-schedule-transport, Property 2: Conflict token monotonicity
        #[test]
        fn prop_conflict_tokens_are_monotonic(updates in 1usize..25) {
            let store = ScheduleStore::new();
            let entry = sample_entry("token-prop");
            let namespace_id = entry.namespace_id;
            let schedule_id = entry.schedule_id.clone();
            let mut token = store.create(entry).expect("create");
            let mut previous = token.clone();
            for idx in 0..updates {
                let updated = store.update(namespace_id, &schedule_id, &token, |entry| {
                    entry.state.notes = format!("update-{idx}");
                }).expect("update");
                token = updated.conflict_token;
                prop_assert!(token > previous);
                previous = token.clone();
            }
            prop_assert_eq!(
                store.update(namespace_id, &schedule_id, &encode_token(1), |_| {}).unwrap_err(),
                ScheduleError::StaleConflictToken
            );
        }

        // Feature: edge-schedule-transport, Property 3: Matching times range containment and monotonicity
        #[test]
        fn prop_interval_matches_are_bounded(
            interval_secs in 1i64..300,
            start_secs in 0i64..10_000,
            span_secs in 1i64..10_000,
        ) {
            let spec = ScheduleSpec {
                intervals: vec![IntervalSpec {
                    interval: Duration::seconds(interval_secs),
                    phase: None,
                }],
                ..Default::default()
            };
            let start = OffsetDateTime::UNIX_EPOCH + Duration::seconds(start_secs);
            let end = start + Duration::seconds(span_secs);
            let times = compute_matching_times(&spec, start, end, &ScheduleId("bounded".into()));
            prop_assert!(times.windows(2).all(|pair| pair[0] <= pair[1]));
            prop_assert!(times.iter().all(|time| *time >= start && *time <= end));

            let sub_start = start + Duration::seconds(span_secs / 4);
            let sub_end = start + Duration::seconds(span_secs / 2);
            let sub_times = compute_matching_times(&spec, sub_start, sub_end, &ScheduleId("bounded".into()));
            prop_assert!(sub_times.iter().all(|time| times.contains(time)));
        }

        // Feature: edge-schedule-transport, Property 5: Jitter determinism
        #[test]
        fn prop_jitter_is_deterministic_and_bounded(
            jitter_secs in 1i64..600,
            nominal_secs in 0i64..10_000,
        ) {
            let spec = ScheduleSpec {
                intervals: vec![IntervalSpec {
                    interval: Duration::seconds(60),
                    phase: None,
                }],
                jitter: Some(Duration::seconds(jitter_secs)),
                ..Default::default()
            };
            let start = OffsetDateTime::UNIX_EPOCH + Duration::seconds(nominal_secs);
            let end = start + Duration::seconds(3600 + jitter_secs);
            let a = compute_matching_times(&spec, start, end, &ScheduleId("jitter".into()));
            let b = compute_matching_times(&spec, start, end, &ScheduleId("jitter".into()));
            prop_assert_eq!(&a, &b);
            for time in a {
                let since_epoch = time.unix_timestamp();
                let nominal = since_epoch - (since_epoch % 60);
                prop_assert!(since_epoch - nominal <= jitter_secs);
            }
        }

        // Feature: edge-schedule-transport, Property 6: Overlap policy decision correctness
        #[test]
        fn prop_overlap_decisions(buffer_size in 0usize..5) {
            let running = vec![WorkflowExecution {
                namespace_id: NamespaceId::new(),
                workflow_id: WorkflowId("wf".into()),
                run_id: RunId::new(),
                run_key: RunKey::new(),
            }];
            prop_assert_eq!(decide_overlap(OverlapPolicy::Skip, &running, buffer_size), OverlapDecision::Skip);
            prop_assert_eq!(decide_overlap(OverlapPolicy::BufferAll, &running, buffer_size), OverlapDecision::Buffer);
            prop_assert_eq!(decide_overlap(OverlapPolicy::AllowAll, &running, buffer_size), OverlapDecision::Allow);
            prop_assert_eq!(
                decide_overlap(OverlapPolicy::BufferOne, &running, buffer_size),
                if buffer_size == 0 { OverlapDecision::Buffer } else { OverlapDecision::Skip }
            );
        }

        // Feature: edge-schedule-transport, Property 7: Workflow ID generation determinism
        #[test]
        fn prop_schedule_workflow_id_is_deterministic(
            base in "[a-z][a-z0-9]{0,12}",
            ts in 0i64..100_000,
        ) {
            let workflow_id = WorkflowId(base);
            let nominal = OffsetDateTime::UNIX_EPOCH + Duration::seconds(ts);
            let with_offset = (nominal + Duration::milliseconds(999))
                .to_offset(time::macros::offset!(+5:30));
            let suffix = nominal.format(&time::format_description::well_known::Rfc3339).unwrap();
            let expected = format!("{}-{suffix}", workflow_id.0);
            let generated = schedule_workflow_id(&workflow_id, nominal);
            prop_assert_eq!(&generated, &schedule_workflow_id(&workflow_id, with_offset));
            prop_assert_eq!(&generated, &schedule_workflow_id(&workflow_id, nominal));
            prop_assert_eq!(generated.0, expected);
        }
    }

    fn phantom_run(namespace_id: NamespaceId) -> WorkflowExecution {
        // No run exists under this key, so reconciliation treats it as closed.
        WorkflowExecution {
            namespace_id,
            workflow_id: WorkflowId("closed".to_string()),
            run_id: RunId::new(),
            run_key: RunKey::new(),
        }
    }

    // A backfill matches from its start time inclusive: v1.32.0 moves the start
    // back a millisecond and asks for the times after it
    // (`service/worker/scheduler/workflow.go:478-485 @ v1.32.0`).
    #[test]
    fn a_backfill_range_includes_its_start() {
        let entry = sample_entry("inclusive-backfill");
        let start = OffsetDateTime::UNIX_EPOCH + Duration::seconds(120);
        assert_eq!(
            compute_matching_times(
                &entry.spec,
                start,
                start + Duration::seconds(60),
                &entry.schedule_id
            ),
            vec![start, start + Duration::seconds(60)]
        );
    }

    // A released buffered action keeps its manual bypass: on a paused schedule
    // a manual one runs and leaves the limit alone, and any other is dropped
    // (`service/worker/scheduler/workflow.go:1388-1414 @ v1.32.0`).
    #[tokio::test]
    async fn a_paused_schedule_releases_only_manual_buffered_actions() {
        for manual in [true, false] {
            let store = Arc::new(ScheduleStore::new());
            let mut entry = sample_entry("paused-buffer");
            entry.state.paused = true;
            entry.state.limited_actions = true;
            entry.state.remaining_actions = 0;
            entry
                .info
                .running_workflows
                .push(phantom_run(entry.namespace_id));
            entry.info.buffered_actions.push_back(BufferedAction {
                nominal_time: OffsetDateTime::UNIX_EPOCH,
                schedule_time: OffsetDateTime::UNIX_EPOCH,
                overlap_policy_override: Some(OverlapPolicy::AllowAll),
                manual,
            });
            let namespace_id = entry.namespace_id;
            let schedule_id = entry.schedule_id.clone();
            store.create(entry).expect("create");
            let runtime = make_runtime(Arc::new(InMemoryStore::default()));

            reconcile_running_workflows(&store, &runtime).await;

            let stored = store
                .describe(namespace_id, &schedule_id)
                .expect("describe");
            assert!(stored.info.buffered_actions.is_empty());
            assert_eq!(stored.info.action_count, i64::from(manual));
            assert!(stored.info.running_workflows.is_empty());
            assert_eq!(stored.state.remaining_actions, 0);
            assert!(stored.state.paused);
            finish(&store, runtime).await;
        }
    }

    // A manual action that the overlap policy buffers keeps its flag.
    #[tokio::test]
    async fn a_buffered_manual_action_keeps_its_flag() {
        let store = Arc::new(ScheduleStore::new());
        let mut entry = sample_entry("buffer-flag");
        entry.state.paused = true;
        entry
            .info
            .running_workflows
            .push(phantom_run(entry.namespace_id));
        let namespace_id = entry.namespace_id;
        let schedule_id = entry.schedule_id.clone();
        store.create(entry).expect("create");
        let runtime = make_runtime(Arc::new(InMemoryStore::default()));

        handle_due_action(
            &store,
            &runtime,
            namespace_id,
            &schedule_id,
            OffsetDateTime::UNIX_EPOCH,
            Some(OverlapPolicy::BufferAll),
            ActionOrigin::Manual,
            OffsetDateTime::UNIX_EPOCH + Duration::days(400),
        )
        .await;

        let stored = store
            .describe(namespace_id, &schedule_id)
            .expect("describe");
        assert_eq!(
            stored.info.buffered_actions.iter().collect::<Vec<_>>(),
            vec![&BufferedAction {
                nominal_time: OffsetDateTime::UNIX_EPOCH,
                schedule_time: OffsetDateTime::UNIX_EPOCH,
                overlap_policy_override: Some(OverlapPolicy::BufferAll),
                manual: true,
            }]
        );
        assert_eq!(stored.info.missed_catchup_window, 0);
        finish(&store, runtime).await;
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(32))]
        // Feature: v132-lifecycle-fidelity, Property 15: manual schedule actions bypass gates
        #[test]
        fn prop_manual_schedule_actions_bypass_gates(
            paused in any::<bool>(),
            limited in any::<bool>(),
            remaining in 0i64..3,
            catchup_seconds in 10i64..100,
            age_seconds in 0i64..1000,
            actions in 1usize..4,
        ) {
            let executor = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("a test executor");
            executor.block_on(async {
                let store = Arc::new(ScheduleStore::new());
                let mut entry = sample_entry("manual-prop");
                entry.state.paused = paused;
                entry.state.limited_actions = limited;
                entry.state.remaining_actions = remaining;
                entry.policies.catchup_window = Duration::seconds(catchup_seconds);
                let namespace_id = entry.namespace_id;
                let schedule_id = entry.schedule_id.clone();
                store.create(entry).expect("create");
                let runtime = make_runtime(Arc::new(InMemoryStore::default()));
                let now = OffsetDateTime::UNIX_EPOCH + Duration::days(30);
                for index in 0..actions {
                    handle_due_action(
                        &store,
                        &runtime,
                        namespace_id,
                        &schedule_id,
                        now - Duration::seconds(age_seconds) + Duration::seconds(index as i64),
                        Some(OverlapPolicy::AllowAll),
                        ActionOrigin::Manual,
                        now,
                    )
                    .await;
                }
                let stored = store
                    .describe(namespace_id, &schedule_id)
                    .expect("describe");
                assert_eq!(stored.info.action_count, actions as i64);
                assert!(stored.info.running_workflows.is_empty());
                assert_eq!(stored.info.missed_catchup_window, 0);
                assert_eq!(stored.state.remaining_actions, remaining);

                // Completions are reconciled on a paused schedule too.
                store
                    .update(namespace_id, &schedule_id, &[], |current| {
                        current.info.running_workflows = vec![phantom_run(namespace_id)];
                    })
                    .expect("update");
                reconcile_running_workflows(&store, &runtime).await;
                let stored = store
                    .describe(namespace_id, &schedule_id)
                    .expect("describe");
                assert!(stored.info.running_workflows.is_empty());
                assert_eq!(stored.state.paused, paused);
                finish(&store, runtime).await;
            });
        }
    }

    fn task_completion(
        token: tokeira_types::WorkflowTaskToken,
        commands: Vec<tokeira_kernel::WorkflowCommand>,
    ) -> tokeira_kernel::WorkflowTaskCompletedRequest {
        let now = OffsetDateTime::UNIX_EPOCH + Duration::milliseconds(100);
        tokeira_kernel::WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token,
            identity: tokeira_types::WorkerIdentity("worker".into()),
            sdk_metadata: None,
            metering_metadata: None,
            worker_version: None,
            versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
            deployment_version: None,
            worker_deployment_name: None,
            sticky: None,
            commands,
            eager_activities: Default::default(),
            inline_workflow_task: None,
            heartbeat: Default::default(),
            force_new_workflow_task: false,
            limits: Default::default(),
            delivered_update_ids: Vec::new(),
            request: RequestContext::unattributed(now),
            now,
            command_annotations: Default::default(),
            command_sizes: Vec::new(),
        }
    }

    async fn complete_next_task<R: RunRepository + 'static>(
        runtime: &TokeiraRuntime<R>,
        namespace_id: NamespaceId,
        task_queue: &TaskQueueName,
        command: impl FnOnce(&tokeira_kernel::WorkflowState) -> tokeira_kernel::WorkflowCommand,
    ) {
        let task = runtime
            .poll_workflow_task(
                tokeira_types::QueueKey {
                    namespace_id,
                    task_queue: task_queue.clone(),
                    task_kind: tokeira_types::TaskKind::Workflow,
                    deployment: None,
                    build_id: None,
                },
                tokeira_types::WorkerIdentity("worker".into()),
                std::time::Duration::from_secs(5),
            )
            .await
            .expect("poll")
            .expect("a workflow task");
        let LoadedRun::Existing(state) = runtime
            .repo()
            .load_run(task.token.run_key)
            .await
            .expect("load run")
        else {
            panic!("polled run missing")
        };
        runtime
            .complete_workflow_task(task_completion(task.token, vec![command(&state)]))
            .await
            .expect("complete workflow task");
    }

    async fn continue_scheduled_run<R: RunRepository + 'static>(
        runtime: &TokeiraRuntime<R>,
        namespace_id: NamespaceId,
        task_queue: &TaskQueueName,
    ) {
        complete_next_task(runtime, namespace_id, task_queue, |state| {
            tokeira_kernel::WorkflowCommand::ContinueAsNew {
                inherit_build_id: false,
                new_run_id: RunId::new(),
                workflow_type: state.workflow_type.clone(),
                task_queue: state.task_queue.clone(),
                input: Payloads::default(),
                memo: Memo::default(),
                search_attributes: SearchAttributes::default(),
                workflow_execution_timeout: None,
                workflow_run_timeout: None,
                workflow_task_timeout: state.workflow_task_timeout,
                retry_policy: None,
                header: None,
                initial_versioning_behavior: Default::default(),
                successor_versioning_info: None,
            }
        })
        .await;
    }

    fn failure_payload(message: &str) -> Payload {
        use prost::Message as _;
        Payload::new(
            tokeira_proto::failure::Failure {
                message: message.into(),
                ..Default::default()
            }
            .encode_to_vec(),
        )
    }

    // A continued-as-new run keeps the schedule's action running, and the
    // chain's failure completes the original action and pauses the schedule
    // with v1.32.0's note (`service/worker/scheduler/activities.go:143-147`,
    // `workflow.go:923-934 @ v1.32.0`).
    #[tokio::test]
    async fn a_continued_as_new_chain_is_tracked_to_its_last_run() {
        let store = Arc::new(ScheduleStore::new());
        let mut entry = sample_entry("chain");
        entry.policies.pause_on_failure = true;
        let namespace_id = entry.namespace_id;
        let schedule_id = entry.schedule_id.clone();
        let task_queue = entry.action.start_workflow.task_queue.clone();
        store.create(entry).expect("create");
        let runtime = make_runtime(Arc::new(InMemoryStore::default()));

        trigger_schedule_action(
            &store,
            &runtime,
            namespace_id,
            &schedule_id,
            OffsetDateTime::UNIX_EPOCH,
            false,
        )
        .await
        .expect("trigger");
        let started = store
            .describe(namespace_id, &schedule_id)
            .expect("describe")
            .info
            .running_workflows[0]
            .clone();

        continue_scheduled_run(&runtime, namespace_id, &task_queue).await;
        reconcile_running_workflows(&store, &runtime).await;
        let stored = store
            .describe(namespace_id, &schedule_id)
            .expect("describe");
        assert_eq!(stored.info.running_workflows, vec![started.clone()]);
        assert!(!stored.state.paused);
        assert_eq!(
            stored.info.recent_actions[0].start_workflow_status,
            WorkflowExecutionStatus::Running
        );

        complete_next_task(&runtime, namespace_id, &task_queue, |_| {
            tokeira_kernel::WorkflowCommand::FailWorkflow {
                failure: failure_payload("boom"),
            }
        })
        .await;
        reconcile_running_workflows(&store, &runtime).await;
        let stored = store
            .describe(namespace_id, &schedule_id)
            .expect("describe");
        assert!(stored.info.running_workflows.is_empty());
        assert_eq!(
            stored.info.recent_actions[0].start_workflow_status,
            WorkflowExecutionStatus::Failed
        );
        assert!(stored.state.paused);
        assert_eq!(
            stored.state.notes,
            format!(
                "paused due to workflow failure: {}: boom",
                started.workflow_id.0
            )
        );
        finish(&store, runtime).await;
    }

    // A terminated run does not pause a pause-on-failure schedule
    // (`service/worker/scheduler/workflow.go:204, 923-928 @ v1.32.0`).
    #[tokio::test]
    async fn a_terminated_run_does_not_pause_the_schedule() {
        let store = Arc::new(ScheduleStore::new());
        let mut entry = sample_entry("terminated");
        entry.policies.pause_on_failure = true;
        let namespace_id = entry.namespace_id;
        let schedule_id = entry.schedule_id.clone();
        store.create(entry).expect("create");
        let runtime = make_runtime(Arc::new(InMemoryStore::default()));
        trigger_schedule_action(
            &store,
            &runtime,
            namespace_id,
            &schedule_id,
            OffsetDateTime::UNIX_EPOCH,
            false,
        )
        .await
        .expect("trigger");
        let running = store
            .describe(namespace_id, &schedule_id)
            .expect("describe")
            .info
            .running_workflows;
        terminate_workflows(
            &runtime,
            &running,
            RequestContext::unattributed(OffsetDateTime::UNIX_EPOCH),
        )
        .await;

        reconcile_running_workflows(&store, &runtime).await;

        let stored = store
            .describe(namespace_id, &schedule_id)
            .expect("describe");
        assert!(stored.info.running_workflows.is_empty());
        assert_eq!(
            stored.info.recent_actions[0].start_workflow_status,
            WorkflowExecutionStatus::Terminated
        );
        assert!(!stored.state.paused);
        finish(&store, runtime).await;
    }

    // v1.32.0 measures the catchup window when the spec produces an action,
    // never when the buffer releases it (`processTimeRange`, `processBuffer`,
    // `service/worker/scheduler/workflow.go:727, 1376-1414 @ v1.32.0`).
    #[tokio::test]
    async fn a_released_buffered_action_is_not_measured_against_the_catchup_window() {
        let store = ScheduleStore::new();
        let entry = sample_entry("late-release");
        let namespace_id = entry.namespace_id;
        let schedule_id = entry.schedule_id.clone();
        let window = entry.policies.catchup_window;
        store.create(entry).expect("create");
        let runtime = make_runtime(Arc::new(InMemoryStore::default()));
        let nominal_time = OffsetDateTime::UNIX_EPOCH;
        let now = nominal_time + window + Duration::seconds(1);

        handle_due_action(
            &store,
            &runtime,
            namespace_id,
            &schedule_id,
            nominal_time,
            None,
            ActionOrigin::Spec,
            now,
        )
        .await;
        let stored = store
            .describe(namespace_id, &schedule_id)
            .expect("describe");
        assert_eq!(stored.info.missed_catchup_window, 1);
        assert_eq!(stored.info.action_count, 0);

        handle_due_action(
            &store,
            &runtime,
            namespace_id,
            &schedule_id,
            nominal_time,
            None,
            ActionOrigin::Buffer,
            now,
        )
        .await;
        let stored = store
            .describe(namespace_id, &schedule_id)
            .expect("describe");
        assert_eq!(stored.info.missed_catchup_window, 1);
        assert_eq!(stored.info.action_count, 1);
        finish(&store, runtime).await;
    }

    // v1.32.0's default scheduler publishes none of the three attributes,
    // so they are NULL for every schedule, busy or idle, and reading them
    // never searches a spec.
    #[test]
    fn schedule_attributes_are_null_for_every_schedule() {
        let store = ScheduleStore::new();
        let mut busy = sample_entry("busy");
        let namespace_id = busy.namespace_id;
        busy.info.running_workflows.push(WorkflowExecution {
            namespace_id,
            workflow_id: WorkflowId("wf".to_string()),
            run_id: RunId::new(),
            run_key: RunKey::new(),
        });
        busy.info.buffered_actions.push_back(BufferedAction {
            nominal_time: OffsetDateTime::UNIX_EPOCH,
            schedule_time: OffsetDateTime::UNIX_EPOCH,
            overlap_policy_override: None,
            manual: false,
        });
        store.create(busy).expect("create busy");
        let mut idle = sample_entry("idle");
        idle.namespace_id = namespace_id;
        idle.spec = ScheduleSpec::default();
        store.create(idle).expect("create idle");
        let ids = |query: &str| -> Vec<String> {
            let (entries, _) = store
                .list(namespace_id, 10, &[], Some(query))
                .expect("supported query");
            assert_eq!(
                store
                    .count_schedules(&namespace_id, Some(query))
                    .expect("supported count"),
                entries.len() as u64,
                "{query}"
            );
            entries
                .into_iter()
                .map(|entry| entry.schedule_id.0)
                .collect()
        };

        let searches = search::probe::NEXT_TIME_SEARCHES.get();
        let none: [&str; 0] = [];
        assert_eq!(ids("ScheduleRunningWorkflowCount >= 1"), none);
        assert_eq!(ids("ScheduleRunningWorkflowCount = 0"), none);
        assert_eq!(ids("NOT ScheduleRunningWorkflowCount = 0"), none);
        assert_eq!(ids("ScheduleBufferedStartsCount = 0"), none);
        assert_eq!(ids("ScheduleNextActionTime > '1969-12-31T23:59:59Z'"), none);
        assert_eq!(ids("ScheduleNextActionTime IS NULL"), ["busy", "idle"]);
        assert_eq!(ids("ScheduleRunningWorkflowCount IS NOT NULL"), none);
        assert_eq!(
            ids("ScheduleBufferedStartsCount > 0 OR ScheduleId = 'idle'"),
            ["idle"]
        );
        assert_eq!(search::probe::NEXT_TIME_SEARCHES.get(), searches);
        assert!(
            store
                .list(
                    namespace_id,
                    10,
                    &[],
                    Some("ScheduleRunningWorkflowCount = 'x'"),
                )
                .is_err()
        );
    }

    #[derive(Clone, Debug)]
    enum IdQuery {
        Eq(String),
        Ne(String),
        In(Vec<String>),
        NotIn(Vec<String>),
        StartsWith(String),
        NotStartsWith(String),
        IsNull,
        IsNotNull,
        Not(Box<IdQuery>),
        And(Box<IdQuery>, Box<IdQuery>),
        Or(Box<IdQuery>, Box<IdQuery>),
    }

    impl IdQuery {
        fn render(&self) -> String {
            let list = |values: &[String]| {
                values
                    .iter()
                    .map(|value| format!("'{value}'"))
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            match self {
                Self::Eq(value) => format!("ScheduleId = '{value}'"),
                Self::Ne(value) => format!("ScheduleId != '{value}'"),
                Self::In(values) => format!("ScheduleId IN ({})", list(values)),
                Self::NotIn(values) => format!("ScheduleId not in ({})", list(values)),
                Self::StartsWith(value) => format!("ScheduleId STARTS_WITH '{value}'"),
                Self::NotStartsWith(value) => format!("ScheduleId NOT STARTS_WITH '{value}'"),
                Self::IsNull => "ScheduleId IS NULL".to_string(),
                Self::IsNotNull => "`ScheduleId` is not null".to_string(),
                Self::Not(inner) => format!("not ({})", inner.render()),
                Self::And(left, right) => format!("({}) AND ({})", left.render(), right.render()),
                Self::Or(left, right) => format!("({}) or ({})", left.render(), right.render()),
            }
        }

        fn holds(&self, id: &str) -> bool {
            match self {
                Self::Eq(value) => id == value,
                Self::Ne(value) => id != value,
                Self::In(values) => values.iter().any(|value| value == id),
                Self::NotIn(values) => values.iter().all(|value| value != id),
                Self::StartsWith(value) => id.starts_with(value.as_str()),
                Self::NotStartsWith(value) => !id.starts_with(value.as_str()),
                Self::IsNull => false,
                Self::IsNotNull => true,
                Self::Not(inner) => !inner.holds(id),
                Self::And(left, right) => left.holds(id) && right.holds(id),
                Self::Or(left, right) => left.holds(id) || right.holds(id),
            }
        }
    }

    fn arb_id_query() -> impl Strategy<Value = IdQuery> {
        let value = "[ab]{0,3}";
        let values = prop::collection::vec("[ab]{1,3}", 1..4);
        let leaf = prop_oneof![
            value.prop_map(IdQuery::Eq),
            value.prop_map(IdQuery::Ne),
            values.clone().prop_map(IdQuery::In),
            values.prop_map(IdQuery::NotIn),
            value.prop_map(IdQuery::StartsWith),
            value.prop_map(IdQuery::NotStartsWith),
            Just(IdQuery::IsNull),
            Just(IdQuery::IsNotNull),
        ];
        leaf.prop_recursive(3, 12, 2, |inner| {
            prop_oneof![
                inner
                    .clone()
                    .prop_map(|inner| IdQuery::Not(Box::new(inner))),
                (inner.clone(), inner.clone())
                    .prop_map(|(left, right)| IdQuery::And(Box::new(left), Box::new(right))),
                (inner.clone(), inner)
                    .prop_map(|(left, right)| IdQuery::Or(Box::new(left), Box::new(right))),
            ]
        })
    }

    // Feature: v132-lifecycle-fidelity, Property 17: schedule-id filter algebra
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]
        #[test]
        fn prop_schedule_id_filter_algebra(
            ids in prop::collection::btree_set("[ab]{1,3}", 1..6),
            query in arb_id_query(),
        ) {
            let store = ScheduleStore::new();
            let namespace_id = NamespaceId::new();
            for id in &ids {
                let mut entry = sample_entry(id);
                entry.namespace_id = namespace_id;
                store.create(entry).expect("create");
            }
            let rendered = query.render();
            let expected: Vec<String> =
                ids.iter().filter(|id| query.holds(id)).cloned().collect();
            let (listed, _) = store
                .list(namespace_id, ids.len(), &[], Some(&rendered))
                .expect("supported query");
            let listed: Vec<String> = listed.into_iter().map(|entry| entry.schedule_id.0).collect();
            prop_assert_eq!(&listed, &expected, "{}", rendered);
            prop_assert_eq!(
                store.count_schedules(&namespace_id, Some(&rendered)).expect("supported count"),
                expected.len() as u64
            );
        }
    }

    #[test]
    fn or_binds_looser_than_and_in_a_schedule_query() {
        let store = ScheduleStore::new();
        let namespace_id = NamespaceId::new();
        for id in ["a", "b", "c"] {
            let mut entry = sample_entry(id);
            entry.namespace_id = namespace_id;
            store.create(entry).expect("create");
        }
        let (listed, _) = store
            .list(
                namespace_id,
                10,
                &[],
                Some("ScheduleId = 'a' OR ScheduleId = 'b' AND ScheduleId = 'c'"),
            )
            .expect("supported query");
        let listed: Vec<_> = listed
            .into_iter()
            .map(|entry| entry.schedule_id.0)
            .collect();
        assert_eq!(listed, ["a"]);
    }

    fn arb_execution_status() -> impl Strategy<Value = ExecutionStatus> {
        prop_oneof![
            Just(ExecutionStatus::Running),
            Just(ExecutionStatus::Paused),
            Just(ExecutionStatus::Completed),
            Just(ExecutionStatus::Failed),
            Just(ExecutionStatus::Cancelled),
            Just(ExecutionStatus::Terminated),
            Just(ExecutionStatus::ContinuedAsNew),
            Just(ExecutionStatus::TimedOut),
        ]
    }

    // Feature: v132-lifecycle-fidelity, Property 18: schedule describe resolution
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]
        #[test]
        fn prop_schedule_describe_resolution(
            window_ms in prop::option::of(-20_000i64..40_000),
            status in arb_execution_status(),
            message in "[a-z ]{0,12}",
        ) {
            let requested = window_ms.map(Duration::milliseconds);
            let resolved = resolve_catchup_window(requested);
            let expected = match requested {
                Some(window) => window.max(Duration::seconds(10)),
                None => Duration::days(365),
            };
            prop_assert_eq!(resolved, expected);

            let observation = CompletedWorkflowObservation {
                workflow_id: WorkflowId("wf-id".to_string()),
                run_id: RunId::new(),
                status,
                result: None,
                failure: Some(failure_payload(&message)),
            };
            let note = pause_on_failure_note(&observation);
            prop_assert_eq!(
                note.is_some(),
                matches!(status, ExecutionStatus::Failed | ExecutionStatus::TimedOut)
            );
            match status {
                ExecutionStatus::Failed => prop_assert_eq!(
                    note,
                    Some(format!("paused due to workflow failure: wf-id: {message}"))
                ),
                ExecutionStatus::TimedOut => prop_assert_eq!(
                    note,
                    Some("paused due to workflow timeout: wf-id".to_string())
                ),
                _ => {}
            }
        }
    }
}
