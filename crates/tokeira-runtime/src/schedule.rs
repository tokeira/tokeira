//! Runtime-owned schedule state and evaluation helpers.
//!
//! The Temporal schedule API is transport-heavy, but the durable semantics are
//! runtime concerns: optimistic schedule metadata, overlap bookkeeping, and the
//! conversion from a nominal scheduled time into a workflow start request. This
//! module deliberately stores codec-neutral domain values so the edge crate can
//! translate protobufs without owning schedule behavior.

mod search;

use search::{Limits, SearchState, search};
pub use search::{list_schedule_matching_times, schedule_backfill_times};
use tokeira_kernel::deadline_after;

use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    sync::Arc,
    time::Duration as StdDuration,
};

use chrono::{DateTime, Offset as _, Utc};
use dashmap::DashMap;
use thiserror::Error;
use time::{Duration, Month, OffsetDateTime, UtcOffset, Weekday};
use tokeira_kernel::{
    CancelRequest, LoadedRun, StartRequest, TerminateRequest, WorkflowIdConflictPolicy,
    WorkflowIdReusePolicy,
};
use tokeira_projection::filter::{ScheduleFilter, ScheduleFilterTarget, compile_schedule_filter};
use tokeira_proto::conversions::common::payload_to_failure;
use tokeira_storage::RunRepository;
use tokeira_types::{
    ExecutionRef, ExecutionStatus, Headers, Memo, NamespaceId, Payload, Payloads, RequestContext,
    RequestId, RunId, RunKey, SearchAttrValue, SearchAttributes, TaskQueueName, WorkflowId,
    WorkflowType,
};
use tokio_util::sync::CancellationToken;

use crate::{StartWorkflowResult, TokeiraRuntime};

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
    /// Up to `count` times after `now` at which the spec fires, searched to
    /// the last calendar year as v1.32.0's default scheduler searches them
    /// (`getFutureActionTimes`, `service/worker/scheduler/workflow.go:1107-1150`;
    /// `maxCalendarYear`, `calendar.go:35`; `spec.go:301-303 @ v1.32.0`), so a
    /// calendar that fires less than once a year still shows its times. A
    /// schedule with limited actions shows no more times than it has actions
    /// left (`:1127-1129`).
    ///
    /// Describe and visibility share the generator's terminal result. Moving
    /// the preview start forward must not expose times past a hard stop.
    ///
    /// The answer is held for this version of the schedule until the first
    /// time in it arrives, and serves a later call that asks for no more
    /// times than it holds, or any call when it holds every time there is.
    /// So between one change or arrival and the next a schedule is searched
    /// at most once for each count asked, the idle check's one, a list's
    /// five and describe's ten, rather than once per call or tick: a spec
    /// that can never fire costs one search to 2100 per version, and a rare
    /// one at most three per time it fires.
    ///
    /// A search may walk to 2100, so a caller on an async worker first asks
    /// [`Self::held_future_action_times`] and runs this on the blocking pool
    /// only when that has no answer.
    pub fn future_action_times(&self, now: OffsetDateTime, count: usize) -> Vec<OffsetDateTime> {
        if let Some(times) = self.held_future_action_times(now, count) {
            return times;
        }
        let count = self.future_action_count(count);
        #[cfg(test)]
        search::probe::NEXT_TIME_SEARCHES.set(search::probe::NEXT_TIME_SEARCHES.get() + 1);
        let matches = next_times(&self.spec, now, count, &self.jitter_seed());
        self.info
            .search
            .hold_times(&self.conflict_token, now, count, &matches);
        matches.times
    }

    /// What [`Self::future_action_times`] answers without searching, or
    /// `None` when only a search can answer. A schedule with no actions left
    /// or a stopped search has no times; otherwise a search held for this
    /// version that covers `now` answers.
    pub fn held_future_action_times(
        &self,
        now: OffsetDateTime,
        count: usize,
    ) -> Option<Vec<OffsetDateTime>> {
        let count = self.future_action_count(count);
        if count == 0 || self.info.search.wakeup == Wakeup::Stopped {
            return Some(Vec::new());
        }
        self.info
            .search
            .held_times(&self.conflict_token, now, count)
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
    pub phase: Duration,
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
    /// Keep them only in the in-memory action. A firing uses the filtered
    /// map above (service/frontend/workflow_handler.go:3666-3677,4564-4568
    /// and service/history/historybuilder/event_factory.go:74 @ v1.32.0).
    pub search_attribute_clears: BTreeMap<String, Payload>,
    /// UI-facing metadata authored onto each scheduled workflow start.
    pub user_metadata: Option<tokeira_kernel::UserMetadata>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SchedulePolicies {
    pub overlap_policy: OverlapPolicy,
    pub catchup_window: Duration,
    pub pause_on_failure: bool,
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
/// rather than kept as a deadline of its own: the retention expiration is
/// never stored, so a store loaded with a schedule computes it from those
/// fields alone. A never-updated schedule has no update time, which v1.32.0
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

// The tick loop must not start a fresh exclusion count every second.
// Patches and action bookkeeping reuse the last automatic search.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Wakeup {
    #[default]
    Unsearched,
    At(OffsetDateTime),
    /// The tick has walked every candidate through `through` and taken each
    /// time it found there; the run that began after `from` has counted
    /// `excluded` excluded candidates and has no time yet. The search for
    /// its next time goes on from `through` on the blocking pool, and each
    /// tick walks its own window meanwhile. `from` names the run: a look-ahead
    /// answers only the run it was started for.
    Ahead {
        from: OffsetDateTime,
        through: OffsetDateTime,
        excluded: usize,
    },
    Stopped,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ScheduleInfo {
    search: SearchState,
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
    pub fn new(now: OffsetDateTime) -> Self {
        Self {
            search: SearchState::default(),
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
    pub nominal_time: OffsetDateTime,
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
    /// The buffer released a spec action produced earlier: the pause and the
    /// limit apply, the catchup window does not.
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
    pub overlap_policy: OverlapPolicy,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BackfillRequest {
    pub start_time: OffsetDateTime,
    pub end_time: OffsetDateTime,
    pub overlap_policy: OverlapPolicy,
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
}

/// In-memory store of schedule definitions and their bookkeeping, keyed by
/// `(namespace, schedule_id)`.
///
/// Concurrent edits are mediated by an optimistic conflict token (see
/// [`Self::update`]) rather than locks held across awaits: a caller presents the
/// token it last read, and the update is rejected if the stored token has since
/// moved on. The token moves where v1.32.0's scheduler moves it and nowhere
/// else (`incSeqNo`, `service/worker/scheduler/workflow.go:511, 516, 768, 938,
/// 1028 @ v1.32.0`): on an update, a pause or unpause, a pause on failure and
/// the use of one of a schedule's remaining actions. The engine's own
/// bookkeeping, [`Self::record`], leaves it alone otherwise, so a client that
/// describes a schedule and then updates it with the token it read succeeds
/// while the schedule's workflows run.
#[derive(Debug)]
pub struct ScheduleStore {
    // Shared with the searches the tick hands to the blocking pool, which
    // write to a schedule after the tick that started them has moved on.
    schedules: Arc<DashMap<ScheduleKey, ScheduleEntry>>,
    next_start: tokio::sync::Mutex<HashMap<NamespaceId, tokio::time::Instant>>,
    /// The searches the tick has running on the blocking pool, by schedule
    /// and purpose. A schedule has at most one of each at a time, so a slow
    /// one is not started again on every tick while it runs.
    background: Arc<tokio::sync::watch::Sender<HashSet<(ScheduleKey, Background)>>>,
    /// The permits every schedule search on the blocking pool holds while it
    /// runs: the tick's look-aheads and idle checks, and describe, list,
    /// backfill and ListScheduleMatchingTimes when they must search. See
    /// [`Self::search_permit`].
    search_permits: Arc<tokio::sync::Semaphore>,
    #[cfg(test)]
    search_gate: Arc<tests::SearchGate>,
}

type ScheduleKey = (NamespaceId, ScheduleId);

/// Why the tick runs a schedule's search on the blocking pool.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Background {
    /// The rest of a run whose next time the tick's window did not reach.
    LookAhead,
    /// Whether an idle schedule has a next time at all.
    IdleCheck,
}

/// How many schedule searches may run on the blocking pool at once: one per
/// core.
///
/// A search is CPU-bound, so more of them than cores only share the cores.
/// The bound matters most after a restart, when no answer is held and every
/// schedule idle for 7 days, and every schedule with exclusions, may need a
/// search on the first tick; and it keeps schedule searches from taking the
/// blocking pool's threads from the work that shares it, such as the DNS
/// lookups that open new database connections. The pool's own limit is 512
/// threads.
fn default_search_bound() -> usize {
    std::thread::available_parallelism().map_or(4, std::num::NonZeroUsize::get)
}

impl Default for ScheduleStore {
    fn default() -> Self {
        Self {
            schedules: Arc::default(),
            next_start: tokio::sync::Mutex::default(),
            background: Arc::new(tokio::sync::watch::Sender::new(HashSet::new())),
            search_permits: Arc::new(tokio::sync::Semaphore::new(default_search_bound())),
            #[cfg(test)]
            search_gate: Arc::default(),
        }
    }
}

#[derive(Debug, Error)]
pub enum ScheduleCountError {
    /// The query is refused; the message is the text the caller answers with
    /// `INVALID_ARGUMENT`.
    #[error("{0}")]
    InvalidQuery(String),
}

impl ScheduleStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Wait for a turn to run a schedule search on the blocking pool, and
    /// hold the permit for as long as the search runs.
    ///
    /// Calls queue in FIFO order, with one permit covering an entire list
    /// page. Dropping a waiting call cancels its place in line. The tick
    /// only tries a free permit for look-ahead or idle removal, so queued
    /// calls can delay those searches without delaying a due action.
    pub async fn search_permit(&self) -> tokio::sync::OwnedSemaphorePermit {
        Arc::clone(&self.search_permits)
            .acquire_owned()
            .await
            .expect("the store never closes its search permits")
    }

    pub fn create(&self, mut entry: ScheduleEntry) -> Result<Vec<u8>, ScheduleError> {
        let key = (entry.namespace_id, entry.schedule_id.clone());
        entry.conflict_token = encode_token(1);
        match self.schedules.entry(key) {
            dashmap::mapref::entry::Entry::Occupied(_) => Err(ScheduleError::AlreadyExists),
            dashmap::mapref::entry::Entry::Vacant(slot) => {
                // A recreated schedule starts at the same token as the one it
                // replaces, so an answer held for an entry it was copied from
                // must not answer for it.
                entry.info.search.reset_shared();
                let token = entry.conflict_token.clone();
                slot.insert(entry);
                Ok(token)
            }
        }
    }

    pub fn describe(
        &self,
        namespace_id: NamespaceId,
        schedule_id: &ScheduleId,
    ) -> Result<ScheduleEntry, ScheduleError> {
        self.schedules
            .get(&(namespace_id, schedule_id.clone()))
            .map(|entry| entry.clone())
            .ok_or(ScheduleError::NotFound)
    }

    pub fn update<F>(
        &self,
        namespace_id: NamespaceId,
        schedule_id: &ScheduleId,
        conflict_token: &[u8],
        updater: F,
    ) -> Result<ScheduleEntry, ScheduleError>
    where
        F: FnOnce(&mut ScheduleEntry),
    {
        let mut entry = self
            .schedules
            .get_mut(&(namespace_id, schedule_id.clone()))
            .ok_or(ScheduleError::NotFound)?;
        // v1.32.0 reads a token as the big-endian number in its first 8
        // bytes, reads one shorter than 8 bytes as 0, and checks no token
        // that reads as 0 (`service/frontend/workflow_handler.go:4736-4738`,
        // `checkConflict`, `service/worker/scheduler/workflow.go:1312-1316
        // @ v1.32.0`). So an empty or short token, or eight zero bytes, skip
        // the check; any other token must match the stored one in its first
        // 8 bytes, or the caller acted on a stale read.
        let presented = token_number(conflict_token);
        if presented != 0 && presented != token_number(&entry.conflict_token) {
            return Err(ScheduleError::StaleConflictToken);
        }
        // Backfill may have reported a search before the first tick.
        let previous_spec = (!entry.spec.exclude_calendars.is_empty()).then(|| entry.spec.clone());
        let previous_update_time = entry.info.update_time;
        updater(&mut entry);
        // Only UpdateSchedule sets update_time. It recompiles even an unchanged
        // spec, clearing cached stops and allowing the same time to warn again.
        // Patches keep both (service/worker/scheduler/workflow.go:426-430,
        // 465-518,995-1011,1027 @ v1.32.0).
        if entry.info.update_time != previous_update_time
            || previous_spec.is_some_and(|spec| entry.spec != spec)
        {
            entry.info.search = SearchState::default();
        }
        entry.info.buffer_size = entry.info.buffered_actions.len() as i64;
        // An update advances the token, so any concurrent holder of the
        // previous token now reads as stale (`workflow.go:1028 @ v1.32.0`).
        entry.conflict_token = increment_token(&entry.conflict_token);
        Ok(entry.clone())
    }

    /// Apply the engine's own bookkeeping to a schedule: counters, buffered
    /// and running workflows, recent actions and completion payloads.
    ///
    /// Unlike [`Self::update`] it checks no token, and it moves the token only
    /// for the two changes v1.32.0 versions among them: an action that uses
    /// one of the schedule's remaining actions (`canTakeScheduledAction`,
    /// `service/worker/scheduler/workflow.go:765-769`) and a pause on
    /// failure (`:925-938 @ v1.32.0`). Anything else the engine records,
    /// such as a workflow that started or finished, leaves the token where
    /// a client read it.
    pub fn record<F>(
        &self,
        namespace_id: NamespaceId,
        schedule_id: &ScheduleId,
        recorder: F,
    ) -> Result<ScheduleEntry, ScheduleError>
    where
        F: FnOnce(&mut ScheduleEntry),
    {
        let mut entry = self
            .schedules
            .get_mut(&(namespace_id, schedule_id.clone()))
            .ok_or(ScheduleError::NotFound)?;
        #[cfg(test)]
        search::probe::RECORDS.set(search::probe::RECORDS.get() + 1);
        let (paused, remaining_actions) = (entry.state.paused, entry.state.remaining_actions);
        #[cfg(debug_assertions)]
        let definition = (
            entry.spec.clone(),
            entry.action.clone(),
            entry.policies.clone(),
        );
        recorder(&mut entry);
        // The held next times speak for a token, and only an update, which
        // moves the token, may change what decides them. Bookkeeping that
        // changed the spec, the action or the policies would leave a held
        // answer speaking for a schedule it no longer describes.
        #[cfg(debug_assertions)]
        debug_assert!(
            definition
                == (
                    entry.spec.clone(),
                    entry.action.clone(),
                    entry.policies.clone()
                ),
            "bookkeeping changed the definition of schedule {:?}",
            entry.schedule_id
        );
        entry.info.buffer_size = entry.info.buffered_actions.len() as i64;
        if entry.state.paused != paused || entry.state.remaining_actions != remaining_actions {
            entry.conflict_token = increment_token(&entry.conflict_token);
        }
        Ok(entry.clone())
    }

    /// Apply a patch's pause and its unpause, in that order, each moving the
    /// conflict token, as v1.32.0's `processPatch` does
    /// (`service/worker/scheduler/workflow.go:508-517 @ v1.32.0`). A patch
    /// with both therefore moves the token twice and leaves the schedule
    /// unpaused with the unpause note, and describe shows the token
    /// (`service/frontend/workflow_handler.go:4553-4554`). Neither checks a
    /// token or recompiles the spec, which only an update does
    /// (`compileSpec`, `workflow.go:426-430`), so a stopped search stays
    /// stopped.
    pub fn pause_and_unpause(
        &self,
        namespace_id: NamespaceId,
        schedule_id: &ScheduleId,
        pause: Option<String>,
        unpause: Option<String>,
    ) -> Result<ScheduleEntry, ScheduleError> {
        let mut entry = self
            .schedules
            .get_mut(&(namespace_id, schedule_id.clone()))
            .ok_or(ScheduleError::NotFound)?;
        for (paused, note) in [(true, pause), (false, unpause)] {
            if let Some(note) = note {
                entry.state.paused = paused;
                entry.state.notes = note;
                entry.conflict_token = increment_token(&entry.conflict_token);
            }
        }
        Ok(entry.clone())
    }

    pub fn delete(
        &self,
        namespace_id: NamespaceId,
        schedule_id: &ScheduleId,
    ) -> Result<(), ScheduleError> {
        self.schedules
            .remove(&(namespace_id, schedule_id.clone()))
            .map(|_| ())
            .ok_or(ScheduleError::NotFound)
    }

    /// Remove every schedule whose retention has expired by `now`, and return
    /// the ones removed.
    ///
    /// A schedule expires [`SCHEDULE_RETENTION`] after its last event
    /// ([`schedule_last_event`]) once nothing holds it open. A paused schedule,
    /// and one that may still take a scheduled action and has a next spec
    /// time, never expire (`getRetentionExpiration`,
    /// `service/worker/scheduler/workflow.go:1679-1691 @ v1.32.0`); v1.32.0's
    /// scheduler exits once the expiration has passed (`:371-374, 806-809`).
    /// Its third hold, an allow-all backfill still being worked through, has
    /// no counterpart here: a backfill's actions are all processed before the
    /// patch that requests it returns. Buffered actions and running workflows
    /// hold nothing open, as in v1.32.0, and a running workflow keeps running.
    ///
    /// Removal is the same map removal [`Self::delete`] makes, so describe
    /// answers `NOT_FOUND` `schedule not found` and list and count leave the
    /// schedule out, as v1.32.0's frontend treats a closed scheduler
    /// (`service/frontend/workflow_handler.go:4465-4472`,
    /// `service/worker/scheduler/fx.go:32-36 @ v1.32.0`). It removes only the
    /// schedule it judged, unchanged since: the same conflict token, create
    /// time and last event.
    ///
    /// This judges every schedule in the caller's thread, searching where it
    /// must. The engine's tick uses [`Self::check_idle_schedules`] instead,
    /// which hands each search to the blocking pool.
    pub fn remove_expired(&self, now: OffsetDateTime) -> Vec<ScheduleKey> {
        self.all_active_schedules()
            .into_iter()
            .filter(|entry| {
                retention_expired(entry, now) && remove_unchanged(&self.schedules, entry)
            })
            .map(|entry| (entry.namespace_id, entry.schedule_id))
            .collect()
    }

    /// Judge every schedule's retention at `now` without holding up the
    /// caller, and remove those whose retention has expired, as
    /// [`Self::remove_expired`] does.
    ///
    /// A schedule that only a next-time search can judge, one that may still
    /// act and whose held times do not answer for `now`, is judged on the
    /// blocking pool, so a search that walks to 2100 delays that schedule's
    /// removal alone, never the tick or another schedule's action. Judging
    /// later is still judging at `now`: a schedule with no next time after
    /// `now` has none after any later instant either, and whatever could
    /// keep it, an update, a pause, an action or a recreation, changes what
    /// the removal compares. Each schedule has at most one such
    /// search at a time; a tick that finds one running leaves the schedule
    /// to it, and one that finds no search permit free leaves it to a later
    /// tick ([`Self::search_permit`]).
    pub fn check_idle_schedules(&self, now: OffsetDateTime) {
        for entry in self.all_active_schedules() {
            match retention_without_search(&entry, now) {
                Some(false) => {}
                Some(true) => {
                    if remove_unchanged(&self.schedules, &entry) {
                        log_removed(&entry);
                    }
                }
                None => {
                    let schedules = Arc::clone(&self.schedules);
                    self.spawn_background(&entry, Background::IdleCheck, move |entry| {
                        if retention_expired(&entry, now) && remove_unchanged(&schedules, &entry) {
                            log_removed(&entry);
                        }
                    });
                }
            }
        }
    }

    /// Run `search` on a copy of `entry` on the blocking pool, unless the
    /// tick already has that search running for the schedule or no search
    /// permit is free. Either way the next tick asks again, so a refusal only
    /// delays what the search decides by a tick.
    fn spawn_background(
        &self,
        entry: &ScheduleEntry,
        purpose: Background,
        search: impl FnOnce(ScheduleEntry) + Send + 'static,
    ) {
        let running = ((entry.namespace_id, entry.schedule_id.clone()), purpose);
        if !self
            .background
            .send_if_modified(|searches| searches.insert(running.clone()))
        {
            return;
        }
        // Built before the permit is asked for, so a refusal releases the
        // schedule again.
        let release = BackgroundRelease {
            background: Arc::clone(&self.background),
            running,
        };
        let Ok(permit) = Arc::clone(&self.search_permits).try_acquire_owned() else {
            return;
        };
        let entry = entry.clone();
        #[cfg(test)]
        let gate = Arc::clone(&self.search_gate);
        tokio::task::spawn_blocking(move || {
            let _release = release;
            let _permit = permit;
            #[cfg(test)]
            gate.observe(|| search(entry));
            #[cfg(not(test))]
            search(entry);
        });
    }

    /// Wait until no search the tick started is running.
    #[cfg(test)]
    pub(crate) async fn background_searches_settled(&self) {
        let mut running = self.background.subscribe();
        running
            .wait_for(HashSet::is_empty)
            .await
            .expect("the store holds the sender");
    }

    /// List a namespace's schedules that satisfy `query`, ordered by schedule
    /// ID.
    pub fn list(
        &self,
        namespace_id: NamespaceId,
        page_size: usize,
        page_token: &[u8],
        query: Option<&str>,
    ) -> Result<(Vec<ScheduleEntry>, Option<Vec<u8>>), ScheduleCountError> {
        let filter = compile_optional_schedule_filter(query)?;
        let mut entries: Vec<ScheduleEntry> = self
            .schedules
            .iter()
            .filter(|entry| entry.key().0 == namespace_id)
            .filter(|entry| schedule_matches(filter.as_ref(), entry.value()))
            .map(|entry| entry.value().clone())
            .collect();
        entries.sort_by(|a, b| a.schedule_id.cmp(&b.schedule_id));
        let start = (decode_page_token(page_token).unwrap_or(0) as usize).min(entries.len());
        let limit = page_size.max(1);
        let end = (start + limit).min(entries.len());
        let next = (end < entries.len()).then(|| encode_token(end as u64));
        Ok((entries[start..end].to_vec(), next))
    }

    pub fn count(&self, namespace_id: NamespaceId) -> usize {
        self.schedules
            .iter()
            .filter(|entry| entry.key().0 == namespace_id)
            .count()
    }

    /// Count a namespace's schedules that satisfy `query`, with the same
    /// filter as [`Self::list`], so list and count always agree.
    pub fn count_schedules(
        &self,
        namespace_id: &NamespaceId,
        query: Option<&str>,
    ) -> Result<u64, ScheduleCountError> {
        let filter = compile_optional_schedule_filter(query)?;
        let count = self
            .schedules
            .iter()
            .filter(|entry| entry.key().0 == *namespace_id)
            .filter(|entry| schedule_matches(filter.as_ref(), entry.value()))
            .count();
        Ok(count as u64)
    }

    /// Every schedule, paused or not. A paused schedule still tracks its
    /// running workflows to completion and may still run manual actions.
    pub fn all_schedules(&self) -> Vec<ScheduleEntry> {
        self.schedules
            .iter()
            .map(|entry| entry.value().clone())
            .collect()
    }

    pub fn all_active_schedules(&self) -> Vec<ScheduleEntry> {
        self.schedules
            .iter()
            .filter(|entry| !entry.state.paused)
            .map(|entry| entry.value().clone())
            .collect()
    }

    /// Wait until this process may start another scheduled workflow in the
    /// namespace.
    ///
    /// Temporal applies `worker.schedulerNamespaceStartWorkflowRPS` to the
    /// scheduler's start activity (`service/worker/scheduler/activities.go:68-99`
    /// and `fx.go:116-133 @ v1.31.0`). This limiter is intentionally volatile:
    /// it controls liveness and load only, never whether an action is correct or
    /// durable.
    pub async fn acquire_start_permit(&self, namespace_id: NamespaceId) {
        let requests_per_second = schedule_namespace_start_workflow_rps();
        let interval = StdDuration::from_secs_f64(1.0 / requests_per_second);
        let now = tokio::time::Instant::now();
        let wait = {
            let mut next_start = self.next_start.lock().await;
            let next = next_start.entry(namespace_id).or_insert(now);
            let start_at = (*next).max(now);
            *next = start_at + interval;
            start_at.saturating_duration_since(now)
        };
        if !wait.is_zero() {
            tokio::time::sleep(wait).await;
        }
    }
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

fn compile_optional_schedule_filter(
    query: Option<&str>,
) -> Result<Option<ScheduleFilter>, ScheduleCountError> {
    query
        .map(str::trim)
        .filter(|query| !query.is_empty())
        .map(compile_schedule_filter)
        .transpose()
        .map_err(|error| ScheduleCountError::InvalidQuery(error.to_string()))
}

/// Evaluate a schedule query against the schedule's stored fields. The
/// query reads no next action time and no counts: v1.32.0's default
/// scheduler publishes none, so a condition on them is unknown
/// ([`ScheduleFilterTarget`]), and evaluating one never searches the spec.
fn schedule_matches(filter: Option<&ScheduleFilter>, schedule: &ScheduleEntry) -> bool {
    filter.is_none_or(|filter| {
        filter.matches(&ScheduleFilterTarget {
            schedule_id: &schedule.schedule_id.0,
            paused: schedule.state.paused,
            search_attributes: &schedule.search_attributes,
        })
    })
}

/// Whether a schedule's retention has expired by `now`, searching its spec
/// when nothing cheaper answers.
fn retention_expired(entry: &ScheduleEntry, now: OffsetDateTime) -> bool {
    retention_without_search(entry, now)
        .unwrap_or_else(|| entry.future_action_times(now, 1).is_empty())
}

/// Whether a schedule's retention has expired by `now`, or `None` when only a
/// search for its next time can tell.
///
/// A paused schedule, and one that may still take a scheduled action and has
/// a next spec time, never expire (`getRetentionExpiration`,
/// `service/worker/scheduler/workflow.go:1679-1691 @ v1.32.0`). The next time
/// is the one describe reports, searched to the last calendar year, so a
/// spec that matches no time before 2100 is idle, as v1.32.0's
/// `compiledCalendar.next` gives the zero time past `maxCalendarYear`
/// (`calendar.go:30-35, 115-161 @ v1.32.0`). A held answer to that search
/// ([`ScheduleEntry::held_future_action_times`]) or a pending wakeup of a
/// spec with exclusions answers without one.
fn retention_without_search(entry: &ScheduleEntry, now: OffsetDateTime) -> Option<bool> {
    if entry.state.paused
        || deadline_after(schedule_last_event(&entry.info), SCHEDULE_RETENTION) > now
    {
        return Some(false);
    }
    if entry.state.limited_actions && entry.state.remaining_actions <= 0 {
        return Some(true);
    }
    // An exhausted or over-excluded search has no next wakeup even for a
    // repeating spec (chasm/lib/scheduler/generator_tasks.go:146-184 @ v1.32.0).
    if !entry.spec.exclude_calendars.is_empty()
        && let Wakeup::At(time) = entry.info.search.wakeup
        && time > now
    {
        return Some(false);
    }
    entry
        .held_future_action_times(now, 1)
        .map(|times| times.is_empty())
}

/// Remove `judged` if the schedule it was copied from is unchanged.
///
/// A request that changed the schedule after the copy moved its conflict
/// token, an action taken since moved its last event, and a schedule
/// recreated under the same ID has a new create time; any of them leaves the
/// schedule for the next tick to judge again. The map's lock on the entry is
/// held across the comparison and the removal, so a removal and a change
/// cannot interleave, and a schedule judged twice is removed once.
fn remove_unchanged(
    schedules: &DashMap<ScheduleKey, ScheduleEntry>,
    judged: &ScheduleEntry,
) -> bool {
    schedules
        .remove_if(
            &(judged.namespace_id, judged.schedule_id.clone()),
            |_, current| {
                current.conflict_token == judged.conflict_token
                    && current.info.create_time == judged.info.create_time
                    && schedule_last_event(&current.info) == schedule_last_event(&judged.info)
            },
        )
        .is_some()
}

fn log_removed(entry: &ScheduleEntry) {
    tracing::info!(
        namespace_id = ?entry.namespace_id,
        schedule_id = %entry.schedule_id.0,
        "removed schedule: it had nothing left to do for the 7-day retention after its last event"
    );
}

/// Takes a search out of the tick's running searches when it ends, however
/// it ends, or when it is refused a permit.
struct BackgroundRelease {
    background: Arc<tokio::sync::watch::Sender<HashSet<(ScheduleKey, Background)>>>,
    running: (ScheduleKey, Background),
}

impl Drop for BackgroundRelease {
    fn drop(&mut self) {
        self.background.send_modify(|searches| {
            searches.remove(&self.running);
        });
    }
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
    if running_workflows.is_empty() {
        return OverlapDecision::Allow;
    }
    match policy {
        OverlapPolicy::Skip => OverlapDecision::Skip,
        OverlapPolicy::BufferOne if current_buffer_size < 1 => OverlapDecision::Buffer,
        OverlapPolicy::BufferOne => OverlapDecision::Skip,
        OverlapPolicy::BufferAll => OverlapDecision::Buffer,
        OverlapPolicy::CancelOther => OverlapDecision::CancelOther(running_workflows.to_vec()),
        OverlapPolicy::TerminateOther => {
            OverlapDecision::TerminateOther(running_workflows.to_vec())
        }
        OverlapPolicy::AllowAll => OverlapDecision::Allow,
    }
}

/// Derive the workflow id for a scheduled run.
///
/// Appending the nominal unix timestamp gives each firing a distinct id so
/// successive runs do not collide under the workflow-id reuse policy. Schedules
/// that opt into `keep_original` (e.g. to enforce a singleton run) keep the base
/// id unchanged.
pub fn schedule_workflow_id(
    base_workflow_id: &WorkflowId,
    nominal_time: OffsetDateTime,
    keep_original: bool,
) -> WorkflowId {
    if keep_original {
        return base_workflow_id.clone();
    }
    WorkflowId(format!(
        "{}-{}",
        base_workflow_id.0,
        nominal_time.unix_timestamp()
    ))
}

/// Add the two predefined attributes that link a scheduled workflow back to
/// its schedule and nominal firing time.
///
/// v1.31.0 overlays these server-owned values on every schedule action start,
/// replacing any same-named authored values
/// (`service/worker/scheduler/workflow.go:1526-1540 @ v1.31.0`).
pub fn scheduled_workflow_search_attributes(
    authored: &SearchAttributes,
    schedule_id: &ScheduleId,
    nominal_time: OffsetDateTime,
) -> SearchAttributes {
    let mut attributes = authored.clone();
    attributes.0.insert(
        "TemporalScheduledStartTime".to_string(),
        SearchAttrValue::Datetime(nominal_time),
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
    next_times(spec, now, count, &schedule_id.0).times
}

fn next_times(
    spec: &ScheduleSpec,
    now: OffsetDateTime,
    count: usize,
    seed: &str,
) -> search::Matches {
    let Some(start) = now.checked_add(Duration::nanoseconds(1)) else {
        return search::Matches::default();
    };
    search(
        spec,
        start,
        search::NO_WINDOW_END,
        seed,
        count,
        Limits::current(),
    )
}

/// Compute the first-WFT delay for a client-authored cron start.
///
/// Temporal converts `StartWorkflowExecutionRequest.cron_schedule` into
/// `FirstWorkflowTaskBackoff` before history is written
/// (`common/util.go:550 @ v1.31.0`). Tokeira uses the same observable shape by
/// feeding this delay into the existing durable delayed-start timer path.
pub fn cron_initial_backoff(cron: &str, now: OffsetDateTime) -> Result<Duration, ScheduleError> {
    // A brand-new cron start schedules from `now` itself — the scheduled anchor and
    // the reference clock coincide.
    cron_backoff_for_next_schedule(cron, now, now)
}

/// Backoff from `now` to the next cron fire, anchored on `scheduled_time`.
///
/// Mirrors v1.31.0 `GetBackoffForNextSchedule` (`common/backoff/cron.go`): starting
/// from the closing run's scheduled (execution) time, advance the schedule until the
/// first fire strictly after `now`, then round the remaining interval UP to whole
/// seconds. Anchoring on `scheduled_time` (rather than `now + interval`) keeps a run
/// that outlived one or more intervals — e.g. a cron run that hit its run timeout —
/// aligned to the schedule's phase instead of drifting by the run's lifetime.
pub fn cron_backoff_for_next_schedule(
    cron: &str,
    scheduled_time: OffsetDateTime,
    now: OffsetDateTime,
) -> Result<Duration, ScheduleError> {
    let next = if now < scheduled_time {
        scheduled_time
    } else {
        let mut candidate = cron_next(cron, scheduled_time)?;
        while candidate < now {
            candidate = cron_next(cron, candidate)?;
        }
        candidate
    };
    // roundedInterval := time.Second * Ceil(interval.Seconds()), clamped non-negative.
    let secs = (next - now).as_seconds_f64().ceil() as i64;
    Ok(Duration::seconds(secs.max(0)))
}

/// The next scheduled fire strictly after `t`, mirroring robfig's `Schedule.Next`.
///
/// `@every <duration>` drops the sub-second remainder of `t` and adds the interval
/// (robfig `ConstantDelaySchedule.Next`); standard cron advances to the next whole
/// minute after `t` and scans forward for the first calendar match.
fn cron_next(cron: &str, t: OffsetDateTime) -> Result<OffsetDateTime, ScheduleError> {
    if let Some(interval) = parse_every_descriptor(cron)? {
        let floored = t - Duration::nanoseconds(i64::from(t.nanosecond()));
        return Ok(deadline_after(floored, interval));
    }
    let spec = compile_standard_cron(cron)?;
    let next_minute = t.unix_timestamp() - i64::from(t.second()) + 60;
    let mut candidate = OffsetDateTime::from_unix_timestamp(next_minute)
        .map_err(|_| ScheduleError::InvalidArgument("invalid CronSchedule.".to_string()))?;
    let end = deadline_after(t, Duration::days(366));
    while candidate <= end {
        if calendar_matches(&spec, candidate) {
            return Ok(candidate);
        }
        let Some(next) = candidate.checked_add(Duration::minutes(1)) else {
            break;
        };
        candidate = next;
    }
    Err(ScheduleError::InvalidArgument(
        "invalid CronSchedule, no time can be found to satisfy the schedule".to_string(),
    ))
}

fn parse_every_descriptor(cron: &str) -> Result<Option<Duration>, ScheduleError> {
    let fields: Vec<_> = cron.split_whitespace().collect();
    if fields.first().copied() != Some("@every") {
        return Ok(None);
    }
    if fields.len() != 2 {
        return Err(ScheduleError::InvalidArgument(
            "invalid CronSchedule.".to_string(),
        ));
    }
    // Workflow cron uses robfig's `ParseStandard`, whose descriptors include
    // `@every <duration>` (`common/backoff/cron.go:14 @ v1.31.0`). The runtime
    // records a concrete first-WFT delay, so the interval is reduced to a
    // deterministic duration here rather than stored as parser state.
    parse_go_duration(fields[1]).map(Some)
}

fn parse_go_duration(value: &str) -> Result<Duration, ScheduleError> {
    let bytes = value.as_bytes();
    let mut index = 0;
    let mut total = Duration::ZERO;
    while index < bytes.len() {
        let start = index;
        while index < bytes.len() && bytes[index].is_ascii_digit() {
            index += 1;
        }
        if start == index {
            return Err(ScheduleError::InvalidArgument(
                "invalid CronSchedule.".to_string(),
            ));
        }
        let amount: i64 = value[start..index]
            .parse()
            .map_err(|_| ScheduleError::InvalidArgument("invalid CronSchedule.".to_string()))?;
        let unit_start = index;
        while index < bytes.len() && !bytes[index].is_ascii_digit() {
            index += 1;
        }
        let unit = &value[unit_start..index];
        let part = match unit {
            "ns" => Duration::nanoseconds(amount),
            "us" | "µs" => Duration::microseconds(amount),
            "ms" => Duration::milliseconds(amount),
            "s" => Duration::seconds(amount),
            "m" => Duration::minutes(amount),
            "h" => Duration::hours(amount),
            _ => {
                return Err(ScheduleError::InvalidArgument(
                    "invalid CronSchedule.".to_string(),
                ));
            }
        };
        total += part;
    }
    if total <= Duration::ZERO {
        return Err(ScheduleError::InvalidArgument(
            "invalid CronSchedule.".to_string(),
        ));
    }
    Ok(total)
}

fn compile_standard_cron(cron: &str) -> Result<StructuredCalendarSpec, ScheduleError> {
    let fields: Vec<_> = cron
        .split('#')
        .next()
        .unwrap_or("")
        .split_whitespace()
        .collect();
    let fields = match fields.as_slice() {
        ["@hourly"] => vec!["0", "0", "*", "*", "*", "*", "*"],
        ["@daily"] | ["@midnight"] => vec!["0", "0", "0", "*", "*", "*", "*"],
        ["@weekly"] => vec!["0", "0", "0", "*", "*", "0", "*"],
        ["@monthly"] => vec!["0", "0", "0", "1", "*", "*", "*"],
        ["@yearly"] | ["@annually"] => vec!["0", "0", "0", "1", "1", "*", "*"],
        [minute, hour, day_of_month, month, day_of_week] => {
            vec![
                "0",
                *minute,
                *hour,
                *day_of_month,
                *month,
                *day_of_week,
                "*",
            ]
        }
        _ => {
            return Err(ScheduleError::InvalidArgument(
                "invalid CronSchedule.".to_string(),
            ));
        }
    };
    Ok(StructuredCalendarSpec {
        second: parse_cron_field(fields[0], 0, 59)?,
        minute: parse_cron_field(fields[1], 0, 59)?,
        hour: parse_cron_field(fields[2], 0, 23)?,
        day_of_month: parse_cron_field(fields[3], 1, 31)?,
        month: parse_cron_field(fields[4], 1, 12)?,
        day_of_week: parse_cron_field(fields[5], 0, 6)?,
        year: parse_cron_field(fields[6], 1970, 9999)?,
        comment: cron.to_string(),
    })
}

fn parse_cron_field(value: &str, min: i32, max: i32) -> Result<Vec<Range>, ScheduleError> {
    if value == "*" {
        return Ok(vec![Range {
            start: min,
            end: max,
            step: 1,
        }]);
    }
    value
        .split(',')
        .map(|part| {
            let (base, step) = match part.split_once('/') {
                Some((base, step)) => {
                    let step = step.parse::<i32>().map_err(|_| {
                        ScheduleError::InvalidArgument("invalid CronSchedule.".to_string())
                    })?;
                    if step <= 0 {
                        return Err(ScheduleError::InvalidArgument(
                            "invalid CronSchedule.".to_string(),
                        ));
                    }
                    (base, step)
                }
                None => (part, 1),
            };
            let (start, end) = match base.split_once('-') {
                Some((start, end)) => (parse_cron_value(start)?, parse_cron_value(end)?),
                None if base == "*" => (min, max),
                None => {
                    let value = parse_cron_value(base)?;
                    (value, value)
                }
            };
            if start < min || end > max || start > end {
                return Err(ScheduleError::InvalidArgument(
                    "invalid CronSchedule.".to_string(),
                ));
            }
            Ok(Range { start, end, step })
        })
        .collect()
}

fn parse_cron_value(value: &str) -> Result<i32, ScheduleError> {
    match value.to_ascii_lowercase().as_str() {
        "sun" | "sunday" => Ok(0),
        "mon" | "monday" => Ok(1),
        "tue" | "tuesday" => Ok(2),
        "wed" | "wednesday" => Ok(3),
        "thu" | "thursday" => Ok(4),
        "fri" | "friday" => Ok(5),
        "sat" | "saturday" => Ok(6),
        "jan" | "january" => Ok(1),
        "feb" | "february" => Ok(2),
        "mar" | "march" => Ok(3),
        "apr" | "april" => Ok(4),
        "may" => Ok(5),
        "jun" | "june" => Ok(6),
        "jul" | "july" => Ok(7),
        "aug" | "august" => Ok(8),
        "sep" | "september" => Ok(9),
        "oct" | "october" => Ok(10),
        "nov" | "november" => Ok(11),
        "dec" | "december" => Ok(12),
        other => other
            .parse()
            .map_err(|_| ScheduleError::InvalidArgument("invalid CronSchedule.".to_string())),
    }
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
    .times
}

fn calendar_matches(spec: &StructuredCalendarSpec, time: OffsetDateTime) -> bool {
    field_matches(&spec.second, time.second() as i32)
        && field_matches(&spec.minute, time.minute() as i32)
        && field_matches(&spec.hour, time.hour() as i32)
        && field_matches(&spec.day_of_month, time.day() as i32)
        && field_matches(&spec.month, month_number(time.month()))
        && year_matches(&spec.year, time.year())
        && field_matches(&spec.day_of_week, weekday_number(time.weekday()))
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

/// The zone a spec's calendar fields are read in, `None` for UTC.
///
/// Create and update refuse a name [`check_schedule_time_zone`] refuses, so
/// a stored spec names a zone the database knows, UTC, or `Local`. `Local`
/// reads as UTC here, where v1.32.0 reads it as the zone of the host its
/// scheduler runs on: Tokeira does not let a schedule's times depend on the
/// host. Any other name the database does not know also reads as UTC rather
/// than stopping the schedule.
fn schedule_zone(timezone_name: &str) -> Option<chrono_tz::Tz> {
    if timezone_name.is_empty() || timezone_name == "UTC" || timezone_name == "Etc/UTC" {
        return None;
    }
    timezone_name.parse::<chrono_tz::Tz>().ok()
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
    timezone_name
        .parse::<chrono_tz::Tz>()
        .map(drop)
        .map_err(|_| format!("unknown time zone {timezone_name}"))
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

/// `time` with the offset `zone` keeps at that instant. A search resolves its
/// zone once and reads every candidate through this, rather than parsing the
/// zone's name again at each step of the walk.
fn local_time_in(time: OffsetDateTime, zone: Option<chrono_tz::Tz>) -> OffsetDateTime {
    let Some(timezone) = zone else {
        return time;
    };
    let Some(utc) = DateTime::<Utc>::from_timestamp(time.unix_timestamp(), time.nanosecond())
    else {
        return time;
    };
    let local = utc.with_timezone(&timezone);
    let offset_seconds = local.offset().fix().local_minus_utc();
    let Ok(offset) = UtcOffset::from_whole_seconds(offset_seconds) else {
        return time;
    };
    time.to_offset(offset)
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

fn month_number(month: Month) -> i32 {
    month as i32
}

fn weekday_number(weekday: Weekday) -> i32 {
    match weekday {
        Weekday::Sunday => 0,
        Weekday::Monday => 1,
        Weekday::Tuesday => 2,
        Weekday::Wednesday => 3,
        Weekday::Thursday => 4,
        Weekday::Friday => 5,
        Weekday::Saturday => 6,
    }
}

/// Spawn the schedule engine's tick loop.
///
/// Each tick evaluates the window `(last_tick, now]` so no firing between ticks
/// is missed and none is evaluated twice; `last_tick` advances only after a tick
/// completes.
pub fn run_schedule_engine<R>(
    store: Arc<ScheduleStore>,
    runtime: Arc<TokeiraRuntime<R>>,
    config: ScheduleEngineConfig,
    cancel: CancellationToken,
) -> tokio::task::JoinHandle<()>
where
    R: RunRepository + 'static,
{
    tokio::spawn(async move {
        let mut last_tick = runtime.clock().now();
        let mut ticker = tokio::time::interval(config.tick_interval);
        loop {
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = ticker.tick() => {
                    let now = runtime.clock().now();
                    evaluate_all_schedules(&store, runtime.as_ref(), last_tick, now).await;
                    last_tick = now;
                }
            }
        }
    })
}

#[derive(Clone, Debug)]
pub struct ScheduleEngineConfig {
    pub tick_interval: std::time::Duration,
}

impl Default for ScheduleEngineConfig {
    fn default() -> Self {
        Self {
            tick_interval: std::time::Duration::from_secs(1),
        }
    }
}

impl ScheduleStore {
    fn due_times(
        &self,
        entry: &ScheduleEntry,
        last_tick: OffsetDateTime,
        now: OffsetDateTime,
    ) -> Vec<OffsetDateTime> {
        // After a full update the fresh search must skip any pending action
        // before the update (service/worker/scheduler/workflow.go:711-719 @ v1.32.0).
        let start = last_tick
            .max(entry.info.create_time)
            .max(entry.info.update_time.unwrap_or(last_tick));
        if entry.spec.exclude_calendars.is_empty() {
            if entry.state.paused {
                return Vec::new();
            }
            return search(
                &entry.spec,
                start,
                now,
                &entry.jitter_seed(),
                usize::MAX,
                Limits::current(),
            )
            .times;
        }

        // A skipped range still needs the next wakeup. v1.32.0 asks
        // from its end but usually reuses a cache whose exclusion count
        // began earlier (service/worker/scheduler/workflow.go:548-596,
        // 599-662, 698-705 @ v1.32.0). Keep a pending wakeup or a walk
        // already in progress across ticks.
        let skip = entry.state.paused
            || (entry.state.limited_actions && entry.state.remaining_actions <= 0);
        let mut due = Vec::new();
        // The run this tick continues: where it began, the last instant
        // already walked, and the excluded candidates counted since it began.
        let (from, after, excluded) = match entry.info.search.wakeup {
            Wakeup::Stopped => return due,
            Wakeup::At(time) if time > now => return due,
            _ if skip && !matches!(entry.info.search.wakeup, Wakeup::Ahead { .. }) => (now, now, 0),
            Wakeup::At(time) => {
                due.push(time);
                (time, time, 0)
            }
            Wakeup::Unsearched => (start, start, 0),
            Wakeup::Ahead {
                from,
                through,
                excluded,
            } => (from, through, excluded),
        };
        let Some(first) = after.checked_add(Duration::nanoseconds(1)) else {
            return due;
        };
        // The tick walks only its own window, at most one candidate per
        // second of it; the rest of the run, which may reach the last
        // calendar year, is found on the blocking pool (`look_ahead`). Each
        // time in the window is still found here, so a due action fires on
        // the tick that reaches it whether or not the look-ahead has run.
        let matches = search::search_window(
            &entry.spec,
            first,
            now,
            &entry.jitter_seed(),
            Limits::current(),
            excluded,
        );
        // The window shows the time after it only when jitter moves a time
        // in it past its end; otherwise the run either ends in the window
        // or goes on to the look-ahead.
        let wakeup = if skip && !matches.times.is_empty() {
            // We keep just one wakeup, so after passing a time while
            // paused we restart at now. Compared with the cached walk
            // above this only changes a warning or stop if the skipped
            // exclusions straddle 86,400 or 1,209,600 across the pause.
            Wakeup::Ahead {
                from: now,
                through: now,
                excluded: 0,
            }
        } else if let Some(next) = matches.next {
            Wakeup::At(next)
        } else if matches.unfinished {
            Wakeup::Ahead {
                from: matches.times.last().copied().unwrap_or(from),
                through: now,
                excluded: matches.excluded,
            }
        } else {
            Wakeup::Stopped
        };
        // Never hold the map lock through a search. An update or
        // recreation must not inherit a stale stop. Saving a wakeup leaves
        // the client's token unchanged, so also compare the old wakeup to
        // prevent two ticks from publishing the same search and its metrics.
        let published = {
            let Some(mut current) = self
                .schedules
                .get_mut(&(entry.namespace_id, entry.schedule_id.clone()))
            else {
                return Vec::new();
            };
            if current.conflict_token != entry.conflict_token
                || current.info.create_time != entry.info.create_time
                || current.spec != entry.spec
            {
                return Vec::new();
            }
            if current.info.search.wakeup != entry.info.search.wakeup {
                // The look-ahead for the run this tick continued may have
                // answered since the tick read the schedule. Its answer lies
                // after everything earlier ticks walked, so if it falls in
                // this window it is this window's first time, and the tick,
                // having walked further, keeps its own result and fires on
                // time; otherwise it is still ahead and stands.
                let answered = matches!(
                    (entry.info.search.wakeup, current.info.search.wakeup),
                    (Wakeup::Ahead { from: run, .. }, Wakeup::At(_) | Wakeup::Stopped)
                        if run == from
                );
                if !answered || matches.times.is_empty() {
                    return Vec::new();
                }
            }
            current.info.search.wakeup = wakeup;
            matches!(wakeup, Wakeup::Ahead { .. }).then(|| current.clone())
        };
        matches.record(entry);
        if let (
            Some(published),
            Wakeup::Ahead {
                from,
                through,
                excluded,
            },
        ) = (published, wakeup)
        {
            self.spawn_look_ahead(&published, from, through, excluded);
        }
        if !skip {
            due.extend(matches.times);
        }
        due
    }

    /// Find the rest of the run after `through` on the blocking pool and
    /// publish its next time, or its stop, as the schedule's wakeup.
    ///
    /// The answer is published only while the wakeup still names the run it
    /// was searched for, the run that began after `from`, in the schedule
    /// with the same create time, update time and spec. A tick that found a
    /// time in its window, an update, a recreation or a stop the tick
    /// reached first has replaced that wakeup, so a late answer is dropped.
    /// A tick that walked more of the run meanwhile does not replace it: it
    /// found no time, so the look-ahead's next time still lies after
    /// everything it walked, and a stop the tick reached first would have
    /// replaced the wakeup. The conflict token is not compared: the action a
    /// tick takes for the time that began the run moves it, and changes
    /// nothing the search depends on.
    fn spawn_look_ahead(
        &self,
        entry: &ScheduleEntry,
        from: OffsetDateTime,
        through: OffsetDateTime,
        excluded: usize,
    ) {
        let schedules = Arc::clone(&self.schedules);
        self.spawn_background(entry, Background::LookAhead, move |entry| {
            let matches = search::look_ahead(
                &entry.spec,
                through,
                &entry.jitter_seed(),
                Limits::current(),
                excluded,
            );
            {
                let Some(mut current) =
                    schedules.get_mut(&(entry.namespace_id, entry.schedule_id.clone()))
                else {
                    return;
                };
                let same_run = matches!(
                    current.info.search.wakeup,
                    Wakeup::Ahead { from: run, .. } if run == from
                );
                if !same_run
                    || current.info.create_time != entry.info.create_time
                    || current.info.update_time != entry.info.update_time
                    || current.spec != entry.spec
                {
                    return;
                }
                current.info.search.wakeup = match matches.next {
                    Some(next) if !matches.exceeded => Wakeup::At(next),
                    _ => Wakeup::Stopped,
                };
            }
            matches.record(&entry);
        });
    }
}

/// Evaluate every active schedule for the elapsed tick window.
///
/// Running-workflow reconciliation happens first so that overlap decisions made
/// below see an up-to-date view of what is still executing — otherwise a
/// just-finished run could wrongly cause this tick's action to skip or buffer.
pub async fn evaluate_all_schedules<R>(
    store: &ScheduleStore,
    runtime: &TokeiraRuntime<R>,
    last_tick: OffsetDateTime,
    now: OffsetDateTime,
) where
    R: RunRepository + 'static,
{
    reconcile_running_workflows(store, runtime).await;
    for entry in store.all_schedules() {
        let schedule_id = entry.schedule_id.clone();
        let times = store.due_times(&entry, last_tick, now);
        for nominal_time in times {
            handle_due_action(
                store,
                runtime,
                entry.namespace_id,
                &schedule_id,
                nominal_time,
                None,
                ActionOrigin::Spec,
                now,
            )
            .await;
        }
    }
    // Judged after this tick's actions, as v1.32.0 judges retention after a
    // wake-up's actions (`service/worker/scheduler/workflow.go:360-374
    // @ v1.32.0`): an action taken now is a fresh last event. Checking every
    // tick is what wakes a schedule at its expiration, as the tick already
    // wakes it for its next action. A check that must search runs on the
    // blocking pool, so the tick does not wait for it.
    store.check_idle_schedules(now);
}

/// Process one due (or buffered/triggered) action for a schedule.
///
/// Enforces, in order: the pause and the remaining-action limit, the catchup
/// window (firings older than the window are counted as missed and dropped
/// rather than run, so a long outage cannot unleash a backlog of stale starts),
/// then the overlap policy decision. A manual action, from a trigger or a
/// backfill, skips all three gates: v1.32.0 allows it whatever the schedule's
/// state and never measures it against the catchup window
/// (`canTakeScheduledAction`, `processTimeRange`,
/// `service/worker/scheduler/workflow.go:727, 750-753 @ v1.32.0`). An action
/// the pause or the limit refuses is dropped, as v1.32.0 drops a buffered start
/// it cannot take (`:1388-1414`). Only an action the spec produces now is
/// measured against the catchup window: one released from the buffer passed
/// that check when it was produced, and v1.32.0's `processBuffer` does not
/// measure it again however long it waited (`:1376-1414`).
// One action's identity, its overrides and the clock: grouping them in a struct
// would add a type every caller fills in once.
#[allow(clippy::too_many_arguments)]
pub async fn handle_due_action<R>(
    store: &ScheduleStore,
    runtime: &TokeiraRuntime<R>,
    namespace_id: NamespaceId,
    schedule_id: &ScheduleId,
    nominal_time: OffsetDateTime,
    overlap_override: Option<OverlapPolicy>,
    origin: ActionOrigin,
    now: OffsetDateTime,
) where
    R: RunRepository + 'static,
{
    let Ok(entry) = store.describe(namespace_id, schedule_id) else {
        return;
    };
    let manual = origin == ActionOrigin::Manual;
    if !manual
        && (entry.state.paused
            || (entry.state.limited_actions && entry.state.remaining_actions <= 0))
    {
        return;
    }
    if origin == ActionOrigin::Spec && now - nominal_time > entry.policies.catchup_window {
        let _ = store.record(namespace_id, schedule_id, |current| {
            current.info.missed_catchup_window += 1;
        });
        return;
    }
    let policy = overlap_override.unwrap_or(entry.policies.overlap_policy);
    match decide_overlap(
        policy,
        &entry.info.running_workflows,
        entry.info.buffered_actions.len(),
    ) {
        OverlapDecision::Allow => {
            let _ = trigger_schedule_action(
                store,
                runtime,
                namespace_id,
                schedule_id,
                nominal_time,
                now,
                manual,
            )
            .await;
        }
        OverlapDecision::Skip => {
            let _ = store.record(namespace_id, schedule_id, |current| {
                current.info.overlap_skipped += 1;
            });
        }
        OverlapDecision::Buffer => {
            let _ = store.record(namespace_id, schedule_id, |current| {
                // BufferOne keeps only the newest pending action: evict the
                // existing one (counting it as dropped) before pushing this one.
                if policy == OverlapPolicy::BufferOne && !current.info.buffered_actions.is_empty() {
                    current.info.buffered_actions.pop_front();
                    current.info.buffer_dropped += 1;
                }
                current.info.buffered_actions.push_back(BufferedAction {
                    nominal_time,
                    overlap_policy_override: overlap_override,
                    manual,
                });
            });
        }
        OverlapDecision::CancelOther(workflows) => {
            // Cancel is best-effort and asynchronous: clear the running set and
            // let the next action start once those runs actually wind down.
            cancel_workflows(
                runtime,
                &workflows,
                schedule_request_context(now, runtime.identities().as_ref()),
            )
            .await;
            let _ = store.record(namespace_id, schedule_id, |current| {
                current.info.running_workflows.clear();
            });
        }
        OverlapDecision::TerminateOther(workflows) => {
            // Terminate is immediate, so unlike Cancel we start the new action
            // in the same pass once the prior runs are torn down.
            terminate_workflows(
                runtime,
                &workflows,
                schedule_request_context(now, runtime.identities().as_ref()),
            )
            .await;
            let _ = store.record(namespace_id, schedule_id, |current| {
                current.info.running_workflows.clear();
            });
            let _ = trigger_schedule_action(
                store,
                runtime,
                namespace_id,
                schedule_id,
                nominal_time,
                now,
                manual,
            )
            .await;
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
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

/// Refresh each schedule's running-workflow set against durable run state, then
/// react to completions.
///
/// This is how the engine learns a scheduled run has ended: it loads each
/// tracked run and keeps only those still `Running`. When a run completes it may
/// trigger `pause_on_failure`, and if the schedule is now idle it releases one
/// buffered action — buffered work is replayed on completion, not on the timer
/// tick, so overlap guarantees hold.
pub async fn reconcile_running_workflows<R>(store: &ScheduleStore, runtime: &TokeiraRuntime<R>)
where
    R: RunRepository + 'static,
{
    // Every schedule, the paused ones included: v1.32.0 records a scheduled
    // workflow's completion and removes it from the running set whether or
    // not the schedule is paused (`service/worker/scheduler/workflow.go:900-921
    // @ v1.32.0`).
    for entry in store.all_schedules() {
        if entry.info.running_workflows.is_empty() {
            continue;
        }
        let mut finished = Vec::new();
        let mut completed = Vec::new();
        for workflow in &entry.info.running_workflows {
            match load_chain_latest_run(runtime, workflow).await {
                Some(state) if state.status.is_open() => continue,
                Some(state) => completed.push(CompletedWorkflowObservation {
                    workflow_id: workflow.workflow_id.clone(),
                    run_id: workflow.run_id,
                    status: state.status,
                    result: state.close_result,
                    failure: state.close_failure,
                }),
                None => {}
            }
            finished.push(workflow.clone());
        }
        let any_completed = !finished.is_empty();
        if !any_completed {
            // Nothing finished, so there is nothing to record, and the
            // schedule is left exactly as a client last read it.
            continue;
        }
        let mut buffered_to_run = Vec::new();
        let _ = store.record(entry.namespace_id, &entry.schedule_id, |current| {
            // Remove only the runs seen to finish. A run an action started
            // while these were being loaded is still running and stays.
            current
                .info
                .running_workflows
                .retain(|workflow| !finished.contains(workflow));
            apply_completed_workflows(current, &completed);
            // The first failed or timed-out run pauses the schedule; a paused
            // schedule keeps its notes (`workflow.go:923-938 @ v1.32.0`).
            if current.policies.pause_on_failure
                && !current.state.paused
                && let Some(note) = completed.iter().find_map(pause_on_failure_note)
            {
                current.state.paused = true;
                current.state.notes = note;
            }
            // Only release a buffered action once the schedule is fully idle, so
            // buffering never lets two runs overlap. On a paused schedule a
            // released manual action still runs and any other is dropped
            // (`handle_due_action`).
            if any_completed
                && current.info.running_workflows.is_empty()
                && let Some(buffered) = current.info.buffered_actions.pop_front()
            {
                buffered_to_run.push(buffered);
            }
        });
        for buffered in buffered_to_run {
            handle_due_action(
                store,
                runtime,
                entry.namespace_id,
                &entry.schedule_id,
                buffered.nominal_time,
                buffered.overlap_policy_override,
                buffered.origin(),
                runtime.clock().now(),
            )
            .await;
        }
    }
}

/// Load the latest run of the execution chain a scheduled start began, or
/// `None` when the started run cannot be loaded.
///
/// v1.32.0's scheduler watches a start by its workflow ID and first execution
/// run ID: it reads the workflow's current run and takes that run's status if
/// it belongs to the same chain (`service/worker/scheduler/activities.go:116-147,
/// workflow.go:1609, 1636 @ v1.32.0`). A continued-as-new or reset run
/// therefore keeps the schedule's action running, and the action completes with
/// the chain's last run. A run belongs to the chain when its chain root, the
/// first run it descends from by continue-as-new or reset, is the started run's.
/// An unrelated later run under the same workflow ID has its own root, so the
/// started run's own state decides.
async fn load_chain_latest_run<R>(
    runtime: &TokeiraRuntime<R>,
    workflow: &WorkflowExecution,
) -> Option<tokeira_kernel::WorkflowState>
where
    R: RunRepository + 'static,
{
    let LoadedRun::Existing(started) = runtime.repo().load_run(workflow.run_key).await.ok()? else {
        return None;
    };
    if started.status.is_open() {
        return Some(started);
    }
    let latest_key = runtime
        .repo()
        .find_latest_run(workflow.namespace_id, &workflow.workflow_id)
        .await
        .ok()
        .flatten()
        .filter(|key| *key != workflow.run_key);
    if let Some(latest_key) = latest_key
        && let Ok(LoadedRun::Existing(latest)) = runtime.repo().load_run(latest_key).await
        && chain_root(&latest) == chain_root(&started)
    {
        return Some(latest);
    }
    Some(started)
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

/// Start the workflow for one firing and record the outcome on the schedule.
///
/// Uses `conflict_policy = Fail` so a stale duplicate id does not silently
/// attach to an existing run. A started workflow is recorded as a `Running`
/// recent action and tracked, so `reconcile_running_workflows` and the
/// overlap policy see it. `nominal_time` is the scheduled instant;
/// `actual_time` is when the engine actually fired it (they differ on catchup).
///
/// A start that fails records nothing: no recent action, no action count,
/// no running workflow. v1.32.0's scheduler logs the error and moves to the
/// next start (`processBuffer`, `service/worker/scheduler/workflow.go:1414-1430
/// @ v1.32.0`). It takes one of a limited schedule's remaining actions, and
/// moves the conflict token, before it starts the workflow, so a scheduled
/// start uses an action whether or not it then starts
/// (`canTakeScheduledAction`, `:751-773`). A `manual` start, from a trigger or
/// a backfill, leaves `remaining_actions` alone, as v1.32.0 takes an action
/// only for one the schedule's spec produced.
pub async fn trigger_schedule_action<R>(
    store: &ScheduleStore,
    runtime: &TokeiraRuntime<R>,
    namespace_id: NamespaceId,
    schedule_id: &ScheduleId,
    nominal_time: OffsetDateTime,
    actual_time: OffsetDateTime,
    manual: bool,
) -> Result<(), ScheduleError>
where
    R: RunRepository + 'static,
{
    let entry = store.describe(namespace_id, schedule_id)?;
    let workflow_id = schedule_workflow_id(
        &entry.action.start_workflow.workflow_id,
        nominal_time,
        entry.policies.keep_original_workflow_id,
    );
    let run_id = RunId(runtime.identities().next_uuid());
    let run_key = RunKey::derive(namespace_id, &workflow_id, run_id);
    let (workflow_execution_timeout, workflow_run_timeout) =
        crate::timeout::resolve_workflow_start_timeouts(
            entry.action.start_workflow.workflow_execution_timeout,
            entry.action.start_workflow.workflow_run_timeout,
        );
    let request = StartRequest {
        advice_policy: crate::runtime::continue_as_new_advice_policy(),
        run_key,
        namespace_id,
        workflow_id: workflow_id.clone(),
        run_id,
        workflow_type: entry.action.start_workflow.workflow_type.clone(),
        task_queue: entry.action.start_workflow.task_queue.clone(),
        input: entry.action.start_workflow.input.clone(),
        header: entry.action.start_workflow.header.clone(),
        memo: entry.action.start_workflow.memo.clone(),
        search_attributes: scheduled_workflow_search_attributes(
            &entry.action.start_workflow.search_attributes,
            schedule_id,
            nominal_time,
        ),
        workflow_execution_timeout,
        workflow_run_timeout,
        workflow_task_timeout: entry
            .action
            .start_workflow
            .workflow_task_timeout
            .unwrap_or(Duration::seconds(10)),
        retry_policy: entry
            .action
            .start_workflow
            .retry_policy
            .clone()
            .map(crate::retry::workflow_retry_policy_with_defaults),
        conflict_policy: WorkflowIdConflictPolicy::Fail,
        reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
        // A Schedule action starts a fresh execution (Initiator UNSPECIFIED).
        initiator: None,
        deployment: None,
        build_id: None,
        versioning_override: None,
        workflow_start_delay: None,
        completion_callbacks: Vec::new(),
        user_metadata: entry.action.start_workflow.user_metadata.clone(),
        links: Vec::new(),
        on_conflict_options: None,
        priority: None,
        attempt: 1,
        continued_execution_run_id: None,
        first_execution_run_id: Some(run_id),
        parent_run_key: None,
        parent_workflow_id: None,
        parent_run_id: None,
        parent_namespace_id: None,
        parent_namespace_name: None,
        parent_initiated_event_id: 0,
        root_workflow_id: None,
        root_run_id: None,
        original_execution_run_id: Some(run_id),
        continued_failure: entry.continued_failure.clone(),
        last_completion_result: entry.last_completion_result.clone(),
        first_run_started_at: None,
        request: RequestContext {
            request_id: RequestId(runtime.identities().next_uuid().to_string()),
            caller_identity: Some("schedule-engine".to_string()),
            principal: None,
            received_at: actual_time,
        },
        now: actual_time,
        client_cron_schedule: None,
        // A Schedule firing is not a Workflow Cron execution. v1.31.0's
        // scheduler starts an ordinary workflow and records schedule linkage in
        // search attributes/action bookkeeping, never in `cron_schedule`
        // (`service/worker/scheduler/workflow.go @ v1.31.0`).
        cron_schedule: None,
        eager_execution_accepted: false,
        reserved_poller_identity: None,
        inherited_versioning_info: None,
    };

    store.acquire_start_permit(namespace_id).await;
    let outcome = runtime.start_workflow_with_policy(request).await;
    let started = match outcome {
        // A retried start deduped to the running incumbent is an idempotent
        // success.
        Ok(
            StartWorkflowResult::Started {
                run_key, run_id, ..
            }
            | StartWorkflowResult::Deduped {
                run_key, run_id, ..
            },
        ) => Some(WorkflowExecution {
            namespace_id,
            workflow_id,
            run_id,
            run_key,
        }),
        // An existing run under the ID refuses the start, as v1.32.0's start
        // fails with `WorkflowExecutionAlreadyStarted`.
        Ok(StartWorkflowResult::UsedExisting { .. } | StartWorkflowResult::Rejected { .. })
        | Err(_) => None,
    };
    let _ = store.record(namespace_id, schedule_id, |current| {
        if current.state.limited_actions && !manual {
            current.state.remaining_actions -= 1;
        }
        let Some(workflow) = started else {
            return;
        };
        current.info.running_workflows.push(workflow.clone());
        current.info.action_count += 1;
        current.info.recent_actions.push(ScheduleActionResult {
            schedule_time: nominal_time,
            actual_time,
            start_workflow_result: Some(workflow),
            start_workflow_status: WorkflowExecutionStatus::Running,
        });
        if current.info.recent_actions.len() > 10 {
            current.info.recent_actions.remove(0);
        }
    });
    Ok(())
}

pub async fn cancel_workflows<R>(
    runtime: &TokeiraRuntime<R>,
    workflows: &[WorkflowExecution],
    request: RequestContext,
) where
    R: RunRepository + 'static,
{
    for workflow in workflows {
        let _ = runtime
            .cancel_workflow(
                ExecutionRef {
                    namespace_id: workflow.namespace_id,
                    workflow_id: workflow.workflow_id.clone(),
                    run_id: Some(workflow.run_id),
                },
                CancelRequest {
                    first_execution_run_id: None,
                    reason: "schedule overlap policy".to_string(),
                    external_initiator: None,
                    external_initiated_event_id: 0,
                    links: Vec::new(),
                    request: request.clone(),
                    now: runtime.clock().now(),
                },
            )
            .await;
    }
}

pub async fn terminate_workflows<R>(
    runtime: &TokeiraRuntime<R>,
    workflows: &[WorkflowExecution],
    request: RequestContext,
) where
    R: RunRepository + 'static,
{
    for workflow in workflows {
        let _ = runtime
            .terminate_workflow(
                ExecutionRef {
                    namespace_id: workflow.namespace_id,
                    workflow_id: workflow.workflow_id.clone(),
                    run_id: Some(workflow.run_id),
                },
                TerminateRequest {
                    first_execution_run_id: None,
                    reason: "schedule overlap policy".to_string(),
                    details: Some(Payloads::default()),
                    identity: request.caller_identity.clone().unwrap_or_default(),
                    links: Vec::new(),
                    request: request.clone(),
                    now: runtime.clock().now(),
                },
            )
            .await;
    }
}

fn schedule_request_context(
    now: OffsetDateTime,
    identities: &dyn tokeira_types::IdentitySource,
) -> RequestContext {
    RequestContext {
        request_id: RequestId(identities.next_uuid().to_string()),
        caller_identity: Some("schedule-engine".to_string()),
        principal: None,
        received_at: now,
    }
}

// Conflict tokens and list page tokens are both opaque big-endian u64 cursors,
// so they share one codec: a conflict token is just a monotonically advancing
// version counter, and a page token is an offset into the sorted listing.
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
    encode_token(decode_page_token(token).unwrap_or(0).saturating_add(1))
}

fn decode_page_token(token: &[u8]) -> Option<u64> {
    if token.is_empty() {
        return Some(0);
    }
    let bytes: [u8; 8] = token.try_into().ok()?;
    Some(u64::from_be_bytes(bytes))
}

#[cfg(test)]
mod tests {
    mod idle_checks;
    mod look_ahead;
    mod rare_calendars;
    mod search_limit;

    use super::*;
    use proptest::prelude::*;
    use tokeira_storage::{InMemoryStore, RunRepository};
    use tokeira_types::SearchAttrValue;

    /// Watches the searches a store's tick hands to the blocking pool, its
    /// idle checks and look-aheads: counts the next-time searches they make,
    /// which the thread-local probe of the test's own thread cannot see,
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
        pub(super) fn observe(&self, search: impl FnOnce()) {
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
            match recorder {
                Some(recorder) => metrics::with_local_recorder(&*recorder, search),
                None => search(),
            }
            self.searches.fetch_add(
                search::probe::NEXT_TIME_SEARCHES.get() - before,
                std::sync::atomic::Ordering::SeqCst,
            );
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

    impl ScheduleStore {
        pub(super) fn with_search_gate(gate: Arc<SearchGate>) -> Self {
            Self {
                search_gate: gate,
                ..Self::default()
            }
        }

        pub(super) fn with_search_gate_and_bound(gate: Arc<SearchGate>, bound: usize) -> Self {
            Self {
                search_gate: gate,
                search_permits: Arc::new(tokio::sync::Semaphore::new(bound)),
                ..Self::default()
            }
        }

        /// The next-time searches the store's tick has made on the blocking
        /// pool.
        pub(super) fn background_next_time_searches(&self) -> u64 {
            self.search_gate
                .searches
                .load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    fn make_runtime(store: Arc<InMemoryStore>) -> TokeiraRuntime<InMemoryStore> {
        TokeiraRuntime::new(
            store,
            1,
            crate::LaneConfig::default(),
            crate::TimerScannerConfig::default(),
            crate::WorkflowTimeoutScannerConfig::default(),
        )
    }

    async fn shutdown(runtime: &mut TokeiraRuntime<InMemoryStore>) {
        let _ = runtime.shutdown_timer_scanner().await;
        let _ = runtime.shutdown_workflow_timeout_scanner().await;
        let _ = runtime.shutdown_wft_timeout_scanner().await;
        let _ = runtime.shutdown_activity_timeout_scanner().await;
        let _ = runtime.shutdown_nexus_timeout_scanner().await;
        let _ = runtime.shutdown_control_loop().await;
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
                    phase: Duration::ZERO,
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
                phase: Duration::ZERO,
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
                phase: Duration::ZERO,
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
        let mut runtime = make_runtime(Arc::new(InMemoryStore::default()));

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
        shutdown(&mut runtime).await;
    }

    #[tokio::test]
    async fn catchup_window_triggers_recent() {
        let store = ScheduleStore::new();
        let mut entry = sample_entry("catchup-recent");
        entry.policies.catchup_window = Duration::seconds(30);
        let namespace_id = entry.namespace_id;
        let schedule_id = entry.schedule_id.clone();
        store.create(entry).expect("create");
        let mut runtime = make_runtime(Arc::new(InMemoryStore::default()));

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
        shutdown(&mut runtime).await;
    }

    #[tokio::test]
    async fn limited_actions_stops_at_zero() {
        let store = ScheduleStore::new();
        let mut entry = sample_entry("limited");
        entry.state.limited_actions = true;
        entry.state.remaining_actions = 0;
        let namespace_id = entry.namespace_id;
        let schedule_id = entry.schedule_id.clone();
        store.create(entry).expect("create");
        let mut runtime = make_runtime(Arc::new(InMemoryStore::default()));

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
        shutdown(&mut runtime).await;
    }

    // v1.32.0 reads a run it cannot find as status UNSPECIFIED, which is not a
    // failure: the run leaves the running set and the schedule stays unpaused
    // (`service/worker/scheduler/activities.go:134-138 @ v1.32.0`).
    #[tokio::test]
    async fn a_run_that_cannot_be_loaded_leaves_without_pausing() {
        let store = ScheduleStore::new();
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
        let mut runtime = make_runtime(Arc::new(InMemoryStore::default()));

        reconcile_running_workflows(&store, &runtime).await;

        let stored = store
            .describe(namespace_id, &schedule_id)
            .expect("describe");
        assert!(!stored.state.paused);
        assert!(stored.state.notes.is_empty());
        assert!(stored.info.running_workflows.is_empty());
        shutdown(&mut runtime).await;
    }

    #[tokio::test]
    async fn an_action_leaves_the_update_time_alone() {
        let store = ScheduleStore::new();
        let entry = sample_entry("action-update-time");
        let namespace_id = entry.namespace_id;
        let schedule_id = entry.schedule_id.clone();
        store.create(entry).expect("create");
        let mut runtime = make_runtime(Arc::new(InMemoryStore::default()));
        let fire = |at: i64| {
            trigger_schedule_action(
                &store,
                &runtime,
                namespace_id,
                &schedule_id,
                OffsetDateTime::UNIX_EPOCH + Duration::seconds(at),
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
        shutdown(&mut runtime).await;
    }

    #[tokio::test]
    async fn engine_uses_start_workflow_path() {
        let store = ScheduleStore::new();
        let entry = sample_entry("engine-start");
        let namespace_id = entry.namespace_id;
        let schedule_id = entry.schedule_id.clone();
        store.create(entry).expect("create");
        let repo = Arc::new(InMemoryStore::default());
        let mut runtime = make_runtime(repo.clone());

        trigger_schedule_action(
            &store,
            &runtime,
            namespace_id,
            &schedule_id,
            OffsetDateTime::UNIX_EPOCH,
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
        shutdown(&mut runtime).await;
    }

    #[tokio::test]
    async fn delete_stops_engine_evaluation() {
        let store = ScheduleStore::new();
        let entry = sample_entry("deleted");
        let namespace_id = entry.namespace_id;
        let schedule_id = entry.schedule_id.clone();
        store.create(entry).expect("create");
        store.delete(namespace_id, &schedule_id).expect("delete");
        let mut runtime = make_runtime(Arc::new(InMemoryStore::default()));

        evaluate_all_schedules(
            &store,
            &runtime,
            OffsetDateTime::UNIX_EPOCH,
            OffsetDateTime::UNIX_EPOCH + Duration::seconds(60),
        )
        .await;

        assert!(store.describe(namespace_id, &schedule_id).is_err());
        shutdown(&mut runtime).await;
    }

    #[tokio::test]
    async fn engine_never_fires_a_pre_creation_boundary() {
        let store = ScheduleStore::new();
        let mut entry = sample_entry("created-between-ticks");
        entry.spec.intervals[0].interval = Duration::seconds(5);
        entry.info.create_time = OffsetDateTime::UNIX_EPOCH + Duration::seconds(3);
        let namespace_id = entry.namespace_id;
        let schedule_id = entry.schedule_id.clone();
        store.create(entry).expect("create");
        let mut runtime = make_runtime(Arc::new(InMemoryStore::default()));

        evaluate_all_schedules(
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
        shutdown(&mut runtime).await;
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

    #[test]
    fn an_exhausted_schedule_expires_seven_days_after_its_last_action() {
        let store = ScheduleStore::new();
        let entry = exhausted_entry("exhausted");
        let (namespace_id, schedule_id) = keys(&entry);
        store.create(entry).expect("create");

        assert!(
            store
                .remove_expired(day(8) - Duration::seconds(1))
                .is_empty()
        );
        assert_eq!(
            store.remove_expired(day(8)),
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

    #[test]
    fn used_up_limited_actions_expire_seven_days_after_the_last_action() {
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
                .is_empty()
        );
        assert_eq!(
            store.remove_expired(day(9)),
            vec![(namespace_id, schedule_id)]
        );
    }

    #[test]
    fn a_schedule_that_can_still_fire_or_is_paused_never_expires() {
        let store = ScheduleStore::new();
        let open = sample_entry("open-interval");
        let mut paused = exhausted_entry("paused");
        paused.state.paused = true;
        store.create(open).expect("create");
        store.create(paused).expect("create");

        assert!(store.remove_expired(day(400)).is_empty());
        assert!(store.remove_expired(day(800)).is_empty());
    }

    #[test]
    fn an_update_before_the_expiration_moves_it() {
        let store = ScheduleStore::new();
        let entry = exhausted_entry("updated");
        let (namespace_id, schedule_id) = keys(&entry);
        let token = store.create(entry).expect("create");
        store
            .update(namespace_id, &schedule_id, &token, |entry| {
                entry.info.update_time = Some(day(4));
            })
            .expect("update");

        assert!(store.remove_expired(day(8)).is_empty());
        assert!(
            store
                .remove_expired(day(11) - Duration::seconds(1))
                .is_empty()
        );
        assert_eq!(
            store.remove_expired(day(11)),
            vec![(namespace_id, schedule_id)]
        );
    }

    // The spec's example: a schedule whose only calendar date passed at 10:00
    // on 1 May is gone at 10:00 on 8 May.
    #[test]
    fn a_passed_calendar_date_expires_seven_days_later() {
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
                .is_empty()
        );
        assert_eq!(
            store.remove_expired(at(Month::May, 8, 10)),
            vec![(namespace_id, schedule_id)]
        );
    }

    #[tokio::test]
    async fn a_backfilled_action_is_a_fresh_last_event() {
        let store = ScheduleStore::new();
        let entry = exhausted_entry("backfilled");
        let (namespace_id, schedule_id) = keys(&entry);
        store.create(entry).expect("create");
        let mut runtime = make_runtime(Arc::new(InMemoryStore::default()));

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

        assert!(
            store
                .remove_expired(day(13) - Duration::seconds(1))
                .is_empty()
        );
        assert_eq!(
            store.remove_expired(day(13)),
            vec![(namespace_id, schedule_id)]
        );
        shutdown(&mut runtime).await;
    }

    #[tokio::test]
    async fn the_engine_removes_a_loaded_schedule_on_its_first_tick_past_the_expiration() {
        let before = ScheduleStore::new();
        let entry = exhausted_entry("loaded");
        let (namespace_id, schedule_id) = keys(&entry);
        before.create(entry).expect("create");
        let after = ScheduleStore::new();
        for entry in before.all_schedules() {
            after.create(entry).expect("reload");
        }
        let mut runtime = make_runtime(Arc::new(InMemoryStore::default()));

        evaluate_all_schedules(
            &after,
            &runtime,
            day(8) - Duration::seconds(2),
            day(8) - Duration::seconds(1),
        )
        .await;
        assert!(after.describe(namespace_id, &schedule_id).is_ok());
        evaluate_all_schedules(&after, &runtime, day(8) - Duration::seconds(1), day(8)).await;
        after.background_searches_settled().await;
        assert_eq!(
            after.describe(namespace_id, &schedule_id),
            Err(ScheduleError::NotFound)
        );
        shutdown(&mut runtime).await;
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
                    phase: Duration::ZERO,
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
                    phase: Duration::ZERO,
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
        fn prop_schedule_workflow_id_is_deterministic(base in "[a-z][a-z0-9]{0,12}", ts in 0i64..100_000) {
            let workflow_id = WorkflowId(base);
            let nominal = OffsetDateTime::UNIX_EPOCH + Duration::seconds(ts);
            prop_assert_eq!(
                schedule_workflow_id(&workflow_id, nominal, true),
                workflow_id.clone()
            );
            let generated = schedule_workflow_id(&workflow_id, nominal, false);
            prop_assert_eq!(generated.clone(), schedule_workflow_id(&workflow_id, nominal, false));
            prop_assert_ne!(generated, workflow_id);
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
            let store = ScheduleStore::new();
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
                overlap_policy_override: Some(OverlapPolicy::AllowAll),
                manual,
            });
            let namespace_id = entry.namespace_id;
            let schedule_id = entry.schedule_id.clone();
            store.create(entry).expect("create");
            let mut runtime = make_runtime(Arc::new(InMemoryStore::default()));

            reconcile_running_workflows(&store, &runtime).await;

            let stored = store
                .describe(namespace_id, &schedule_id)
                .expect("describe");
            assert!(stored.info.buffered_actions.is_empty());
            assert_eq!(stored.info.action_count, i64::from(manual));
            assert_eq!(stored.info.running_workflows.len(), usize::from(manual));
            assert_eq!(stored.state.remaining_actions, 0);
            assert!(stored.state.paused);
            shutdown(&mut runtime).await;
        }
    }

    // A manual action that the overlap policy buffers keeps its flag.
    #[tokio::test]
    async fn a_buffered_manual_action_keeps_its_flag() {
        let store = ScheduleStore::new();
        let mut entry = sample_entry("buffer-flag");
        entry.state.paused = true;
        entry
            .info
            .running_workflows
            .push(phantom_run(entry.namespace_id));
        let namespace_id = entry.namespace_id;
        let schedule_id = entry.schedule_id.clone();
        store.create(entry).expect("create");
        let mut runtime = make_runtime(Arc::new(InMemoryStore::default()));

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
                overlap_policy_override: Some(OverlapPolicy::BufferAll),
                manual: true,
            }]
        );
        assert_eq!(stored.info.missed_catchup_window, 0);
        shutdown(&mut runtime).await;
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
                let store = ScheduleStore::new();
                let mut entry = sample_entry("manual-prop");
                entry.state.paused = paused;
                entry.state.limited_actions = limited;
                entry.state.remaining_actions = remaining;
                entry.policies.catchup_window = Duration::seconds(catchup_seconds);
                let namespace_id = entry.namespace_id;
                let schedule_id = entry.schedule_id.clone();
                store.create(entry).expect("create");
                let mut runtime = make_runtime(Arc::new(InMemoryStore::default()));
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
                assert_eq!(stored.info.running_workflows.len(), actions);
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
                shutdown(&mut runtime).await;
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

    async fn complete_next_task(
        runtime: &TokeiraRuntime<InMemoryStore>,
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
        let store = ScheduleStore::new();
        let mut entry = sample_entry("chain");
        entry.policies.pause_on_failure = true;
        let namespace_id = entry.namespace_id;
        let schedule_id = entry.schedule_id.clone();
        let task_queue = entry.action.start_workflow.task_queue.clone();
        store.create(entry).expect("create");
        let mut runtime = make_runtime(Arc::new(InMemoryStore::default()));

        trigger_schedule_action(
            &store,
            &runtime,
            namespace_id,
            &schedule_id,
            OffsetDateTime::UNIX_EPOCH,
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

        complete_next_task(&runtime, namespace_id, &task_queue, |state| {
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
        shutdown(&mut runtime).await;
    }

    // A terminated run does not pause a pause-on-failure schedule
    // (`service/worker/scheduler/workflow.go:204, 923-928 @ v1.32.0`).
    #[tokio::test]
    async fn a_terminated_run_does_not_pause_the_schedule() {
        let store = ScheduleStore::new();
        let mut entry = sample_entry("terminated");
        entry.policies.pause_on_failure = true;
        let namespace_id = entry.namespace_id;
        let schedule_id = entry.schedule_id.clone();
        store.create(entry).expect("create");
        let mut runtime = make_runtime(Arc::new(InMemoryStore::default()));
        trigger_schedule_action(
            &store,
            &runtime,
            namespace_id,
            &schedule_id,
            OffsetDateTime::UNIX_EPOCH,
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
        shutdown(&mut runtime).await;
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
        let mut runtime = make_runtime(Arc::new(InMemoryStore::default()));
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
        shutdown(&mut runtime).await;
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
