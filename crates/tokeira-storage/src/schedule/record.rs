//! What a schedule's row stores, as three documents.
//!
//! - [`ScheduleRecord`] is everything a node needs to go on driving the schedule. Only the
//!   node that holds the lease writes it, except when the schedule is created.
//! - [`ScheduleInbox`] is what requests have asked for and that node hasn't taken yet.
//!   Any node writes it.
//! - [`ScheduleListing`] is what a list shows and what its filters read.
//!
//! These types are apart from the scheduler's own, because rows outlive the code that
//! wrote them. Postcard stores fields and variants by position, so none of these may be
//! reordered, and a new field needs a new layout. The executor, the watchers, the permits,
//! the warnings given and the answers held for a describe are not stored: a node makes them
//! again.

use std::collections::{BTreeMap, VecDeque};

use serde::{Deserialize, Serialize};
use time::{Duration, OffsetDateTime};
use tokeira_kernel::{Priority, UserMetadata};
use tokeira_types::{
    Headers, Memo, NamespaceId, Payload, Payloads, RequestId, RetryPolicy, RunId, RunKey,
    SearchAttributes, TaskQueueName, WorkflowId, WorkflowType,
};

use super::values::{LargeValue, StoredValue};

/// The most triggers, and the most ranges, that wait for the node that drives a schedule.
/// The scheduler's buffer has the same limit, so nothing beyond it could be admitted.
pub const SCHEDULE_INBOX_LIMIT: usize = 1000;

/// How many patch and update request IDs a schedule remembers.
pub const SCHEDULE_REQUEST_LIMIT: usize = 64;

/// When a schedule fires.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScheduleSpec {
    /// The calendars, with every default filled in.
    pub structured_calendars: Vec<StructuredCalendarSpec>,
    /// The fixed intervals.
    pub intervals: Vec<IntervalSpec>,
    /// The times left out.
    pub exclude_calendars: Vec<StructuredCalendarSpec>,
    /// No time before this one.
    pub start_time: Option<OffsetDateTime>,
    /// No time after this one.
    pub end_time: Option<OffsetDateTime>,
    /// The longest random delay.
    pub jitter: Option<Duration>,
    /// The zone that the calendars are read in.
    pub timezone_name: String,
    /// The zone file a caller supplied.
    pub timezone_data: Vec<u8>,
}

/// One calendar of a [`ScheduleSpec`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StructuredCalendarSpec {
    /// 0 to 59.
    pub second: Vec<ScheduleRange>,
    /// 0 to 59.
    pub minute: Vec<ScheduleRange>,
    /// 0 to 23.
    pub hour: Vec<ScheduleRange>,
    /// 1 to 31.
    pub day_of_month: Vec<ScheduleRange>,
    /// 1 to 12.
    pub month: Vec<ScheduleRange>,
    /// Empty for every year.
    pub year: Vec<ScheduleRange>,
    /// 0 to 6, from Sunday.
    pub day_of_week: Vec<ScheduleRange>,
    /// The caller's words.
    pub comment: String,
}

/// The values from `start` to `end`, `step` apart.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScheduleRange {
    /// The first value.
    pub start: i32,
    /// The last value it may take.
    pub end: i32,
    /// The distance between two values.
    pub step: i32,
}

/// One interval of a [`ScheduleSpec`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IntervalSpec {
    /// The time between two actions.
    pub interval: Duration,
    /// The offset. One that was left out describes differently from zero.
    pub phase: Option<Duration>,
}

/// The workflow a schedule starts.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StartWorkflowAction {
    /// The workflow ID, before the time is added to it.
    pub workflow_id: WorkflowId,
    /// The workflow type.
    pub workflow_type: WorkflowType,
    /// The task queue.
    pub task_queue: TaskQueueName,
    /// The input.
    pub input: Payloads,
    /// The headers.
    pub header: Option<Headers>,
    /// The execution timeout.
    pub workflow_execution_timeout: Option<Duration>,
    /// The run timeout.
    pub workflow_run_timeout: Option<Duration>,
    /// The workflow task timeout.
    pub workflow_task_timeout: Option<Duration>,
    /// The retry policy.
    pub retry_policy: Option<RetryPolicy>,
    /// The memo of each run.
    pub memo: Memo,
    /// The search attributes of each run.
    pub search_attributes: SearchAttributes,
    /// The attributes that the caller cleared, which only describe shows.
    pub search_attribute_clears: BTreeMap<String, Payload>,
    /// The summary and details of each run.
    pub user_metadata: Option<UserMetadata>,
    /// The priority of each run, as the caller gave it.
    pub priority: Option<Priority>,
}

impl StartWorkflowAction {
    /// What a schedule without an action has in place of one. Every field is empty.
    pub fn absent() -> Self {
        Self {
            workflow_id: WorkflowId(String::new()),
            workflow_type: WorkflowType(String::new()),
            task_queue: TaskQueueName::default(),
            input: Payloads::default(),
            header: None,
            workflow_execution_timeout: None,
            workflow_run_timeout: None,
            workflow_task_timeout: None,
            retry_policy: None,
            memo: Memo::default(),
            search_attributes: SearchAttributes::default(),
            search_attribute_clears: BTreeMap::new(),
            user_metadata: None,
            priority: None,
        }
    }

    /// Whether this is [`Self::absent`]. The workflow type tells it, because no create or
    /// update may leave that empty, unlike the workflow ID
    /// (`service/frontend/workflow_handler.go:3937-3943 @ v1.32.0`).
    pub fn is_absent(&self) -> bool {
        self.workflow_type.0.is_empty()
    }
}

/// What happens when an action comes due while an earlier run is open.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum OverlapPolicy {
    /// Leave the action out.
    Skip,
    /// Keep one for later.
    BufferOne,
    /// Keep all for later.
    BufferAll,
    /// Cancel the run first.
    CancelOther,
    /// Terminate the run first.
    TerminateOther,
    /// Start beside it.
    AllowAll,
}

/// How a schedule treats its actions.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchedulePolicies {
    /// The policy of an action that names none.
    pub overlap_policy: OverlapPolicy,
    /// How late an action may still start.
    pub catchup_window: Duration,
    /// Whether a failed run pauses the schedule.
    pub pause_on_failure: bool,
    /// Kept for describe alone.
    pub keep_original_workflow_id: bool,
}

/// The state a caller can set.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ScheduleState {
    /// The notes. A pause may set at most 1,000 bytes, a create or an update any number.
    pub notes: LargeValue<String>,
    /// Whether automatic actions are held back.
    pub paused: bool,
    /// Whether `remaining_actions` counts.
    pub limited_actions: bool,
    /// How many actions are left.
    pub remaining_actions: i64,
}

/// What a create or an update defines.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ScheduleDefinition {
    /// When it fires.
    pub spec: LargeValue<ScheduleSpec>,
    /// What it starts, or [`StartWorkflowAction::absent`]. Only a create may leave the action
    /// out.
    pub action: LargeValue<StartWorkflowAction>,
    /// How.
    pub policies: SchedulePolicies,
    /// Its state.
    pub state: ScheduleState,
    /// The parts of its action that no start uses and only describe shows, as the caller sent
    /// them: an encoded `temporal.api.workflow.v1.NewWorkflowExecutionInfo` that has nothing
    /// else. Most schedules have none.
    ///
    /// Serde leaves it out, because a record and an inbox have it after everything else, in
    /// a layout of its own. `encode_record` and `encode_inbox` put it there.
    #[serde(skip)]
    pub described: Option<LargeValue<Vec<u8>>>,
}

/// One time of a schedule, before and after its jitter.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScheduleOccurrence {
    /// The calendar's time.
    pub nominal: OffsetDateTime,
    /// The time it starts.
    pub scheduled: OffsetDateTime,
}

/// What the scheduler knows of its next time.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ScheduleWakeup {
    /// Nothing. It has to search.
    Unsearched,
    /// The next time.
    At(ScheduleOccurrence),
    /// A search that has found no time so far.
    Ahead {
        /// Where the run of candidates began.
        from: OffsetDateTime,
        /// The last instant walked.
        through: OffsetDateTime,
        /// The excluded candidates counted since `from`.
        excluded: u64,
    },
    /// There is no time left.
    Exhausted,
    /// The search was given up.
    LimitExceeded,
}

/// How far the scheduler has walked the spec it has now.
///
/// These belong to one walk. Part of them could run a time twice or leave one out, so they
/// are stored together or not at all. Without them the scheduler searches again from
/// [`ScheduleRecord::last_processed`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScheduleSearch {
    /// The next time.
    pub wakeup: ScheduleWakeup,
    /// The times missed between the last processed time and the last walk.
    pub missed_since_processed: i64,
    /// The times that a preview shows after the driver has walked past them.
    pub preview_prefix: Vec<OffsetDateTime>,
    /// The first calendar time that an update let through.
    pub update_nominal: Option<OffsetDateTime>,
    /// The time that a list shows first.
    pub list_wakeup: Option<OffsetDateTime>,
    /// How far this spec has been walked.
    pub last_tick: Option<OffsetDateTime>,
    /// How the zone's data read the clock on the way. Only a spec whose times depend on that
    /// data has this.
    pub clock: Option<ScheduleClock>,
}

/// How the time zone data in use read the clock where the walk of a schedule stands.
///
/// The next release can bring data that reads it differently. From this a node tells whether
/// its own data does, and which local times had their turn before.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScheduleClock {
    /// At the place up to which every time has had its turn.
    pub here: ClockReading,
    /// When the next start is due, jitter included, if that is known. After a change of the
    /// data this is still the reading of the earlier data, until the driver has walked under
    /// the new one.
    pub next: Option<ClockReading>,
    /// At the last place under other data, for each that was in use in the last two days.
    pub before: Vec<ClockReading>,
    /// When in the last two days no time could have an action, oldest first.
    pub idle: Vec<ClockStretch>,
}

/// A stretch of whole seconds since the Unix epoch, with both ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClockStretch {
    /// The first second.
    pub from: i64,
    /// The last one.
    pub through: i64,
}

/// A clock and its last change in the two days up to a second.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClockReading {
    /// That second since the Unix epoch.
    pub through: i64,
    /// The offset from UTC then, in seconds.
    pub offset: i32,
    /// The change to that offset, if it lies in those days.
    pub change: Option<ClockChange>,
}

/// A change of a clock's offset.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClockChange {
    /// The first second with the new offset, since the Unix epoch.
    pub at: i64,
    /// The offset before, in seconds.
    pub before: i32,
}

/// A run that a schedule started.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScheduledRun {
    /// The run's namespace.
    pub namespace_id: NamespaceId,
    /// Its workflow ID.
    pub workflow_id: WorkflowId,
    /// Its run ID.
    pub run_id: RunId,
    /// Its key in the store.
    pub run_key: RunKey,
}

/// What became of a run.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ScheduledRunStatus {
    /// It is open.
    Running,
    /// It completed.
    Completed,
    /// It failed.
    Failed,
    /// It was cancelled.
    Cancelled,
    /// It was terminated.
    Terminated,
    /// It continued as new.
    ContinuedAsNew,
    /// It timed out.
    TimedOut,
    /// It never started.
    StartFailed,
}

/// One of a schedule's recent actions.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScheduleActionResult {
    /// The time it was due.
    pub schedule_time: OffsetDateTime,
    /// The time it started.
    pub actual_time: OffsetDateTime,
    /// The run it started.
    pub start_workflow_result: Option<ScheduledRun>,
    /// What became of that run.
    pub start_workflow_status: ScheduledRunStatus,
}

/// An action that has been admitted and waits for its turn.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BufferedAction {
    /// The calendar's time, or the trigger's.
    pub nominal_time: OffsetDateTime,
    /// The time it was due.
    pub schedule_time: OffsetDateTime,
    /// The policy it names itself.
    pub overlap_policy: Option<OverlapPolicy>,
    /// Whether a trigger or a backfill asked for it.
    pub manual: bool,
}

/// A start that has been decided and has no outcome.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecidedStart {
    /// The action.
    pub action: BufferedAction,
    /// The request ID that each attempt sends.
    pub request_id: RequestId,
    /// The run that each attempt proposes.
    pub run_id: RunId,
    /// Whether later actions wait for the run.
    pub tracked: bool,
}

/// A cancel or a terminate that has been decided and has no outcome.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecidedStop {
    /// Whether it terminates.
    pub terminate: bool,
    /// The request ID that each attempt sends.
    pub request_id: RequestId,
}

/// A range of times to run again.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackfillRequest {
    /// Where it starts. It moves on as the range is worked.
    pub start_time: OffsetDateTime,
    /// Where it ends.
    pub end_time: OffsetDateTime,
    /// The policy it names itself.
    pub overlap_policy: Option<OverlapPolicy>,
}

/// The totals that describe shows.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScheduleCounts {
    /// Actions taken.
    pub actions: i64,
    /// Actions that came due too long ago.
    pub missed_catchup_window: i64,
    /// Actions left out because of an open run.
    pub overlap_skipped: i64,
    /// Actions beyond the buffer.
    pub buffer_dropped: i64,
}

/// How much of the inbox a record includes.
///
/// A commit whose answer was lost may have been made. The two totals then tell its node
/// what it has already counted, and the number tells it which changes to remove.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppliedChanges {
    /// The number of the last change applied. Every earlier one is applied too.
    pub through: u64,
    /// [`ScheduleInbox::pause_changes`] at that change.
    pub pause_changes: u64,
    /// [`ScheduleInbox::dropped`] at that change.
    pub dropped: u64,
}

/// Everything about a schedule that a restart must keep.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ScheduleRecord {
    /// The name of its namespace, for the scheduler's metrics.
    pub namespace: String,
    /// What a create or an update defines.
    pub definition: ScheduleDefinition,
    /// Its memo.
    pub memo: LargeValue<Memo>,
    /// Its search attributes.
    pub search_attributes: SearchAttributes,
    /// The result of the last successful run.
    pub last_completion_result: Option<LargeValue<Payloads>>,
    /// The failure of the last run that failed.
    pub continued_failure: Option<LargeValue<Payload>>,
    /// When it was created.
    pub create_time: OffsetDateTime,
    /// When an update was last applied.
    pub update_time: Option<OffsetDateTime>,
    /// How many updates have been applied. What was found for the spec before one of them
    /// says nothing about the spec after it.
    pub updates: u64,
    /// The totals.
    pub counts: ScheduleCounts,
    /// The last ten actions, oldest first.
    pub recent_actions: Vec<ScheduleActionResult>,
    /// The open runs that later actions wait for.
    pub running_workflows: Vec<ScheduledRun>,
    /// The actions that wait for their turn, at most 1,000.
    pub buffered_actions: Vec<BufferedAction>,
    /// The starts in flight, at most 1,000.
    pub starting: Vec<DecidedStart>,
    /// The cancel or terminate in flight.
    pub stopping: Option<DecidedStop>,
    /// The ranges being worked, at most 1,000.
    pub backfills: Vec<BackfillRequest>,
    /// When the first range goes on.
    pub backfill_wakeup: Option<OffsetDateTime>,
    /// The time up to which every time of the spec has been taken.
    pub last_processed: OffsetDateTime,
    /// The times that a change found and that are not due yet, at most 1,000.
    pub due_before_change: Vec<ScheduleOccurrence>,
    /// How far the spec has been walked.
    pub search: Option<ScheduleSearch>,
    /// How much of the inbox this includes.
    pub applied: AppliedChanges,
}

/// A request to act at once.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScheduleTrigger {
    /// The policy it names itself.
    pub overlap_policy: Option<OverlapPolicy>,
    /// The time it stands for.
    pub scheduled_time: Option<OffsetDateTime>,
}

/// The last pause or unpause.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchedulePause {
    /// Whether it pauses.
    pub paused: bool,
    /// Its note, at most 1,000 bytes.
    pub note: String,
}

/// The last full update.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ScheduleReplacement {
    /// The new definition.
    pub definition: ScheduleDefinition,
    /// The new search attributes. `None` keeps the ones there are.
    pub search_attributes: Option<SearchAttributes>,
}

/// The requests a schedule has accepted, so that a client which repeats one gets the same
/// answer. They outlive the schedule by ten minutes.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AcceptedRequests {
    create: String,
    changes: VecDeque<String>,
}

impl AcceptedRequests {
    /// The requests of a schedule that `request_id` creates.
    pub fn new(request_id: &str) -> Self {
        Self {
            create: request_id.to_owned(),
            changes: VecDeque::new(),
        }
    }

    pub(crate) fn create_id(&self) -> &str {
        &self.create
    }

    /// Whether `request_id` created the schedule. An empty ID repeats nothing.
    pub fn created(&self, request_id: &str) -> bool {
        !request_id.is_empty() && self.create == request_id
    }

    /// Whether `request_id` is that of one of the last patches and updates.
    pub fn changed(&self, request_id: &str) -> bool {
        !request_id.is_empty() && self.changes.iter().any(|id| id == request_id)
    }

    /// Remember a patch or an update.
    pub fn remember(&mut self, request_id: &str) {
        if request_id.is_empty() {
            return;
        }
        if self.changes.len() == SCHEDULE_REQUEST_LIMIT {
            self.changes.pop_front();
        }
        self.changes.push_back(request_id.to_owned());
    }
}

/// The changes a schedule has accepted and not applied.
///
/// Each has a number, and numbers only grow. The node that applies them says in the record
/// through which number it has gone, so it can take out what it applied and leave what
/// arrived meanwhile, whatever became of its earlier write.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ScheduleInbox {
    /// The number of the last change accepted.
    last: u64,
    pub(super) triggers: VecDeque<(u64, ScheduleTrigger)>,
    pub(super) backfills: VecDeque<(u64, BackfillRequest)>,
    /// How many triggers and ranges were ever over the limit.
    dropped: u64,
    pause: Option<(u64, SchedulePause)>,
    /// How many pauses and unpauses were ever accepted. Each moves the conflict token,
    /// although only the last one shows.
    pause_changes: u64,
    replacement: Option<(u64, ScheduleReplacement)>,
    /// The last request to look at the runs again.
    refresh: Option<u64>,
    /// The requests accepted.
    pub requests: AcceptedRequests,
}

impl ScheduleInbox {
    /// The inbox of a schedule that `request_id` creates.
    pub fn new(request_id: &str) -> Self {
        Self::with_requests(AcceptedRequests::new(request_id))
    }

    /// An inbox that has no change and remembers `requests`.
    pub(crate) fn with_requests(requests: AcceptedRequests) -> Self {
        Self {
            requests,
            ..Self::default()
        }
    }

    /// The number of the last change accepted.
    pub fn last(&self) -> u64 {
        self.last
    }

    /// The triggers, in the order they came.
    pub fn triggers(&self) -> impl Iterator<Item = &ScheduleTrigger> {
        self.triggers.iter().map(|(_, trigger)| trigger)
    }

    /// The ranges, in the order they came.
    pub fn backfills(&self) -> impl Iterator<Item = &BackfillRequest> {
        self.backfills.iter().map(|(_, backfill)| backfill)
    }

    /// The last pause or unpause, unless an update came after it: an update says itself
    /// whether the schedule is paused. So apply this one after [`Self::replacement`].
    pub fn pause(&self) -> Option<&SchedulePause> {
        let updated = self.replacement.as_ref().map(|(number, _)| *number);
        let (number, pause) = self.pause.as_ref()?;
        (Some(*number) > updated).then_some(pause)
    }

    /// The last full update.
    pub fn replacement(&self) -> Option<&ScheduleReplacement> {
        self.replacement
            .as_ref()
            .map(|(_, replacement)| replacement)
    }

    /// What the last full update defines.
    pub(super) fn replaced_definition_mut(&mut self) -> Option<&mut ScheduleDefinition> {
        self.replacement
            .as_mut()
            .map(|(_, replacement)| &mut replacement.definition)
    }

    /// Whether someone asked for the runs to be looked at again.
    pub fn refresh_requested(&self) -> bool {
        self.refresh.is_some()
    }

    /// How many pauses and unpauses were ever accepted.
    pub fn pause_changes(&self) -> u64 {
        self.pause_changes
    }

    /// How many triggers and ranges were ever over the limit.
    pub fn dropped(&self) -> u64 {
        self.dropped
    }

    /// Whether nothing waits to be applied. A trigger that was over the limit is a change
    /// too: it has yet to be counted.
    pub fn is_empty(&self, applied: &AppliedChanges) -> bool {
        self.last <= applied.through
    }

    /// Accept a trigger.
    pub fn accept_trigger(&mut self, trigger: ScheduleTrigger) {
        let number = self.number();
        if self.triggers.len() < SCHEDULE_INBOX_LIMIT {
            self.triggers.push_back((number, trigger));
        } else {
            self.dropped += 1;
        }
    }

    /// Accept a range.
    pub fn accept_backfill(&mut self, backfill: BackfillRequest) {
        let number = self.number();
        if self.backfills.len() < SCHEDULE_INBOX_LIMIT {
            self.backfills.push_back((number, backfill));
        } else {
            self.dropped += 1;
        }
    }

    /// Accept a pause or an unpause. Only the last note shows.
    pub fn accept_pause(&mut self, pause: SchedulePause) {
        let number = self.number();
        self.pause = Some((number, pause));
        self.pause_changes += 1;
    }

    /// Accept a full update. The last one wins, but one that keeps the search attributes
    /// keeps those of an update that still waits: its sender has seen them in a describe.
    pub fn accept_replacement(&mut self, mut replacement: ScheduleReplacement) {
        let number = self.number();
        let waiting = self.replacement.take();
        replacement.search_attributes = replacement
            .search_attributes
            .or_else(|| waiting.and_then(|(_, waiting)| waiting.search_attributes));
        self.replacement = Some((number, replacement));
    }

    /// Accept a patch that asks for nothing. It has a number all the same, because it wakes
    /// the scheduler as any other request does.
    pub fn accept_empty_patch(&mut self) {
        self.number();
    }

    /// Ask for the runs to be looked at again.
    pub fn request_refresh(&mut self) {
        self.refresh = Some(self.number());
    }

    /// What a record says once it includes everything here.
    pub fn applied(&self) -> AppliedChanges {
        AppliedChanges {
            through: self.last,
            pause_changes: self.pause_changes,
            dropped: self.dropped,
        }
    }

    /// Take out what a record that is `applied` so far includes.
    pub fn remove_applied(&mut self, applied: &AppliedChanges) {
        let later = |number: u64| number > applied.through;
        self.triggers.retain(|(number, _)| later(*number));
        self.backfills.retain(|(number, _)| later(*number));
        self.pause.take_if(|(number, _)| !later(*number));
        self.replacement.take_if(|(number, _)| !later(*number));
        self.refresh.take_if(|number| !later(*number));
    }

    fn number(&mut self) -> u64 {
        self.last += 1;
        self.last
    }
}

/// What a list shows of a definition. It changes only with one.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListedDefinition {
    /// The type of the workflows it starts. Empty if it has no action.
    pub workflow_type: WorkflowType,
    /// Its notes.
    pub notes: String,
    /// Its spec without the zone file, and with at most ten calendars, exclusions and
    /// intervals (`getListInfo`, `service/worker/scheduler/workflow.go:1196-1221 @ v1.32.0`).
    pub spec: ScheduleSpec,
}

/// What a list shows of a schedule, and what its filters read.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ScheduleListing {
    /// Whether it is paused, counting a pause that has been accepted and not applied.
    pub paused: bool,
    /// Its search attributes.
    pub search_attributes: SearchAttributes,
    /// The last five actions, oldest first.
    pub recent_actions: Vec<ScheduleActionResult>,
    /// The next five times.
    pub future_action_times: Vec<OffsetDateTime>,
    /// The parts of its definition that show.
    pub definition: LargeValue<ListedDefinition>,
    /// Its memo.
    pub memo: LargeValue<Memo>,
}

// Each of these takes its document apart field by field, so that one with a new large value
// doesn't compile until that value is listed.

impl ScheduleDefinition {
    fn values(&self) -> impl Iterator<Item = &dyn StoredValue> {
        let Self {
            spec,
            action,
            policies: _,
            state,
            described,
        } = self;
        let values: [&dyn StoredValue; 3] = [spec, action, &state.notes];
        let described = described.as_ref();
        values
            .into_iter()
            .chain(described.map(|value| value as &dyn StoredValue))
    }

    fn values_mut(&mut self) -> impl Iterator<Item = &mut dyn StoredValue> {
        let described = self.described.as_mut();
        let values: [&mut dyn StoredValue; 3] =
            [&mut self.spec, &mut self.action, &mut self.state.notes];
        values
            .into_iter()
            .chain(described.map(|value| value as &mut dyn StoredValue))
    }
}

impl ScheduleRecord {
    pub(crate) fn values(&self) -> impl Iterator<Item = &dyn StoredValue> {
        let Self {
            namespace: _,
            definition,
            memo,
            search_attributes: _,
            last_completion_result,
            continued_failure,
            create_time: _,
            update_time: _,
            updates: _,
            counts: _,
            recent_actions: _,
            running_workflows: _,
            buffered_actions: _,
            starting: _,
            stopping: _,
            backfills: _,
            backfill_wakeup: _,
            last_processed: _,
            due_before_change: _,
            search: _,
            applied: _,
        } = self;
        let result = last_completion_result.as_ref();
        let failure = continued_failure.as_ref();
        let definition = definition.values();
        definition
            .chain([memo as &dyn StoredValue])
            .chain(result.map(|value| value as &dyn StoredValue))
            .chain(failure.map(|value| value as &dyn StoredValue))
    }

    pub(crate) fn values_mut(&mut self) -> impl Iterator<Item = &mut dyn StoredValue> {
        let result = self.last_completion_result.as_mut();
        let failure = self.continued_failure.as_mut();
        let definition = self.definition.values_mut();
        definition
            .chain([&mut self.memo as &mut dyn StoredValue])
            .chain(result.map(|value| value as &mut dyn StoredValue))
            .chain(failure.map(|value| value as &mut dyn StoredValue))
    }
}

impl ScheduleInbox {
    pub(crate) fn values(&self) -> impl Iterator<Item = &dyn StoredValue> {
        let Self {
            last: _,
            triggers: _,
            backfills: _,
            dropped: _,
            pause: _,
            pause_changes: _,
            replacement,
            refresh: _,
            requests: _,
        } = self;
        let replacement = replacement.as_ref();
        replacement
            .into_iter()
            .flat_map(|(_, replacement)| replacement.definition.values())
    }

    pub(crate) fn values_mut(&mut self) -> impl Iterator<Item = &mut dyn StoredValue> {
        let replacement = self.replacement.as_mut();
        replacement
            .into_iter()
            .flat_map(|(_, replacement)| replacement.definition.values_mut())
    }
}

impl ScheduleListing {
    pub(crate) fn values(&self) -> [&dyn StoredValue; 2] {
        let Self {
            paused: _,
            search_attributes: _,
            recent_actions: _,
            future_action_times: _,
            definition,
            memo,
        } = self;
        [definition, memo]
    }

    pub(crate) fn values_mut(&mut self) -> [&mut dyn StoredValue; 2] {
        [&mut self.definition, &mut self.memo]
    }

    /// The values stored outside.
    #[cfg(feature = "dsql")]
    pub(crate) fn outside_ids(&self) -> impl Iterator<Item = uuid::Uuid> {
        let values = self.values().into_iter();
        values.filter_map(|value| Some(value.outside()?.id))
    }

    /// How many bytes a read of this listing with all its values adds to a list.
    pub fn outside_bytes(&self) -> u64 {
        self.definition.outside_bytes() + self.memo.outside_bytes()
    }
}
