//! The scheduler's view of a stored schedule, and back.
//!
//! The scheduler's types and the stored ones are apart, because rows outlive the code
//! that wrote them. Each conversion takes its value apart field by field, so that a new
//! field doesn't compile until it has a place on both sides.

use time::OffsetDateTime;
use tokeira_storage::schedule::{self as stored, LargeValue, StoredSchedule};
use tokeira_types::{Memo, SearchAttributes, WorkflowType};

use super::{
    BackfillRequest, BufferedAction, IntervalSpec, Occurrence, OverlapPolicy, Range,
    ScheduleAction, ScheduleActionResult, ScheduleEntry, ScheduleId, ScheduleInfo, SchedulePatch,
    SchedulePolicies, ScheduleSpec, ScheduleState, StartWorkflowAction, StructuredCalendarSpec,
    Wakeup, WorkflowExecution, WorkflowExecutionStatus, encode_token,
    in_flight::{DecidedStart, DecidedStop},
    local_time,
    search::{Known, SearchState},
    token_number,
    turns::{Clocks, OffsetChange, Reading, Stretch, ZoneClock},
};

/// What a list keeps of each part of a spec (`SpecFieldLengthLimit`,
/// `service/worker/scheduler/workflow.go:217, 1205-1211 @ v1.32.0`).
const LISTED_SPEC_LIMIT: usize = 10;

/// How many actions and how many times a list shows (`RecentActionCountForList` and
/// `FutureActionCountForList`, `service/worker/scheduler/workflow.go:208-209 @ v1.32.0`).
pub const SCHEDULE_LIST_ACTION_COUNT: usize = 5;

/// What a list shows of a schedule (`getListInfo`,
/// `service/worker/scheduler/workflow.go:1196-1221 @ v1.32.0`).
#[derive(Clone, Debug, PartialEq)]
pub struct ListedSchedule {
    /// The schedule.
    pub schedule_id: ScheduleId,
    /// Without its zone file, and with at most ten calendars, exclusions and intervals.
    pub spec: ScheduleSpec,
    /// The type of the workflows it starts, unless it has no action.
    pub workflow_type: Option<WorkflowType>,
    /// Its notes.
    pub notes: String,
    /// Whether it is paused, counting a pause that has been accepted and not applied.
    pub paused: bool,
    /// The last five actions, oldest first.
    pub recent_actions: Vec<ScheduleActionResult>,
    /// The next five times, as they were when the schedule was last worked.
    pub future_action_times: Vec<OffsetDateTime>,
    /// Its memo.
    pub memo: Memo,
    /// Its search attributes.
    pub search_attributes: SearchAttributes,
}

impl ScheduleEntry {
    /// What a list shows of this schedule if `times` come next.
    pub fn listed(&self, mut times: Vec<OffsetDateTime>) -> ListedSchedule {
        times.truncate(SCHEDULE_LIST_ACTION_COUNT);
        ListedSchedule {
            schedule_id: self.schedule_id.clone(),
            spec: listed_spec(&self.spec),
            workflow_type: self.workflow_type().cloned(),
            notes: self.state.notes.clone(),
            paused: self.state.paused,
            recent_actions: self.listed_actions().to_vec(),
            future_action_times: times,
            memo: self.memo.clone(),
            search_attributes: self.search_attributes.clone(),
        }
    }

    fn workflow_type(&self) -> Option<&WorkflowType> {
        let start = self.action.start_workflow.as_ref();
        start.map(|start| &start.workflow_type)
    }

    fn listed_actions(&self) -> &[ScheduleActionResult] {
        let actions = &self.info.recent_actions;
        &actions[actions.len().saturating_sub(SCHEDULE_LIST_ACTION_COUNT)..]
    }
}

fn listed_spec(spec: &ScheduleSpec) -> ScheduleSpec {
    fn head<T: Clone>(all: &[T]) -> Vec<T> {
        all.iter().take(LISTED_SPEC_LIMIT).cloned().collect()
    }
    ScheduleSpec {
        structured_calendars: head(&spec.structured_calendars),
        intervals: head(&spec.intervals),
        exclude_calendars: head(&spec.exclude_calendars),
        start_time: spec.start_time,
        end_time: spec.end_time,
        jitter: spec.jitter,
        timezone_name: spec.timezone_name.clone(),
        timezone_data: Default::default(),
    }
}

impl ListedSchedule {
    /// A listing whose values have all been read.
    pub(super) fn from_stored(schedule: stored::ListedSchedule) -> Self {
        let stored::ListedSchedule {
            schedule_id,
            bytes: _,
            listing,
        } = schedule;
        let stored::ScheduleListing {
            paused,
            search_attributes,
            recent_actions,
            future_action_times,
            definition,
            memo,
        } = listing;
        let stored::ListedDefinition {
            workflow_type,
            notes,
            spec,
        } = value(&definition);
        Self {
            schedule_id: ScheduleId(schedule_id),
            spec: spec.into(),
            workflow_type: (!workflow_type.0.is_empty()).then(|| workflow_type.clone()),
            notes: notes.clone(),
            paused,
            recent_actions: recent_actions.iter().map(Into::into).collect(),
            future_action_times,
            memo: value(&memo).clone(),
            search_attributes,
        }
    }
}

/// Every value of a schedule that was read alone is at hand, whatever its size.
fn value<T>(large: &LargeValue<T>) -> &T {
    large
        .get()
        .expect("only a list reads a schedule without its large values")
}

/// The scheduler's view of `schedule` under this node's time zone data. What this node found
/// out about it before, which no row has, comes from `known`.
pub(super) fn entry_of(schedule: &StoredSchedule, known: Known) -> ScheduleEntry {
    let stored::ScheduleRecord {
        namespace,
        definition,
        memo,
        search_attributes,
        last_completion_result,
        continued_failure,
        create_time,
        update_time,
        updates,
        counts,
        recent_actions,
        running_workflows,
        buffered_actions,
        starting,
        stopping,
        backfills,
        backfill_wakeup,
        last_processed,
        due_before_change,
        search,
        applied,
    } = &schedule.record;
    let (spec, action, policies, state) = definition_of(definition);
    let clock = search.as_ref().and_then(|search| search.clock.as_ref());
    let stored::ScheduleCounts {
        actions,
        missed_catchup_window,
        overlap_skipped,
        buffer_dropped,
    } = *counts;
    let mut entry = ScheduleEntry {
        schedule_id: ScheduleId(schedule.name.schedule_id.clone()),
        namespace_id: schedule.name.namespace_id,
        namespace: namespace.clone(),
        spec,
        action,
        policies,
        state,
        info: ScheduleInfo {
            key: schedule.head.key,
            search: search_of(search.as_ref(), known),
            applied: *applied,
            updates: *updates,
            backfills: backfills.iter().map(Into::into).collect(),
            backfill_wakeup: *backfill_wakeup,
            last_processed: *last_processed,
            refresh_requested: false,
            due_before_change: due_before_change.iter().map(Into::into).collect(),
            starting: starting.iter().map(Into::into).collect(),
            stopping: stopping.as_ref().map(Into::into),
            action_count: actions,
            missed_catchup_window,
            overlap_skipped,
            buffer_dropped,
            buffer_size: buffered_actions.len() as i64,
            buffered_actions: buffered_actions.iter().map(Into::into).collect(),
            running_workflows: running_workflows.iter().map(Into::into).collect(),
            recent_actions: recent_actions.iter().map(Into::into).collect(),
            future_action_times: Vec::new(),
            create_time: *create_time,
            update_time: *update_time,
        },
        memo: value(memo).clone(),
        search_attributes: search_attributes.clone(),
        last_completion_result: last_completion_result.as_ref().map(|v| value(v).clone()),
        continued_failure: continued_failure.as_ref().map(|v| value(v).clone()),
        conflict_token: encode_token(u64::try_from(schedule.head.conflict_token).unwrap_or(0)),
    };
    if let Some(clock) = clock {
        entry.follow_zone_data(clock.into());
    }
    entry
}

/// What the store keeps of `entry`. The large values that haven't changed since `before`
/// are taken from there, because making one encodes and hashes it.
pub(super) fn record_of(
    entry: &ScheduleEntry,
    before: Option<&stored::ScheduleRecord>,
) -> stored::ScheduleRecord {
    let ScheduleEntry {
        schedule_id: _,
        namespace_id: _,
        namespace,
        spec: _,
        action: _,
        policies: _,
        state: _,
        info,
        memo,
        search_attributes,
        last_completion_result,
        continued_failure,
        conflict_token: _,
    } = entry;
    let ScheduleInfo {
        key: _,
        search,
        applied,
        updates,
        backfills,
        backfill_wakeup,
        last_processed,
        refresh_requested: _,
        due_before_change,
        starting,
        stopping,
        action_count,
        missed_catchup_window,
        overlap_skipped,
        buffer_dropped,
        buffer_size: _,
        buffered_actions,
        running_workflows,
        recent_actions,
        future_action_times: _,
        create_time,
        update_time,
    } = info;
    // Only an update changes the spec, the action and what is described of it.
    let same = before.filter(|before| before.updates == *updates);
    stored::ScheduleRecord {
        namespace: namespace.clone(),
        definition: stored::ScheduleDefinition {
            spec: same.map_or_else(
                || LargeValue::new((&entry.spec).into()),
                |before| before.definition.spec.clone(),
            ),
            action: same.map_or_else(
                || LargeValue::new(stored_action(&entry.action)),
                |before| before.definition.action.clone(),
            ),
            policies: (&entry.policies).into(),
            state: state_of(&entry.state, before.map(|before| &before.definition.state)),
            described: same.map_or_else(
                || entry.action.described.clone().map(LargeValue::new),
                |before| before.definition.described.clone(),
            ),
        },
        memo: large(memo, before.map(|before| &before.memo)),
        search_attributes: search_attributes.clone(),
        last_completion_result: last_completion_result.as_ref().map(|result| {
            let before = before.and_then(|before| before.last_completion_result.as_ref());
            large(result, before)
        }),
        continued_failure: continued_failure.as_ref().map(|failure| {
            let before = before.and_then(|before| before.continued_failure.as_ref());
            large(failure, before)
        }),
        create_time: *create_time,
        update_time: *update_time,
        updates: *updates,
        counts: stored::ScheduleCounts {
            actions: *action_count,
            missed_catchup_window: *missed_catchup_window,
            overlap_skipped: *overlap_skipped,
            buffer_dropped: *buffer_dropped,
        },
        recent_actions: recent_actions.iter().map(Into::into).collect(),
        running_workflows: running_workflows.iter().map(Into::into).collect(),
        buffered_actions: buffered_actions.iter().map(Into::into).collect(),
        starting: starting.iter().map(Into::into).collect(),
        stopping: stopping.as_ref().map(Into::into),
        backfills: backfills.iter().map(Into::into).collect(),
        backfill_wakeup: *backfill_wakeup,
        last_processed: *last_processed,
        due_before_change: due_before_change.iter().map(Into::into).collect(),
        search: Some(stored_search(search, entry.zone_clock())),
        applied: *applied,
    }
}

/// What a list reads of `entry`, whose record is `record`. `before` is the listing there
/// was, if `record` still has the definition that it shows.
pub(super) fn listing_of(
    entry: &ScheduleEntry,
    record: &stored::ScheduleRecord,
    before: Option<&stored::ScheduleListing>,
    future_action_times: Vec<OffsetDateTime>,
) -> stored::ScheduleListing {
    let recent = entry.listed_actions();
    stored::ScheduleListing {
        paused: entry.state.paused,
        search_attributes: entry.search_attributes.clone(),
        recent_actions: recent.iter().map(Into::into).collect(),
        future_action_times,
        definition: before.map_or_else(
            || {
                let workflow_type = entry.workflow_type().cloned();
                LargeValue::new(stored::ListedDefinition {
                    workflow_type: workflow_type.unwrap_or_else(|| WorkflowType(String::new())),
                    notes: entry.state.notes.clone(),
                    spec: (&listed_spec(&entry.spec)).into(),
                })
            },
            |before| before.definition.clone(),
        ),
        memo: record.memo.clone(),
    }
}

fn large<T: Clone + PartialEq + serde::Serialize>(
    now: &T,
    before: Option<&LargeValue<T>>,
) -> LargeValue<T> {
    let same = before.filter(|before| before.get().is_some_and(|before| **before == *now));
    same.map_or_else(|| LargeValue::new(now.clone()), Clone::clone)
}

/// What an update asks for, to be stored until it is applied.
pub(super) fn replacement_of(
    update: &ScheduleEntry,
    replace_attributes: bool,
) -> stored::ScheduleReplacement {
    stored::ScheduleReplacement {
        definition: stored::ScheduleDefinition {
            spec: LargeValue::new((&update.spec).into()),
            action: LargeValue::new(stored_action(&update.action)),
            policies: (&update.policies).into(),
            state: state_of(&update.state, None),
            described: update.action.described.clone().map(LargeValue::new),
        },
        search_attributes: replace_attributes.then(|| update.search_attributes.clone()),
    }
}

fn stored_action(action: &ScheduleAction) -> stored::StartWorkflowAction {
    let start = action.start_workflow.as_ref();
    start.map_or_else(stored::StartWorkflowAction::absent, Into::into)
}

/// The four parts of a definition.
pub(super) fn definition_of(
    definition: &stored::ScheduleDefinition,
) -> (
    ScheduleSpec,
    ScheduleAction,
    SchedulePolicies,
    ScheduleState,
) {
    let stored::ScheduleDefinition {
        spec,
        action,
        policies,
        state,
        described,
    } = definition;
    let stored::ScheduleState {
        notes,
        paused,
        limited_actions,
        remaining_actions,
    } = state;
    let action = value(action);
    (
        value(spec).into(),
        ScheduleAction {
            start_workflow: (!action.is_absent()).then(|| action.into()),
            described: described.as_ref().map(|v| value(v).clone()),
        },
        policies.into(),
        ScheduleState {
            notes: value(notes).clone(),
            paused: *paused,
            limited_actions: *limited_actions,
            remaining_actions: *remaining_actions,
        },
    )
}

fn state_of(
    state: &ScheduleState,
    before: Option<&stored::ScheduleState>,
) -> stored::ScheduleState {
    let ScheduleState {
        notes,
        paused,
        limited_actions,
        remaining_actions,
    } = state;
    stored::ScheduleState {
        notes: large(notes, before.map(|before| &before.notes)),
        paused: *paused,
        limited_actions: *limited_actions,
        remaining_actions: *remaining_actions,
    }
}

/// Put what a patch asks for into the inbox, in the order in which v1.32.0 handles its
/// parts, and return by how much it moves the conflict token. Only a pause and an unpause
/// move it (`processPatch`, `service/worker/scheduler/workflow.go:465-518 @ v1.32.0`).
pub(super) fn accept_patch(inbox: &mut stored::ScheduleInbox, patch: SchedulePatch) -> i64 {
    let SchedulePatch {
        trigger_immediately,
        backfill_request,
        pause,
        unpause,
    } = patch;
    let before = inbox.last();
    if let Some(trigger) = trigger_immediately {
        inbox.accept_trigger(stored::ScheduleTrigger {
            overlap_policy: trigger.overlap_policy.map(Into::into),
            scheduled_time: trigger.scheduled_time,
        });
    }
    for backfill in &backfill_request {
        inbox.accept_backfill(backfill.into());
    }
    let mut moves = 0;
    for (paused, note) in [(true, pause), (false, unpause)] {
        if let Some(note) = note {
            inbox.accept_pause(stored::SchedulePause { paused, note });
            moves += 1;
        }
    }
    if inbox.last() == before {
        // It wakes the scheduler like any other signal, and a wake counts what was missed.
        inbox.accept_empty_patch();
    }
    moves
}

/// Whether the inbox has an update whose spec has a jitter. To apply one takes a search.
pub(super) fn adds_jitter(inbox: &stored::ScheduleInbox) -> bool {
    inbox.replacement().is_some_and(|replacement| {
        let jitter = value(&replacement.definition.spec).jitter;
        jitter.is_some_and(|jitter| jitter.is_positive())
    })
}

/// Whether the inbox has an update whose zone this node doesn't know. The node that accepted
/// it does.
pub(super) fn brings_unknown_zone(inbox: &stored::ScheduleInbox) -> bool {
    inbox.replacement().is_some_and(|replacement| {
        let spec = value(&replacement.definition.spec);
        local_time::is_unknown(&spec.timezone_name, &spec.timezone_data)
    })
}

/// The stored form of a conflict token.
pub(super) fn token_of(token: &[u8]) -> i64 {
    i64::try_from(token_number(token)).unwrap_or(i64::MAX)
}

fn search_of(search: Option<&stored::ScheduleSearch>, known: Known) -> SearchState {
    // Without the whole of it, the scheduler searches again from the last processed time.
    let Some(search) = search else {
        return SearchState {
            known,
            ..SearchState::default()
        };
    };
    let stored::ScheduleSearch {
        wakeup,
        missed_since_processed,
        preview_prefix,
        update_nominal,
        list_wakeup,
        last_tick,
        clock: _,
    } = search;
    SearchState {
        wakeup: wakeup.into(),
        missed_since_processed: *missed_since_processed,
        preview_prefix: preview_prefix.clone(),
        update_nominal: *update_nominal,
        list_wakeup: *list_wakeup,
        last_tick: *last_tick,
        // `follow_zone_data` takes them from the clock.
        clocks: Clocks::default(),
        quiet: false,
        known,
    }
}

fn stored_search(search: &SearchState, clock: Option<ZoneClock>) -> stored::ScheduleSearch {
    let SearchState {
        wakeup,
        missed_since_processed,
        preview_prefix,
        update_nominal,
        list_wakeup,
        last_tick,
        // The clock has what still matters of them.
        clocks: _,
        quiet: _,
        known: _,
    } = search;
    stored::ScheduleSearch {
        wakeup: wakeup.into(),
        missed_since_processed: *missed_since_processed,
        preview_prefix: preview_prefix.clone(),
        update_nominal: *update_nominal,
        list_wakeup: *list_wakeup,
        last_tick: *last_tick,
        clock: clock.as_ref().map(Into::into),
    }
}

/// Convert between a type of the scheduler and its stored form, both ways, when the fields
/// have the same names and each converts by itself.
macro_rules! mirror {
    ($ours:ident, $theirs:ident { $($field:ident),+ $(,)? }) => {
        impl From<&stored::$theirs> for $ours {
            fn from(value: &stored::$theirs) -> Self {
                let stored::$theirs { $($field),+ } = value;
                Self { $($field: Mirror::mirror($field)),+ }
            }
        }

        impl From<&$ours> for stored::$theirs {
            fn from(value: &$ours) -> Self {
                let $ours { $($field),+ } = value;
                Self { $($field: Mirror::mirror($field)),+ }
            }
        }
    };
}

/// One field's conversion. A type that both sides share is cloned.
trait Mirror<T> {
    fn mirror(&self) -> T;
}

macro_rules! shared {
    ($($shared:ty),+ $(,)?) => {
        $(impl Mirror<$shared> for $shared {
            fn mirror(&self) -> $shared {
                self.clone()
            }
        })+
    };
}

shared!(
    bool,
    i32,
    i64,
    String,
    OffsetDateTime,
    time::Duration,
    Option<OffsetDateTime>,
    Option<time::Duration>,
    std::collections::BTreeMap<String, tokeira_types::Payload>,
    tokeira_types::NamespaceId,
    tokeira_types::WorkflowId,
    tokeira_types::WorkflowType,
    tokeira_types::TaskQueueName,
    tokeira_types::RunId,
    tokeira_types::RunKey,
    tokeira_types::RequestId,
    tokeira_types::Payloads,
    tokeira_types::Memo,
    tokeira_types::SearchAttributes,
    Option<tokeira_types::Headers>,
    Option<tokeira_types::RetryPolicy>,
    Option<tokeira_kernel::UserMetadata>,
    Option<tokeira_kernel::Priority>,
);

macro_rules! nested {
    ($($ours:ident, $theirs:ident);+ $(;)?) => {
        $(
            impl Mirror<$ours> for stored::$theirs {
                fn mirror(&self) -> $ours {
                    self.into()
                }
            }

            impl Mirror<stored::$theirs> for $ours {
                fn mirror(&self) -> stored::$theirs {
                    self.into()
                }
            }

            impl Mirror<Vec<$ours>> for Vec<stored::$theirs> {
                fn mirror(&self) -> Vec<$ours> {
                    self.iter().map(Into::into).collect()
                }
            }

            impl Mirror<Vec<stored::$theirs>> for Vec<$ours> {
                fn mirror(&self) -> Vec<stored::$theirs> {
                    self.iter().map(Into::into).collect()
                }
            }

            impl Mirror<Option<$ours>> for Option<stored::$theirs> {
                fn mirror(&self) -> Option<$ours> {
                    self.as_ref().map(Into::into)
                }
            }

            impl Mirror<Option<stored::$theirs>> for Option<$ours> {
                fn mirror(&self) -> Option<stored::$theirs> {
                    self.as_ref().map(Into::into)
                }
            }
        )+
    };
}

nested!(
    Range, ScheduleRange;
    StructuredCalendarSpec, StructuredCalendarSpec;
    IntervalSpec, IntervalSpec;
    OverlapPolicy, OverlapPolicy;
    WorkflowExecution, ScheduledRun;
    WorkflowExecutionStatus, ScheduledRunStatus;
    BufferedAction, BufferedAction;
    Reading, ClockReading;
    OffsetChange, ClockChange;
    Stretch, ClockStretch;
);

mirror!(
    ZoneClock,
    ScheduleClock {
        here,
        next,
        before,
        idle,
    }
);
mirror!(Stretch, ClockStretch { from, through });
mirror!(
    Reading,
    ClockReading {
        through,
        offset,
        change,
    }
);
mirror!(OffsetChange, ClockChange { at, before });
mirror!(Range, ScheduleRange { start, end, step });
mirror!(
    StructuredCalendarSpec,
    StructuredCalendarSpec {
        second,
        minute,
        hour,
        day_of_month,
        month,
        year,
        day_of_week,
        comment,
    }
);
mirror!(IntervalSpec, IntervalSpec { interval, phase });
mirror!(
    StartWorkflowAction,
    StartWorkflowAction {
        workflow_id,
        workflow_type,
        task_queue,
        input,
        header,
        workflow_execution_timeout,
        workflow_run_timeout,
        workflow_task_timeout,
        retry_policy,
        memo,
        search_attributes,
        search_attribute_clears,
        user_metadata,
        priority,
    }
);
mirror!(
    SchedulePolicies,
    SchedulePolicies {
        overlap_policy,
        catchup_window,
        pause_on_failure,
        keep_original_workflow_id,
    }
);
mirror!(
    WorkflowExecution,
    ScheduledRun {
        namespace_id,
        workflow_id,
        run_id,
        run_key,
    }
);
mirror!(
    ScheduleActionResult,
    ScheduleActionResult {
        schedule_time,
        actual_time,
        start_workflow_result,
        start_workflow_status,
    }
);
mirror!(
    BackfillRequest,
    BackfillRequest {
        start_time,
        end_time,
        overlap_policy,
    }
);
mirror!(Occurrence, ScheduleOccurrence { nominal, scheduled });
mirror!(
    DecidedStart,
    DecidedStart {
        action,
        request_id,
        run_id,
        tracked,
    }
);
mirror!(
    DecidedStop,
    DecidedStop {
        terminate,
        request_id,
    }
);

impl From<&stored::ScheduleSpec> for ScheduleSpec {
    fn from(spec: &stored::ScheduleSpec) -> Self {
        let stored::ScheduleSpec {
            structured_calendars,
            intervals,
            exclude_calendars,
            start_time,
            end_time,
            jitter,
            timezone_name,
            timezone_data,
        } = spec;
        Self {
            structured_calendars: structured_calendars.mirror(),
            intervals: intervals.mirror(),
            exclude_calendars: exclude_calendars.mirror(),
            start_time: *start_time,
            end_time: *end_time,
            jitter: *jitter,
            timezone_name: timezone_name.clone(),
            timezone_data: timezone_data.clone().into(),
        }
    }
}

impl From<&ScheduleSpec> for stored::ScheduleSpec {
    fn from(spec: &ScheduleSpec) -> Self {
        let ScheduleSpec {
            structured_calendars,
            intervals,
            exclude_calendars,
            start_time,
            end_time,
            jitter,
            timezone_name,
            timezone_data,
        } = spec;
        Self {
            structured_calendars: structured_calendars.mirror(),
            intervals: intervals.mirror(),
            exclude_calendars: exclude_calendars.mirror(),
            start_time: *start_time,
            end_time: *end_time,
            jitter: *jitter,
            timezone_name: timezone_name.clone(),
            timezone_data: timezone_data.to_vec(),
        }
    }
}

impl From<&stored::BufferedAction> for BufferedAction {
    fn from(action: &stored::BufferedAction) -> Self {
        let stored::BufferedAction {
            nominal_time,
            schedule_time,
            overlap_policy,
            manual,
        } = *action;
        Self {
            nominal_time,
            schedule_time,
            overlap_policy_override: overlap_policy.map(Into::into),
            manual,
        }
    }
}

impl From<&BufferedAction> for stored::BufferedAction {
    fn from(action: &BufferedAction) -> Self {
        let BufferedAction {
            nominal_time,
            schedule_time,
            overlap_policy_override,
            manual,
        } = *action;
        Self {
            nominal_time,
            schedule_time,
            overlap_policy: overlap_policy_override.map(Into::into),
            manual,
        }
    }
}

impl From<&stored::ScheduleWakeup> for Wakeup {
    fn from(wakeup: &stored::ScheduleWakeup) -> Self {
        match wakeup {
            stored::ScheduleWakeup::Unsearched => Self::Unsearched,
            stored::ScheduleWakeup::At(time) => Self::At(time.into()),
            stored::ScheduleWakeup::Ahead {
                from,
                through,
                excluded,
            } => Self::Ahead {
                from: *from,
                through: *through,
                excluded: usize::try_from(*excluded).unwrap_or(usize::MAX),
            },
            stored::ScheduleWakeup::Exhausted => Self::Exhausted,
            stored::ScheduleWakeup::LimitExceeded => Self::LimitExceeded,
        }
    }
}

impl From<&Wakeup> for stored::ScheduleWakeup {
    fn from(wakeup: &Wakeup) -> Self {
        match wakeup {
            Wakeup::Unsearched => Self::Unsearched,
            Wakeup::At(time) => Self::At(time.into()),
            Wakeup::Ahead {
                from,
                through,
                excluded,
            } => Self::Ahead {
                from: *from,
                through: *through,
                excluded: *excluded as u64,
            },
            Wakeup::Exhausted => Self::Exhausted,
            Wakeup::LimitExceeded => Self::LimitExceeded,
        }
    }
}

macro_rules! variants {
    ($ours:ident, $theirs:ident { $($variant:ident),+ $(,)? }) => {
        impl From<stored::$theirs> for $ours {
            fn from(value: stored::$theirs) -> Self {
                match value { $(stored::$theirs::$variant => Self::$variant),+ }
            }
        }

        impl From<$ours> for stored::$theirs {
            fn from(value: $ours) -> Self {
                match value { $($ours::$variant => Self::$variant),+ }
            }
        }

        impl From<&stored::$theirs> for $ours {
            fn from(value: &stored::$theirs) -> Self {
                (*value).into()
            }
        }

        impl From<&$ours> for stored::$theirs {
            fn from(value: &$ours) -> Self {
                (*value).into()
            }
        }
    };
}

variants!(
    OverlapPolicy,
    OverlapPolicy {
        Skip,
        BufferOne,
        BufferAll,
        CancelOther,
        TerminateOther,
        AllowAll,
    }
);
variants!(
    WorkflowExecutionStatus,
    ScheduledRunStatus {
        Running,
        Completed,
        Failed,
        Cancelled,
        Terminated,
        ContinuedAsNew,
        TimedOut,
        StartFailed,
    }
);
